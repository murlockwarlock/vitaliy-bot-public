#!/usr/bin/env python3
"""Fail-closed CI planner with provably safe reuse for test-only PR commits.

Reuse is permitted ONLY when ALL invariants hold:
1. Event is a non-draft ``pull_request`` without ``full-ci`` label and without ``force_full_ci``.
2. A prior **native full CI** run on the same PR branch succeeded with EVERY mandatory job
   (``Startup and safety checks``, all N ``SQLite regression shard i/N``, ``PostgreSQL 18 MVCC suite``,
   and ``CI Gate (fail closed)``) concluding ``success``.
3. Git ancestry proves ``base_sha <= anchor_sha < head_sha`` (base branch has NOT moved since anchor).
4. ``git diff --name-status anchor_sha..head_sha`` is non-empty, contains ZERO deletions/renames,
   and 100% of changed files are standalone ``tests/test_*.py`` files (never production code,
   never ``conftest.py``, helpers, dependencies, config, scripts, or workflows).
5. Static AST reverse-import analysis across the entire repository proves NO other module or
   test file imports any changed test file.

If ANY check fails or cannot be proven (including GitHub API errors), the planner fails closed
to ``mode="full"`` so the complete CI suite executes.
"""

from __future__ import annotations

import argparse
import ast
import json
import os
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable

# Keep stdlib-only imports so ci-plan runs without pip install (~10s).
PREFLIGHT_TEST_FILES = (
    "tests/test_startup_router_smoke.py",
    "tests/test_safety_test_mode.py",
)
COLOCATED_TEST_GROUPS = (
    ("tests/test_openrouter_integration.py", "tests/test_presentation_audit_v2.py"),
)
DEFAULT_TOTAL_SHARDS = 6


def native_full_required_job_names(total_shards: int = DEFAULT_TOTAL_SHARDS) -> set[str]:
    names = {
        "Startup and safety checks",
        "PostgreSQL 18 MVCC suite",
        "CI Gate (fail closed)",
    }
    for shard in range(1, total_shards + 1):
        names.add(f"SQLite regression shard {shard}/{total_shards}")
    return names


def normalize_rel_path(path: str) -> str:
    return path.replace("\\", "/").lstrip("./")


def is_standalone_test_file(path: str) -> bool:
    norm = normalize_rel_path(path)
    p = Path(norm)
    parts = p.parts
    if len(parts) < 2 or parts[0] != "tests":
        return False
    if any(part.startswith(".") or part == "__pycache__" for part in parts):
        return False
    return p.name.startswith("test_") and p.suffix == ".py"


def _module_aliases_for_test_path(path: str) -> set[str]:
    norm = normalize_rel_path(path)
    p = Path(norm)
    no_suffix = p.with_suffix("")
    dotted = ".".join(no_suffix.parts)
    stem = p.stem
    return {dotted, stem}


def find_reverse_importers(changed_test_files: Iterable[str], repo_root: Path) -> dict[str, list[str]]:
    """Return mapping {changed_test_file: [other_files_importing_it]} via static AST scan."""
    changed_norm = {normalize_rel_path(p) for p in changed_test_files}
    if not changed_norm:
        return {}

    alias_to_target: dict[str, set[str]] = {}
    for rel in changed_norm:
        for alias in _module_aliases_for_test_path(rel):
            alias_to_target.setdefault(alias, set()).add(rel)

    importers: dict[str, list[str]] = {}
    for py_file in sorted(repo_root.rglob("*.py")):
        try:
            rel_parts = py_file.relative_to(repo_root).parts
        except ValueError:
            continue
        if any(part.startswith(".") or part in {"venv", ".venv", "__pycache__"} for part in rel_parts):
            continue
        rel_str = normalize_rel_path(py_file.relative_to(repo_root).as_posix())
        if rel_str in changed_norm:
            continue
        try:
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=rel_str)
        except (SyntaxError, UnicodeDecodeError, OSError):
            # Fail closed: unparseable file cannot be proven independent
            for target in changed_norm:
                importers.setdefault(target, []).append(f"{rel_str} (unparseable)")
            continue

        imported_names: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported_names.add(alias.name)
                    imported_names.add(alias.name.split(".")[-1])
            elif isinstance(node, ast.ImportFrom):
                if node.module:
                    imported_names.add(node.module)
                    imported_names.add(node.module.split(".")[-1])
                for alias in node.names:
                    if node.module:
                        imported_names.add(f"{node.module}.{alias.name}")
                    imported_names.add(alias.name)

        for hit in imported_names & alias_to_target.keys():
            for target in alias_to_target[hit]:
                lst = importers.setdefault(target, [])
                if rel_str not in lst:
                    lst.append(rel_str)

    return importers


def _ast_has_postgres_marker(source: str, filename: str = "<string>") -> bool | None:
    """Strictly check AST markers/pytestmark (never substring search); None on syntax error."""
    try:
        tree = ast.parse(source, filename=filename)
    except SyntaxError:
        return None
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "pytestmark":
                    if "postgres_integration" in ast.dump(node.value):
                        return True
        elif isinstance(node, ast.AnnAssign):
            if (
                isinstance(node.target, ast.Name)
                and node.target.id == "pytestmark"
                and node.value is not None
                and "postgres_integration" in ast.dump(node.value)
            ):
                return True
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            for dec in node.decorator_list:
                if "postgres_integration" in ast.dump(dec):
                    return True
    return False


@dataclass(frozen=True)
class FileTestClassification:
    file_path: str
    preflight_count: int = 0
    sqlite_count: int = 0
    postgres_count: int = 0

    @property
    def total_count(self) -> int:
        return self.preflight_count + self.sqlite_count + self.postgres_count


def classify_changed_files_via_pytest(
    changed_files: Iterable[str],
    *,
    repo_root: Path | None = None,
    python_exe: str | None = None,
) -> dict[str, FileTestClassification]:
    """Classify changed test files via actual pytest collection (never string matching)."""
    norm_files = sorted({normalize_rel_path(f) for f in changed_files})
    if not norm_files:
        return {}

    try:
        from scripts.ci_test_shards import collect_suite
    except ImportError:
        scripts_dir = str(Path(__file__).resolve().parent)
        if scripts_dir not in sys.path:
            sys.path.insert(0, scripts_dir)
        from ci_test_shards import collect_suite

    suite = collect_suite(
        files=norm_files,
        python_exe=python_exe,
        use_cache=False,
        cwd=repo_root,
    )

    counts: dict[str, list[int]] = {f: [0, 0, 0] for f in norm_files}
    unexpected_files: set[str] = set()

    for nodeid in suite.preflight_nodes_ordered:
        fpath = normalize_rel_path(nodeid.split("::", 1)[0])
        if fpath not in counts:
            unexpected_files.add(fpath)
            continue
        counts[fpath][0] += 1

    for nodeid in suite.regression_nodes_ordered:
        fpath = normalize_rel_path(nodeid.split("::", 1)[0])
        if fpath not in counts:
            unexpected_files.add(fpath)
            continue
        counts[fpath][1] += 1

    for nodeid in suite.pg_nodes_ordered:
        fpath = normalize_rel_path(nodeid.split("::", 1)[0])
        if fpath not in counts:
            unexpected_files.add(fpath)
            continue
        counts[fpath][2] += 1

    if unexpected_files:
        raise RuntimeError(
            f"pytest collection returned unexpected files outside changed set: {sorted(unexpected_files)}"
        )

    return {
        fpath: FileTestClassification(
            file_path=fpath,
            preflight_count=preflight_n,
            sqlite_count=sqlite_n,
            postgres_count=pg_n,
        )
        for fpath, (preflight_n, sqlite_n, pg_n) in counts.items()
    }


def expand_colocated_test_files(files: Iterable[str], repo_root: Path) -> list[str]:
    expanded = {normalize_rel_path(f) for f in files}
    for group in COLOCATED_TEST_GROUPS:
        group_set = {normalize_rel_path(p) for p in group}
        if expanded & group_set:
            for member in group_set:
                if (repo_root / member).is_file():
                    expanded.add(member)
    return sorted(expanded)


@dataclass
class AnchorRunCandidate:
    run_id: int
    head_sha: str
    html_url: str
    jobs: dict[str, str]  # job_name -> conclusion

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "head_sha": self.head_sha,
            "html_url": self.html_url,
            "jobs": dict(self.jobs),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "AnchorRunCandidate":
        return cls(
            run_id=int(data["run_id"]),
            head_sha=str(data.get("head_sha") or ""),
            html_url=str(data.get("html_url") or ""),
            jobs={str(k): str(v) for k, v in (data.get("jobs") or {}).items()},
        )


@dataclass
class ReusePlan:
    mode: str  # "draft" | "full" | "reuse_test_only"
    reuse_verified: bool
    reason: str
    head_sha: str = ""
    base_sha: str = ""
    anchor_sha: str = ""
    anchor_run_id: str = ""
    anchor_run_url: str = ""
    changed_files: list[str] = field(default_factory=list)
    run_preflight: bool = True
    run_sqlite_shards: bool = True
    run_sqlite_targeted: bool = False
    targeted_sqlite_files: list[str] = field(default_factory=list)
    run_postgres: bool = True
    needs_collection: bool = False

    def to_dict(self) -> dict:
        return {
            "mode": self.mode,
            "reuse_verified": self.reuse_verified,
            "reason": self.reason,
            "head_sha": self.head_sha,
            "base_sha": self.base_sha,
            "anchor_sha": self.anchor_sha,
            "anchor_run_id": self.anchor_run_id,
            "anchor_run_url": self.anchor_run_url,
            "changed_files": list(self.changed_files),
            "run_preflight": self.run_preflight,
            "run_sqlite_shards": self.run_sqlite_shards,
            "run_sqlite_targeted": self.run_sqlite_targeted,
            "targeted_sqlite_files": list(self.targeted_sqlite_files),
            "run_postgres": self.run_postgres,
            "needs_collection": self.needs_collection,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "ReusePlan":
        return cls(
            mode=str(data["mode"]),
            reuse_verified=bool(data["reuse_verified"]),
            reason=str(data["reason"]),
            head_sha=str(data.get("head_sha") or ""),
            base_sha=str(data.get("base_sha") or ""),
            anchor_sha=str(data.get("anchor_sha") or ""),
            anchor_run_id=str(data.get("anchor_run_id") or ""),
            anchor_run_url=str(data.get("anchor_run_url") or ""),
            changed_files=[str(x) for x in (data.get("changed_files") or [])],
            run_preflight=bool(data.get("run_preflight", True)),
            run_sqlite_shards=bool(data.get("run_sqlite_shards", True)),
            run_sqlite_targeted=bool(data.get("run_sqlite_targeted", False)),
            targeted_sqlite_files=[str(x) for x in (data.get("targeted_sqlite_files") or [])],
            run_postgres=bool(data.get("run_postgres", True)),
            needs_collection=bool(data.get("needs_collection", False)),
        )

    def render_markdown_summary(self) -> str:
        lines = [
            "## CI Execution Plan & Audit Trail",
            "",
            f"- **Mode:** `{self.mode}`",
            f"- **Head SHA:** `{self.head_sha or 'unknown'}`",
            f"- **Base SHA:** `{self.base_sha or 'unknown'}`",
            f"- **Reason:** {self.reason}",
        ]
        if self.mode == "reuse_test_only":
            anchor_ref = (
                f"[Run #{self.anchor_run_id}]({self.anchor_run_url})"
                if self.anchor_run_url
                else f"Run #{self.anchor_run_id}"
            )
            lines.extend([
                f"- **Native Full-CI Anchor SHA:** `{self.anchor_sha}` ({anchor_ref})",
                f"- **Changed isolated test files (`anchor..HEAD`):** {', '.join(f'`{f}`' for f in self.changed_files)}",
                "",
                "| Suite | Action at `HEAD` | Proof / Binding |",
                "|---|---|---|",
                f"| Startup & safety (`preflight`) | {'**Re-executed**' if self.run_preflight else 'Safely reused'} | "
                f"{'Changed preflight test file' if self.run_preflight else f'Passed natively at `{self.anchor_sha[:12]}` ({anchor_ref})'} |",
                f"| SQLite regression | {'**Re-executed targeted** (' + ', '.join(f'`{f}`' for f in self.targeted_sqlite_files) + ') + exact `--verify`' if self.run_sqlite_targeted else 'Safely reused (6 shards)'} | "
                f"{'Isolated SQLite test changes verified at HEAD' if self.run_sqlite_targeted else f'All 6 shards passed natively at `{self.anchor_sha[:12]}` ({anchor_ref})'} |",
                f"| PostgreSQL 18 MVCC | {'**Re-executed**' if self.run_postgres else 'Safely reused'} | "
                f"{'Changed PostgreSQL test file' if self.run_postgres else f'Passed natively at `{self.anchor_sha[:12]}` ({anchor_ref})'} |",
            ])
        return "\n".join(lines) + "\n"


def select_native_full_anchor(
    candidates: Iterable[AnchorRunCandidate],
    *,
    head_sha: str,
    base_sha: str,
    is_ancestor_fn: Callable[[str, str], bool],
    total_shards: int = DEFAULT_TOTAL_SHARDS,
) -> AnchorRunCandidate | None:
    required_jobs = native_full_required_job_names(total_shards)
    for cand in candidates:
        if not cand.head_sha or cand.head_sha == head_sha:
            continue
        if any(cand.jobs.get(job_name) != "success" for job_name in required_jobs):
            continue
        if not is_ancestor_fn(cand.head_sha, head_sha):
            continue
        if base_sha and not is_ancestor_fn(base_sha, cand.head_sha):
            continue
        return cand
    return None


def plan_ci_execution(
    *,
    event_name: str,
    is_draft: bool,
    has_full_ci_label: bool,
    force_full_ci: bool,
    head_sha: str,
    base_sha: str,
    anchor_candidates: Iterable[AnchorRunCandidate],
    is_ancestor_fn: Callable[[str, str], bool],
    diff_status_fn: Callable[[str, str], list[tuple[str, str]]],
    read_file_at_ref_fn: Callable[[str, str], str | None],
    repo_root: Path,
    total_shards: int = DEFAULT_TOTAL_SHARDS,
    classify_files_fn: Callable[[list[str]], dict[str, FileTestClassification]] | None = None,
    precheck_only: bool = False,
) -> ReusePlan:
    # 1. Draft Fast CI mode (unchanged)
    if event_name == "pull_request" and is_draft and not has_full_ci_label and not force_full_ci:
        return ReusePlan(
            mode="draft",
            reuse_verified=False,
            reason="Draft PR without 'full-ci' label: running Fast CI.",
            head_sha=head_sha,
            base_sha=base_sha,
            run_preflight=False,
            run_sqlite_shards=False,
            run_sqlite_targeted=False,
            run_postgres=False,
        )

    def _full(reason: str) -> ReusePlan:
        return ReusePlan(
            mode="full",
            reuse_verified=False,
            reason=reason,
            head_sha=head_sha,
            base_sha=base_sha,
            run_preflight=True,
            run_sqlite_shards=True,
            run_sqlite_targeted=False,
            run_postgres=True,
        )

    # 2. Reuse is ONLY allowed on pull_request without forced full CI
    if event_name != "pull_request":
        return _full(f"Event '{event_name}' always requires mandatory full CI.")
    if force_full_ci:
        return _full("force_full_ci requested: running mandatory full CI.")
    if has_full_ci_label:
        return _full("'full-ci' label is set: running mandatory full CI.")
    if not head_sha or not base_sha:
        return _full("Missing head_sha or base_sha: fail-closed to full CI.")

    # 3. Locate the latest verified native full-CI green anchor on this PR
    anchor = select_native_full_anchor(
        anchor_candidates,
        head_sha=head_sha,
        base_sha=base_sha,
        is_ancestor_fn=is_ancestor_fn,
        total_shards=total_shards,
    )
    if anchor is None:
        return _full("No prior native full-CI green anchor found on current PR base: running full CI.")

    # 4. Inspect git diff anchor_sha..head_sha (fail closed on any non-test or destructive change)
    try:
        diff_entries = diff_status_fn(anchor.head_sha, head_sha)
    except Exception as exc:
        return _full(f"Unable to compute diff from anchor {anchor.head_sha[:12]} ({type(exc).__name__}): running full CI.")

    if not diff_entries:
        return _full(f"Empty diff between anchor {anchor.head_sha[:12]} and HEAD: running full CI.")

    changed_files: list[str] = []
    for status, rel_path in diff_entries:
        st = (status or "").strip().upper()
        norm_path = normalize_rel_path(rel_path)
        if st not in {"A", "M"}:
            return _full(f"Diff contains status '{st}' on '{norm_path}' (deletions/renames require full CI).")
        if not is_standalone_test_file(norm_path):
            return _full(f"Non-test or shared file changed ('{norm_path}'): mandatory full CI required.")
        changed_files.append(norm_path)

    changed_files = sorted(set(changed_files))

    # 5. Prove cross-file independence via static AST reverse-import analysis
    reverse_importers = find_reverse_importers(changed_files, repo_root)
    if reverse_importers:
        sample_target, importers = next(iter(sorted(reverse_importers.items())))
        return _full(
            f"Changed test '{sample_target}' is imported by {importers[:3]}: "
            "cannot prove isolation, running mandatory full CI."
        )

    if precheck_only:
        return ReusePlan(
            mode="full",
            reuse_verified=False,
            needs_collection=True,
            reason=(
                f"Isolated test-only diff from native full-CI anchor {anchor.head_sha[:12]} "
                f"(Run #{anchor.run_id}) passed precheck: {len(changed_files)} standalone test file(s); "
                "running pytest collection to classify affected suites."
            ),
            head_sha=head_sha,
            base_sha=base_sha,
            anchor_sha=anchor.head_sha,
            anchor_run_id=str(anchor.run_id),
            anchor_run_url=anchor.html_url,
            changed_files=changed_files,
            run_preflight=True,
            run_sqlite_shards=True,
            run_sqlite_targeted=False,
            run_postgres=True,
        )

    # 6. Classify affected suites via actual pytest collection (fail closed on ambiguity/error)
    classifier = classify_files_fn or (
        lambda files: classify_changed_files_via_pytest(files, repo_root=repo_root)
    )
    try:
        classifications = classifier(changed_files)
    except Exception as exc:
        return _full(
            f"Unable to classify changed tests via pytest collection ({type(exc).__name__}: {exc}): "
            "fail-closed to full CI."
        )

    if not isinstance(classifications, dict):
        return _full("Invalid pytest classification result: fail-closed to full CI.")

    preflight_set = set(PREFLIGHT_TEST_FILES)
    run_preflight = False
    run_postgres = False
    sqlite_candidates: list[str] = []

    for f in changed_files:
        head_src = read_file_at_ref_fn(head_sha, f)
        anchor_src = read_file_at_ref_fn(anchor.head_sha, f)
        if head_src is None:
            return _full(f"Cannot read changed file '{f}' at HEAD: fail-closed to full CI.")

        cls = classifications.get(f)
        if cls is None or cls.total_count <= 0:
            return _full(
                f"Changed test file '{f}' collected 0 pytest items (ambiguous or empty): "
                "fail-closed to full CI."
            )

        if anchor_src is not None:
            anchor_has_pg = _ast_has_postgres_marker(anchor_src, f)
            if anchor_has_pg is None:
                return _full(
                    f"Cannot parse anchor revision of '{f}' via AST: fail-closed to full CI."
                )
            if anchor_has_pg and cls.postgres_count == 0:
                return _full(
                    f"PostgreSQL marker membership changed for '{f}' since anchor {anchor.head_sha[:12]}: "
                    "fail-closed to full CI."
                )

        if f in preflight_set and cls.preflight_count <= 0:
            return _full(
                f"Preflight test file '{f}' collected 0 preflight tests: fail-closed to full CI."
            )

        # Independent suite assignment (never mutually exclusive: hybrid files run every affected suite)
        if cls.preflight_count > 0:
            run_preflight = True
        if cls.sqlite_count > 0:
            sqlite_candidates.append(f)
        if cls.postgres_count > 0:
            run_postgres = True

    targeted_sqlite_files = expand_colocated_test_files(sqlite_candidates, repo_root) if sqlite_candidates else []
    run_sqlite_targeted = bool(targeted_sqlite_files)

    if not (run_preflight or run_sqlite_targeted or run_postgres):
        return _full("No executable affected suite identified: fail-closed to full CI.")

    return ReusePlan(
        mode="reuse_test_only",
        reuse_verified=True,
        reason=(
            f"Provably isolated test-only diff from native full-CI anchor {anchor.head_sha[:12]} "
            f"(Run #{anchor.run_id}): {len(changed_files)} standalone test file(s) changed, "
            "zero production/fixture/config changes, zero reverse imports."
        ),
        head_sha=head_sha,
        base_sha=base_sha,
        anchor_sha=anchor.head_sha,
        anchor_run_id=str(anchor.run_id),
        anchor_run_url=anchor.html_url,
        changed_files=changed_files,
        run_preflight=run_preflight,
        run_sqlite_shards=False,
        run_sqlite_targeted=run_sqlite_targeted,
        targeted_sqlite_files=targeted_sqlite_files,
        run_postgres=run_postgres,
    )


def _git_is_ancestor(ancestor: str, descendant: str) -> bool:
    proc = subprocess.run(
        ["git", "merge-base", "--is-ancestor", ancestor, descendant],
        capture_output=True,
        text=True,
    )
    return proc.returncode == 0


def _git_diff_status(anchor_sha: str, head_sha: str) -> list[tuple[str, str]]:
    proc = subprocess.run(
        ["git", "diff", "--name-status", "--no-renames", f"{anchor_sha}..{head_sha}"],
        capture_output=True,
        text=True,
        check=True,
    )
    entries: list[tuple[str, str]] = []
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split("\t", 1)
        if len(parts) != 2:
            raise RuntimeError(f"Unexpected git diff line: {line!r}")
        entries.append((parts[0].strip(), parts[1].strip()))
    return entries


def _git_read_file_at_ref(ref: str, rel_path: str) -> str | None:
    proc = subprocess.run(
        ["git", "show", f"{ref}:{rel_path}"],
        capture_output=True,
        text=True,
    )
    return proc.stdout if proc.returncode == 0 else None


def _gh_api_get_json(url: str, token: str) -> dict:
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "vitaliy-bot-ci-reuse-planner",
        },
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_github_anchor_candidates(
    *,
    repo: str,
    branch: str,
    workflow_file: str,
    token: str,
    max_runs: int = 12,
) -> list[AnchorRunCandidate]:
    if not (repo and branch and token):
        return []
    runs_url = (
        f"https://api.github.com/repos/{repo}/actions/workflows/{workflow_file}/runs"
        f"?branch={urllib.parse.quote(branch, safe='')}&status=completed&per_page={max_runs}"
    )
    try:
        data = _gh_api_get_json(runs_url, token)
    except Exception:
        return []

    candidates: list[AnchorRunCandidate] = []
    for run in data.get("workflow_runs", []):
        if run.get("conclusion") != "success":
            continue
        run_id = int(run["id"])
        jobs_url = f"https://api.github.com/repos/{repo}/actions/runs/{run_id}/jobs?per_page=100"
        try:
            jobs_data = _gh_api_get_json(jobs_url, token)
        except Exception:
            continue
        jobs_map = {
            str(j.get("name", "")): str(j.get("conclusion") or "").lower()
            for j in jobs_data.get("jobs", [])
        }
        candidates.append(
            AnchorRunCandidate(
                run_id=run_id,
                head_sha=str(run.get("head_sha") or ""),
                html_url=str(run.get("html_url") or ""),
                jobs=jobs_map,
            )
        )
    return candidates


def _write_github_outputs(plan: ReusePlan, output_path: str | None) -> None:
    kv = {
        "mode": plan.mode,
        "reuse_verified": "true" if plan.reuse_verified else "false",
        "needs_collection": "true" if plan.needs_collection else "false",
        "reason": plan.reason.replace("\n", " "),
        "anchor_sha": plan.anchor_sha,
        "anchor_run_id": plan.anchor_run_id,
        "anchor_run_url": plan.anchor_run_url,
        "run_preflight": "true" if plan.run_preflight else "false",
        "run_sqlite_shards": "true" if plan.run_sqlite_shards else "false",
        "run_sqlite_targeted": "true" if plan.run_sqlite_targeted else "false",
        "targeted_sqlite_files": " ".join(plan.targeted_sqlite_files),
        "run_postgres": "true" if plan.run_postgres else "false",
    }
    if output_path:
        with open(output_path, "a", encoding="utf-8") as fh:
            for key, val in kv.items():
                fh.write(f"{key}={val}\n")
    print(json.dumps(kv, ensure_ascii=False, indent=2))


def _write_step_summary(plan: ReusePlan, summary_out: str = "") -> None:
    summary_md = plan.render_markdown_summary()
    if summary_out:
        Path(summary_out).write_text(summary_md, encoding="utf-8")
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as fh:
            fh.write("\n" + summary_md)


def main() -> int:
    parser = argparse.ArgumentParser(description="Fail-closed CI reuse planner")
    parser.add_argument("--event-name", default="")
    parser.add_argument("--is-draft", default="false")
    parser.add_argument("--has-full-ci-label", default="false")
    parser.add_argument("--force-full-ci", default="false")
    parser.add_argument("--head-sha", default="")
    parser.add_argument("--base-sha", default="")
    parser.add_argument("--head-branch", default="")
    parser.add_argument("--repo", default="")
    parser.add_argument("--workflow-file", default="ci.yml")
    parser.add_argument("--total-shards", type=int, default=DEFAULT_TOTAL_SHARDS)
    parser.add_argument("--summary-out", default="")
    parser.add_argument("--precheck-only", action="store_true")
    parser.add_argument("--plan-json", default="")
    parser.add_argument("--emit-plan-json", default="")
    parser.add_argument("--anchor-candidates-out", default="")
    parser.add_argument("--anchor-candidates-in", default="")
    args = parser.parse_args()

    if args.emit_plan_json:
        raw = json.loads(Path(args.emit_plan_json).read_text(encoding="utf-8"))
        plan = ReusePlan.from_dict(raw)
        _write_github_outputs(plan, os.environ.get("GITHUB_OUTPUT"))
        _write_step_summary(plan, args.summary_out)
        return 0

    if not args.event_name:
        parser.error("--event-name is required unless --emit-plan-json is used")

    is_draft = args.is_draft.strip().lower() == "true"
    has_full_ci_label = args.has_full_ci_label.strip().lower() == "true"
    force_full_ci = args.force_full_ci.strip().lower() == "true"

    candidates: list[AnchorRunCandidate] = []
    if args.anchor_candidates_in:
        try:
            loaded = json.loads(Path(args.anchor_candidates_in).read_text(encoding="utf-8"))
            if isinstance(loaded, list):
                candidates = [AnchorRunCandidate.from_dict(item) for item in loaded]
        except Exception:
            candidates = []
    elif args.event_name == "pull_request" and not is_draft and not has_full_ci_label and not force_full_ci:
        token = os.environ.get("GITHUB_TOKEN", "")
        candidates = fetch_github_anchor_candidates(
            repo=args.repo,
            branch=args.head_branch,
            workflow_file=args.workflow_file,
            token=token,
        )

    if args.anchor_candidates_out:
        Path(args.anchor_candidates_out).write_text(
            json.dumps([c.to_dict() for c in candidates], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    plan = plan_ci_execution(
        event_name=args.event_name,
        is_draft=is_draft,
        has_full_ci_label=has_full_ci_label,
        force_full_ci=force_full_ci,
        head_sha=args.head_sha,
        base_sha=args.base_sha,
        anchor_candidates=candidates,
        is_ancestor_fn=_git_is_ancestor,
        diff_status_fn=_git_diff_status,
        read_file_at_ref_fn=_git_read_file_at_ref,
        repo_root=Path.cwd(),
        total_shards=args.total_shards,
        precheck_only=args.precheck_only,
    )

    if args.plan_json:
        Path(args.plan_json).write_text(
            json.dumps(plan.to_dict(), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        _write_github_outputs(plan, os.environ.get("GITHUB_OUTPUT"))
        return 0

    _write_github_outputs(plan, os.environ.get("GITHUB_OUTPUT"))
    _write_step_summary(plan, args.summary_out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
