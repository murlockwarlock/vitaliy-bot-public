#!/usr/bin/env python3
"""Discover, verify, and run isolated CI test partitions using single-pass collection."""

from __future__ import annotations

import argparse
import ast
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path


POSTGRES_MARKER = "postgres_integration"
POSTGRES_EXPRESSION = f"{POSTGRES_MARKER}"
DEFAULT_TOTAL_SHARDS = 6
PREFLIGHT_TEST_FILES = (
    "tests/test_startup_router_smoke.py",
    "tests/test_safety_test_mode.py",
)
# These files intentionally stay together because the latter relies on the
# provider state established by the former in the existing regression suite.
COLOCATED_TEST_GROUPS = (
    ("tests/test_openrouter_integration.py", "tests/test_presentation_audit_v2.py"),
)
# Large behavioral suites are split across shards so 6 parallel runners stay
# closely balanced by measured duration.
SPLIT_TEST_FILES = {
    "tests/test_v5_behavioral.py": 6,
    "tests/test_v6_ai_dialogue.py": 6,
    "tests/test_journal_feature.py": 4,
    "tests/test_button_management.py": 4,
    "tests/test_pr7_topic_lifecycle_and_settings.py": 3,
    "tests/test_v8_behavioral_e2e.py": 3,
    "tests/test_admin_automation_navigation_e2e.py": 2,
}
# Per-test runtime weight multipliers calibrated from measured SQLite CI runtimes
# (run 49019281794) after template DB reset & single-pass collection.
FILE_NODE_WEIGHT_MULTIPLIER = {
    "tests/test_admin_automation_navigation_e2e.py": 6,
    "tests/test_pr7_topic_lifecycle_and_settings.py": 5,
    "tests/test_final_item15_chat_messages.py": 5,
    "tests/test_ci_optimization.py": 6,
    "tests/test_v5_behavioral.py": 3,
    "tests/test_v6_ai_dialogue.py": 3,
    "tests/test_button_management.py": 3,
    "tests/test_v7_platform_architecture.py": 3,
    "tests/test_tz_v6_and_clients_sort.py": 3,
    "tests/test_admin_roles.py": 3,
    "tests/test_ai_contour_package2_gateway_diagnostics_billing.py": 3,
    "tests/test_journal_feature.py": 2,
    "tests/test_v8_behavioral_e2e.py": 2,
    "tests/test_habit_timezones.py": 2,
    "tests/test_notifications_and_broken_streak.py": 2,
    "tests/test_admin_confirmation_regressions.py": 2,
    "tests/test_v9_route_behavioral.py": 2,
    "tests/test_v9_mutations.py": 2,
}

_COLLECT_SENTINEL = "__CI_PYTEST_COLLECT_JSON__:"
_COLLECT_INLINE_SCRIPT = r"""
import json, sys
import pytest

sentinel = sys.argv[1]
marker_name = sys.argv[2]
rootdir = sys.argv[3]
targets = sys.argv[4:]

class _Collector:
    def __init__(self):
        self.items = []
    def pytest_collection_modifyitems(self, session, config, items):
        for item in items:
            nodeid = item.nodeid.replace("\\", "/")
            file_path = nodeid.split("::", 1)[0]
            has_pg = item.get_closest_marker(marker_name) is not None
            self.items.append({"nodeid": nodeid, "file": file_path, "postgres": has_pg})

collector = _Collector()
pytest_args = ["--collect-only", "-q", "--no-header", "--no-summary"]
if rootdir:
    pytest_args.extend(["--rootdir", rootdir])
pytest_args.extend(targets)
rc = pytest.main(pytest_args, plugins=[collector])
if rc not in (0, 5):
    sys.exit(rc)
print(sentinel + json.dumps(collector.items, ensure_ascii=False))
"""


@dataclass(frozen=True)
class CollectedSuite:
    all_nodes_ordered: tuple[str, ...]
    pg_nodes_ordered: tuple[str, ...]
    sqlite_nodes_ordered: tuple[str, ...]
    preflight_nodes_ordered: tuple[str, ...]
    regression_nodes_ordered: tuple[str, ...]

    @property
    def all_nodes(self) -> set[str]:
        return set(self.all_nodes_ordered)

    @property
    def pg_nodes(self) -> set[str]:
        return set(self.pg_nodes_ordered)

    @property
    def sqlite_nodes(self) -> set[str]:
        return set(self.sqlite_nodes_ordered)

    @property
    def preflight_nodes(self) -> set[str]:
        return set(self.preflight_nodes_ordered)

    @property
    def regression_nodes(self) -> set[str]:
        return set(self.regression_nodes_ordered)


_COLLECTION_CACHE: dict[tuple[str, tuple[str, ...], str, str], CollectedSuite] = {}


def clear_collection_cache() -> None:
    _COLLECTION_CACHE.clear()


def discover_test_files(tests_dir: str = "tests") -> list[str]:
    base = Path(tests_dir)
    if not base.exists():
        return []
    return sorted(
        path.as_posix()
        for path in base.rglob("test_*.py")
        if path.is_file()
        and not any(part.startswith(".") or part == "__pycache__" for part in path.relative_to(base).parts)
    )


def _normalize_target_path(target: str) -> str:
    return target.replace("\\", "/").lstrip("./")


def collect_suite(
    tests_dir: str = "tests",
    files: list[str] | None = None,
    python_exe: str | None = None,
    *,
    use_cache: bool = True,
    cwd: str | Path | None = None,
) -> CollectedSuite:
    """Collect all test items with marker metadata in ONE single pytest invocation."""
    exe = python_exe or sys.executable
    targets = tuple(_normalize_target_path(t) for t in (files if files is not None else [tests_dir]))
    resolved_cwd = str(Path(cwd).resolve()) if cwd is not None else ""
    cache_key = (os.path.abspath(tests_dir), targets, exe, resolved_cwd)
    if use_cache and cache_key in _COLLECTION_CACHE:
        return _COLLECTION_CACHE[cache_key]

    cmd = [exe, "-c", _COLLECT_INLINE_SCRIPT, _COLLECT_SENTINEL, POSTGRES_MARKER, resolved_cwd, *targets]
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=resolved_cwd or None)
    if proc.returncode not in (0, 5):
        raise RuntimeError(
            f"pytest single-pass collection failed (rc={proc.returncode}):\n"
            f"{proc.stdout.strip()}\n{proc.stderr.strip()}"
        )

    payload_raw = None
    for line in reversed(proc.stdout.splitlines()):
        if line.startswith(_COLLECT_SENTINEL):
            payload_raw = line[len(_COLLECT_SENTINEL) :]
            break
    if payload_raw is None:
        raise RuntimeError(
            f"pytest single-pass collection produced no payload:\n{proc.stdout.strip()}\n{proc.stderr.strip()}"
        )

    raw_items = json.loads(payload_raw)
    preflight_set = set(PREFLIGHT_TEST_FILES)
    seen: set[str] = set()
    all_ordered: list[str] = []
    pg_ordered: list[str] = []
    sqlite_ordered: list[str] = []
    preflight_ordered: list[str] = []
    regression_ordered: list[str] = []

    for entry in raw_items:
        nodeid = _normalize_target_path(str(entry["nodeid"]))
        if nodeid in seen:
            continue
        seen.add(nodeid)
        file_path = _normalize_target_path(str(entry["file"]))
        is_pg = bool(entry["postgres"])
        all_ordered.append(nodeid)
        if is_pg:
            pg_ordered.append(nodeid)
        else:
            sqlite_ordered.append(nodeid)
            if file_path in preflight_set:
                preflight_ordered.append(nodeid)
            else:
                regression_ordered.append(nodeid)

    suite = CollectedSuite(
        all_nodes_ordered=tuple(all_ordered),
        pg_nodes_ordered=tuple(pg_ordered),
        sqlite_nodes_ordered=tuple(sqlite_ordered),
        preflight_nodes_ordered=tuple(preflight_ordered),
        regression_nodes_ordered=tuple(regression_ordered),
    )
    if use_cache:
        _COLLECTION_CACHE[cache_key] = suite
    return suite


def expand_selectors_to_nodes(
    selectors: list[str] | tuple[str, ...],
    available_nodes: list[str] | tuple[str, ...] | set[str],
) -> list[str]:
    """Expand file/nodeid selectors deterministically against an authoritative collection."""
    available_list = list(available_nodes)
    available_set = set(available_list)
    by_file: dict[str, list[str]] = {}
    for node in available_list:
        by_file.setdefault(node.split("::", 1)[0], []).append(node)

    expanded: list[str] = []
    seen: set[str] = set()
    for raw_sel in selectors:
        sel = _normalize_target_path(raw_sel)
        if "::" in sel:
            if sel in available_set and sel not in seen:
                expanded.append(sel)
                seen.add(sel)
            else:
                prefix = sel + "::"
                for node in available_list:
                    if node.startswith(prefix) and node not in seen:
                        expanded.append(node)
                        seen.add(node)
        else:
            for node in by_file.get(sel, ()):
                if node not in seen:
                    expanded.append(node)
                    seen.add(node)
    return expanded


def _filter_suite_by_marker(suite: CollectedSuite, marker: str | None) -> list[str]:
    if not marker:
        return list(suite.all_nodes_ordered)
    norm = marker.strip()
    if norm == POSTGRES_EXPRESSION:
        return list(suite.pg_nodes_ordered)
    if norm == f"not {POSTGRES_EXPRESSION}":
        return list(suite.sqlite_nodes_ordered)
    raise ValueError(f"Unsupported marker expression for single-pass collector: {marker!r}")


def collect_node_ids(
    tests_dir: str = "tests",
    marker: str | None = None,
    files: list[str] | None = None,
    python_exe: str | None = None,
) -> set[str]:
    # Reuse the single full-suite collection whenever selectors are inside tests_dir
    if files is None:
        suite = collect_suite(tests_dir=tests_dir, python_exe=python_exe)
        return set(_filter_suite_by_marker(suite, marker))

    norm_files = [_normalize_target_path(f) for f in files]
    prefix = _normalize_target_path(tests_dir).rstrip("/") + "/"
    if all(f.startswith(prefix) for f in norm_files):
        suite = collect_suite(tests_dir=tests_dir, python_exe=python_exe)
        pool = _filter_suite_by_marker(suite, marker)
        return set(expand_selectors_to_nodes(norm_files, pool))

    suite = collect_suite(tests_dir=tests_dir, files=norm_files, python_exe=python_exe, use_cache=False)
    return set(_filter_suite_by_marker(suite, marker))


def collect_node_id_list(
    tests_dir: str = "tests",
    marker: str | None = None,
    python_exe: str | None = None,
) -> list[str]:
    suite = collect_suite(tests_dir=tests_dir, python_exe=python_exe)
    return _filter_suite_by_marker(suite, marker)


def _files_from_nodes(nodes: set[str] | list[str]) -> set[str]:
    return {node.split("::", 1)[0] for node in nodes}


def expand_colocated_files(files: list[str] | set[str]) -> list[str]:
    """Ensure colocated test group partners are always executed together."""
    expanded = {_normalize_target_path(f) for f in files}
    for group in COLOCATED_TEST_GROUPS:
        group_set = {_normalize_target_path(p) for p in group}
        if expanded & group_set:
            expanded.update(p for p in group_set if Path(p).exists())
    return sorted(expanded)


def get_shards(
    total_shards: int = DEFAULT_TOTAL_SHARDS,
    test_files: list[str] | None = None,
) -> list[list[str]]:
    if total_shards <= 0:
        raise ValueError(f"total_shards must be positive, got {total_shards}")

    files = sorted(test_files if test_files is not None else discover_test_files())
    shards: list[list[str]] = [[] for _ in range(total_shards)]
    shard_weights = [0] * total_shards

    file_set = set(files)
    grouped: list[tuple[tuple[str, ...], int]] = []
    grouped_paths: set[str] = set()
    for group in COLOCATED_TEST_GROUPS:
        selected = tuple(path for path in group if path in file_set)
        if selected:
            grouped.append((selected, sum(os.path.getsize(path) for path in selected)))
            grouped_paths.update(selected)
    grouped.extend(((path,), os.path.getsize(path)) for path in files if path not in grouped_paths)
    weighted_files = sorted(
        grouped,
        key=lambda item: (-item[1], item[0]),
    )
    for paths, weight in weighted_files:
        index = min(range(total_shards), key=lambda item: (shard_weights[item], item))
        shards[index].extend(paths)
        shard_weights[index] += weight

    for shard in shards:
        shard.sort()
    flattened = [path for shard in shards for path in shard]
    if set(flattened) != set(files) or len(flattened) != len(set(flattened)):
        raise RuntimeError("Shard partition invariant failed")
    return shards


def _nodes_for_file(nodes: set[str] | list[str], path: str) -> set[str]:
    prefix = f"{path}::"
    return {node for node in nodes if node.startswith(prefix)}


def get_shard_selectors(
    total_shards: int,
    sqlite_nodes: list[str],
    all_sqlite_nodes: list[str] | set[str] | None = None,
) -> list[list[str]]:
    """Balance file selectors and selected node IDs across independent runners."""
    if total_shards <= 0:
        raise ValueError(f"total_shards must be positive, got {total_shards}")
    selected_nodes = set(sqlite_nodes)
    complete_collection = set(all_sqlite_nodes) if all_sqlite_nodes is not None else selected_nodes
    sqlite_files = sorted(_files_from_nodes(selected_nodes))
    file_set = set(sqlite_files)
    grouped_paths: set[str] = set()
    units: list[tuple[tuple[str, ...], int]] = []
    for group in COLOCATED_TEST_GROUPS:
        selected = tuple(path for path in group if path in file_set)
        if not selected:
            continue
        group_nodes = set().union(*(_nodes_for_file(selected_nodes, path) for path in selected))
        group_is_complete = all(
            _nodes_for_file(complete_collection, path) <= selected_nodes for path in selected
        )
        weight = sum(
            len(_nodes_for_file(selected_nodes, path)) * FILE_NODE_WEIGHT_MULTIPLIER.get(path, 1)
            for path in selected
        )
        if group_is_complete:
            units.append((selected, max(1, weight)))
        else:
            units.extend(((node,), 1) for node in sorted(group_nodes))
        grouped_paths.update(selected)

    for path in sqlite_files:
        if path in grouped_paths:
            continue
        split_count = SPLIT_TEST_FILES.get(path)
        node_mult = FILE_NODE_WEIGHT_MULTIPLIER.get(path, 1)
        nodes = [node for node in sqlite_nodes if node.split("::", 1)[0] == path]
        if not split_count:
            file_is_complete = _nodes_for_file(complete_collection, path) <= selected_nodes
            if file_is_complete:
                units.append(((path,), max(1, len(nodes) * node_mult)))
            else:
                units.extend(((node,), node_mult) for node in sorted(nodes))
            continue
        eff_splits = min(split_count, max(1, len(nodes)))
        chunk_size = (len(nodes) + eff_splits - 1) // eff_splits
        for offset in range(0, len(nodes), chunk_size):
            chunk = tuple(nodes[offset : offset + chunk_size])
            units.append((chunk, max(1, len(chunk) * node_mult)))

    shards: list[list[str]] = [[] for _ in range(total_shards)]
    shard_weights = [0] * total_shards
    for selectors, weight in sorted(units, key=lambda item: (-item[1], item[0])):
        index = min(range(total_shards), key=lambda item: (shard_weights[item], item))
        shards[index].extend(selectors)
        shard_weights[index] += weight
    return shards


def _has_postgres_marker(tree: ast.AST) -> bool:
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "pytestmark":
                    value = ast.dump(node.value)
                    if POSTGRES_MARKER in value:
                        return True
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            for decorator in node.decorator_list:
                if POSTGRES_MARKER in ast.dump(decorator):
                    return True
    return False


def audit_postgres_tests(tests_dir: str = "tests") -> tuple[bool, str]:
    unmarked: list[str] = []
    marked_files: list[str] = []
    for path in discover_test_files(tests_dir):
        source = Path(path).read_text(encoding="utf-8")
        try:
            tree = ast.parse(source, filename=path)
        except SyntaxError as exc:
            return False, f"Cannot parse {path}: {exc}"
        if not any(token in source for token in ("TEST_POSTGRES_DATABASE_URL", "postgresql+asyncpg://")):
            continue
        if _has_postgres_marker(tree):
            marked_files.append(path)
        else:
            unmarked.append(path)

    if unmarked:
        return False, f"PostgreSQL-dependent files without @{POSTGRES_MARKER}: {sorted(unmarked)}"
    if not marked_files:
        return False, "No PostgreSQL integration tests were registered"
    return True, f"Registered PostgreSQL files: {len(marked_files)}"


def verify_collection_coverage(
    total_shards: int = DEFAULT_TOTAL_SHARDS,
    tests_dir: str = "tests",
) -> tuple[bool, str]:
    """Verify exact 100% disjoint coverage across preflight, PostgreSQL, and all SQLite shards in 1 pass."""
    suite = collect_suite(tests_dir=tests_dir)
    all_nodes = suite.all_nodes
    pg_nodes = suite.pg_nodes
    sqlite_nodes = suite.sqlite_nodes
    preflight_nodes = suite.preflight_nodes
    regression_nodes = suite.regression_nodes

    partitions = {
        "PostgreSQL": pg_nodes,
        "preflight": preflight_nodes,
        "SQLite regression": regression_nodes,
    }
    assigned = set().union(*partitions.values())
    overlaps = [
        (left, right, sorted(partitions[left] & partitions[right]))
        for left in partitions
        for right in partitions
        if left < right and partitions[left] & partitions[right]
    ]
    if overlaps:
        left, right, overlap = overlaps[0]
        return False, f"Job partition overlap ({left}/{right}, {len(overlap)} tests): {overlap[:5]}"
    if all_nodes != assigned:
        missing = sorted(all_nodes - assigned)
        extra = sorted(assigned - all_nodes)
        return False, f"Collection job partition mismatch; missing={missing[:5]}, extra={extra[:5]}"

    shards = get_shard_selectors(
        total_shards,
        list(suite.regression_nodes_ordered),
        all_sqlite_nodes=sqlite_nodes,
    )
    assigned_nodes: set[str] = set()
    shard_counts: list[int] = []
    for index, shard in enumerate(shards, start=1):
        shard_nodes = set(expand_selectors_to_nodes(shard, suite.sqlite_nodes_ordered))
        duplicate = assigned_nodes.intersection(shard_nodes)
        if duplicate:
            return False, f"Shard {index} overlaps previous shard: {sorted(duplicate)[:5]}"
        if not shard_nodes:
            return False, f"Shard {index}/{total_shards} has 0 assigned tests"
        assigned_nodes.update(shard_nodes)
        shard_counts.append(len(shard_nodes))
    if assigned_nodes != regression_nodes:
        missing_r = sorted(regression_nodes - assigned_nodes)
        extra_r = sorted(assigned_nodes - regression_nodes)
        return False, (
            f"Not every SQLite test node is assigned to exactly one shard: "
            f"missing={missing_r[:5]}, extra={extra_r[:5]}"
        )

    audit_ok, audit_message = audit_postgres_tests(tests_dir)
    if not audit_ok:
        return False, audit_message
    shard_summary = ", ".join(f"{count} tests" for count in shard_counts)
    return True, (
        f"Collection is exact: {len(all_nodes)} tests = {len(regression_nodes)} SQLite regression + "
        f"{len(preflight_nodes)} preflight + {len(pg_nodes)} PostgreSQL; "
        f"{total_shards} shards ({shard_summary}); {audit_message}."
    )


def _summary_counts(output: str) -> dict[str, int]:
    counts = {key: 0 for key in ("passed", "failed", "skipped", "xfailed", "xpassed", "deselected")}
    summary_lines = [line for line in output.splitlines() if " in " in line and "=" in line]
    summary = summary_lines[-1] if summary_lines else output
    for key in counts:
        match = re.search(rf"(\d+)\s+{key}", summary)
        if match:
            counts[key] = int(match.group(1))
    return counts


def _run_and_require_all(cmd: list[str], expected: int, label: str) -> int:
    env = dict(os.environ)
    env["PYTHONUNBUFFERED"] = "1"
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        env=env,
    )
    lines: list[str] = []
    assert proc.stdout is not None
    for line in proc.stdout:
        print(line, end="", flush=True)
        lines.append(line)
    proc.wait()
    output = "".join(lines)
    if proc.returncode != 0:
        return proc.returncode
    counts = _summary_counts(output)
    if counts["passed"] != expected or any(counts[key] for key in ("skipped", "xfailed", "xpassed", "deselected")):
        print(
            f"{label} did not execute the exact collection: expected={expected}, counts={counts}",
            file=sys.stderr,
            flush=True,
        )
        return 1
    print(f"{label}: verified {counts['passed']} passed tests with no skipped or deselected tests", flush=True)
    return 0


def run_preflight(files: list[str] | None = None) -> int:
    selected_files = files or list(PREFLIGHT_TEST_FILES)
    unknown_files = sorted(set(selected_files) - set(PREFLIGHT_TEST_FILES))
    if unknown_files:
        print(f"Unsupported preflight files: {unknown_files}", file=sys.stderr)
        return 1
    suite = collect_suite(files=selected_files, use_cache=False)
    expected = len(suite.sqlite_nodes_ordered)
    if expected == 0:
        print("No preflight tests collected", file=sys.stderr)
        return 1
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        "-q",
        "-rs",
        "-m",
        f"not {POSTGRES_EXPRESSION}",
        *selected_files,
    ]
    return _run_and_require_all(cmd, expected, "Preflight suite")


def run_targeted_sqlite(targets: list[str]) -> int:
    """Run targeted SQLite regression test files/nodeids with exact-count verification."""
    if not targets:
        print("No targeted SQLite files provided", file=sys.stderr)
        return 1
    expanded_targets = expand_colocated_files(targets)
    suite = collect_suite(files=expanded_targets, use_cache=False)
    expected = len(suite.sqlite_nodes_ordered)
    if expected == 0:
        print(f"No SQLite tests collected for targets: {expanded_targets}", file=sys.stderr)
        return 1
    pytest_targets = list(suite.sqlite_nodes_ordered) if suite.pg_nodes_ordered else expanded_targets
    print(
        f"Running targeted SQLite suite: {len(expanded_targets)} targets, {expected} tests "
        f"({', '.join(expanded_targets)})",
        flush=True,
    )
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        "-v",
        "-rs",
        "-o",
        "faulthandler_timeout=120",
        "-m",
        f"not {POSTGRES_EXPRESSION}",
        *pytest_targets,
    ]
    return _run_and_require_all(cmd, expected, "Targeted SQLite suite")


def main() -> int:
    parser = argparse.ArgumentParser(description="Deterministic CI test sharding (single-pass collection)")
    parser.add_argument("--total-shards", type=int, default=DEFAULT_TOTAL_SHARDS)
    parser.add_argument("--shard", type=int)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--audit-postgres", action="store_true")
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--run-preflight", action="store_true")
    parser.add_argument("--preflight-file", action="append", dest="preflight_files")
    parser.add_argument("--run-postgres", action="store_true")
    parser.add_argument("--run-targeted-files", nargs="+", dest="targeted_files")
    parser.add_argument("--run-targeted-files-env", dest="targeted_files_env")
    args = parser.parse_args()

    if args.verify or args.audit_postgres:
        if args.audit_postgres:
            ok, message = audit_postgres_tests()
            print(message)
            if not ok:
                return 1
        if args.verify:
            ok, message = verify_collection_coverage(args.total_shards)
            print(message)
            return 0 if ok else 1
        return 0

    if args.run_preflight:
        return run_preflight(args.preflight_files)

    if args.targeted_files or args.targeted_files_env:
        targets = list(args.targeted_files or [])
        if args.targeted_files_env:
            import shlex
            targets.extend(shlex.split(os.environ.get(args.targeted_files_env, "")))
        return run_targeted_sqlite(targets)

    if args.run_postgres:
        suite = collect_suite()
        expected = len(suite.pg_nodes_ordered)
        if expected == 0:
            print("No PostgreSQL tests collected", file=sys.stderr)
            return 1
        pg_files = sorted(_files_from_nodes(suite.pg_nodes_ordered))
        sqlite_files = _files_from_nodes(suite.sqlite_nodes_ordered)
        pg_targets = list(suite.pg_nodes_ordered) if any(f in sqlite_files for f in pg_files) else pg_files
        cmd = [sys.executable, "-m", "pytest", "-q", "-rs", "-m", POSTGRES_EXPRESSION, *pg_targets]
        return _run_and_require_all(cmd, expected, "PostgreSQL suite")

    if not args.run or args.shard is None or not 1 <= args.shard <= args.total_shards:
        parser.error("use --run with a valid 1-indexed --shard, or --verify/--audit-postgres")

    suite = collect_suite()
    shards = get_shard_selectors(
        args.total_shards,
        list(suite.regression_nodes_ordered),
        all_sqlite_nodes=suite.sqlite_nodes,
    )
    selected = shards[args.shard - 1]
    selected_nodes = expand_selectors_to_nodes(selected, suite.sqlite_nodes_ordered)
    expected = len(selected_nodes)
    if expected == 0:
        print(f"Shard {args.shard}/{args.total_shards} has no SQLite tests", file=sys.stderr)
        return 1
    print(
        f"Running SQLite shard {args.shard}/{args.total_shards}: "
        f"{len(_files_from_nodes(selected_nodes))} files, {expected} tests",
        flush=True,
    )
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        "-v",
        "-rs",
        "-o",
        "faulthandler_timeout=120",
        "-m",
        f"not {POSTGRES_EXPRESSION}",
        *selected,
    ]
    return _run_and_require_all(cmd, expected, f"SQLite shard {args.shard}/{args.total_shards}")


if __name__ == "__main__":
    raise SystemExit(main())
