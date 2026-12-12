#!/usr/bin/env python3
"""Fail-closed gate for draft fast CI, full CI, and provably verified test-only reuse."""

from __future__ import annotations

import argparse
import re
import sys


_HEX_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


def evaluate_ci_gate(
    mode: str,
    fast_status: str,
    preflight_status: str,
    sqlite_status: str,
    postgres_status: str,
    *,
    sqlite_targeted_status: str = "skipped",
    plan_status: str = "success",
    reuse_verified: bool = False,
    anchor_sha: str = "",
    anchor_run_id: str = "",
    run_preflight: bool = True,
    run_sqlite_targeted: bool = False,
    run_postgres: bool = True,
) -> tuple[bool, str]:
    values = {
        "ci-plan": (plan_status or "").strip().lower(),
        "fast-ci": (fast_status or "").strip().lower(),
        "preflight": (preflight_status or "").strip().lower(),
        "sqlite": (sqlite_status or "").strip().lower(),
        "sqlite-targeted": (sqlite_targeted_status or "").strip().lower(),
        "postgres": (postgres_status or "").strip().lower(),
    }
    mode = (mode or "").strip().lower()
    if values["ci-plan"] != "success":
        return False, f"CI Gate FAILED: ci-plan={values['ci-plan']} (expected success)"

    if mode == "draft":
        expected = {
            "fast-ci": "success",
            "preflight": "skipped",
            "sqlite": "skipped",
            "sqlite-targeted": "skipped",
            "postgres": "skipped",
        }
    elif mode == "full":
        expected = {
            "fast-ci": "skipped",
            "preflight": "success",
            "sqlite": "success",
            "sqlite-targeted": "skipped",
            "postgres": "success",
        }
    elif mode == "reuse_test_only":
        if not reuse_verified:
            return False, "CI Gate FAILED: reuse_test_only requested without reuse_verified=true"
        if not _HEX_SHA_RE.match((anchor_sha or "").strip().lower()):
            return False, f"CI Gate FAILED: invalid anchor_sha '{anchor_sha}'"
        if not (anchor_run_id or "").strip().isdigit():
            return False, f"CI Gate FAILED: invalid anchor_run_id '{anchor_run_id}'"
        if not (run_preflight or run_sqlite_targeted or run_postgres):
            return False, "CI Gate FAILED: reuse_test_only executed zero test suites at HEAD"
        expected = {
            "fast-ci": "skipped",
            "preflight": "success" if run_preflight else "skipped",
            "sqlite": "skipped",
            "sqlite-targeted": "success" if run_sqlite_targeted else "skipped",
            "postgres": "success" if run_postgres else "skipped",
        }
    else:
        return False, f"CI Gate FAILED: unknown mode '{mode}'"

    failures = [
        f"{name}={values[name]} (expected {expected[name]})"
        for name in expected
        if values[name] != expected[name]
    ]
    if failures:
        return False, "CI Gate FAILED: " + "; ".join(failures)
    if mode == "reuse_test_only":
        return True, (
            f"CI Gate passed in reuse_test_only mode: affected checks passed at HEAD "
            f"and untouched checks verified via native full-CI anchor {anchor_sha[:12]} (Run #{anchor_run_id})"
        )
    return True, f"CI Gate passed in {mode} mode: all required checks have expected states"


def _parse_bool(val: str) -> bool:
    return (val or "").strip().lower() == "true"


def main() -> int:
    # Support both legacy 5-positional invocation and extended flag invocation
    if len(sys.argv) == 6 and not any(arg.startswith("--") for arg in sys.argv[1:]):
        ok, message = evaluate_ci_gate(*sys.argv[1:])
        print(message)
        return 0 if ok else 1

    parser = argparse.ArgumentParser(description="Fail-closed CI Gate evaluator")
    parser.add_argument("--mode", required=True)
    parser.add_argument("--plan-status", default="success")
    parser.add_argument("--fast-status", required=True)
    parser.add_argument("--preflight-status", required=True)
    parser.add_argument("--sqlite-status", required=True)
    parser.add_argument("--sqlite-targeted-status", default="skipped")
    parser.add_argument("--postgres-status", required=True)
    parser.add_argument("--reuse-verified", default="false")
    parser.add_argument("--anchor-sha", default="")
    parser.add_argument("--anchor-run-id", default="")
    parser.add_argument("--run-preflight", default="true")
    parser.add_argument("--run-sqlite-targeted", default="false")
    parser.add_argument("--run-postgres", default="true")
    args = parser.parse_args()

    ok, message = evaluate_ci_gate(
        args.mode,
        args.fast_status,
        args.preflight_status,
        args.sqlite_status,
        args.postgres_status,
        sqlite_targeted_status=args.sqlite_targeted_status,
        plan_status=args.plan_status,
        reuse_verified=_parse_bool(args.reuse_verified),
        anchor_sha=args.anchor_sha,
        anchor_run_id=args.anchor_run_id,
        run_preflight=_parse_bool(args.run_preflight),
        run_sqlite_targeted=_parse_bool(args.run_sqlite_targeted),
        run_postgres=_parse_bool(args.run_postgres),
    )
    print(message)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
