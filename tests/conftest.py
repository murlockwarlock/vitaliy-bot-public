"""Pytest hooks for selective SQLite durability preservation in CI.

Reliability, backup/rollback, integrity, and payment-durability tests keep real
SQLite ``PRAGMA synchronous=FULL`` even when ``CI_SQLITE_FAST_SYNC=1`` is active
for regular unit/behavioral tests on ``/dev/shm``.
"""

from __future__ import annotations

import os
import re
import sys

import pytest

DURABILITY_TEST_FILES = frozenset({
    "tests/test_deployment_backup_rollback.py",
    "tests/test_payment_contour_audit.py",
    "tests/test_postgresql_suite.py",
})
_DURABILITY_NAME_RE = re.compile(
    r"(durab|backup|rollback|integrity|crash|stale_recovery|wal)",
    re.IGNORECASE,
)


def is_durability_test_nodeid(nodeid: str) -> bool:
    file_path = nodeid.split("::", 1)[0].replace("\\", "/")
    if file_path in DURABILITY_TEST_FILES:
        return True
    test_name = nodeid.split("::", 1)[1] if "::" in nodeid else ""
    return bool(_DURABILITY_NAME_RE.search(test_name))


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item: pytest.Item) -> None:
    if not is_durability_test_nodeid(item.nodeid):
        return
    item._ci_prev_durability_env = os.environ.get("CI_SQLITE_DURABILITY_MODE")
    os.environ["CI_SQLITE_DURABILITY_MODE"] = "1"
    db_mod = sys.modules.get("database")
    if db_mod is not None:
        item._ci_prev_durability_flag = bool(getattr(db_mod, "_SQLITE_DURABILITY_MODE", False))
        db_mod.set_sqlite_durability_mode(True)
    else:
        item._ci_prev_durability_flag = None


@pytest.hookimpl(trylast=True)
def pytest_runtest_teardown(item: pytest.Item, nextitem: pytest.Item | None) -> None:
    if not is_durability_test_nodeid(item.nodeid):
        return
    prev_env = getattr(item, "_ci_prev_durability_env", None)
    if prev_env is None:
        os.environ.pop("CI_SQLITE_DURABILITY_MODE", None)
    else:
        os.environ["CI_SQLITE_DURABILITY_MODE"] = prev_env
    db_mod = sys.modules.get("database")
    if db_mod is not None:
        prev_flag = getattr(item, "_ci_prev_durability_flag", False)
        db_mod.set_sqlite_durability_mode(bool(prev_flag) if prev_flag is not None else False)
