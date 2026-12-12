from __future__ import annotations

import asyncio
import os
import tempfile
import warnings
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

import database
import time_utils
from scripts.ci_gate import evaluate_ci_gate
from scripts.ci_reuse_planner import (
    AnchorRunCandidate,
    DEFAULT_TOTAL_SHARDS,
    find_reverse_importers,
    is_standalone_test_file,
    native_full_required_job_names,
    plan_ci_execution,
)
from scripts.ci_test_shards import (
    POSTGRES_EXPRESSION,
    PREFLIGHT_TEST_FILES,
    collect_node_id_list,
    collect_node_ids,
    discover_test_files,
    get_shards,
    get_shard_selectors,
    verify_collection_coverage,
)
from tests.conftest import is_durability_test_nodeid


def test_recursive_discovery_and_deterministic_partition(tmp_path: Path):
    nested = tmp_path / "tests" / "nested"
    nested.mkdir(parents=True)
    (tmp_path / "tests" / "test_root.py").write_text("def test_root(): pass\n", encoding="utf-8")
    (nested / "test_nested.py").write_text("def test_nested(): pass\n", encoding="utf-8")

    files = discover_test_files(str(tmp_path / "tests"))
    assert files == [
        (tmp_path / "tests" / "nested" / "test_nested.py").as_posix(),
        (tmp_path / "tests" / "test_root.py").as_posix(),
    ]
    shards = get_shards(3, files)
    assert sorted(path for shard in shards for path in shard) == files
    assert sum(len(shard) for shard in shards) == 2

    shards6 = get_shards(6, files)
    assert sorted(path for shard in shards6 for path in shard) == files
    assert sum(len(shard) for shard in shards6) == 2


def test_current_collection_is_partitioned_without_overlap():
    ok3, msg3 = verify_collection_coverage(3)
    assert ok3, msg3
    ok6, msg6 = verify_collection_coverage(6)
    assert ok6, msg6


def test_preflight_tests_are_not_assigned_to_regression_shards():
    all_sqlite_nodes = collect_node_id_list(marker=f"not {POSTGRES_EXPRESSION}")
    preflight_nodes = collect_node_ids(
        marker=f"not {POSTGRES_EXPRESSION}",
        files=list(PREFLIGHT_TEST_FILES),
    )
    regression_nodes = [node for node in all_sqlite_nodes if node not in preflight_nodes]
    for shard_total in (3, 6):
        shards = get_shard_selectors(shard_total, regression_nodes, all_sqlite_nodes=all_sqlite_nodes)
        assigned = set().union(
            *(collect_node_ids(marker=f"not {POSTGRES_EXPRESSION}", files=shard) for shard in shards)
        )
        assert assigned.isdisjoint(preflight_nodes)
        assert assigned == set(regression_nodes)


def test_ci_gate_requires_all_full_checks():
    assert evaluate_ci_gate("full", "skipped", "success", "success", "success")[0]
    assert not evaluate_ci_gate("full", "skipped", "success", "success", "skipped")[0]
    assert evaluate_ci_gate("draft", "success", "skipped", "skipped", "skipped")[0]
    assert not evaluate_ci_gate("draft", "success", "skipped", "success", "skipped")[0]

    # Fail-closed reuse_test_only checks
    anchor_sha = "a" * 40
    assert evaluate_ci_gate(
        "reuse_test_only",
        "skipped",
        "skipped",
        "skipped",
        "skipped",
        sqlite_targeted_status="success",
        plan_status="success",
        reuse_verified=True,
        anchor_sha=anchor_sha,
        anchor_run_id="123456",
        run_preflight=False,
        run_sqlite_targeted=True,
        run_postgres=False,
    )[0]
    # Reject rubber-stamp with zero executed suites
    assert not evaluate_ci_gate(
        "reuse_test_only",
        "skipped",
        "skipped",
        "skipped",
        "skipped",
        sqlite_targeted_status="skipped",
        plan_status="success",
        reuse_verified=True,
        anchor_sha=anchor_sha,
        anchor_run_id="123456",
        run_preflight=False,
        run_sqlite_targeted=False,
        run_postgres=False,
    )[0]
    # Reject missing anchor SHA / unverified reuse / failed affected suite / failed plan
    assert not evaluate_ci_gate(
        "reuse_test_only",
        "skipped",
        "skipped",
        "skipped",
        "skipped",
        sqlite_targeted_status="success",
        plan_status="success",
        reuse_verified=False,
        anchor_sha=anchor_sha,
        anchor_run_id="123456",
        run_preflight=False,
        run_sqlite_targeted=True,
        run_postgres=False,
    )[0]
    assert not evaluate_ci_gate(
        "reuse_test_only",
        "skipped",
        "skipped",
        "skipped",
        "skipped",
        sqlite_targeted_status="success",
        plan_status="success",
        reuse_verified=True,
        anchor_sha="not-a-sha",
        anchor_run_id="123456",
        run_preflight=False,
        run_sqlite_targeted=True,
        run_postgres=False,
    )[0]
    assert not evaluate_ci_gate(
        "reuse_test_only",
        "skipped",
        "skipped",
        "skipped",
        "skipped",
        sqlite_targeted_status="failure",
        plan_status="success",
        reuse_verified=True,
        anchor_sha=anchor_sha,
        anchor_run_id="123456",
        run_preflight=False,
        run_sqlite_targeted=True,
        run_postgres=False,
    )[0]
    assert not evaluate_ci_gate(
        "full",
        "skipped",
        "success",
        "success",
        "success",
        plan_status="failure",
    )[0]


def test_time_utils_msk_now_naive_semantics_and_zero_deprecation_warnings():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", DeprecationWarning)
        now_val = time_utils.msk_now()
    dep_warnings = [w for w in caught if issubclass(w.category, DeprecationWarning)]
    assert dep_warnings == [], f"Unexpected DeprecationWarning in msk_now(): {dep_warnings}"
    assert isinstance(now_val, datetime)
    assert now_val.tzinfo is None
    expected = datetime.now(time_utils.MSK_TZ).replace(tzinfo=None)
    assert abs((expected - now_val).total_seconds()) < 2.0


def test_sqlite_fast_sync_eligibility_and_durability_preservation():
    # Production paths are NEVER eligible for synchronous=OFF
    with patch.dict(os.environ, {"TESTING": "1", "CI_SQLITE_FAST_SYNC": "1"}, clear=False):
        database.set_sqlite_durability_mode(False)
        assert not database.is_sqlite_fast_sync_eligible("/root/telegram_bots/vitaliy_bot/database.db")
        assert not database.is_sqlite_fast_sync_eligible("database.db")
        assert database.is_sqlite_fast_sync_eligible("/dev/shm/ci_regression_1.db")
        assert database.is_sqlite_fast_sync_eligible("/tmp/ci_regression_1.db")

        # Durability mode immediately disables fast-sync even on /dev/shm
        database.set_sqlite_durability_mode(True)
        try:
            assert not database.is_sqlite_fast_sync_eligible("/dev/shm/ci_regression_1.db")
        finally:
            database.set_sqlite_durability_mode(False)

    # Disabled outside TESTING=1 or without CI_SQLITE_FAST_SYNC=1
    with patch.dict(os.environ, {"TESTING": "0", "CI_SQLITE_FAST_SYNC": "1"}, clear=False):
        assert not database.is_sqlite_fast_sync_eligible("/dev/shm/ci_regression_1.db")
    with patch.dict(os.environ, {"TESTING": "1", "CI_SQLITE_FAST_SYNC": "0"}, clear=False):
        assert not database.is_sqlite_fast_sync_eligible("/dev/shm/ci_regression_1.db")

    # Actual SQLite PRAGMA synchronous verification on real temp DB
    async def _check_pragmas():
        fd, db_file = tempfile.mkstemp(prefix="ci_sync_check_", suffix=".db", dir="/tmp")
        os.close(fd)
        eng = create_async_engine(f"sqlite+aiosqlite:///{db_file}", echo=False)
        try:
            with patch.dict(os.environ, {"TESTING": "1", "CI_SQLITE_FAST_SYNC": "1"}, clear=False):
                database.set_sqlite_durability_mode(False)
                async with eng.connect() as conn:
                    sync_fast = (await conn.execute(text("PRAGMA synchronous;"))).scalar()
                assert sync_fast == 0, f"Expected synchronous=OFF (0), got {sync_fast}"

                database.set_sqlite_durability_mode(True)
                await eng.dispose()
                async with eng.connect() as conn:
                    sync_full = (await conn.execute(text("PRAGMA synchronous;"))).scalar()
                assert sync_full == 2, f"Expected synchronous=FULL (2) in durability mode, got {sync_full}"
        finally:
            database.set_sqlite_durability_mode(False)
            await eng.dispose()
            for suf in ("", "-wal", "-shm"):
                if os.path.exists(db_file + suf):
                    os.unlink(db_file + suf)

    asyncio.run(_check_pragmas())

    # Durability nodeid classifier covers backup/rollback/payment-audit/integrity/crash tests
    assert is_durability_test_nodeid("tests/test_deployment_backup_rollback.py::test_backup")
    assert is_durability_test_nodeid("tests/test_payment_contour_audit.py::test_cas_debit")
    assert is_durability_test_nodeid("tests/test_journal_feature.py::Cls::test_stale_recovery_after_crash")
    assert not is_durability_test_nodeid("tests/test_button_management.py::Cls::test_rename_button")


def test_template_db_reset_provides_full_isolation():
    async def _verify_isolation():
        fd, db_file = tempfile.mkstemp(prefix="ci_tpl_iso_", suffix=".db", dir="/tmp")
        os.close(fd)
        eng = create_async_engine(f"sqlite+aiosqlite:///{db_file}", echo=False)
        sm = sessionmaker(eng, class_=AsyncSession, expire_on_commit=False)
        orig_engine = database.engine
        orig_sm = database.async_session_maker
        orig_tpl = database._TEST_DB_TEMPLATE_PATH
        try:
            database.engine = eng
            database.async_session_maker = sm
            database._TEST_DB_TEMPLATE_PATH = None

            await database.reset_sqlite_test_db_from_template(eng, target_db_path=db_file)
            assert database._TEST_DB_TEMPLATE_PATH is not None
            assert os.path.exists(database._TEST_DB_TEMPLATE_PATH)

            # Mutate DB state (insert custom user & mutate PaymentConfig)
            async with sm() as s:
                s.add(database.User(id=7770001, first_name="DirtyUser", balance=99.0))
                p_cfg = await s.get(database.PaymentConfig, 1)
                p_cfg.mode = "token"
                await s.commit()

            # Second reset must restore clean seeded DB with ZERO leaked state
            await database.reset_sqlite_test_db_from_template(eng, target_db_path=db_file)
            async with sm() as s:
                assert (await s.get(database.User, 7770001)) is None
                p_cfg = await s.get(database.PaymentConfig, 1)
                assert p_cfg is not None and p_cfg.mode == "free"
                topics = (await s.scalars(select(database.Topic.slug))).all()
                assert "journal" in topics and "funnel_demo" in topics
        finally:
            tpl_created = database._TEST_DB_TEMPLATE_PATH
            database.engine = orig_engine
            database.async_session_maker = orig_sm
            database._TEST_DB_TEMPLATE_PATH = orig_tpl
            await eng.dispose()
            for p in (db_file, tpl_created):
                if not p:
                    continue
                for suf in ("", "-wal", "-shm"):
                    if os.path.exists(p + suf):
                        os.unlink(p + suf)

    asyncio.run(_verify_isolation())


def test_reuse_planner_fail_closed_matrix(tmp_path: Path):
    # Build synthetic mini repo on tmp_path to prove AST reverse-import & colocated logic
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "test_isolated.py").write_text("def test_a(): assert True\n", encoding="utf-8")
    (tmp_path / "tests" / "test_shared_base.py").write_text("def helper(): return 1\n", encoding="utf-8")
    (tmp_path / "tests" / "test_importer.py").write_text(
        "from tests.test_shared_base import helper\ndef test_b(): assert helper() == 1\n",
        encoding="utf-8",
    )
    (tmp_path / "tests" / "test_openrouter_integration.py").write_text("def test_or(): pass\n", encoding="utf-8")
    (tmp_path / "tests" / "test_presentation_audit_v2.py").write_text("def test_pa(): pass\n", encoding="utf-8")
    (tmp_path / "tests" / "test_postgresql_suite.py").write_text(
        "import pytest\n@pytest.mark.postgres_integration\ndef test_pg(): pass\n",
        encoding="utf-8",
    )
    (tmp_path / "tests" / "test_startup_router_smoke.py").write_text("def test_smoke(): pass\n", encoding="utf-8")

    base_sha = "1" * 40
    anchor_sha = "2" * 40
    head_sha = "3" * 40
    full_jobs = {name: "success" for name in native_full_required_job_names(DEFAULT_TOTAL_SHARDS)}
    valid_anchor = AnchorRunCandidate(
        run_id=999001,
        head_sha=anchor_sha,
        html_url="https://github.com/org/repo/actions/runs/999001",
        jobs=full_jobs,
    )

    def ancestor_ok(a: str, b: str) -> bool:
        order = {base_sha: 0, anchor_sha: 1, head_sha: 2}
        return order.get(a, -1) <= order.get(b, -2)

    def read_local(_ref: str, rel: str) -> str | None:
        p = tmp_path / rel
        return p.read_text(encoding="utf-8") if p.exists() else None

    # 1. Pure standalone SQLite test change -> reuse_test_only (only sqlite-targeted runs)
    plan_ok = plan_ci_execution(
        event_name="pull_request",
        is_draft=False,
        has_full_ci_label=False,
        force_full_ci=False,
        head_sha=head_sha,
        base_sha=base_sha,
        anchor_candidates=[valid_anchor],
        is_ancestor_fn=ancestor_ok,
        diff_status_fn=lambda _a, _b: [("M", "tests/test_isolated.py")],
        read_file_at_ref_fn=read_local,
        repo_root=tmp_path,
    )
    assert plan_ok.mode == "reuse_test_only"
    assert plan_ok.reuse_verified is True
    assert plan_ok.anchor_sha == anchor_sha
    assert plan_ok.anchor_run_id == "999001"
    assert plan_ok.run_sqlite_targeted is True
    assert plan_ok.targeted_sqlite_files == ["tests/test_isolated.py"]
    assert plan_ok.run_preflight is False
    assert plan_ok.run_postgres is False
    summary_md = plan_ok.render_markdown_summary()
    assert anchor_sha in summary_md and "999001" in summary_md and "tests/test_isolated.py" in summary_md

    # 2. Colocated group member changed -> partner automatically included
    plan_coloc = plan_ci_execution(
        event_name="pull_request",
        is_draft=False,
        has_full_ci_label=False,
        force_full_ci=False,
        head_sha=head_sha,
        base_sha=base_sha,
        anchor_candidates=[valid_anchor],
        is_ancestor_fn=ancestor_ok,
        diff_status_fn=lambda _a, _b: [("M", "tests/test_openrouter_integration.py")],
        read_file_at_ref_fn=read_local,
        repo_root=tmp_path,
    )
    assert plan_coloc.mode == "reuse_test_only"
    assert plan_coloc.targeted_sqlite_files == [
        "tests/test_openrouter_integration.py",
        "tests/test_presentation_audit_v2.py",
    ]

    # 3. PostgreSQL test changed -> run_postgres=True, sqlite-targeted=False
    plan_pg = plan_ci_execution(
        event_name="pull_request",
        is_draft=False,
        has_full_ci_label=False,
        force_full_ci=False,
        head_sha=head_sha,
        base_sha=base_sha,
        anchor_candidates=[valid_anchor],
        is_ancestor_fn=ancestor_ok,
        diff_status_fn=lambda _a, _b: [("M", "tests/test_postgresql_suite.py")],
        read_file_at_ref_fn=read_local,
        repo_root=tmp_path,
    )
    assert plan_pg.mode == "reuse_test_only"
    assert plan_pg.run_postgres is True
    assert plan_pg.run_sqlite_targeted is False
    assert plan_pg.run_preflight is False

    # 4. Preflight test changed -> run_preflight=True
    plan_pre = plan_ci_execution(
        event_name="pull_request",
        is_draft=False,
        has_full_ci_label=False,
        force_full_ci=False,
        head_sha=head_sha,
        base_sha=base_sha,
        anchor_candidates=[valid_anchor],
        is_ancestor_fn=ancestor_ok,
        diff_status_fn=lambda _a, _b: [("M", "tests/test_startup_router_smoke.py")],
        read_file_at_ref_fn=read_local,
        repo_root=tmp_path,
    )
    assert plan_pre.mode == "reuse_test_only"
    assert plan_pre.run_preflight is True
    assert plan_pre.run_sqlite_targeted is False

    # 5. Reverse-imported test file -> FAIL CLOSED to full CI!
    assert "tests/test_shared_base.py" in find_reverse_importers(["tests/test_shared_base.py"], tmp_path)
    plan_rev = plan_ci_execution(
        event_name="pull_request",
        is_draft=False,
        has_full_ci_label=False,
        force_full_ci=False,
        head_sha=head_sha,
        base_sha=base_sha,
        anchor_candidates=[valid_anchor],
        is_ancestor_fn=ancestor_ok,
        diff_status_fn=lambda _a, _b: [("M", "tests/test_shared_base.py")],
        read_file_at_ref_fn=read_local,
        repo_root=tmp_path,
    )
    assert plan_rev.mode == "full" and plan_rev.reuse_verified is False

    # 6. Production code / shared conftest / helper / deps / workflow / deletion -> FAIL CLOSED to full CI!
    for forbidden_diff in (
        [("M", "handlers.py")],
        [("M", "tests/test_isolated.py"), ("M", "database.py")],
        [("M", "tests/conftest.py")],
        [("M", "tests/helper_fixtures.py")],
        [("M", "requirements.txt")],
        [("M", ".github/workflows/ci.yml")],
        [("M", "scripts/ci_gate.py")],
        [("D", "tests/test_isolated.py")],
    ):
        p_fail = plan_ci_execution(
            event_name="pull_request",
            is_draft=False,
            has_full_ci_label=False,
            force_full_ci=False,
            head_sha=head_sha,
            base_sha=base_sha,
            anchor_candidates=[valid_anchor],
            is_ancestor_fn=ancestor_ok,
            diff_status_fn=lambda _a, _b, d=forbidden_diff: d,
            read_file_at_ref_fn=read_local,
            repo_root=tmp_path,
        )
        assert p_fail.mode == "full", f"Expected full CI for {forbidden_diff}, got {p_fail.mode}"

    # 7. Non-native anchor (e.g. a prior reuse run where shard 6/6 was skipped) -> FAIL CLOSED to full CI!
    partial_jobs = dict(full_jobs)
    partial_jobs["SQLite regression shard 6/6"] = "skipped"
    partial_anchor = AnchorRunCandidate(run_id=999002, head_sha=anchor_sha, html_url="", jobs=partial_jobs)
    plan_partial = plan_ci_execution(
        event_name="pull_request",
        is_draft=False,
        has_full_ci_label=False,
        force_full_ci=False,
        head_sha=head_sha,
        base_sha=base_sha,
        anchor_candidates=[partial_anchor],
        is_ancestor_fn=ancestor_ok,
        diff_status_fn=lambda _a, _b: [("M", "tests/test_isolated.py")],
        read_file_at_ref_fn=read_local,
        repo_root=tmp_path,
    )
    assert plan_partial.mode == "full"

    # 8. Base branch moved since anchor -> FAIL CLOSED to full CI!
    plan_moved_base = plan_ci_execution(
        event_name="pull_request",
        is_draft=False,
        has_full_ci_label=False,
        force_full_ci=False,
        head_sha=head_sha,
        base_sha=base_sha,
        anchor_candidates=[valid_anchor],
        is_ancestor_fn=lambda a, b: False if a == base_sha else ancestor_ok(a, b),
        diff_status_fn=lambda _a, _b: [("M", "tests/test_isolated.py")],
        read_file_at_ref_fn=read_local,
        repo_root=tmp_path,
    )
    assert plan_moved_base.mode == "full"

    # 9. push to main / force_full_ci / full-ci label -> ALWAYS full CI!
    assert plan_ci_execution(
        event_name="push",
        is_draft=False,
        has_full_ci_label=False,
        force_full_ci=False,
        head_sha=head_sha,
        base_sha=base_sha,
        anchor_candidates=[valid_anchor],
        is_ancestor_fn=ancestor_ok,
        diff_status_fn=lambda _a, _b: [("M", "tests/test_isolated.py")],
        read_file_at_ref_fn=read_local,
        repo_root=tmp_path,
    ).mode == "full"

    assert is_standalone_test_file("tests/test_foo.py")
    assert not is_standalone_test_file("tests/conftest.py")
    assert not is_standalone_test_file("handlers.py")
