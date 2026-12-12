from __future__ import annotations

import asyncio
import traceback
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Awaitable, Callable, Coroutine, Optional

from error_reporting import notify_admins_about_error, sanitize_secret_values
from logging_config import ensure_trace_id, get_logger, get_trace_id, reset_log_context, set_log_context
from time_utils import msk_now

logger = get_logger("workers")


@dataclass
class WorkerStatus:
    name: str
    status: str = "starting"  # starting | running | degraded | stopped
    started_at: Optional[datetime] = None
    last_heartbeat_at: Optional[datetime] = None
    last_error_at: Optional[datetime] = None
    last_error_type: Optional[str] = None
    last_error_summary: Optional[str] = None
    restart_count: int = 0
    consecutive_failures: int = 0
    total_iterations: int = 0


_WORKER_REGISTRY: dict[str, WorkerStatus] = {}
_BACKGROUND_TASKS: set[asyncio.Task] = set()


def reset_worker_registry_for_tests() -> None:
    _WORKER_REGISTRY.clear()


def register_worker(name: str) -> WorkerStatus:
    entry = _WORKER_REGISTRY.get(name)
    if entry is None:
        entry = WorkerStatus(name=name, status="starting", started_at=msk_now())
        _WORKER_REGISTRY[name] = entry
    return entry


def worker_heartbeat(name: str, *, increment_iteration: bool = True) -> None:
    """Record a liveness heartbeat for a background worker loop."""
    entry = register_worker(name)
    now = msk_now()
    entry.status = "running"
    entry.last_heartbeat_at = now
    entry.consecutive_failures = 0
    if increment_iteration:
        entry.total_iterations += 1


def record_worker_error(name: str, exc: BaseException) -> WorkerStatus:
    entry = register_worker(name)
    entry.last_error_at = msk_now()
    entry.last_error_type = type(exc).__name__
    entry.last_error_summary = f"{type(exc).__name__} [detail_redacted=true]"
    entry.consecutive_failures += 1
    entry.status = "degraded"
    return entry


def get_workers_status_snapshot() -> list[dict[str, Any]]:
    """Return a JSON/UI-safe snapshot of all registered background workers."""
    rows: list[dict[str, Any]] = []
    for name in sorted(_WORKER_REGISTRY.keys()):
        st = _WORKER_REGISTRY[name]
        rows.append(
            {
                "name": st.name,
                "status": st.status,
                "started_at": st.started_at.isoformat() if st.started_at else None,
                "last_heartbeat_at": st.last_heartbeat_at.isoformat() if st.last_heartbeat_at else None,
                "last_error_at": st.last_error_at.isoformat() if st.last_error_at else None,
                "last_error_type": st.last_error_type,
                "last_error_summary": st.last_error_summary,
                "restart_count": st.restart_count,
                "consecutive_failures": st.consecutive_failures,
                "total_iterations": st.total_iterations,
            }
        )
    return rows


async def supervise_worker(
    worker_fn: Callable[[], Awaitable[Any]],
    *,
    name: str,
    bot: Any = None,
    backoff_base: float = 2.0,
    backoff_max: float = 60.0,
    max_restarts: Optional[int] = None,
) -> None:
    """Supervise a long-running background worker coroutine with automatic restart and admin alerting.

    - Re-launches the worker with bounded exponential backoff on any unexpected exception.
    - Exits cleanly on `asyncio.CancelledError`.
    - Tracks live state in `_WORKER_REGISTRY` for the Admin "Диагностика ИИ" screen.
    """
    status = register_worker(name)
    status.started_at = msk_now()
    status.status = "running"

    while True:
        tokens = set_log_context(trace_id=f"wrk-{name[:12]}")
        try:
            status.status = "running"
            status.last_heartbeat_at = msk_now()
            await worker_fn()
            # Normal exit (e.g., finite test run)
            status.status = "stopped"
            return
        except asyncio.CancelledError:
            status.status = "stopped"
            logger.info("Worker '%s' cancelled cleanly.", name)
            raise
        except Exception as exc:
            status.restart_count += 1
            record_worker_error(name, exc)
            tb_frames = (
                sanitize_secret_values("".join(traceback.format_tb(exc.__traceback__)))[-1500:]
                if exc.__traceback__ is not None
                else ""
            )
            logger.error(
                "Supervised worker '%s' crashed (restart #%s, consecutive=%s): error_type=%s trace=%s\n%s",
                name,
                status.restart_count,
                status.consecutive_failures,
                type(exc).__name__,
                get_trace_id(),
                tb_frames,
            )
            try:
                await notify_admins_about_error(
                    bot=bot,
                    title=f"Аварийная остановка фонового воркера: {name}",
                    stage=f"worker:{name}",
                    details=(
                        f"Фоновый воркер '{name}' аварийно завершился "
                        f"(error_type={type(exc).__name__}, перезапуск #{status.restart_count}). "
                        "Запланирован автоматический перезапуск."
                    ),
                    extra={
                        "worker": name,
                        "restart_count": status.restart_count,
                        "consecutive_failures": status.consecutive_failures,
                        "error_type": type(exc).__name__,
                        "trace_id": get_trace_id(),
                    },
                    classification_override="application_internal",
                    include_traceback=False,
                    cooldown_key=f"worker:{name}:{type(exc).__name__}",
                )
            except Exception as alert_exc:
                logger.warning("Failed to dispatch worker crash alert for '%s': %s", name, type(alert_exc).__name__)

            if max_restarts is not None and status.restart_count >= max_restarts:
                status.status = "stopped"
                return

            delay = min(backoff_base * (2 ** min(status.consecutive_failures - 1, 6)), backoff_max)
            await asyncio.sleep(delay)
        finally:
            reset_log_context(tokens)


def spawn_background_task(
    coro: Coroutine[Any, Any, Any],
    *,
    name: str,
    bot: Any = None,
) -> asyncio.Task:
    """Spawn a tracked fire-and-forget task with strong reference retention and exception logging."""
    task = asyncio.create_task(coro, name=name)
    _BACKGROUND_TASKS.add(task)

    def _on_done(done_task: asyncio.Task) -> None:
        _BACKGROUND_TASKS.discard(done_task)
        if done_task.cancelled():
            return
        exc = done_task.exception()
        if exc is not None:
            tb_frames = (
                sanitize_secret_values("".join(traceback.format_tb(exc.__traceback__)))[-1500:]
                if exc.__traceback__ is not None
                else ""
            )
            logger.error(
                "Unhandled exception in background task '%s': error_type=%s trace=%s\n%s",
                name,
                type(exc).__name__,
                get_trace_id(),
                tb_frames,
            )

    task.add_done_callback(_on_done)
    return task


def get_active_background_tasks_count() -> int:
    return len(_BACKGROUND_TASKS)
