import logging
import os
import uuid
from contextvars import ContextVar, Token
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from typing import Optional


LOG_DIR = "logs"
MSK_TZ = timezone(timedelta(hours=3), name="MSK")
DEFAULT_LOG_MAX_BYTES = 20 * 1024 * 1024  # 20 MB per file
DEFAULT_LOG_BACKUP_COUNT = 7

_configured = False

_log_trace_id: ContextVar[str] = ContextVar("log_trace_id", default="-")
_log_user_id: ContextVar[Optional[int]] = ContextVar("log_user_id", default=None)
_log_request_group_id: ContextVar[Optional[str]] = ContextVar("log_request_group_id", default=None)


def get_trace_id() -> str:
    return _log_trace_id.get()


def ensure_trace_id(prefix: str = "tr") -> str:
    current = _log_trace_id.get()
    if current and current != "-":
        return current
    generated = f"{prefix}-{uuid.uuid4().hex[:12]}"
    _log_trace_id.set(generated)
    return generated


def set_log_context(
    *,
    trace_id: Optional[str] = None,
    user_id: Optional[int] = None,
    request_group_id: Optional[str] = None,
) -> tuple[Token, Token, Token]:
    eff_trace = trace_id or f"tr-{uuid.uuid4().hex[:12]}"
    t1 = _log_trace_id.set(eff_trace)
    t2 = _log_user_id.set(user_id)
    t3 = _log_request_group_id.set(request_group_id)
    return t1, t2, t3


def reset_log_context(tokens: tuple[Token, Token, Token]) -> None:
    t1, t2, t3 = tokens
    _log_trace_id.reset(t1)
    _log_user_id.reset(t2)
    _log_request_group_id.reset(t3)


def _redact_log_text(text: str) -> str:
    try:
        from error_reporting import sanitize_secret_values

        return sanitize_secret_values(text)
    except Exception:
        return text


_LOG_FORMAT = "%(asctime)s [%(levelname)s] [trace=%(trace_id)s] %(name)s: %(message)s"


class MskFormatter(logging.Formatter):
    def __init__(self, fmt: str = _LOG_FORMAT, datefmt: str | None = None):
        super().__init__(fmt=fmt, datefmt=datefmt)

    def formatTime(self, record, datefmt=None):
        dt = datetime.fromtimestamp(record.created, MSK_TZ)
        if datefmt:
            return dt.strftime(datefmt)
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    def format(self, record: logging.LogRecord) -> str:
        if not getattr(record, "trace_id", None):
            record.trace_id = _log_trace_id.get() or "-"
        formatted = super().format(record)
        return _redact_log_text(formatted)


def _build_file_handler(path: str, level: int = logging.INFO) -> RotatingFileHandler:
    handler = RotatingFileHandler(
        filename=path,
        maxBytes=DEFAULT_LOG_MAX_BYTES,
        backupCount=DEFAULT_LOG_BACKUP_COUNT,
        encoding="utf-8",
    )
    handler.setLevel(level)
    handler.setFormatter(MskFormatter(_LOG_FORMAT))
    return handler


def _configure_named_logger(name: str, filename: str, level: int = logging.INFO):
    logger = logging.getLogger(name)
    logger.setLevel(level)
    logger.propagate = True

    file_path = os.path.join(LOG_DIR, filename)
    if not any(isinstance(h, RotatingFileHandler) and getattr(h, "baseFilename", "").endswith(filename) for h in logger.handlers):
        logger.addHandler(_build_file_handler(file_path, level=level))


def setup_logging():
    global _configured
    if _configured:
        return

    os.makedirs(LOG_DIR, exist_ok=True)

    root = logging.getLogger()
    root.setLevel(logging.INFO)

    if not any(isinstance(h, logging.StreamHandler) and not isinstance(h, RotatingFileHandler) for h in root.handlers):
        console = logging.StreamHandler()
        console.setLevel(logging.INFO)
        console.setFormatter(MskFormatter(_LOG_FORMAT))
        root.addHandler(console)

    if not any(isinstance(h, RotatingFileHandler) and getattr(h, "baseFilename", "").endswith("bot.log") for h in root.handlers):
        root.addHandler(_build_file_handler(os.path.join(LOG_DIR, "bot.log")))
    if not any(isinstance(h, RotatingFileHandler) and getattr(h, "baseFilename", "").endswith("errors.log") for h in root.handlers):
        root.addHandler(_build_file_handler(os.path.join(LOG_DIR, "errors.log"), level=logging.ERROR))

    _configure_named_logger("ai", "ai.log")
    _configure_named_logger("funnel", "funnel.log")
    _configure_named_logger("payments", "payments.log")
    _configure_named_logger("webhook", "webhook.log")
    _configure_named_logger("vector", "vector.log")

    _configured = True


def get_logger(name: str) -> logging.Logger:
    setup_logging()
    return logging.getLogger(name)
