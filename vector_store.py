import os
import time

import chromadb
from logging_config import get_logger

PRIMARY_CHROMA_PATH = os.getenv("CHROMA_DB_PATH", "./chroma_db")
COLLECTION_NAME = "knowledge_base"
CHROMA_RETRY_COOLDOWN_SEC = 60.0

_collection = None
_active_path = None
_last_init_failure_monotonic: float | None = None
_last_init_error: str | None = None
logger = get_logger("vector")


def reset_collection_cache() -> None:
    """Reset cached Chroma collection handle (for recovery or isolated tests)."""
    global _collection, _active_path, _last_init_failure_monotonic, _last_init_error
    _collection = None
    _active_path = None
    _last_init_failure_monotonic = None
    _last_init_error = None


def get_collection(*, force_retry: bool = False):
    global _collection, _active_path, _last_init_failure_monotonic, _last_init_error

    if _collection is not None:
        return _collection

    now_mono = time.monotonic()
    if (
        not force_retry
        and _last_init_failure_monotonic is not None
        and (now_mono - _last_init_failure_monotonic) < CHROMA_RETRY_COOLDOWN_SEC
    ):
        return None

    path = PRIMARY_CHROMA_PATH
    try:
        os.makedirs(path, exist_ok=True)
        client = chromadb.PersistentClient(path=path)
        _collection = client.get_or_create_collection(name=COLLECTION_NAME)
        _active_path = path
        _last_init_failure_monotonic = None
        _last_init_error = None
        return _collection
    except Exception as exc:
        _last_init_failure_monotonic = now_mono
        _last_init_error = type(exc).__name__
        logger.critical(
            "Chroma vector store initialization failed at %s (no silent split-brain fallback; retry in %.0fs): error_type=%s",
            path,
            CHROMA_RETRY_COOLDOWN_SEC,
            type(exc).__name__,
            exc_info=True,
        )
        return None


def get_active_path():
    return _active_path


def get_vector_store_status() -> dict:
    return {
        "ready": _collection is not None,
        "path": _active_path or PRIMARY_CHROMA_PATH,
        "last_error": _last_init_error,
    }
