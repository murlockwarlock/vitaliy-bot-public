"""Persistent SQLAlchemy-backed FSM storage for aiogram (SQLite & PostgreSQL compatible).

Eliminates loss of active user chat, funnel, journal, and test FSM states across bot restarts
without requiring external services like Redis.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Any, Dict, Optional

from aiogram.fsm.state import State
from aiogram.fsm.storage.base import BaseStorage, StateType, StorageKey
from sqlalchemy import select

from database import FSMStateRecord, async_session_maker, dialect_upsert

logger = logging.getLogger("fsm_storage")


def _serialize_storage_key(key: StorageKey) -> str:
    thread_part = "" if key.thread_id is None else str(key.thread_id)
    destiny_part = key.destiny or "default"
    return f"{key.bot_id}:{key.chat_id}:{key.user_id}:{thread_part}:{destiny_part}"


def _normalize_state(state: StateType) -> Optional[str]:
    if state is None:
        return None
    if isinstance(state, State):
        return state.state
    return str(state)


class SQLAlchemyFSMStorage(BaseStorage):
    """Durable FSM storage backed by the `fsm_states` table via SQLAlchemy AsyncSession."""

    def __init__(self, session_maker=None) -> None:
        self._session_maker = session_maker

    def _get_session_maker(self):
        return self._session_maker or async_session_maker

    async def set_state(self, key: StorageKey, state: StateType = None) -> None:
        raw_key = _serialize_storage_key(key)
        state_str = _normalize_state(state)
        now = datetime.utcnow()
        sm = self._get_session_maker()
        async with sm() as session:
            stmt = (
                dialect_upsert(session, FSMStateRecord)
                .values(
                    key=raw_key,
                    state=state_str,
                    data_json="{}",
                    updated_at=now,
                )
                .on_conflict_do_update(
                    index_elements=["key"],
                    set_={
                        "state": state_str,
                        "updated_at": now,
                    },
                )
            )
            await session.execute(stmt)
            await session.commit()

    async def get_state(self, key: StorageKey) -> Optional[str]:
        raw_key = _serialize_storage_key(key)
        sm = self._get_session_maker()
        async with sm() as session:
            return await session.scalar(
                select(FSMStateRecord.state).where(FSMStateRecord.key == raw_key)
            )

    async def set_data(self, key: StorageKey, data: Dict[str, Any]) -> None:
        raw_key = _serialize_storage_key(key)
        now = datetime.utcnow()
        try:
            serialized = json.dumps(dict(data or {}), ensure_ascii=False, default=str)
        except Exception as exc:
            logger.warning("Failed to serialize FSM data for key=%s: %s", raw_key, type(exc).__name__)
            serialized = "{}"
        sm = self._get_session_maker()
        async with sm() as session:
            stmt = (
                dialect_upsert(session, FSMStateRecord)
                .values(
                    key=raw_key,
                    state=None,
                    data_json=serialized,
                    updated_at=now,
                )
                .on_conflict_do_update(
                    index_elements=["key"],
                    set_={
                        "data_json": serialized,
                        "updated_at": now,
                    },
                )
            )
            await session.execute(stmt)
            await session.commit()

    async def get_data(self, key: StorageKey) -> Dict[str, Any]:
        raw_key = _serialize_storage_key(key)
        sm = self._get_session_maker()
        async with sm() as session:
            raw_json = await session.scalar(
                select(FSMStateRecord.data_json).where(FSMStateRecord.key == raw_key)
            )
        if not raw_json:
            return {}
        try:
            parsed = json.loads(raw_json)
            return parsed if isinstance(parsed, dict) else {}
        except (TypeError, ValueError):
            return {}

    async def close(self) -> None:
        return None
