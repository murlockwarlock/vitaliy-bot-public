import json
import logging
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from sqlalchemy import BigInteger, Column, DateTime, ForeignKey, Integer, String, Text, UniqueConstraint, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from database import Base

logger = logging.getLogger("automation_engine")

DATA_BLOCK_RE = re.compile(
    r"(?P<fence_open>(?:```[a-zA-Z0-9_-]*\s*)?)"
    r"(?:(?P<xml><DATA(?:\s[^>]*)?>(?P<xml_content>.*?)</DATA>)"
    r"|(?P<square>\[DATA(?:\s[^\]]*)?\](?P<square_content>.*?)\[/DATA\]))"
    r"(?P<fence_close>(?:\s*```)?)"
    r"|(?P<fenced_data>```\s*DATA\b[^\n]*\n(?P<fenced_content>.*?)\n?```)",
    re.DOTALL | re.IGNORECASE,
)
SELF_CLOSING_DATA_RE = re.compile(r"<DATA(?:\s[^>]*)?/>|\[DATA(?:\s[^\]]*)?/\]", re.IGNORECASE)
UNMATCHED_DATA_OPENER_RE = re.compile(
    r"(?P<fence>(?:```[a-zA-Z0-9_-]*\s*)?)"
    r"(?P<tag><DATA(?:\s[^>]*)?>(?!.*</DATA>)|\[DATA(?:\s[^\]]*)?\](?!.*\[/DATA\])|```\s*DATA\b[^\n]*(?!.*```))",
    re.DOTALL | re.IGNORECASE,
)

MAX_METADATA_DEPTH = 5
MAX_METADATA_KEYS = 50
MAX_METADATA_VALUE_CHARS = 1000
MAX_STEP_NAME_CHARS = 64
MAX_EVENTS_PER_BLOCK = 10
_SAFE_EVENT_NAME_RE = re.compile(r"^[a-zA-Z0-9_:\-]{1,64}$")

# Mandatory safety events that LLM <DATA> blocks are ALWAYS authorized to emit across all scopes/topics.
MANDATORY_LLM_ALLOWED_EVENTS = frozenset({"crisis_detected", "clinical_detected"})

# System-only UI / internal parser events that an LLM MUST NEVER be allowed to forge via <DATA>
# even when active AutomationHandler rows exist for them in DB (AI-014).
SYSTEM_ONLY_AUTOMATION_EVENTS = frozenset({"offer_requested", "signup_clicked", "parse_failed"})


async def get_allowed_llm_events(
    session: AsyncSession,
    *,
    scope: str,
    topic_slug: Optional[str] = None,
    extra_allowed_events: Optional[Sequence[str]] = None,
) -> Set[str]:
    """Compute the normalized set of automation events an LLM is authorized to emit for (scope, topic_slug)."""
    allowed: Set[str] = set(MANDATORY_LLM_ALLOWED_EVENTS)

    stmt = select(AutomationHandler.event_name).where(
        AutomationHandler.is_active == 1,
        AutomationHandler.event_name.is_not(None),
        AutomationHandler.scope.in_(("global", scope)),
    )
    if topic_slug:
        stmt = stmt.where(
            or_(AutomationHandler.topic_slug.is_(None), AutomationHandler.topic_slug == topic_slug)
        )
    else:
        stmt = stmt.where(AutomationHandler.topic_slug.is_(None))

    for raw_name in (await session.scalars(stmt)).all():
        norm = str(raw_name or "").strip().lower()
        if norm and _SAFE_EVENT_NAME_RE.match(norm) and norm not in SYSTEM_ONLY_AUTOMATION_EVENTS:
            allowed.add(norm)

    if extra_allowed_events:
        for raw_name in extra_allowed_events:
            norm = str(raw_name or "").strip().lower()
            if norm and _SAFE_EVENT_NAME_RE.match(norm) and norm not in SYSTEM_ONLY_AUTOMATION_EVENTS:
                allowed.add(norm)

    return allowed


@dataclass(frozen=True)
class AutomationApplyResult:
    state_changed: bool
    previous_step: Optional[str]
    current_step: Optional[str]
    events: Tuple[str, ...]
    metadata: Dict[str, Any]


class AutomationConversationState(Base):
    """Current automation state per user and dialogue scope."""
    __tablename__ = 'automation_conversation_states'

    id = Column(Integer, primary_key=True, autoincrement=True)
    user_id = Column(BigInteger, ForeignKey('users.id', ondelete='CASCADE'), nullable=False, index=True)
    dialogue_id = Column(Integer, default=1, nullable=False, index=True)
    scope = Column(String, default='main', nullable=False, index=True)  # 'main', 'topic', 'funnel', 'global'
    topic_slug = Column(String, nullable=True, index=True)
    current_step = Column(String, nullable=True, index=True)
    metadata_json = Column(Text, default='{}', nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, nullable=False)

    __table_args__ = (
        UniqueConstraint('user_id', 'dialogue_id', 'scope', 'topic_slug', name='uq_automation_state_scope'),
    )


class AutomationStepTransition(Base):
    """Append-only audit trail of state transitions for analytics and funnel drop-off tracking."""
    __tablename__ = 'automation_step_transitions'

    id = Column(Integer, primary_key=True, autoincrement=True)
    user_id = Column(BigInteger, ForeignKey('users.id', ondelete='CASCADE'), nullable=False, index=True)
    dialogue_id = Column(Integer, default=1, nullable=False)
    scope = Column(String, default='main', nullable=False, index=True)
    topic_slug = Column(String, nullable=True, index=True)
    previous_step = Column(String, nullable=True)
    current_step = Column(String, nullable=False, index=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False, index=True)


class AutomationHandler(Base):
    """Generic event-driven action handler."""
    __tablename__ = 'automation_handlers'

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String, nullable=False)
    scope = Column(String, default='global', nullable=False, index=True)  # 'global', 'main', 'topic', 'funnel'
    topic_slug = Column(String, nullable=True, index=True)
    event_name = Column(String, nullable=True, index=True)
    trigger_step = Column(String, nullable=True, index=True)
    action_type = Column(String, nullable=False)  # 'send_admin_message', 'send_user_message', 'set_metadata'
    action_payload_json = Column(Text, default='{}', nullable=False)
    recipient_ids_json = Column(Text, nullable=True)
    is_active = Column(Integer, default=1, nullable=False)  # 1 = active, 0 = inactive
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)


class AutomationActionExecution(Base):
    """Idempotency log for executed automation actions."""
    __tablename__ = 'automation_action_executions'

    id = Column(Integer, primary_key=True, autoincrement=True)
    execution_key = Column(String, unique=True, nullable=False, index=True)
    user_id = Column(BigInteger, ForeignKey('users.id', ondelete='CASCADE'), nullable=False, index=True)
    handler_id = Column(Integer, ForeignKey('automation_handlers.id', ondelete='CASCADE'), nullable=False, index=True)
    event_name = Column(String, nullable=True)
    status = Column(String, default='claimed', nullable=False)
    claim_token = Column(String(64), nullable=True)
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=True)


def extract_service_data(text: Optional[str]) -> Tuple[str, List[Dict[str, Any]], int]:
    """Extracts <DATA> JSON blocks and strips them from user-visible text.

    Returns: (clean_visible_text, list_of_payload_dicts, invalid_block_count)
    Never breaks conversation flow even if JSON is corrupted.
    """
    raw_text = text or ""
    blocks: List[Dict[str, Any]] = []
    invalid_count = 0

    for match in DATA_BLOCK_RE.finditer(raw_text):
        content = (
            match.group("xml_content")
            or match.group("square_content")
            or match.group("fenced_content")
            or ""
        )
        content = content.strip()
        try:
            payload = json.loads(content)
            if isinstance(payload, dict):
                blocks.append(payload)
            else:
                invalid_count += 1
                logger.warning("Ignored non-dict <DATA> block type=%s", type(payload).__name__)
        except Exception as exc:
            invalid_count += 1
            logger.warning("Failed to parse <DATA> JSON block: %s", type(exc).__name__)

    # Strip out data blocks
    visible = DATA_BLOCK_RE.sub("", raw_text)
    visible = SELF_CLOSING_DATA_RE.sub("", visible)

    unmatched = UNMATCHED_DATA_OPENER_RE.search(visible)
    if unmatched:
        visible = visible[:unmatched.start()]
        invalid_count += 1

    visible = re.sub(r"</?DATA(?:\s[^>]*)?>|\[/?DATA(?:\s[^\]]*)?\]", "", visible, flags=re.IGNORECASE)
    visible = re.sub(r"[ \t]+\n", "\n", visible)
    visible = re.sub(r"\n{3,}", "\n\n", visible).strip()

    return visible, blocks, invalid_count


def _sanitize_metadata_value(value: Any, *, depth: int = 0) -> Any:
    if depth >= MAX_METADATA_DEPTH:
        return str(value)[:MAX_METADATA_VALUE_CHARS] if value is not None else None
    if isinstance(value, dict):
        sanitized: Dict[str, Any] = {}
        for idx, (k, v) in enumerate(value.items()):
            if idx >= MAX_METADATA_KEYS:
                break
            key_str = str(k).strip()[:64]
            if not key_str:
                continue
            sanitized[key_str] = _sanitize_metadata_value(v, depth=depth + 1)
        return sanitized
    if isinstance(value, list):
        return [_sanitize_metadata_value(item, depth=depth + 1) for item in value[:25]]
    if isinstance(value, str):
        return value[:MAX_METADATA_VALUE_CHARS]
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return str(value)[:MAX_METADATA_VALUE_CHARS]


def merge_metadata(existing: Dict[str, Any], incoming: Dict[str, Any], *, _depth: int = 0) -> Dict[str, Any]:
    """Recursively merges dictionary metadata with strict depth and key bounds."""
    if _depth >= MAX_METADATA_DEPTH:
        return dict(existing)
    result = dict(existing)
    for key, value in incoming.items():
        key_str = str(key).strip()[:64]
        if not key_str:
            continue
        if len(result) >= MAX_METADATA_KEYS and key_str not in result:
            break
        if isinstance(value, dict) and isinstance(result.get(key_str), dict):
            result[key_str] = merge_metadata(result[key_str], value, _depth=_depth + 1)
        else:
            result[key_str] = _sanitize_metadata_value(value, depth=_depth + 1)
    return result


async def apply_automation_data(
    session: AsyncSession,
    *,
    user_id: int,
    dialogue_id: int = 1,
    scope: str = "main",
    topic_slug: Optional[str] = None,
    payload: Dict[str, Any],
    allowed_events: Optional[Sequence[str]] = None,
) -> AutomationApplyResult:
    """Applies extracted automation data to conversation state and records step transitions.

    - current_step is updated if changed, appending an immutable transition record.
    - metadata is deeply merged.
    - events are returned for downstream handler dispatch.
    """
    state = await session.scalar(
        select(AutomationConversationState).where(
            AutomationConversationState.user_id == user_id,
            AutomationConversationState.dialogue_id == dialogue_id,
            AutomationConversationState.scope == scope,
            AutomationConversationState.topic_slug == topic_slug,
        )
    )

    if not state:
        state = AutomationConversationState(
            user_id=user_id,
            dialogue_id=dialogue_id,
            scope=scope,
            topic_slug=topic_slug,
            current_step=None,
            metadata_json='{}',
            updated_at=datetime.utcnow(),
        )
        session.add(state)
        await session.flush()

    previous_step = state.current_step

    # Extract new step from payload (bounded length, no control chars)
    incoming_step: Optional[str] = None
    current_state_dict = payload.get("current_state")
    if isinstance(current_state_dict, dict):
        step_val = current_state_dict.get("current_step") or current_state_dict.get("step")
        if step_val:
            incoming_step = re.sub(r"[\r\n\t]+", " ", str(step_val)).strip()[:MAX_STEP_NAME_CHARS]
    elif "current_step" in payload and payload["current_step"] is not None:
        incoming_step = re.sub(r"[\r\n\t]+", " ", str(payload["current_step"])).strip()[:MAX_STEP_NAME_CHARS]

    state_changed = False
    if incoming_step and incoming_step != previous_step:
        state.current_step = incoming_step
        state_changed = True
        # Record append-only transition for analytics
        transition = AutomationStepTransition(
            user_id=user_id,
            dialogue_id=dialogue_id,
            scope=scope,
            topic_slug=topic_slug,
            previous_step=previous_step,
            current_step=incoming_step,
            created_at=datetime.utcnow(),
        )
        session.add(transition)

    # Merge incoming metadata
    existing_meta = {}
    try:
        existing_meta = json.loads(state.metadata_json or '{}')
    except Exception as exc:
        logger.warning(
            "Corrupted automation metadata_json reset to empty dict user_id=%s err=%s",
            user_id,
            type(exc).__name__,
        )

    incoming_meta = payload.get("metadata")
    if isinstance(incoming_meta, dict):
        merged = merge_metadata(existing_meta, incoming_meta)
        state.metadata_json = json.dumps(merged, ensure_ascii=False)
        existing_meta = merged

    state.updated_at = datetime.utcnow()

    # Extract events: enforce format, system-only denylist, and scope+topic allowlist without logging raw private text (AI-014)
    raw_events = payload.get("events") or []
    events_list: List[str] = []
    if isinstance(raw_events, list) and raw_events:
        authorized_events = await get_allowed_llm_events(
            session,
            scope=scope,
            topic_slug=topic_slug,
            extra_allowed_events=allowed_events,
        )
        seen_normalized: Set[str] = set()
        for e in raw_events:
            if len(events_list) >= MAX_EVENTS_PER_BLOCK:
                break
            candidate = None
            if isinstance(e, str) and e.strip():
                candidate = e.strip()
            elif isinstance(e, dict) and e.get("name"):
                candidate = str(e["name"]).strip()
            if not candidate:
                continue
            if not _SAFE_EVENT_NAME_RE.match(candidate):
                logger.warning(
                    "Rejected automation event user_id=%s scope=%s topic=%s reason=invalid_format event_len=%d",
                    user_id,
                    scope,
                    topic_slug or "none",
                    len(candidate),
                )
                continue
            normalized = candidate.lower()
            if normalized in SYSTEM_ONLY_AUTOMATION_EVENTS:
                logger.warning(
                    "Rejected automation event user_id=%s scope=%s topic=%s reason=system_only_event event_len=%d",
                    user_id,
                    scope,
                    topic_slug or "none",
                    len(candidate),
                )
                continue
            if normalized not in authorized_events:
                logger.warning(
                    "Rejected automation event user_id=%s scope=%s topic=%s reason=unauthorized_for_scope event_len=%d",
                    user_id,
                    scope,
                    topic_slug or "none",
                    len(candidate),
                )
                continue
            if normalized in seen_normalized:
                continue
            seen_normalized.add(normalized)
            events_list.append(candidate)

    return AutomationApplyResult(
        state_changed=state_changed,
        previous_step=previous_step,
        current_step=state.current_step,
        events=tuple(events_list),
        metadata=existing_meta,
    )


async def get_stage_analytics(
    session: AsyncSession,
    *,
    scope: Optional[str] = None,
    topic_slug: Optional[str] = None,
) -> Dict[str, Any]:
    """Calculates funnel/stage analytics:

    - Total transitions count
    - Count of users who reached each step
    - Count of users currently sitting on each step
    """
    q_transitions = select(
        AutomationStepTransition.current_step,
        func.count(AutomationStepTransition.id).label("transitions_count"),
        func.count(func.distinct(AutomationStepTransition.user_id)).label("unique_users_reached"),
    )
    if scope:
        q_transitions = q_transitions.where(AutomationStepTransition.scope == scope)
    if topic_slug:
        q_transitions = q_transitions.where(AutomationStepTransition.topic_slug == topic_slug)
    q_transitions = q_transitions.group_by(AutomationStepTransition.current_step)

    res_transitions = await session.execute(q_transitions)
    reached_stats = {
        row.current_step: {
            "transitions": row.transitions_count,
            "users_reached": row.unique_users_reached,
        }
        for row in res_transitions
    }

    q_current = select(
        AutomationConversationState.current_step,
        func.count(AutomationConversationState.user_id).label("current_users"),
    ).where(AutomationConversationState.current_step.is_not(None))
    if scope:
        q_current = q_current.where(AutomationConversationState.scope == scope)
    if topic_slug:
        q_current = q_current.where(AutomationConversationState.topic_slug == topic_slug)
    q_current = q_current.group_by(AutomationConversationState.current_step)

    res_current = await session.execute(q_current)
    current_stats = {row.current_step: row.current_users for row in res_current}

    all_steps = sorted(set(reached_stats.keys()) | set(current_stats.keys()))
    stages = []
    for step in all_steps:
        r = reached_stats.get(step, {"transitions": 0, "users_reached": 0})
        stages.append({
            "step": step,
            "users_reached": r["users_reached"],
            "transitions": r["transitions"],
            "users_currently_at_step": current_stats.get(step, 0),
        })

    return {
        "scope": scope or "all",
        "topic_slug": topic_slug or "all",
        "total_active_stages": len(stages),
        "stages": stages,
    }
