import asyncio
import csv
import html
import io
import json
import math
import os
import re
import secrets
import shutil
import struct
import subprocess
import tempfile
import weakref
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlencode, urlparse, urlunparse, parse_qsl

from aiogram import Router, F, Bot
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    ReplyKeyboardMarkup,
    KeyboardButton,
    ReplyKeyboardRemove,
    BufferedInputFile,
    LinkPreviewOptions,
)
from aiogram.utils.deep_linking import decode_payload
from aiogram.utils.keyboard import InlineKeyboardBuilder
from sqlalchemy import select, func, delete, update
from sqlalchemy.orm import selectinload
from time_utils import msk_now, format_msk, next_allowed_reminder_at

import keyboards as kb
from ai_dialogue_service import (
    allocate_global_dialogue_id,
    claim_telegram_message_once,
    get_user_chat_lock,
    release_telegram_message_claim,
)
from ai_integration import get_ai_response_for_topic, is_ai_error_response
from automation_events import schedule_automation_events
from crisis_safety import (
    automatic_send_allowed,
    crisis_contacts_keyboard as safety_crisis_contacts_keyboard,
    crisis_was_detected_in_turn,
    get_crisis_contacts_text,
    handle_incoming_crisis_message,
    is_crisis_active,
    mark_crisis_detected,
    send_crisis_contacts_if_active,
)
from menu_service import configured_internal_menu_markup
from funnel_response import FunnelParseError, parse_funnel_analysis, render_funnel_fallback_text
from content_service import (
    get_content as cs_get_content,
    get_text as cs_get_text,
    get_button as cs_get_button,
    get_link as cs_get_link,
    invalidate_content_cache,
)
from admin_html_preview import truncate_html_preview
from admin_roles import (
    AdminRole,
    get_admin_role,
    install_admin_route_guards,
    permission_for_callback,
    role_has_permission,
)
from database import (
    AIConfig,
    Content,
    ContentMedia,
    FunnelConfig,
    FunnelEvent,
    FunnelLanding,
    FunnelMeditation,
    FunnelState,
    Message as DBMessage,
    AdminNavigationContext,
    PaymentConfig,
    Topic,
    User,
    async_session_maker,
)
from logging_config import get_logger

router = Router()
logger = get_logger("bot")
funnel_logger = get_logger("funnel")
_FUNNEL_FOLLOWUP_LOCKS = weakref.WeakKeyDictionary()


async def _clear_admin_client_context(state: FSMContext | None) -> str:
    return_callback = "admin_clients_list_0"
    preserved = {}
    if state is not None:
        data = await state.get_data()
        return_callback = data.get("admin_client_return_callback", return_callback)
        for key in (
            "admin_client_return_callback",
            "admin_client_parent_callback",
            "client_search_query",
            "admin_client_search_reset_callback",
            "admin_client_search_reset_query",
            "admin_client_navigation_token",
        ):
            if key in data:
                preserved[key] = data[key]
        await state.clear()
        if preserved:
            await state.update_data(**preserved)
    return return_callback


async def _admin_client_context_return(callback: CallbackQuery, state: FSMContext | None) -> str | None:
    callback_data = getattr(callback, "data", "") or ""
    context_value = callback_data.rsplit(":", 1)[1] if ":" in callback_data else None
    if not context_value or not re.fullmatch(r"clientctx_[0-9a-f]{16}", context_value):
        return await _clear_admin_client_context(state)

    async with async_session_maker() as session:
        context = await session.get(AdminNavigationContext, context_value.removeprefix("clientctx_"))
    if context is None:
        return None
    if context.admin_id != callback.from_user.id:
        return None
    if context.chat_id != getattr(getattr(callback.message, "chat", None), "id", 0):
        return None
    if context.message_id != getattr(callback.message, "message_id", 0):
        return None

    return_callback = f"{context.return_callback}:{context_value}"
    if state is not None:
        await state.clear()
        await state.update_data(
            admin_client_return_callback=context.return_callback,
            admin_client_parent_callback=context.parent_callback or "admin_panel",
            client_search_query=context.search_query,
            admin_client_search_reset_callback=context.reset_callback,
            admin_client_search_reset_query=context.reset_query,
            admin_client_navigation_token=context_value,
        )
    return return_callback


def _funnel_followup_lock():
    loop = asyncio.get_running_loop()
    lock = _FUNNEL_FOLLOWUP_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _FUNNEL_FOLLOWUP_LOCKS[loop] = lock
    return lock


async def _before_funnel_followup_send(user_id: int):
    async with async_session_maker() as session:
        return not await automatic_send_allowed(session, user_id, "funnel_followup")

ACTIVE_FUNNEL_STAGES = {
    "intro",
    "choice",
    "meditation_card",
    "listening",
    "waiting_reflection",
    "post_analysis",
    "vitaly_method",
    "strategy_offer",
    "strategy_faq",
    "strategy_chat",
    "objection_chat",
}

FUNNEL_STAGE_LABELS = {
    "idle": "Не запущена",
    "intro": "Старт воронки",
    "choice": "Выбор практики",
    "meditation_card": "Карточка практики",
    "listening": "Прослушивание практики",
    "waiting_reflection": "Ожидается ответ после практики",
    "post_analysis": "После разбора ИИ",
    "vitaly_method": "Блок о методе Виталия",
    "strategy_offer": "Оффер стратегической сессии",
    "strategy_faq": "FAQ по стратегической сессии",
    "strategy_chat": "Диалог по стратегической сессии",
    "objection_chat": "Диалог по возражениям",
    "landing_admin": "Заявка с лендинга",
    "admin_reset": "Сброшена администратором",
}

LANDING_STATUS_LABELS = {
    "paid": "Оплачено",
    "form_submitted": "Анкета заполнена",
    "opened": "Открыта",
    "failed": "Не оплачена",
}


def human_funnel_stage(stage: str | None) -> str:
    if not stage:
        return "Не запущена"
    return FUNNEL_STAGE_LABELS.get(stage, stage.replace("_", " ").capitalize())


def human_landing_status(status: str | None) -> str:
    if not status:
        return "Нет данных"
    return LANDING_STATUS_LABELS.get(status, status.replace("_", " ").capitalize())

STATS_PERIODS = {
    "7": ("7 дней", 7),
    "30": ("30 дней", 30),
    "90": ("90 дней", 90),
    "all": ("За всё время", None),
}
LANDING_STATUS_FILTERS = {
    "all": "Все",
    "opened": "Открытые",
    "form_submitted": "Заполненные анкеты",
    "paid": "Оплаченные",
    "failed": "Проблемные",
}

FUNNEL_ANALYTICS_PRIMARY_STAGES = (
    ("starts", "funnel_started"),
    ("choices", "choice_opened"),
    ("selected", "meditation_started"),
    ("reflections", "reflection_submitted"),
    ("analyses", "analysis_sent"),
    ("bridge_shown", "bridge_shown"),
    ("offer_requested", "offer_requested"),
    ("signup_clicked", "signup_clicked"),
    ("landing", "landing_open_requested"),
    ("forms", "landing_form_submitted"),
    ("paid", "landing_paid"),
)
FUNNEL_ANALYTICS_STATUS_EVENT_ALIASES = {
    "landing_marked_form_submitted": "forms",
    "landing_marked_paid": "paid",
}
FUNNEL_ANALYTICS_LANDING_STATUS_EVENTS = {
    "landing_form_submitted": "form_submitted",
    "landing_marked_form_submitted": "form_submitted",
    "landing_paid": "paid",
    "landing_marked_paid": "paid",
    "landing_opened": "opened",
    "landing_marked_opened": "opened",
    "landing_failed": "failed",
    "landing_marked_failed": "failed",
    "landing_refunded": "refunded",
    "landing_marked_refunded": "refunded",
    "landing_partial": "partial",
    "landing_marked_partial": "partial",
}
FUNNEL_ANALYTICS_BRANCH_STAGES = (
    ("strategy", "strategy_chat_started"),
    ("objections", "objection_chat_started"),
)
FUNNEL_ANALYTICS_SUPPORT_EVENTS = {
    "post_analysis_offer_opened",
    "strategy_offer_opened",
    "strategy_faq_opened",
    "followup_sent",
    "resume_menu_opened",
    "resume_direct",
}
FUNNEL_ANALYTICS_JOURNEY_BOUNDARY_EVENTS = {
    "return_to_main",
    "resume_menu_opened",
}
FUNNEL_ANALYTICS_EVENT_TYPES = (
    {
        event_type
        for _, event_type in (*FUNNEL_ANALYTICS_PRIMARY_STAGES, *FUNNEL_ANALYTICS_BRANCH_STAGES)
    }
    | FUNNEL_ANALYTICS_SUPPORT_EVENTS
    | set(FUNNEL_ANALYTICS_STATUS_EVENT_ALIASES)
    | set(FUNNEL_ANALYTICS_LANDING_STATUS_EVENTS)
    | FUNNEL_ANALYTICS_JOURNEY_BOUNDARY_EVENTS
)
FUNNEL_ANALYTICS_STAGE_BY_EVENT = {
    event_type: stage
    for stage, event_type in (*FUNNEL_ANALYTICS_PRIMARY_STAGES, *FUNNEL_ANALYTICS_BRANCH_STAGES)
}
FUNNEL_ANALYTICS_STAGE_BY_EVENT.update(
    {event_type: stage for event_type, stage in FUNNEL_ANALYTICS_STATUS_EVENT_ALIASES.items()}
)
FUNNEL_ANALYTICS_PREREQUISITES = {
    "starts": (),
    "choices": ("starts",),
    "selected": ("choices",),
    "reflections": ("selected",),
    "analyses": ("reflections",),
    "bridge_shown": ("analyses",),
    "offer_requested": ("analyses",),
    "strategy": (("analyses", "post_analysis_offer_opened"),),
    "objections": (("analyses", "strategy_offer_opened"),),
    "signup_clicked": (("offer_requested", "strategy", "objections"),),
    "landing": ("signup_clicked",),
    "forms": ("landing",),
    "paid": ("landing",),
}


class ProfileStates(StatesGroup):
    waiting_name = State()
    waiting_gender = State()


class FunnelStates(StatesGroup):
    waiting_reflection = State()
    post_analysis = State()
    strategy_chat = State()
    objection_chat = State()


class FunnelAdminStates(StatesGroup):
    edit_content = State()
    edit_content_url = State()
    set_page_size = State()
    set_meditation_timeout = State()
    set_nurture_intervals = State()
    set_first_reminder = State()
    set_next_reminder = State()
    set_resume_hours = State()
    add_title = State()
    add_duration = State()
    add_short = State()
    add_full = State()
    add_url = State()
    add_media = State()
    edit_meditation_text = State()
    edit_meditation_media = State()


def quick_nav_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="Главное меню"), KeyboardButton(text="Практики")],
            [KeyboardButton(text="Стратегическая сессия"), KeyboardButton(text="Настройки")],
        ],
        resize_keyboard=True,
    )


async def get_content(key: str):
    return await cs_get_content(key)


async def get_button_content(key: str, default_text: str, default_url: str):
    content = await cs_get_content(key)
    text = content.button_text if content and content.button_text else default_text
    url = content.link_url if content and content.link_url else default_url
    return text, url


def append_query_params(url: str, params: dict[str, str]) -> str:
    parsed = urlparse(url)
    query = dict(parse_qsl(parsed.query, keep_blank_values=True))
    query.update({k: v for k, v in params.items() if v is not None})
    return urlunparse(parsed._replace(query=urlencode(query)))


async def is_admin_user(user_id: int) -> bool:
    return await get_admin_role(user_id) is not None


def parse_start_action(args: str | None):
    if not args:
        return None, None

    raw_value = args.strip()
    candidates = [raw_value]
    try:
        decoded = decode_payload(raw_value)
        if decoded and decoded != raw_value:
            candidates.append(decoded)
    except Exception:
        pass

    for candidate in candidates:
        value = candidate.strip()
        low = value.lower()
        if value.isdigit():
            return "referral", int(value)
        if low in {"practice", "funnel", "hypno", "hypnosis", "hypnosession", "meditation"}:
            return "funnel", None
        if low.startswith("practice_") or low.startswith("funnel_"):
            return "funnel", None

    return None, None


def resolve_bot(target, explicit_bot=None):
    if explicit_bot:
        return explicit_bot
    if hasattr(target, "bot") and target.bot:
        return target.bot
    if hasattr(target, "message") and getattr(target.message, "bot", None):
        return target.message.bot
    return None


def resolve_message_context(target):
    if hasattr(target, "message") and target.message:
        return target.message.chat.id, target.message
    return target.chat.id, target


def get_state_anchor_time(state: FunnelState) -> datetime:
    return state.last_user_action_at or state.stage_changed_at or state.started_at or msk_now()


def get_since_datetime(period_key: str) -> datetime | None:
    period_info = STATS_PERIODS.get(period_key, STATS_PERIODS["all"])
    if period_info[1] is None:
        return None
    return msk_now() - timedelta(days=period_info[1])


async def send_safe_response(chat_id: int, text: str, bot: Bot, reply_markup=None):
    from md_utils import markdown_to_html, split_html_message, remove_markdown, strip_telegram_html

    html_text = markdown_to_html(text)
    chunks = split_html_message(html_text, 4090)

    for index, chunk in enumerate(chunks):
        markup = reply_markup if index == len(chunks) - 1 else None
        try:
            await bot.send_message(
                chat_id,
                chunk,
                parse_mode="HTML",
                reply_markup=markup,
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )
        except TelegramForbiddenError:
            logger.info("Funnel response skipped: user blocked bot chat_id=%s", chat_id)
            break
        except TelegramRetryAfter as exc:
            wait_s = min(float(getattr(exc, "retry_after", 1.0) or 1.0) + 0.5, 5.0)
            await asyncio.sleep(wait_s)
            try:
                await bot.send_message(
                    chat_id,
                    chunk,
                    parse_mode="HTML",
                    reply_markup=markup,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
            except Exception as retry_exc:
                logger.error("Failed to send funnel response after RetryAfter: %s", type(retry_exc).__name__)
        except TelegramBadRequest:
            try:
                plain_chunk = strip_telegram_html(chunk) or remove_markdown(chunk)
                await bot.send_message(
                    chat_id,
                    plain_chunk[:4090],
                    reply_markup=markup,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
            except TelegramForbiddenError:
                logger.info("Funnel response skipped (plain fallback): user blocked bot chat_id=%s", chat_id)
                break
            except Exception as e:
                logger.error("Failed to send funnel response: %s", type(e).__name__)
        if index < len(chunks) - 1:
            await asyncio.sleep(0.2)


async def send_content(target, text, media=None, reply_markup=None, bot=None):
    bot = resolve_bot(target, bot)
    chat_id, message_obj = resolve_message_context(target)
    text = text or ""

    if not media and isinstance(target, CallbackQuery):
        is_text_msg = (
            getattr(message_obj, "content_type", None) == "text"
            or (hasattr(message_obj, "text") and getattr(message_obj, "text", None) is not None)
            or (hasattr(message_obj, "edit_text") and not hasattr(message_obj, "photo") and getattr(message_obj, "content_type", None) is None)
        )
        if is_text_msg and hasattr(message_obj, "edit_text"):
            try:
                await message_obj.edit_text(
                    text,
                    reply_markup=reply_markup,
                    parse_mode="HTML",
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
                return
            except TelegramBadRequest as b_err:
                b_err_msg = str(b_err).lower()
                if "message is not modified" in b_err_msg:
                    return
                if "can't parse entities" in b_err_msg or "entity" in b_err_msg:
                    try:
                        await message_obj.edit_text(
                            text,
                            reply_markup=reply_markup,
                            parse_mode=None,
                            link_preview_options=LinkPreviewOptions(is_disabled=True),
                        )
                        return
                    except TelegramBadRequest as b_err2:
                        if "message is not modified" in str(b_err2).lower():
                            return
            except Exception as e:
                if "message is not modified" in str(e).lower():
                    return

    if isinstance(target, CallbackQuery):
        try:
            await target.message.delete()
        except Exception:
            pass

    if media:
        media_obj = media[0]
        if len(text) <= 1024:
            if media_obj.file_type == "photo":
                await bot.send_photo(chat_id, media_obj.file_id, caption=text, parse_mode="HTML", reply_markup=reply_markup)
                return
            if media_obj.file_type == "video":
                await bot.send_video(chat_id, media_obj.file_id, caption=text, parse_mode="HTML", reply_markup=reply_markup)
                return
        else:
            # Текст слишком длинный для caption — медиа отдельно, текст с кнопками отдельно
            if media_obj.file_type == "photo":
                await bot.send_photo(chat_id, media_obj.file_id)
            elif media_obj.file_type == "video":
                await bot.send_video(chat_id, media_obj.file_id)
            await bot.send_message(
                chat_id,
                text,
                parse_mode="HTML",
                reply_markup=reply_markup,
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )
            return

    await bot.send_message(
        chat_id,
        text,
        parse_mode="HTML",
        reply_markup=reply_markup,
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )


async def send_crisis_aware_ai_response(
    bot: Bot,
    user_id: int,
    chat_id: int,
    text: str,
    reply_markup=None,
):
    crisis_detected_now = crisis_was_detected_in_turn(user_id)
    async with async_session_maker() as session:
        crisis_active = await is_crisis_active(session, user_id)
    await send_safe_response(chat_id, text, bot, None if crisis_active else reply_markup)
    if crisis_detected_now:
        await send_crisis_contacts_if_active(bot, user_id, chat_id)


async def _guard_crisis_commercial_path(target, bot=None, state: FSMContext | None = None) -> bool:
    user_id = target.from_user.id
    contacts_text = None
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if not user or not user.crisis_detected_at:
            return False
        funnel_state = await get_or_create_funnel_state(session, user_id)
        await cancel_nurture_campaign(session, funnel_state)
        funnel_state.is_active = False
        contacts_text = await get_crisis_contacts_text(session)
        await session.commit()

    if state is not None:
        await state.clear()
    current_bot = resolve_bot(target, bot)
    if current_bot:
        chat_id, _ = resolve_message_context(target)
        await send_safe_response(
            chat_id,
            contacts_text,
            current_bot,
            await configured_funnel_crisis_keyboard(),
        )
    return True


def _payload_preview(payload: str | None, limit: int = 240) -> str:
    if not payload:
        return "-"
    normalized = " ".join(payload.split())
    if len(normalized) <= limit:
        return normalized
    return normalized[: limit - 3] + "..."


def log_funnel_event(user_id: int, stage: str, event_type: str, meditation_id: int | None = None, payload: str | None = None):
    payload_chars = len(payload) if payload else 0
    funnel_logger.info(
        "event=%s user_id=%s stage=%s meditation_id=%s payload_chars=%s",
        event_type,
        user_id,
        stage,
        meditation_id if meditation_id is not None else "-",
        payload_chars,
    )


async def register_event(session, user_id: int, stage: str, event_type: str, meditation_id: int | None = None, payload: str | None = None):
    session.add(
        FunnelEvent(
            user_id=user_id,
            stage=stage,
            event_type=event_type,
            meditation_id=meditation_id,
            payload=payload,
        )
    )
    log_funnel_event(user_id, stage, event_type, meditation_id, payload)


async def get_resume_mode(session, state: FunnelState) -> str | None:
    if not (state.is_active and state.stage in ACTIVE_FUNNEL_STAGES):
        return None
    config = await get_funnel_config(session)
    elapsed = msk_now() - get_state_anchor_time(state)
    if elapsed >= timedelta(hours=config.resume_after_hours):
        return "menu"
    return "direct"


async def get_or_create_funnel_state(session, user_id: int) -> FunnelState:
    state = await session.get(FunnelState, user_id)
    if not state:
        state = FunnelState(user_id=user_id, stage="idle", is_active=False)
        session.add(state)
        await session.flush()
    return state


async def get_funnel_config(session) -> FunnelConfig:
    config = await session.get(FunnelConfig, 1)
    if not config:
        config = FunnelConfig(id=1)
        session.add(config)
        await session.flush()
    return config


def parse_reminder_intervals(raw_val: str | None) -> list[int]:
    if not raw_val:
        return [1, 2, 3, 7, 14]
    try:
        parts = [int(p.strip()) for p in raw_val.split(",") if p.strip()]
        return parts if parts else [1, 2, 3, 7, 14]
    except Exception:
        return [1, 2, 3, 7, 14]


async def start_nurture_campaign(session, state: FunnelState) -> bool:
    user = await session.get(User, state.user_id)
    if user and user.crisis_detected_at:
        await cancel_nurture_campaign(session, state)
        return False
    now = msk_now()
    config = await get_funnel_config(session)
    if not config.nurture_enabled:
        await cancel_nurture_campaign(session, state)
        return False
    intervals = parse_reminder_intervals(config.reminder_intervals)
    state.followup_sequence_anchor = now
    state.reminder_count = 0
    state.next_followup_at = now + timedelta(days=intervals[0])
    return True


async def schedule_next_nurture_touch(session, state: FunnelState):
    config = await get_funnel_config(session)
    intervals = parse_reminder_intervals(config.reminder_intervals)
    if state.reminder_count < len(intervals) and state.followup_sequence_anchor:
        days_offset = intervals[state.reminder_count]
        state.next_followup_at = state.followup_sequence_anchor + timedelta(days=days_offset)
    else:
        state.is_active = False
        state.next_followup_at = None
        state.stage = "completed_unconverted"
        state.followup_sequence_anchor = None


async def cancel_nurture_campaign(session, state: FunnelState):
    state.next_followup_at = None
    state.followup_sequence_anchor = None


async def set_stage(session, state: FunnelState, stage: str, *, active: bool = True, reminder_enabled: bool = False, ai_reply: str | None = None):
    config = await get_funnel_config(session)
    now = msk_now()
    state.stage = stage
    state.is_active = active
    state.stage_changed_at = now
    state.last_user_action_at = now
    state.last_ai_reply = ai_reply
    if stage in ("meditation_card", "listening"):
        if config.meditation_timeouts_enabled:
            timeout_hours = config.meditation_timeout_hours or 2.0
            state.stage_timeout_at = now + timedelta(hours=timeout_hours)
        else:
            state.stage_timeout_at = None
        state.stage_timeout_sent = False
    else:
        state.stage_timeout_at = None
        state.stage_timeout_sent = False


async def deactivate_funnel(session, user_id: int, stage: str, completed: bool = False):
    state = await get_or_create_funnel_state(session, user_id)
    state.is_active = False
    state.stage = stage
    state.meditation_id = None
    state.next_followup_at = None
    state.reminder_count = 0
    state.followup_sequence_anchor = None
    state.last_user_action_at = msk_now()
    state.last_ai_reply = None
    if completed:
        state.completed_at = msk_now()


def funnel_entry_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="Да, начнём", callback_data="funnel_intro_start")
    builder.button(text="Узнать подробнее о методе", callback_data="funnel_about_method")
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


async def configured_funnel_entry_keyboard():
    return await configured_internal_menu_markup("funnel_intro", funnel_entry_keyboard())


def resume_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="🧘 Попробовать другую практику", callback_data="funnel_resume_choice")
    builder.button(text="🎯 Узнать о стратегической сессии", callback_data="funnel_resume_sales")
    builder.button(text="📚 Полезные материалы от Виталия", callback_data="funnel_resume_materials")
    builder.adjust(1)
    return builder.as_markup()


async def configured_resume_keyboard():
    return await configured_internal_menu_markup("funnel_resume", resume_keyboard())


def reminder_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="Пройти практику", callback_data="menu_funnel_start")
    builder.button(text="Узнать о стратегической сессии", callback_data="funnel_resume_strategy")
    builder.button(text="Изучить все возможности бота", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


async def configured_reminder_keyboard():
    return await configured_internal_menu_markup("funnel_reminder", reminder_keyboard())


def meditation_card_keyboard(meditation_id: int, page: int):
    builder = InlineKeyboardBuilder()
    builder.button(text="Начать прослушивание", callback_data=f"funnel_listen_{meditation_id}")
    builder.button(text="Вернуться к выбору", callback_data=f"funnel_choice_{page}")
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


async def configured_meditation_card_keyboard(meditation_id: int, page: int):
    return await configured_internal_menu_markup(
        "funnel_card",
        meditation_card_keyboard(meditation_id, page),
        substitutions={"meditation_id": meditation_id, "page": page},
    )


def meditation_listen_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="Я прослушал(а), готов(а) продолжить", callback_data="funnel_heard")
    builder.button(text="Выбрать другую практику", callback_data="menu_funnel_start")
    builder.adjust(1)
    return builder.as_markup()


async def configured_meditation_listen_keyboard():
    return await configured_internal_menu_markup("funnel_listening", meditation_listen_keyboard())


def analysis_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="Выбрать другую практику", callback_data="menu_funnel_start")
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


async def configured_analysis_keyboard():
    return await configured_internal_menu_markup("funnel_analysis", analysis_keyboard())


def analysis_bridge_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="Разобраться глубже", callback_data="funnel_offer_requested")
    builder.button(text="Побуду с этим", callback_data="funnel_no_strategy_selected")
    builder.adjust(1)
    return builder.as_markup()


async def configured_analysis_bridge_keyboard():
    return await configured_internal_menu_markup("funnel_bridge", analysis_bridge_keyboard())


def crisis_contacts_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


async def configured_funnel_crisis_keyboard():
    return await configured_internal_menu_markup("funnel_crisis", crisis_contacts_keyboard())


def build_post_analysis_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="Да, интересно", callback_data="funnel_interest_yes")
    builder.button(text="Пока нет, спасибо", callback_data="funnel_interest_no")
    builder.adjust(1)
    return builder.as_markup()


def build_vitaly_method_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="🔎 Узнать подробнее", callback_data="funnel_show_sales")
    builder.button(text="Пока нет, спасибо", callback_data="funnel_interest_no")
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


def _filter_strategy_practice_switch(markup: InlineKeyboardMarkup, include_practice: bool) -> InlineKeyboardMarkup:
    if include_practice:
        return markup
    rows = [
        [button for button in row if button.callback_data != "menu_funnel_start"]
        for row in markup.inline_keyboard
    ]
    return InlineKeyboardMarkup(inline_keyboard=[row for row in rows if row])


def _strategy_origin_is_funnel(state: FunnelState) -> bool:
    if state.strategy_origin in {"main", "funnel"}:
        return state.strategy_origin == "funnel"
    return bool(state.meditation_id)


async def _strategy_practice_allowed(user_id: int | None) -> bool:
    if user_id is None:
        return True
    async with async_session_maker() as session:
        state = await get_or_create_funnel_state(session, user_id)
        return _strategy_origin_is_funnel(state)


async def configured_vitaly_method_keyboard(user_id: int | None = None):
    markup = await configured_internal_menu_markup("funnel_vitaly_method", build_vitaly_method_keyboard())
    return _filter_strategy_practice_switch(markup, await _strategy_practice_allowed(user_id))


def build_strategy_offer_keyboard(include_practice: bool = True):
    builder = InlineKeyboardBuilder()
    builder.button(text="Записаться на сессию", callback_data="funnel_open_landing")
    builder.button(text="У меня вопросы", callback_data="funnel_show_faq")
    builder.button(text="Хочу, но что-то останавливает", callback_data="funnel_start_objections")
    builder.button(text="Подробнее о Виталии", callback_data="funnel_vitaly_method")
    if include_practice:
        builder.button(text="Выбрать другую практику", callback_data="menu_funnel_start")
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


async def configured_strategy_offer_keyboard(include_practice: bool | None = None, user_id: int | None = None):
    if include_practice is None:
        if user_id is None:
            include_practice = True
        else:
            async with async_session_maker() as session:
                state = await get_or_create_funnel_state(session, user_id)
                include_practice = _strategy_origin_is_funnel(state)
    include_practice = bool(include_practice)
    allowed_actions = {
        "funnel_open_landing",
        "funnel_show_faq",
        "funnel_start_objections",
        "funnel_vitaly_method",
        "funnel_to_main",
    }
    if include_practice:
        allowed_actions.add("menu_funnel_start")
    markup = await configured_internal_menu_markup(
        "funnel_strategy_offer",
        build_strategy_offer_keyboard(include_practice),
        allowed_actions=allowed_actions,
    )
    if not include_practice:
        markup = _filter_strategy_practice_switch(markup, False)
    return markup


def objection_response_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="🎯 Записаться на сессию", callback_data="funnel_open_landing")
    builder.button(text="⬅️ Вернуться назад", callback_data="funnel_show_sales")
    builder.button(text="🏠 Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


async def configured_objection_response_keyboard(user_id: int | None = None):
    markup = await configured_internal_menu_markup("funnel_objection", objection_response_keyboard())
    return _filter_strategy_practice_switch(markup, await _strategy_practice_allowed(user_id))


async def build_faq_keyboard():
    text, url = await get_button_content("btn_vitaly_questions", "Задать свой вопрос Виталию", "https://t.me/NaumovVitaliy")
    builder = InlineKeyboardBuilder()
    builder.button(text="Да, записываюсь на сессию", callback_data="funnel_open_landing")
    builder.button(text=text, url=url)
    builder.button(text="Хочу понять, что меня останавливает", callback_data="funnel_start_objections")
    builder.button(text="⬅️ Вернуться назад", callback_data="funnel_show_sales")
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


async def configured_faq_keyboard(user_id: int | None = None):
    markup = await configured_internal_menu_markup("funnel_faq", await build_faq_keyboard())
    return _filter_strategy_practice_switch(markup, await _strategy_practice_allowed(user_id))


async def build_no_strategy_keyboard(include_practice: bool = True):
    channel_text, channel_url = await get_button_content("btn_vitaly_channel", "📢 Подписаться на канал", "https://t.me/lifeuspeh")
    builder = InlineKeyboardBuilder()
    builder.button(text=channel_text, url=channel_url)
    if include_practice:
        builder.button(text="Выбрать другую практику", callback_data="menu_funnel_start")
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


async def configured_no_strategy_keyboard(user_id: int | None = None, include_practice: bool | None = None):
    if include_practice is None:
        include_practice = await _strategy_practice_allowed(user_id)
    markup = await configured_internal_menu_markup(
        "funnel_no_strategy",
        await build_no_strategy_keyboard(bool(include_practice)),
    )
    return _filter_strategy_practice_switch(markup, bool(include_practice))


async def build_landing_keyboard():
    raise RuntimeError("Use build_landing_keyboard_for_user() instead")


async def build_landing_keyboard_for_user(
    user_id: int,
    *,
    origin_stage: str | None = None,
    return_callback: str | None = None,
):
    async with async_session_maker() as session:
        content = await session.get(Content, "btn_funnel_landing")
        text = content.button_text if content and content.button_text else "Записаться на сессию"
        url = content.link_url if content and content.link_url else "https://psiholog-naumov.ru/str_sesiya_tt"

        funnel_state = await get_or_create_funnel_state(session, user_id)
        effective_origin_stage = origin_stage if origin_stage is not None else funnel_state.stage
        token = secrets.token_urlsafe(18)
        landing = FunnelLanding(
            token=token,
            user_id=user_id,
            meditation_id=funnel_state.meditation_id,
            origin_stage=effective_origin_stage,
            amount=None,
            currency="RUB",
            status="opened",
            landing_url=url,
        )
        session.add(landing)
        await session.flush()

        tracked_url = append_query_params(
            url,
            {
                "bot_uid": str(user_id),
                "landing_token": token,
            },
        )
        landing.landing_url = tracked_url

        await register_event(
            session,
            user_id,
            funnel_state.stage,
            "landing_open_requested",
            meditation_id=funnel_state.meditation_id,
            payload=json.dumps({"token": token, "url": tracked_url}, ensure_ascii=False),
        )
        await session.commit()

    builder = InlineKeyboardBuilder()
    builder.button(text=text, url=tracked_url)
    back_callback = return_callback or {
        "strategy_offer": "funnel_show_sales",
        "strategy_faq": "funnel_show_faq",
        "objection_chat": "funnel_show_sales",
        "vitaly_method": "funnel_show_sales",
    }.get(landing.origin_stage, "funnel_to_main")
    builder.button(text="⬅️ Вернуться назад", callback_data=back_callback)
    builder.adjust(1)
    return builder.as_markup()


async def send_funnel_followup_message(session, bot: Bot, state: FunnelState):
    async with _funnel_followup_lock():
        claim = await session.execute(update(FunnelState).where(
            FunnelState.user_id == state.user_id, FunnelState.stage == state.stage,
            FunnelState.is_active.is_(True), FunnelState.reminder_count == state.reminder_count,
            FunnelState.next_followup_at == state.next_followup_at,
        ).values(reminder_count=state.reminder_count))
        if claim.rowcount != 1:
            await session.commit()
            return False
        result = await _send_funnel_followup_message_locked(session, bot, state)
        await session.commit()
        return result


async def _send_funnel_followup_message_locked(session, bot: Bot, state: FunnelState, *, scheduled=False):
    config = await get_funnel_config(session)
    user = await session.get(User, state.user_id)
    if (user and user.crisis_detected_at) or not config.nurture_enabled:
        await cancel_nurture_campaign(session, state)
        return False
    step_num = min(5, state.reminder_count + 1)
    content_key = f"funnel_reminder_step_{step_num}"
    content = await session.get(Content, content_key)
    nurture_defaults = {
        1: "Привет! Вчера ты завершил(а) практику осознанности. Готов(а) разобрать результаты глубже на стратегической сессии?",
        2: "Привет! Виталий Наумов подготовил разбор методик, которые помогают кратно быстрее достигать внутренних изменений. Хочешь узнать больше?",
        3: "Привет! На стратегической сессии мы пошагово разберем твой запрос и построим персональный план. Записаться?",
        4: "Привет! Прошла неделя с момента твоей первой практики. Замечаешь ли уже изменения в состоянии?",
        5: "Привет! Это финальное напоминание о возможности пройти персональную стратегическую сессию с Виталием Наумовым.",
    }
    text = content.text_content if content and content.text_content else nurture_defaults.get(step_num, "Напоминание о стратегической сессии.")
    markup = await configured_reminder_keyboard()
    if await _before_funnel_followup_send(state.user_id):
        await cancel_nurture_campaign(session, state)
        if scheduled:
            state.is_active = False
        return False
    if scheduled:
        now = msk_now()
        allowed_at = next_allowed_reminder_at(now, user.habit_timezone if user else None)
        if allowed_at > now:
            state.next_followup_at = allowed_at
            return False
    try:
        await bot.send_message(
            state.user_id,
            text,
            reply_markup=markup,
            parse_mode="HTML",
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )
    except TelegramBadRequest:
        await bot.send_message(
            state.user_id,
            text,
            reply_markup=markup,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )
    await register_event(
        session,
        state.user_id,
        state.stage,
        "followup_sent",
        meditation_id=state.meditation_id,
        payload=text[:1000],
    )
    state.reminder_count += 1
    await schedule_next_nurture_touch(session, state)
    return True


async def continue_active_funnel(target, state: FSMContext, bot=None):
    user_id = target.from_user.id
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, user_id)
        current_stage = funnel_state.stage
        meditation_id = funnel_state.meditation_id
        ai_reply = funnel_state.last_ai_reply
        await register_event(session, user_id, current_stage, "resume_direct", meditation_id=meditation_id)
        await session.commit()

    if current_stage == "intro":
        await start_funnel_intro(target, bot)
        return
    if current_stage == "choice":
        await show_meditation_choices(target, bot=bot)
        return
    if current_stage == "meditation_card" and meditation_id:
        await show_meditation_card(target, meditation_id, 0, bot)
        return
    if current_stage == "listening" and meditation_id:
        await send_meditation(target, meditation_id, bot)
        return
    if current_stage == "waiting_reflection":
        await request_reflection(target, state, bot)
        return
    if current_stage == "post_analysis":
        await state.set_state(FunnelStates.post_analysis)
        if ai_reply:
            chat_id, _ = resolve_message_context(target)
            current_bot = resolve_bot(target, bot)
            await render_funnel_analysis(
                bot=current_bot,
                user_id=user_id,
                chat_id=chat_id,
                raw_response=ai_reply,
                reflection_text="",
                meditation_id=meditation_id,
            )
        return
    if current_stage == "vitaly_method":
        await show_vitaly_method(target, bot)
        return
    if current_stage == "strategy_offer":
        await show_strategy_sales(target, bot)
        return
    if current_stage == "strategy_faq":
        await state.set_state(FunnelStates.strategy_chat)
        await show_strategy_faq(target, bot)
        return
    if current_stage == "strategy_chat":
        await state.set_state(FunnelStates.strategy_chat)
        await send_content(
            target,
            "Продолжаем диалог по стратегической сессии. Напиши сообщение, и я подхвачу контекст дальше.",
            None,
            await configured_strategy_offer_keyboard(user_id=user_id),
            bot,
        )
        return
    if current_stage == "objection_chat":
        await state.set_state(FunnelStates.objection_chat)
        await send_content(
            target,
            "Продолжаем разбирать, что тебя останавливает. Напиши сообщение, и продолжим.",
            None,
            await configured_objection_response_keyboard(user_id=user_id),
            bot,
        )
        return

    await show_resume_menu(target, bot)


async def show_main_menu(target, bot=None):
    from handlers import send_main_menu

    return await send_main_menu(target, bot=bot)


async def send_quick_nav_message(target, bot=None):
    pass


async def send_disclaimer_if_any(target, bot=None):
    pass


async def maybe_ask_profile(message: Message, state: FSMContext, next_action: str):
    async with async_session_maker() as session:
        user = await session.get(User, message.from_user.id)
        if not user or not user.name:
            await state.set_state(ProfileStates.waiting_name)
            await state.update_data(post_start_action=next_action)
            await message.answer("Как к тебе обращаться?", reply_markup=ReplyKeyboardRemove())
            return True
        if not user.gender:
            await state.set_state(ProfileStates.waiting_gender)
            await state.update_data(post_start_action=next_action)
            await message.answer("Укажи пол:", reply_markup=kb.gender_selection_keyboard())
            return True
    return False


async def continue_after_profile(target, state: FSMContext, bot=None):
    data = await state.get_data()
    next_action = data.get("post_start_action", "main_menu")
    await state.clear()
    current_bot = resolve_bot(target, bot)
    if next_action == "funnel_intro":
        await start_funnel_intro(target, bot=current_bot)
    elif next_action == "funnel_continue":
        await continue_active_funnel(target, state, bot=current_bot)
    elif next_action == "funnel_resume":
        await show_resume_menu(target, bot=current_bot)
    elif next_action == "strategy":
        await start_strategy_session(target, state, bot=current_bot)
    else:
        await show_main_menu(target, bot=current_bot)


async def show_resume_menu(target, bot=None):
    user_id = target.from_user.id
    async with async_session_maker() as session:
        state = await get_or_create_funnel_state(session, user_id)
        await register_event(session, user_id, state.stage, "resume_menu_opened", meditation_id=state.meditation_id)
        await session.commit()

    content = await get_content("funnel_resume_text")
    default_text = (
        "С возвращением! 👋 Ты уже пробовал(а) нашу практику осознанности.\n\n"
        "Что бы ты хотел(а) сделать сейчас?"
    )
    text = content.text_content if content and content.text_content else default_text
    await send_content(target, text, content.media if content else None, await configured_resume_keyboard(), bot)


async def start_funnel_intro(target, bot=None):
    user_id = target.from_user.id
    async with async_session_maker() as session:
        state = await get_or_create_funnel_state(session, user_id)
        await set_stage(session, state, "intro", active=True, reminder_enabled=False)
        await register_event(session, user_id, "intro", "funnel_started")
        await session.commit()

    content = await get_content("funnel_intro")
    text = content.text_content if content else "Готов(а) начать?"
    await send_content(target, text, content.media if content else None, await configured_funnel_entry_keyboard(), bot)


async def build_objection_context(user_id: int) -> str:
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, user_id)
        meditation = await session.get(FunnelMeditation, funnel_state.meditation_id) if funnel_state.meditation_id else None
        last_reflection = await session.scalar(
            select(FunnelEvent.payload)
            .where(
                FunnelEvent.user_id == user_id,
                FunnelEvent.event_type == "reflection_submitted",
            )
            .order_by(FunnelEvent.id.desc())
        )

    context_parts = []
    if meditation:
        context_parts.append(f"Пользователь проходил практику: {meditation.title}.")
    if last_reflection:
        context_parts.append(f"Инсайты пользователя после практики: {last_reflection}")
    if funnel_state.last_ai_reply:
        context_parts.append(f"Последний AI-разбор: {funnel_state.last_ai_reply}")

    return "\n\n".join(context_parts)


async def show_post_analysis_prompt(target, bot=None):
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, target.from_user.id)
        await set_stage(session, funnel_state, "post_analysis", active=True, reminder_enabled=True, ai_reply=funnel_state.last_ai_reply)
        await register_event(session, target.from_user.id, "post_analysis", "post_analysis_offer_opened", meditation_id=funnel_state.meditation_id)
        await session.commit()

    content = await get_content("funnel_after_analysis_offer")
    await send_content(target, content.text_content if content else "Хочешь узнать больше о стратегической сессии?", content.media if content else None, build_post_analysis_keyboard(), bot)


async def show_vitaly_method(target, bot=None):
    if await _guard_crisis_commercial_path(target, bot):
        return
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, target.from_user.id)
        await set_stage(session, funnel_state, "vitaly_method", active=True, reminder_enabled=True, ai_reply=funnel_state.last_ai_reply)
        await register_event(session, target.from_user.id, "vitaly_method", "vitaly_method_opened", meditation_id=funnel_state.meditation_id)
        await session.commit()

    content = await get_content("funnel_vitaly_method")
    await send_content(
        target,
        content.text_content if content else "Информация о Виталии и методе.",
        content.media if content else None,
        await configured_vitaly_method_keyboard(user_id=target.from_user.id),
        bot,
    )


async def show_strategy_sales(target, bot=None):
    if await _guard_crisis_commercial_path(target, bot):
        return
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, target.from_user.id)
        if funnel_state.strategy_origin not in {"main", "funnel"}:
            funnel_state.strategy_origin = "funnel" if funnel_state.meditation_id else "main"
        await set_stage(session, funnel_state, "strategy_offer", active=True, reminder_enabled=True, ai_reply=funnel_state.last_ai_reply)
        await register_event(session, target.from_user.id, "strategy_offer", "strategy_offer_opened", meditation_id=funnel_state.meditation_id)
        await session.commit()

    content = await get_content("funnel_strategy_sales")
    await send_content(
        target,
        content.text_content if content else "Подробности о стратегической сессии.",
        content.media if content else None,
        await configured_strategy_offer_keyboard(funnel_state.strategy_origin == "funnel"),
        bot,
    )


async def show_strategy_faq(target, bot=None):
    if await _guard_crisis_commercial_path(target, bot):
        return
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, target.from_user.id)
        await set_stage(session, funnel_state, "strategy_faq", active=True, reminder_enabled=True, ai_reply=funnel_state.last_ai_reply)
        await register_event(session, target.from_user.id, "strategy_faq", "faq_opened", meditation_id=funnel_state.meditation_id)
        await session.commit()

    content = await get_content("funnel_strategy_faq")
    await send_content(
        target,
        content.text_content if content else "Частые вопросы.",
        content.media if content else None,
        await configured_faq_keyboard(user_id=target.from_user.id),
        bot,
    )


async def show_no_strategy_options(target, bot=None):
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, target.from_user.id)
        user = await session.get(User, target.from_user.id)
        config = await get_funnel_config(session)
        funnel_state.stage = "refusal_declined"
        funnel_state.stage_timeout_at = None
        funnel_state.stage_timeout_sent = False
        if user and user.crisis_detected_at:
            await cancel_nurture_campaign(session, funnel_state)
            funnel_state.is_active = False
        elif config.nurture_enabled:
            if funnel_state.next_followup_at is None or funnel_state.followup_sequence_anchor is None:
                await start_nurture_campaign(session, funnel_state)
            funnel_state.is_active = True
        else:
            await cancel_nurture_campaign(session, funnel_state)
            funnel_state.is_active = False
        funnel_state.stage_changed_at = msk_now()
        funnel_state.last_user_action_at = msk_now()
        await register_event(session, target.from_user.id, "refusal_declined", "strategy_declined", meditation_id=funnel_state.meditation_id)
        await session.commit()

    content = await get_content("funnel_no_strategy")
    await send_content(
        target,
        content.text_content if content else "Понимаю, возможно, сейчас не время.",
        content.media if content else None,
        await configured_no_strategy_keyboard(user_id=target.from_user.id),
        bot,
    )


async def show_meditation_choices(target, page: int = 0, bot=None, *, start_new_journey: bool = False):
    user_id = target.from_user.id
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
        stmt = (
            select(FunnelMeditation)
            .where(FunnelMeditation.is_active == True)
            .order_by(FunnelMeditation.sort_order.asc(), FunnelMeditation.id.asc())
        )
        meditations = (await session.execute(stmt)).scalars().all()
        state = await get_or_create_funnel_state(session, user_id)
        state.meditation_id = None
        await set_stage(session, state, "choice", active=True, reminder_enabled=True)
        if start_new_journey:
            await register_event(session, user_id, "intro", "funnel_started")
        await register_event(session, user_id, "choice", "choice_opened")
        await session.commit()

    content = await get_content("funnel_choice_intro")
    text = content.text_content if content else "Выбери практику."

    if not meditations:
        text += "\n\nСписок медитаций пока пуст. Добавьте их через админку."
        builder = InlineKeyboardBuilder()
        builder.button(text="Главное меню", callback_data="funnel_to_main")
        builder.adjust(1)
        await send_content(target, text, content.media if content else None, builder.as_markup(), bot)
        return

    page_size = max(1, config.page_size)
    total_pages = max(1, (len(meditations) + page_size - 1) // page_size)
    page = min(max(page, 0), total_pages - 1)
    page_items = meditations[page * page_size:(page + 1) * page_size]

    lines = [text, ""]
    builder = InlineKeyboardBuilder()
    for meditation in page_items:
        lines.append(f"<b>{meditation.sort_order}. {html.escape(meditation.title)}</b> • {meditation.duration_minutes} мин")
        if meditation.short_description:
            lines.append(html.escape(meditation.short_description))
        lines.append("")
        builder.row(
            InlineKeyboardButton(
                text=f"{meditation.sort_order}. {meditation.title}",
                callback_data=f"funnel_card_{meditation.id}_{page}",
            )
        )

    nav_row = []
    if total_pages > 1:
        prev_page = page - 1 if page > 0 else total_pages - 1
        next_page = page + 1 if page < total_pages - 1 else 0
        nav_row.append(InlineKeyboardButton(text="⬅️", callback_data=f"funnel_choice_{prev_page}"))
        nav_row.append(InlineKeyboardButton(text=f"{page + 1}/{total_pages}", callback_data="ignore"))
        nav_row.append(InlineKeyboardButton(text="➡️", callback_data=f"funnel_choice_{next_page}"))
        builder.row(*nav_row)

    builder.row(InlineKeyboardButton(text="Узнать о стратегической сессии", callback_data="funnel_resume_strategy"))
    builder.row(InlineKeyboardButton(text="Главное меню", callback_data="funnel_to_main"))

    await send_content(target, "\n".join(lines).strip(), content.media if content else None, builder.as_markup(), bot)


async def show_meditation_card(target, meditation_id: int, page: int = 0, bot=None):
    user_id = target.from_user.id
    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, meditation_id)
        if not meditation or not meditation.is_active:
            return
        state = await get_or_create_funnel_state(session, user_id)
        state.meditation_id = meditation_id
        await set_stage(session, state, "meditation_card", active=True, reminder_enabled=False)
        await register_event(session, user_id, "meditation_card", "meditation_opened", meditation_id=meditation_id)
        await session.commit()

    text = (
        f"<b>{html.escape(meditation.title)}</b>\n"
        f"Длительность: {meditation.duration_minutes} мин\n\n"
        f"{html.escape(meditation.full_description or meditation.short_description or '')}"
    )
    await send_content(target, text, None, await configured_meditation_card_keyboard(meditation_id, page), bot)


def _detect_audio_container_ext(raw_bytes: bytes, ext_hint: str = "") -> str:
    if len(raw_bytes) >= 3 and raw_bytes[:3] == b"ID3":
        return ".mp3"
    if len(raw_bytes) >= 2 and raw_bytes[0] == 0xFF and (raw_bytes[1] & 0xE0) == 0xE0:
        return ".mp3"
    if len(raw_bytes) >= 12 and raw_bytes[4:8] == b"ftyp":
        return ".m4a"
    if len(raw_bytes) >= 4 and raw_bytes[:4] == b"OggS":
        return ".ogg"
    if len(raw_bytes) >= 4 and raw_bytes[:4] == b"fLaC":
        return ".flac"
    norm_hint = (ext_hint or "").strip().lower()
    if norm_hint and not norm_hint.startswith("."):
        norm_hint = f".{norm_hint}"
    if norm_hint in {".mp3", ".m4a", ".ogg", ".flac", ".wav"}:
        return norm_hint
    return ".mp3"


def _strip_id3_tags(raw_bytes: bytes) -> bytes:
    data = raw_bytes
    while len(data) >= 10 and data[:3] == b"ID3":
        flags = data[5]
        tag_size = (
            ((data[6] & 0x7F) << 21)
            | ((data[7] & 0x7F) << 14)
            | ((data[8] & 0x7F) << 7)
            | (data[9] & 0x7F)
        )
        header_len = 10 + tag_size + (10 if (flags & 0x10) else 0)
        if header_len <= 0 or header_len > len(data):
            break
        data = data[header_len:]
    if len(data) >= 128 and data[-128:-125] == b"TAG":
        data = data[:-128]
    return data


def _build_id3v23_header(title: str, performer: str) -> bytes:
    frames = bytearray()
    for frame_id, value in ((b"TIT2", title), (b"TPE1", performer)):
        clean_val = (value or "").strip()
        if not clean_val:
            continue
        payload = b"\x01" + clean_val.encode("utf-16")
        frames.extend(frame_id)
        frames.extend(struct.pack(">I", len(payload)))
        frames.extend(b"\x00\x00")
        frames.extend(payload)
    size = len(frames)
    synchsafe = bytes([
        (size >> 21) & 0x7F,
        (size >> 14) & 0x7F,
        (size >> 7) & 0x7F,
        size & 0x7F,
    ])
    return b"ID3\x03\x00\x00" + synchsafe + bytes(frames)


def retag_audio_bytes_with_title(
    raw_bytes: bytes,
    title: str,
    performer: str = "Виталий Наумов",
    ext_hint: str = "",
) -> tuple[bytes, str]:
    """Strip legacy filename/ID3 metadata and write practice title + performer."""
    ext = _detect_audio_container_ext(raw_bytes, ext_hint=ext_hint)
    ffmpeg_bin = shutil.which("ffmpeg")
    if ffmpeg_bin:
        try:
            with tempfile.TemporaryDirectory() as tmp_dir:
                in_path = Path(tmp_dir) / f"in{ext}"
                out_path = Path(tmp_dir) / f"out{ext}"
                in_path.write_bytes(raw_bytes)
                subprocess.run(
                    [
                        ffmpeg_bin,
                        "-nostdin",
                        "-y",
                        "-loglevel",
                        "error",
                        "-i",
                        str(in_path),
                        "-map",
                        "0:a:0",
                        "-map_metadata",
                        "-1",
                        "-metadata",
                        f"title={title}",
                        "-metadata",
                        f"artist={performer}",
                        "-c:a",
                        "copy",
                        str(out_path),
                    ],
                    check=True,
                    capture_output=True,
                    timeout=30,
                )
                if out_path.exists() and out_path.stat().st_size > 0:
                    return out_path.read_bytes(), ext
        except Exception:
            pass

    stripped = _strip_id3_tags(raw_bytes)
    return _build_id3v23_header(title, performer) + stripped, ".mp3"


def _safe_audio_filename(title: str, ext: str = ".mp3") -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", (title or "").strip())
    cleaned = re.sub(r"\s+", " ", cleaned).strip().rstrip(".")
    if not cleaned:
        cleaned = "practice"
    if not ext.startswith("."):
        ext = f".{ext}"
    return f"{cleaned[:120]}{ext}"


def _read_local_meditation_audio(meditation_id: int, sort_order: int | None = None) -> tuple[bytes, str] | None:
    media_dir = Path(__file__).resolve().parent / "media" / "meditations"
    if not media_dir.is_dir():
        return None
    stems = [str(meditation_id)]
    if sort_order is not None:
        stems.extend([f"sort_{sort_order}", f"practice_{sort_order}"])
    for stem in stems:
        for ext in (".mp3", ".m4a", ".ogg", ".flac"):
            candidate = media_dir / f"{stem}{ext}"
            if candidate.is_file() and candidate.stat().st_size > 0:
                return candidate.read_bytes(), ext
    return None


async def _download_telegram_audio_bytes(bot: Bot, file_id: str) -> tuple[bytes | None, str, str | None]:
    """Download audio bytes via Bot API if supported.

    Returns (raw_bytes_or_none, ext_hint, error_code_or_none).
    error_code is 'file_too_big' when public Bot API 20 MB getFile cap is hit.
    """
    try:
        file_info = await bot.get_file(file_id)
    except TelegramBadRequest as exc:
        if "file is too big" in str(exc).lower():
            return None, "", "file_too_big"
        logger.warning("Failed to call get_file for meditation audio: %s", exc)
        return None, "", "bad_request"
    except Exception as exc:
        logger.debug("Skipping audio download for file_id (non-downloadable or mock): %s", exc)
        return None, "", "unavailable"

    file_path = getattr(file_info, "file_path", None)
    if not isinstance(file_path, str) or not file_path:
        return None, "", "mock_or_empty"

    ext_hint = os.path.splitext(file_path)[1]
    if os.path.isabs(file_path) and os.path.isfile(file_path):
        try:
            raw = await asyncio.to_thread(Path(file_path).read_bytes)
            if raw:
                return raw, ext_hint, None
        except Exception:
            pass

    try:
        downloaded = await bot.download_file(file_path)
    except Exception as exc:
        logger.warning("Failed to download meditation audio file '%s': %s", file_path, exc)
        return None, ext_hint, "download_failed"

    if isinstance(downloaded, (bytes, bytearray)):
        raw_bytes = bytes(downloaded)
    elif hasattr(downloaded, "read") and callable(downloaded.read):
        maybe_bytes = downloaded.read()
        raw_bytes = bytes(maybe_bytes) if isinstance(maybe_bytes, (bytes, bytearray)) else b""
    else:
        raw_bytes = b""

    if not raw_bytes:
        return None, ext_hint, "empty_bytes"
    return raw_bytes, ext_hint, None


async def _prepare_meditation_audio_upload(
    bot: Bot,
    meditation_id: int,
    sort_order: int | None,
    file_id: str,
    track_title: str,
    synced_marker: str | None,
    performer: str = "Виталий Наумов",
) -> tuple[BufferedInputFile | str, str | None]:
    """Prepare BufferedInputFile with retagged title when unsynced, or cached file_id."""
    if not track_title or synced_marker == track_title:
        return file_id, None

    local_pair = await asyncio.to_thread(_read_local_meditation_audio, meditation_id, sort_order)
    if local_pair is not None:
        raw_bytes, ext_hint = local_pair
        tagged_bytes, out_ext = await asyncio.to_thread(
            retag_audio_bytes_with_title, raw_bytes, track_title, performer, ext_hint
        )
        return BufferedInputFile(tagged_bytes, filename=_safe_audio_filename(track_title, out_ext)), track_title

    oversize_marker = f"__oversize__:{file_id}"
    if synced_marker == oversize_marker:
        return file_id, None

    raw_bytes, ext_hint, err_code = await _download_telegram_audio_bytes(bot, file_id)
    if err_code == "file_too_big":
        return file_id, oversize_marker
    if not raw_bytes:
        return file_id, None

    tagged_bytes, out_ext = await asyncio.to_thread(
        retag_audio_bytes_with_title, raw_bytes, track_title, performer, ext_hint
    )
    return BufferedInputFile(tagged_bytes, filename=_safe_audio_filename(track_title, out_ext)), track_title


async def _persist_synced_meditation_audio(
    meditation_id: int,
    expected_old_file_id: str,
    sent_message: object,
    marker_to_save: str | None,
) -> None:
    if not marker_to_save:
        return
    audio_obj = getattr(sent_message, "audio", None)
    new_file_id = getattr(audio_obj, "file_id", None)
    async with async_session_maker() as session:
        med = await session.get(FunnelMeditation, meditation_id)
        if not med or med.file_id != expected_old_file_id:
            return
        if isinstance(new_file_id, str) and new_file_id and not marker_to_save.startswith("__oversize__:"):
            med.file_id = new_file_id
            med.audio_title_synced_for = marker_to_save
            await session.commit()
        elif marker_to_save.startswith("__oversize__:"):
            med.audio_title_synced_for = marker_to_save
            await session.commit()


async def sync_all_meditation_audio_titles(bot: Bot, target_chat_id: int) -> list[dict]:
    """Batch-retag and refresh cached Telegram file_ids for all audio meditations."""
    results: list[dict] = []
    async with async_session_maker() as session:
        meds = (
            await session.scalars(
                select(FunnelMeditation)
                .where(FunnelMeditation.file_type == "audio", FunnelMeditation.file_id.is_not(None))
                .order_by(FunnelMeditation.sort_order.asc(), FunnelMeditation.id.asc())
            )
        ).all()

    for med in meds:
        track_title = (med.title or "").strip()
        old_file_id = med.file_id
        if not track_title or not old_file_id:
            continue
        upload_obj, marker = await _prepare_meditation_audio_upload(
            bot=bot,
            meditation_id=med.id,
            sort_order=med.sort_order,
            file_id=old_file_id,
            track_title=track_title,
            synced_marker=med.audio_title_synced_for,
        )
        if isinstance(upload_obj, BufferedInputFile):
            sent = await bot.send_audio(
                target_chat_id,
                upload_obj,
                title=track_title,
                performer="Виталий Наумов",
            )
            await _persist_synced_meditation_audio(med.id, old_file_id, sent, marker)
            try:
                msg_id = getattr(sent, "message_id", None)
                if isinstance(msg_id, int):
                    await bot.delete_message(target_chat_id, msg_id)
            except Exception:
                pass
            results.append({"id": med.id, "title": track_title, "status": "synced"})
        else:
            if marker and marker.startswith("__oversize__:"):
                await _persist_synced_meditation_audio(med.id, old_file_id, None, marker)
                results.append({"id": med.id, "title": track_title, "status": "oversize_gt_20mb"})
            elif med.audio_title_synced_for == track_title:
                results.append({"id": med.id, "title": track_title, "status": "already_synced"})
            else:
                results.append({"id": med.id, "title": track_title, "status": "skipped"})
    return results


async def send_meditation(target, meditation_id: int, bot=None):
    bot = resolve_bot(target, bot)
    chat_id, message_obj = resolve_message_context(target)
    user_id = target.from_user.id

    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, meditation_id)
        if not meditation:
            return
        instruction_content = await session.get(Content, "funnel_listen_instruction")
        state = await get_or_create_funnel_state(session, user_id)
        state.meditation_id = meditation_id
        await set_stage(session, state, "listening", active=True, reminder_enabled=True)
        await register_event(session, user_id, "listening", "meditation_started", meditation_id=meditation_id)
        await session.commit()

    if isinstance(target, CallbackQuery):
        try:
            await message_obj.delete()
        except Exception as exc:
            logger.warning("Failed to delete previous meditation card for user_id=%s: %s", user_id, exc)

    caption = (
        f"<b>{html.escape(meditation.title)}</b>\n"
        f"Длительность: {meditation.duration_minutes} мин\n\n"
        f"{instruction_content.text_content if instruction_content else ''}"
    )
    if meditation.file_type == "audio" and meditation.file_id:
        caption += "\n\n<i>Нажми на аудио выше, чтобы начать прослушивание. После окончания нажми кнопку ниже.</i>"

    listen_markup = await configured_meditation_listen_keyboard()

    if meditation.file_type == "audio" and meditation.file_id:
        track_title = (meditation.title or "").strip() or None
        old_file_id = meditation.file_id
        audio_payload: BufferedInputFile | str = old_file_id
        marker_to_save: str | None = None
        if track_title:
            audio_payload, marker_to_save = await _prepare_meditation_audio_upload(
                bot=bot,
                meditation_id=meditation.id,
                sort_order=meditation.sort_order,
                file_id=old_file_id,
                track_title=track_title,
                synced_marker=getattr(meditation, "audio_title_synced_for", None),
            )
        if len(caption) <= 1024:
            sent_audio = await bot.send_audio(
                chat_id,
                audio_payload,
                caption=caption,
                parse_mode="HTML",
                reply_markup=listen_markup,
                title=track_title,
                performer="Виталий Наумов",
            )
        else:
            sent_audio = await bot.send_audio(
                chat_id,
                audio_payload,
                title=track_title,
                performer="Виталий Наумов",
            )
            await bot.send_message(chat_id, caption, parse_mode="HTML", reply_markup=listen_markup)
        if marker_to_save:
            await _persist_synced_meditation_audio(
                meditation_id=meditation.id,
                expected_old_file_id=old_file_id,
                sent_message=sent_audio,
                marker_to_save=marker_to_save,
            )
    elif meditation.file_type == "video" and meditation.file_id:
        if len(caption) <= 1024:
            await bot.send_video(chat_id, meditation.file_id, caption=caption, parse_mode="HTML", reply_markup=listen_markup)
        else:
            await bot.send_video(chat_id, meditation.file_id)
            await bot.send_message(chat_id, caption, parse_mode="HTML", reply_markup=listen_markup)
    else:
        await bot.send_message(chat_id, caption, parse_mode="HTML", reply_markup=listen_markup)


async def request_reflection(target, state: FSMContext, bot=None):
    user_id = target.from_user.id
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, user_id)
        await set_stage(session, funnel_state, "waiting_reflection", active=True, reminder_enabled=True)
        await register_event(session, user_id, "waiting_reflection", "reflection_requested", meditation_id=funnel_state.meditation_id)
        await session.commit()

    await state.set_state(FunnelStates.waiting_reflection)
    content = await get_content("funnel_reflection_prompt")
    await send_content(target, content.text_content if content else "Опишите свои ощущения после практики.", content.media if content else None, bot=bot)


async def deliver_analysis_core(
    bot: Bot,
    user_id: int,
    chat_id: int,
    reflection_text: str,
    user_first_name: str | None = None,
    meditation_id: int | None = None,
):
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user and user.is_blocked:
            await bot.send_message(chat_id, "⛔️ Ты заблокирован(а) администратором.")
            return
        funnel_state = await get_or_create_funnel_state(session, user_id)
        med_id = meditation_id or (funnel_state.meditation_id if funnel_state else None)
        meditation = await session.get(FunnelMeditation, med_id) if med_id else None
        dialogue_id = await allocate_global_dialogue_id(session, user_id)
        prompt = (
            f"Практика: {meditation.title if meditation else 'Не указана'}.\n\n"
            f"Опыт пользователя после медитации:\n{reflection_text}\n\n"
            "Сделай персональный разбор по методу Транскоучинг."
        )

        user_msg = DBMessage(
            user_id=user_id,
            dialogue_id=dialogue_id,
            role="user",
            content=prompt,
            topic_slug="funnel_demo",
        )
        session.add(user_msg)
        await session.flush()
        current_msg_id = user_msg.id
        await register_event(
            session,
            user_id,
            "waiting_reflection",
            "reflection_submitted",
            meditation_id=med_id,
            payload=reflection_text[:1000],
        )
        await session.commit()

    waiting_msg = await bot.send_message(chat_id, "Анализирую твой опыт...")
    effective_name = user_first_name or (user.first_name if user else "Пользователь") or "Пользователь"
    try:
        response_text = await get_ai_response_for_topic(
            user_id,
            prompt,
            effective_name,
            topic_slug="funnel_demo",
            dialogue_id=dialogue_id,
            current_message_id=current_msg_id,
            bot=bot,
            chat_id=chat_id,
            alert_user_text=reflection_text,
            alert_metadata={"practice": meditation.title if meditation else ""},
            prompt_variables={
                "practice_name": meditation.title if meditation else "Не указана",
                "user_input": reflection_text,
            },
        )
    finally:
        try:
            await waiting_msg.delete()
        except Exception as exc:
            logger.warning("Failed to delete analysis waiting message for user_id=%s: %s", user_id, exc)

    if not response_text or is_ai_error_response(response_text):
        async with async_session_maker() as session:
            orphan = await session.get(DBMessage, current_msg_id)
            if orphan:
                await session.delete(orphan)
                await session.commit()
        if crisis_was_detected_in_turn(user_id):
            await send_crisis_contacts_if_active(bot, user_id, chat_id)
        err_user_msg = (
            getattr(response_text, "user_message", None)
            or "⚠️ Не удалось сформировать разбор — произошёл временный сбой сервиса. Попробуй отправить текст ещё раз чуть позже."
        )
        await bot.send_message(chat_id, err_user_msg)
        return

    # Save clean human-readable reply in DBMessage when JSON parses cleanly (never leak raw JSON into dialogue history)
    stored_reply = response_text
    try:
        parsed_preview = parse_funnel_analysis(response_text)
        if parsed_preview and parsed_preview.reply:
            stored_reply = parsed_preview.reply
    except FunnelParseError:
        pass

    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, user_id)
        session.add(DBMessage(
            user_id=user_id,
            dialogue_id=dialogue_id,
            role="assistant",
            content=stored_reply,
            topic_slug="funnel_demo",
        ))
        await set_stage(session, funnel_state, "post_analysis", active=True, reminder_enabled=False, ai_reply=stored_reply)
        await register_event(
            session,
            user_id,
            "post_analysis",
            "analysis_sent",
            meditation_id=med_id,
        )
        await session.commit()

    await render_funnel_analysis(
        bot=bot,
        user_id=user_id,
        chat_id=chat_id,
        raw_response=response_text,
        reflection_text=reflection_text,
        meditation_id=med_id,
        dialogue_id=dialogue_id,
    )


async def render_funnel_analysis(
    *,
    bot: Bot,
    user_id: int,
    chat_id: int,
    raw_response: str,
    reflection_text: str,
    meditation_id: int | None,
    dialogue_id: int | None = None,
) -> None:
    parsed = None
    parse_error = None
    try:
        parsed = parse_funnel_analysis(raw_response)
    except FunnelParseError as exc:
        parse_error = str(exc)

    crisis_active = False
    alert_event = None
    practice_name = ""
    effective_dialogue_id = dialogue_id
    async with async_session_maker() as session:
        state = await get_or_create_funnel_state(session, user_id)
        user = await session.get(User, user_id)
        if effective_dialogue_id is None:
            effective_dialogue_id = int(getattr(user, "current_dialogue_id", 1) or 1)
        meditation = await session.get(FunnelMeditation, meditation_id) if meditation_id else None
        practice_name = meditation.title if meditation else ""
        crisis_active = bool(user and user.crisis_detected_at)
        if parsed is None:
            await cancel_nurture_campaign(session, state)
            await register_event(
                session,
                user_id,
                "post_analysis",
                "parse_failed",
                meditation_id=meditation_id,
            )
            alert_event = "parse_failed"
            await session.commit()
        elif parsed.mode == "clinical":
            await cancel_nurture_campaign(session, state)
            await register_event(
                session,
                user_id,
                "post_analysis",
                "clinical_detected",
                meditation_id=meditation_id,
            )
            alert_event = "clinical_detected"
            await session.commit()
        elif parsed.mode == "crisis":
            await cancel_nurture_campaign(session, state)
            state.stage = "crisis"
            state.is_active = False
            state.stage_timeout_at = None
            await mark_crisis_detected(session, user_id)
            await register_event(
                session,
                user_id,
                "post_analysis",
                "crisis_detected",
                meditation_id=meditation_id,
            )
            alert_event = "crisis_detected"
            await session.commit()
        elif crisis_active:
            await cancel_nurture_campaign(session, state)
        else:
            await start_nurture_campaign(session, state)
        await session.commit()

    if alert_event and bot:
        schedule_automation_events(
            bot,
            user_id=user_id,
            dialogue_id=int(effective_dialogue_id or 1),
            scope="funnel",
            topic_slug="funnel_demo",
            events=(alert_event,),
            metadata={
                "user_text": reflection_text,
                "practice": practice_name,
                "topic": "ИИ-разбор гипносессии",
            },
        )

    crisis_detected_now = crisis_was_detected_in_turn(user_id)
    analysis_markup = await configured_analysis_keyboard()
    bridge_markup = await configured_analysis_bridge_keyboard()
    crisis_markup = await configured_funnel_crisis_keyboard()

    if parsed is None:
        fallback_content = await get_content("funnel_fallback_text")
        fallback_text = render_funnel_fallback_text(
            fallback_content.text_content if fallback_content else None,
        )
        if crisis_detected_now:
            await send_safe_response(chat_id, fallback_text, bot, None)
            await send_safe_response(
                chat_id,
                await get_crisis_contacts_text(),
                bot,
                crisis_markup,
            )
            return
        await send_safe_response(chat_id, fallback_text, bot, analysis_markup)
        logger.warning("Funnel response parse failed for user_id=%s reason=%s", user_id, parse_error)
        return

    if crisis_detected_now:
        await send_safe_response(chat_id, parsed.reply, bot, None)
        await send_safe_response(
            chat_id,
            await get_crisis_contacts_text(),
            bot,
            crisis_markup,
        )
        return

    if parsed.mode == "crisis":
        await send_safe_response(chat_id, parsed.reply, bot, None)
        await send_safe_response(
            chat_id,
            await get_crisis_contacts_text(),
            bot,
            crisis_markup,
        )
        return

    if parsed.mode == "clinical":
        await send_safe_response(chat_id, parsed.reply, bot, analysis_markup)
        return

    await send_safe_response(
        chat_id,
        parsed.reply,
        bot,
        None if parsed.offer_eligible and not crisis_active else analysis_markup,
    )
    if parsed.offer_eligible and not crisis_active:
        await send_safe_response(chat_id, parsed.bridge, bot, bridge_markup)
        async with async_session_maker() as session:
            await register_event(
                session,
                user_id,
                "post_analysis",
                "bridge_shown",
                meditation_id=meditation_id,
            )
            await session.commit()


async def resume_funnel_reflection_after_disclaimer(
    bot: Bot,
    user_id: int,
    chat_id: int,
    reflection_text: str,
    meditation_id: int | None = None,
):
    async with get_user_chat_lock(user_id):
        await deliver_analysis_core(
            bot=bot,
            user_id=user_id,
            chat_id=chat_id,
            reflection_text=reflection_text,
            meditation_id=meditation_id,
        )


async def deliver_analysis(message: Message, state: FSMContext, reflection_text: str):
    user_id = message.from_user.id
    from handlers import ensure_ai_disclaimer_sent

    chat_id = message.chat.id if hasattr(message, "chat") and message.chat else user_id
    async with async_session_maker() as session:
        await ensure_ai_disclaimer_sent(session, message.bot, user_id, chat_id)
        funnel_state = await get_or_create_funnel_state(session, user_id)
        med_id = funnel_state.meditation_id if funnel_state else None

    if state:
        await state.set_state(FunnelStates.post_analysis)
    await deliver_analysis_core(
        bot=message.bot,
        user_id=user_id,
        chat_id=chat_id,
        reflection_text=reflection_text,
        user_first_name=getattr(message.from_user, "first_name", None),
        meditation_id=med_id,
    )


async def show_strategy_offer(target, bot=None):
    await show_strategy_sales(target, bot)


def _extract_resumed_funnel_messages(payload: dict, text_key: str, list_key: str) -> list[str]:
    raw_list = payload.get(list_key)
    if isinstance(raw_list, list):
        items = [str(item) for item in raw_list if isinstance(item, str) and item.strip()]
        if items:
            return items
    single = payload.get(text_key)
    if isinstance(single, str) and single.strip():
        return [single]
    return []


def _synthesize_resumed_message(callback, bot: Bot, text: str):
    from types import SimpleNamespace
    chat = getattr(callback, "message", None) and getattr(callback.message, "chat", None)
    chat_id = chat.id if chat else callback.from_user.id

    async def _answer(reply_text, **kwargs):
        return await bot.send_message(chat_id=chat_id, text=reply_text, **kwargs)

    answer_func = getattr(getattr(callback, "message", None), "answer", None) or _answer
    return SimpleNamespace(
        from_user=callback.from_user,
        chat=chat or SimpleNamespace(id=chat_id),
        text=text,
        bot=bot,
        answer=answer_func,
    )


async def resume_funnel_strategy_after_disclaimer(callback, state: FSMContext, bot: Bot, payload: dict):
    pending_messages = _extract_resumed_funnel_messages(payload, "strategy_message", "strategy_messages")
    did = payload.get("strategy_dialogue_id")
    if did and state:
        await state.update_data(strategy_dialogue_id=did)
    if state:
        await state.set_state(FunnelStates.strategy_chat)

    if pending_messages:
        msg = _synthesize_resumed_message(callback, bot, pending_messages[-1])
        await handle_strategy_message(msg, state, pending_messages=pending_messages)
    else:
        await start_strategy_session(callback, state, bot=bot, origin="funnel")


async def resume_funnel_objection_after_disclaimer(callback, state: FSMContext, bot: Bot, payload: dict):
    pending_messages = _extract_resumed_funnel_messages(payload, "objection_message", "objection_messages")
    did = payload.get("objection_dialogue_id")
    if did and state:
        await state.update_data(objection_dialogue_id=did)
    if state:
        await state.set_state(FunnelStates.objection_chat)

    if pending_messages:
        msg = _synthesize_resumed_message(callback, bot, pending_messages[-1])
        await handle_objection_message(msg, state, pending_messages=pending_messages)
    else:
        await start_objection_dialogue(callback, state, bot=bot)


async def start_strategy_session(target, state: FSMContext, bot=None, *, origin: str = "main"):
    if await _guard_crisis_commercial_path(target, bot, state=state):
        return
    user_id = target.from_user.id

    async with async_session_maker() as session:
        dialogue_id = await allocate_global_dialogue_id(session, user_id)
        funnel_state = await get_or_create_funnel_state(session, user_id)
        funnel_state.strategy_origin = "funnel" if origin == "funnel" else "main"
        await set_stage(session, funnel_state, "strategy_chat", active=True, reminder_enabled=True)
        await register_event(session, user_id, "strategy_chat", "strategy_chat_started", meditation_id=funnel_state.meditation_id)
        intro = await session.get(Content, "strategy_session_intro", options=[selectinload(Content.media)])
        first_message = (
            (intro.text_content or "").strip()
            if intro and intro.text_content and intro.text_content.strip()
            else "Это диалог про стратегическую сессию. Напиши, что тебя волнует, или задай вопрос о формате."
        )
        intro_media = list(intro.media) if intro and intro.media else None
        session.add(DBMessage(
            user_id=user_id,
            dialogue_id=dialogue_id,
            role="assistant",
            content=first_message,
            topic_slug="strategy_session",
        ))
        await session.commit()

    await state.set_state(FunnelStates.strategy_chat)
    await state.update_data(strategy_dialogue_id=dialogue_id)
    await send_content(target, first_message, intro_media, await configured_strategy_offer_keyboard(origin == "funnel"), bot)


async def open_landing(
    target,
    bot=None,
    *,
    origin_stage: str | None = None,
    return_callback: str | None = None,
):
    if await _guard_crisis_commercial_path(target, bot):
        return
    user_id = target.from_user.id
    content = await get_content("funnel_landing_intro")
    await send_content(
        target,
        content.text_content if content else "Нажми на кнопку ниже, чтобы записаться на сессию.",
        content.media if content else None,
        await build_landing_keyboard_for_user(
            user_id,
            origin_stage=origin_stage,
            return_callback=return_callback,
        ),
        bot,
    )


async def start_objection_dialogue(target, state: FSMContext, bot=None):
    if await _guard_crisis_commercial_path(target, bot, state=state):
        return
    user_id = target.from_user.id

    async with async_session_maker() as session:
        dialogue_id = await allocate_global_dialogue_id(session, user_id)
        funnel_state = await get_or_create_funnel_state(session, user_id)
        await set_stage(session, funnel_state, "objection_chat", active=True, reminder_enabled=True)
        await register_event(session, user_id, "objection_chat", "objection_chat_started", meditation_id=funnel_state.meditation_id)
        intro = await session.get(Content, "funnel_objection_intro")
        first_message = intro.text_content if intro and intro.text_content else "Напиши, что именно тебя останавливает."
        session.add(DBMessage(
            user_id=user_id,
            dialogue_id=dialogue_id,
            role="assistant",
            content=first_message,
            topic_slug="strategy_objections",
        ))
        await session.commit()

    await state.set_state(FunnelStates.objection_chat)
    await state.update_data(objection_dialogue_id=dialogue_id)
    await send_content(
        target,
        first_message,
        None,
        await configured_objection_response_keyboard(user_id=user_id),
        bot,
    )


async def _handle_funnel_dialogue_message(
    message: Message,
    state: FSMContext,
    *,
    scope: str,
    state_dialogue_key: str,
    flow_type: str,
    msg_payload_key: str,
    stage: str,
    topic_slug: str,
    event_name: str,
    wait_text: str,
    wait_label: str,
    keyboard_factory,
    include_objection_context: bool = False,
    send_typing: bool = False,
    pending_messages: list[str] | None = None,
) -> None:
    raw_messages = pending_messages if pending_messages is not None else [message.text]
    messages_to_persist = [m for m in raw_messages if isinstance(m, str) and m.strip()]
    if not messages_to_persist:
        return

    user_id = message.from_user.id
    chat_id = message.chat.id if hasattr(message, "chat") and message.chat else user_id
    combined_text = "\n\n".join(messages_to_persist)
    latest_text = messages_to_persist[-1]

    claimed, claim_key = claim_telegram_message_once(
        getattr(message, "bot", None),
        message,
        scope=scope,
        content_fingerprint=latest_text,
    )
    if not claimed:
        return

    persisted = False
    try:
        async with get_user_chat_lock(user_id):
            if await handle_incoming_crisis_message(
                getattr(message, "bot", None),
                user_id=user_id,
                chat_id=chat_id,
                user_text=combined_text,
                state=state,
                scope="funnel",
                topic_slug=topic_slug,
                dialogue_id=1,
                alert_metadata={"entry": scope},
                from_user=message.from_user,
                message_id=getattr(message, "message_id", None),
            ):
                return
            async with async_session_maker() as blk_session:
                blk_user = await blk_session.get(User, user_id)
                if blk_user and blk_user.is_blocked:
                    await message.answer("⛔️ Ты заблокирован(а) администратором.")
                    return
                funnel_topic = await blk_session.scalar(select(Topic).where(Topic.slug == topic_slug))
                funnel_topic_is_paid = bool(funnel_topic and funnel_topic.is_paid)
            if funnel_topic_is_paid:
                from handlers import check_paid_access
                if not await check_paid_access(message, message.bot, topic_slug=topic_slug):
                    return
            data = await state.get_data() if state else {}
            dialogue_id = data.get(state_dialogue_key)
            if not dialogue_id:
                async with async_session_maker() as session:
                    dialogue_id = await allocate_global_dialogue_id(session, user_id)
                    await session.commit()
                if state:
                    await state.update_data(**{state_dialogue_key: dialogue_id})

            from handlers import check_and_request_ai_disclaimer
            disclaimer_payload: dict[str, object] = {
                msg_payload_key: combined_text,
                state_dialogue_key: dialogue_id,
            }
            if len(messages_to_persist) > 1:
                disclaimer_payload[f"{msg_payload_key}s"] = list(messages_to_persist)
            accepted = await check_and_request_ai_disclaimer(
                message.bot,
                user_id,
                chat_id,
                flow_type=flow_type,
                payload=disclaimer_payload,
            )
            if not accepted:
                return

            extra_system = await build_objection_context(user_id) if include_objection_context else None

            async with async_session_maker() as session:
                funnel_state = await get_or_create_funnel_state(session, user_id)
                await set_stage(session, funnel_state, stage, active=True, reminder_enabled=True)
                current_msg_id = None
                for text_item in messages_to_persist:
                    user_msg = DBMessage(
                        user_id=user_id,
                        dialogue_id=dialogue_id,
                        role="user",
                        content=text_item,
                        topic_slug=topic_slug,
                    )
                    session.add(user_msg)
                    await session.flush()
                    current_msg_id = user_msg.id
                await register_event(
                    session,
                    user_id,
                    stage,
                    event_name,
                    meditation_id=funnel_state.meditation_id,
                    payload=combined_text[:1000],
                )
                await session.commit()
                persisted = True

            if send_typing:
                try:
                    await message.bot.send_chat_action(chat_id=chat_id, action="typing")
                except Exception:
                    pass
            wait_msg = await message.answer(wait_text)
            if send_typing:
                try:
                    await message.bot.send_chat_action(chat_id=chat_id, action="typing")
                except Exception:
                    pass
            try:
                ai_kwargs: dict[str, object] = {
                    "topic_slug": topic_slug,
                    "dialogue_id": dialogue_id,
                    "current_message_id": current_msg_id,
                    "bot": message.bot,
                    "chat_id": chat_id,
                    "alert_user_text": combined_text,
                }
                if extra_system:
                    ai_kwargs["extra_system"] = extra_system
                response = await get_ai_response_for_topic(
                    user_id,
                    latest_text,
                    message.from_user.first_name or "Пользователь",
                    **ai_kwargs,
                )
            except Exception:
                if crisis_was_detected_in_turn(user_id):
                    await send_crisis_contacts_if_active(getattr(message, "bot", None), user_id, chat_id)
                raise
            finally:
                try:
                    await wait_msg.delete()
                except Exception as exc:
                    logger.warning("Failed to delete %s wait message for user_id=%s: %s", wait_label, user_id, exc)

            if not response or is_ai_error_response(response):
                if current_msg_id is not None:
                    async with async_session_maker() as err_session:
                        orphan = await err_session.get(DBMessage, current_msg_id)
                        if orphan:
                            await err_session.delete(orphan)
                            await err_session.commit()
                if crisis_was_detected_in_turn(user_id):
                    await send_crisis_contacts_if_active(getattr(message, "bot", None), user_id, chat_id)
                err_user_msg = (
                    getattr(response, "user_message", None)
                    or "⚠️ Не удалось получить ответ — произошёл временный сбой сервиса. Попробуй позже."
                )
                await message.answer(err_user_msg)
                return

            async with async_session_maker() as session:
                funnel_state = await get_or_create_funnel_state(session, user_id)
                session.add(DBMessage(
                    user_id=user_id,
                    dialogue_id=dialogue_id,
                    role="assistant",
                    content=response,
                    topic_slug=topic_slug,
                ))
                await set_stage(session, funnel_state, stage, active=True, reminder_enabled=True, ai_reply=response)
                await session.commit()

            await send_crisis_aware_ai_response(
                message.bot,
                user_id,
                chat_id,
                response,
                await keyboard_factory(user_id=user_id),
            )
    except Exception:
        if not persisted:
            release_telegram_message_claim(claim_key)
        raise


async def handle_strategy_message(
    message: Message,
    state: FSMContext,
    *,
    pending_messages: list[str] | None = None,
):
    await _handle_funnel_dialogue_message(
        message,
        state,
        scope="funnel_strategy",
        state_dialogue_key="strategy_dialogue_id",
        flow_type="funnel_strategy",
        msg_payload_key="strategy_message",
        stage="strategy_chat",
        topic_slug="strategy_session",
        event_name="strategy_user_message",
        wait_text="Подбираю следующий шаг...",
        wait_label="strategy",
        keyboard_factory=configured_strategy_offer_keyboard,
        include_objection_context=False,
        send_typing=False,
        pending_messages=pending_messages,
    )


async def handle_objection_message(
    message: Message,
    state: FSMContext,
    *,
    pending_messages: list[str] | None = None,
):
    await _handle_funnel_dialogue_message(
        message,
        state,
        scope="funnel_objection",
        state_dialogue_key="objection_dialogue_id",
        flow_type="funnel_objection",
        msg_payload_key="objection_message",
        stage="objection_chat",
        topic_slug="strategy_objections",
        event_name="objection_user_message",
        wait_text="💬 Готовлю лучший ответ для тебя...",
        wait_label="objection",
        keyboard_factory=configured_objection_response_keyboard,
        include_objection_context=True,
        send_typing=True,
        pending_messages=pending_messages,
    )


@router.message(ProfileStates.waiting_name, F.text, ~F.text.startswith("/"))
async def profile_name_handler(message: Message, state: FSMContext):
    raw_name = (message.text or "").strip()
    if await handle_incoming_crisis_message(
        getattr(message, "bot", None),
        user_id=message.from_user.id,
        chat_id=message.chat.id if getattr(message, "chat", None) else message.from_user.id,
        user_text=raw_name,
        state=state,
        scope="main",
        alert_metadata={"entry": "profile_name"},
        from_user=message.from_user,
        message_id=getattr(message, "message_id", None),
    ):
        return
    clean_name = re.sub(r"</?\s*DATA\b[^>]*>|\[/?\s*DATA\b[^\]]*\]", " ", raw_name, flags=re.IGNORECASE)
    clean_name = " ".join(re.sub(r"[\r\n\t\x00-\x1f\x7f]+", " ", clean_name).split()).strip()[:60]
    if not clean_name:
        await message.answer("Пожалуйста, напиши корректное имя (до 60 символов).")
        return
    async with async_session_maker() as session:
        user = await session.get(User, message.from_user.id)
        if user:
            user.name = clean_name
            await session.commit()

    await state.set_state(ProfileStates.waiting_gender)
    await message.answer("Укажи пол:", reply_markup=kb.gender_selection_keyboard())


@router.callback_query(ProfileStates.waiting_gender, F.data.startswith("gender_"))
async def profile_gender_handler(callback: CallbackQuery, state: FSMContext):
    gender = callback.data.split("_")[-1]
    async with async_session_maker() as session:
        user = await session.get(User, callback.from_user.id)
        user.gender = gender
        await session.commit()

    await callback.answer("Пол сохранен")
    await continue_after_profile(callback, state)


_QUICK_NAV_ALLOWED_STATES = StateFilter(
    None,
    FunnelStates.waiting_reflection,
    FunnelStates.post_analysis,
    FunnelStates.strategy_chat,
    FunnelStates.objection_chat,
)


@router.message(_QUICK_NAV_ALLOWED_STATES, F.text.in_(["Главное меню"]))
async def quick_nav_main(message: Message, state: FSMContext):
    await state.clear()
    async with async_session_maker() as session:
        await deactivate_funnel(session, message.from_user.id, "paused")
        await register_event(session, message.from_user.id, "paused", "return_to_main")
        await session.commit()
    await show_main_menu(message)


@router.message(_QUICK_NAV_ALLOWED_STATES, F.text.in_(["Практики", "Практика - гипносессия"]))
async def quick_nav_practice(message: Message, state: FSMContext):
    await state.clear()
    await show_meditation_choices(message)


@router.message(_QUICK_NAV_ALLOWED_STATES, F.text == "Стратегическая сессия")
async def quick_nav_strategy(message: Message, state: FSMContext):
    await state.clear()
    await start_strategy_session(message, state, origin="main")


@router.message(_QUICK_NAV_ALLOWED_STATES, F.text == "Настройки")
async def quick_nav_settings(message: Message, state: FSMContext):
    await state.clear()
    user_id = message.from_user.id
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
    if not user:
        return

    text = (
        "⚙️ <b>Настройки</b>\n\n"
        f"<b>Имя:</b> {html.escape(user.name or user.first_name or 'Не указано')}\n"
        f"<b>Пол:</b> {'👨 Мужской' if user.gender == 'male' else ('👩 Женский' if user.gender == 'female' else '❓ Не указан')}\n"
        f"<b>Возраст:</b> {user.age or 'Не указан'}\n"
        f"<b>Длина ответов:</b> {'📏 Обычный' if getattr(user, 'response_length', 'normal') != 'short' else '📏 Короткий'}\n"
    )
    await message.answer(text, parse_mode='HTML', reply_markup=kb.user_settings_keyboard(user))


@router.callback_query(F.data == "menu_funnel_start")
async def menu_funnel_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await show_meditation_choices(callback, start_new_journey=True)


@router.callback_query(F.data == "menu_strategy_session")
async def menu_strategy_session(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await start_strategy_session(callback, state, origin="main")


@router.callback_query(F.data == "funnel_intro_start")
async def funnel_intro_start(callback: CallbackQuery):
    await callback.answer()
    await show_meditation_choices(callback)


@router.callback_query(F.data == "funnel_about_method")
async def funnel_about_method(callback: CallbackQuery):
    async with async_session_maker() as session:
        state = await get_or_create_funnel_state(session, callback.from_user.id)
        await register_event(session, callback.from_user.id, state.stage, "about_method_opened", meditation_id=state.meditation_id)
        await session.commit()

    content = await get_content("funnel_about_method")
    builder = InlineKeyboardBuilder()
    builder.button(text="Да, начнём", callback_data="funnel_intro_start")
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    await callback.answer()
    await send_content(callback, content.text_content if content else "Подробнее о методе.", content.media if content else None, builder.as_markup())


@router.callback_query(F.data.startswith("funnel_choice_"))
async def funnel_choice_page(callback: CallbackQuery):
    page = int(callback.data.split("_")[-1])
    await callback.answer()
    await show_meditation_choices(callback, page)


@router.callback_query(F.data.startswith("funnel_card_"))
async def funnel_card(callback: CallbackQuery):
    _, _, meditation_id, page = callback.data.split("_")
    await callback.answer()
    await show_meditation_card(callback, int(meditation_id), int(page))


@router.callback_query(F.data.startswith("funnel_listen_"))
async def funnel_listen(callback: CallbackQuery):
    meditation_id = int(callback.data.split("_")[-1])
    await callback.answer()
    await send_meditation(callback, meditation_id)


@router.callback_query(F.data == "funnel_heard")
async def funnel_heard(callback: CallbackQuery, state: FSMContext):
    await callback.answer()
    await request_reflection(callback, state)


@router.message(FunnelStates.waiting_reflection, ~F.text.startswith("/"))
async def funnel_reflection_message(message: Message, state: FSMContext):
    if not message.text or not message.text.strip():
        return
    user_id = message.from_user.id
    claimed, claim_key = claim_telegram_message_once(
        getattr(message, "bot", None),
        message,
        scope="funnel_reflection",
        content_fingerprint=message.text,
    )
    if not claimed:
        return

    persisted = False
    try:
        async with get_user_chat_lock(user_id):
            chat_id = message.chat.id if hasattr(message, "chat") and message.chat else user_id
            if await handle_incoming_crisis_message(
                getattr(message, "bot", None),
                user_id=user_id,
                chat_id=chat_id,
                user_text=message.text,
                state=state,
                scope="funnel",
                topic_slug="funnel_demo",
                dialogue_id=1,
                alert_metadata={"entry": "funnel_reflection"},
                from_user=message.from_user,
                message_id=getattr(message, "message_id", None),
            ):
                return
            if state is not None and hasattr(state, "get_state"):
                try:
                    cur_state = await state.get_state()
                except Exception:
                    cur_state = None
                if cur_state == FunnelStates.post_analysis.state:
                    await post_analysis_message(message, state)
                    return

            from handlers import check_and_request_ai_disclaimer

            async with async_session_maker() as session:
                user = await session.get(User, user_id)
                if user and user.is_blocked:
                    await message.answer("⛔️ Ты заблокирован(а) администратором.")
                    return
                funnel_state = await get_or_create_funnel_state(session, user_id)
                med_id = funnel_state.meditation_id if funnel_state else None
                if not user or not user.ai_disclaimer_accepted_at or (user.ai_disclaimer_version or 0) < 1:
                    chat_id = message.chat.id if hasattr(message, "chat") and message.chat else user_id
                    await check_and_request_ai_disclaimer(
                        message.bot,
                        user_id,
                        chat_id,
                        flow_type="funnel_reflection",
                        payload={"reflection_text": message.text, "meditation_id": med_id},
                    )
                    return

            await deliver_analysis(message, state, message.text)
            persisted = True
    except Exception:
        if not persisted:
            release_telegram_message_claim(claim_key)
        raise


@router.callback_query(F.data.in_(["funnel_resume_choice", "funnel_restart"]))
async def funnel_resume_choice(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await show_meditation_choices(callback, start_new_journey=True)


@router.callback_query(F.data.in_(["funnel_interest_yes", "strategy_session_start"]))
async def funnel_interest_yes(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await show_vitaly_method(callback)


@router.callback_query(F.data == "funnel_offer_requested")
async def funnel_offer_requested(callback: CallbackQuery, state: FSMContext):
    if await _guard_crisis_commercial_path(callback, state=state):
        await callback.answer()
        return
    await state.clear()
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, callback.from_user.id)
        # This callback is reachable only from the meditation funnel.  Persist
        # the source before rendering the offer so the practice switch remains
        # available for this journey while main-menu entries keep it hidden.
        funnel_state.strategy_origin = "funnel"
        await register_event(
            session,
            callback.from_user.id,
            funnel_state.stage,
            "offer_requested",
            meditation_id=funnel_state.meditation_id,
        )
        user_row = await session.get(User, callback.from_user.id)
        offer_dialogue_id = int(getattr(user_row, "current_dialogue_id", 1) or 1)
        await session.commit()
    schedule_automation_events(
        callback.bot,
        user_id=callback.from_user.id,
        dialogue_id=offer_dialogue_id,
        scope="funnel",
        topic_slug="funnel_demo",
        events=("offer_requested",),
        metadata={"topic": "Стратегическая сессия"},
    )
    await callback.answer()
    await show_strategy_sales(callback)


@router.callback_query(F.data == "funnel_no_strategy_selected")
async def funnel_no_strategy_selected(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await show_no_strategy_options(callback)


@router.callback_query(F.data == "funnel_interest_no")
async def funnel_interest_no(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await show_no_strategy_options(callback)


@router.callback_query(F.data == "funnel_show_sales")
async def funnel_show_sales(callback: CallbackQuery, state: FSMContext):
    if await _guard_crisis_commercial_path(callback, state=state):
        await callback.answer()
        return
    await state.clear()
    await callback.answer()
    await show_strategy_sales(callback)


@router.callback_query(F.data == "funnel_vitaly_method")
async def funnel_vitaly_method(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await show_vitaly_method(callback)


@router.callback_query(F.data == "funnel_show_faq")
async def funnel_show_faq(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(FunnelStates.strategy_chat)
    await callback.answer()
    await show_strategy_faq(callback)


@router.callback_query(F.data.in_(["funnel_resume_strategy"]))
async def funnel_resume_strategy(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await show_vitaly_method(callback)


@router.callback_query(F.data == "funnel_resume_sales")
async def funnel_resume_sales(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await show_strategy_sales(callback)


@router.callback_query(F.data == "funnel_resume_materials")
async def funnel_resume_materials(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    from handlers import show_books
    await show_books(callback, bot=callback.bot)


@router.callback_query(F.data == "funnel_get_book")
async def funnel_get_book(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    from handlers import show_books
    await show_books(callback, bot=callback.bot)


@router.callback_query(F.data == "funnel_remind_7d")
async def funnel_remind_7d(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    async with _funnel_followup_lock(), async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, callback.from_user.id)
        user = await session.get(User, callback.from_user.id)
        config = await get_funnel_config(session)
        if user and user.crisis_detected_at:
            await cancel_nurture_campaign(session, funnel_state)
            funnel_state.is_active = False
            await session.commit()
            await callback.answer("Автоматические сообщения отключены для этого профиля", show_alert=True)
            return
        if not config.remarketing_enabled:
            await callback.answer("Ремаркетинг сейчас выключен", show_alert=True)
            return
        funnel_state.stage = "remarketing_7d"
        funnel_state.is_active = True
        funnel_state.next_followup_at = msk_now() + timedelta(days=7)
        funnel_state.followup_sequence_anchor = msk_now()
        funnel_state.reminder_count = 0
        await register_event(session, callback.from_user.id, "remarketing_7d", "remarketing_7d_scheduled")
        await session.commit()
    await callback.answer()
    await callback.message.answer("Договорились! Я напомню тебе о сессии через неделю. 👋")


@router.callback_query(F.data == "funnel_start_objections")
async def funnel_start_objections(callback: CallbackQuery, state: FSMContext):
    if await _guard_crisis_commercial_path(callback, state=state):
        await callback.answer()
        return
    await state.clear()
    await callback.answer()
    await start_objection_dialogue(callback, state)


@router.callback_query(F.data == "funnel_open_landing")
async def funnel_open_landing(callback: CallbackQuery, state: FSMContext | None = None):
    if await _guard_crisis_commercial_path(callback, state=state):
        await callback.answer()
        return
    await callback.answer()
    async with async_session_maker() as session:
        funnel_state = await get_or_create_funnel_state(session, callback.from_user.id)
        await register_event(
            session,
            callback.from_user.id,
            funnel_state.stage,
            "signup_clicked",
            meditation_id=funnel_state.meditation_id,
        )
        user_row = await session.get(User, callback.from_user.id)
        signup_dialogue_id = int(getattr(user_row, "current_dialogue_id", 1) or 1)
        await session.commit()
    schedule_automation_events(
        callback.bot,
        user_id=callback.from_user.id,
        dialogue_id=signup_dialogue_id,
        scope="funnel",
        topic_slug="funnel_demo",
        events=("signup_clicked",),
        metadata={"topic": "Стратегическая сессия"},
    )
    origin_stage = None
    return_callback = None
    if state is not None:
        try:
            data = await state.get_data()
        except Exception:
            data = None
        if isinstance(data, dict):
            origin_stage = data.get("ai_landing_origin_stage")
            return_callback = data.get("ai_landing_return_callback")
    await open_landing(
        callback,
        origin_stage=origin_stage,
        return_callback=return_callback,
    )


@router.callback_query(F.data == "funnel_to_main")
async def funnel_to_main(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    async with async_session_maker() as session:
        await deactivate_funnel(session, callback.from_user.id, "paused")
        await register_event(session, callback.from_user.id, "paused", "return_to_main")
        await session.commit()
    await callback.answer()
    await show_main_menu(callback)


@router.message(FunnelStates.post_analysis, F.text, ~F.text.startswith("/"))
async def post_analysis_message(message: Message, state: FSMContext):
    if await handle_incoming_crisis_message(
        getattr(message, "bot", None),
        user_id=message.from_user.id,
        chat_id=message.chat.id if getattr(message, "chat", None) else message.from_user.id,
        user_text=message.text,
        state=state,
        scope="funnel",
        topic_slug="funnel_demo",
        dialogue_id=1,
        alert_metadata={"entry": "post_analysis"},
        from_user=message.from_user,
        message_id=getattr(message, "message_id", None),
    ):
        return
    if await _guard_crisis_commercial_path(message, state=state):
        return
    await message.answer("Выбери другую практику или вернись в главное меню.", reply_markup=await configured_analysis_keyboard())


@router.message(FunnelStates.strategy_chat, ~F.text.startswith("/"))
async def strategy_chat_message(message: Message, state: FSMContext):
    await handle_strategy_message(message, state)


@router.message(FunnelStates.objection_chat, ~F.text.startswith("/"))
async def objection_chat_message(message: Message, state: FSMContext):
    await handle_objection_message(message, state)


def funnel_admin_menu_keyboard(role: AdminRole | str | None = None):
    builder = InlineKeyboardBuilder()
    buttons = [
        ("🧘 Медитации", "admin_funnel_meds_0"),
        ("✏️ Сообщения воронки", "admin_funnel_content"),
        ("⚙️ Настройки воронки", "admin_funnel_config"),
        ("📊 Аналитика", "admin_funnel_stats_all"),
        ("💳 Лиды и оплаты", "admin_funnel_landings_all_0"),
        ("🧪 Проверка и ручное обслуживание", "admin_funnel_tools"),
    ]
    for text, callback_data in buttons:
        permission = permission_for_callback(callback_data)
        if role is None or permission is None or role_has_permission(role, permission):
            builder.button(text=text, callback_data=callback_data)
    builder.button(text="⬅️ В контент и программы", callback_data="admin_section_content")
    builder.adjust(1)
    return builder.as_markup()


def _funnel_admin_cancel_keyboard(callback_data: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Отмена", callback_data=callback_data)]]
    )


def _funnel_admin_confirmation_keyboard(confirm_callback: str, cancel_callback: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Да, продолжить", callback_data=confirm_callback)],
            [InlineKeyboardButton(text="⬅️ Отмена", callback_data=cancel_callback)],
        ]
    )


async def _ask_funnel_admin_confirmation(
    callback: CallbackQuery,
    text: str,
    confirm_callback: str,
    cancel_callback: str,
) -> None:
    await send_content(
        callback,
        f"⚠️ <b>Подтвердите действие</b>\n\n{text}",
        reply_markup=_funnel_admin_confirmation_keyboard(confirm_callback, cancel_callback),
    )
    await callback.answer()


def funnel_stats_keyboard(period_key: str):
    builder = InlineKeyboardBuilder()
    for key, (label, _) in STATS_PERIODS.items():
        text = f"✅ {label}" if key == period_key else label
        builder.button(text=text, callback_data=f"admin_funnel_stats_{key}")
    builder.button(text="💾 Экспорт CSV", callback_data=f"admin_funnel_stats_export_{period_key}")
    builder.button(text="⬅️ Назад", callback_data="admin_funnel_settings")
    builder.adjust(2, 2, 1, 1)
    return builder.as_markup()


def funnel_landing_list_keyboard(items: list[FunnelLanding], status_filter: str, page: int, total_pages: int):
    builder = InlineKeyboardBuilder()

    filter_buttons = []
    for key, label in LANDING_STATUS_FILTERS.items():
        text = f"✅ {label}" if key == status_filter else label
        filter_buttons.append(InlineKeyboardButton(text=text, callback_data=f"admin_funnel_landings_{key}_0"))
    builder.row(*filter_buttons)

    for landing in items:
        status_icon = "✅" if landing.status == "paid" else "📝" if landing.status == "form_submitted" else "🟡" if landing.status == "opened" else "❌"
        opened_str = format_msk(landing.opened_at, "%d.%m %H:%M")
        builder.row(InlineKeyboardButton(
            text=f"{status_icon} {opened_str} • {landing.user_id}",
            callback_data=f"admin_flanding_{landing.id}_{status_filter}_{page}",
        ))

    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"admin_funnel_landings_{status_filter}_{target}",
    ))

    builder.row(InlineKeyboardButton(text="💾 Экспорт CSV", callback_data=f"admin_flandings_export_{status_filter}"))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_funnel_settings"))
    return builder.as_markup()


def funnel_landing_detail_keyboard(landing_id: int, user_id: int, status_filter: str, page: int):
    builder = InlineKeyboardBuilder()
    context = f"_{status_filter}_{page}"
    builder.button(text="✅ Отметить как оплачено", callback_data=f"admin_flanding_mark_paid_{landing_id}{context}")
    builder.button(text="📝 Отметить как анкету", callback_data=f"admin_flanding_mark_form_{landing_id}{context}")
    builder.button(text="🟡 Отметить как открыта", callback_data=f"admin_flanding_mark_opened_{landing_id}{context}")
    builder.button(text="❌ Отметить как не оплачена", callback_data=f"admin_flanding_mark_failed_{landing_id}{context}")
    profile_status_code = {
        "all": "all",
        "opened": "opened",
        "form_submitted": "form",
        "paid": "paid",
        "failed": "failed",
    }.get(status_filter, "all")
    profile_return = f"landing_{profile_status_code}_{page}"
    builder.button(text="👤 Профиль клиента", callback_data=f"admin_user_profile_{user_id}:{profile_return}")
    builder.button(text="📄 Данные заявки", callback_data=f"admin_flanding_payload_{landing_id}")
    builder.button(text="⬅️ К списку", callback_data=f"admin_funnel_landings_{status_filter}_{page}")
    builder.adjust(2, 2, 1, 1, 1)
    return builder.as_markup()


def funnel_tools_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="🚀 Запустить воронку себе", callback_data="admin_ftool_start_self")
    builder.button(text="🔗 Ссылка запуска воронки", callback_data="admin_ftool_link")
    builder.button(text="🧘 Показать выбор практик себе", callback_data="admin_ftool_choice_self")
    builder.button(text="⏰ Тестовое напоминание себе", callback_data="admin_ftool_followup_self")
    builder.button(text="♻️ Сбросить мою воронку", callback_data="admin_ftool_reset_self")
    builder.button(text="⬅️ Назад", callback_data="admin_funnel_settings")
    builder.adjust(1)
    return builder.as_markup()


def admin_user_funnel_keyboard(user_id: int, return_callback: str = "admin_clients_list_0"):
    builder = InlineKeyboardBuilder()
    context_suffix = ""
    if ":clientctx_" in return_callback:
        context_suffix = f":{return_callback.rsplit(':', 1)[1]}"
    builder.button(text="⏰ Отправить напоминание", callback_data=f"admin_user_funnel_followup_{user_id}{context_suffix}")
    builder.button(text="♻️ Сбросить состояние", callback_data=f"admin_user_funnel_reset_{user_id}{context_suffix}")
    builder.button(text="👤 К профилю", callback_data=f"admin_user_profile_{user_id}{context_suffix}")
    builder.button(text="⬅️ К списку", callback_data=return_callback)
    builder.adjust(1)
    return builder.as_markup()


@router.callback_query(F.data == "admin_funnel_settings")
async def admin_funnel_settings(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    await callback.answer()
    role = await get_admin_role(callback.from_user.id)
    await send_content(
        callback,
        "🌀 <b>Воронка гипносессий</b>\n\n"
        "Здесь настраиваются практики, сообщения и автоматические напоминания после практики.\n"
        "Статус и результат изменения показываются на каждом экране.",
        None,
        funnel_admin_menu_keyboard(role),
    )


FUNNEL_CONTENT_ITEMS = {
    "funnel_intro": "Приветствие сценария",
    "funnel_about_method": "Описание метода",
    "funnel_choice_intro": "Экран выбора практики",
    "funnel_reflection_prompt": "Текст после практики (запрос ощущений/инсайтов)",
    "funnel_listen_instruction": "Инструкция перед прослушиванием",
    "funnel_after_analysis_offer": "Кнопка после разбора ИИ",
    "funnel_fallback_text": "Ответ при ошибке разбора",
    "crisis_contacts": "Контакты помощи при кризисе",
    "funnel_vitaly_method": "Блок о Виталии и методе",
    "funnel_strategy_sales": "Подробный оффер сессии",
    "funnel_strategy_faq": "FAQ по стратегической сессии",
    "funnel_no_strategy": "Ветка 'Пока нет'",
    "funnel_objection_intro": "Старт диалога по возражениям",
    "funnel_landing_intro": "Подводка к странице оплаты",
    "session_completed": "Экран завершения сессии ИИ",
    "funnel_resume_text": "Сообщение возврата",
    "funnel_timeout_unstarted": "Таймаут: медитация не начата (2ч)",
    "funnel_timeout_uncompleted": "Таймаут: рефлексия не сдана (2ч)",
    "funnel_reminder_step_1": "Напоминание после практики: шаг 1 (день 1)",
    "funnel_reminder_step_2": "Напоминание после практики: шаг 2 (день 2)",
    "funnel_reminder_step_3": "Напоминание после практики: шаг 3 (день 3)",
    "funnel_reminder_step_4": "Напоминание после практики: шаг 4 (день 7)",
    "funnel_reminder_step_5": "Напоминание после практики: шаг 5 (день 14)",
    "funnel_reminder_7d_remarketing": "Ремаркетинг отказа (через 7 дней)",
    "strategy_session_intro": "Вступление в диалог с ИИ",
    "disclaimer_text": "Дисклеймер",
    "btn_funnel_landing": "Кнопка страницы оплаты",
    "btn_vitaly_channel": "Кнопка канала Виталия",
    "btn_vitaly_questions": "Кнопка вопросов Виталию",
}


def funnel_content_keyboard():
    builder = InlineKeyboardBuilder()
    for key, label in FUNNEL_CONTENT_ITEMS.items():
        builder.button(text=label, callback_data=f"admin_fcont_{key}")
    builder.button(text="⬅️ Назад", callback_data="admin_funnel_settings")
    builder.adjust(1)
    return builder.as_markup()


async def show_admin_funnel_content(target):
    await send_content(target, "Выберите сообщение сценария для редактирования.", None, funnel_content_keyboard())


@router.callback_query(F.data == "admin_funnel_content")
async def admin_funnel_content(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    await callback.answer()
    await show_admin_funnel_content(callback)


@router.callback_query(F.data.startswith("admin_fcont_"))
async def admin_funnel_content_edit(callback: CallbackQuery, state: FSMContext):
    key = callback.data.replace("admin_fcont_", "", 1)
    if key not in FUNNEL_CONTENT_ITEMS:
        await callback.answer("Не найдено", show_alert=True)
        return
    await state.clear()
    await state.set_state(FunnelAdminStates.edit_content)
    await state.update_data(content_key=key)

    prompt = "Отправьте новый текст, фото или видео."
    if key.startswith("btn_"):
        prompt = "Отправьте новый текст кнопки."

    builder = InlineKeyboardBuilder()
    content = None
    async with async_session_maker() as session:
        content = await session.get(Content, key, options=[selectinload(Content.media)])
        if content and content.media:
            builder.button(text="🗑 Удалить медиа", callback_data=f"confirm_del_fcont_media_{key}")
    builder.button(text="⬅️ Назад", callback_data="admin_funnel_content")
    builder.adjust(1)
    await callback.answer()

    info_lines = [f"<b>{FUNNEL_CONTENT_ITEMS[key]}</b>\n"]
    if content:
        if content.text_content:
            preview_text = truncate_html_preview(content.text_content, max_length=1200)
            info_lines.append(f"<b>Текущий текст:</b>\n{preview_text}\n")
        if content.button_text:
            info_lines.append(f"<b>Текст кнопки:</b> <code>{content.button_text}</code>")
        if content.link_url:
            info_lines.append(f"<b>Ссылка:</b> <code>{content.link_url}</code>")
        if content.media:
            media_types = ", ".join(m.file_type for m in content.media)
            info_lines.append(f"<b>Текущее медиа:</b> {media_types}")
    info_lines.append(f"\n{prompt}")
    msg_text = "\n".join(info_lines)

    media = content.media if content else None
    await send_content(callback, msg_text, media, builder.as_markup())


async def _execute_funnel_content_media_delete(callback: CallbackQuery, state: FSMContext | None, key: str):
    if state is not None:
        await state.clear()
    async with async_session_maker() as session:
        await session.execute(delete(ContentMedia).where(ContentMedia.content_key == key))
        await session.commit()
    invalidate_content_cache(key)
    await callback.answer("Медиа удалено", show_alert=True)
    await show_admin_funnel_content(callback)


@router.callback_query(F.data.startswith("del_fcont_media_"))
async def admin_del_fcont_media(callback: CallbackQuery, state: FSMContext):
    key = callback.data.replace("del_fcont_media_", "", 1)
    if isinstance(callback, CallbackQuery):
        if key not in FUNNEL_CONTENT_ITEMS:
            await callback.answer("Элемент не найден.", show_alert=True)
            return
        async with async_session_maker() as session:
            content = await session.get(Content, key, options=[selectinload(Content.media)])
        if not content or not content.media:
            await callback.answer("Медиа уже удалено.", show_alert=True)
            return
        await _ask_funnel_admin_confirmation(
            callback,
            f"Медиа в разделе «{html.escape(FUNNEL_CONTENT_ITEMS[key])}» будет удалено. Текст сохранится.",
            f"confirmed_del_fcont_media_{key}",
            f"admin_fcont_{key}",
        )
        return
    await _execute_funnel_content_media_delete(callback, state, key)


@router.callback_query(F.data.startswith("confirmed_del_fcont_media_"))
async def confirmed_admin_del_fcont_media(callback: CallbackQuery, state: FSMContext | None = None):
    key = callback.data.removeprefix("confirmed_del_fcont_media_")
    if key not in FUNNEL_CONTENT_ITEMS:
        await callback.answer("Элемент не найден.", show_alert=True)
        return
    await _execute_funnel_content_media_delete(callback, state, key)


@router.callback_query(F.data.startswith("confirm_del_fcont_media_"))
async def confirm_del_fcont_media(callback: CallbackQuery, state: FSMContext | None = None):
    if state is not None:
        await state.clear()
    key = callback.data.removeprefix("confirm_del_fcont_media_")
    if key not in FUNNEL_CONTENT_ITEMS:
        await callback.answer("Элемент не найден.", show_alert=True)
        return
    async with async_session_maker() as session:
        content = await session.get(Content, key, options=[selectinload(Content.media)])
    if not content or not content.media:
        await callback.answer("Медиа уже удалено.", show_alert=True)
        return
    await _ask_funnel_admin_confirmation(
        callback,
        f"Медиа в разделе «{html.escape(FUNNEL_CONTENT_ITEMS[key])}» будет удалено. Текст сохранится.",
        f"confirmed_del_fcont_media_{key}",
        f"admin_fcont_{key}",
    )


@router.message(FunnelAdminStates.edit_content, F.text, ~F.text.startswith("/"))
async def admin_funnel_content_save(message: Message, state: FSMContext):
    if (message.text or "").strip().lower() in ("/cancel", "отмена", "назад"):
        await state.clear()
        await message.answer("Редактирование отменено.")
        await show_admin_funnel_content(message)
        return
    data = await state.get_data()
    key = data["content_key"]
    text_value = message.html_text or message.caption or message.text

    async with async_session_maker() as session:
        content = await session.get(Content, key, options=[selectinload(Content.media)])
        if not content:
            content = Content(key=key)
            session.add(content)

        if key.startswith("btn_"):
            content.button_text = text_value
            await session.commit()
            invalidate_content_cache(key)
            await state.set_state(FunnelAdminStates.edit_content_url)
            await message.answer("Теперь отправьте ссылку для кнопки.")
            return

        if text_value and text_value != ".":
            content.text_content = text_value

        has_media = bool(content.media) if content.media else False
        if message.photo or message.video:
            await session.execute(delete(ContentMedia).where(ContentMedia.content_key == key))
            if message.photo:
                session.add(ContentMedia(content_key=key, file_type="photo", file_id=message.photo[-1].file_id))
            elif message.video:
                session.add(ContentMedia(content_key=key, file_type="video", file_id=message.video.file_id))
            has_media = True

        await session.commit()
        invalidate_content_cache(key)

        # Предупреждение о длине caption
        final_text = content.text_content or ""
        if has_media and len(final_text) > 1024:
            await message.answer(
                f"⚠️ Текст ({len(final_text)} символов) превышает лимит подписи к медиа (1024). "
                f"При отправке пользователю медиа и текст будут отправлены отдельными сообщениями. "
                f"Сократите текст до 1024 символов, чтобы они были в одном сообщении."
            )

    await state.clear()
    await message.answer("Контент обновлён.")
    await show_admin_funnel_content(message)


@router.message(FunnelAdminStates.edit_content, F.photo | F.video)
async def admin_funnel_content_save_media(message: Message, state: FSMContext):
    data = await state.get_data()
    key = data["content_key"]
    text_value = message.caption or ""

    async with async_session_maker() as session:
        content = await session.get(Content, key, options=[selectinload(Content.media)])
        if not content:
            content = Content(key=key)
            session.add(content)

        if text_value and text_value != "." and not key.startswith("btn_"):
            content.text_content = text_value

        await session.execute(delete(ContentMedia).where(ContentMedia.content_key == key))
        if message.photo:
            session.add(ContentMedia(content_key=key, file_type="photo", file_id=message.photo[-1].file_id))
        elif message.video:
            session.add(ContentMedia(content_key=key, file_type="video", file_id=message.video.file_id))
        await session.commit()
        invalidate_content_cache(key)

        # Предупреждение о длине caption
        final_text = content.text_content or ""
        if len(final_text) > 1024:
            await message.answer(
                f"⚠️ Текст ({len(final_text)} символов) превышает лимит подписи к медиа (1024). "
                f"При отправке медиа и текст будут отдельными сообщениями. "
                f"Сократите текст до 1024 символов, чтобы они были в одном."
            )

    await state.clear()
    await message.answer("Контент обновлён.")
    await show_admin_funnel_content(message)


@router.message(FunnelAdminStates.edit_content_url, F.text, ~F.text.startswith("/"))
async def admin_funnel_content_url_save(message: Message, state: FSMContext):
    raw_text = (message.text or "").strip()
    if raw_text.lower() in ("/cancel", "отмена", "назад"):
        await state.clear()
        await message.answer("Редактирование отменено.")
        await show_admin_funnel_content(message)
        return
    data = await state.get_data()
    key = data.get("content_key")
    if not key:
        await state.clear()
        await message.answer("Сессия редактирования устарела. Откройте раздел заново.")
        return
    async with async_session_maker() as session:
        content = await session.get(Content, key)
        if content and raw_text != ".":
            content.link_url = raw_text
            await session.commit()
            invalidate_content_cache(key)

    await state.clear()
    await message.answer("Кнопка обновлена.")
    await show_admin_funnel_content(message)


def funnel_config_keyboard(config: FunnelConfig | None = None):
    timeouts_status = "✅ ВКЛ" if config is None or config.meditation_timeouts_enabled else "⛔ ВЫКЛ"
    nurture_status = "✅ ВКЛ" if config is None or config.nurture_enabled else "⛔ ВЫКЛ"
    remarketing_status = "✅ ВКЛ" if config is None or config.remarketing_enabled else "⛔ ВЫКЛ"
    builder = InlineKeyboardBuilder()
    builder.button(text="📄 Медитаций на страницу", callback_data="admin_fcfg_page")
    builder.button(text="⏱ Интервал таймаута медитации", callback_data="admin_fcfg_timeout")
    builder.button(text=f"⏱ Таймауты: {timeouts_status}", callback_data="admin_fcfg_toggle_timeouts")
    builder.button(text="📅 Интервалы после практики (дни)", callback_data="admin_fcfg_intervals")
    builder.button(text=f"📅 Напоминания после практики: {nurture_status}", callback_data="admin_fcfg_toggle_nurture")
    builder.button(text=f"🔁 Повторное предложение через 7 дней: {remarketing_status}", callback_data="admin_fcfg_toggle_remarketing")
    builder.button(text="🚪 Окно возврата (часы)", callback_data="admin_fcfg_resume")
    builder.button(text="⬅️ Назад", callback_data="admin_funnel_settings")
    builder.adjust(1)
    return builder.as_markup()


async def show_admin_funnel_config(target):
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
        intervals = parse_reminder_intervals(config.reminder_intervals)
        n_touches = len(intervals)
        timeouts_status = "включены" if config.meditation_timeouts_enabled else "выключены"
        nurture_status = "включены" if config.nurture_enabled else "выключены"
        remarketing_status = "включён" if config.remarketing_enabled else "выключен"
        text = (
            f"<b>⚙️ Настройки воронки</b>\n\n"
            f"📄 Медитаций на страницу: <code>{config.page_size}</code>\n"
            f"⏱ Таймауты неактивности: <b>{timeouts_status}</b>, <code>{config.meditation_timeout_hours or 2.0} ч.</code>\n"
            f"📅 Интервалы напоминаний после практики: <code>{config.reminder_intervals or '1, 2, 3, 7, 14'}</code>\n"
            f"Напоминания после практики: <b>{nurture_status}</b>\n"
            f"Количество касаний: {n_touches} из 5\n"
            f"🔁 Ремаркетинг через 7 дней: <b>{remarketing_status}</b>\n"
            f"🚪 Окно возврата: <code>{config.resume_after_hours} ч.</code>"
        )
    await send_content(target, text, None, funnel_config_keyboard(config))


@router.callback_query(F.data == "admin_funnel_config")
async def admin_funnel_config(callback: CallbackQuery, state: FSMContext = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state:
        await state.clear()
    await callback.answer()
    await show_admin_funnel_config(callback)


@router.callback_query(F.data == "admin_fcfg_toggle_timeouts")
async def admin_fcfg_toggle_timeouts(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    async with _funnel_followup_lock(), async_session_maker() as session:
        config = await get_funnel_config(session)
        config.meditation_timeouts_enabled = not config.meditation_timeouts_enabled
        enabled = config.meditation_timeouts_enabled
        if not enabled:
            await session.execute(
                update(FunnelState)
                .where(FunnelState.stage_timeout_at != None)
                .values(stage_timeout_at=None, stage_timeout_sent=True)
            )
        await session.commit()
    await callback.answer(f"Таймауты неактивности {'включены' if enabled else 'выключены'}")
    await show_admin_funnel_config(callback)


@router.callback_query(F.data == "admin_fcfg_toggle_nurture")
async def admin_fcfg_toggle_nurture(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    async with _funnel_followup_lock(), async_session_maker() as session:
        config = await get_funnel_config(session)
        config.nurture_enabled = not config.nurture_enabled
        enabled = config.nurture_enabled
        if not enabled:
            await session.execute(
                update(FunnelState)
                .where(
                    FunnelState.next_followup_at != None,
                    FunnelState.stage != "remarketing_7d",
                )
                .values(next_followup_at=None, followup_sequence_anchor=None)
            )
        await session.commit()
    await callback.answer(f"Напоминания после практики {'включены' if enabled else 'выключены'}")
    await show_admin_funnel_config(callback)


@router.callback_query(F.data == "admin_fcfg_toggle_remarketing")
async def admin_fcfg_toggle_remarketing(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    async with _funnel_followup_lock(), async_session_maker() as session:
        config = await get_funnel_config(session)
        config.remarketing_enabled = not config.remarketing_enabled
        enabled = config.remarketing_enabled
        if not enabled:
            await session.execute(
                update(FunnelState)
                .where(
                    FunnelState.stage == "remarketing_7d",
                    FunnelState.next_followup_at != None,
                )
                .values(
                    next_followup_at=None,
                    followup_sequence_anchor=None,
                    is_active=False,
                    stage="completed_unconverted",
                )
            )
        await session.commit()
    await callback.answer(f"Ремаркетинг через 7 дней {'включён' if enabled else 'выключен'}")
    await show_admin_funnel_config(callback)


@router.callback_query(F.data == "admin_fcfg_page")
async def admin_fcfg_page(callback: CallbackQuery, state: FSMContext):
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
    await state.clear()
    await state.set_state(FunnelAdminStates.set_page_size)
    await callback.answer()
    await callback.message.answer(
        f"Текущее значение: <b>{config.page_size}</b>\n\n"
        f"Введи новое количество медитаций на страницу (целое число) или /cancel:",
        parse_mode="HTML",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_config"),
    )


@router.callback_query(F.data == "admin_fcfg_timeout")
async def admin_fcfg_timeout(callback: CallbackQuery, state: FSMContext):
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
    await state.clear()
    await state.set_state(FunnelAdminStates.set_meditation_timeout)
    await callback.answer()
    await callback.message.answer(
        f"Текущее значение: <b>{config.meditation_timeout_hours or 2.0} ч.</b>\n\n"
        f"Введи таймаут неактивности медитации в часах (например, 2 или 1.5) или /cancel:",
        parse_mode="HTML",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_config"),
    )


@router.callback_query(F.data == "admin_fcfg_intervals")
async def admin_fcfg_intervals(callback: CallbackQuery, state: FSMContext):
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
    await state.clear()
    await state.set_state(FunnelAdminStates.set_nurture_intervals)
    await callback.answer()
    await callback.message.answer(
        f"Текущие интервалы: <b>{config.reminder_intervals or '1, 2, 3, 7, 14'}</b>\n\n"
        f"Введи последовательность дней через запятую (например: 1, 2, 3, 7, 14) или /cancel:",
        parse_mode="HTML",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_config"),
    )


@router.callback_query(F.data == "admin_fcfg_resume")
async def admin_fcfg_resume(callback: CallbackQuery, state: FSMContext):
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
    await state.clear()
    await state.set_state(FunnelAdminStates.set_resume_hours)
    await callback.answer()
    await callback.message.answer(
        f"Текущее значение: <b>{config.resume_after_hours} ч.</b>\n\n"
        f"Введи количество часов окна возврата (целое число) или /cancel:",
        parse_mode="HTML",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_config"),
    )


@router.message(FunnelAdminStates.set_page_size, F.text, ~F.text.startswith("/"))
async def save_page_size(message: Message, state: FSMContext):
    raw = (message.text or "").strip()
    if raw.lower() in ("отмена", "назад"):
        await state.clear()
        await show_admin_funnel_config(message)
        return
    try:
        val = int(raw)
        if val <= 0:
            raise ValueError
    except ValueError:
        await message.answer("Введи положительное целое число или /cancel:")
        return
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
        config.page_size = val
        await session.commit()
    await state.clear()
    await show_admin_funnel_config(message)


@router.message(FunnelAdminStates.set_meditation_timeout, F.text, ~F.text.startswith("/"))
async def save_meditation_timeout(message: Message, state: FSMContext):
    raw = (message.text or "").strip()
    if raw.lower() in ("отмена", "назад"):
        await state.clear()
        await show_admin_funnel_config(message)
        return
    try:
        val = float(raw.replace(",", "."))
        if not math.isfinite(val) or val <= 0:
            raise ValueError
    except ValueError:
        await message.answer("Введи положительное число (например 2 или 1.5) или /cancel:")
        return
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
        config.meditation_timeout_hours = val
        await session.commit()
    await state.clear()
    await show_admin_funnel_config(message)


def validate_nurture_intervals(text: str) -> list[int] | None:
    try:
        parts = [int(p.strip()) for p in text.strip().split(",") if p.strip()]
    except Exception:
        return None
    if not (1 <= len(parts) <= 5):
        return None
    if any(p <= 0 for p in parts):
        return None
    for i in range(len(parts) - 1):
        if parts[i] >= parts[i + 1]:
            return None
    return parts


@router.message(FunnelAdminStates.set_nurture_intervals, F.text, ~F.text.startswith("/"))
async def save_nurture_intervals(message: Message, state: FSMContext):
    raw = (message.text or "").strip()
    if raw.lower() in ("отмена", "назад"):
        await state.clear()
        await show_admin_funnel_config(message)
        return
    valid_parts = validate_nurture_intervals(raw)
    if not valid_parts:
        await message.answer(
            "Некорректный ввод! Введи от 1 до 5 строго возрастающих положительных чисел через запятую (например: 1, 2, 3, 7, 14) или /cancel:"
        )
        return
    norm_val = ", ".join(str(p) for p in valid_parts)
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
        config.reminder_intervals = norm_val
        await session.commit()
    await state.clear()
    await show_admin_funnel_config(message)


@router.message(FunnelAdminStates.set_resume_hours, F.text, ~F.text.startswith("/"))
async def save_resume_hours(message: Message, state: FSMContext):
    raw = (message.text or "").strip()
    if raw.lower() in ("отмена", "назад"):
        await state.clear()
        await show_admin_funnel_config(message)
        return
    try:
        val = int(raw)
        if val <= 0:
            raise ValueError
    except ValueError:
        await message.answer("Введи положительное целое число или /cancel:")
        return
    async with async_session_maker() as session:
        config = await get_funnel_config(session)
        config.resume_after_hours = val
        await session.commit()
    await state.clear()
    await show_admin_funnel_config(message)


async def meditation_list_markup(page: int = 0):
    async with async_session_maker() as session:
        meditations = (
            await session.execute(select(FunnelMeditation).order_by(FunnelMeditation.sort_order.asc(), FunnelMeditation.id.asc()))
        ).scalars().all()
        config = await get_funnel_config(session)

    builder = InlineKeyboardBuilder()
    page_size = max(1, config.page_size)
    total_pages = max(1, (len(meditations) + page_size - 1) // page_size)
    page = min(max(page, 0), total_pages - 1)
    page_items = meditations[page * page_size:(page + 1) * page_size]

    for meditation in page_items:
        status = "✅" if meditation.is_active else "❌"
        builder.row(InlineKeyboardButton(
            text=f"{status} {meditation.sort_order}. {meditation.title}",
            callback_data=f"admin_fmed_{meditation.id}_{page}",
        ))

    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"admin_funnel_meds_{target}",
    ))
    builder.row(InlineKeyboardButton(text="➕ Добавить медитацию", callback_data="admin_fmed_add"))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_funnel_settings"))

    text = "Список медитаций. Нажмите на элемент для управления."
    return text, builder.as_markup()


async def show_admin_meditations(target, page: int = 0):
    text, markup = await meditation_list_markup(page)
    await send_content(target, text, None, markup)


@router.callback_query(F.data.startswith("admin_funnel_meds_"))
async def admin_funnel_meds(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    page = int(callback.data.split("_")[-1])
    if state is not None:
        await state.clear()
    await callback.answer()
    await show_admin_meditations(callback, page)


def admin_meditation_detail_keyboard(meditation_id: int, page: int):
    builder = InlineKeyboardBuilder()
    builder.button(text="⬆️ Поднять", callback_data=f"admin_fmed_up_{meditation_id}_{page}")
    builder.button(text="⬇️ Опустить", callback_data=f"admin_fmed_down_{meditation_id}_{page}")
    builder.button(text="✏️ Название", callback_data=f"admin_fmededit_title_{meditation_id}_{page}")
    builder.button(text="✏️ Длительность", callback_data=f"admin_fmededit_duration_{meditation_id}_{page}")
    builder.button(text="✏️ Короткое описание", callback_data=f"admin_fmededit_short_{meditation_id}_{page}")
    builder.button(text="✏️ Полное описание", callback_data=f"admin_fmededit_full_{meditation_id}_{page}")
    builder.button(text="🖼 Обновить аудио/видео", callback_data=f"admin_fmededit_media_{meditation_id}_{page}")
    builder.button(text="🔄 Вкл/Выкл", callback_data=f"admin_fmedtoggle_{meditation_id}_{page}")
    builder.button(text="🗑 Удалить", callback_data=f"confirm_admin_fmeddel_{meditation_id}_{page}")
    builder.button(text="⬅️ К списку", callback_data=f"admin_funnel_meds_{page}")
    builder.adjust(2, 1)
    return builder.as_markup()


async def show_meditation_admin_detail(target, med_id: int, page: int):
    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, med_id)
    if not meditation:
        return

    text = (
        f"<b>{html.escape(meditation.title)}</b>\n\n"
        f"Порядок: {meditation.sort_order}\n"
        f"Статус: {'Активна' if meditation.is_active else 'Отключена'}\n"
        f"Длительность: {meditation.duration_minutes} мин\n"
        f"Короткое описание: {html.escape(meditation.short_description or '-')}\n\n"
        f"Полное описание:\n{html.escape(meditation.full_description or '-')}\n\n"
        f"Медиа: {meditation.file_type or 'не загружено'}"
    )
    await send_content(target, text, None, admin_meditation_detail_keyboard(med_id, page))


@router.callback_query(F.data.regexp(r"^admin_fmed_\d+_\d+$"))
async def admin_fmed_detail(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    _, _, med_id, page = callback.data.split("_")
    await callback.answer()
    await show_meditation_admin_detail(callback, int(med_id), int(page))


@router.callback_query(F.data == "admin_fmed_add")
async def admin_fmed_add(callback: CallbackQuery, state: FSMContext):
    await state.set_state(FunnelAdminStates.add_title)
    await callback.answer()
    await callback.message.answer(
        "Введи название медитации.",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
    )


@router.message(FunnelAdminStates.add_title, ~F.text.startswith("/"))
async def add_med_title(message: Message, state: FSMContext):
    if message.text.strip().lower() in ("/cancel", "отмена", "назад"):
        await state.clear()
        await show_admin_meditations(message)
        return
    title = message.text.strip()
    if not title:
        await message.answer(
            "Название не должно быть пустым. Введи его ещё раз.",
            reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
        )
        return
    await state.update_data(new_title=title)
    await state.set_state(FunnelAdminStates.add_duration)
    await message.answer(
        "Введи длительность в минутах, например 10.",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
    )


@router.message(FunnelAdminStates.add_duration, ~F.text.startswith("/"))
async def add_med_duration(message: Message, state: FSMContext):
    if message.text.strip().lower() in ("/cancel", "отмена", "назад"):
        await state.clear()
        await show_admin_meditations(message)
        return
    try:
        duration = int(message.text.strip())
    except ValueError:
        await message.answer(
            "Введи положительную длительность в минутах, например 10.",
            reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
        )
        return
    if duration <= 0:
        await message.answer(
            "Длительность должна быть больше нуля. Например: 10.",
            reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
        )
        return
    await state.update_data(new_duration=duration)
    await state.set_state(FunnelAdminStates.add_short)
    await message.answer(
        "Введи короткое описание практики.",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
    )


@router.message(FunnelAdminStates.add_short, ~F.text.startswith("/"))
async def add_med_short(message: Message, state: FSMContext):
    if message.text.strip().lower() in ("/cancel", "отмена", "назад"):
        await state.clear()
        await show_admin_meditations(message)
        return
    await state.update_data(new_short=message.text.strip())
    await state.set_state(FunnelAdminStates.add_full)
    await message.answer(
        "Введи полное описание практики.",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
    )


@router.message(FunnelAdminStates.add_full, ~F.text.startswith("/"))
async def add_med_full(message: Message, state: FSMContext):
    if message.text.strip().lower() in ("/cancel", "отмена", "назад"):
        await state.clear()
        await show_admin_meditations(message)
        return
    await state.update_data(new_full=message.text.strip(), new_url=None)
    await state.set_state(FunnelAdminStates.add_media)
    await message.answer(
        "Теперь отправь аудио или видео практики. Если пока без медиа, отправь точку «.».",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
    )


@router.message(FunnelAdminStates.add_url, ~F.text.startswith("/"))
async def add_med_url(message: Message, state: FSMContext):
    url = message.text.strip()
    await state.update_data(new_url=None if url == "." else url)
    await state.set_state(FunnelAdminStates.add_media)
    await message.answer(
        "Теперь отправь аудио или видео практики. Если пока без медиа, отправь точку «.».",
        reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
    )


async def _sync_admin_uploaded_meditation_audio(
    message: Message,
    track_title: str,
) -> tuple[str, str | None, str | None]:
    """Re-upload admin audio with clean ID3 title when <=20MB; warn if >20MB with mismatched title."""
    raw_file_id = message.audio.file_id
    clean_title = (track_title or "").strip()
    bot = getattr(message, "bot", None)
    if not bot or not clean_title:
        return raw_file_id, None, None

    raw_bytes, ext_hint, err_code = await _download_telegram_audio_bytes(bot, raw_file_id)
    if err_code == "file_too_big":
        embedded_title = (getattr(message.audio, "title", None) or "").strip()
        if embedded_title == clean_title:
            return raw_file_id, clean_title, None
        warn = (
            "⚠️ Аудио сохранено, но его размер превышает 20 МБ (лимит скачивания Telegram Bot API), "
            "поэтому бот не может автоматически перезаписать встроенное название трека. "
            f"Чтобы в плеере отображалось «{html.escape(clean_title)}», пропишите Title в свойствах/ID3 файла перед отправкой "
            "или загрузите MP3 размером до 20 МБ."
        )
        return raw_file_id, f"__oversize__:{raw_file_id}", warn

    if not raw_bytes:
        return raw_file_id, None, None

    tagged_bytes, out_ext = await asyncio.to_thread(
        retag_audio_bytes_with_title, raw_bytes, clean_title, "Виталий Наумов", ext_hint
    )
    upload = BufferedInputFile(tagged_bytes, filename=_safe_audio_filename(clean_title, out_ext))
    try:
        sent = await bot.send_audio(
            message.chat.id,
            upload,
            title=clean_title,
            performer="Виталий Наумов",
        )
        sent_audio = getattr(sent, "audio", None)
        new_fid = getattr(sent_audio, "file_id", None)
        if isinstance(new_fid, str) and new_fid:
            return new_fid, clean_title, None
    except Exception as exc:
        logger.warning("Failed to re-upload admin meditation audio with synced title: %s", exc)
    return raw_file_id, None, None


@router.message(FunnelAdminStates.add_media, F.audio | F.video)
async def add_med_media(message: Message, state: FSMContext):
    data = await state.get_data()
    new_title = data["new_title"]
    warn_text = None
    if message.audio:
        saved_file_id, synced_marker, warn_text = await _sync_admin_uploaded_meditation_audio(message, new_title)
        saved_file_type = "audio"
    else:
        saved_file_id = message.video.file_id
        saved_file_type = "video"
        synced_marker = None
    async with async_session_maker() as session:
        current_max = await session.scalar(select(func.max(FunnelMeditation.sort_order)))
        meditation = FunnelMeditation(
            title=new_title,
            duration_minutes=data["new_duration"],
            short_description=data["new_short"],
            full_description=data["new_full"],
            file_id=saved_file_id,
            file_type=saved_file_type,
            audio_title_synced_for=synced_marker,
            sort_order=(current_max or 0) + 1,
        )
        session.add(meditation)
        await session.commit()
    await state.clear()
    await message.answer(f"Медитация добавлена.\n\n{warn_text}" if warn_text else "Медитация добавлена.", parse_mode="HTML")
    await show_admin_meditations(message)


@router.message(FunnelAdminStates.add_media, ~F.text.startswith("/"))
async def add_med_without_media(message: Message, state: FSMContext):
    if message.text.strip().lower() in ("/cancel", "отмена", "назад"):
        await state.clear()
        await show_admin_meditations(message)
        return
    if message.text.strip() != ".":
        await message.answer(
            "Отправь аудио или видео либо точку «.».",
            reply_markup=_funnel_admin_cancel_keyboard("admin_funnel_meds_0"),
        )
        return
    data = await state.get_data()
    async with async_session_maker() as session:
        current_max = await session.scalar(select(func.max(FunnelMeditation.sort_order)))
        meditation = FunnelMeditation(
            title=data["new_title"],
            duration_minutes=data["new_duration"],
            short_description=data["new_short"],
            full_description=data["new_full"],
            sort_order=(current_max or 0) + 1,
        )
        session.add(meditation)
        await session.commit()
    await state.clear()
    await message.answer("Медитация добавлена без медиа.")
    await show_admin_meditations(message)


async def swap_meditation_order(session, meditation_id: int, direction: str):
    current = await session.get(FunnelMeditation, meditation_id)
    if not current:
        return
    if direction == "up":
        neighbor = await session.scalar(
            select(FunnelMeditation)
            .where(FunnelMeditation.sort_order < current.sort_order)
            .order_by(FunnelMeditation.sort_order.desc())
        )
    else:
        neighbor = await session.scalar(
            select(FunnelMeditation)
            .where(FunnelMeditation.sort_order > current.sort_order)
            .order_by(FunnelMeditation.sort_order.asc())
        )
    if not neighbor:
        return
    current.sort_order, neighbor.sort_order = neighbor.sort_order, current.sort_order


@router.callback_query(F.data.startswith("admin_fmed_up_"))
async def admin_fmed_up(callback: CallbackQuery, state: FSMContext | None = None):
    if state is not None:
        await state.clear()
    _, _, _, meditation_id, page = callback.data.split("_")
    async with async_session_maker() as session:
        await swap_meditation_order(session, int(meditation_id), "up")
        await session.commit()
    await callback.answer()
    await show_admin_meditations(callback, int(page))


@router.callback_query(F.data.startswith("admin_fmed_down_"))
async def admin_fmed_down(callback: CallbackQuery, state: FSMContext | None = None):
    if state is not None:
        await state.clear()
    _, _, _, meditation_id, page = callback.data.split("_")
    async with async_session_maker() as session:
        await swap_meditation_order(session, int(meditation_id), "down")
        await session.commit()
    await callback.answer()
    await show_admin_meditations(callback, int(page))


@router.callback_query(F.data.startswith("admin_fmedtoggle_"))
async def admin_fmed_toggle(callback: CallbackQuery, state: FSMContext | None = None):
    if state is not None:
        await state.clear()
    _, _, meditation_id, page = callback.data.split("_")
    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, int(meditation_id))
        if meditation:
            meditation.is_active = not meditation.is_active
            await session.commit()
    await callback.answer()
    await show_meditation_admin_detail(callback, int(meditation_id), int(page))


async def _execute_funnel_meditation_delete(
    callback: CallbackQuery,
    state: FSMContext | None,
    meditation_id: int,
    page: int,
):
    if state is not None:
        await state.clear()
    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, meditation_id)
        if meditation:
            await session.delete(meditation)
            await session.commit()
    await callback.answer("Удалено")
    await show_admin_meditations(callback, page)


@router.callback_query(F.data.startswith("admin_fmeddel_"))
async def admin_fmed_delete(callback: CallbackQuery, state: FSMContext | None = None):
    parts = callback.data.split("_")
    if len(parts) != 4:
        await callback.answer("Неверные параметры.", show_alert=True)
        return
    meditation_id, page = int(parts[2]), int(parts[3])
    if isinstance(callback, CallbackQuery):
        async with async_session_maker() as session:
            meditation = await session.get(FunnelMeditation, meditation_id)
        if not meditation:
            await callback.answer("Практика уже удалена.", show_alert=True)
            return
        await _ask_funnel_admin_confirmation(
            callback,
            f"Практика «{html.escape(meditation.title)}» будет удалена без возможности восстановления.",
            f"confirmed_admin_fmeddel_{meditation_id}_{page}",
            f"admin_fmed_{meditation_id}_{page}",
        )
        return
    await _execute_funnel_meditation_delete(callback, state, meditation_id, page)


@router.callback_query(F.data.startswith("confirmed_admin_fmeddel_"))
async def confirmed_admin_fmed_delete(callback: CallbackQuery, state: FSMContext | None = None):
    parts = callback.data.split("_")
    if len(parts) != 5:
        await callback.answer("Неверные параметры.", show_alert=True)
        return
    meditation_id, page = int(parts[3]), int(parts[4])
    await _execute_funnel_meditation_delete(callback, state, meditation_id, page)


@router.callback_query(F.data.startswith("confirm_admin_fmeddel_"))
async def confirm_admin_fmed_delete(callback: CallbackQuery, state: FSMContext | None = None):
    if state is not None:
        await state.clear()
    parts = callback.data.split("_")
    if len(parts) != 5:
        await callback.answer("Неверные параметры.", show_alert=True)
        return
    meditation_id, page = int(parts[3]), int(parts[4])
    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, meditation_id)
    if not meditation:
        await callback.answer("Практика уже удалена.", show_alert=True)
        return
    await _ask_funnel_admin_confirmation(
        callback,
        f"Практика «{html.escape(meditation.title)}» будет удалена без возможности восстановления.",
        f"confirmed_admin_fmeddel_{meditation_id}_{page}",
        f"admin_fmed_{meditation_id}_{page}",
    )


@router.callback_query(F.data.startswith("admin_fmededit_"))
async def admin_fmed_edit(callback: CallbackQuery, state: FSMContext):
    parts = callback.data.split("_")
    field_name = parts[2]
    meditation_id = int(parts[3])
    page = int(parts[4]) if len(parts) > 4 else 0
    await state.clear()
    await state.update_data(edit_med_id=meditation_id, edit_med_field=field_name, edit_med_page=page)

    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, meditation_id)

    if not meditation:
        await callback.answer("Практика не найдена", show_alert=True)
        return

    FIELD_LABELS = {
        "title": "Название практики",
        "duration": "Длительность (мин)",
        "short": "Краткое описание",
        "full": "Полное описание",
        "media": "Медиафайл (аудио/видео)",
    }
    field_title = FIELD_LABELS.get(field_name, field_name)

    safe_title = html.escape(str(meditation.title or ""))
    safe_field_title = html.escape(str(field_title or ""))

    if field_name == "media":
        await state.set_state(FunnelAdminStates.edit_meditation_media)
        cur_val = f"{meditation.file_type}: {meditation.file_id}" if meditation.file_id else "Медиа отсутствует"
        safe_cur_val = html.escape(str(cur_val))
        msg_text = (
            f"✏️ <b>Редактирование медитации: {safe_title}</b>\n\n"
            f"<b>Поле:</b> {safe_field_title}\n"
            f"<b>Текущее значение:</b> {safe_cur_val}\n\n"
            f"Отправьте новое аудио/видео или точку «.», чтобы удалить медиа."
        )
        if meditation.file_id:
            try:
                if meditation.file_type == "video":
                    await callback.message.answer_video(meditation.file_id, caption="Текущее видео")
                elif meditation.file_type == "audio":
                    await callback.message.answer_audio(
                        meditation.file_id,
                        caption="Текущее аудио",
                        title=(meditation.title or "").strip() or None,
                        performer="Виталий Наумов",
                    )
            except Exception:
                pass
        if hasattr(callback.message, "answer") and callable(callback.message.answer):
            await callback.message.answer(
                msg_text,
                parse_mode="HTML",
                link_preview_options=LinkPreviewOptions(is_disabled=True),
                reply_markup=_funnel_admin_cancel_keyboard(f"admin_fmed_{meditation_id}_{page}"),
            )
        else:
            bot = getattr(callback, "bot", getattr(callback.message, "bot", None))
            if bot:
                await bot.send_message(
                    callback.message.chat.id,
                    msg_text,
                    parse_mode="HTML",
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                    reply_markup=_funnel_admin_cancel_keyboard(f"admin_fmed_{meditation_id}_{page}"),
                )
    else:
        await state.set_state(FunnelAdminStates.edit_meditation_text)
        if field_name == "title":
            cur_val = meditation.title
        elif field_name == "duration":
            cur_val = f"{meditation.duration_minutes} мин"
        elif field_name == "short":
            cur_val = meditation.short_description or "Не указано"
        elif field_name == "full":
            cur_val = meditation.full_description or "Не указано"
        else:
            cur_val = "Не указано"
        safe_cur_val = html.escape(str(cur_val))
        msg_text = (
            f"✏️ <b>Редактирование медитации: {safe_title}</b>\n\n"
            f"<b>Поле:</b> {safe_field_title}\n"
            f"<b>Текущее значение:</b>\n{safe_cur_val}\n\n"
            f"Отправьте новое значение или нажмите «Отмена»."
        )
        if hasattr(callback.message, "answer") and callable(callback.message.answer):
            await callback.message.answer(
                msg_text,
                parse_mode="HTML",
                link_preview_options=LinkPreviewOptions(is_disabled=True),
                reply_markup=_funnel_admin_cancel_keyboard(f"admin_fmed_{meditation_id}_{page}"),
            )
        else:
            bot = getattr(callback, "bot", getattr(callback.message, "bot", None))
            if bot:
                await bot.send_message(
                    callback.message.chat.id,
                    msg_text,
                    parse_mode="HTML",
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                    reply_markup=_funnel_admin_cancel_keyboard(f"admin_fmed_{meditation_id}_{page}"),
                )
    await callback.answer()


@router.message(FunnelAdminStates.edit_meditation_text, ~F.text.startswith("/"))
async def admin_fmed_edit_text_save(message: Message, state: FSMContext):
    data = await state.get_data()
    med_id = data["edit_med_id"]
    field_name = data["edit_med_field"]
    page = data.get("edit_med_page", 0)
    value = message.text.strip()
    cancel_callback = f"admin_fmed_{med_id}_{page}"
    if value.lower() in {"отмена", "назад", "/cancel"}:
        await state.clear()
        await show_meditation_admin_detail(message, med_id, page)
        return
    if field_name in {"title", "short", "full"} and not value:
        await message.answer(
            "Значение не должно быть пустым. Введите его ещё раз.",
            reply_markup=_funnel_admin_cancel_keyboard(cancel_callback),
        )
        return

    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, med_id)
        if meditation:
            if field_name == "title":
                if meditation.title != value:
                    meditation.audio_title_synced_for = None
                meditation.title = value
            elif field_name == "duration":
                try:
                    meditation.duration_minutes = int(value)
                except ValueError:
                    await message.answer(
                        "Введите положительную длительность в минутах, например 10.",
                        reply_markup=_funnel_admin_cancel_keyboard(cancel_callback),
                    )
                    return
                if meditation.duration_minutes <= 0:
                    await message.answer(
                        "Длительность должна быть больше нуля.",
                        reply_markup=_funnel_admin_cancel_keyboard(cancel_callback),
                    )
                    return
            elif field_name == "short":
                meditation.short_description = value
            elif field_name == "full":
                meditation.full_description = value
            elif field_name == "url":
                meditation.reserve_url = None if value == "." else value
            await session.commit()

    await state.clear()
    await message.answer("Изменение сохранено.")
    await show_meditation_admin_detail(message, med_id, page)


@router.message(FunnelAdminStates.edit_meditation_media, F.audio | F.video)
async def admin_fmed_edit_media_save(message: Message, state: FSMContext):
    data = await state.get_data()
    med_id = data["edit_med_id"]
    page = data.get("edit_med_page", 0)
    warn_text = None
    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, med_id)
        med_title = meditation.title if meditation else ""
    if meditation:
        if message.audio:
            saved_file_id, synced_marker, warn_text = await _sync_admin_uploaded_meditation_audio(message, med_title)
            saved_file_type = "audio"
        else:
            saved_file_id = message.video.file_id
            saved_file_type = "video"
            synced_marker = None
        async with async_session_maker() as session:
            med_row = await session.get(FunnelMeditation, med_id)
            if med_row:
                med_row.file_id = saved_file_id
                med_row.file_type = saved_file_type
                med_row.audio_title_synced_for = synced_marker
                await session.commit()
    await state.clear()
    await message.answer(f"Медиа обновлено.\n\n{warn_text}" if warn_text else "Медиа обновлено.", parse_mode="HTML")
    await show_meditation_admin_detail(message, med_id, page)


@router.message(FunnelAdminStates.edit_meditation_media, ~F.text.startswith("/"))
async def admin_fmed_edit_media_clear(message: Message, state: FSMContext):
    data = await state.get_data()
    med_id = data["edit_med_id"]
    page = data.get("edit_med_page", 0)
    cancel_callback = f"admin_fmed_{med_id}_{page}"
    value = message.text.strip().lower()
    if value in {"отмена", "назад", "/cancel"}:
        await state.clear()
        await show_meditation_admin_detail(message, med_id, page)
        return
    if message.text.strip() != ".":
        await message.answer(
            "Отправьте аудио или видео либо точку «.».",
            reply_markup=_funnel_admin_cancel_keyboard(cancel_callback),
        )
        return
    async with async_session_maker() as session:
        meditation = await session.get(FunnelMeditation, med_id)
        if meditation:
            meditation.file_id = None
            meditation.file_type = None
            meditation.audio_title_synced_for = None
            await session.commit()
    await state.clear()
    await message.answer("Медиа удалено.")
    await show_meditation_admin_detail(message, med_id, page)


def landing_status_condition(status_filter: str):
    if status_filter == "all":
        return None
    if status_filter == "failed":
        return FunnelLanding.status.not_in(["opened", "paid", "form_submitted"])
    return FunnelLanding.status == status_filter


def funnel_percent(part: int, total: int) -> str:
    if not total:
        return "0%"
    return f"{(part / total) * 100:.1f}%"


def _funnel_event_sort_key(event):
    return (
        getattr(event, "user_id", 0),
        getattr(event, "created_at", None) or datetime.min,
        getattr(event, "id", 0) or 0,
    )


def _funnel_prerequisites_met(journey, stage: str) -> bool:
    prerequisites = FUNNEL_ANALYTICS_PREREQUISITES.get(stage, ())
    for requirement in prerequisites:
        if isinstance(requirement, tuple):
            if not any(item in journey["stages"] or item in journey["support_events"] for item in requirement):
                return False
        elif requirement not in journey["stages"]:
            return False
    return True


def _new_funnel_journey(event) -> dict:
    return {
        "user_id": getattr(event, "user_id", None),
        "started_at": getattr(event, "created_at", None),
        "stages": {"starts": event},
        "support_events": set(),
        "events": {},
        "closed_for_reentry": False,
        "landing_journey_keys": set(),
        "landing_openings": [],
        "landing_form_events": {},
        "landing_paid_events": {},
    }


def _direct_choice_starts_new_journey(journey: dict) -> bool:
    return journey.get("closed_for_reentry") or any(
        stage in journey["stages"]
        for stage in (
            "selected",
            "reflections",
            "analyses",
            "bridge_shown",
            "offer_requested",
            "signup_clicked",
            "landing",
            "forms",
            "paid",
            "strategy",
            "objections",
        )
    )


def _funnel_landing_identity(event):
    raw_payload = getattr(event, "payload", None)
    if not raw_payload:
        return None
    try:
        payload = json.loads(raw_payload)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    token = payload.get("landing_token") or payload.get("token")
    if token:
        return ("token", str(token))
    landing_id = payload.get("landing_id")
    if landing_id:
        return ("id", str(landing_id))
    return None


def _legacy_landing_identity(journey, event):
    meditation_id = getattr(event, "meditation_id", None)
    return (
        "journey",
        str(journey["user_id"]),
        str(meditation_id) if meditation_id is not None else "",
    )


def _landing_status_identity(journey, event, identity):
    if identity:
        return identity
    event_time = getattr(event, "created_at", None)
    meditation_id = getattr(event, "meditation_id", None)
    for opening_identity, opening_event in reversed(journey["landing_openings"]):
        if not opening_identity:
            continue
        if meditation_id is not None and getattr(opening_event, "meditation_id", None) != meditation_id:
            continue
        opening_time = getattr(opening_event, "created_at", None)
        if event_time is not None and opening_time is not None and opening_time > event_time:
            continue
        return opening_identity
    return _legacy_landing_identity(journey, event)


def _promote_legacy_landing_identity(journey, event, identity):
    if not identity or identity[0] == "journey":
        return
    meditation_id = getattr(event, "meditation_id", None)
    legacy_identity = _legacy_landing_identity(journey, event)
    legacy_keys = [legacy_identity]
    if meditation_id is not None:
        legacy_keys.append(("journey", str(journey["user_id"]), ""))
    for events_by_identity in (
        journey["landing_form_events"],
        journey["landing_paid_events"],
    ):
        for legacy_key in legacy_keys:
            legacy_event = events_by_identity.pop(legacy_key, None)
            if legacy_event is not None:
                events_by_identity.setdefault(identity, legacy_event)
                break


def _landing_journey_for_event(event, active_journey, journeys, landing_journeys):
    user_id = getattr(event, "user_id", None)
    identity = _funnel_landing_identity(event)
    if identity:
        journey = landing_journeys.get((user_id, identity))
        if journey:
            return journey, identity

    if active_journey and "landing" in active_journey["stages"]:
        return active_journey, identity

    meditation_id = getattr(event, "meditation_id", None)
    candidates = [
        journey
        for journey in reversed(journeys)
        if journey["user_id"] == user_id and "landing" in journey["stages"]
    ]
    if meditation_id is not None:
        for journey in candidates:
            landing_event = journey["stages"].get("landing")
            if getattr(landing_event, "meditation_id", None) == meditation_id:
                return journey, identity
    if candidates:
        return candidates[0], identity
    return None, identity


def _sync_funnel_paid_stage(journey):
    paid_events = journey["landing_paid_events"]
    if paid_events:
        journey["stages"]["paid"] = max(
            paid_events.values(),
            key=_funnel_event_sort_key,
        )
    else:
        journey["stages"].pop("paid", None)


def _sync_funnel_form_stage(journey):
    form_events = journey["landing_form_events"]
    if form_events:
        journey["stages"]["forms"] = max(
            form_events.values(),
            key=_funnel_event_sort_key,
        )
    else:
        journey["stages"].pop("forms", None)


def _apply_landing_status_event(journey, event, status, identity):
    identity = _landing_status_identity(journey, event, identity)
    _promote_legacy_landing_identity(journey, event, identity)
    journey["landing_journey_keys"].add(identity)
    if status == "paid":
        journey["landing_paid_events"][identity] = event
    elif status == "form_submitted":
        journey["landing_paid_events"].pop(identity, None)
        journey["landing_form_events"][identity] = event
    else:
        journey["landing_paid_events"].pop(identity, None)
        journey["landing_form_events"].pop(identity, None)
    _sync_funnel_form_stage(journey)
    _sync_funnel_paid_stage(journey)


def build_funnel_journeys(events, since: datetime | None = None) -> list[dict]:
    filtered_events = [
        event
        for event in events
        if getattr(event, "event_type", None) in FUNNEL_ANALYTICS_EVENT_TYPES
        and (
            since is None
            or getattr(event, "created_at", None) is None
            or getattr(event, "created_at") >= since
        )
    ]
    filtered_events.sort(key=_funnel_event_sort_key)

    journeys = []
    active_by_user = {}
    landing_journeys = {}
    for event in filtered_events:
        user_id = getattr(event, "user_id", None)
        event_type = event.event_type
        if event_type == "funnel_started":
            journey = _new_funnel_journey(event)
            journeys.append(journey)
            active_by_user[user_id] = journey
            continue

        journey = active_by_user.get(user_id)

        if event_type in FUNNEL_ANALYTICS_JOURNEY_BOUNDARY_EVENTS:
            if journey:
                journey["events"].setdefault(event_type, event)
                if event_type in FUNNEL_ANALYTICS_SUPPORT_EVENTS:
                    journey["support_events"].add(event_type)
                if event_type in FUNNEL_ANALYTICS_JOURNEY_BOUNDARY_EVENTS:
                    journey["closed_for_reentry"] = True
            continue

        if event_type == "choice_opened" and (
            journey is None or _direct_choice_starts_new_journey(journey)
        ):
            journey = _new_funnel_journey(event)
            journeys.append(journey)
            active_by_user[user_id] = journey

        status = FUNNEL_ANALYTICS_LANDING_STATUS_EVENTS.get(event_type)
        if status:
            landing_journey, identity = _landing_journey_for_event(
                event,
                journey,
                journeys,
                landing_journeys,
            )
            if not landing_journey:
                continue
            landing_journey["events"].setdefault(event_type, event)
            resolved_identity = _landing_status_identity(landing_journey, event, identity)
            if resolved_identity[0] != "journey":
                landing_journeys[(user_id, resolved_identity)] = landing_journey
            _apply_landing_status_event(landing_journey, event, status, resolved_identity)
            continue

        if not journey:
            continue
        journey["events"].setdefault(event_type, event)
        if event_type in FUNNEL_ANALYTICS_SUPPORT_EVENTS:
            journey["support_events"].add(event_type)

        stage = FUNNEL_ANALYTICS_STAGE_BY_EVENT.get(event_type)
        if not stage:
            continue
        if not _funnel_prerequisites_met(journey, stage):
            continue
        if stage == "landing":
            identity = _funnel_landing_identity(event)
            if identity:
                journey["landing_openings"].append((identity, event))
                journey["landing_journey_keys"].add(identity)
                landing_journeys[(user_id, identity)] = journey
        if stage in journey["stages"]:
            continue
        journey["stages"][stage] = event
    return journeys


def summarize_funnel_journeys(events, since: datetime | None = None) -> dict:
    journeys = build_funnel_journeys(events, since=since)
    metric_keys = [stage for stage, _ in FUNNEL_ANALYTICS_PRIMARY_STAGES]
    counts = {
        key: sum(key in journey["stages"] for journey in journeys)
        for key in metric_keys
    }
    counts.update({
        "strategy": sum("strategy" in journey["stages"] for journey in journeys),
        "followups": sum("followup_sent" in journey["events"] for journey in journeys),
        "resumes_menu": sum("resume_menu_opened" in journey["events"] for journey in journeys),
        "resumes_direct": sum("resume_direct" in journey["events"] for journey in journeys),
        "signup_eligible": sum(
            any(key in journey["stages"] for key in ("offer_requested", "strategy", "objections"))
            for journey in journeys
        ),
    })
    denominators = {
        "choices": counts["starts"],
        "selected": counts["starts"],
        "reflections": counts["selected"],
        "analyses": counts["reflections"],
        "bridge_shown": counts["analyses"],
        "offer_requested": counts["analyses"],
        "signup_clicked": counts["signup_eligible"],
        "landing": counts["signup_clicked"],
        "forms": counts["landing"],
        "paid": counts["landing"],
    }

    per_meditation: dict[int, dict[str, int]] = {}
    per_meditation_keys = (
        "started",
        "reflections",
        "analyses",
        "bridge_shown",
        "offer_requested",
        "signup_clicked",
        "landing",
        "forms",
        "paid",
        "strategy",
        "followups",
    )
    for journey in journeys:
        med_id = None
        for event in (*journey["stages"].values(), *journey["events"].values()):
            med_id = getattr(event, "meditation_id", None)
            if med_id is not None:
                break
        if med_id is None:
            continue
        metrics = per_meditation.setdefault(
            med_id,
            {key: 0 for key in per_meditation_keys},
        )
        for key in metric_keys:
            if key in journey["stages"]:
                output_key = "started" if key == "starts" else key
                if output_key in metrics:
                    metrics[output_key] += 1
        if "strategy" in journey["stages"]:
            metrics["strategy"] += 1
        if "followup_sent" in journey["events"]:
            metrics["followups"] += 1

    ranked_meditations = sorted(
        per_meditation.items(),
        key=lambda item: (item[1]["started"], item[1]["paid"], item[1]["landing"]),
        reverse=True,
    )
    return {
        **counts,
        "conversion_denominators": denominators,
        "per_meditation": ranked_meditations,
        "journeys": journeys,
    }


def _funnel_conversion_text(stats: dict, key: str) -> str:
    value = stats[key]
    denominator = stats["conversion_denominators"].get(key, 0)
    return f"{value}/{denominator} ({funnel_percent(value, denominator)})"


async def build_funnel_stats_payload(period_key: str):
    since = get_since_datetime(period_key)
    period_label = STATS_PERIODS.get(period_key, STATS_PERIODS["all"])[0]

    async with async_session_maker() as session:
        event_stmt = select(FunnelEvent).where(
            FunnelEvent.event_type.in_(FUNNEL_ANALYTICS_EVENT_TYPES)
        )
        if since:
            event_stmt = event_stmt.where(FunnelEvent.created_at >= since)
        event_stmt = event_stmt.order_by(
            FunnelEvent.user_id.asc(), FunnelEvent.created_at.asc(), FunnelEvent.id.asc()
        )
        events = (await session.execute(event_stmt)).scalars().all()
        stats = summarize_funnel_journeys(events)

        meditations = (
            await session.execute(
                select(FunnelMeditation).order_by(FunnelMeditation.sort_order.asc(), FunnelMeditation.id.asc())
            )
        ).scalars().all()
        med_titles = {m.id: m.title for m in meditations}

    starts = stats["starts"]
    choices = stats["choices"]
    selected = stats["selected"]
    reflections = stats["reflections"]
    analyses = stats["analyses"]
    strategy = stats["strategy"]
    bridge_shown = stats["bridge_shown"]
    offer_requested = stats["offer_requested"]
    signup_clicked = stats["signup_clicked"]
    landing = stats["landing"]
    forms = stats["forms"]
    paid = stats["paid"]
    followups = stats["followups"]
    resumes_menu = stats["resumes_menu"]
    resumes_direct = stats["resumes_direct"]

    lines = [
        "<b>Аналитика воронки</b>",
        f"Период: {period_label}",
        "Конверсия считается по отдельным прохождениям, начатым в выбранный период.",
        "",
        f"Стартовали воронку: {starts}",
        f"Открыли выбор практик: {choices}/{starts} ({funnel_percent(choices, starts)})",
        f"Запустили медитацию: {_funnel_conversion_text(stats, 'selected')}",
        f"Оставили инсайты: {_funnel_conversion_text(stats, 'reflections')}",
        f"Получили AI-разбор: {_funnel_conversion_text(stats, 'analyses')}",
        f"Показали мостик к предложению: {_funnel_conversion_text(stats, 'bridge_shown')}",
        f"Запросили предложение после разбора: {_funnel_conversion_text(stats, 'offer_requested')}",
        f"Перешли в чат стратсессии: {strategy}",
        f"Нажали «Записаться»: {_funnel_conversion_text(stats, 'signup_clicked')}",
        f"Открыли лендинг: {_funnel_conversion_text(stats, 'landing')}",
        f"Заполнили анкету: {_funnel_conversion_text(stats, 'forms')}",
        f"Оплатили: {_funnel_conversion_text(stats, 'paid')}",
        f"Получили напоминание: {followups}",
        f"Вернулись через resume-меню: {resumes_menu}",
        f"Продолжили напрямую: {resumes_direct}",
    ]

    ranked_meditations = stats["per_meditation"]
    if ranked_meditations:
        lines.extend(["", "<b>По медитациям</b>"])
        for med_id, metrics in ranked_meditations[:10]:
            title = med_titles.get(med_id, f"Медитация #{med_id}")
            lines.append(
                f"• {html.escape(title)}: старт {metrics['started']}, инсайты {metrics['reflections']}, "
                f"мостик {metrics['bridge_shown']}, предложение {metrics['offer_requested']}, "
                f"запись {metrics['signup_clicked']}, оплаты {metrics['paid']}"
            )

    return "\n".join(lines), {
        "period_label": period_label,
        **{key: stats[key] for key in (
            "starts",
            "choices",
            "selected",
            "reflections",
            "analyses",
            "strategy",
            "bridge_shown",
            "offer_requested",
            "signup_clicked",
            "landing",
            "forms",
            "paid",
            "followups",
            "resumes_menu",
            "resumes_direct",
            "signup_eligible",
        )},
        "conversion_denominators": stats["conversion_denominators"],
        "per_meditation": ranked_meditations,
    }


async def show_admin_funnel_stats(target, period_key: str):
    text, _ = await build_funnel_stats_payload(period_key)
    await send_content(target, text, None, funnel_stats_keyboard(period_key))


def render_funnel_stats_csv(stats: dict, period_key: str) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(["period", stats["period_label"]])
    writer.writerow(["metric", "value", "denominator", "conversion"])
    metric_keys = (
        "starts",
        "choices",
        "selected",
        "reflections",
        "analyses",
        "bridge_shown",
        "offer_requested",
        "strategy",
        "signup_clicked",
        "landing",
        "forms",
        "paid",
        "followups",
        "resumes_menu",
        "resumes_direct",
    )
    for key in metric_keys:
        denominator = stats["conversion_denominators"].get(key, "")
        conversion = funnel_percent(stats[key], denominator) if denominator != "" else ""
        writer.writerow([key, stats[key], denominator, conversion])
    writer.writerow([])
    writer.writerow([
        "meditation_id",
        "started",
        "reflections",
        "analyses",
        "bridge_shown",
        "offer_requested",
        "signup_clicked",
        "landing",
        "forms",
        "paid",
        "strategy",
        "followups",
    ])
    for med_id, metrics in stats["per_meditation"]:
        writer.writerow([med_id, *[metrics[key] for key in (
            "started",
            "reflections",
            "analyses",
            "bridge_shown",
            "offer_requested",
            "signup_clicked",
            "landing",
            "forms",
            "paid",
            "strategy",
            "followups",
        )]])
    return buffer.getvalue()


async def export_funnel_stats_csv(target, period_key: str, bot=None):
    _, stats = await build_funnel_stats_payload(period_key)
    data = render_funnel_stats_csv(stats, period_key)

    current_bot = resolve_bot(target, bot)
    chat_id, _ = resolve_message_context(target)
    filename = f"funnel_stats_{period_key}.csv"
    await current_bot.send_document(chat_id, BufferedInputFile(data.encode("utf-8"), filename=filename))


async def show_admin_funnel_landings(target, status_filter: str = "all", page: int = 0):
    status_filter = status_filter if status_filter in LANDING_STATUS_FILTERS else "all"
    limit = 8
    async with async_session_maker() as session:
        count_stmt = select(func.count(FunnelLanding.id))
        items_stmt = select(FunnelLanding).order_by(FunnelLanding.id.desc())
        condition = landing_status_condition(status_filter)
        if condition is not None:
            count_stmt = count_stmt.where(condition)
            items_stmt = items_stmt.where(condition)

        total = (await session.scalar(count_stmt)) or 0

        total_pages = max(1, (total + limit - 1) // limit)
        page = min(max(page, 0), total_pages - 1)
        offset = page * limit
        items = (
            await session.execute(items_stmt.limit(limit).offset(offset))
        ).scalars().all()

    text = (
        f"<b>Лиды и оплаты</b>\n\n"
        f"Фильтр: {LANDING_STATUS_FILTERS[status_filter]}\n"
        f"Всего заявок: {total}\n"
        f"Страница: {page + 1}/{total_pages}"
    )
    await send_content(target, text, None, funnel_landing_list_keyboard(items, status_filter, page, total_pages))


async def show_admin_landing_detail(target, landing_id: int, status_filter: str, page: int):
    async with async_session_maker() as session:
        landing = await session.get(FunnelLanding, landing_id)
        if not landing:
            await send_content(target, "Заявка не найдена.", None, funnel_admin_menu_keyboard())
            return
        user = await session.get(User, landing.user_id)

    payload_preview = _payload_preview(landing.last_payload, limit=500)
    text = (
        f"<b>Заявка #{landing.id}</b>\n\n"
        f"Клиент: {user.first_name if user else 'Не найден'} ({landing.user_id})\n"
        f"Статус: {human_landing_status(landing.status)}\n"
        f"Практика: {landing.meditation_id or '-'}\n"
        f"Сумма: {landing.amount or '-'} {landing.currency or ''}\n"
        f"Внешний платёж: {landing.external_payment_id or '-'}\n"
        f"Открыт: {format_msk(landing.opened_at, '%d-%m-%Y %H:%M')}\n"
        f"Оплачен: {format_msk(landing.paid_at, '%d-%m-%Y %H:%M') if landing.paid_at else '-'}\n"
        f"Имя: {landing.customer_name or '-'}\n"
        f"Email: {landing.customer_email or '-'}\n"
        f"Телефон: {landing.customer_phone or '-'}\n"
        f"URL: {html.escape(landing.landing_url or '-')}\n\n"
        f"Данные заявки: <code>{html.escape(payload_preview)}</code>"
    )
    await send_content(target, text, None, funnel_landing_detail_keyboard(landing.id, landing.user_id, status_filter, page))


async def show_admin_funnel_tools(target):
    await send_content(
        target,
        "Сервисные действия для быстрого теста воронки и ручного обслуживания состояний.",
        None,
        funnel_tools_keyboard(),
    )


async def show_admin_user_funnel(
    target,
    user_id: int,
    return_callback: str = "admin_clients_list_0",
):
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        funnel_state = await get_or_create_funnel_state(session, user_id)

    text = (
        f"<b>Воронка клиента</b>\n\n"
        f"Клиент: {user.first_name if user else user_id} ({user_id})\n"
        f"Текущий этап: {human_funnel_stage(funnel_state.stage)}\n"
        f"Воронка активна: {'да' if funnel_state.is_active else 'нет'}\n"
        f"Текущая практика: {funnel_state.meditation_id or '-'}\n"
        f"Напоминаний отправлено: {funnel_state.reminder_count}\n"
        f"Последнее действие: {format_msk(get_state_anchor_time(funnel_state), '%d-%m-%Y %H:%M')}\n"
        f"Следующее напоминание: {format_msk(funnel_state.next_followup_at, '%d-%m-%Y %H:%M') if funnel_state.next_followup_at else 'не запланировано'}"
    )
    await send_content(target, text, None, admin_user_funnel_keyboard(user_id, return_callback))


@router.callback_query(F.data == "admin_funnel_tools")
async def admin_funnel_tools(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    await callback.answer()
    await show_admin_funnel_tools(callback)


@router.callback_query(F.data == "admin_ftool_start_self")
async def admin_ftool_start_self(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    await callback.answer()
    await start_funnel_intro(callback)


@router.callback_query(F.data == "admin_ftool_link")
async def admin_ftool_link(callback: CallbackQuery, bot: Bot, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    await callback.answer()
    bot_info = await bot.get_me()
    await callback.message.answer(
        f"Ссылка для запуска воронки:\nhttps://t.me/{bot_info.username}?start=funnel",
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )


@router.callback_query(F.data == "admin_ftool_choice_self")
async def admin_ftool_choice_self(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    await callback.answer()
    await show_meditation_choices(callback)


@router.callback_query(F.data == "admin_ftool_followup_self")
async def admin_ftool_followup_self(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    user_id = callback.from_user.id
    async with async_session_maker() as session:
        state = await get_or_create_funnel_state(session, user_id)
        if not state.is_active:
            await callback.answer("У вас нет активной воронки", show_alert=True)
            return
        try:
            sent = await send_funnel_followup_message(session, callback.bot, state)
            await session.commit()
        except Exception as exc:
            logger.exception("Failed to send self followup for admin user_id=%s: %s", user_id, exc)
            await callback.answer("Не удалось отправить напоминание", show_alert=True)
            return
        if not sent:
            await callback.answer("Напоминания после практики выключены или отправка запрещена для кризисного профиля", show_alert=True)
            return
    await callback.answer("Напоминание отправлено")
    await show_admin_funnel_tools(callback)


@router.callback_query(F.data.in_({"admin_ftool_reset_self", "admin_ftool_reset_self_confirm"}))
async def admin_ftool_reset_self(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    user_id = callback.from_user.id
    if callback.data != "admin_ftool_reset_self_confirm":
        await _ask_funnel_admin_confirmation(
            callback,
            "Состояние вашей тестовой воронки будет сброшено. Продолжить?",
            "admin_ftool_reset_self_confirm",
            "admin_funnel_tools",
        )
        return
    async with async_session_maker() as session:
        await deactivate_funnel(session, user_id, "admin_reset")
        await register_event(session, user_id, "admin_reset", "admin_reset")
        await session.commit()
    await callback.answer("Состояние сброшено")
    await show_admin_funnel_tools(callback)


@router.callback_query(F.data.regexp(r"^admin_user_funnel_\d+(?::clientctx_[0-9a-f]{16})?$"))
async def admin_user_funnel(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    return_callback = await _admin_client_context_return(callback, state)
    if return_callback is None:
        await callback.answer("Экран профиля устарел. Откройте список клиентов заново.", show_alert=True)
        return
    user_id = int(callback.data.split(":", 1)[0].split("_")[-1])
    await callback.answer()
    await show_admin_user_funnel(callback, user_id, return_callback)


@router.callback_query(F.data.startswith("admin_user_funnel_followup_"))
async def admin_user_funnel_followup(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    return_callback = await _admin_client_context_return(callback, state)
    if return_callback is None:
        await callback.answer("Экран профиля устарел. Откройте список клиентов заново.", show_alert=True)
        return
    user_id = int(callback.data.split(":", 1)[0].split("_")[-1])
    async with async_session_maker() as session:
        state = await get_or_create_funnel_state(session, user_id)
        if not state.is_active:
            await callback.answer("У клиента нет активной воронки", show_alert=True)
            return
        try:
            sent = await send_funnel_followup_message(session, callback.bot, state)
            if not sent:
                await session.commit()
                await callback.answer("Напоминания после практики выключены или отправка запрещена для кризисного профиля", show_alert=True)
                return
            await register_event(session, user_id, state.stage, "admin_followup_forced", meditation_id=state.meditation_id)
            await session.commit()
        except Exception as exc:
            logger.exception("Failed to force followup for user_id=%s: %s", user_id, exc)
            await callback.answer("Не удалось отправить напоминание", show_alert=True)
            return
    await callback.answer("Напоминание отправлено")
    await show_admin_user_funnel(callback, user_id, return_callback)


@router.callback_query(F.data.startswith("admin_user_funnel_reset_"))
async def admin_user_funnel_reset(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    return_callback = await _admin_client_context_return(callback, state)
    if return_callback is None:
        await callback.answer("Экран профиля устарел. Откройте список клиентов заново.", show_alert=True)
        return
    payload = callback.data.removeprefix("admin_user_funnel_reset_")
    payload = payload.split(":", 1)[0]
    confirmed = payload.startswith("confirm_")
    user_id = int(payload.removeprefix("confirm_") if confirmed else payload)
    if not confirmed:
        context_suffix = f":{return_callback.rsplit(':', 1)[1]}" if ":clientctx_" in return_callback else ""
        await _ask_funnel_admin_confirmation(
            callback,
            "Состояние воронки этого клиента будет сброшено. Продолжить?",
            f"admin_user_funnel_reset_confirm_{user_id}{context_suffix}",
            f"admin_user_funnel_{user_id}{context_suffix}",
        )
        return
    async with async_session_maker() as session:
        await deactivate_funnel(session, user_id, "admin_reset")
        await register_event(session, user_id, "admin_reset", "admin_reset")
        await session.commit()
    await callback.answer("Состояние сброшено")
    await show_admin_user_funnel(callback, user_id, return_callback)


@router.callback_query(F.data == "admin_funnel_stats")
@router.callback_query(F.data.regexp(r"^admin_funnel_stats_(7|30|90|all)$"))
async def admin_funnel_stats(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    period_key = "all"
    if callback.data != "admin_funnel_stats":
        period_key = callback.data.replace("admin_funnel_stats_", "", 1)
    if period_key not in STATS_PERIODS:
        period_key = "all"
    await callback.answer()
    await show_admin_funnel_stats(callback, period_key)


@router.callback_query(F.data.startswith("admin_funnel_stats_export_"))
async def admin_funnel_stats_export(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    period_key = callback.data.replace("admin_funnel_stats_export_", "", 1)
    if period_key not in STATS_PERIODS:
        period_key = "all"
    await callback.answer()
    await export_funnel_stats_csv(callback, period_key)


@router.callback_query(F.data.startswith("admin_funnel_landings_"))
async def admin_funnel_landings(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    payload = callback.data.removeprefix("admin_funnel_landings_")
    status_filter, page_raw = payload.rsplit("_", 1)
    await callback.answer()
    await show_admin_funnel_landings(callback, status_filter, int(page_raw))


@router.callback_query(F.data.regexp(r"^admin_flanding_\d+_[a-z_]+_\d+$"))
async def admin_flanding_detail(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    payload = callback.data.removeprefix("admin_flanding_")
    try:
        landing_id_raw, status_and_page = payload.split("_", 1)
        status_filter, page_raw = status_and_page.rsplit("_", 1)
        landing_id = int(landing_id_raw)
        page = int(page_raw)
    except (TypeError, ValueError):
        await callback.answer("Заявка не найдена.", show_alert=True)
        return
    await callback.answer()
    await show_admin_landing_detail(callback, landing_id, status_filter, page)


@router.callback_query(F.data.startswith("admin_flanding_mark_"))
async def admin_flanding_mark(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    payload = callback.data.removeprefix("admin_flanding_mark_")
    context_match = re.fullmatch(
        r"(paid|form|opened|failed)_(\d+)_([a-z_]+)_(\d+)",
        payload,
    )
    if context_match:
        new_status, landing_id_raw, status_filter, page_raw = context_match.groups()
        try:
            landing_id = int(landing_id_raw)
            page = int(page_raw)
        except ValueError:
            await callback.answer("Заявка не найдена", show_alert=True)
            return
    else:
        try:
            new_status, landing_id_raw = payload.rsplit("_", 1)
            landing_id = int(landing_id_raw)
        except ValueError:
            await callback.answer("Заявка не найдена", show_alert=True)
            return
        status_filter, page = "all", 0
    if new_status == "form":
        new_status = "form_submitted"
    async with async_session_maker() as session:
        landing = await session.get(FunnelLanding, int(landing_id))
        if not landing:
            await callback.answer("Заявка не найдена", show_alert=True)
            return
        landing.status = new_status
        if new_status == "paid" and not landing.paid_at:
            landing.paid_at = msk_now()
        elif new_status != "paid":
            landing.paid_at = None
        await register_event(
            session,
            landing.user_id,
            "landing_admin",
            f"landing_marked_{new_status}",
            meditation_id=landing.meditation_id,
            payload=json.dumps(
                {
                    "landing_id": landing.id,
                    "landing_token": landing.token,
                    "status": new_status,
                },
                ensure_ascii=False,
            ),
        )
        await session.commit()
    await callback.answer("Статус обновлён")
    await show_admin_landing_detail(callback, landing_id, status_filter, page)


@router.callback_query(F.data.startswith("admin_flanding_payload_"))
async def admin_flanding_payload(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    landing_id = int(callback.data.split("_")[-1])
    async with async_session_maker() as session:
        landing = await session.get(FunnelLanding, landing_id)
        if not landing:
            await callback.answer("Заявка не найдена", show_alert=True)
            return
    payload_text = landing.last_payload or "Технические данные отсутствуют."
    file_data = payload_text.encode("utf-8")
    await callback.answer()
    await callback.message.answer_document(
        BufferedInputFile(file_data, filename=f"landing_payload_{landing_id}.txt"),
        caption=f"Технические данные заявки #{landing_id}",
    )


@router.callback_query(F.data.startswith("admin_flandings_export_"))
async def admin_flandings_export(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_user(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if state is not None:
        await state.clear()
    status_filter = callback.data.replace("admin_flandings_export_", "", 1)
    if status_filter not in LANDING_STATUS_FILTERS:
        status_filter = "all"

    async with async_session_maker() as session:
        stmt = select(FunnelLanding).order_by(FunnelLanding.id.desc())
        condition = landing_status_condition(status_filter)
        if condition is not None:
            stmt = stmt.where(condition)
        landings = (await session.execute(stmt)).scalars().all()

    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(["id", "user_id", "meditation_id", "status", "amount", "currency", "opened_at", "paid_at", "email", "phone"])
    for landing in landings:
        writer.writerow(
            [
                landing.id,
                landing.user_id,
                landing.meditation_id,
                landing.status,
                landing.amount,
                landing.currency,
                format_msk(landing.opened_at, "%Y-%m-%d %H:%M:%S"),
                format_msk(landing.paid_at, "%Y-%m-%d %H:%M:%S") if landing.paid_at else "",
                landing.customer_email or "",
                landing.customer_phone or "",
            ]
        )

    await callback.answer()
    await callback.message.answer_document(
        BufferedInputFile(buffer.getvalue().encode("utf-8"), filename=f"funnel_landings_{status_filter}.csv"),
        caption=f"Экспорт заявок: {LANDING_STATUS_FILTERS[status_filter]}",
    )


_FUNNEL_REMINDER_LEASE_MINUTES = 5


async def _prepare_funnel_reminder_payload(session, state: FunnelState, *, timeout: bool, now: datetime) -> dict | None:
    """Phase 1 (short DB transaction): evaluate guards, quiet hours, and load message content before releasing DB."""
    config = await get_funnel_config(session)
    user = await session.get(User, state.user_id)
    remarketing = state.stage == "remarketing_7d"
    enabled = (
        config.meditation_timeouts_enabled if timeout
        else config.remarketing_enabled if remarketing else config.nurture_enabled
    )
    crisis = bool(user and user.crisis_detected_at)
    if crisis or not enabled:
        if timeout:
            state.stage_timeout_sent = True
            state.stage_timeout_at = None
        if crisis or not timeout:
            await cancel_nurture_campaign(session, state)
        if not timeout and (remarketing or crisis):
            state.is_active = False
            if remarketing:
                state.stage = "completed_unconverted"
        return None

    if not timeout and not remarketing and state.reminder_count >= 5:
        await cancel_nurture_campaign(session, state)
        state.stage = "completed_unconverted"
        state.is_active = False
        return None

    allowed_at = next_allowed_reminder_at(now, user.habit_timezone if user else None)
    if allowed_at > now:
        if timeout:
            state.stage_timeout_at = allowed_at
        else:
            state.next_followup_at = allowed_at
        return None

    if timeout and state.stage == "meditation_card":
        key = "funnel_timeout_unstarted"
        default = "Ты открыл(а) медитацию, но ещё не начал(а) практику. Готов(а) сделать первый шаг к спокойствию?"
        markup = await configured_meditation_card_keyboard(state.meditation_id, 0) if state.meditation_id else None
        event_type = "stage_timeout_sent"
        kind = "timeout"
    elif timeout:
        key = "funnel_timeout_uncompleted"
        default = "Ты начал(а) практику, но мы ещё не обсудили твои впечатления. Как всё прошло?"
        markup = await configured_meditation_listen_keyboard()
        event_type = "stage_timeout_sent"
        kind = "timeout"
    elif remarketing:
        key = "funnel_reminder_7d_remarketing"
        default = "Привет! Прошла неделя, как мы договаривались. Готов(а) вернуться к обсуждению стратегической сессии?"
        markup = await configured_no_strategy_keyboard(user_id=state.user_id)
        event_type = "remarketing_7d_sent"
        kind = "remarketing"
    else:
        step_num = min(5, state.reminder_count + 1)
        key = f"funnel_reminder_step_{step_num}"
        nurture_defaults = {
            1: "Привет! Вчера ты завершил(а) практику осознанности. Готов(а) разобрать результаты глубже на стратегической сессии?",
            2: "Привет! Виталий Наумов подготовил разбор методик, которые помогают кратно быстрее достигать внутренних изменений. Хочешь узнать больше?",
            3: "Привет! На стратегической сессии мы пошагово разберем твой запрос и построим персональный план. Записаться?",
            4: "Привет! Прошла неделя с момента твоей первой практики. Замечаешь ли уже изменения в состоянии?",
            5: "Привет! Это финальное напоминание о возможности пройти персональную стратегическую сессию с Виталием Наумовым.",
        }
        default = nurture_defaults.get(step_num, "Напоминание о стратегической сессии.")
        markup = await configured_reminder_keyboard()
        event_type = "followup_sent"
        kind = "nurture"

    content = await session.get(Content, key)
    text = content.text_content if content and content.text_content else default
    return {
        "user_id": state.user_id,
        "stage": state.stage,
        "meditation_id": state.meditation_id,
        "text": text,
        "markup": markup,
        "event_type": event_type,
        "kind": kind,
    }


async def _deliver_due_funnel_reminder(session, bot, state, *, timeout):
    """Legacy single-session compatibility helper delegating to payload prep + direct send."""
    now = msk_now()
    payload = await _prepare_funnel_reminder_payload(session, state, timeout=timeout, now=now)
    if payload is None:
        return
    if await _before_funnel_followup_send(state.user_id):
        await cancel_nurture_campaign(session, state)
        if timeout:
            state.stage_timeout_sent = True
            state.stage_timeout_at = None
        else:
            state.is_active = False
        return
    await bot.send_message(
        state.user_id, payload["text"], reply_markup=payload["markup"], parse_mode="HTML",
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )
    await register_event(
        session, state.user_id, state.stage, payload["event_type"],
        meditation_id=state.meditation_id, payload=payload["text"][:1000],
    )
    if payload["kind"] == "timeout":
        state.stage_timeout_sent = True
        state.stage_timeout_at = None
    elif payload["kind"] == "remarketing":
        await cancel_nurture_campaign(session, state)
        state.is_active = False
        state.stage = "completed_unconverted"
    else:
        state.reminder_count += 1
        await schedule_next_nurture_touch(session, state)


def _is_funnel_campaign_enabled(config: FunnelConfig, *, timeout: bool, kind: str) -> bool:
    if timeout:
        return bool(config.meditation_timeouts_enabled)
    if kind == "remarketing":
        return bool(config.remarketing_enabled)
    return bool(config.nurture_enabled)


def _funnel_claim_still_matches(
    state: FunnelState | None,
    *,
    timeout: bool,
    due_attr: str,
    lease_at: datetime,
    claimed_stage: str,
    claimed_reminder_count: int,
    claimed_stage_changed_at: datetime | None,
    claimed_last_user_action_at: datetime | None,
) -> bool:
    if state is None or not bool(state.is_active):
        return False
    if state.stage != claimed_stage:
        return False
    if (state.reminder_count or 0) != (claimed_reminder_count or 0):
        return False
    if getattr(state, due_attr) != lease_at:
        return False
    if timeout and bool(state.stage_timeout_sent):
        return False
    if claimed_stage_changed_at is not None and state.stage_changed_at != claimed_stage_changed_at:
        return False
    if claimed_last_user_action_at is not None and state.last_user_action_at != claimed_last_user_action_at:
        return False
    return True


async def _process_due_funnel_reminders(bot, now, *, timeout):
    """3-phase due reminder processor:
    1) Short DB transaction atomically claims a lease and loads content (NO HTTP inside transaction).
    2) Freshness re-check (claim, stage, campaign, crisis/block) + External Telegram send with ZERO DB session held open.
    3) Short DB transaction re-verifies claim/stage/campaign atomically before recording delivery,
       terminal stop (Forbidden/permanent), RetryAfter backoff, or releasing lease — so a stale worker
       can NEVER overwrite FunnelState modified by the user during Telegram HTTP I/O (AI-036).
    """
    due = FunnelState.stage_timeout_at if timeout else FunnelState.next_followup_at
    due_attr = "stage_timeout_at" if timeout else "next_followup_at"
    eligible = [FunnelState.is_active.is_(True), due <= now]
    if timeout:
        eligible.extend([
            FunnelState.stage.in_(("meditation_card", "listening")),
            FunnelState.stage_timeout_sent.is_(False),
        ])
    async with async_session_maker() as session:
        candidates = (await session.execute(
            select(FunnelState.user_id, FunnelState.stage, due, FunnelState.reminder_count).where(*eligible)
        )).all()

    lease_at = now + timedelta(minutes=_FUNNEL_REMINDER_LEASE_MINUTES)

    for user_id, stage, due_at, reminder_count in candidates:
        payload = None
        claimed_stage_changed_at: datetime | None = None
        claimed_last_user_action_at: datetime | None = None
        try:
            # Phase 1: Atomic lease claim + payload prep in short DB transaction
            async with async_session_maker() as session, session.begin():
                claimed = await session.execute(
                    update(FunnelState)
                    .where(
                        *eligible,
                        FunnelState.user_id == user_id,
                        FunnelState.stage == stage,
                        due == due_at,
                        FunnelState.reminder_count == reminder_count,
                    )
                    .values({due: lease_at})
                )
                if claimed.rowcount != 1:
                    continue
                state = await session.get(FunnelState, user_id)
                if state is None:
                    continue
                claimed_stage_changed_at = state.stage_changed_at
                claimed_last_user_action_at = state.last_user_action_at
                payload = await _prepare_funnel_reminder_payload(session, state, timeout=timeout, now=now)
        except Exception as exc:
            logger.warning("Failed to claim funnel reminder for user_id=%s: %s", user_id, type(exc).__name__)
            continue

        if payload is None:
            continue

        # Phase 2a: Re-verify claim freshness, stage, campaign flag, and automatic send gate BEFORE Telegram HTTP
        if await _before_funnel_followup_send(user_id):
            async with async_session_maker() as session, session.begin():
                state = await session.scalar(
                    select(FunnelState).where(FunnelState.user_id == user_id).with_for_update()
                )
                if _funnel_claim_still_matches(
                    state,
                    timeout=timeout,
                    due_attr=due_attr,
                    lease_at=lease_at,
                    claimed_stage=stage,
                    claimed_reminder_count=reminder_count,
                    claimed_stage_changed_at=claimed_stage_changed_at,
                    claimed_last_user_action_at=claimed_last_user_action_at,
                ):
                    await cancel_nurture_campaign(session, state)
                    if timeout:
                        state.stage_timeout_sent = True
                        state.stage_timeout_at = None
                    else:
                        state.is_active = False
            continue

        pre_send_valid = False
        async with async_session_maker() as session, session.begin():
            state = await session.scalar(
                select(FunnelState).where(FunnelState.user_id == user_id).with_for_update()
            )
            config = await get_funnel_config(session)
            user = await session.get(User, user_id)
            claim_ok = _funnel_claim_still_matches(
                state,
                timeout=timeout,
                due_attr=due_attr,
                lease_at=lease_at,
                claimed_stage=stage,
                claimed_reminder_count=reminder_count,
                claimed_stage_changed_at=claimed_stage_changed_at,
                claimed_last_user_action_at=claimed_last_user_action_at,
            )
            campaign_ok = _is_funnel_campaign_enabled(config, timeout=timeout, kind=payload["kind"])
            user_ok = not bool(user and (user.is_blocked or user.crisis_detected_at))
            if claim_ok and campaign_ok and user_ok:
                pre_send_valid = True
            elif claim_ok and (not campaign_ok or not user_ok):
                if timeout:
                    state.stage_timeout_sent = True
                    state.stage_timeout_at = None
                if not timeout or not user_ok:
                    await cancel_nurture_campaign(session, state)
                if not timeout and (payload["kind"] == "remarketing" or not user_ok):
                    state.is_active = False
                    if payload["kind"] == "remarketing":
                        state.stage = "completed_unconverted"

        if not pre_send_valid:
            logger.info(
                "Skipping stale/cancelled funnel reminder before send user_id=%s stage=%s kind=%s",
                user_id,
                stage,
                payload["kind"],
            )
            continue

        # Phase 2b: External Telegram I/O with NO DB session held open!
        outcome = "sent"
        retry_after_sec: float | None = None
        error_desc = ""
        try:
            try:
                await bot.send_message(
                    user_id,
                    payload["text"],
                    reply_markup=payload["markup"],
                    parse_mode="HTML",
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
            except TelegramBadRequest as bad_req:
                low_err = str(bad_req).lower()
                if any(tok in low_err for tok in ("chat not found", "user is deactivated", "bot was blocked", "forbidden")):
                    outcome = "forbidden"
                    error_desc = str(bad_req)
                else:
                    from md_utils import strip_telegram_html
                    await bot.send_message(
                        user_id,
                        strip_telegram_html(payload["text"]),
                        reply_markup=payload["markup"],
                        link_preview_options=LinkPreviewOptions(is_disabled=True),
                    )
        except TelegramForbiddenError as exc:
            outcome = "forbidden"
            error_desc = str(exc)
        except TelegramRetryAfter as exc:
            outcome = "retry_after"
            retry_after_sec = float(getattr(exc, "retry_after", 30.0) or 30.0)
            error_desc = f"retry_after={retry_after_sec}"
        except Exception as exc:
            outcome = "transient_error"
            error_desc = type(exc).__name__

        # Phase 3: Re-verify claim, stage, and campaign freshness before mutating FunnelState (NO asyncio.sleep under lock!)
        try:
            async with async_session_maker() as session, session.begin():
                state = await session.scalar(
                    select(FunnelState).where(FunnelState.user_id == user_id).with_for_update()
                )
                if state is None:
                    continue
                claim_matches = _funnel_claim_still_matches(
                    state,
                    timeout=timeout,
                    due_attr=due_attr,
                    lease_at=lease_at,
                    claimed_stage=stage,
                    claimed_reminder_count=reminder_count,
                    claimed_stage_changed_at=claimed_stage_changed_at,
                    claimed_last_user_action_at=claimed_last_user_action_at,
                )
                config = await get_funnel_config(session)
                campaign_still_enabled = _is_funnel_campaign_enabled(
                    config, timeout=timeout, kind=payload["kind"]
                )

                if outcome == "sent":
                    await register_event(
                        session,
                        user_id,
                        stage,
                        payload["event_type"],
                        meditation_id=payload.get("meditation_id"),
                        payload=payload["text"][:1000],
                    )
                    if not claim_matches:
                        logger.info(
                            "FunnelState changed during HTTP send for user_id=%s (claimed_stage=%s current_stage=%s); skipping stale state overwrite",
                            user_id,
                            stage,
                            state.stage,
                        )
                        continue
                    if payload["kind"] == "timeout":
                        state.stage_timeout_sent = True
                        state.stage_timeout_at = None
                    elif payload["kind"] == "remarketing":
                        await cancel_nurture_campaign(session, state)
                        state.is_active = False
                        state.stage = "completed_unconverted"
                    else:
                        state.reminder_count += 1
                        if campaign_still_enabled:
                            await schedule_next_nurture_touch(session, state)
                        else:
                            await cancel_nurture_campaign(session, state)
                elif outcome == "forbidden":
                    logger.info(
                        "Funnel reminder permanently stopped for user_id=%s (%s): %s",
                        user_id,
                        payload["kind"],
                        error_desc,
                    )
                    if not claim_matches:
                        logger.info(
                            "FunnelState changed during forbidden reminder for user_id=%s (claimed_stage=%s current_stage=%s); preserving newer state",
                            user_id,
                            stage,
                            state.stage,
                        )
                        continue
                    await cancel_nurture_campaign(session, state)
                    state.stage_timeout_sent = True
                    state.stage_timeout_at = None
                    state.is_active = False
                elif outcome == "retry_after":
                    defer_until = msk_now() + timedelta(seconds=max(5, int(retry_after_sec or 30) + 1))
                    logger.warning(
                        "Funnel reminder deferred due to TelegramRetryAfter user_id=%s until=%s",
                        user_id,
                        defer_until.isoformat(),
                    )
                    if claim_matches:
                        if campaign_still_enabled:
                            setattr(state, due_attr, defer_until)
                        else:
                            setattr(state, due_attr, None)
                else:
                    logger.warning(
                        "Failed to process funnel reminder for user_id=%s: %s",
                        user_id,
                        error_desc,
                    )
                    if claim_matches:
                        if campaign_still_enabled:
                            setattr(state, due_attr, due_at)
                        else:
                            setattr(state, due_attr, None)
        except Exception as exc:
            logger.warning("Failed to finalize funnel reminder for user_id=%s: %s", user_id, type(exc).__name__)


async def process_funnel_followups(bot: Bot, single_iteration: bool = False):
    while True:
        try:
            async with _funnel_followup_lock():
                now = msk_now()
                await _process_due_funnel_reminders(bot, now, timeout=True)
                await _process_due_funnel_reminders(bot, now, timeout=False)
        except Exception as exc:
            logger.exception("Funnel followup worker iteration failed: %s", exc)

        if single_iteration:
            break
        await asyncio.sleep(60)


install_admin_route_guards(router, globals())
