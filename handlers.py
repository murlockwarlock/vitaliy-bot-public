import asyncio
import contextvars
import copy
import html
import hashlib
import hmac
import json
import math
import re
import time
import chromadb
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlencode, urlparse
from weakref import WeakValueDictionary
from aiohttp import ClientSession
import secrets
from aiogram import Router, F, Bot, BaseMiddleware
from aiogram.types import Message, CallbackQuery, BufferedInputFile, InputMediaPhoto, InputMediaVideo, BotCommand, BotCommandScopeChat, LabeledPrice, PreCheckoutQuery, ContentType, InlineKeyboardButton, ReplyKeyboardRemove, LinkPreviewOptions, InlineKeyboardMarkup
from aiogram.filters import CommandStart, Command
from aiogram.exceptions import TelegramRetryAfter, TelegramBadRequest, TelegramForbiddenError
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.state import State, StatesGroup
from aiogram.utils.keyboard import InlineKeyboardBuilder
from sqlalchemy import select, update, func, delete, text, or_, and_, cast, String, case, union_all, Float, Numeric
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import selectinload
from aiogram.utils.deep_linking import decode_payload
from datetime import datetime, timedelta, date, timezone
from dateutil.relativedelta import relativedelta
from time_utils import (
    HABIT_TIMEZONE_OPTIONS,
    as_utc,
    calculate_next_habit_reminder,
    format_habit_timezone,
    format_msk,
    habit_local_now,
    habit_timezone_name,
    msk_now,
    normalize_habit_time,
    normalize_habit_timezone,
    normalize_msk_naive,
    utc_naive,
)
from logging_config import ensure_trace_id, get_logger, get_trace_id, reset_log_context, set_log_context
from crisis_safety import (
    clear_crisis_delivery_tracking,
    crisis_was_detected_in_turn,
    handle_incoming_crisis_message,
    is_crisis_active,
    send_crisis_contacts_if_active,
)
from error_reporting import classify_external_error, notify_admins_about_error, sanitize_secret_values
from ai_logs import (
    build_safe_error_diagnostics,
    build_safe_error_summary,
    record_ai_attempt_log,
)

from config import OWNER_IDS, should_capture_ai_log_content
from admin_roles import (
    AdminPermission,
    AdminRole,
    get_admin_role,
    install_admin_route_guards,
    permission_for_callback,
    require_permission,
    role_has_permission,
    role_label,
    user_has_permission,
)
from database import async_session_maker, User, Topic, Content, Message as DBMessage, ReferralConfig, AIConfig, \
    IndexingQueue, ContentMedia, KnowledgeBase, Mailing, HabitConfig, Habit, PaymentConfig, PaymentProvider, \
    Transaction, Book, SubscriptionPlan, FunnelLanding, LandingNotificationClaim, FunnelState, FunnelEvent, BotConfig, SubscriptionConfig, \
    UserSubscription, PromoCode, ProdamusPayment, SubscriptionGrant, TelegramPaymentInbox, TrialUsageHistory, get_all_admin_ids, \
    PaymentIntent, PaymentReconciliationEvent, ReferralPaymentLog, AiDisclaimerClaim, TopicDialogueConfig, PendingAiFlow, SessionSummary, SummaryClaim, \
    UserTopicSession, PreTestClaim, TopicPrerecordedDelivery, TestSession, TestAttempt, MenuSection, MenuButton, \
    AdminNavigationContext, JournalEntry, JournalAnswer, JournalReward, JournalAiOperation, JournalSettings, QuickNote, sync_book_menu_buttons, user_promo_association, \
    DEFAULT_HABIT_BROKEN_STREAK_MESSAGE, DEFAULT_HABIT_REMINDER_TEXT, DEFAULT_JOURNAL_REMINDER_TEXT, \
    DEFAULT_NOTIF_TRIAL_EXPIRING, DEFAULT_NOTIF_TRIAL_DISCOUNT, DEFAULT_NOTIF_TRIAL_FINISHED, \
    DEFAULT_NOTIF_SUB_RENEWAL, DEFAULT_NOTIF_SUB_EXPIRING, DEFAULT_NOTIF_SUB_EXPIRED, DEFAULT_NOTIF_LOW_BALANCE, \
    dialect_upsert, resolve_content_media_id, FSMStateRecord
from payment_integrity import (
    BLOCKED_MISMATCH_ISSUES,
    GENERIC_LEGACY_PROVIDERS,
    MISMATCH_ISSUES,
    NON_RECOVERABLE_ISSUES,
    NON_REFUND_ACTION_ISSUES,
    RECONCILIATION_ISSUE_LABELS,
    RECONCILIATION_STATUS_LABELS,
    TELEGRAM_INBOX_MAX_ATTEMPTS,
    TELEGRAM_RUB_MIN_INT,
    TELEGRAM_RUB_MIN_KOPS,
    TOKEN_EPSILON,
    build_prodamus_signature_payload,
    canonical_payment_key,
    check_plan_eligibility,
    claim_reconciliation_refund,
    classify_legacy_transaction_event,
    compute_payment_revenue_stats,
    count_open_reconciliation_events,
    create_prodamus_signature,
    flatten_prodamus_form,
    format_payment_intent_status,
    get_effective_promo_discount,
    get_spent_full_discount_promo_ids,
    is_payment_refunded,
    mask_secret,
    persist_telegram_payment_inbox,
    process_payment_refund,
    record_reconciliation_event,
    record_subscription_grant,
    recover_reconciliation_event,
    redact_payment_payload,
    resolve_reconciliation_event,
    round_tokens,
    sort_prodamus_recursive,
    stringify_prodamus_value,
)
import keyboards as kb
from menu_service import classify_menu_action, is_menu_section_enabled, validate_menu_url
from ai_dialogue_service import (
    TopicContextSnapshot,
    acquire_pre_test_claim,
    allocate_next_dialogue_id,
    claim_telegram_message_once,
    clear_pending_ai_flow,
    consume_pending_ai_flow,
    deliver_prerecorded_first_message,
    generate_session_summary,
    get_active_topic_dialogue_id,
    get_pending_ai_flow,
    get_pre_test_claim,
    get_user_chat_lock,
    merge_pending_ai_flow_payload,
    release_telegram_message_claim,
    set_active_topic_dialogue_id,
    store_pending_ai_flow,
)
from ai_integration import (
    AIErrorResponse,
    ai_typing_action,
    analyze_image,
    edit_image,
    generate_image,
    get_ai_response,
    get_ai_response_for_topic,
    is_ai_error_response,
    normalize_provider,
    transcribe_audio,
)
from openrouter_models import OPENROUTER_DEFAULT_MODEL
from kie_client import KIE_CHAT_MODELS, KIE_IMAGE_EDIT_MODELS, KIE_IMAGE_MODELS, KIE_TRANSCRIPTION_MODELS, KIE_VISION_MODELS, remaining_credits
from background_worker import build_habit_reminder_text, update_vector_index
from subscription_notifications import render_notification_template
from test_system_handlers import (
    extract_test_start_directive,
    get_test_set_readiness,
    send_test_setup_unavailable,
    start_universal_test,
    UniversalTestStates,
    _send_question,
)
from universal_tests import expected_test_set_question_count
from funnel import parse_start_action, start_funnel_intro
from content_service import (
    get_content as cs_get_content,
    get_text as cs_get_text,
    get_button as cs_get_button,
    get_link as cs_get_link,
    invalidate_content_cache,
)
from admin_html_preview import truncate_html_preview

_ROOT_MENU_SECTION_KEYS = ("main", "extended")
_menu_section_toggle_lock = asyncio.Lock()


async def _read_welcome_shown_at(session, user):
    scalar = getattr(session, "scalar", None)
    if callable(scalar):
        return await scalar(
            select(User.__table__.c.welcome_shown_at).where(User.id == user.id)
        )
    return getattr(user, "welcome_shown_at", None)

router = Router()
# Dedicated high-priority router for Telegram payment events (pre_checkout_query & successful_payment),
# included FIRST in main.py so no FSM state handler in any router can ever intercept a payment update.
payment_events_router = Router(name="payment_events")
logger = get_logger("bot")
payments_logger = get_logger("payments")
vector_logger = get_logger("vector")


class PlanNotEligibleError(ValueError):
    """Raised when a user is not eligible to start checkout for a plan (e.g. trial already used)."""


_ADMIN_PAYMENT_MAIN_CALLBACK = "admin_payment_settings"
_ADMIN_PAYMENT_SETTINGS_CALLBACK = "admin_prodamus_settings"
_ADMIN_PAYMENT_RETURN_CALLBACKS = {
    _ADMIN_PAYMENT_MAIN_CALLBACK,
    _ADMIN_PAYMENT_SETTINGS_CALLBACK,
}


def _normalize_admin_payment_return(value: str | None, fallback: str = _ADMIN_PAYMENT_MAIN_CALLBACK) -> str:
    if value == "admin_subscriptions":
        return _ADMIN_PAYMENT_MAIN_CALLBACK
    if value in _ADMIN_PAYMENT_RETURN_CALLBACKS:
        return value
    return fallback


def _admin_payment_action_source(data: str | None, fallback: str = _ADMIN_PAYMENT_MAIN_CALLBACK) -> str:
    if not isinstance(data, str) or "__" not in data:
        return fallback
    return _normalize_admin_payment_return(data.rsplit("__", 1)[1], fallback)


def _admin_payment_action_callback(action: str, source: str = _ADMIN_PAYMENT_SETTINGS_CALLBACK) -> str:
    normalized_source = _normalize_admin_payment_return(source, _ADMIN_PAYMENT_SETTINGS_CALLBACK)
    return action if normalized_source == _ADMIN_PAYMENT_MAIN_CALLBACK else f"{action}__{normalized_source}"


def _admin_payment_settings_parent(value: str | None) -> str:
    current_screen = _normalize_admin_payment_return(value, _ADMIN_PAYMENT_MAIN_CALLBACK)
    if current_screen == _ADMIN_PAYMENT_SETTINGS_CALLBACK:
        return _ADMIN_PAYMENT_MAIN_CALLBACK
    return current_screen


def _normalize_admin_payment_resume(
    value: str | None,
    fallback_source: str = _ADMIN_PAYMENT_MAIN_CALLBACK,
) -> str | None:
    if not isinstance(value, str):
        return None
    base_value = value.split("__", 1)[0]
    if base_value in {"admin_prodamus_keys_from_root", "admin_prodamus_keys_from_settings"}:
        return base_value
    if base_value in {"admin_pay_prices", "admin_webhook_settings", "admin_pay_mode"}:
        source = _admin_payment_action_source(value, fallback_source)
        return _admin_payment_action_callback(base_value, source)
    provider_match = re.fullmatch(r"admin_pay_providers(?:_(\d+))?", base_value)
    if provider_match:
        page = provider_match.group(1) or "0"
        source = _admin_payment_action_source(value, fallback_source)
        return _admin_payment_action_callback(f"admin_pay_providers_{page}", source)
    return None


async def _admin_payment_state_return(state: FSMContext | None, fallback: str = _ADMIN_PAYMENT_MAIN_CALLBACK) -> str:
    if state is None:
        return fallback
    data = await state.get_data()
    return _normalize_admin_payment_return(data.get("admin_payment_return_callback"), fallback)


async def _admin_payment_state_resume(
    state: FSMContext | None,
    fallback_source: str = _ADMIN_PAYMENT_MAIN_CALLBACK,
) -> str | None:
    if state is None:
        return None
    data = await state.get_data()
    return _normalize_admin_payment_resume(data.get("admin_payment_resume_callback"), fallback_source)


async def _render_admin_payment_return(event, state: FSMContext | None, return_callback: str) -> None:
    target = _normalize_admin_payment_return(return_callback)
    if target == _ADMIN_PAYMENT_SETTINGS_CALLBACK:
        await admin_prodamus_settings(event, state=state)
    else:
        await admin_payment_settings(event, state=state)


async def _render_admin_payment_resume(
    event,
    state: FSMContext | None,
    resume_callback: str | None,
    fallback_source: str = _ADMIN_PAYMENT_MAIN_CALLBACK,
) -> None:
    target = _normalize_admin_payment_resume(resume_callback, fallback_source)
    if target is None:
        await _render_admin_payment_return(event, state, fallback_source)
        return
    base_target = target.split("__", 1)[0]
    if base_target.startswith("admin_pay_providers"):
        page_match = re.fullmatch(r"admin_pay_providers_(\d+)", base_target)
        page = int(page_match.group(1)) if page_match else 0
        await admin_pay_providers(event, state=state, requested_page=page)
        return
    if base_target == "admin_pay_prices":
        await admin_pay_prices(event, state=state)
        return
    if base_target == "admin_webhook_settings":
        await admin_webhook_settings(event, state=state)
        return
    if base_target == "admin_pay_mode":
        await admin_pay_mode(event, state=state)
        return
    if base_target.startswith("admin_prodamus_keys_from_"):
        if isinstance(event, CallbackQuery):
            await admin_prodamus_keys(
                event.model_copy(update={"data": base_target}),
                state=state,
            )
        else:
            target = (
                _ADMIN_PAYMENT_SETTINGS_CALLBACK
                if base_target.endswith("_settings")
                else _ADMIN_PAYMENT_MAIN_CALLBACK
            )
            await _render_admin_payment_return(event, state, target)
        return
    await _render_admin_payment_return(event, state, fallback_source)


async def _clear_admin_navigation_state(
    state: FSMContext | None,
    *,
    preserve_client_context: bool = False,
) -> None:
    if state is None:
        return
    preserved = {}
    if preserve_client_context:
        data = await state.get_data()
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


def _admin_client_return_callback(value: str | None) -> str | None:
    if not isinstance(value, str):
        return None
    if re.fullmatch(r"admin_clients_list_\d+", value):
        return value
    if re.fullmatch(r"admin_funnel_landings_(?:all|opened|form_submitted|paid|failed)_\d+", value):
        return value
    compact_match = re.fullmatch(r"landing_(all|opened|form|paid|failed)_(\d+)", value)
    if compact_match:
        status_code, page = compact_match.groups()
        status_filter = {
            "all": "all",
            "opened": "opened",
            "form": "form_submitted",
            "paid": "paid",
            "failed": "failed",
        }[status_code]
        return f"admin_funnel_landings_{status_filter}_{page}"
    return None


def _admin_client_parent_callback(value: str | None) -> str:
    if value == "admin_section_clients":
        return "admin_panel"
    if value == "admin_panel":
        return value
    return _admin_client_return_callback(value) or "admin_panel"


def _admin_client_action_context(value: str | None) -> str | None:
    if not isinstance(value, str) or ":" not in value:
        return None
    context_value = value.rsplit(":", 1)[1]
    return context_value if _admin_client_context_token(context_value) else None


def _admin_client_action_suffix(value: str | None) -> str:
    context_value = _admin_client_action_context(value)
    return f":{context_value}" if context_value else ""


def _admin_client_action_user_id(value: str, prefix: str) -> int:
    return int(value.removeprefix(prefix).split(":", 1)[0])


def _callback_with_data(callback, data: str):
    if isinstance(callback, CallbackQuery):
        return callback.model_copy(update={"data": data})
    clone = copy.copy(callback)
    clone.data = data
    return clone


_ADMIN_CLIENT_CONTEXT_PREFIX = "clientctx_"
_ADMIN_CLIENT_CONTEXT_RE = re.compile(r"^clientctx_([0-9a-f]{16})$")
_ADMIN_CLIENT_LIST_RE = re.compile(
    r"^admin_clients_list_(\d+)(?::(clientctx_[0-9a-f]{16}))?$"
)
_ADMIN_CLIENT_CONTEXT_TTL = timedelta(hours=24)


def _admin_client_context_token(value: str | None) -> str | None:
    if not isinstance(value, str):
        return None
    match = _ADMIN_CLIENT_CONTEXT_RE.fullmatch(value)
    return match.group(1) if match else None


def _parse_admin_client_list_callback(value: str | None) -> tuple[int, str | None] | None:
    if not isinstance(value, str):
        return None
    match = _ADMIN_CLIENT_LIST_RE.fullmatch(value)
    if not match:
        return None
    return int(match.group(1)), match.group(2)


def _admin_client_list_callback(page: int, context_value: str | None = None) -> str:
    suffix = f":{context_value}" if _admin_client_context_token(context_value) else ""
    return f"admin_clients_list_{page}{suffix}"


def _callback_chat_id(callback: CallbackQuery) -> int | None:
    return getattr(getattr(callback.message, "chat", None), "id", None)


def _callback_message_id(callback: CallbackQuery) -> int | None:
    return getattr(callback.message, "message_id", None)


async def _create_admin_client_context(
    callback: CallbackQuery,
    *,
    return_callback: str,
    search_query: str | None,
    reset_callback: str,
    reset_query: str | None,
    parent_callback: str = "admin_panel",
) -> str:
    token = secrets.token_hex(8)
    async with async_session_maker() as session:
        await session.execute(
            delete(AdminNavigationContext).where(
                AdminNavigationContext.admin_id == callback.from_user.id,
                AdminNavigationContext.created_at < datetime.utcnow() - _ADMIN_CLIENT_CONTEXT_TTL,
            )
        )
        session.add(
            AdminNavigationContext(
                token=token,
                admin_id=callback.from_user.id,
                chat_id=_callback_chat_id(callback) or 0,
                message_id=_callback_message_id(callback) or 0,
                return_callback=return_callback,
                parent_callback=_admin_client_parent_callback(parent_callback),
                search_query=search_query or None,
                reset_callback=reset_callback,
                reset_query=reset_query or None,
            )
        )
        await session.commit()
    return f"{_ADMIN_CLIENT_CONTEXT_PREFIX}{token}"


async def _load_admin_client_context(
    callback: CallbackQuery,
    context_value: str | None,
) -> AdminNavigationContext | None:
    token = _admin_client_context_token(context_value)
    if not token:
        return None
    async with async_session_maker() as session:
        context = await session.get(AdminNavigationContext, token)
    if context is None:
        return None
    if context.admin_id != callback.from_user.id:
        return None
    if context.chat_id != (_callback_chat_id(callback) or 0):
        return None
    if context.message_id != (_callback_message_id(callback) or 0):
        return None
    return context


async def _bind_admin_client_context_message(
    context_value: str,
    callback: CallbackQuery,
    rendered_message,
) -> None:
    token = _admin_client_context_token(context_value)
    message_id = getattr(rendered_message, "message_id", None)
    chat_id = getattr(getattr(rendered_message, "chat", None), "id", None)
    if not token or not isinstance(message_id, int):
        return
    chat_id = chat_id if isinstance(chat_id, int) else _callback_chat_id(callback)
    if not isinstance(chat_id, int):
        return
    async with async_session_maker() as session:
        context = await session.get(AdminNavigationContext, token)
        if context is None or context.admin_id != callback.from_user.id:
            return
        context.chat_id = chat_id
        context.message_id = message_id
        await session.commit()


def _admin_confirmation_markup(confirm_callback: str, cancel_callback: str):
    builder = InlineKeyboardBuilder()
    builder.button(text="✅ Да, продолжить", callback_data=confirm_callback)
    builder.button(text="⬅️ Отмена", callback_data=cancel_callback)
    builder.adjust(1)
    return builder.as_markup()


async def _ask_admin_confirmation(
    callback: CallbackQuery,
    text: str,
    confirm_callback: str,
    cancel_callback: str,
) -> None:
    message = getattr(callback, "message", None)
    if message is not None and hasattr(message, "edit_text"):
        await message.edit_text(
            f"⚠️ <b>Подтвердите действие</b>\n\n{text}",
            reply_markup=_admin_confirmation_markup(confirm_callback, cancel_callback),
            parse_mode="HTML",
        )
    await callback.answer()

LOG_FILES = {
    "bot": ("Общий лог бота", Path("logs/bot.log")),
    "errors": ("Ошибки", Path("logs/errors.log")),
    "funnel": ("Воронка", Path("logs/funnel.log")),
    "ai": ("Запросы к ИИ", Path("logs/ai.log")),
    "payments": ("Платежи", Path("logs/payments.log")),
    "webhook": ("Уведомления с лендинга", Path("logs/webhook.log")),
    "vector": ("Индексация базы знаний", Path("logs/vector.log")),
}

_PLOG_ENTRY_MAX_LEN = 220
_PLOG_MESSAGE_MAX_LEN = 3900
_PLOG_FILTERS = {
    "all": ((), "Все"),
    "prodamus": (("Prodamus",), "Prodamus"),
    "telegram": (("Telegram", "Telegram Pay"), "Telegram"),
    "landing": (("Landing payment", "лендинг", "GetCourse"), "Лендинг"),
    "errors": (("ERROR", "Failed", "не удалось", "ошибка"), "Ошибки"),
}


class UserStates(StatesGroup):
    diagnostics_process = State()
    chatting = State()
    awaiting_new_name = State()
    awaiting_gender = State()
    awaiting_age = State()
    awaiting_promo_code = State()


class HabitStates(StatesGroup):
    waiting_for_name = State()
    waiting_for_time = State()
    waiting_for_edit_time = State()


class AdminStates(StatesGroup):
    edit_content = State()
    edit_url = State()
    edit_topic_prompt = State()
    edit_topic_name = State()
    set_referral_points = State()
    edit_ref_reg_points = State()
    edit_ref_first_percent = State()
    edit_ref_recurring_percent = State()
    edit_ref_bonus_days = State()
    mailing_content = State()
    mailing_edit_text = State()
    mailing_edit_media = State()
    mailing_btn_text = State()
    mailing_btn_url = State()
    upload_kb = State()
    set_ai_key = State()
    set_kie_key = State()
    add_admin = State()
    last_msg_id = State()
    set_deepseek_key = State()
    set_openrouter_key = State()
    set_model_name = State()
    set_limit_first = State()
    set_limit_recent = State()
    set_fallback_model = State()
    set_ai_temperature = State()
    set_ai_max_tokens = State()
    set_max_voice_duration = State()
    add_habit_template = State()
    set_game_days = State()
    set_game_rewards = State()
    set_game_window = State()
    set_game_msg = State()
    set_game_broken_msg = State()
    add_book_title = State()
    add_book_url = State()
    plan_name = State()
    plan_price = State()
    plan_days = State()
    plan_desc = State()
    set_reminder_first_hours = State()
    set_reminder_next_hours = State()
    set_webhook_secret = State()
    set_webhook_port = State()
    set_single_payment_key = State()
    edit_plan_field = State()
    edit_promo_field = State()
    set_promo_code = State()
    set_promo_discount = State()
    set_promo_days = State()
    set_promo_uses = State()
    set_welcome_bonus_days = State()
    add_book_description = State()
    edit_book_title = State()
    edit_book_description = State()
    edit_book_url = State()
    search_client = State()
    menu_button_label = State()
    menu_button_action = State()
    menu_button_order = State()


class PaymentStates(StatesGroup):
    add_provider_token = State()
    add_provider_name = State()
    set_token_price = State()
    set_token_amount = State()


async def get_content(key):
    return await cs_get_content(key)


async def clean_chat_after_input(message: Message, state: FSMContext):
    try:
        await message.delete()
    except:
        pass

    data = await state.get_data()
    last_msg_id = data.get('last_msg_id')
    if last_msg_id:
        try:
            await message.bot.delete_message(chat_id=message.chat.id, message_id=last_msg_id)
        except:
            pass


async def send_smart_content(target, text, media, reply_markup=None, bot=None):
    # АВТОМАТИЧЕСКОЕ ОПРЕДЕЛЕНИЕ БОТА
    if bot is None:
        # Проверяем наличие атрибута bot (для FakeUpdate и стандартных типов)
        if hasattr(target, 'bot') and target.bot:
            bot = target.bot
        elif hasattr(target, 'message') and hasattr(target.message, 'bot') and target.message.bot:
            bot = target.message.bot

    # Если текст не задан, делаем его пустым во избежание ошибок
    if not text: text = ""

    # Определение chat_id и message_obj
    # Проверяем атрибут message, так как FakeUpdate тоже его имеет
    if hasattr(target, 'message') and target.message:
        message_obj = target.message
        chat_id = message_obj.chat.id
    else:
        message_obj = target
        chat_id = target.chat.id

    # 1. Попытка редактирования (только если это настоящий CallbackQuery и нет медиа)
    if not media and isinstance(target, CallbackQuery):
        is_text_msg = (
            getattr(message_obj, 'content_type', None) == 'text'
            or (hasattr(message_obj, 'text') and getattr(message_obj, 'text', None) is not None)
            or (hasattr(message_obj, 'edit_text') and not hasattr(message_obj, 'photo') and getattr(message_obj, 'content_type', None) is None)
        )
        if is_text_msg and hasattr(message_obj, 'edit_text'):
            try:
                await message_obj.edit_text(
                    text,
                    reply_markup=reply_markup,
                    parse_mode='HTML',
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
                return message_obj
            except TelegramBadRequest as b_err:
                b_err_msg = str(b_err).lower()
                if "message is not modified" in b_err_msg:
                    return message_obj
                if "can't parse entities" in b_err_msg or "entity" in b_err_msg:
                    try:
                        await message_obj.edit_text(
                            text,
                            reply_markup=reply_markup,
                            parse_mode=None,
                            link_preview_options=LinkPreviewOptions(is_disabled=True),
                        )
                        return message_obj
                    except TelegramBadRequest as b_err2:
                        if "message is not modified" in str(b_err2).lower():
                            return message_obj
            except Exception as e:
                if "message is not modified" in str(e).lower():
                    return message_obj

    # 2. Удаление старого сообщения (для CallbackQuery перед отправкой нового)
    if isinstance(target, CallbackQuery):
        try:
            await target.message.delete()
        except:
            pass
    elif not isinstance(target, (Message, CallbackQuery)) and hasattr(target, 'message'):
        try:
            await target.message.delete()
        except:
            pass

    last_message = None

    async def _safe_send_message(t, rm=None):
        nonlocal last_message
        try:
            last_message = await bot.send_message(
                chat_id,
                t,
                reply_markup=rm,
                parse_mode='HTML',
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )
            return last_message
        except TelegramBadRequest as b_err:
            if "can't parse entities" in str(b_err).lower() or "entity" in str(b_err).lower():
                last_message = await bot.send_message(
                    chat_id,
                    t,
                    reply_markup=rm,
                    parse_mode=None,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
                return last_message
            raise

    # 3. Отправка нового контента
    if media:
        # СЛУЧАЙ А: ОДНО медиа — отправляем фото/видео с подписью и кнопками (ОДНИМ СООБЩЕНИЕМ)
        if len(media) == 1:
            m = media[0]
            if len(text) <= 1024:
                try:
                    if m.file_type == 'photo':
                        last_message = await bot.send_photo(chat_id, m.file_id, caption=text, reply_markup=reply_markup, parse_mode='HTML')
                    elif m.file_type == 'video':
                        last_message = await bot.send_video(chat_id, m.file_id, caption=text, reply_markup=reply_markup, parse_mode='HTML')
                    elif m.file_type == 'animation':
                        last_message = await bot.send_animation(chat_id, m.file_id, caption=text, reply_markup=reply_markup, parse_mode='HTML')
                    elif m.file_type == 'document':
                        last_message = await bot.send_document(chat_id, m.file_id, caption=text, reply_markup=reply_markup, parse_mode='HTML')
                except TelegramBadRequest as b_err:
                    if "can't parse entities" in str(b_err).lower() or "entity" in str(b_err).lower():
                        if m.file_type == 'photo':
                            last_message = await bot.send_photo(chat_id, m.file_id, caption=text, reply_markup=reply_markup, parse_mode=None)
                        elif m.file_type == 'video':
                            last_message = await bot.send_video(chat_id, m.file_id, caption=text, reply_markup=reply_markup, parse_mode=None)
                        elif m.file_type == 'animation':
                            last_message = await bot.send_animation(chat_id, m.file_id, caption=text, reply_markup=reply_markup, parse_mode=None)
                        elif m.file_type == 'document':
                            last_message = await bot.send_document(chat_id, m.file_id, caption=text, reply_markup=reply_markup, parse_mode=None)
                    else:
                        raise
            else:
                # Текст слишком длинный для caption — отправляем медиа отдельно, потом текст с кнопками
                if m.file_type == 'photo':
                    await bot.send_photo(chat_id, m.file_id)
                elif m.file_type == 'video':
                    await bot.send_video(chat_id, m.file_id)
                elif m.file_type == 'animation':
                    await bot.send_animation(chat_id, m.file_id)
                elif m.file_type == 'document':
                    await bot.send_document(chat_id, m.file_id)
                await _safe_send_message(text, reply_markup)

        # СЛУЧАЙ Б: МНОГО медиа — отправляем альбом (кнопки придется слать отдельно)
        else:
            media_group = []
            first = True
            for m in media:
                caption_text = text if first and len(text) <= 1024 else None
                if m.file_type == 'photo':
                    media_group.append(InputMediaPhoto(media=m.file_id, caption=caption_text, parse_mode='HTML'))
                elif m.file_type == 'video':
                    media_group.append(InputMediaVideo(media=m.file_id, caption=caption_text, parse_mode='HTML'))
                first = False

            await bot.send_media_group(chat_id, media_group)
            # Если текст был слишком длинный для caption или есть кнопки
            if len(text) > 1024:
                await _safe_send_message(text, reply_markup)
            elif reply_markup:
                last_message = await bot.send_message(
                    chat_id,
                    "Меню:",
                    reply_markup=reply_markup,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
    else:
        # СЛУЧАЙ В: НЕТ медиа — просто текст с кнопками
        await _safe_send_message(text, reply_markup)

    return last_message


async def get_welcome_content_and_media():
    """Retrieve welcome message text and prioritized media without duplicates.

    Prefers media configured for welcome_msg; falls back to start_msg media if welcome_msg has none.
    """
    welcome_content = await get_content("welcome_msg")
    start_content = await get_content("start_msg")

    welcome_text = (
        welcome_content.text_content
        if (welcome_content and welcome_content.text_content)
        else (
            "👋 Привет! Добро пожаловать.\n\n"
            "Я твой проводник и персональный помощник по практикам и методикам Виталия Наумова.\n\n"
            "Я буду общаться на ты, чтобы наш контакт был ближе и проще."
        )
    )

    media = None
    if welcome_content and welcome_content.media:
        media = welcome_content.media
    elif start_content and start_content.media:
        media = start_content.media

    return welcome_text, media


async def send_canonical_welcome_message(target, bot: Bot = None) -> Message | None:
    """Send standalone welcome message (Message 1) with configured photo (or text)

    and ReplyKeyboardRemove(), without attaching navigation inline keyboard.

    If welcome text exceeds Telegram's media caption limit (1024 chars), delivers the
    configured media separately and the full welcome text as a separate message with
    ReplyKeyboardRemove(), preserving complete database content without truncation.
    """
    if bot is None:
        if hasattr(target, 'bot') and target.bot:
            bot = target.bot
        elif hasattr(target, 'message') and hasattr(target.message, 'bot') and target.message.bot:
            bot = target.message.bot

    chat_id = (
        getattr(getattr(target, "chat", None), "id", None)
        or getattr(getattr(getattr(target, "message", None), "chat", None), "id", None)
        or getattr(getattr(target, "from_user", None), "id", None)
    )

    welcome_text, media = await get_welcome_content_and_media()
    reply_markup = ReplyKeyboardRemove()

    async def _send_welcome_text_msg():
        if isinstance(target, CallbackQuery):
            if bot and hasattr(bot, "send_message") and callable(bot.send_message):
                return await bot.send_message(chat_id, welcome_text, reply_markup=reply_markup)
            elif hasattr(target, "message") and hasattr(target.message, "answer") and callable(target.message.answer):
                return await target.message.answer(welcome_text, reply_markup=reply_markup)
        if hasattr(target, "answer") and callable(target.answer):
            return await target.answer(welcome_text, reply_markup=reply_markup)
        elif bot and hasattr(bot, "send_message") and callable(bot.send_message):
            return await bot.send_message(chat_id, welcome_text, reply_markup=reply_markup)
        return None

    if media:
        m = media[0]
        # Telegram caption limit is 1024 characters.
        # When exceeded, deliver media separately followed by complete welcome text message.
        if len(welcome_text or "") > 1024:
            if m.file_type == "photo" and bot and hasattr(bot, "send_photo") and callable(bot.send_photo):
                await bot.send_photo(chat_id, m.file_id)
            elif m.file_type == "video" and bot and hasattr(bot, "send_video") and callable(bot.send_video):
                await bot.send_video(chat_id, m.file_id)
            return await _send_welcome_text_msg()

        try:
            if m.file_type == "photo" and bot and hasattr(bot, "send_photo") and callable(bot.send_photo):
                return await bot.send_photo(chat_id, m.file_id, caption=welcome_text, reply_markup=reply_markup)
            elif m.file_type == "video" and bot and hasattr(bot, "send_video") and callable(bot.send_video):
                return await bot.send_video(chat_id, m.file_id, caption=welcome_text, reply_markup=reply_markup)
        except TelegramBadRequest as b_err:
            if "caption" in str(b_err).lower():
                if m.file_type == "photo" and bot and hasattr(bot, "send_photo") and callable(bot.send_photo):
                    await bot.send_photo(chat_id, m.file_id)
                elif m.file_type == "video" and bot and hasattr(bot, "send_video") and callable(bot.send_video):
                    await bot.send_video(chat_id, m.file_id)
                return await _send_welcome_text_msg()
            raise

    return await _send_welcome_text_msg()


async def get_main_menu_content(
    user_id: int | None = None,
    *,
    include_media: bool = True,
) -> tuple[str, list, InlineKeyboardMarkup]:
    """Retrieve persisted main menu text, media and keyboard."""
    content = await get_content("start_msg")
    text = content.text_content if (content and content.text_content) else "Главное меню"
    media = list(content.media) if include_media and content and content.media else []
    reply_markup = await kb.main_menu_keyboard(user_id=user_id)
    return text, media, reply_markup


async def send_main_menu(
    target,
    bot: Bot = None,
    *,
    include_media: bool = True,
) -> Message | None:
    """Render the configured main menu as one anchored Telegram message."""
    user = getattr(target, "from_user", None)
    if user is None and getattr(target, "message", None) is not None:
        user = getattr(target.message, "from_user", None)
    user_id = getattr(user, "id", None)
    if user_id is None:
        user_id = getattr(getattr(target, "chat", None), "id", None)
    text, media, reply_markup = await get_main_menu_content(
        user_id=user_id,
        include_media=include_media,
    )
    from navigation_service import render_main_menu_anchor

    return await render_main_menu_anchor(
        target,
        text=text,
        media=media,
        reply_markup=reply_markup,
        bot=bot,
    )


async def send_temp_notification(bot, chat_id, text):
    try:
        msg = await bot.send_message(
            chat_id,
            text,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )
        await asyncio.sleep(3)
        try:
            await msg.delete()
        except:
            pass
    except:
        pass


async def is_admin_actor(user_id: int) -> bool:
    return await get_admin_role(user_id) is not None


def admin_logs_keyboard():
    builder = InlineKeyboardBuilder()
    for key, (label, _) in LOG_FILES.items():
        builder.button(text=label, callback_data=f"admin_log_view_{key}")
    builder.button(text="⬅️ Назад", callback_data="admin_section_logs")
    builder.adjust(1)
    return builder.as_markup()


def admin_log_view_keyboard(log_key: str):
    builder = InlineKeyboardBuilder()
    builder.button(text="💾 Скачать файл", callback_data=f"admin_log_download_{log_key}")
    builder.button(text="🔄 Обновить", callback_data=f"admin_log_view_{log_key}")
    builder.button(text="⬅️ К логам", callback_data="admin_logs")
    builder.adjust(1)
    return builder.as_markup()


MAX_LOG_TAIL_READ_BYTES = 256 * 1024
MAX_LOG_DOWNLOAD_BYTES = 20 * 1024 * 1024


def read_log_tail(path: Path, line_limit: int = 80, char_limit: int = 3600) -> str:
    if not path.exists():
        return "Файл лога пока не создан."

    try:
        file_size = path.stat().st_size
        with path.open("rb") as fh:
            if file_size > MAX_LOG_TAIL_READ_BYTES:
                fh.seek(file_size - MAX_LOG_TAIL_READ_BYTES)
                raw_chunk = fh.read()
                # Discard partial first line after mid-file seek
                nl_pos = raw_chunk.find(b"\n")
                if nl_pos != -1:
                    raw_chunk = raw_chunk[nl_pos + 1:]
            else:
                raw_chunk = fh.read()
        lines = raw_chunk.decode("utf-8", errors="replace").splitlines()
    except Exception as exc:
        return f"Не удалось прочитать лог: {sanitize_secret_values(exc)}"

    tail = "\n".join(lines[-line_limit:]).strip()
    if not tail:
        return "Лог пуст."
    tail = sanitize_secret_values(tail)
    if len(tail) > char_limit:
        tail = tail[-char_limit:]
        tail = "...\n" + tail
    return tail


def normalize_promo_code(code: str | None) -> str:
    """Canonical promo code normalization helper."""
    if not code:
        return ""
    return code.strip().upper()


_active_disclaimer_sends: set[int] = set()


async def check_and_request_ai_disclaimer(
    bot: Bot,
    user_id: int,
    chat_id: int,
    flow_type: str,
    payload: dict | None = None,
) -> bool:
    """
    Guard 1: Checks if user accepted the AI disclaimer.
    If yes, returns True.
    If no, stores pending AI flow and sends disclaimer message with consent keyboard, returns False.
    """
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user and user.ai_disclaimer_accepted_at and (user.ai_disclaimer_version or 0) >= 1:
            return True

        content_row = await session.get(Content, "disclaimer_text")
        disclaimer_text = (
            content_row.text_content
            if content_row and content_row.text_content
            else "<i>Бот не заменяет консультацию специалиста. Если ты в кризисной ситуации, обратись к профессионалу.</i>"
        )
        existing_pending = await session.get(PendingAiFlow, user_id)
        merged_payload = merge_pending_ai_flow_payload(
            existing_pending.flow_type if existing_pending else None,
            existing_pending.payload if existing_pending else None,
            flow_type,
            payload,
        )
        await store_pending_ai_flow(session, user_id, flow_type, merged_payload)

    await bot.send_message(
        chat_id=chat_id,
        text=disclaimer_text,
        reply_markup=kb.ai_disclaimer_consent_keyboard(),
        parse_mode="HTML",
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )
    return False


async def ensure_ai_disclaimer_sent(*args, **kwargs) -> bool:
    """
    Atomically claims the right to show the AI disclaimer via durable DB-backed claim/send/finalize.
    Supports:
      ensure_ai_disclaimer_sent(bot, user_id, [chat_id])
      ensure_ai_disclaimer_sent(session, bot, user_id, [chat_id])
    """
    if len(args) == 4:
        _, bot, user_id, chat_id = args
    elif len(args) == 3:
        if hasattr(args[0], "send_message"):
            bot, user_id, chat_id = args
        elif hasattr(args[0], "execute"):
            _, bot, user_id = args
            chat_id = user_id
        else:
            bot, user_id, chat_id = args
    elif len(args) == 2:
        bot, user_id = args
        chat_id = user_id
    else:
        bot = kwargs.get("bot")
        user_id = kwargs.get("user_id")
        chat_id = kwargs.get("chat_id", user_id)

    now = msk_now()
    disclaimer_text = "<i>Бот не заменяет консультацию специалиста. Если ты в кризисной ситуации, обратись к профессионалу.</i>"

    # 1. Atomic DB claim
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if not user or user.ai_disclaimer_shown:
            return False

        claim = await session.get(AiDisclaimerClaim, user_id)
        if claim:
            if claim.status == "delivered":
                if not user.ai_disclaimer_shown:
                    user.ai_disclaimer_shown = True
                    await session.commit()
                return False
            # Check lease expiry (30s)
            if claim.claimed_at and (now - claim.claimed_at).total_seconds() < 30:
                return False
            # Atomic CAS lease takeover
            res = await session.execute(
                update(AiDisclaimerClaim)
                .where(
                    AiDisclaimerClaim.user_id == user_id,
                    AiDisclaimerClaim.claimed_at == claim.claimed_at,
                    AiDisclaimerClaim.status != "delivered",
                )
                .values(claimed_at=now, status="claimed")
            )
            if res.rowcount == 0:
                return False
            await session.commit()
        else:
            claim = AiDisclaimerClaim(user_id=user_id, status="claimed", claimed_at=now)
            session.add(claim)
            try:
                await session.commit()
            except Exception:
                await session.rollback()
                return False

        content_row = await session.get(Content, "disclaimer_text")
        if content_row and content_row.text_content:
            disclaimer_text = content_row.text_content

    # 2. Attempt delivery
    delivery_ok = False
    try:
        await bot.send_message(
            chat_id=chat_id,
            text=disclaimer_text,
            parse_mode="HTML",
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )
        delivery_ok = True
    except Exception as e:
        logger.error(f"Failed to send AI disclaimer to {chat_id}: {e}")

    # 3. Finalize or release claim
    async with async_session_maker() as session:
        claim = await session.get(AiDisclaimerClaim, user_id)
        user = await session.get(User, user_id)
        if delivery_ok:
            if claim:
                claim.status = "delivered"
                claim.delivered_at = msk_now()
            if user:
                user.ai_disclaimer_shown = True
            await session.commit()
            return True
        else:
            if claim:
                await session.delete(claim)
            await session.commit()
            return False


async def grant_referral_payment_reward(
    session,
    bot: Bot,
    paying_user_id: int,
    amount: float,
    source_payment_key: str,
    *,
    send_notification: bool = True,
) -> dict | None:
    """
    Grants referral reward for successful cash payment of referred user.
    - 1st successful cash payment -> referral_first_pay_percent.
    - Every later unique successful cash payment -> referral_recurring_pay_percent.
    - Zero cash -> no reward.
    - Deduplicated by source_payment_key.
    - When send_notification=False, returns notification payload dict to send AFTER commit.
    """
    if amount <= 0 or not source_payment_key:
        return None

    sub_config = await session.get(SubscriptionConfig, 1)
    if not sub_config or not sub_config.referral_enabled:
        return None

    bind = session.get_bind()
    dialect_name = bind.dialect.name if bind else ""
    if dialect_name != "sqlite":
        paying_user = await session.scalar(
            select(User)
            .where(User.id == paying_user_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    else:
        paying_user = await session.get(User, paying_user_id)
    if not paying_user or not paying_user.referrer_id:
        return None

    # Guard against self-referral abuse
    if paying_user.referrer_id == paying_user_id:
        return None

    referrer = await session.get(User, paying_user.referrer_id)
    if not referrer:
        return None

    # Check deduplication by source_payment_key
    existing_log = await session.scalar(
        select(ReferralPaymentLog).where(ReferralPaymentLog.source_payment_key == source_payment_key)
    )
    if existing_log:
        return None

    prev_cash_count = await session.scalar(
        select(func.count(ReferralPaymentLog.id)).where(
            ReferralPaymentLog.referred_user_id == paying_user_id,
            ReferralPaymentLog.amount > 0,
        )
    ) or 0
    is_first = (prev_cash_count == 0)

    # Atomically claim ReferralPaymentLog first inside a savepoint to guarantee idempotency
    try:
        async with session.begin_nested():
            session.add(ReferralPaymentLog(
                referrer_id=referrer.id,
                referred_user_id=paying_user_id,
                amount=amount,
                source_payment_key=source_payment_key,
            ))
            await session.flush()
    except IntegrityError:
        return None

    reward_mode = getattr(sub_config, "referral_reward_mode", "points")
    points_reward = 0
    bonus_days_reward = 0

    if reward_mode == "points":
        percent = sub_config.referral_first_pay_percent if is_first else sub_config.referral_recurring_pay_percent
        calc_points = int(round(amount * (percent / 100.0)))
        if calc_points > 0:
            from referral_service import grant_payment_points_reward
            granted = await grant_payment_points_reward(
                session,
                referrer_id=referrer.id,
                referred_user_id=paying_user_id,
                payment_key=source_payment_key,
                points=calc_points,
            )
            if granted:
                points_reward = calc_points
    else:
        bonus_days = sub_config.referral_pay_bonus_days
        if sub_config.referral_pay_bonus_first_only and not is_first:
            bonus_days = 0
        if bonus_days > 0:
            from referral_service import grant_payment_bonus_days_reward
            granted = await grant_payment_bonus_days_reward(
                session,
                referrer_id=referrer.id,
                referred_user_id=paying_user_id,
                payment_key=source_payment_key,
                bonus_days=bonus_days,
            )
            if granted:
                bonus_days_reward = bonus_days

    notif_payload = None
    if points_reward > 0:
        notif_payload = {
            "referrer_id": referrer.id,
            "text": f"🎉 Твой реферал оплатил доступ! Тебе начислено <b>{points_reward} баллов</b>.",
        }
    elif bonus_days_reward > 0:
        notif_payload = {
            "referrer_id": referrer.id,
            "text": f"🎉 Твой реферал оплатил доступ! Тебе начислено <b>{bonus_days_reward} бонусных дн.</b>",
        }

    if send_notification and notif_payload and bot is not None:
        from subscription_notifications import automatic_send_allowed
        if await automatic_send_allowed(session, notif_payload["referrer_id"], "referral_payment_reward"):
            try:
                await bot.send_message(
                    notif_payload["referrer_id"],
                    notif_payload["text"],
                    parse_mode="HTML",
                )
            except Exception as exc:
                payments_logger.warning(
                    "Failed to send referral payment reward notification referrer_id=%s error=%s",
                    notif_payload["referrer_id"],
                    sanitize_secret_values(exc),
                )
    return notif_payload


async def get_active_reserved_points(session, user_id: int) -> int:
    now = msk_now()
    stmt = (
        select(func.coalesce(func.sum(PaymentIntent.points_reserved), 0))
        .where(
            PaymentIntent.user_id == user_id,
            PaymentIntent.status.in_(["pending", "authorized"]),
            PaymentIntent.points_reserved > 0,
            or_(
                PaymentIntent.provider == "prodamus",
                PaymentIntent.status == "authorized",
                PaymentIntent.expires_at.is_(None),
                PaymentIntent.expires_at > now,
            ),
        )
    )
    result = await session.scalar(stmt)
    return int(result or 0)


async def get_pending_cancellable_intents(session, user_id: int) -> list[PaymentIntent]:
    """Return unpaid pending Prodamus orders reserving points so the client can always cancel and free them."""
    rows = (
        await session.scalars(
            select(PaymentIntent)
            .where(
                PaymentIntent.user_id == user_id,
                PaymentIntent.status == "pending",
                PaymentIntent.provider == "prodamus",
                PaymentIntent.points_reserved > 0,
            )
            .order_by(PaymentIntent.id.desc())
            .limit(3)
        )
    ).all()
    return list(rows)


def calculate_checkout_price(
    user: User | None,
    plan: SubscriptionPlan,
    available_points: int | None = None,
    points_to_use: int | None = None,
    *,
    spent_one_time_promo_ids: set[int] | None = None,
) -> dict:
    gross = float(plan.price)
    if plan.is_trial:
        discount_percent = 0
        promo_code_id = None
    else:
        user_sub = None
        user_promos = []
        if user:
            from sqlalchemy import inspect
            try:
                insp = inspect(user)
                if "subscription" in insp.dict:
                    user_sub = user.subscription
                if "promo_codes" in insp.dict:
                    user_promos = list(user.promo_codes or [])
            except Exception:
                user_sub = getattr(user, "subscription", None)
                user_promos = list(getattr(user, "promo_codes", []) or [])
        discount_percent, promo_code_id = _calculate_effective_promo(
            user_sub,
            user_promos,
            plan.id,
            spent_one_time_promo_ids=spent_one_time_promo_ids,
        )
    promo_discount_rub = round(gross * (discount_percent / 100.0), 2)
    after_promo = max(0.0, round(gross - promo_discount_rub, 2))

    if available_points is None:
        user_points = user.referral_balance if user and user.referral_balance else 0
    else:
        user_points = max(0, available_points)

    if points_to_use is not None:
        points_reserved = min(user_points, max(0, points_to_use), int(after_promo))
    else:
        points_reserved = min(user_points, int(after_promo))

    final_amount = max(0.0, round(after_promo - points_reserved, 2))
    return {
        "gross_amount": gross,
        "discount_percent": discount_percent,
        "promo_discount_rub": promo_discount_rub,
        "points_reserved": points_reserved,
        "final_amount": final_amount,
        "promo_code_id": promo_code_id,
    }


async def create_payment_intent(
    session,
    user_id: int,
    plan_id: int,
    provider: str,
    points_to_use: int | None = None,
    bot: Bot | None = None,
    notify_user: bool = True,
    *,
    is_admin: bool | None = None,
) -> PaymentIntent:
    # 1. DB-level serialization lock:
    # In SQLite, BEGIN IMMEDIATE serializes write transactions immediately.
    # In PostgreSQL / RDBMS, with_for_update locks the user row for update.
    bind = session.get_bind()
    dialect_name = bind.dialect.name if bind else ""
    if dialect_name == "sqlite":
        for attempt in range(5):
            try:
                await session.execute(text("BEGIN IMMEDIATE"))
                break
            except Exception as e:
                err_msg = str(e).lower()
                if "cannot start a transaction" in err_msg or "in a transaction" in err_msg:
                    # Transaction already opened by a previous SELECT in this session.
                    # Force SQLite to acquire a RESERVED write lock immediately via dummy UPDATE:
                    await session.execute(
                        text("UPDATE users SET referral_balance = referral_balance WHERE id = :uid"),
                        {"uid": user_id},
                    )
                    break
                if "locked" in err_msg or "busy" in err_msg:
                    if attempt < 4:
                        await asyncio.sleep(0.05 * (2 ** attempt))
                        continue
                raise
    else:
        await session.execute(select(User.id).where(User.id == user_id).with_for_update())

    user = await session.get(
        User,
        user_id,
        options=[
            selectinload(User.subscription),
            selectinload(User.promo_codes).selectinload(PromoCode.applicable_plans),
        ]
    )
    plan = await session.get(
        SubscriptionPlan,
        plan_id,
        options=[selectinload(SubscriptionPlan.upgrades_to_plan)],
    )
    if not plan:
        raise ValueError("Plan not found")

    # Enforce trial eligibility STRICTLY under the User row lock so concurrent double-taps
    # or parallel provider checkouts cannot grant the same trial twice!
    if plan.is_trial:
        eff_is_admin = (
            bool(is_admin)
            if is_admin is not None
            else (user_id in OWNER_IDS or bool(user and user.is_admin))
        )
        eligible, ineligible_reason = await check_plan_eligibility(
            session,
            user_id=user_id,
            plan=plan,
            is_admin=eff_is_admin,
        )
        if not eligible:
            await session.rollback()
            raise PlanNotEligibleError(ineligible_reason or "Этот пробный тариф уже использован.")
        existing_open_trial = await session.scalar(
            select(PaymentIntent.id).where(
                PaymentIntent.user_id == user_id,
                PaymentIntent.plan_id == plan.id,
                PaymentIntent.status.in_(["pending", "authorized", "settling"]),
                or_(
                    PaymentIntent.provider == "prodamus",
                    PaymentIntent.status == "authorized",
                    PaymentIntent.expires_at.is_(None),
                    PaymentIntent.expires_at > msk_now(),
                ),
            )
        )
        if existing_open_trial is not None:
            await session.rollback()
            raise PlanNotEligibleError(
                "У тебя уже есть незавершённый заказ на этот пробный тариф. "
                "Оплати его или отмени, прежде чем оформлять новый."
            )

    target_plan = plan.upgrades_to_plan if (plan.is_trial and plan.upgrades_to_plan) else plan
    eff_allow_renewal = (
        bool(plan.allow_auto_renewal and target_plan.allow_auto_renewal)
        if (plan.is_trial and plan.upgrades_to_plan)
        else bool(plan.allow_auto_renewal)
    )

    active_reserved = await get_active_reserved_points(session, user_id)
    user_balance = (user.referral_balance or 0) if user else 0
    available_points = max(0, user_balance - active_reserved)
    spent_promo_ids = await get_spent_full_discount_promo_ids(session, user_id)

    pricing = calculate_checkout_price(
        user,
        plan,
        available_points=available_points,
        points_to_use=points_to_use,
        spent_one_time_promo_ids=spent_promo_ids,
    )
    token = secrets.token_hex(16)
    final_amt = pricing["final_amount"]

    # Guard against concurrent 100%-promo zero-cash intents while the first is settling
    if (
        final_amt <= 0.0
        and pricing.get("promo_code_id")
        and pricing.get("promo_discount_rub", 0.0) >= pricing.get("gross_amount", 0.0) > 0.0
    ):
        existing_open_promo = await session.scalar(
            select(PaymentIntent.id).where(
                PaymentIntent.user_id == user_id,
                PaymentIntent.promo_code_id == pricing["promo_code_id"],
                PaymentIntent.provider == "zero_cash",
                PaymentIntent.status.in_(["pending", "settling", "paid"]),
            )
        )
        if existing_open_promo is not None:
            await session.rollback()
            raise PlanNotEligibleError(
                "Этот промокод со 100% скидкой уже использован или прямо сейчас активируется."
            )

    if final_amt <= 0.0:
        intent_provider = "zero_cash"
        intent_status = "pending"
        paid_at = None
        expires_at = None
    elif provider in ("telegram", "telegram_pay", "tg"):
        intent_provider = "telegram_pay"
        intent_status = "pending"
        paid_at = None
        expires_at = msk_now() + timedelta(minutes=30)
    elif provider in ("prodamus",):
        intent_provider = "prodamus"
        intent_status = "pending"
        paid_at = None
        expires_at = None
    else:
        intent_provider = provider
        intent_status = "pending"
        paid_at = None
        expires_at = msk_now() + timedelta(minutes=30)

    intent = PaymentIntent(
        token=token,
        user_id=user_id,
        plan_id=plan_id,
        promo_code_id=pricing.get("promo_code_id"),
        gross_amount=pricing["gross_amount"],
        promo_discount_rub=pricing["promo_discount_rub"],
        points_reserved=pricing["points_reserved"],
        final_amount=final_amt,
        currency="RUB",
        plan_name_snapshot=plan.name,
        duration_value_snapshot=int(plan.duration_value or 1),
        duration_unit_snapshot=str(plan.duration_unit or "days"),
        is_trial_snapshot=bool(plan.is_trial),
        allow_auto_renewal_snapshot=eff_allow_renewal,
        prodamus_subscription_id_snapshot=(target_plan.prodamus_subscription_id if eff_allow_renewal else None),
        prodamus_autopayments_limit_snapshot=(target_plan.prodamus_autopayments_limit if eff_allow_renewal else None),
        target_plan_id_snapshot=target_plan.id,
        target_plan_name_snapshot=target_plan.name,
        target_plan_price_snapshot=round(float(target_plan.price or 0.0), 2),
        target_duration_value_snapshot=int(target_plan.duration_value or 1),
        target_duration_unit_snapshot=str(target_plan.duration_unit or "days"),
        provider=intent_provider,
        status=intent_status,
        expires_at=expires_at,
        paid_at=paid_at,
    )
    session.add(intent)
    await session.commit()

    if final_amt <= 0.0 and bot:
        settle_res = await settle_payment_intent(
            session, bot, intent, payment_charge_id=f"zero_{intent.token}", notify_user=notify_user
        )
        if not (settle_res and settle_res.get("settled")):
            await session.execute(
                update(PaymentIntent)
                .where(PaymentIntent.id == intent.id, PaymentIntent.status == "pending")
                .values(status="cancelled")
            )
            await session.commit()
        await session.refresh(intent)

    return intent


async def settle_payment_intent(
    session,
    bot: Bot,
    intent: PaymentIntent,
    payment_charge_id: str = "",
    prodamus_subscription_id: int | None = None,
    prodamus_profile_id: int | None = None,
    notify_user: bool = True,
    *,
    telegram_charge_id: str = "",
    provider_next_payment_at: datetime | None = None,
    allow_recovery: bool = False,
    override_paid_amount: float | None = None,
) -> dict:
    if intent.status == "refunded":
        return {"settled": False, "reason": "refunded", "end_date": None}
    if intent.paid_at or intent.status == "paid":
        return {"settled": False, "reason": "already_paid", "end_date": None}
    if intent.status in ("settling", "cancelled", "expired"):
        return {"settled": False, "reason": intent.status, "end_date": None}

    if await is_payment_refunded(
        session,
        provider=intent.provider,
        payment_key=payment_charge_id or None,
        prodamus_order_id=payment_charge_id if intent.provider == "prodamus" else None,
        telegram_charge_id=telegram_charge_id or None,
        provider_charge_id=payment_charge_id or None,
        intent_token=intent.token,
        is_initial_intent=True,
    ):
        return {"settled": False, "reason": "refunded", "end_date": None}

    now = msk_now()
    is_pre_checkout_approved = bool(
        allow_recovery
        or getattr(intent, "pre_checkout_approved_at", None)
        or intent.status == "authorized"
    )
    if intent.expires_at and normalize_msk_naive(intent.expires_at) < now and not is_pre_checkout_approved:
        await session.execute(
            update(PaymentIntent)
            .where(PaymentIntent.id == intent.id, PaymentIntent.status.in_(["pending", "authorized"]))
            .values(status="expired")
        )
        await session.commit()
        intent.status = "expired"
        raise ValueError("Payment intent has expired")

    # Lock User -> UserSubscription FIRST (consistent global lock ordering before PaymentIntent/child rows
    # to prevent AB-BA deadlocks with concurrent refunds and serialize concurrent settlements).
    bind = session.get_bind()
    dialect_name = bind.dialect.name if bind else ""
    if dialect_name == "sqlite":
        await session.execute(
            update(User).where(User.id == intent.user_id).values(referral_balance=User.referral_balance)
        )
        user = await session.scalar(
            select(User).where(User.id == intent.user_id).execution_options(populate_existing=True)
        )
        user_sub = await session.scalar(
            select(UserSubscription)
            .where(UserSubscription.user_id == intent.user_id)
            .execution_options(populate_existing=True)
        )
    else:
        user = await session.scalar(
            select(User)
            .where(User.id == intent.user_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        user_sub = await session.scalar(
            select(UserSubscription)
            .where(UserSubscription.user_id == intent.user_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    # Re-read PaymentIntent & refund tombstones UNDER the User lock!
    fresh_intent = await session.scalar(
        select(PaymentIntent)
        .where(PaymentIntent.id == intent.id)
        .execution_options(populate_existing=True)
    )
    if fresh_intent is None:
        await session.rollback()
        return {"settled": False, "reason": "intent_not_found", "end_date": None}
    intent = fresh_intent

    if intent.status == "refunded" or await is_payment_refunded(
        session,
        provider=intent.provider,
        payment_key=payment_charge_id or None,
        prodamus_order_id=payment_charge_id if intent.provider == "prodamus" else None,
        telegram_charge_id=telegram_charge_id or None,
        provider_charge_id=payment_charge_id or None,
        intent_token=intent.token,
        is_initial_intent=True,
    ):
        await session.rollback()
        return {"settled": False, "reason": "refunded", "end_date": None}

    if intent.paid_at or intent.status == "paid":
        await session.rollback()
        return {"settled": False, "reason": "already_paid", "end_date": None}
    if intent.status in ("settling", "cancelled", "expired"):
        await session.rollback()
        return {"settled": False, "reason": intent.status, "end_date": None}

    # Atomic CAS claim transition: only ONE caller can transition from pending/authorized to settling
    claim_res = await session.execute(
        update(PaymentIntent)
        .where(PaymentIntent.id == intent.id, PaymentIntent.status.in_(["pending", "authorized"]))
        .values(status="settling")
    )
    if claim_res.rowcount == 0:
        await session.rollback()
        return {"settled": False, "reason": "already_claimed", "end_date": None}

    intent.status = "settling"

    plan = await session.get(SubscriptionPlan, intent.plan_id) if intent.plan_id else None
    if not user:
        await session.rollback()
        return {"settled": False, "reason": "user_not_found", "end_date": None}

    # Use snapshotted invoice terms so editing/disabling/deleting a plan after checkout
    # never changes or breaks an already-paid invoice!
    effective_plan_name = (
        getattr(intent, "plan_name_snapshot", None)
        or (plan.name if plan else f"Тариф #{intent.plan_id or ''}")
    )
    effective_duration_value = int(
        getattr(intent, "duration_value_snapshot", None)
        or (plan.duration_value if plan else 0)
        or 30
    )
    effective_duration_unit = (
        getattr(intent, "duration_unit_snapshot", None)
        or (plan.duration_unit if plan else "days")
        or "days"
    )
    effective_is_trial = (
        bool(intent.is_trial_snapshot)
        if getattr(intent, "is_trial_snapshot", None) is not None
        else bool(plan.is_trial if plan else False)
    )
    effective_allow_renewal = (
        bool(intent.allow_auto_renewal_snapshot)
        if getattr(intent, "allow_auto_renewal_snapshot", None) is not None
        else bool(plan.allow_auto_renewal if plan else False)
    )
    if not plan and getattr(intent, "duration_value_snapshot", None) is None:
        await session.rollback()
        return {"settled": False, "reason": "plan_not_found", "end_date": None}

    # Re-verify trial eligibility strictly under the User lock (blocks parallel paid/free trial grants)
    if effective_is_trial and not allow_recovery:
        trial_probe_plan = plan or SimpleNamespace(
            id=intent.plan_id,
            is_active=True,
            admin_only=False,
            is_trial=True,
            trial_cooldown_days=0,
        )
        eligible_now, _ = await check_plan_eligibility(
            session,
            user_id=user.id,
            plan=trial_probe_plan,
            is_admin=(user.id in OWNER_IDS or bool(user.is_admin)),
            now=now,
        )
        if not eligible_now:
            await session.rollback()
            return {"settled": False, "reason": "trial_ineligible", "end_date": None}

    # Prevent infinite stacking of a 100%-discount promo code (at most one zero-cash redemption per user)
    if (
        intent.provider == "zero_cash"
        and intent.promo_code_id is not None
        and not (intent.points_reserved and intent.points_reserved > 0)
        and not allow_recovery
    ):
        promo_obj = await session.get(PromoCode, intent.promo_code_id)
        if promo_obj is not None and int(promo_obj.discount_percent or 0) >= 100:
            if not promo_obj.is_active:
                await session.rollback()
                return {"settled": False, "reason": "promo_inactive", "end_date": None}
            already_redeemed = await session.scalar(
                select(PaymentIntent.id).where(
                    PaymentIntent.user_id == user.id,
                    PaymentIntent.promo_code_id == intent.promo_code_id,
                    PaymentIntent.status == "paid",
                    PaymentIntent.id != intent.id,
                )
            )
            if already_redeemed is not None:
                await session.rollback()
                return {"settled": False, "reason": "promo_already_used", "end_date": None}

    effective_paid_amount = round(
        float(override_paid_amount if override_paid_amount is not None else (intent.final_amount or 0.0)),
        2,
    )
    amount_minor = int(round(effective_paid_amount * 100))

    existing_end = normalize_msk_naive(user_sub.end_date) if (user_sub and user_sub.end_date) else None
    grant_start = existing_end if (existing_end and existing_end > now) else now
    calculated_end = _extend_subscription_end_date(
        existing_end,
        now,
        effective_duration_value,
        effective_duration_unit,
    )
    next_pay_naive = normalize_msk_naive(provider_next_payment_at) if provider_next_payment_at else None
    if next_pay_naive and next_pay_naive > now:
        end_date = next_pay_naive if (existing_end is None or next_pay_naive > existing_end) else calculated_end
    else:
        end_date = calculated_end

    if intent.provider in ("telegram_pay", "telegram", "tg"):
        provider_name = "TelegramPay"
    elif intent.provider == "prodamus":
        provider_name = "Prodamus"
    else:
        provider_name = "Points"

    # CRITICAL ATOMICITY: claim unique Transaction & SubscriptionGrant BEFORE ANY balance/access/referral mutations!
    # On IntegrityError (duplicate payment), roll back the ENTIRE transaction cleanly — NEVER swallow and commit!
    tx_payment_key = f"pi:{intent.token}"
    grant_payment_key = (
        canonical_payment_key(
            intent.provider,
            external_id=payment_charge_id or None,
            telegram_charge_id=telegram_charge_id or None,
            provider_charge_id=payment_charge_id or None,
            intent_token=intent.token,
        )
        or tx_payment_key
    )
    try:
        async with session.begin_nested():
            session.add(Transaction(
                user_id=user.id,
                amount=amount_minor,
                amount_unit="minor",
                currency=intent.currency or "RUB",
                provider=payment_charge_id or provider_name,
                payment_source=intent.provider,
                payment_key=tx_payment_key,
                telegram_payment_charge_id=telegram_charge_id or None,
                provider_payment_charge_id=payment_charge_id or None,
                status="success",
            ))
            await session.flush()
    except IntegrityError:
        await session.rollback()
        return {"settled": False, "reason": "duplicate_payment", "end_date": None}

    grant_ok = await record_subscription_grant(
        session,
        user_id=user.id,
        plan_id=plan.id if plan else intent.plan_id,
        payment_key=grant_payment_key,
        provider=intent.provider,
        granted_start_at=grant_start,
        granted_end_at=end_date,
        amount=effective_paid_amount,
        currency=intent.currency or "RUB",
        prodamus_order_id=payment_charge_id if (intent.provider == "prodamus" and payment_charge_id) else None,
        merchant_order_num=f"pi_{intent.token}",
        intent_token=intent.token,
        created_at=now,
    )
    if not grant_ok:
        await session.rollback()
        return {"settled": False, "reason": "duplicate_payment", "end_date": None}

    # Strict atomic SQL deduction of reserved points:
    # NEVER silently clamp under normal settlement (prevents double-spending points!);
    # only clamp on explicit admin-approved recovery (`allow_recovery=True`).
    if intent.points_reserved and intent.points_reserved > 0:
        pts = int(intent.points_reserved)
        if allow_recovery:
            await session.execute(
                update(User)
                .where(User.id == user.id)
                .values(
                    referral_balance=case(
                        (func.coalesce(User.referral_balance, 0) >= pts, func.coalesce(User.referral_balance, 0) - pts),
                        else_=0,
                    )
                )
            )
        else:
            deduct_res = await session.execute(
                update(User)
                .where(
                    User.id == user.id,
                    func.coalesce(User.referral_balance, 0) >= pts,
                )
                .values(referral_balance=func.coalesce(User.referral_balance, 0) - pts)
            )
            if deduct_res.rowcount == 0:
                await session.rollback()
                return {"settled": False, "reason": "insufficient_points", "end_date": None}
        await session.refresh(user, ["referral_balance"])

    if effective_is_trial:
        session.add(TrialUsageHistory(user_id=user.id, plan_id=intent.plan_id, used_at=now))

    if provider_name == "Prodamus":
        sub_id = prodamus_subscription_id if effective_allow_renewal else None
        prof_id = prodamus_profile_id or (getattr(user_sub, "prodamus_profile_id", None) if user_sub else None)
        effective_auto_renewal = bool(sub_id and effective_allow_renewal)
    else:
        # Telegram Pay and Points have no automated recurring billing engine
        sub_id = getattr(user_sub, "prodamus_subscription_id", None) if user_sub else None
        prof_id = getattr(user_sub, "prodamus_profile_id", None) if user_sub else None
        effective_auto_renewal = False

    if user_sub:
        if plan is not None:
            user_sub.plan_id = plan.id
        user_sub.start_date = user_sub.start_date if (existing_end and existing_end > now) else now
        user_sub.end_date = end_date
        user_sub.auto_renewal = effective_auto_renewal
        user_sub.payment_provider = provider_name
        user_sub.payment_attempt_count = 0
        user_sub.last_payment_attempt = None
        if provider_name == "Prodamus":
            user_sub.prodamus_subscription_id = sub_id
            if prof_id:
                user_sub.prodamus_profile_id = prof_id
    else:
        session.add(UserSubscription(
            user_id=user.id,
            plan_id=plan.id if plan else None,
            start_date=now,
            end_date=end_date,
            auto_renewal=effective_auto_renewal,
            payment_provider=provider_name,
            payment_attempt_count=0,
            discount_percent=0,
            prodamus_subscription_id=sub_id if provider_name == "Prodamus" else None,
            prodamus_profile_id=prof_id if provider_name == "Prodamus" else None,
        ))

    user.subscription_end = end_date

    ref_notif = await grant_referral_payment_reward(
        session,
        bot,
        paying_user_id=user.id,
        amount=effective_paid_amount,
        source_payment_key=f"pi_{intent.token}_{payment_charge_id}",
        send_notification=False,
    )

    intent.status = "paid"
    intent.paid_at = now
    if not intent.provider_payment_id and payment_charge_id:
        intent.provider_payment_id = payment_charge_id
    if not getattr(intent, "telegram_payment_charge_id", None) and telegram_charge_id:
        intent.telegram_payment_charge_id = telegram_charge_id

    await session.execute(
        update(PaymentIntent)
        .where(PaymentIntent.id == intent.id)
        .values(
            status="paid",
            paid_at=now,
            provider_payment_id=intent.provider_payment_id,
            telegram_payment_charge_id=getattr(intent, "telegram_payment_charge_id", None),
        )
    )

    # Commit ALL financial mutations BEFORE sending any Telegram notifications
    await session.commit()

    if notify_user and bot is not None:
        try:
            await bot.send_message(
                user.id,
                f"✅ Доступ к образовательной программе по тарифу «{effective_plan_name}» успешно оформлен!\n"
                f"Действует до: {format_msk(end_date, '%d.%m.%Y %H:%M')} МСК."
            )
        except Exception:
            pass

    if ref_notif and bot is not None:
        try:
            await bot.send_message(
                ref_notif["referrer_id"],
                ref_notif["text"],
                parse_mode="HTML",
            )
        except Exception:
            pass

    sub_config = await session.get(SubscriptionConfig, 1)
    if sub_config and sub_config.notifications_enabled and bot is not None:
        admin_ids = await get_all_admin_ids()
        for admin_id in set(admin_ids):
            try:
                await bot.send_message(
                    admin_id,
                    f"🔔 Новый платеж ({provider_name})!\n\n"
                    f"Пользователь: {user.id}\n"
                    f"Тариф программы: {effective_plan_name}\n"
                    f"Сумма: {effective_paid_amount:.2f} руб."
                )
            except Exception:
                pass

    return {"settled": True, "reason": "ok", "end_date": end_date}


def _extend_subscription_end_date(base_end: datetime | None, now: datetime, duration_value: int, duration_unit: str) -> datetime:
    base = base_end if base_end and base_end > now else now
    if duration_unit == "months":
        return base + relativedelta(months=duration_value)
    return base + timedelta(days=duration_value)


def _calculate_effective_discount(
    user_sub: UserSubscription | None,
    user_promos: list[PromoCode],
    plan_id: int | None,
    *,
    spent_one_time_promo_ids: set[int] | None = None,
) -> int:
    discount_percent, _ = _calculate_effective_promo(
        user_sub,
        user_promos,
        plan_id,
        spent_one_time_promo_ids=spent_one_time_promo_ids,
    )
    return discount_percent


def _calculate_effective_promo(
    user_sub: UserSubscription | None,
    user_promos: list[PromoCode],
    plan_id: int | None,
    *,
    spent_one_time_promo_ids: set[int] | None = None,
) -> tuple[int, int | None]:
    return get_effective_promo_discount(
        user_sub,
        user_promos,
        plan_id,
        spent_one_time_promo_ids=spent_one_time_promo_ids,
    )


async def _ensure_subscription_config(session):
    config = await session.get(SubscriptionConfig, 1)
    if not config:
        config = SubscriptionConfig(id=1)
        session.add(config)
        await session.flush()
    return config


async def _sync_legacy_subscription_end(session, user_id: int):
    user = await session.get(User, user_id)
    user_sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
    if user:
        user.subscription_end = user_sub.end_date if user_sub else None


def _duration_text(plan: SubscriptionPlan) -> str:
    return f"{plan.duration_value} {'мес.' if plan.duration_unit == 'months' else 'дн.'}"


def _format_user_ref(user: User | None, user_id: int) -> str:
    if not user:
        return f"[id=<code>{user_id}</code>]"
    user_ref = f"{user.first_name or ''}"
    if user.username:
        user_ref += f" (@{user.username})"
    user_ref += f" [id=<code>{user_id}</code>]"
    return user_ref


def _sort_nested_payload(data):
    return sort_prodamus_recursive(data)


def _stringify_prodamus_payload(data):
    return stringify_prodamus_value(data)


def _prodamus_signature_payload(payload: dict) -> str:
    return build_prodamus_signature_payload(payload)


def _build_prodamus_signature(payload: dict, secret_key: str) -> str:
    return create_prodamus_signature(payload, secret_key)


def _flatten_prodamus_query(prefix: str, value):
    return flatten_prodamus_form(value, prefix)


def _prodamus_api_base(form_url: str) -> str:
    parsed = urlparse(form_url)
    if not parsed.scheme or not parsed.netloc:
        return ""
    return f"{parsed.scheme}://{parsed.netloc}/"


async def _call_prodamus_set_activity(
        config: SubscriptionConfig,
        *,
        subscription_id: int,
        active_user: int | None = None,
        active_manager: int | None = None,
        profile_id: int | None,
        tg_user_id: int | None,
) -> tuple[bool, str]:
    """Call Prodamus official REST endpoint POST /rest/setActivity/ (form-urlencoded)."""
    if not config.prodamus_url or not config.prodamus_secret_key:
        return False, "Prodamus не настроен."

    api_base = _prodamus_api_base(config.prodamus_url)
    if not api_base:
        return False, "Некорректный URL Prodamus."

    payload: dict[str, str | int] = {
        "subscription": str(subscription_id),
    }
    # Per official Prodamus docs, active_user and active_manager are mutually exclusive:
    # - Subscriber deactivation uses active_user=0 ONLY.
    # - Manager deactivation/activation uses active_manager=0 or active_manager=1 ONLY.
    if active_user == 0:
        payload["active_user"] = "0"
    elif active_manager in (0, 1):
        payload["active_manager"] = str(active_manager)
    elif active_user is not None:
        return False, "В Prodamus пользователь может только отключить автосписание (active_user=0)."
    else:
        return False, "Не указан параметр активности подписки Prodamus."

    if profile_id:
        payload["profile"] = str(profile_id)
    elif tg_user_id:
        payload["tg_user_id"] = str(tg_user_id)
    else:
        return False, "Не найден идентификатор профиля клиента в Prodamus."

    payload["signature"] = _build_prodamus_signature(payload, config.prodamus_secret_key)
    endpoint = f"{api_base}rest/setActivity/"
    form_body = urlencode(flatten_prodamus_form(payload))

    try:
        async with ClientSession() as http:
            async with http.post(
                endpoint,
                data=form_body,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                timeout=20,
            ) as response:
                response_text = (await response.text()).strip()
                if response.status >= 400:
                    return False, f"HTTP {response.status}: {response_text[:200]}"
                if response_text.lower() == "success":
                    return True, "success"
                try:
                    response_json = json.loads(response_text)
                except json.JSONDecodeError:
                    # Per official Prodamus docs, success body is strictly "success" (or JSON ok/success);
                    # any other plain text (e.g. "subscription X completed, data modification is prohibited") is an error!
                    return False, response_text[:200] or "Неожиданный ответ от Prodamus"
    except Exception as exc:
        return False, str(exc)

    if isinstance(response_json, dict):
        if response_json.get("status") in {"ok", "success", True}:
            return True, "ok"
        if response_json.get("success") is True:
            return True, "ok"
        error_text = response_json.get("message") or response_json.get("error") or json.dumps(response_json, ensure_ascii=False)
        return False, error_text[:200]

    return True, str(response_json)[:200]


async def _show_admin_edit_plan_menu(bot: Bot, chat_id: int, message_id: int, plan_id: int):
    async with async_session_maker() as session:
        plan = await session.get(
            SubscriptionPlan,
            plan_id,
            options=[selectinload(SubscriptionPlan.upgrades_to_plan)]
        )
        if not plan:
            await bot.edit_message_text("Тариф не найден.", chat_id=chat_id, message_id=message_id)
            return

        upgrade_name = plan.upgrades_to_plan.name if plan.upgrades_to_plan else "не назначен"
        text = (
            f"🎫 <b>{html.escape(plan.name)}</b>\n\n"
            f"💰 Цена: {plan.price:.2f} руб.\n"
            f"⏳ Длительность: {_duration_text(plan)}\n"
            f"📝 Описание: {html.escape(plan.description or 'не задано')}\n"
            f"Статус: {'✅ Активен' if plan.is_active else '❌ Неактивен'}\n"
            f"Пробный: {'да' if plan.is_trial else 'нет'}\n"
            f"Автопродление: {'вкл' if plan.allow_auto_renewal else 'выкл'}\n"
            f"Только для админов: {'да' if plan.admin_only else 'нет'}\n"
            f"Код подписки в Prodamus: {plan.prodamus_subscription_id or 'не задан'}\n"
            f"Лимит автосписаний: {plan.prodamus_autopayments_limit or 'по умолчанию Prodamus'}"
        )
        if plan.is_trial:
            text += (
                f"\nПереход на тариф: {html.escape(upgrade_name)}"
                f"\nПовторный пробный период: через {plan.trial_cooldown_days} дн."
            )

        target_plan = plan.upgrades_to_plan if (plan.is_trial and plan.upgrades_to_plan) else plan
        if target_plan.allow_auto_renewal and not target_plan.prodamus_subscription_id:
            text += (
                "\n\n⚠️ <b>Внимание:</b> включено автопродление, но не задан «Код подписки в Prodamus». "
                "Оплата этого тарифа через Prodamus будет отклонена, пока не задать код или не отключить автопродление."
            )
        text += (
            "\n\nℹ️ <i>Изменение цены или длительности влияет только на новые заказы — "
            "уже выставленные счета сохраняют зафиксированные условия.</i>"
        )

        await bot.edit_message_text(
            text,
            chat_id=chat_id,
            message_id=message_id,
            reply_markup=kb.admin_plan_edit_keyboard(
                plan.id,
                plan.is_active,
                is_trial=plan.is_trial,
                allow_auto_renewal=plan.allow_auto_renewal,
                admin_only=plan.admin_only,
            ),
            parse_mode="HTML",
        )


async def _show_admin_edit_promo_menu(bot: Bot, chat_id: int, message_id: int, promo_id: int):
    async with async_session_maker() as session:
        promo = await session.get(PromoCode, promo_id, options=[selectinload(PromoCode.applicable_plans)])
        if not promo:
            await bot.edit_message_text("Промокод не найден.", chat_id=chat_id, message_id=message_id)
            return

        applies_to_text = "✅ Все тарифы" if promo.applies_to_all_plans else f"Только {len(promo.applicable_plans)} тарифов"
        text = (
            f"🎁 <b>{html.escape(promo.code)}</b>\n\n"
            f"Скидка: {promo.discount_percent}%\n"
            f"Бесплатные дни: {promo.free_days}\n"
            f"Использовано: {promo.times_used}/{promo.max_uses}\n"
            f"Применяется к: {applies_to_text}\n"
            f"Статус: {'✅ Активен' if promo.is_active else '❌ Неактивен'}\n\n"
            f"ℹ️ <i>Деактивация отключает скидку для новых заказов. Уже созданные счета сохраняют прежнюю сумму.</i>"
        )
        await bot.edit_message_text(
            text,
            chat_id=chat_id,
            message_id=message_id,
            reply_markup=kb.admin_edit_promo_keyboard(promo.id, promo.is_active),
            parse_mode="HTML",
        )


async def _show_assign_promo_to_plan_menu(bot: Bot, chat_id: int, message_id: int, promo_id: int, page: int = 0):
    page_size = 10
    async with async_session_maker() as session:
        promo = await session.get(PromoCode, promo_id, options=[selectinload(PromoCode.applicable_plans)])
        if not promo:
            await bot.edit_message_text("Промокод не найден.", chat_id=chat_id, message_id=message_id)
            return

        assigned_plan_ids = {plan.id for plan in promo.applicable_plans}
        total_plans = await session.scalar(select(func.count(SubscriptionPlan.id))) or 0
        total_pages = max(1, math.ceil(total_plans / page_size)) if total_plans else 1
        page = max(0, min(page, total_pages - 1))
        all_plans = (
            await session.execute(
                select(SubscriptionPlan)
                .order_by(SubscriptionPlan.name)
                .offset(page * page_size)
                .limit(page_size)
            )
        ).scalars().all()

    text = f"📎 Привязка тарифов к промокоду «{html.escape(promo.code)}» (стр. {page + 1}/{total_pages})"
    if not promo.applies_to_all_plans:
        text += "\n\nНажмите на тариф, чтобы применить или убрать промокод."

    await bot.edit_message_text(
        text,
        chat_id=chat_id,
        message_id=message_id,
        reply_markup=kb.assign_promo_to_plan_keyboard(
            promo_id, all_plans, assigned_plan_ids, promo.applies_to_all_plans, page, total_pages
        ),
        parse_mode="HTML",
    )


async def _send_subscription_info(user_id: int, chat_id: int, bot: Bot):
    async with async_session_maker() as session:
        user_sub = await session.scalar(
            select(UserSubscription)
            .options(selectinload(UserSubscription.plan).selectinload(SubscriptionPlan.upgrades_to_plan))
            .where(UserSubscription.user_id == user_id)
        )
        user = await session.get(
            User,
            user_id,
            options=[selectinload(User.promo_codes).selectinload(PromoCode.applicable_plans)]
        )
        user_promos = user.promo_codes if user else []
        config = await _ensure_subscription_config(session)
        subscription_content = await session.get(
            Content,
            "subscription_info",
            options=[selectinload(Content.media)],
        )
        subscription_media = subscription_content.media if subscription_content and subscription_content.media else None
        referral_info = None
        if config.referral_enabled:
            referral_info = {
                "enabled": True,
                "sub_btn_name": "🤝 Бонус за приглашение",
            }

        reserved_points = await get_active_reserved_points(session, user_id)
        spent_promo_ids = await get_spent_full_discount_promo_ids(session, user_id)
        pending_cancel_intents = await get_pending_cancellable_intents(session, user_id)

    sub_info = None
    text = ""
    now = msk_now()

    if not config.subscriptions_enabled:
        text = "Система доступа к образовательной программе сейчас выключена. Доступ открыт без оплаты."
    elif user_sub and normalize_msk_naive(user_sub.end_date) > now and user_sub.plan_id is not None:
        end_date_str = format_msk(user_sub.end_date, "%d.%m.%Y %H:%M")
        plan = user_sub.plan
        plan_name_with_duration = "Неизвестный тариф"
        if plan:
            duration_unit_text = "дн." if plan.duration_unit == 'days' else "мес."
            plan_name_with_duration = f"{html.escape(plan.name or '')} ({plan.duration_value} {duration_unit_text})"

        is_prodamus_recurring = bool(
            user_sub.payment_provider == "Prodamus" and user_sub.prodamus_subscription_id
        )
        can_manage_renewal = bool(
            user_sub.auto_renewal
            or (is_prodamus_recurring and getattr(plan, "allow_auto_renewal", False))
        )
        renewal_line = ""
        if can_manage_renewal:
            renewal_line = f"\n<b>Автопродление:</b> {'✅ Включено' if user_sub.auto_renewal else '❌ Выключено'}"
        text = (
            f"<b>⭐️ Доступ к образовательной программе активен</b>\n\n"
            f"<b>Тариф программы:</b> {plan_name_with_duration}\n"
            f"<b>Действует до:</b> {end_date_str} МСК"
            f"{renewal_line}"
        )

        plan_to_charge = None
        price_line = ""
        target_plan_allows_renewal = False
        if plan and plan.is_trial and plan.upgrades_to_plan:
            plan_to_charge = plan.upgrades_to_plan
            target_plan_allows_renewal = getattr(plan_to_charge, 'allow_auto_renewal', True)
        elif plan and not plan.is_trial:
            plan_to_charge = plan
            target_plan_allows_renewal = getattr(plan_to_charge, 'allow_auto_renewal', True)

        if plan_to_charge:
            plan_discount_percent = _calculate_effective_discount(
                user_sub,
                list(user_promos or []),
                plan_to_charge.id,
                spent_one_time_promo_ids=spent_promo_ids,
            )
            if plan_discount_percent > 0 and not (is_prodamus_recurring and user_sub.auto_renewal):
                text += f"\n<b>Твоя скидка на новую оплату:</b> {plan_discount_percent}%"

            if is_prodamus_recurring and user_sub.auto_renewal:
                final_price_to_charge = plan_to_charge.price
            else:
                final_price_to_charge = plan_to_charge.price * (1 - plan_discount_percent / 100)
            if plan and plan.is_trial:
                up_duration_unit = "дн" if plan_to_charge.duration_unit == 'days' else "мес"
                price_line = "\n<b>Стоимость основного тарифа"
                if plan_discount_percent > 0 and not (is_prodamus_recurring and user_sub.auto_renewal):
                    price_line += " (со скидкой)"
                price_line += f":</b> {final_price_to_charge:.2f} руб за {plan_to_charge.duration_value} {up_duration_unit}"
                if target_plan_allows_renewal:
                    price_line += " (спишется при включенном автопродлении)"
                else:
                    price_line += " (оформляется вручную после окончания пробного периода)"
            else:
                price_line = "\n<b>Стоимость"
                if plan_discount_percent > 0 and not (is_prodamus_recurring and user_sub.auto_renewal):
                    price_line += " (со скидкой)"
                price_line += f":</b> {final_price_to_charge:.2f} руб."
            text += price_line

        if reserved_points > 0:
            text += f"\n\n⏳ В неоплаченном заказе зарезервировано <b>{reserved_points}</b> реф. баллов."

        sub_info = {
            'auto_renewal': user_sub.auto_renewal,
            'is_trial': plan.is_trial if plan else False,
            'allow_auto_renewal': can_manage_renewal,
        }
    elif user_sub and normalize_msk_naive(user_sub.end_date) > now and user_sub.plan_id is None and user_sub.payment_provider in ['Trial Promo', 'Trial Welcome']:
        remaining_time = normalize_msk_naive(user_sub.end_date) - now
        remaining_seconds = remaining_time.total_seconds()
        remaining_days_display = 0 if remaining_seconds <= 0 else int((remaining_seconds + 86399) // 86400)
        remaining_hours = max(0, int(remaining_time.total_seconds() / 3600))

        content_obj = subscription_content
        base_text = content_obj.text_content if content_obj and content_obj.text_content else (
            "У тебя нет активного доступа ко всем функциям.\n\nОформи доступ, чтобы пользоваться всеми возможностями бота!"
        )

        extra = []
        if remaining_days_display > 1:
            extra.append(f"Доступные бонусные дни: {remaining_days_display}")
        elif remaining_days_display == 1:
            if remaining_hours > 0:
                extra.append(f"Доступные бонусные часы: ~{remaining_hours}")
            else:
                extra.append("Бонусный доступ скоро закончится.")
        elif remaining_days_display == 0:
            extra.append("Бонусный доступ скоро закончится.")

        active_trial_discount = _calculate_effective_discount(
            user_sub,
            list(user_promos or []),
            None,
            spent_one_time_promo_ids=spent_promo_ids,
        )
        if active_trial_discount > 0:
            extra.append(f"🔥 У тебя есть скидка <b>{active_trial_discount}%</b> на оформление доступа, которая сгорит, если не оформить тариф до окончания бонусных дней!")
        if reserved_points > 0:
            extra.append(f"⏳ В неоплаченном заказе зарезервировано <b>{reserved_points}</b> реф. баллов.")

        if extra:
            text = f"{base_text}\n\n" + "\n".join(extra)
        else:
            text = base_text
    else:
        content_obj = subscription_content
        base_text = content_obj.text_content if content_obj and content_obj.text_content else (
            "У тебя нет активного доступа ко всем функциям.\n\nОформи доступ, чтобы пользоваться всеми возможностями бота!"
        )
        discount_percent = _calculate_effective_discount(
            user_sub,
            list(user_promos or []),
            None,
            spent_one_time_promo_ids=spent_promo_ids,
        )
        if discount_percent > 0:
            text = f"{base_text}\n\nДоступная скидка: <b>{discount_percent}%</b> (применяется к подходящим тарифам при оплате)"
        else:
            text = base_text
        if reserved_points > 0:
            text += f"\n\n⏳ В неоплаченном заказе зарезервировано <b>{reserved_points}</b> реф. баллов."

    reply_markup = await kb.configured_subscription_info_keyboard(sub_info, referral_info=referral_info)
    if pending_cancel_intents:
        extra_rows = [
            [
                InlineKeyboardButton(
                    text=f"❌ Отменить неоплаченный заказ (вернуть {int(it.points_reserved or 0)} баллов)",
                    callback_data=f"cancel_payment_intent_{it.token}",
                )
            ]
            for it in pending_cancel_intents
        ]
        reply_markup = InlineKeyboardMarkup(inline_keyboard=list(reply_markup.inline_keyboard) + extra_rows)
    if subscription_media and len(text) <= 1024:
        media = subscription_media[0]
        if media.file_type == "photo":
            await bot.send_photo(chat_id, media.file_id, caption=text, parse_mode="HTML", reply_markup=reply_markup)
            return
        if media.file_type == "video":
            await bot.send_video(chat_id, media.file_id, caption=text, parse_mode="HTML", reply_markup=reply_markup)
            return
    if subscription_media:
        media = subscription_media[0]
        if media.file_type == "photo":
            await bot.send_photo(chat_id, media.file_id)
        elif media.file_type == "video":
            await bot.send_video(chat_id, media.file_id)
    await bot.send_message(chat_id, text, reply_markup=reply_markup, parse_mode="HTML")


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext, command: Command = None):
    await state.clear()

    referrer_id = None
    start_action = None

    if command and command.args:
        start_action, start_value = parse_start_action(command.args)
        try:
            if start_action == "referral":
                candidate_id = int(start_value)
                if candidate_id != message.from_user.id:
                    referrer_id = candidate_id
        except:
            pass

    # 1. Атомарная регистрация реферала и приветственный бонус
    is_new_referral = False
    welcome_bonus_applied = False
    should_show_welcome = False
    async with async_session_maker() as session:
        if referrer_id:
            ref_user = await session.get(User, referrer_id)
            if not ref_user:
                referrer_id = None

        user = await session.get(User, message.from_user.id)
        if not user:
            try:
                user = User(
                    id=message.from_user.id,
                    username=message.from_user.username,
                    first_name=message.from_user.first_name,
                    is_admin=(message.from_user.id in OWNER_IDS),
                    referrer_id=referrer_id,
                    welcome_shown_at=msk_now(),
                )
                session.add(user)
                should_show_welcome = True
                if referrer_id:
                    is_new_referral = True
                sub_config = await _ensure_subscription_config(session)
                payment_config = await session.get(PaymentConfig, 1)
                if (sub_config.subscriptions_enabled and sub_config.welcome_bonus_days > 0
                        and payment_config and payment_config.mode == "subscription"):
                    bonus_end = msk_now() + timedelta(days=sub_config.welcome_bonus_days)
                    session.add(UserSubscription(
                        user_id=message.from_user.id,
                        plan_id=None,
                        start_date=msk_now(),
                        end_date=bonus_end,
                        auto_renewal=False,
                        payment_provider="Trial Welcome",
                        payment_attempt_count=0,
                        discount_percent=0,
                    ))
                    user.subscription_end = bonus_end
                    welcome_bonus_applied = True
                await session.flush()
            except IntegrityError:
                await session.rollback()
                user = await session.get(User, message.from_user.id)
                welcome_bonus_applied = False
                should_show_welcome = False
                is_new_referral = False
        else:
            if user.is_blocked:
                if hasattr(message, "answer"):
                    await message.answer("⛔️ Ты заблокирован(а) администратором.")
                elif getattr(message, "bot", None):
                    cid = getattr(getattr(message, "chat", None), "id", message.from_user.id)
                    await message.bot.send_message(cid, "⛔️ Ты заблокирован(а) администратором.")
                return
            user.username = getattr(message.from_user, "username", None)
            user.first_name = getattr(message.from_user, "first_name", None)
            welcome_shown_at = await _read_welcome_shown_at(session, user)
            if welcome_shown_at is None:
                user.welcome_shown_at = msk_now()
                should_show_welcome = True
            if referrer_id and not user.referrer_id and referrer_id != user.id:
                # Atomic CAS update
                res = await session.execute(
                    update(User)
                    .where(User.id == user.id, User.referrer_id == None)
                    .values(referrer_id=referrer_id)
                )
                if res.rowcount > 0:
                    is_new_referral = True
                    user.referrer_id = referrer_id

        if is_new_referral and referrer_id:
            sub_conf = await session.get(SubscriptionConfig, 1)
            ref_conf = await session.get(ReferralConfig, 1)
            if sub_conf and sub_conf.referral_enabled and ref_conf and ref_conf.points_per_invite > 0:
                from referral_service import grant_registration_reward
                reward_granted = await grant_registration_reward(
                    session,
                    referrer_id=referrer_id,
                    referred_user_id=message.from_user.id,
                    points=ref_conf.points_per_invite,
                )
                if reward_granted:
                    from subscription_notifications import automatic_send_allowed
                    if await automatic_send_allowed(session, referrer_id, "referral_registration_reward"):
                        try:
                            await message.bot.send_message(
                                referrer_id,
                                f"🎉 По твоей ссылке присоединился: {message.from_user.first_name or 'Новый пользователь'}! Тебе начислено {ref_conf.points_per_invite} баллов."
                            )
                        except Exception as exc:
                            logger.warning(
                                "Failed to send referral registration notification referrer_id=%s error=%s",
                                referrer_id,
                                sanitize_secret_values(exc),
                            )

        user.last_activity_at = msk_now()
        await session.commit()

    # 2. Отправка welcome_msg только при первом запуске
    chat_id = getattr(getattr(message, "chat", None), "id", message.from_user.id)
    if should_show_welcome:
        await send_canonical_welcome_message(message, bot=message.bot)

    if welcome_bonus_applied:
        bonus_msg = (
            "🎁 <b>Тебе начислен приветственный бонус!</b>\n"
            "Активирован бонусный доступ. Подробности доступны в разделе подписки."
        )
        if hasattr(message, "answer") and callable(message.answer):
            await message.answer(bonus_msg, parse_mode="HTML")
        elif hasattr(message, "bot") and hasattr(message.bot, "send_message") and callable(message.bot.send_message):
            await message.bot.send_message(chat_id, bonus_msg, parse_mode="HTML")

    # 3. Опрос профиля (имя/пол)
    target_action = "funnel_intro" if start_action == "funnel" else "main_menu"
    from funnel import maybe_ask_profile, get_or_create_funnel_state, get_resume_mode, show_resume_menu, continue_active_funnel
    if await maybe_ask_profile(message, state, target_action):
        return

    # 4. Если профиль уже заполнен:
    if start_action == "funnel":
        await start_funnel_intro(message, bot=message.bot)
        return

    await send_main_menu(message, bot=message.bot, include_media=not should_show_welcome)


@router.message(Command("menu"))
async def cmd_menu(message: Message, bot: Bot = None, state: FSMContext = None):
    if state:
        await state.clear()
    user_id = getattr(getattr(message, "from_user", None), "id", None)
    should_show_welcome = False
    if user_id:
        async with async_session_maker() as session:
            user = await session.get(User, user_id)
            if user:
                user.last_activity_at = msk_now()
                welcome_shown_at = await _read_welcome_shown_at(session, user)
                if welcome_shown_at is None:
                    user.welcome_shown_at = msk_now()
                    should_show_welcome = True
                await session.commit()
    if should_show_welcome:
        await send_canonical_welcome_message(message, bot=bot)
    await send_main_menu(message, bot=bot, include_media=not should_show_welcome)


@router.message(Command("settings"))
async def cmd_settings(message: Message, *args, **kwargs):
    bot = kwargs.get("bot")
    for a in args:
        if isinstance(a, Bot) or hasattr(a, "send_message"):
            bot = a
    if not bot and hasattr(message, "bot"):
        bot = message.bot

    async with async_session_maker() as session:
        user = await session.get(User, message.from_user.id)
    if not user:
        return
    text = _settings_text(user)
    if bot and hasattr(message, "chat"):
        await bot.send_message(message.chat.id, text, parse_mode="HTML", reply_markup=kb.user_settings_keyboard(user))
    elif hasattr(message, "answer"):
        await message.answer(text, parse_mode="HTML", reply_markup=kb.user_settings_keyboard(user))


@router.message(Command("subscription"))
async def cmd_subscription(message: Message, bot: Bot):
    await _send_subscription_info(message.from_user.id, message.chat.id, bot)


@router.callback_query(F.data == "open_extended_menu")
async def back_to_extended_menu(callback: CallbackQuery):
    content = await get_content("extended_menu_intro")
    text = content.text_content if content and content.text_content else "Выбери раздел:"
    await send_smart_content(callback, text, content.media if content else None, await kb.extended_menu_keyboard())


@router.callback_query(F.data.in_(["back_to_main_menu_text", "back_to_main_menu"]))
async def back_to_main(
    callback: CallbackQuery,
    bot: Bot,
    state: FSMContext | None = None,
):
    if state is not None:
        await state.clear()
    await touch_user_activity(callback.from_user.id)
    try:
        await callback.answer()
    except Exception:
        pass
    await send_main_menu(callback, bot=bot)


@router.callback_query(F.data == "menu_closed_club")
async def show_closed_club(callback: CallbackQuery, bot: Bot):
    if not await is_menu_section_enabled("club"):
        await send_smart_content(callback, "Этот раздел сейчас недоступен.", None, await kb.extended_menu_keyboard(), bot)
        return
    content = await get_content("closed_club_intro")
    await send_smart_content(callback, content.text_content, content.media, await kb.closed_club_keyboard(), bot)


@router.callback_query(F.data == "menu_referral")
async def show_referral(callback: CallbackQuery, bot: Bot):
    if not await is_menu_section_enabled("referral"):
        await send_smart_content(callback, "Этот раздел сейчас недоступен.", None, await kb.extended_menu_keyboard(), bot)
        return
    content = await get_content("referral_intro")
    await send_smart_content(callback, content.text_content, content.media, await kb.configured_referral_keyboard(), bot)


@router.callback_query(F.data == "menu_vitaly")
async def show_vitaly(callback: CallbackQuery, bot: Bot):
    if not await is_menu_section_enabled("vitaly"):
        await send_smart_content(callback, "Этот раздел сейчас недоступен.", None, await kb.extended_menu_keyboard(), bot)
        await callback.answer()
        return
    content = await get_content("vitaly_intro")
    await send_smart_content(callback, content.text_content, content.media, await kb.vitaly_keyboard(), bot)
    await callback.answer()


async def _send_access_denied(event, text: str, reply_markup=None):
    if reply_markup is None:
        reply_markup = kb.payment_alert_keyboard()
    is_callback = isinstance(event, CallbackQuery) or (hasattr(event, "data") and hasattr(event, "message"))
    if is_callback:
        try:
            await event.answer((text or "")[:200])
        except Exception:
            pass
        if getattr(event, "message", None):
            await event.message.answer(text, reply_markup=reply_markup)
        return
    if getattr(event, "message", None) and hasattr(event.message, "answer") and callable(event.message.answer):
        await event.message.answer(text, reply_markup=reply_markup)
        return
    if hasattr(event, "answer") and callable(event.answer):
        await event.answer(text, reply_markup=reply_markup)


async def has_paid_access_silent(
    session,
    user_id: int,
    *,
    topic_slug: str | None = None,
    section: str | None = None,
) -> bool:
    """Pure DB access check matching check_paid_access() with zero user-facing side effects."""
    user = await session.get(User, user_id)
    if not user or user.is_blocked:
        return False
    if user.is_admin:
        return True
    if topic_slug:
        topic = await session.scalar(select(Topic).where(Topic.slug == topic_slug))
        if topic and not topic.is_paid:
            return True
    if section == "habits":
        habit_conf = await session.get(HabitConfig, 1)
        if habit_conf and not habit_conf.is_paid:
            return True

    pay_conf = await session.get(PaymentConfig, 1)
    if not pay_conf or pay_conf.mode == "free":
        return True
    if pay_conf.mode == "subscription":
        sub_conf = await session.get(SubscriptionConfig, 1)
        if sub_conf is not None and not sub_conf.subscriptions_enabled:
            return True
        user_sub = await session.scalar(
            select(UserSubscription).where(UserSubscription.user_id == user_id)
        )
        effective_end = user_sub.end_date if user_sub else user.subscription_end
        if not effective_end or normalize_msk_naive(effective_end) <= msk_now():
            return False
    if pay_conf.mode == "token":
        cost = round_tokens(pay_conf.cost_per_message)
        if round_tokens(user.balance) + TOKEN_EPSILON < cost:
            return False
    return True


async def check_paid_access(event, bot: Bot, topic_slug: str | None = None, section: str | None = None) -> bool:
    user_id = event.from_user.id
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if not user:
            return False
        if user.is_blocked:
            if hasattr(event, "data") and hasattr(event, "message"):
                await event.answer("⛔️ Ты заблокирован(а) администратором.", show_alert=True)
            elif hasattr(event, "answer") and callable(event.answer):
                await event.answer("⛔️ Ты заблокирован(а) администратором.")
            return False
        if user.is_admin:
            return True

        # Проверяем, платный ли раздел
        if topic_slug:
            topic = await session.scalar(select(Topic).where(Topic.slug == topic_slug))
            if topic and not topic.is_paid:
                return True
        if section == "habits":
            habit_conf = await session.get(HabitConfig, 1)
            if habit_conf and not habit_conf.is_paid:
                return True

        pay_conf = await session.get(PaymentConfig, 1)
        if not pay_conf or pay_conf.mode == 'free':
            return True
        if pay_conf.mode == 'subscription':
            sub_conf = await session.get(SubscriptionConfig, 1)
            if sub_conf is not None and not sub_conf.subscriptions_enabled:
                return True
            user_sub = await session.scalar(
                select(UserSubscription).where(UserSubscription.user_id == user_id)
            )
            effective_end = user_sub.end_date if user_sub else user.subscription_end
            if not effective_end or normalize_msk_naive(effective_end) <= msk_now():
                await _send_access_denied(
                    event,
                    "❌ Твой доступ к образовательной программе истёк или демо-период закончился. Оформи доступ к программе, чтобы продолжить.",
                    reply_markup=kb.payment_alert_keyboard(),
                )
                return False
        if pay_conf.mode == 'token':
            cost = round_tokens(pay_conf.cost_per_message)
            if round_tokens(user.balance) + TOKEN_EPSILON < cost:
                await _send_access_denied(
                    event,
                    f"❌ Недостаточно токенов. Стоимость сообщения: {cost:g}, твой баланс: {round_tokens(user.balance):g}. Пополни баланс, чтобы продолжить.",
                    reply_markup=kb.token_alert_keyboard(),
                )
                return False
    return True


async def touch_user_activity(user_id: int):
    async with async_session_maker() as session:
        from database import BotConfig
        user = await session.get(User, user_id)
        if not user:
            return
        bot_conf = await session.get(BotConfig, 1)
        user.last_activity_at = msk_now()
        user.main_reminder_count = 0
        if bot_conf and bot_conf.main_reminders_enabled:
            user.next_main_reminder_at = msk_now() + timedelta(hours=bot_conf.main_first_reminder_hours)
        else:
            user.next_main_reminder_at = None
        try:
            from followups import reset_user_followups
            await reset_user_followups(session, user_id)
        except Exception as fu_exc:
            logger.debug("reset_user_followups failed for user_id=%s: %s", user_id, type(fu_exc).__name__)
        await session.commit()


class TraceContextMiddleware(BaseMiddleware):
    """Binds a per-update trace_id and user_id into structured logging ContextVars."""

    async def __call__(self, handler, event, data):
        from_user = getattr(event, "from_user", None)
        user_id = getattr(from_user, "id", None)
        trace_id = ensure_trace_id("tg")
        tokens = set_log_context(
            trace_id=trace_id,
            user_id=user_id if isinstance(user_id, int) else None,
        )
        try:
            return await handler(event, data)
        finally:
            reset_log_context(tokens)


_ANSWERED_CALLBACK_IDS: contextvars.ContextVar[set[str] | None] = contextvars.ContextVar(
    "_answered_callback_ids",
    default=None,
)


def mark_callback_answered(callback_query_id: str | None) -> None:
    if not callback_query_id:
        return
    answered = _ANSWERED_CALLBACK_IDS.get()
    if answered is not None:
        answered.add(str(callback_query_id))


def install_callback_answer_tracker(bot: Bot) -> None:
    """Attach a lightweight session middleware so SafeCallbackAnswerMiddleware knows when AnswerCallbackQuery ran."""
    session = getattr(bot, "session", None)
    middleware_mgr = getattr(session, "middleware", None)
    if middleware_mgr is None:
        return
    if getattr(session, "_vitaliy_cb_tracker_installed", False):
        return
    from aiogram.methods import AnswerCallbackQuery

    async def _track_answer_cb(make_request, bot_arg, method):
        if isinstance(method, AnswerCallbackQuery):
            mark_callback_answered(getattr(method, "callback_query_id", None))
        return await make_request(bot_arg, method)

    middleware_mgr(_track_answer_cb)
    try:
        setattr(session, "_vitaliy_cb_tracker_installed", True)
    except Exception:
        pass


class SafeCallbackAnswerMiddleware(BaseMiddleware):
    """Guarantees every CallbackQuery receives an answer without double-answering handlers that already answered."""

    async def __call__(self, handler, event, data):
        if not isinstance(event, CallbackQuery):
            return await handler(event, data)
        cb_id = str(getattr(event, "id", "") or "")
        token = _ANSWERED_CALLBACK_IDS.set(set())
        try:
            return await handler(event, data)
        finally:
            answered = _ANSWERED_CALLBACK_IDS.get() or set()
            _ANSWERED_CALLBACK_IDS.reset(token)
            if cb_id not in answered:
                try:
                    await event.answer()
                except Exception:
                    pass


class UserActivityMiddleware(BaseMiddleware):
    """Updates User.last_activity_at on non-admin user messages and button presses."""

    async def __call__(self, handler, event, data):
        from_user = getattr(event, "from_user", None)
        user_id = getattr(from_user, "id", None)
        is_bot = bool(getattr(from_user, "is_bot", False))
        if isinstance(user_id, int) and not is_bot:
            should_touch = False
            if isinstance(event, CallbackQuery):
                cb_data = event.data or ""
                if permission_for_callback(cb_data) is None:
                    should_touch = True
            elif isinstance(event, Message):
                msg_text = (event.text or "").strip()
                if not msg_text.startswith(("/admin", "/help")):
                    state = data.get("state")
                    current_state = ""
                    if state is not None and hasattr(state, "get_state"):
                        try:
                            current_state = (await state.get_state()) or ""
                        except Exception:
                            current_state = ""
                    if "Admin" not in current_state:
                        should_touch = True
            if should_touch:
                try:
                    await touch_user_activity(user_id)
                except Exception as exc:
                    logger.warning(
                        "touch_user_activity failed user_id=%s error=%s",
                        user_id,
                        sanitize_secret_values(exc),
                    )
        return await handler(event, data)


_ai_start_locks: WeakValueDictionary[tuple[int, str], asyncio.Lock] = WeakValueDictionary()
_last_send_delivered: contextvars.ContextVar[bool] = contextvars.ContextVar("_last_send_delivered", default=True)
_last_send_blocked: contextvars.ContextVar[bool] = contextvars.ContextVar("_last_send_blocked", default=False)
_last_send_error: contextvars.ContextVar[BaseException | None] = contextvars.ContextVar("_last_send_error", default=None)


async def _clear_event_message_reply_markup(event) -> None:
    msg = getattr(event, "message", None)
    edit_rm = getattr(msg, "edit_reply_markup", None) if msg is not None else None
    if callable(edit_rm):
        try:
            await edit_rm(reply_markup=None)
        except Exception:
            pass


async def activate_ai_mode(
    event,
    slug: str,
    state: FSMContext,
    bot: Bot,
    *,
    from_start_button: bool = False,
    from_new_dialogue: bool = False,
    dialogue_id: int | None = None,
    _already_locked: bool = False,
):
    user_id = event.from_user.id
    if _already_locked:
        return await _activate_ai_mode_inner(
            event,
            slug,
            state,
            bot,
            from_start_button=from_start_button,
            from_new_dialogue=from_new_dialogue,
            dialogue_id=dialogue_id,
        )
    async with get_user_chat_lock(user_id):
        return await _activate_ai_mode_inner(
            event,
            slug,
            state,
            bot,
            from_start_button=from_start_button,
            from_new_dialogue=from_new_dialogue,
            dialogue_id=dialogue_id,
        )


async def _activate_ai_mode_inner(
    event,
    slug: str,
    state: FSMContext,
    bot: Bot,
    *,
    from_start_button: bool = False,
    from_new_dialogue: bool = False,
    dialogue_id: int | None = None,
):
    user_id = event.from_user.id
    chat_id = (
        event.message.chat.id
        if (hasattr(event, "message") and event.message and hasattr(event.message, "chat") and event.message.chat)
        else (event.chat.id if hasattr(event, "chat") and event.chat else user_id)
    )

    if not await check_paid_access(event, bot, topic_slug=slug):
        return "callback_answered"

    # 1. Guard 1: AI Disclaimer gate
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        has_accepted = bool(user and user.ai_disclaimer_accepted_at and (user.ai_disclaimer_version or 0) >= 1)

    if not has_accepted:
        flow_type = "diagnostics" if slug == "diagnostics" else ("thematic" if slug in [
            "stress", "self_esteem", "relationships", "sleep_recovery", "motivation_goals", "emotional_intelligence"
        ] else "topic")
        await check_and_request_ai_disclaimer(
            bot,
            user_id,
            chat_id,
            flow_type=flow_type,
            payload={"topic_slug": slug},
        )
        return None

    await touch_user_activity(user_id)

    prior_state = None
    prior_data = {}
    if state is not None and hasattr(state, "get_state"):
        try:
            raw_state = await state.get_state()
            if isinstance(raw_state, str):
                prior_state = raw_state
        except Exception:
            prior_state = None
    if state is not None and hasattr(state, "get_data"):
        try:
            raw_data = await state.get_data()
            if isinstance(raw_data, dict):
                prior_data = raw_data
        except Exception:
            prior_data = {}

    # 2. Topic Dialogue Config & Dialogue ID allocation
    async with async_session_maker() as session:
        cfg = (await session.execute(
            select(TopicDialogueConfig).where(TopicDialogueConfig.topic_slug == slug)
        )).scalar_one_or_none()
        reset_on_entry = cfg.reset_dialogue_on_entry if cfg else True

        # Atomic Start Button Validation & Ownership Linearization (P0-2):
        if from_start_button:
            if dialogue_id is None and hasattr(event, "data") and event.data:
                parts = event.data.split(":")
                if len(parts) >= 3 and parts[-1].isdigit():
                    dialogue_id = int(parts[-1])
            if dialogue_id is not None:
                stmt = (
                    update(UserTopicSession)
                    .where(
                        UserTopicSession.user_id == user_id,
                        UserTopicSession.topic_slug == slug,
                        UserTopicSession.active_dialogue_id == dialogue_id,
                    )
                    .values(updated_at=msk_now())
                    .returning(UserTopicSession.active_dialogue_id)
                )
                res = (await session.execute(stmt)).scalar_one_or_none()
                if res is None:
                    await session.rollback()
                    if hasattr(event, "answer"):
                        await event.answer("⚠️ Эта кнопка устарела. Начни диалог заново из меню темы.", show_alert=True)
                        return "callback_answered"
                    elif hasattr(event, "message") and hasattr(event.message, "answer"):
                        await event.message.answer("⚠️ Эта кнопка устарела. Начни диалог заново из меню темы.")
                    return None

        # P0-1: Check if user is currently in a live pre-test for THIS topic:
        current_tsess = await session.get(TestSession, user_id)

        # Idempotent double-click guard on start button
        if from_start_button and not from_new_dialogue and dialogue_id is not None and prior_state is not None:
            if (
                prior_state == UniversalTestStates.answering.state
                and current_tsess
                and not current_tsess.is_finished
                and current_tsess.invocation_topic_slug == slug
                and current_tsess.invocation_dialogue_id == dialogue_id
            ):
                await _clear_event_message_reply_markup(event)
                if hasattr(event, "answer"):
                    await event.answer("Тест уже запущен.")
                    return "callback_answered"
                return None
            if (
                prior_state == UserStates.chatting.state
                and prior_data.get("current_topic_slug") == slug
                and prior_data.get("dialogue_id") == dialogue_id
                and prior_data.get("started_via_button_dialogue_id") == dialogue_id
            ):
                await _clear_event_message_reply_markup(event)
                if hasattr(event, "answer"):
                    await event.answer("Диалог уже начат.")
                    return "callback_answered"
                return None

        pre_test_enabled = bool(cfg and cfg.pre_dialogue_test_enabled)
        if (
            pre_test_enabled
            and current_tsess
            and not current_tsess.is_finished
            and current_tsess.invocation_topic_slug == slug
            and current_tsess.attempt_id
            and (not from_start_button or dialogue_id is None or current_tsess.invocation_dialogue_id == dialogue_id)
        ):
            active_attempt = await session.get(TestAttempt, current_tsess.attempt_id)
            if active_attempt and active_attempt.purpose == "pre_dialogue" and active_attempt.status == "completing":
                from test_system_handlers import _heal_orphan_completing_attempt
                if await _heal_orphan_completing_attempt(session, active_attempt):
                    await session.commit()
            if active_attempt and active_attempt.purpose == "pre_dialogue" and active_attempt.status == "in_progress":
                claim = await get_pre_test_claim(
                    session, user_id, slug, current_tsess.invocation_dialogue_id, test_set_id=current_tsess.test_set_id
                )
                if claim and claim.status == "in_progress" and (claim.lease_until is None or claim.lease_until > msk_now()):
                    from universal_tests import load_test_attempt_snapshot, snapshot_questions
                    attempt_snapshot = load_test_attempt_snapshot(active_attempt.configuration_snapshot_json)
                    has_valid_snapshot = bool(attempt_snapshot and snapshot_questions(attempt_snapshot))
                    if not has_valid_snapshot:
                        active_test_set, active_count, active_ready = await get_test_set_readiness(
                            session,
                            current_tsess.test_set_id or 1,
                            slug,
                        )
                        if not (
                            active_test_set
                            and active_test_set.is_enabled
                            and not active_test_set.is_archived
                            and active_ready
                        ):
                            await send_test_setup_unavailable(
                                bot,
                                user_id,
                                state,
                                active_count=active_count,
                                expected_count=expected_test_set_question_count(active_test_set, slug) if active_test_set else None,
                            )
                            return None
                    if from_start_button:
                        await _clear_event_message_reply_markup(event)
                    # User has a live progressing pre-test session. Restore FSM, resend question and return.
                    await state.set_state(UniversalTestStates.answering)
                    await _send_question(
                        bot,
                        chat_id,
                        current_tsess.current_question_index,
                        current_tsess.test_set_id,
                        state,
                    )
                    return None

        if from_start_button:
            # Active dialogue was atomically validated and touched; do not alter or lower it
            pass
        elif dialogue_id is not None:
            await set_active_topic_dialogue_id(session, user_id, slug, dialogue_id, monotonic=False)
        elif reset_on_entry:
            dialogue_id = await allocate_next_dialogue_id(session, user_id, slug)
            await set_active_topic_dialogue_id(session, user_id, slug, dialogue_id)
        else:
            dialogue_id = await get_active_topic_dialogue_id(session, user_id, slug, default=0)
            if dialogue_id == 0:
                dialogue_id = await allocate_next_dialogue_id(session, user_id, slug)
                await set_active_topic_dialogue_id(session, user_id, slug, dialogue_id)

        user = await session.get(User, user_id)
        if user:
            user.current_topic_slug = slug
            if dialogue_id is not None and (not user.current_dialogue_id or dialogue_id > user.current_dialogue_id):
                user.current_dialogue_id = dialogue_id
        await session.commit()

    if from_start_button:
        await _clear_event_message_reply_markup(event)

    await state.clear()

    # 3. Readiness Validation ONLY when pre-dialogue test is enabled (never mutates DB)
    pre_test_completed = False
    if pre_test_enabled:
        if not (cfg and cfg.test_set_id):
            logger.warning("Topic %s has pre_dialogue_test_enabled=True but test_set_id is None", slug)
            await send_test_setup_unavailable(bot, user_id, state)
            return None
        async with async_session_maker() as session:
            claim = await get_pre_test_claim(session, user_id, slug, dialogue_id, test_set_id=cfg.test_set_id)
            pre_test_completed = bool(claim and claim.status == "completed")
            if not pre_test_completed:
                configured_set, active_count, configured_ready = await get_test_set_readiness(
                    session,
                    cfg.test_set_id,
                    slug,
                )
        if not pre_test_completed and not (
            configured_set
            and configured_set.is_enabled
            and not configured_set.is_archived
            and configured_ready
        ):
            await send_test_setup_unavailable(
                bot,
                user_id,
                state,
                active_count=active_count,
                expected_count=expected_test_set_question_count(configured_set, slug) if configured_set else None,
            )
            return None

    # 4. Welcome & Start Dialogue Button Gate (Runs FIRST on topic entry)
    start_btn_enabled = bool(cfg and cfg.start_dialogue_button_enabled)
    if start_btn_enabled and not from_start_button:
        welcome_text = (cfg.welcome_text if cfg and cfg.welcome_text else None) or "Добро пожаловать в сессию."
        btn_text = (cfg.start_dialogue_button_text if cfg and cfg.start_dialogue_button_text else None) or "Начать диалог"
        keyboard = kb.topic_start_dialogue_keyboard(slug, dialogue_id, btn_text)
        media_id = resolve_content_media_id(cfg.welcome_media_id if cfg else None)
        if media_id is not None:
            async with async_session_maker() as session:
                media_row = await session.get(ContentMedia, media_id)
            if media_row:
                await send_smart_content(event, welcome_text, [media_row], keyboard, bot)
                return None
        await send_smart_content(event, welcome_text, None, keyboard, bot)
        return None

    # 5. Pre-dialogue Test Gate (Guard 3 - Runs after Start button click or direct entry)
    if pre_test_enabled and not pre_test_completed:
        test_set_id = cfg.test_set_id
        if not from_start_button and cfg and cfg.welcome_text:
            media_rows = []
            welcome_mid = resolve_content_media_id(cfg.welcome_media_id)
            if welcome_mid is not None:
                async with async_session_maker() as session:
                    media_row = await session.get(ContentMedia, welcome_mid)
                if media_row:
                    media_rows.append(media_row)
            await send_smart_content(event, cfg.welcome_text, media_rows or None, None, bot)
        await start_universal_test(
            bot,
            user_id,
            state,
            test_set_id=test_set_id,
            dialogue_id=dialogue_id,
            topic_slug=slug,
            purpose="pre_dialogue",
        )
        return None

    # 6. Prerecorded First Message (Guard 2) & Working Dialogue Entry
    markup = await kb.ai_response_keyboard_for_topic(slug, dialogue_id)
    prerecorded_text = cfg.prerecorded_first_message if (cfg and cfg.prerecorded_first_message) else None
    delivered_prerecorded = False
    sent_prerec = []
    if prerecorded_text:
        if not from_start_button and not start_btn_enabled and cfg and cfg.welcome_text:
            media_rows = []
            welcome_mid = resolve_content_media_id(cfg.welcome_media_id)
            if welcome_mid is not None:
                async with async_session_maker() as session:
                    media_row = await session.get(ContentMedia, welcome_mid)
                if media_row:
                    media_rows.append(media_row)
            await send_smart_content(event, cfg.welcome_text, media_rows or None, None, bot)
        async with async_session_maker() as session:
            delivered_prerecorded = await deliver_prerecorded_first_message(
                bot,
                session,
                user_id,
                slug,
                dialogue_id,
                prerecorded_text,
                reply_markup=markup,
                sent_messages=sent_prerec,
            )

    # 7. Enter Chatting State (no silent branches)
    await state.set_state(UserStates.chatting)
    state_payload = {"current_topic_slug": slug, "dialogue_id": dialogue_id}
    if from_start_button and not from_new_dialogue:
        state_payload["started_via_button_dialogue_id"] = dialogue_id

    sent_message = sent_prerec[-1] if sent_prerec else None
    if not delivered_prerecorded:
        if from_new_dialogue:
            prompt_text = "Начинаем новый разговор. Напиши, с чем сегодня хочешь поработать."
            sent_message = await bot.send_message(chat_id, prompt_text, reply_markup=markup)
        elif from_start_button:
            prompt_text = (
                "Продолжаем разговор. Напиши свой вопрос или мысль."
                if prerecorded_text
                else "Я на связи. Напиши, с чем сегодня хочешь поработать или какой вопрос разобрать."
            )
            sent_message = await bot.send_message(chat_id, prompt_text, reply_markup=markup)
        else:
            welcome_prompt = (cfg.welcome_text if cfg and cfg.welcome_text else None) or "Добро пожаловать в сессию. Напиши, что хочешь обсудить."
            media_rows = []
            welcome_mid = resolve_content_media_id(cfg.welcome_media_id if cfg else None)
            if welcome_mid is not None:
                async with async_session_maker() as session:
                    media_row = await session.get(ContentMedia, welcome_mid)
                if media_row:
                    media_rows.append(media_row)
            sent_message = await send_smart_content(event, welcome_prompt, media_rows or None, markup, bot)

    if isinstance(getattr(sent_message, "message_id", None), int):
        state_payload["ai_last_response_message_id"] = sent_message.message_id
    await state.update_data(**state_payload)
    return None


@router.callback_query(F.data == "cb_accept_disclaimer")
async def cb_accept_disclaimer(callback: CallbackQuery, state: FSMContext, bot: Bot):
    user_id = callback.from_user.id
    now = msk_now()
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user:
            user.ai_disclaimer_accepted_at = now
            user.ai_disclaimer_version = 1
            user.ai_disclaimer_shown = True
        stmt = (
            dialect_upsert(session, AiDisclaimerClaim)
            .values(
                user_id=user_id,
                status="delivered",
                claimed_at=now,
                delivered_at=now,
            )
            .on_conflict_do_update(
                index_elements=["user_id"],
                set_={"status": "delivered", "delivered_at": now},
            )
        )
        await session.execute(stmt)
        await session.commit()

    await callback.answer("Согласие принято")
    try:
        await callback.message.delete()
    except Exception:
        pass

    pending = await consume_pending_ai_flow(user_id)
    if not pending:
        # Atomic consume: if already consumed by concurrent task, do NOT send main menu or duplicate resumption
        return

    flow_type = pending.flow_type
    payload = pending.payload or {}

    if flow_type in ("topic", "thematic"):
        slug = payload.get("topic_slug") or "free_session"
        await activate_ai_mode(callback, slug, state, bot)
        raw_chat_msgs = payload.get("chat_messages")
        if isinstance(raw_chat_msgs, list):
            pending_chat_msgs = [str(item) for item in raw_chat_msgs if isinstance(item, str) and item.strip()]
        else:
            single_chat_msg = payload.get("chat_message")
            pending_chat_msgs = (
                [single_chat_msg]
                if isinstance(single_chat_msg, str) and single_chat_msg.strip()
                else []
            )
        if pending_chat_msgs and state is not None and hasattr(state, "get_state"):
            try:
                current_state = await state.get_state()
            except Exception:
                current_state = None
            if current_state == UserStates.chatting.state:
                from types import SimpleNamespace
                chat = getattr(getattr(callback, "message", None), "chat", None)
                chat_id = chat.id if chat else user_id
                async def _answer(text, **kwargs):
                    return await bot.send_message(chat_id=chat_id, text=text, **kwargs)
                answer_func = getattr(getattr(callback, "message", None), "answer", None) or _answer
                msg = SimpleNamespace(
                    from_user=callback.from_user,
                    chat=chat or SimpleNamespace(id=chat_id),
                    text=pending_chat_msgs[-1],
                    bot=bot,
                    answer=answer_func,
                )
                await _process_chat_messages(msg, state, bot, pending_messages=pending_chat_msgs)
        elif payload.get("pending_media_type") in ("photo", "audio") and payload.get("pending_file_id"):
            if state is not None and hasattr(state, "get_state"):
                try:
                    current_state = await state.get_state()
                except Exception:
                    current_state = None
                if current_state == UserStates.chatting.state:
                    chat = getattr(getattr(callback, "message", None), "chat", None)
                    chat_id = chat.id if chat else user_id

                    async def _answer(text, **kwargs):
                        return await bot.send_message(chat_id=chat_id, text=text, **kwargs)

                    answer_func = getattr(getattr(callback, "message", None), "answer", None) or _answer
                    media_type = payload.get("pending_media_type")
                    file_id = str(payload.get("pending_file_id"))
                    caption_val = payload.get("pending_caption")
                    if media_type == "photo":
                        synth_msg = SimpleNamespace(
                            from_user=callback.from_user,
                            chat=chat or SimpleNamespace(id=chat_id),
                            photo=[SimpleNamespace(file_id=file_id)],
                            caption=caption_val,
                            bot=bot,
                            answer=answer_func,
                        )
                        await process_chat_photo(synth_msg, bot, state=state)
                    elif media_type == "audio":
                        voice_obj = SimpleNamespace(
                            file_id=file_id,
                            file_name=payload.get("pending_file_name") or "voice.ogg",
                            duration=payload.get("pending_duration"),
                        )
                        synth_msg = SimpleNamespace(
                            from_user=callback.from_user,
                            chat=chat or SimpleNamespace(id=chat_id),
                            voice=voice_obj,
                            audio=None,
                            caption=caption_val,
                            bot=bot,
                            answer=answer_func,
                        )
                        await process_chat_audio(synth_msg, bot, state=state)
    elif flow_type == "diagnostics":
        await activate_ai_mode(callback, "diagnostics", state, bot)
    elif flow_type == "funnel_reflection":
        from funnel import FunnelStates, resume_funnel_reflection_after_disclaimer
        await state.set_state(FunnelStates.post_analysis)
        await resume_funnel_reflection_after_disclaimer(
            bot=bot,
            user_id=user_id,
            chat_id=callback.message.chat.id,
            reflection_text=payload.get("reflection_text", ""),
            meditation_id=payload.get("meditation_id"),
        )
    elif flow_type == "funnel_strategy":
        from funnel import resume_funnel_strategy_after_disclaimer
        await resume_funnel_strategy_after_disclaimer(callback, state, bot, payload)
    elif flow_type == "funnel_objection":
        from funnel import resume_funnel_objection_after_disclaimer
        await resume_funnel_objection_after_disclaimer(callback, state, bot, payload)
    elif flow_type == "journal":
        from journal_handlers import show_journal_menu
        await show_journal_menu(callback, bot)
    elif flow_type == "journal_start":
        from journal_handlers import handle_journal_start
        await handle_journal_start(event=callback, bot=bot, state=state)
    elif flow_type == "quick_note_ai":
        from journal_handlers import run_quick_note_ai_analysis
        await run_quick_note_ai_analysis(
            callback,
            bot,
            note_id=int(payload.get("note_id", 0)),
            page=int(payload.get("page", 0)),
        )
    elif flow_type == "quick_note_cont":
        from journal_handlers import run_quick_note_continue_in_free_session
        await run_quick_note_continue_in_free_session(
            callback,
            state,
            bot,
            note_id=int(payload.get("note_id", 0)),
            asst_msg_id=int(payload.get("asst_msg_id", 0)),
        )
    else:
        await send_main_menu(callback, bot=bot)


@router.callback_query(F.data == "cb_cancel_disclaimer")
async def cb_cancel_disclaimer(callback: CallbackQuery, state: FSMContext, bot: Bot):
    user_id = callback.from_user.id
    await clear_pending_ai_flow(user_id)
    await state.clear()
    try:
        await callback.answer("Действие отменено")
    except Exception:
        pass
    await send_main_menu(callback, bot=bot)


@router.callback_query(F.data == "exit_ai_mode")
async def exit_ai_mode_callback(callback: CallbackQuery, state: FSMContext, bot: Bot):
    await state.clear()
    await touch_user_activity(callback.from_user.id)
    try:
        await callback.answer()
    except Exception:
        pass
    await send_main_menu(callback, bot=bot)


@router.callback_query(F.data.startswith("ai_start_dialogue:"))
async def cb_ai_start_dialogue(callback: CallbackQuery, state: FSMContext, bot: Bot):
    parts = callback.data.split(":")
    topic_slug = parts[1] if len(parts) > 1 else "free_session"
    btn_dialogue_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else None
    res = await activate_ai_mode(callback, topic_slug, state, bot, from_start_button=True, dialogue_id=btn_dialogue_id)
    if res != "callback_answered":
        try:
            await callback.answer()
        except Exception:
            pass


@router.callback_query(F.data.startswith("ai_finish_dialogue:"))
async def cb_ai_finish_dialogue(callback: CallbackQuery, state: FSMContext, bot: Bot):
    parts = callback.data.split(":")
    topic_slug = parts[1] if len(parts) > 1 else None
    dialogue_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else None

    effective_slug = topic_slug or "free_session"
    effective_dialogue_id = dialogue_id or 1
    async with async_session_maker() as session:
        user = await session.get(User, callback.from_user.id)
        active_session = await session.scalar(select(UserTopicSession).where(
            UserTopicSession.user_id == callback.from_user.id,
            UserTopicSession.topic_slug == effective_slug,
        ))
        valid_active_dialogue = bool(active_session and active_session.active_dialogue_id == effective_dialogue_id)
        latest_dialogue = await session.scalar(select(func.max(DBMessage.dialogue_id)).where(
            DBMessage.user_id == callback.from_user.id,
            DBMessage.topic_slug == effective_slug,
        ))
        valid_history_dialogue = latest_dialogue == effective_dialogue_id
        if not user or user.current_topic_slug != effective_slug or (
            user.current_dialogue_id != effective_dialogue_id and not (valid_active_dialogue or valid_history_dialogue)
        ):
            await callback.answer("⚠️ Эта кнопка устарела.", show_alert=True)
            return
        if active_session is None:
            await set_active_topic_dialogue_id(
                session,
                callback.from_user.id,
                effective_slug,
                effective_dialogue_id,
                monotonic=False,
            )
        # Keep the dialogue and its history available for an explicit
        # continuation button, but remove it from the main-menu shortcut.
        user.current_topic_slug = None
        await session.commit()
    await callback.answer()
    await state.update_data(
        ai_landing_return_callback=f"ai_session_completed:{effective_slug}:{effective_dialogue_id}",
        ai_landing_origin_stage="ai_session_completed",
        ai_last_response_message_id=None,
    )
    await state.set_state(None)
    try:
        await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass

    text, markup = await _ai_session_completed_payload(effective_slug, effective_dialogue_id)
    await callback.message.answer(text, reply_markup=markup)


async def _ai_session_completed_payload(topic_slug: str, dialogue_id: int):
    async with async_session_maker() as session:
        cfg = (await session.execute(
            select(TopicDialogueConfig).where(TopicDialogueConfig.topic_slug == topic_slug)
        )).scalar_one_or_none()
        summary_enabled = bool(cfg and cfg.summary_generation_enabled)

    completed_content = await get_content("session_completed")
    text = completed_content.text_content if completed_content and completed_content.text_content else (
        "Сессия завершена. Выберите следующий шаг."
    )
    if summary_enabled:
        text += "\n\nМожно сформировать итог сессии или продолжить диалог."
    markup = await kb.configured_topic_finish_actions_keyboard(topic_slug, dialogue_id, has_summary=summary_enabled)
    return text, markup


@router.callback_query(F.data.startswith("ai_session_completed:"))
async def cb_ai_session_completed(callback: CallbackQuery, state: FSMContext, bot: Bot):
    parts = callback.data.split(":")
    topic_slug = parts[1] if len(parts) > 1 and parts[1] else "free_session"
    dialogue_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 1
    await callback.answer()
    text, markup = await _ai_session_completed_payload(topic_slug, dialogue_id)
    await send_smart_content(callback, text, None, markup, bot)


@router.callback_query(F.data.startswith("ai_continue_dialogue:"))
async def cb_ai_continue_dialogue(callback: CallbackQuery, state: FSMContext, bot: Bot):
    parts = callback.data.split(":")
    topic_slug = parts[1] if len(parts) > 1 else "free_session"
    dialogue_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 1
    user_id = callback.from_user.id

    await _resume_ai_dialogue(callback, state, bot, topic_slug, dialogue_id, explicit=True)


async def _dialogue_menu_label(session, topic_slug: str):
    thematic_action = f"thematic_{topic_slug}"
    main_action = "menu_strategy_session" if topic_slug == "strategy_session" else f"mode_{topic_slug}"
    return await session.scalar(
        select(MenuButton.label).where(
            MenuButton.enabled.is_(True),
            MenuButton.action_type == "callback",
            or_(
                and_(
                    MenuButton.section_key == "thematic",
                    or_(
                        MenuButton.topic_slug == topic_slug,
                        and_(MenuButton.topic_slug.is_(None),
                             func.coalesce(MenuButton.legacy_callback, MenuButton.action_value) == thematic_action),
                    ),
                ),
                and_(MenuButton.section_key.in_(_ROOT_MENU_SECTION_KEYS),
                     func.coalesce(MenuButton.action_value, MenuButton.legacy_callback) == main_action),
            ),
        ).order_by(MenuButton.order_num, MenuButton.id).limit(1)
    )


async def _resume_ai_dialogue(target, state: FSMContext, bot: Bot, topic_slug: str, dialogue_id: int, *, explicit: bool = False):
    user_id = target.from_user.id
    last_assistant = None
    if not await check_paid_access(target, bot, topic_slug=topic_slug):
        return False
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        latest_dialogue = await session.scalar(
            select(func.max(DBMessage.dialogue_id)).where(
                DBMessage.user_id == user_id,
                DBMessage.topic_slug == topic_slug,
            )
        )
        has_user_message = await session.scalar(
            select(func.count(DBMessage.id)).where(
                DBMessage.user_id == user_id,
                DBMessage.topic_slug == topic_slug,
                DBMessage.dialogue_id == dialogue_id,
                DBMessage.role == "user",
            )
        )
        active_session = await session.scalar(
            select(UserTopicSession).where(
                UserTopicSession.user_id == user_id,
                UserTopicSession.topic_slug == topic_slug,
            )
        )
        active_matches = bool(
            (active_session and active_session.active_dialogue_id == dialogue_id)
            or (explicit and active_session is None and latest_dialogue == dialogue_id and has_user_message)
        )
        if (
            not user
            or (latest_dialogue != dialogue_id and not active_matches)
            or (not has_user_message and not active_matches)
            or (not explicit and not user.current_topic_slug)
            or (not explicit and user.current_topic_slug != topic_slug)
            or (explicit and user.current_topic_slug and user.current_topic_slug != topic_slug)
            or (explicit and not active_matches)
        ):
            if hasattr(target, "answer"):
                await target.answer("⚠️ Этот диалог уже закрыт или устарел.", show_alert=True)
            return False
        menu_label = await _dialogue_menu_label(session, topic_slug)
        last_assistant = (await session.scalars(
            select(DBMessage).where(
                DBMessage.user_id == user_id,
                DBMessage.topic_slug == topic_slug,
                DBMessage.dialogue_id == dialogue_id,
                DBMessage.role == "assistant",
            ).order_by(DBMessage.id.desc()).limit(1)
        )).first()
        user.current_topic_slug = topic_slug
        if not user.current_dialogue_id or dialogue_id > user.current_dialogue_id:
            user.current_dialogue_id = dialogue_id
        await set_active_topic_dialogue_id(session, user_id, topic_slug, dialogue_id, monotonic=False)
        await session.commit()

    await state.set_state(UserStates.chatting)
    await state.update_data(current_topic_slug=topic_slug, dialogue_id=dialogue_id)
    try:
        state_data = await state.get_data()
    except Exception:
        state_data = None
    if isinstance(state_data, dict) and (
        "ai_landing_return_callback" in state_data or "ai_landing_origin_stage" in state_data
    ):
        await state.update_data(ai_landing_return_callback=None, ai_landing_origin_stage=None)
    markup = await kb.ai_response_keyboard_for_topic(topic_slug, dialogue_id)
    tail = (last_assistant.content or "").strip() if last_assistant else ""
    resume_text = f"Продолжаем разговор в теме «{menu_label}» 👇\n\n" if menu_label else "Продолжаем разговор 👇\n\n"
    if tail:
        resume_text += f"Последнее сообщение ассистента:\n{tail}"
    else:
        resume_text += "Напиши свой запрос или мысль."
    chat_id = getattr(getattr(target, "message", None), "chat", None)
    chat_id = getattr(chat_id, "id", user_id)
    sent_message = await send_safe_response(chat_id, resume_text, bot, markup)
    await _remember_ai_response_message(state, sent_message)
    # Keep the restored dialogue identifiers as the last FSM update.  The
    # response-message bookkeeping above must not hide the active topic from
    # the next user message or /menu continuation.
    await state.update_data(current_topic_slug=topic_slug, dialogue_id=dialogue_id)
    if hasattr(target, "answer"):
        await target.answer("Продолжаем диалог")
    return True


@router.callback_query(F.data == "ai_resume_current")
async def cb_ai_resume_current(callback: CallbackQuery, state: FSMContext, bot: Bot):
    user_id = callback.from_user.id
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        active_dialogue_id = None
        if user and user.current_topic_slug:
            active_dialogue_id = await session.scalar(
                select(UserTopicSession.active_dialogue_id).where(
                    UserTopicSession.user_id == user_id,
                    UserTopicSession.topic_slug == user.current_topic_slug,
                )
            )
    if not user or not user.current_topic_slug or not user.current_dialogue_id:
        await callback.answer("Нет активного диалога.", show_alert=True)
        return
    await _resume_ai_dialogue(
        callback,
        state,
        bot,
        user.current_topic_slug,
        active_dialogue_id or user.current_dialogue_id,
    )


@router.callback_query(F.data.startswith("ai_new_dialogue:"))
async def cb_ai_new_dialogue(callback: CallbackQuery, state: FSMContext, bot: Bot):
    parts = callback.data.split(":")
    topic_slug = parts[1] if len(parts) > 1 else "free_session"
    if not await check_paid_access(callback, bot, topic_slug=topic_slug):
        return
    user_id = callback.from_user.id
    async with get_user_chat_lock(user_id):
        async with async_session_maker() as session:
            new_dialogue_id = await allocate_next_dialogue_id(session, user_id, topic_slug)
            await set_active_topic_dialogue_id(
                session,
                user_id,
                topic_slug,
                new_dialogue_id,
                monotonic=False,
            )
            await session.commit()
        await callback.answer("Начинаем новый разговор")
        await activate_ai_mode(
            callback,
            topic_slug,
            state,
            bot,
            from_start_button=True,
            from_new_dialogue=True,
            dialogue_id=new_dialogue_id,
            _already_locked=True,
        )


async def _check_summary_access(callback: CallbackQuery, bot: Bot, topic_slug: str) -> bool:
    user_id = callback.from_user.id
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user and user.is_blocked:
            await callback.answer("⛔️ Ты заблокирован(а) администратором.", show_alert=True)
            return False
        cfg = (await session.execute(
            select(TopicDialogueConfig).where(TopicDialogueConfig.topic_slug == topic_slug)
        )).scalar_one_or_none()
        if cfg is not None and not bool(cfg.summary_generation_enabled):
            await callback.answer("Функция формирования итога отключена для этой темы.", show_alert=True)
            return False
        pay_conf = await session.get(PaymentConfig, 1)
        pay_mode = pay_conf.mode if pay_conf else "free"
    if user is None and pay_mode == "free":
        return True
    if not await check_paid_access(callback, bot, topic_slug=topic_slug):
        return False
    return True


@router.callback_query(F.data.startswith("ai_gen_summary:"))
async def cb_ai_gen_summary(callback: CallbackQuery, state: FSMContext, bot: Bot):
    parts = callback.data.split(":")
    topic_slug = parts[1] if len(parts) > 1 else "free_session"
    dialogue_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 1
    user_id = callback.from_user.id
    if not await _check_summary_access(callback, bot, topic_slug):
        return
    await callback.answer("Формирую итог сессии...")
    async with ai_typing_action(bot, user_id):
        waiting = await callback.message.answer("⏳ Анализирую диалог и формирую итог сессии…")
        try:
            summary = await generate_session_summary(user_id, topic_slug, dialogue_id, version=1)
            if summary and (getattr(summary, 'is_generating', False) or summary.summary_text == "already_generating"):
                summary_text = "⏳ Итог сессии уже формируется. Пожалуйста, подождите немного и повторите попытку."
            elif summary:
                summary_text = summary.summary_text
            else:
                summary_text = "Не удалось сформировать итог."
        except Exception:
            logger.exception("Failed to generate session summary")
            summary_text = "Произошла ошибка при формировании итога сессии."
        finally:
            try:
                await waiting.delete()
            except Exception:
                pass

        markup = await kb.configured_topic_summary_result_keyboard(topic_slug, dialogue_id)
        chat_id = getattr(getattr(callback.message, "chat", None), "id", user_id)
        await send_safe_response(chat_id, f"**Итог сессии:**\n\n{summary_text}", bot, markup)


@router.callback_query(F.data.startswith("ai_regen_summary:"))
async def cb_ai_regen_summary(callback: CallbackQuery, state: FSMContext, bot: Bot):
    parts = callback.data.split(":")
    topic_slug = parts[1] if len(parts) > 1 else "free_session"
    dialogue_id = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 1
    user_id = callback.from_user.id
    if not await _check_summary_access(callback, bot, topic_slug):
        return
    await callback.answer("Перегенерирую итог...")
    async with ai_typing_action(bot, user_id):
        waiting = await callback.message.answer("⏳ Формирую обновлённый итог сессии…")

        try:
            summary = await generate_session_summary(user_id, topic_slug, dialogue_id, is_regeneration=True)
            if summary and (getattr(summary, 'is_generating', False) or summary.summary_text == "already_generating"):
                summary_text = "⏳ Итог сессии уже формируется. Пожалуйста, подождите немного и повторите попытку."
                ver_text = ""
            elif summary:
                summary_text = summary.summary_text
                ver_text = f" (версия {getattr(summary, 'version', 2)})"
            else:
                summary_text = "Не удалось сформировать итог."
                ver_text = ""
        except Exception:
            logger.exception("Failed to regenerate session summary")
            summary_text = "Произошла ошибка при повторном формировании итога."
            ver_text = ""
        finally:
            try:
                await waiting.delete()
            except Exception:
                pass

        markup = await kb.configured_topic_summary_result_keyboard(topic_slug, dialogue_id)
        chat_id = getattr(getattr(callback.message, "chat", None), "id", user_id)
        await send_safe_response(
            chat_id,
            f"**Обновлённый итог сессии{ver_text}:**\n\n{summary_text}",
            bot,
            markup,
        )


@router.callback_query(F.data == "main_menu_action")
async def cb_main_menu_action(callback: CallbackQuery, state: FSMContext, bot: Bot):
    await state.clear()
    await touch_user_activity(callback.from_user.id)
    try:
        await callback.answer()
    except Exception:
        pass
    await send_main_menu(callback, bot=bot)


@router.callback_query(F.data == "menu_thematic_sessions")
async def menu_thematic_sessions_callback(callback: CallbackQuery, bot: Bot):
    if not await is_menu_section_enabled("thematic"):
        await send_smart_content(callback, "Этот раздел сейчас недоступен.", None, await kb.main_menu_keyboard(), bot)
        return
    content = await get_content("thematic_sessions_intro")
    text_val = content.text_content if content else "🧠 <b>Тематические сессии</b>\n\nВыберите тему для работы с AI:"
    await send_smart_content(callback, text_val, content.media if content else None, await kb.configured_thematic_sessions_keyboard(), bot)
    await callback.answer()


@router.callback_query(F.data.startswith("thematic_"))
async def thematic_session_choice(callback: CallbackQuery, state: FSMContext, bot: Bot):
    stable_callback = callback.data
    async with async_session_maker() as session:
        button = await session.scalar(
            select(MenuButton)
            .where(
                MenuButton.section_key == "thematic",
                MenuButton.action_type == "callback",
                or_(
                    MenuButton.legacy_callback == stable_callback,
                    MenuButton.action_value == stable_callback,
                ),
            )
            .order_by(MenuButton.id.asc())
        )
        if not button:
            topic_slug = None
            topic = None
        else:
            topic_slug = button.topic_slug or stable_callback.removeprefix("thematic_")
            topic = await session.scalar(select(Topic).where(Topic.slug == topic_slug))
    if not button or not bool(getattr(button, "enabled", True)) or not topic_slug:
        await callback.answer(
            "Эта тематическая кнопка недоступна. Обратись к администратору.",
            show_alert=True,
        )
        return
    if not topic:
        await callback.answer(
            "ИИ-тема для этой кнопки сейчас недоступна. Обратись к администратору.",
            show_alert=True,
        )
        return
    res = await activate_ai_mode(callback, topic_slug, state, bot)
    if res != "callback_answered":
        await callback.answer()


@router.callback_query(F.data == "mode_free_session")
async def mode_free_session(callback: CallbackQuery, state: FSMContext, bot: Bot):
    res = await activate_ai_mode(callback, "free_session", state, bot)
    if res != "callback_answered":
        await callback.answer()


@router.callback_query(F.data == "mode_diagnostics")
async def mode_diagnostics(callback: CallbackQuery, state: FSMContext, bot: Bot):
    res = await activate_ai_mode(callback, "diagnostics", state, bot)
    if res != "callback_answered":
        await callback.answer()


@router.callback_query(F.data == "mode_express")
async def mode_express(callback: CallbackQuery, state: FSMContext, bot: Bot):
    res = await activate_ai_mode(callback, "express", state, bot)
    if res != "callback_answered":
        await callback.answer()


@router.callback_query(F.data == "mode_habits")
async def mode_habits(callback: CallbackQuery, bot: Bot, state: FSMContext | None = None):
    if state is not None and await state.get_state() in {
        HabitStates.waiting_for_name.state,
        HabitStates.waiting_for_time.state,
        HabitStates.waiting_for_edit_time.state,
    }:
        await state.clear()
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        mode = conf.mode

        content_obj = await session.get(Content, "habits_text", options=[selectinload(Content.media)])
        intro_text = content_obj.text_content if content_obj else "Раздел формирования привычек."
        media = content_obj.media if content_obj else None

    if mode == 'catalog':
        intro_text += "\n\n📚 <b>Режим библиотеки:</b> Выбери полезную привычку из списка ниже, чтобы начать."
    elif mode == 'custom':
        intro_text += "\n\n🛠 <b>Конструктор:</b> Создай свою собственную привычку и поставь таймер."
    elif mode == 'hybrid':
        intro_text += "\n\n🚀 <b>Трекер привычек:</b> Выбери готовую или создай свою."

    await send_smart_content(
        callback,
        intro_text,
        media,
        await kb.configured_habits_entry_keyboard(mode),
        bot,
    )
    await callback.answer()


# --- Заглушки для кнопок (чтобы бот не вис при нажатии) ---

@router.callback_query(F.data == "habit_open_catalog")
async def habit_open_catalog(callback: CallbackQuery):
    # Тут будет логика показа списка шаблонов из БД
    async with async_session_maker() as session:
        templates = await session.execute(select(Habit).where(Habit.user_id == None))
        templates = templates.scalars().all()

    text = "📚 <b>Каталог привычек:</b>\n"
    builder = InlineKeyboardBuilder()
    for t in templates:
        builder.button(text=f"🔹 {t.name}", callback_data=f"habit_add_tpl_{t.id}")

    builder.button(text="⬅️ Назад", callback_data="mode_habits")
    builder.adjust(1)

    await send_smart_content(callback, text or "Каталог пуст", None, builder.as_markup())


# --- HABITS LOGIC ---

@router.callback_query(F.data == "habit_create_new")
async def habit_create_new(callback: CallbackQuery, state: FSMContext):
    await state.set_state(HabitStates.waiting_for_name)

    # Кнопка отмены
    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Отмена", callback_data="mode_habits")

    await callback.message.answer(
        "📝 <b>Новая привычка</b>\n\n"
        "Напиши название привычки (например: <i>Читать 20 минут</i>):\n",
        reply_markup=builder.as_markup(),
        parse_mode='HTML'
    )
    await callback.answer()


@router.callback_query(F.data == "habit_ask_manual_time")
async def habit_ask_manual_time(callback: CallbackQuery):
    await callback.answer("⌨️ Просто напиши время в чат!\nНапример: 07:30 или 22:15", show_alert=True)


@router.message(HabitStates.waiting_for_name, ~F.text.startswith('/'))
async def habit_save_name(message: Message, state: FSMContext):
    await clean_chat_after_input(message, state)
    name = message.text.strip()
    await state.update_data(habit_name=name)

    await state.set_state(HabitStates.waiting_for_time)

    builder = InlineKeyboardBuilder()
    times = ["07:00", "08:00", "09:00", "10:00", "20:00", "21:00"]
    for t in times:
        builder.button(text=t, callback_data=f"set_time_{t}")

    builder.button(text="✍️ Своё время", callback_data="habit_ask_manual_time")
    builder.button(text="❌ Отмена", callback_data="mode_habits")
    builder.adjust(3, 2)

    msg = await message.answer(
        f"🕒 <b>Время напоминания для «{html.escape(name)}»</b>\n\n"
        f"Выбери вариант из списка или <b>напиши время в чат</b> (формат ЧЧ:ММ).\n\n"
        f"⚠️ <i>Время указывается по часовому поясу из раздела «Привычки».</i>",
        reply_markup=builder.as_markup(),
        parse_mode='HTML'
    )
    await state.update_data(last_msg_id=msg.message_id)


@router.callback_query(F.data.startswith("set_time_"))
async def habit_time_click(callback: CallbackQuery, state: FSMContext, bot: Bot):
    time_str = callback.data.split("_")[-1]
    await habit_finalize_creation(callback.message, state, time_str, callback.from_user.id, bot)
    await callback.answer()


@router.message(HabitStates.waiting_for_time, ~F.text.startswith('/'))
async def habit_time_manual(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    time_str = normalize_habit_time(message.text)

    if not time_str:
        msg = await message.answer(
            "❌ Неверный формат. Пожалуйста, введи время как <b>ЧЧ:ММ</b> (например 09:00).",
            parse_mode="HTML",
        )
        asyncio.create_task(send_temp_notification(bot, message.chat.id, "❌ Ошибка формата времени"))
        return

    await habit_finalize_creation(message, state, time_str, message.from_user.id, bot)


async def habit_finalize_creation(message_obj, state, time_str, user_id, bot):
    data = await state.get_data()
    name = data.get('habit_name', 'Новая привычка')
    time_str = normalize_habit_time(time_str)
    if not time_str:
        return

    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        timezone_value = user.habit_timezone if user else None
        new_habit = Habit(
            user_id=user_id,
            name=name,
            time_target=time_str,
            is_active=True,
            next_reminder_at=utc_naive(
                calculate_next_habit_reminder(time_str, timezone_value)
            ),
        )
        session.add(new_habit)
        await session.commit()

    await state.clear()

    # Возвращаемся в меню привычек
    # Имитируем нажатие кнопки меню
    fake_cb = message_obj
    # Если это Message, нам нужен объект похожий на Callback для переиспользования функции
    # Но проще просто отправить меню

    content = await get_content("habits_text")
    text = content.text_content if content else "Привычка создана!"

    # Отправляем подтверждение и возвращаем меню
    await bot.send_message(
        message_obj.chat.id,
        f"✅ Привычка <b>«{html.escape(name)}»</b> установлена на <b>{html.escape(time_str)}</b> "
        f"(часовой пояс: <b>{html.escape(habit_timezone_name(timezone_value))}</b>).",
        parse_mode='HTML',
    )

    # Чтобы вернуть меню, нам нужен callback, создадим фейковый объект или просто вызовем клавиатуру
    # Проще вызвать клавиатуру заново
    from handlers import mode_habits  # self import trick
    # Но так нельзя. Поэтому просто отправляем сообщение с кнопкой назад

    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Вернуться в раздел привычек", callback_data="mode_habits")
    await bot.send_message(message_obj.chat.id, "Что делаем дальше?", reply_markup=builder.as_markup())


# --- КАТАЛОГ ---

@router.callback_query(F.data == "habit_open_catalog")
async def habit_open_catalog(callback: CallbackQuery):
    async with async_session_maker() as session:
        templates = await session.execute(select(Habit).where(Habit.user_id == None))
        templates = templates.scalars().all()

    text = "📚 <b>Каталог идей:</b>\nВыбери привычку, чтобы добавить её себе:"
    builder = InlineKeyboardBuilder()

    if not templates:
        text = "Каталог пока пуст. Попроси админа добавить шаблоны."

    for t in templates:
        builder.button(text=f"➕ {t.name}", callback_data=f"habit_add_tpl_{t.id}")

    builder.button(text="⬅️ Назад", callback_data="mode_habits")
    builder.adjust(1)

    await send_smart_content(callback, text, None, builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("habit_add_tpl_"))
async def habit_add_template_start(callback: CallbackQuery, state: FSMContext):
    tpl_id = int(callback.data.split("_")[-1])

    async with async_session_maker() as session:
        tpl = await session.get(Habit, tpl_id)
        if not tpl:
            await callback.answer("Ошибка: шаблон не найден")
            return
        habit_name = tpl.name

    await state.set_state(HabitStates.waiting_for_time)
    await state.update_data(habit_name=habit_name)

    builder = InlineKeyboardBuilder()
    times = ["07:00", "08:00", "09:00", "10:00", "20:00", "21:00"]
    for t in times:
        builder.button(text=t, callback_data=f"set_time_{t}")

    builder.button(text="✍️ Своё время", callback_data="habit_ask_manual_time")
    builder.button(text="❌ Отмена", callback_data="mode_habits")
    builder.adjust(3, 2)

    msg = await callback.message.answer(
        f"🕒 <b>Настройка: «{html.escape(habit_name)}»</b>\n\n"
        f"Выбери время напоминания или <b>напиши своё в чат</b> (формат ЧЧ:ММ).\n\n"
        f"⚠️ <i>Время указывается по часовому поясу из раздела «Привычки».</i>",
        reply_markup=builder.as_markup(),
        parse_mode='HTML'
    )
    await state.update_data(last_msg_id=msg.message_id)
    await callback.answer()


async def _reschedule_user_habits(session, user, now: datetime | None = None):
    now_utc = as_utc(now)
    habits = await session.execute(
        select(Habit).where(Habit.user_id == user.id, Habit.is_active == True)
    )
    for habit in habits.scalars().all():
        try:
            if habit.time_target:
                habit.next_reminder_at = utc_naive(
                    calculate_next_habit_reminder(
                        habit.time_target,
                        user.habit_timezone,
                        now=now_utc,
                        last_reminder_at=habit.last_reminder_at,
                    )
                )
        except Exception:
            logger.exception(
                "Habit timezone reschedule failed habit_id=%s user_id=%s",
                habit.id,
                user.id,
            )


@router.callback_query(F.data == "habit_timezone")
async def habit_timezone_menu(callback: CallbackQuery):
    async with async_session_maker() as session:
        user = await session.get(User, callback.from_user.id)
        timezone_value = user.habit_timezone if user else None

    current_timezone = habit_timezone_name(timezone_value)
    text = (
        "🌍 <b>Часовой пояс привычек</b>\n\n"
        f"Сейчас: <b>{html.escape(format_habit_timezone(timezone_value))}</b>\n\n"
        "Выбери город. Напоминания и день выполнения будут считаться по этому поясу."
    )
    builder = InlineKeyboardBuilder()
    for timezone_value, label in HABIT_TIMEZONE_OPTIONS:
        prefix = "✅ " if timezone_value == current_timezone else ""
        builder.button(text=f"{prefix}{label} ({timezone_value})", callback_data=f"habit_set_timezone_{timezone_value}")
    builder.button(text="⬅️ Назад", callback_data="mode_habits")
    builder.adjust(1)

    await send_smart_content(callback, text, None, builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("habit_set_timezone_"))
async def habit_set_timezone(callback: CallbackQuery):
    timezone_value = normalize_habit_timezone(callback.data.removeprefix("habit_set_timezone_"))
    if not timezone_value:
        await callback.answer("Неизвестный часовой пояс", show_alert=True)
        return

    async with async_session_maker() as session:
        user = await session.get(User, callback.from_user.id)
        if not user:
            await callback.answer("Пользователь не найден", show_alert=True)
            return
        user.habit_timezone = timezone_value
        await _reschedule_user_habits(session, user)
        await session.commit()

    await habit_timezone_menu(callback)


async def _set_habit_time(
    user_id: int,
    habit_id: int,
    time_target: str,
    now: datetime | None = None,
) -> str | None:
    time_target = normalize_habit_time(time_target)
    if not time_target:
        return None

    async with async_session_maker() as session:
        habit = await session.get(Habit, habit_id)
        if not habit or habit.user_id != user_id:
            return None
        user = await session.get(User, user_id)
        habit.time_target = time_target
        habit.next_reminder_at = utc_naive(
            calculate_next_habit_reminder(
                time_target,
                user.habit_timezone if user else None,
                now=now,
                last_reminder_at=habit.last_reminder_at,
            )
        )
        await session.commit()
        return habit.name


@router.callback_query(F.data.startswith("habit_edit_time_"))
async def habit_edit_time_start(callback: CallbackQuery, state: FSMContext):
    try:
        habit_id = int(callback.data.removeprefix("habit_edit_time_"))
    except ValueError:
        await callback.answer("Привычка не найдена", show_alert=True)
        return

    async with async_session_maker() as session:
        habit = await session.get(Habit, habit_id)
        if not habit or habit.user_id != callback.from_user.id:
            await callback.answer("Привычка не найдена", show_alert=True)
            return

    await state.set_state(HabitStates.waiting_for_edit_time)
    await state.update_data(habit_id=habit_id)
    builder = InlineKeyboardBuilder()
    for target_time in ["07:00", "08:00", "09:00", "10:00", "20:00", "21:00"]:
        builder.button(text=target_time, callback_data=f"habit_edit_set_time_{habit_id}_{target_time}")
    builder.button(text="✍️ Своё время", callback_data="habit_edit_manual_time")
    builder.button(text="❌ Отмена", callback_data="habit_edit_cancel")
    builder.adjust(3, 2)
    await callback.message.answer(
        f"🕒 <b>Новое время для «{html.escape(habit.name)}»</b>\n\n"
        "Выбери время или напиши его в чат (формат ЧЧ:ММ).",
        reply_markup=builder.as_markup(),
        parse_mode="HTML",
    )
    await callback.answer()


@router.callback_query(F.data == "habit_edit_manual_time")
async def habit_edit_manual_time(callback: CallbackQuery):
    await callback.answer("⌨️ Напиши время в чат, например 07:30", show_alert=True)


@router.callback_query(F.data == "habit_edit_cancel")
async def habit_edit_cancel(callback: CallbackQuery, state: FSMContext, bot: Bot):
    await state.clear()
    await habit_my_list(callback, bot)
    await callback.answer()


@router.callback_query(F.data.startswith("habit_edit_set_time_"))
async def habit_edit_time_click(callback: CallbackQuery, state: FSMContext, bot: Bot):
    payload = callback.data.removeprefix("habit_edit_set_time_")
    try:
        habit_id, time_target = payload.split("_", 1)
        habit_id = int(habit_id)
    except ValueError:
        await callback.answer("Неверное время", show_alert=True)
        return

    name = await _set_habit_time(callback.from_user.id, habit_id, time_target)
    if name is None:
        await callback.answer("Привычка не найдена", show_alert=True)
        return
    await state.clear()
    await callback.answer("✅ Время изменено")
    await habit_my_list(callback, bot)


@router.message(HabitStates.waiting_for_edit_time, ~F.text.startswith("/"))
async def habit_edit_time_manual_input(message: Message, state: FSMContext):
    await clean_chat_after_input(message, state)
    time_target = normalize_habit_time(message.text)
    if not time_target:
        await message.answer(
            "❌ Неверный формат. Введи время как <b>ЧЧ:ММ</b>, например 09:00.",
            parse_mode="HTML",
        )
        return

    data = await state.get_data()
    name = await _set_habit_time(message.from_user.id, data.get("habit_id"), time_target)
    if name is None:
        err_kb = InlineKeyboardBuilder()
        err_kb.button(text="⬅️ В раздел привычек", callback_data="mode_habits")
        await message.answer("❌ Привычка не найдена.", reply_markup=err_kb.as_markup())
        await state.clear()
        return
    await state.clear()
    nav_kb = InlineKeyboardBuilder()
    nav_kb.button(text="📋 Мои привычки", callback_data="habit_my_list")
    nav_kb.button(text="⬅️ В раздел привычек", callback_data="mode_habits")
    nav_kb.adjust(1)
    await message.answer(
        f"✅ Для привычки <b>«{html.escape(name)}»</b> установлено время <b>{time_target}</b>.",
        parse_mode="HTML",
        reply_markup=nav_kb.as_markup(),
    )


# --- МОИ ПРИВЫЧКИ (СПИСОК) ---

@router.callback_query(F.data == "habit_my_list")
async def habit_my_list(callback: CallbackQuery, bot: Bot):
    async with async_session_maker() as session:
        user = await session.get(User, callback.from_user.id)
        habits = await session.execute(
            select(Habit).where(Habit.user_id == callback.from_user.id).order_by(Habit.time_target)
        )
        habits = habits.scalars().all()
        conf = await session.get(HabitConfig, 1)
        habit_mode = conf.mode if conf and conf.mode else "hybrid"

    if not habits:
        empty_builder = InlineKeyboardBuilder()
        if habit_mode in {"catalog", "hybrid"}:
            empty_builder.button(text="📂 Выбрать из каталога", callback_data="habit_open_catalog")
        if habit_mode in {"custom", "hybrid"}:
            empty_builder.button(text="➕ Создать свою", callback_data="habit_create_new")
        empty_builder.button(text="⬅️ В раздел привычек", callback_data="mode_habits")
        empty_builder.adjust(1)
        if habit_mode == "catalog":
            empty_text = "📋 <b>Мои привычки</b>\n\nПока нет привычек. Выбери из каталога."
        elif habit_mode == "custom":
            empty_text = "📋 <b>Мои привычки</b>\n\nПока нет привычек. Создай свою."
        else:
            empty_text = "📋 <b>Мои привычки</b>\n\nПока нет привычек. Выбери из каталога или создай свою."
        await send_smart_content(callback, empty_text, None, empty_builder.as_markup(), bot)
        if callback.data == "habit_my_list":
            await callback.answer()
        return

    timezone_text = format_habit_timezone(user.habit_timezone if user else None)
    text = (
        "📋 <b>Твои привычки:</b>\n\n"
        f"🌍 Часовой пояс: <b>{html.escape(timezone_text)}</b>\n\n"
        "Нажми «изменить», чтобы перенести время, или на корзину, чтобы удалить привычку."
    )
    builder = InlineKeyboardBuilder()

    for h in habits:
        builder.button(text=f"🕒 Изменить {h.time_target} — {h.name}", callback_data=f"habit_edit_time_{h.id}")
        builder.button(text=f"🗑 {h.time_target} — {h.name}", callback_data=f"habit_delete_{h.id}")

    builder.button(text="🌍 Изменить часовой пояс", callback_data="habit_timezone")
    builder.button(text="⬅️ Назад", callback_data="mode_habits")
    builder.adjust(1)

    await send_smart_content(callback, text, None, builder.as_markup(), bot)
    if callback.data == "habit_my_list":
        await callback.answer()


def habit_delete_confirmation_text(name: str) -> str:
    return f"Удалить привычку „{html.escape(name)}“?"


def habit_delete_confirmation_keyboard(habit_id: int):
    builder = InlineKeyboardBuilder()
    builder.button(text="Да, удалить", callback_data=f"habit_confirm_delete:{habit_id}")
    builder.button(text="Нет, отмена", callback_data="habit_cancel_delete")
    builder.adjust(1)
    return builder.as_markup()


@router.callback_query(F.data.startswith("habit_delete_"))
async def habit_delete(callback: CallbackQuery, bot: Bot):
    try:
        h_id = int(callback.data.removeprefix("habit_delete_"))
    except ValueError:
        await callback.answer("Привычка не найдена.", show_alert=True)
        return
    async with async_session_maker() as session:
        habit = await session.get(Habit, h_id)
    if not habit or habit.user_id != callback.from_user.id:
        await callback.answer("❌ Привычка не найдена.", show_alert=True)
        return
    await callback.message.edit_text(
        habit_delete_confirmation_text(habit.name),
        reply_markup=habit_delete_confirmation_keyboard(h_id),
        parse_mode="HTML",
    )
    await callback.answer()


@router.callback_query(F.data.startswith("habit_confirm_delete:"))
async def habit_confirm_delete(callback: CallbackQuery, bot: Bot):
    try:
        h_id = int(callback.data.split(":", 1)[1])
    except (ValueError, IndexError):
        await callback.answer("Привычка не найдена.", show_alert=True)
        return
    async with async_session_maker() as session:
        habit = await session.get(Habit, h_id)
        if not habit:
            await callback.answer("Привычка уже удалена.", show_alert=True)
        elif habit.user_id != callback.from_user.id:
            await callback.answer("⛔️ Это не твоя привычка.", show_alert=True)
            return
        else:
            await session.delete(habit)
            await session.commit()
            await callback.answer("✅ Привычка удалена")
    await habit_my_list(callback, bot)


@router.callback_query(F.data == "habit_cancel_delete")
async def habit_cancel_delete(callback: CallbackQuery, bot: Bot):
    await callback.answer("Удаление отменено")

    await habit_my_list(callback, bot)


def build_habit_broken_streak_text(reward: str | None, custom_template: str | None = None) -> str:
    safe_reward = html.escape(reward or "⭐")
    template = (custom_template or "").strip() or DEFAULT_HABIT_BROKEN_STREAK_MESSAGE
    if "{reward}" in template:
        return template.replace("{reward}", safe_reward)
    return f"{template}\n\nНаграда: <b>{safe_reward}</b>"


@router.callback_query(F.data.startswith("habit_done_track"))
async def habit_track_done(callback: CallbackQuery):
    # Пытаемся достать ID привычки из callback (если мы его туда положили, если нет - надо искать по контексту)
    # В background_worker кнопка просто "habit_done_track". Это проблема, так как мы не знаем КАКУЮ привычку он выполнил.
    # НАДО ИСПРАВИТЬ background_worker.py, чтобы он слал callback="habit_done_track_{habit_id}"

    # ПОДРАЗУМЕВАЕМ, ЧТО В background_worker.py ВЫ ИСПРАВИТЕ button callback на f"habit_done_track_{h.id}"
    # Если callback старый (просто текст), то код сломается.

    parts = callback.data.split("_")
    if len(parts) < 4:
        # Старая кнопка без ID
        await callback.answer("Ошибка версии. Пересоздай привычку.", show_alert=True)
        return

    habit_id = int(parts[3])

    async with async_session_maker() as session:
        habit = await session.get(Habit, habit_id)
        config = await session.get(HabitConfig, 1)
        user = await session.get(User, callback.from_user.id)

        if not habit or habit.user_id != callback.from_user.id:
            await callback.answer("Привычка не найдена")
            return

        now = habit_local_now(user.habit_timezone if user else None)

        # 1. ПРОВЕРКА ВРЕМЕНИ (ОКНО)
        # Парсим цель "09:00"
        try:
            h_h, h_m = map(int, habit.time_target.split(":"))
            target_time = now.replace(hour=h_h, minute=h_m, second=0, microsecond=0)

            # Если сейчас 00:30, а цель 23:00, значит цель была вчера. Сложно.
            # Упрощаем: если разница между "сейчас" и "цель сегодня" больше окна, и мы ПОСЛЕ цели - опоздал.

            diff = (now - target_time).total_seconds() / 60  # разница в минутах

            # Если нажал ДО времени (заранее) - ок? Пусть будет ок.
            # Если нажал ПОЗЖЕ чем окно - сброс.

            # Однако background worker шлет сообщение именно в target_time.
            # Значит пользователь видит его и жмет.

            # Если diff > config.time_window_minutes: ОПОЗДАЛ.
            # Но надо проверить, не нажал ли он кнопку "вчерашнюю" сегодня.
            # Проверяем дату last_completed_date

            today_date = now.date()
            if habit.last_completed_date == today_date:
                await callback.answer("✅ Ты уже отмечал(а) выполнение сегодня!", show_alert=True)
                return

            is_late = False
            if diff > config.time_window_minutes:
                # Опоздал
                is_late = True

            # Если опоздал или пропустил день (если last_date < yesterday) -> Сброс
            reset_needed = False
            if is_late:
                reset_needed = True
            elif habit.last_completed_date:
                # Если последний раз делал позавчера (разница > 1 дня)
                if (today_date - habit.last_completed_date).days > 1:
                    reset_needed = True

            rewards_list = [x.strip() for x in config.reward_sequence.split(",")]
            max_days = config.streak_days

            message_text = ""

            if reset_needed:
                habit.current_streak = 1  # Начинаем заново с 1 (так как текущее действие засчитываем)
                first_reward = rewards_list[0] if rewards_list else "⭐"
                message_text = build_habit_broken_streak_text(
                    first_reward,
                    getattr(config, "broken_streak_message", None),
                )
            else:
                habit.current_streak += 1
                # Защита от выхода за пределы массива
                idx = habit.current_streak - 1
                if idx < len(rewards_list):
                    char = rewards_list[idx]
                else:
                    char = "⭐"
                safe_char = html.escape(char)
                message_text = f"✅ <b>Принято!</b>\nТвоя награда: <b>{safe_char}</b>\nСерия: {habit.current_streak} дн."

            habit.last_completed_date = today_date

            # ПРОВЕРКА ПОБЕДЫ
            if habit.current_streak >= max_days:
                # ПОБЕДА!
                full_word = "".join(rewards_list[:max_days])
                safe_full_word = html.escape(full_word)
                final_msg = html.escape(config.final_message) if config.final_message else ""

                await callback.message.edit_text(
                    f"{callback.message.html_text}\n\n"
                    f"🎉 <b>ПОБЕДА! ЦИКЛ ЗАВЕРШЕН!</b>\n"
                    f"Собрано: <b>{safe_full_word}</b>\n\n"
                    f"{final_msg}",
                    parse_mode='HTML'
                )

                # Сброс после победы? Или оставляем?
                # "После победного должны отправиться все награды... И так до победного".
                # Обычно после победы серия обнуляется для нового круга.
                habit.current_streak = 0

            else:
                # Просто обновление сообщения
                updated_text = f"{callback.message.html_text}\n\n{message_text}"
                try:
                    await callback.message.edit_text(updated_text, parse_mode='HTML')
                except TelegramBadRequest as exc:
                    err = str(exc).lower()
                    if "parse entities" in err or "entity" in err or "can't parse" in err:
                        await callback.message.edit_text(updated_text, parse_mode=None)
                    else:
                        raise

            await session.commit()

        except Exception:
            logger.exception("Habit done error: habit_id=%s user_id=%s", habit_id, callback.from_user.id)
            await callback.answer("Ошибка обработки", show_alert=True)


# --- Diagnostics Logic ---

@router.message(UserStates.diagnostics_process, ~F.text.startswith('/'))
async def process_diagnostics(message: Message, state: FSMContext, bot: Bot):
    if message.text == "❌ Выход":
        await state.clear()
        await send_main_menu(message, bot=bot)
        return

    if await handle_incoming_crisis_message(
        bot,
        user_id=message.from_user.id,
        chat_id=message.chat.id,
        user_text=message.text,
        state=state,
        scope="topic",
        topic_slug="diagnostics",
        alert_metadata={"entry": "diagnostics_process"},
        from_user=message.from_user,
        message_id=getattr(message, "message_id", None),
    ):
        return

    data = await state.get_data()
    questions = data['questions']
    current_q = data['current_q']
    answers = data['answers']

    # Сохраняем ответ пользователя
    answers.append(f"В: {questions[current_q]}\nО: {message.text}")

    next_q = current_q + 1
    if next_q < len(questions):
        await state.update_data(current_q=next_q, answers=answers)
        await message.answer(questions[next_q], reply_markup=await kb.ai_exit_keyboard_for_topic())
    else:
        # Диагностика завершена
        full_context = "\n".join(answers)

        # 1. Сохраняем ВЕСЬ контекст диагностики как одно большое сообщение пользователя в историю
        async with async_session_maker() as session:
            user = await session.get(User, message.from_user.id)
            diag_did = await get_active_topic_dialogue_id(session, message.from_user.id, "diagnostics", default=(user.current_dialogue_id if user else 1) or 1)

            db_msg = DBMessage(
                user_id=message.from_user.id,
                role='user',
                content=f"РЕЗУЛЬТАТЫ ДИАГНОСТИКИ:\n{full_context}\n\nПроанализируй это и дай рекомендации.",
                topic_slug="diagnostics",
                dialogue_id=diag_did,
            )
            session.add(db_msg)
            await session.commit()

        await state.set_state(UserStates.chatting)
        await message.answer(
            "✅ Данные собраны. Анализирую...",
            reply_markup=await kb.ai_exit_keyboard_for_topic(),
        )
        await ensure_ai_disclaimer_sent(bot, message.from_user.id, message.chat.id)

        # 2. Генерируем ответ (теперь AI увидит контекст из базы, который мы только что сохранили)
        response = await get_ai_response(
            message.from_user.id,
            "Проведи детальный разбор диагностики и дай рекомендации.",  # Промпт для генерации
            message.from_user.first_name,
            bot=bot,
            chat_id=message.chat.id,
            alert_user_text=full_context,
        )

        if not response or is_ai_error_response(response):
            if crisis_was_detected_in_turn(message.from_user.id):
                await send_crisis_contacts_if_active(bot, message.from_user.id, message.chat.id)
            err_user_msg = (
                getattr(response, "user_message", None)
                or "⚠️ Не удалось завершить разбор диагностики из-за временного сбоя. Попробуй позже."
            )
            await message.answer(err_user_msg)
            return

        # 3. Сохраняем ответ AI
        async with async_session_maker() as session:
            user = await session.get(User, message.from_user.id)
            diag_did = await get_active_topic_dialogue_id(session, message.from_user.id, "diagnostics", default=(user.current_dialogue_id if user else 1) or 1)
            db_ai_msg = DBMessage(
                user_id=message.from_user.id,
                role='assistant',
                content=response,
                topic_slug="diagnostics",
                dialogue_id=diag_did,
            )
            session.add(db_ai_msg)
            await session.commit()

        # 4. Отправляем
        await send_ai_response(
            message.chat.id,
            response,
            bot,
            state,
            await kb.ai_exit_keyboard_for_topic(),
            user_id=message.from_user.id,
        )


async def _save_media_ai_exchange(user_id: int, user_content: str, response_text: str) -> None:
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if not user:
            return
        slug = user.current_topic_slug or "free_session"
        did = await get_active_topic_dialogue_id(session, user_id, slug, default=(user.current_dialogue_id or 1))
        session.add_all([
            DBMessage(user_id=user_id, dialogue_id=did, role='user', content=user_content, topic_slug=slug),
            DBMessage(user_id=user_id, dialogue_id=did, role='assistant', content=response_text, topic_slug=slug),
        ])
        await session.commit()


@router.message(UserStates.chatting, F.photo, F.caption.startswith('/edit'))
async def process_image_edit(message: Message, bot: Bot):
    actor_id = getattr(getattr(message, "from_user", None), "id", None)
    if not actor_id or not await user_has_permission(actor_id, AdminPermission.SYSTEM):
        logger.warning(
            "unauthorized_media_command command=/edit user_id=%s trace_id=%s",
            actor_id,
            get_trace_id() or "-",
        )
        await message.answer("⛔️ Команда редактирования изображений доступна только системным администраторам.")
        return
    prompt = (message.caption or "")[5:].strip()
    if not prompt:
        await message.answer("Добавьте задачу после /edit в подписи к фотографии.")
        return
    waiting = await message.answer("Редактирую изображение…")
    start_ts = time.monotonic()
    try:
        file = await bot.get_file(message.photo[-1].file_id)
        source = await bot.download_file(file.file_path)
        result = await edit_image(source.read(), prompt)
        latency_ms = int((time.monotonic() - start_ts) * 1000)
        await record_ai_attempt_log(
            user_id=actor_id,
            request_type="image_edit",
            provider="KIE",
            model="image_edit",
            status="success",
            latency_ms=latency_ms,
            diagnostics={"command": "/edit", "prompt_chars": len(prompt), "result_bytes": len(result)},
            enforce_allowlist=not should_capture_ai_log_content(),
        )
        await message.answer_photo(BufferedInputFile(result, filename="kie_edit.png"))
    except Exception as exc:
        latency_ms = int((time.monotonic() - start_ts) * 1000)
        err_cls, _ = classify_external_error(exc, provider="KIE")
        capture_raw = should_capture_ai_log_content()
        safe_err_msg = build_safe_error_summary(
            exc,
            error_classification=err_cls,
            provider="KIE",
            allow_raw=capture_raw,
        )
        safe_err_diag = build_safe_error_diagnostics(
            exc,
            provider="KIE",
            model="image_edit",
            error_classification=err_cls,
            extra={"command": "/edit", "prompt_chars": len(prompt)},
        )
        logger.error(
            "KIE image edit failed user_id=%s latency_ms=%s error_category=%s error=%s",
            actor_id,
            latency_ms,
            err_cls,
            safe_err_msg,
        )
        await record_ai_attempt_log(
            user_id=actor_id,
            request_type="image_edit",
            provider="KIE",
            model="image_edit",
            status="error",
            latency_ms=latency_ms,
            error_type=type(exc).__name__,
            error_message=safe_err_msg,
            error_classification=err_cls,
            diagnostics=safe_err_diag,
            enforce_allowlist=not capture_raw,
        )
        await message.answer("⚠️ Не удалось отредактировать изображение. Подробности записаны в технические логи.")
    finally:
        try:
            await waiting.delete()
        except Exception:
            pass


_last_refund_alert_delivered: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_last_refund_alert_delivered", default=False
)


async def _refund_user_tokens_atomic(
    user_id: int,
    amount: float,
    *,
    bot: Bot | None = None,
    event_id: str | None = None,
) -> bool:
    """Atomically refund `amount` tokens after an AI/media processing failure.

    Returns True when refund succeeded (or amount <= 0), False on DB error (after CRITICAL log & admin alert).
    Records admin alert delivery result in `_last_refund_alert_delivered`.
    """
    _last_refund_alert_delivered.set(False)
    refund_amount = round_tokens(amount)
    if refund_amount <= 0:
        return True
    try:
        async with async_session_maker() as session:
            await session.execute(
                update(User)
                .where(User.id == user_id)
                .values(
                    balance=cast(
                        func.round(cast(func.coalesce(User.balance, 0.0) + refund_amount, Numeric(18, 4)), 4),
                        Float,
                    )
                )
            )
            await session.commit()
        payments_logger.info(
            "Refunded tokens atomically: user_id=%s amount=%s trace_id=%s",
            user_id,
            refund_amount,
            get_trace_id(),
        )
        return True
    except Exception as exc:
        import traceback
        tb_frames = (
            sanitize_secret_values("".join(traceback.format_tb(exc.__traceback__)))[-1500:]
            if exc.__traceback__ is not None
            else ""
        )
        payments_logger.critical(
            "CRITICAL: Failed to refund %s tokens for user_id=%s error_type=%s trace_id=%s\n%s",
            refund_amount,
            user_id,
            type(exc).__name__,
            get_trace_id(),
            tb_frames,
        )
        alert_delivered = False
        try:
            trace_id = get_trace_id()
            eff_event_id = event_id or (f"trace:{trace_id}" if trace_id and trace_id != "-" else None)
            alert_delivered = bool(
                await notify_admins_about_error(
                    bot=bot,
                    title="Сбой автоматического возврата токенов",
                    stage="token_refund",
                    user_id=user_id,
                    exception=exc,
                    what_happened=(
                        f"После сбоя не удалось автоматически вернуть {refund_amount:g} токенов "
                        "на баланс пользователя."
                    ),
                    consequence="Токены пока не возвращены автоматически, баланс пользователя может быть занижен.",
                    action=(
                        "Требуется вмешательство администратора: проверьте историю операций пользователя "
                        "в админке и при необходимости начислите токены вручную."
                    ),
                    extra={
                        "user_id": user_id,
                        "refund_amount": refund_amount,
                        "error_type": type(exc).__name__,
                        "trace_id": trace_id,
                        **({"event_id": eff_event_id} if eff_event_id else {}),
                    },
                    include_traceback=False,
                    cooldown_key=(f"token_refund:{user_id}:{eff_event_id}:{type(exc).__name__}" if eff_event_id else None),
                    critical=True,
                    trace_id=(trace_id if trace_id and trace_id != "-" else None),
                    event_id=eff_event_id,
                )
            )
        except Exception:
            alert_delivered = False
        _last_refund_alert_delivered.set(alert_delivered)
        return False


def _build_message_event_id(message: Any, claim_key: Any = None) -> str | None:
    msg_id = getattr(message, "message_id", None) if message is not None else None
    chat_id = getattr(getattr(message, "chat", None), "id", None) if message is not None else None
    if msg_id is not None and chat_id is not None:
        return f"msg:{chat_id}:{msg_id}"
    if isinstance(claim_key, tuple) and len(claim_key) >= 4:
        return f"claim:{claim_key[0]}:{claim_key[2]}:{claim_key[3]}"
    trace_id = get_trace_id()
    return f"trace:{trace_id}" if trace_id and trace_id != "-" else None


async def _handle_undelivered_paid_response(
    bot: Bot | None,
    *,
    user_id: int,
    debited_tokens: float,
    message: Any,
    claim_key: Any = None,
) -> bool:
    """Refund debited tokens when a paid AI answer was not delivered, preserving critical per-event alerts."""
    ev_id = _build_message_event_id(message, claim_key)
    refund_ok = await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot, event_id=ev_id)
    if refund_ok and not _last_send_blocked.get():
        send_exc = _last_send_error.get()
        try:
            await notify_admins_about_error(
                bot=bot,
                title="Не удалось доставить оплаченный ответ",
                stage="paid_delivery",
                user_id=user_id,
                exception=send_exc if isinstance(send_exc, Exception) else None,
                what_happened=(
                    f"Сгенерированный оплаченный ответ не удалось отправить пользователю в Telegram. "
                    f"Списанные токены ({debited_tokens:g}) возвращены на баланс автоматически."
                ),
                consequence="Токены клиента не потеряны и ответ сохранён в истории диалога, но в чат он не пришёл.",
                action=(
                    "При единичном случае срочных действий не требуется — клиент может повторить запрос. "
                    "При повторении проверьте связь с Telegram и передайте разработчику номер события."
                ),
                extra={
                    "user_id": user_id,
                    "refunded_tokens": debited_tokens,
                    **({"event_id": f"paid_delivery:{ev_id}"} if ev_id else {}),
                },
                include_traceback=False,
                cooldown_key=(f"paid_delivery:{ev_id}" if ev_id else None),
                critical=True,
                event_id=(f"paid_delivery:{ev_id}" if ev_id else None),
            )
        except Exception:
            pass
    return refund_ok


def _format_refund_notice(
    refunded_amt: float,
    refund_ok: bool,
    *,
    admin_notified: bool | None = None,
) -> str:
    if refunded_amt <= 0:
        return ""
    if refund_ok:
        return f"\n\n💰 Списанные токены ({refunded_amt:g}) возвращены на твой баланс."
    notified = _last_refund_alert_delivered.get() if admin_notified is None else bool(admin_notified)
    if notified:
        return "\n\n⚠️ Не удалось автоматически вернуть списанные токены — администратор уже уведомлён."
    return "\n\n⚠️ Не удалось автоматически вернуть списанные токены. Напиши в поддержку — мы проверим и вернём их вручную."


async def _delete_orphan_user_messages(message_ids: list[int]) -> None:
    clean_ids = [mid for mid in message_ids if isinstance(mid, int) and mid > 0]
    if not clean_ids:
        return
    try:
        async with async_session_maker() as session:
            await session.execute(delete(DBMessage).where(DBMessage.id.in_(clean_ids)))
            await session.commit()
    except Exception as exc:
        logger.warning("Failed to remove orphan user message(s) %s: %s", clean_ids, type(exc).__name__)


async def _is_dialogue_still_active(user_id: int, topic_slug: str, dialogue_id: int) -> bool:
    try:
        async with async_session_maker() as session:
            user = await session.get(User, user_id)
            if not user or user.current_topic_slug != topic_slug:
                return False
            active_did = await get_active_topic_dialogue_id(
                session, user_id, topic_slug, default=user.current_dialogue_id or 1
            )
            return active_did == dialogue_id
    except Exception:
        return True


async def _debit_user_tokens_atomic(
    session,
    bot: Bot,
    user_id: int,
    user: User,
    cost: float,
    low_balance_threshold: float,
    message: Message,
    *,
    notify_low_balance: bool = False,
    insufficient_notice_suffix: str = "",
) -> bool:
    """Atomically deduct `cost` tokens using SQL CAS with float-drift protection."""
    debit_cost = round_tokens(cost)
    if debit_cost <= 0:
        return True

    rounded_remaining = cast(
        func.round(
            cast(
                case(
                    (User.balance - debit_cost < 0.0, 0.0),
                    else_=User.balance - debit_cost,
                ),
                Numeric(18, 4),
            ),
            4,
        ),
        Float,
    )
    debit_stmt = (
        update(User)
        .where(User.id == user_id, User.balance + TOKEN_EPSILON >= debit_cost)
        .values(balance=rounded_remaining)
        .returning(User.balance)
    )
    new_balance = (await session.execute(debit_stmt)).scalar_one_or_none()
    if new_balance is None:
        fresh_balance = await session.scalar(select(User.balance).where(User.id == user_id))
        bal_display = round_tokens(fresh_balance if fresh_balance is not None else user.balance)
        await message.answer(
            f"❌ Недостаточно токенов. Стоимость сообщения: {debit_cost:g}, твой баланс: {bal_display:g}{insufficient_notice_suffix}",
            reply_markup=kb.token_alert_keyboard(),
        )
        return False

    new_balance_clean = round_tokens(new_balance)
    should_send_low_alert = False
    low_alert_text = None
    if notify_low_balance:
        if new_balance_clean <= round_tokens(low_balance_threshold) + TOKEN_EPSILON and not user.low_balance_notified:
            await session.execute(
                update(User).where(User.id == user_id).values(low_balance_notified=True)
            )
            should_send_low_alert = True
            from subscription_notifications import automatic_send_allowed, get_notification_text
            if await automatic_send_allowed(session, user_id, "low_balance_alert"):
                try:
                    low_alert_text = await get_notification_text(
                        session,
                        "notif_low_balance",
                        DEFAULT_NOTIF_LOW_BALANCE,
                        balance=f"{new_balance_clean:g}",
                        threshold=f"{round_tokens(low_balance_threshold):g}",
                    )
                except Exception as exc:
                    logger.warning(
                        "Failed to render low balance template user_id=%s error=%s",
                        user_id,
                        sanitize_secret_values(exc),
                    )
                    low_alert_text = "⚠️ Баланс подходит к концу!"
            else:
                logger.info(
                    "Suppressed low_balance_alert due to automatic_send_allowed=False user_id=%s",
                    user_id,
                )
        elif new_balance_clean > round_tokens(low_balance_threshold) + TOKEN_EPSILON and user.low_balance_notified:
            await session.execute(
                update(User).where(User.id == user_id).values(low_balance_notified=False)
            )

    await session.commit()
    if should_send_low_alert and low_alert_text and bot is not None:
        async def _send_low_balance():
            try:
                from crisis_safety import automatic_send_allowed as _crisis_auto_allowed
                async with async_session_maker() as check_session:
                    if not await _crisis_auto_allowed(check_session, user_id, "low_balance_alert_send"):
                        logger.info(
                            "Suppressed deferred low_balance_alert due to active crisis user_id=%s trace_id=%s",
                            user_id,
                            get_trace_id(),
                        )
                        return
                await bot.send_message(user_id, low_alert_text, parse_mode="HTML")
            except Exception as exc:
                logger.warning(
                    "Failed to send low_balance_alert user_id=%s error=%s",
                    user_id,
                    sanitize_secret_values(exc),
                )
        asyncio.create_task(_send_low_balance())
    return True


@router.message(UserStates.chatting, F.photo)
async def process_chat_photo(message: Message, bot: Bot, state: FSMContext | None = None):
    user_id = message.from_user.id
    photo_id = message.photo[-1].file_id if getattr(message, "photo", None) else ""
    photo_fp = f"{photo_id}:{message.caption or ''}"
    claimed, claim_key = claim_telegram_message_once(
        bot,
        message,
        scope="chat_photo",
        content_fingerprint=photo_fp,
    )
    if not claimed:
        return

    persisted = False
    debited_tokens = 0.0
    try:
        async with get_user_chat_lock(user_id):
            caption_raw = (message.caption or "").strip()
            if caption_raw and await handle_incoming_crisis_message(
                bot,
                user_id=user_id,
                chat_id=message.chat.id,
                user_text=caption_raw,
                state=state,
                scope="topic",
                alert_metadata={"entry": "chat_photo_caption"},
                from_user=message.from_user,
                message_id=getattr(message, "message_id", None),
            ):
                return
            async with async_session_maker() as session:
                user = await session.get(User, user_id)
                if not user or not user.ai_disclaimer_accepted_at or (user.ai_disclaimer_version or 0) < 1:
                    await check_and_request_ai_disclaimer(
                        bot,
                        user_id,
                        message.chat.id,
                        flow_type="topic",
                        payload={
                            "topic_slug": (user.current_topic_slug or "free_session") if user else "free_session",
                            "pending_media_type": "photo",
                            "pending_file_id": photo_id,
                            "pending_caption": caption_raw or None,
                        },
                    )
                    return

                if user.is_blocked:
                    await message.answer("⛔️ Ты заблокирован(а) администратором.")
                    return

                current_slug = user.current_topic_slug or "free_session"
                topic_obj = await session.scalar(select(Topic).where(Topic.slug == current_slug))
                is_paid_topic = True if (topic_obj is None or topic_obj.is_paid) else False

                pay_conf = await session.get(PaymentConfig, 1)
                if is_paid_topic and not user.is_admin and pay_conf and pay_conf.mode != 'free':
                    if pay_conf.mode == 'subscription':
                        sub_conf = await session.get(SubscriptionConfig, 1)
                        if sub_conf is None or sub_conf.subscriptions_enabled:
                            user_sub = await session.scalar(
                                select(UserSubscription).where(UserSubscription.user_id == user_id)
                            )
                            effective_end = user_sub.end_date if user_sub else user.subscription_end
                            if not effective_end or normalize_msk_naive(effective_end) <= msk_now():
                                await message.answer(
                                    "❌ Твой доступ к образовательной программе истёк. Оформи доступ к программе, чтобы продолжить.",
                                    reply_markup=kb.payment_alert_keyboard(),
                                )
                                return
                    elif pay_conf.mode == 'token':
                        if not await _debit_user_tokens_atomic(
                            session,
                            bot,
                            user_id,
                            user,
                            pay_conf.cost_per_message,
                            pay_conf.low_balance_threshold,
                            message,
                            notify_low_balance=True,
                        ):
                            return
                        debited_tokens = round_tokens(pay_conf.cost_per_message)

                # Resolve immutable snapshot ONCE before any network awaits
                current_did = await get_active_topic_dialogue_id(
                    session, user_id, current_slug, default=user.current_dialogue_id or 1
                )
                snapshot = TopicContextSnapshot(
                    user_id=user_id,
                    topic_slug=current_slug,
                    dialogue_id=current_did,
                )
                user_name = (user.name or user.first_name or "пользователь").strip()

            async with ai_typing_action(bot, message.chat.id):
                waiting = await message.answer("Анализирую фотографию…")
                try:
                    file = await bot.get_file(message.photo[-1].file_id)
                    image = await bot.download_file(file.file_path)
                    caption = (message.caption or "").strip()

                    # Stage 1: Vision extraction -> textual factual image description
                    prompt = caption or "Опиши подробно, что изображено на фото."
                    image_description = await analyze_image(image.read(), prompt)

                    photo_text = f"[Фото: {image_description}]" if not caption else f"[Фото: {image_description}]\nПодпись: {caption}"

                    if await handle_incoming_crisis_message(
                        bot,
                        user_id=snapshot.user_id,
                        chat_id=message.chat.id,
                        user_text=photo_text,
                        state=state,
                        scope="topic",
                        topic_slug=snapshot.topic_slug,
                        dialogue_id=snapshot.dialogue_id,
                        alert_metadata={"entry": "chat_photo_vision"},
                        from_user=message.from_user,
                        message_id=getattr(message, "message_id", None),
                    ):
                        if debited_tokens > 0:
                            await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
                            debited_tokens = 0.0
                        return

                    # Persist user photo representation before main dialogue generation using snapshot
                    async with async_session_maker() as session:
                        user_msg = DBMessage(
                            user_id=snapshot.user_id,
                            dialogue_id=snapshot.dialogue_id,
                            role='user',
                            content=photo_text,
                            topic_slug=snapshot.topic_slug,
                        )
                        session.add(user_msg)
                        await session.flush()
                        current_msg_id = user_msg.id
                        await session.commit()
                        persisted = True

                    # Stage 2: Standard Topic Dialogue LLM pipeline using the immutable snapshot
                    response_text = await get_ai_response_for_topic(
                        snapshot.user_id,
                        photo_text,
                        user_name,
                        current_message_id=current_msg_id,
                        topic_slug=snapshot.topic_slug,
                        dialogue_id=snapshot.dialogue_id,
                        bot=bot,
                        chat_id=message.chat.id,
                    )

                    if not response_text or is_ai_error_response(response_text):
                        await _delete_orphan_user_messages([current_msg_id])
                        if crisis_was_detected_in_turn(user_id):
                            await send_crisis_contacts_if_active(bot, user_id, message.chat.id)
                        refunded_amt = 0.0
                        refund_ok = True
                        if debited_tokens > 0:
                            refund_ok = await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
                            refunded_amt = debited_tokens
                            debited_tokens = 0.0
                        err_user_msg = (
                            getattr(response_text, "user_message", None)
                            or "⚠️ Не удалось обработать изображение из-за временного сбоя. Попробуй чуть позже."
                        )
                        err_user_msg += _format_refund_notice(refunded_amt, refund_ok)
                        await message.answer(err_user_msg)
                        return

                    async with async_session_maker() as session:
                        ai_msg = DBMessage(
                            user_id=snapshot.user_id,
                            dialogue_id=snapshot.dialogue_id,
                            role='assistant',
                            content=response_text,
                            topic_slug=snapshot.topic_slug,
                        )
                        session.add(ai_msg)
                        await session.commit()

                    still_active = await _is_dialogue_still_active(
                        snapshot.user_id, snapshot.topic_slug, snapshot.dialogue_id
                    )
                    _last_send_delivered.set(True)
                    _last_send_blocked.set(False)
                    _last_send_error.set(None)
                    await send_ai_response(
                        message.chat.id,
                        response_text,
                        bot,
                        state if still_active else None,
                        await kb.ai_response_keyboard_for_topic(snapshot.topic_slug, snapshot.dialogue_id),
                        user_id=snapshot.user_id,
                    )
                    if _last_send_delivered.get():
                        debited_tokens = 0.0
                    elif debited_tokens > 0:
                        await _handle_undelivered_paid_response(
                            bot,
                            user_id=user_id,
                            debited_tokens=debited_tokens,
                            message=message,
                            claim_key=claim_key,
                        )
                        debited_tokens = 0.0
                except Exception:
                    if crisis_was_detected_in_turn(user_id):
                        await send_crisis_contacts_if_active(bot, user_id, message.chat.id)
                    refunded_amt = 0.0
                    refund_ok = True
                    if debited_tokens > 0:
                        refund_ok = await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
                        refunded_amt = debited_tokens
                        debited_tokens = 0.0
                    logger.exception("Photo processing failed")
                    err_msg = "Не удалось обработать изображение. Попробуй позже."
                    err_msg += _format_refund_notice(refunded_amt, refund_ok)
                    await message.answer(err_msg)
                finally:
                    try:
                        await waiting.delete()
                    except Exception:
                        pass
    except Exception:
        if debited_tokens > 0:
            await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
        if not persisted:
            release_telegram_message_claim(claim_key)
        raise


_AUDIO_CRISIS_SAFETY_NOTICE = (
    "\n\n🆘 Если тебе сейчас очень тяжело или нужна срочная помощь — напиши об этом текстом "
    "(экстренная поддержка и контакты помощи работают сразу и бесплатно), "
    "либо позвони: 112 / 8-800-100-49-94."
)


@router.message(UserStates.chatting, F.voice | F.audio)
async def process_chat_audio(message: Message, bot: Bot, state: FSMContext | None = None):
    user_id = message.from_user.id
    source = message.voice or message.audio
    audio_fp = getattr(source, "file_id", "") if source else ""
    claimed, claim_key = claim_telegram_message_once(
        bot,
        message,
        scope="chat_audio",
        content_fingerprint=audio_fp,
    )
    if not claimed:
        return

    persisted = False
    debited_tokens = 0.0
    user_in_crisis = False
    try:
        async with get_user_chat_lock(user_id):
            caption_raw = (getattr(message, "caption", None) or "").strip()
            if caption_raw and await handle_incoming_crisis_message(
                bot,
                user_id=user_id,
                chat_id=message.chat.id,
                user_text=caption_raw,
                state=state,
                scope="topic",
                alert_metadata={"entry": "chat_audio_caption"},
                from_user=message.from_user,
                message_id=getattr(message, "message_id", None),
            ):
                return
            async with async_session_maker() as session:
                user = await session.get(User, user_id)
                user_in_crisis = bool(user and user.crisis_detected_at)
                if not user or not user.ai_disclaimer_accepted_at or (user.ai_disclaimer_version or 0) < 1:
                    if user_in_crisis:
                        await message.answer(
                            "🎙 Распознавание голосовых сейчас недоступно. "
                            "Если тебе нужна срочная помощь — напиши об этом текстом, это работает сразу и бесплатно."
                        )
                        await send_crisis_contacts_if_active(
                            bot, user_id, message.chat.id, allow_repeat_response=True
                        )
                        return
                    await check_and_request_ai_disclaimer(
                        bot,
                        user_id,
                        message.chat.id,
                        flow_type="topic",
                        payload={
                            "topic_slug": (user.current_topic_slug or "free_session") if user else "free_session",
                            "pending_media_type": "audio",
                            "pending_file_id": audio_fp,
                            "pending_file_name": getattr(source, "file_name", None) or "voice.ogg",
                            "pending_duration": getattr(source, "duration", None),
                            "pending_caption": caption_raw or None,
                        },
                    )
                    await message.answer(
                        "🎙 Голосовые сообщения распознаются после подтверждения условий." + _AUDIO_CRISIS_SAFETY_NOTICE
                    )
                    return

                if user.is_blocked:
                    if user_in_crisis:
                        await message.answer(
                            "🎙 Распознавание голосовых недоступно. "
                            "Экстренная текстовая помощь и контакты доступны сразу и бесплатно."
                        )
                        await send_crisis_contacts_if_active(
                            bot, user_id, message.chat.id, allow_repeat_response=True
                        )
                        return
                    await message.answer("⛔️ Ты заблокирован(а) администратором." + _AUDIO_CRISIS_SAFETY_NOTICE)
                    return

                # Enforce max_voice_duration_sec BEFORE billing or downloading audio
                ai_conf = await session.get(AIConfig, 1)
                max_voice_sec = int(getattr(ai_conf, "max_voice_duration_sec", 180) or 180)
                audio_duration = getattr(source, "duration", None)
                if isinstance(audio_duration, (int, float)) and max_voice_sec > 0 and audio_duration > max_voice_sec:
                    await message.answer(
                        f"⚠️ Аудиосообщение слишком длинное ({int(audio_duration)} сек). "
                        f"Максимальная длительность — {max_voice_sec} сек. "
                        "Пожалуйста, запиши более короткое сообщение или напиши текстом."
                        + _AUDIO_CRISIS_SAFETY_NOTICE
                    )
                    return

                current_slug = user.current_topic_slug or "free_session"
                topic_obj = await session.scalar(select(Topic).where(Topic.slug == current_slug))
                is_paid_topic = True if (topic_obj is None or topic_obj.is_paid) else False

                pay_conf = await session.get(PaymentConfig, 1)
                if is_paid_topic and not user.is_admin and pay_conf and pay_conf.mode != 'free':
                    if pay_conf.mode == 'subscription':
                        sub_conf = await session.get(SubscriptionConfig, 1)
                        if sub_conf is None or sub_conf.subscriptions_enabled:
                            user_sub = await session.scalar(
                                select(UserSubscription).where(UserSubscription.user_id == user_id)
                            )
                            effective_end = user_sub.end_date if user_sub else user.subscription_end
                            if not effective_end or normalize_msk_naive(effective_end) <= msk_now():
                                if user_in_crisis:
                                    await message.answer(
                                        "🎙 Распознавание голосовых недоступно без активного доступа. "
                                        "Если тебе сейчас тяжело — напиши об этом текстом, экстренная поддержка работает бесплатно."
                                    )
                                    await send_crisis_contacts_if_active(
                                        bot, user_id, message.chat.id, allow_repeat_response=True
                                    )
                                    return
                                await message.answer(
                                    "❌ Твой доступ к образовательной программе истёк. Оформи доступ к программе, чтобы продолжить."
                                    + _AUDIO_CRISIS_SAFETY_NOTICE,
                                    reply_markup=kb.payment_alert_keyboard(),
                                )
                                return
                    elif pay_conf.mode == 'token':
                        debit_cost = round_tokens(pay_conf.cost_per_message)
                        if user_in_crisis and round_tokens(user.balance) + TOKEN_EPSILON < debit_cost:
                            await message.answer(
                                "🎙 Распознавание голосовых недоступно при недостаточном балансе. "
                                "Если тебе сейчас тяжело — напиши об этом текстом, экстренная поддержка работает бесплатно."
                            )
                            await send_crisis_contacts_if_active(
                                bot, user_id, message.chat.id, allow_repeat_response=True
                            )
                            return
                        if not await _debit_user_tokens_atomic(
                            session,
                            bot,
                            user_id,
                            user,
                            pay_conf.cost_per_message,
                            pay_conf.low_balance_threshold,
                            message,
                            notify_low_balance=True,
                            insufficient_notice_suffix=_AUDIO_CRISIS_SAFETY_NOTICE,
                        ):
                            return
                        debited_tokens = debit_cost

                current_did = await get_active_topic_dialogue_id(
                    session, user_id, current_slug, default=user.current_dialogue_id or 1
                )
                snapshot = TopicContextSnapshot(
                    user_id=user_id,
                    topic_slug=current_slug,
                    dialogue_id=current_did,
                )
                user_name = (user.name or user.first_name or "пользователь").strip()

            async with ai_typing_action(bot, message.chat.id):
                waiting = await message.answer("Распознаю аудио…")
                try:
                    file = await bot.get_file(source.file_id)
                    audio = await bot.download_file(file.file_path)
                    transcript = await transcribe_audio(audio.read(), getattr(source, 'file_name', None) or 'voice.ogg')

                    if await handle_incoming_crisis_message(
                        bot,
                        user_id=snapshot.user_id,
                        chat_id=message.chat.id,
                        user_text=transcript,
                        state=state,
                        scope="topic",
                        topic_slug=snapshot.topic_slug,
                        dialogue_id=snapshot.dialogue_id,
                        alert_metadata={"entry": "chat_audio_transcript"},
                        from_user=message.from_user,
                        message_id=getattr(message, "message_id", None),
                    ):
                        if debited_tokens > 0:
                            await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
                            debited_tokens = 0.0
                        return

                    audio_text = f"[Аудио] {transcript}"
                    async with async_session_maker() as session:
                        user_msg = DBMessage(
                            user_id=snapshot.user_id,
                            dialogue_id=snapshot.dialogue_id,
                            role='user',
                            content=audio_text,
                            topic_slug=snapshot.topic_slug,
                        )
                        session.add(user_msg)
                        await session.flush()
                        current_msg_id = user_msg.id
                        await session.commit()
                        persisted = True

                    response_text = await get_ai_response_for_topic(
                        snapshot.user_id,
                        f"Пользователь прислал аудио. Расшифровка:\n{transcript}",
                        user_name,
                        current_message_id=current_msg_id,
                        topic_slug=snapshot.topic_slug,
                        dialogue_id=snapshot.dialogue_id,
                        bot=bot,
                        chat_id=message.chat.id,
                    )

                    if not response_text or is_ai_error_response(response_text):
                        await _delete_orphan_user_messages([current_msg_id])
                        if crisis_was_detected_in_turn(user_id):
                            await send_crisis_contacts_if_active(bot, user_id, message.chat.id)
                        refunded_amt = 0.0
                        refund_ok = True
                        if debited_tokens > 0:
                            refund_ok = await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
                            refunded_amt = debited_tokens
                            debited_tokens = 0.0
                        err_user_msg = (
                            getattr(response_text, "user_message", None)
                            or "⚠️ Не удалось сформировать ответ на аудио из-за временного сбоя. Попробуй чуть позже."
                        )
                        err_user_msg += _format_refund_notice(refunded_amt, refund_ok)
                        await message.answer(err_user_msg)
                        return

                    async with async_session_maker() as session:
                        ai_msg = DBMessage(
                            user_id=snapshot.user_id,
                            dialogue_id=snapshot.dialogue_id,
                            role='assistant',
                            content=response_text,
                            topic_slug=snapshot.topic_slug,
                        )
                        session.add(ai_msg)
                        await session.commit()

                    still_active = await _is_dialogue_still_active(
                        snapshot.user_id, snapshot.topic_slug, snapshot.dialogue_id
                    )
                    _last_send_delivered.set(True)
                    _last_send_blocked.set(False)
                    _last_send_error.set(None)
                    await send_ai_response(
                        message.chat.id,
                        response_text,
                        bot,
                        state if still_active else None,
                        await kb.ai_response_keyboard_for_topic(snapshot.topic_slug, snapshot.dialogue_id),
                        user_id=snapshot.user_id,
                    )
                    if _last_send_delivered.get():
                        debited_tokens = 0.0
                    elif debited_tokens > 0:
                        await _handle_undelivered_paid_response(
                            bot,
                            user_id=user_id,
                            debited_tokens=debited_tokens,
                            message=message,
                            claim_key=claim_key,
                        )
                        debited_tokens = 0.0
                except Exception as exc:
                    if crisis_was_detected_in_turn(user_id) or user_in_crisis:
                        await send_crisis_contacts_if_active(
                            bot, user_id, message.chat.id, allow_repeat_response=True
                        )
                    refunded_amt = 0.0
                    refund_ok = True
                    if debited_tokens > 0:
                        refund_ok = await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
                        refunded_amt = debited_tokens
                        debited_tokens = 0.0
                    logger.error(
                        "Audio transcription failed user_id=%s error_type=%s trace_id=%s",
                        user_id,
                        type(exc).__name__,
                        get_trace_id(),
                    )
                    err_msg = (
                        "Не удалось распознать аудио. Попробуй отправить сообщение текстом или повторить позже."
                        + _AUDIO_CRISIS_SAFETY_NOTICE
                    )
                    err_msg += _format_refund_notice(refunded_amt, refund_ok)
                    await message.answer(err_msg)
                finally:
                    try:
                        await waiting.delete()
                    except Exception:
                        pass
    except Exception:
        if debited_tokens > 0:
            await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
        if not persisted:
            release_telegram_message_claim(claim_key)
        raise


@router.message(Command("image"))
async def process_image_generation(message: Message, bot: Bot):
    actor_id = getattr(getattr(message, "from_user", None), "id", None)
    if not actor_id or not await user_has_permission(actor_id, AdminPermission.SYSTEM):
        logger.warning(
            "unauthorized_media_command command=/image user_id=%s trace_id=%s",
            actor_id,
            get_trace_id() or "-",
        )
        await message.answer("⛔️ Команда генерации изображений доступна только системным администраторам.")
        return
    prompt = (message.text or "").partition(" ")[2].strip()
    if not prompt:
        await message.answer("После /image напишите описание изображения.")
        return
    async with ai_typing_action(bot, message.chat.id, action="upload_photo"):
        waiting = await message.answer("Генерирую изображение…")
        start_ts = time.monotonic()
        try:
            result = await generate_image(prompt)
            latency_ms = int((time.monotonic() - start_ts) * 1000)
            await record_ai_attempt_log(
                user_id=actor_id,
                request_type="image_generation",
                provider="KIE",
                model="image_generation",
                status="success",
                latency_ms=latency_ms,
                diagnostics={"command": "/image", "prompt_chars": len(prompt), "result_bytes": len(result)},
                enforce_allowlist=not should_capture_ai_log_content(),
            )
            await message.answer_photo(BufferedInputFile(result, filename="kie_image.png"))
        except Exception as exc:
            latency_ms = int((time.monotonic() - start_ts) * 1000)
            err_cls, _ = classify_external_error(exc, provider="KIE")
            capture_raw = should_capture_ai_log_content()
            safe_err_msg = build_safe_error_summary(
                exc,
                error_classification=err_cls,
                provider="KIE",
                allow_raw=capture_raw,
            )
            safe_err_diag = build_safe_error_diagnostics(
                exc,
                provider="KIE",
                model="image_generation",
                error_classification=err_cls,
                extra={"command": "/image", "prompt_chars": len(prompt)},
            )
            logger.error(
                "KIE image generation failed user_id=%s latency_ms=%s error_category=%s error=%s",
                actor_id,
                latency_ms,
                err_cls,
                safe_err_msg,
            )
            await record_ai_attempt_log(
                user_id=actor_id,
                request_type="image_generation",
                provider="KIE",
                model="image_generation",
                status="error",
                latency_ms=latency_ms,
                error_type=type(exc).__name__,
                error_message=safe_err_msg,
                error_classification=err_cls,
                diagnostics=safe_err_diag,
                enforce_allowlist=not capture_raw,
            )
            await message.answer("⚠️ Не удалось сгенерировать изображение. Подробности записаны в технические логи.")
        finally:
            try:
                await waiting.delete()
            except Exception:
                pass


async def _process_chat_messages(
    message: Message,
    state: FSMContext,
    bot: Bot,
    *,
    pending_messages: list[str],
    claim_key: tuple[int, str, int, int, str] | None = None,
) -> None:
    messages_to_persist = [m for m in pending_messages if isinstance(m, str) and m.strip()]
    if not messages_to_persist:
        return

    user_id = message.from_user.id
    user_prompt = messages_to_persist[-1]
    combined_user_text = "\n\n".join(messages_to_persist)
    persisted = False
    debited_tokens = 0.0

    try:
        async with get_user_chat_lock(user_id):
            await touch_user_activity(user_id)
            if await handle_incoming_crisis_message(
                bot,
                user_id=user_id,
                chat_id=message.chat.id,
                user_text=combined_user_text,
                state=state,
                scope="topic",
                alert_metadata={"entry": "chat_text"},
                from_user=message.from_user,
                message_id=getattr(message, "message_id", None),
            ):
                return
            async with async_session_maker() as session:
                user = await session.get(User, user_id)
                if not user or not user.ai_disclaimer_accepted_at or (user.ai_disclaimer_version or 0) < 1:
                    disclaimer_payload: dict[str, object] = {
                        "topic_slug": (user.current_topic_slug or "free_session") if user else "free_session",
                        "chat_message": combined_user_text,
                    }
                    if len(messages_to_persist) > 1:
                        disclaimer_payload["chat_messages"] = list(messages_to_persist)
                    await check_and_request_ai_disclaimer(
                        bot,
                        user_id,
                        message.chat.id,
                        flow_type="topic",
                        payload=disclaimer_payload,
                    )
                    return

                if user.is_blocked:
                    await message.answer("⛔️ Ты заблокирован(а) администратором.")
                    await state.clear()
                    return

                current_slug = user.current_topic_slug or "free_session"
                topic_obj = await session.scalar(select(Topic).where(Topic.slug == current_slug))
                is_paid_topic = True if (topic_obj is None or topic_obj.is_paid) else False

                pay_conf = await session.get(PaymentConfig, 1)

                if is_paid_topic and not user.is_admin and pay_conf and pay_conf.mode != 'free':
                    if pay_conf.mode == 'subscription':
                        sub_conf = await session.get(SubscriptionConfig, 1)
                        if sub_conf is None or sub_conf.subscriptions_enabled:
                            user_sub = await session.scalar(
                                select(UserSubscription).where(UserSubscription.user_id == user_id)
                            )
                            effective_end = user_sub.end_date if user_sub else user.subscription_end
                            if not effective_end or normalize_msk_naive(effective_end) <= msk_now():
                                await message.answer(
                                    "❌ Твой доступ к образовательной программе истёк. Оформи доступ к программе, чтобы продолжить.",
                                    reply_markup=kb.payment_alert_keyboard(),
                                )
                                return

                    elif pay_conf.mode == 'token':
                        if not await _debit_user_tokens_atomic(
                            session,
                            bot,
                            user_id,
                            user,
                            pay_conf.cost_per_message,
                            pay_conf.low_balance_threshold,
                            message,
                            notify_low_balance=True,
                        ):
                            return
                        debited_tokens = round_tokens(pay_conf.cost_per_message)

                # Resolve immutable snapshot ONCE before any network awaits
                current_did = await get_active_topic_dialogue_id(
                    session, user_id, current_slug, default=user.current_dialogue_id or 1
                )
                snapshot = TopicContextSnapshot(
                    user_id=user_id,
                    topic_slug=current_slug,
                    dialogue_id=current_did,
                )
                user_name = (user.name or user.first_name or "пользователь").strip()

                current_msg_id = None
                persisted_user_msg_ids: list[int] = []
                for text_item in messages_to_persist:
                    user_msg_db = DBMessage(
                        user_id=snapshot.user_id,
                        dialogue_id=snapshot.dialogue_id,
                        role='user',
                        content=text_item,
                        topic_slug=snapshot.topic_slug,
                    )
                    session.add(user_msg_db)
                    await session.flush()
                    current_msg_id = user_msg_db.id
                    persisted_user_msg_ids.append(user_msg_db.id)
                await session.commit()
                persisted = True

            waiting_msg = await message.answer("⏳ ...")
            try:
                ai_kwargs: dict[str, object] = {
                    "current_message_id": current_msg_id,
                    "topic_slug": snapshot.topic_slug,
                    "dialogue_id": snapshot.dialogue_id,
                    "bot": bot,
                    "chat_id": message.chat.id,
                }
                if len(messages_to_persist) > 1:
                    ai_kwargs["alert_user_text"] = combined_user_text
                response_text = await get_ai_response_for_topic(
                    snapshot.user_id,
                    user_prompt,
                    user_name,
                    **ai_kwargs,
                )
                ai_failed = (not response_text) or is_ai_error_response(response_text)
                should_start_test = False
                if not ai_failed:
                    should_start_test, response_text = extract_test_start_directive(response_text)
            except Exception:
                await _delete_orphan_user_messages(persisted_user_msg_ids)
                if crisis_was_detected_in_turn(user_id):
                    await send_crisis_contacts_if_active(bot, user_id, message.chat.id)
                refunded_amt = 0.0
                refund_ok = True
                if debited_tokens > 0:
                    refund_ok = await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
                    refunded_amt = debited_tokens
                    debited_tokens = 0.0
                try:
                    err_msg = "⚠️ Не удалось сформировать ответ из-за временной ошибки. Попробуй отправить сообщение ещё раз."
                    err_msg += _format_refund_notice(refunded_amt, refund_ok)
                    await message.answer(err_msg)
                except Exception:
                    pass
                raise
            finally:
                try:
                    await waiting_msg.delete()
                except Exception:
                    pass

            if ai_failed:
                await _delete_orphan_user_messages(persisted_user_msg_ids)
                if crisis_was_detected_in_turn(user_id):
                    await send_crisis_contacts_if_active(bot, user_id, message.chat.id)
                refunded_amt = 0.0
                refund_ok = True
                if debited_tokens > 0:
                    refund_ok = await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
                    refunded_amt = debited_tokens
                    debited_tokens = 0.0
                err_user_msg = (
                    getattr(response_text, "user_message", None)
                    or "⚠️ Не удалось получить ответ — произошёл временный сбой сервиса. Попробуй отправить сообщение ещё раз чуть позже."
                )
                err_user_msg += _format_refund_notice(refunded_amt, refund_ok)
                await message.answer(err_user_msg)
                return

            crisis_active_after_ai = False
            async with async_session_maker() as session:
                if response_text:
                    ai_msg_db = DBMessage(
                        user_id=snapshot.user_id,
                        dialogue_id=snapshot.dialogue_id,
                        role='assistant',
                        content=response_text,
                        topic_slug=snapshot.topic_slug,
                    )
                    session.add(ai_msg_db)
                    await session.commit()
                crisis_active_after_ai = await is_crisis_active(session, snapshot.user_id)

            still_active = await _is_dialogue_still_active(
                snapshot.user_id, snapshot.topic_slug, snapshot.dialogue_id
            )
            if response_text:
                _last_send_delivered.set(True)
                _last_send_blocked.set(False)
                _last_send_error.set(None)
                await send_ai_response(
                    message.chat.id,
                    response_text,
                    bot,
                    state if still_active else None,
                    await kb.ai_response_keyboard_for_topic(snapshot.topic_slug, snapshot.dialogue_id),
                    user_id=snapshot.user_id,
                )
                if _last_send_delivered.get():
                    debited_tokens = 0.0
                elif debited_tokens > 0:
                    await _handle_undelivered_paid_response(
                        bot,
                        user_id=user_id,
                        debited_tokens=debited_tokens,
                        message=message,
                        claim_key=claim_key,
                    )
                    debited_tokens = 0.0
            elif debited_tokens > 0:
                await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
                debited_tokens = 0.0
            if should_start_test and not crisis_active_after_ai and still_active:
                await start_universal_test(
                    bot,
                    user_id,
                    state,
                    topic_slug=snapshot.topic_slug,
                    dialogue_id=snapshot.dialogue_id,
                    clear_state_on_unavailable=False,
                )
    except Exception:
        if debited_tokens > 0:
            await _refund_user_tokens_atomic(user_id, debited_tokens, bot=bot)
        if not persisted:
            release_telegram_message_claim(claim_key)
        raise


@router.message(UserStates.chatting, F.text, ~F.text.startswith('/'))
async def process_chat(message: Message, state: FSMContext, bot: Bot):
    if message.text == "❌ Выход":
        await touch_user_activity(message.from_user.id)
        await state.clear()
        await send_main_menu(message, bot=bot)
        return
    if not message.text or not message.text.strip():
        return

    claimed, claim_key = claim_telegram_message_once(
        bot,
        message,
        scope="chat_text",
        content_fingerprint=message.text,
    )
    if not claimed:
        return

    await _process_chat_messages(
        message,
        state,
        bot,
        pending_messages=[message.text],
        claim_key=claim_key,
    )


@router.callback_query(F.data == "ref_create_link")
async def ref_create_link(callback: CallbackQuery, bot: Bot):
    bot_info = await bot.get_me()
    link = f"https://t.me/{bot_info.username}?start={callback.from_user.id}"

    async with async_session_maker() as session:
        content = await session.get(Content, "referral_link_text")
        header_text = content.text_content if content and content.text_content else "Твоя ссылка для приглашения"
        if header_text in {
            "Ваша бонусная ссылка",
            "🎁 Получить бонус (Ваша ссылка)",
            "🎁 Получить бонус (Твоя ссылка)",
            "Твоя реферальная ссылка",
        }:
            header_text = "Твоя ссылка для приглашения"

    safe_header = html.escape(header_text)
    safe_link = html.escape(link)

    msg_text = (
        f"🔗 <b>{safe_header}</b>\n\n"
        f"Скопируй ссылку:\n"
        f"<code>{safe_link}</code>\n\n"
        f"<b>Шаблоны сообщений для отправки друзьям:</b>\n\n"
        f"1️⃣ <i>«Привет! Делюсь ботом с медитациями и практиками от Виталия Наумова. Держи ссылку: {safe_link}»</i>\n\n"
        f"2️⃣ <i>«Попробуй практику осознанности в этом боте, очень помогает перезагрузиться: {safe_link}»</i>"
    )

    await callback.message.answer(
        msg_text,
        parse_mode="HTML",
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )
    await callback.answer()


@router.callback_query(F.data == "ref_balance")
async def ref_balance(callback: CallbackQuery):
    async with async_session_maker() as session:
        user = await session.get(User, callback.from_user.id)
        balance = user.referral_balance if user and user.referral_balance else 0
        reserved = await get_active_reserved_points(session, callback.from_user.id)
    available = max(0, balance - reserved)
    text = f"💰 Твой баланс: {balance} баллов."
    if reserved > 0:
        text += f"\n⏳ Зарезервировано в неоплаченных заказах: {reserved} баллов (доступно: {available})."
    await callback.message.answer(text)
    await callback.answer()


@router.callback_query(F.data == "ref_who_invited")
async def ref_who_invited(callback: CallbackQuery):
    async with async_session_maker() as session:
        user = await session.get(User, callback.from_user.id)
        if user and user.referrer_id:
            referrer = await session.get(User, user.referrer_id)
            text = f"Тебя пригласил(а): @{referrer.username}" if referrer and referrer.username else f"ID пригласившего: {user.referrer_id}"
        else:
            text = "Ты пришел(ла) самостоятельно."
    await callback.message.answer(text)
    await callback.answer()


@router.callback_query(F.data.startswith("ref_view_list_"))
async def ref_view_list(callback: CallbackQuery):
    page = int(callback.data.split("_")[-1])
    async with async_session_maker() as session:
        offset = page * 10
        refs = await session.execute(
            select(User).where(User.referrer_id == callback.from_user.id).limit(10).offset(offset))
        refs = refs.scalars().all()

    if not refs:
        await callback.message.answer("Рефералов пока нет или это конец списка.")
        return await callback.answer()

    text = "👥 Твои рефералы:\n"
    for r in refs:
        display_name = r.first_name or f"Пользователь {r.id}"
        username_part = f" (@{r.username})" if r.username else ""
        text += f"- {display_name}{username_part}\n"

    await callback.message.answer(text)
    await callback.answer()


# --- ADMIN PANEL ---

@router.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext):
    # СБРОС СОСТОЯНИЯ ПРИ ВХОДЕ В АДМИНКУ
    await state.clear()

    if not await require_permission(message, AdminPermission.PANEL, state=state):
        return
    role = await get_admin_role(message.from_user.id)
    await message.answer("Админ-панель", reply_markup=kb.admin_panel_keyboard(role))


@router.callback_query(F.data == "admin_panel")
async def admin_panel_cb(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.PANEL, state=state):
        return
    await _clear_admin_navigation_state(state)
    role = await get_admin_role(callback.from_user.id)
    await send_smart_content(callback, "Админ-панель", None, kb.admin_panel_keyboard(role))
    await callback.answer()


@router.callback_query(F.data.startswith("admin_section_"))
async def admin_section_menu(callback: CallbackQuery, state: FSMContext | None = None):
    section_key = callback.data.removeprefix("admin_section_")
    if section_key == "clients":
        if not await require_permission(callback, AdminPermission.CLIENTS, state=state):
            return
        await admin_clients_list(callback, state, parent_callback="admin_panel")
        return
    if section_key == "admins":
        if not await require_permission(callback, AdminPermission.ADMIN_MANAGEMENT, state=state):
            return
        await admin_manage_admins(callback, state)
        return
    if section_key == "payments":
        if not await require_permission(callback, AdminPermission.PAYMENTS, state=state):
            return
        await admin_payment_settings(callback, state)
        return
    section_config = {
        "ai": (
            "🤖 <b>ИИ и знания</b>\n\nНастройки ИИ, провайдеры, модели, темы диалогов и база знаний.",
            kb.admin_ai_section_keyboard,
            AdminPermission.CONTENT,
        ),
        "content": (
            "✏️ <b>Контент и программы</b>\n\nТексты, медиа, воронка, привычки, дневник и тестовые программы.",
            kb.admin_content_section_keyboard,
            AdminPermission.CONTENT,
        ),
        "automation": (
            "⚙️ <b>Автоматизации</b>\n\n"
            "Все автоматические напоминания, уведомления, цепочки и рассылки бота.\n"
            "Выберите нужную категорию:",
            kb.admin_automation_section_keyboard,
            AdminPermission.SYSTEM,
        ),
        "logs": (
            "📋 <b>Логи</b>\n\nОбщие логи и запросы к ИИ.",
            kb.admin_logs_section_keyboard,
            AdminPermission.SYSTEM,
        ),
    }
    config = section_config.get(section_key)
    if config is None:
        await callback.answer("Раздел не найден.", show_alert=True)
        return
    text, keyboard_factory, permission = config
    if not await require_permission(callback, permission, state=state):
        return
    await _clear_admin_navigation_state(state)
    role = await get_admin_role(callback.from_user.id)
    await send_smart_content(callback, text, None, keyboard_factory(role))
    await callback.answer()


@router.message(Command("help"))
async def cmd_help(message: Message):
    if not await require_permission(message, AdminPermission.SYSTEM):
        return

    parts = [
        # Часть 1: Воронка + AI
        (
            "📖 <b>Инструкция по настройке бота (1/4)</b>\n\n"
            "Для входа в админку отправь /admin\n"
            "Для вызова этой инструкции отправь /help\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "🌀 <b>ВОРОНКА ГИПНОСЕССИЙ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Это главная фишка бота. Пользователь нажимает «Практика», "
            "выбирает медитацию, слушает аудио, описывает свои ощущения, "
            "ИИ анализирует его рефлексию, а потом бот мягко предлагает "
            "записаться на стратегическую сессию.\n\n"
            "<b>Этапы воронки:</b>\n"
            "1. Вступление (рассказ про метод)\n"
            "2. Выбор медитации\n"
            "3. Карточка медитации\n"
            "4. Прослушивание аудио\n"
            "5. Рефлексия (пользователь описывает ощущения)\n"
            "6. ИИ разбор рефлексии\n"
            "7. Рассказ про метод Виталия\n"
            "8. Предложение стратегической сессии\n"
            "9. FAQ по сессии\n"
            "10. Работа с возражениями через ИИ\n"
            "11. Переход на лендинг для оплаты\n\n"
            "<b>Как настроить:</b>\n"
            "Админка → Воронка гипносессий → добавлять медитации "
            "(аудиофайл + описание), редактировать тексты этапов, "
            "настраивать напоминания для тех кто бросил.\n"
            "Все тексты воронки находятся в разделе «Контент» → «Гипно-медитации и воронка».\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "🧠 <b>AI ТЕМЫ И ПРОМПТЫ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "В боте 8 AI режимов:\n"
            "• <b>Свободная сессия</b> общение с ИИ как с терапевтом\n"
            "• <b>Диагностика + сессия</b> вопросы и разбор\n"
            "• <b>Экспресс диагностика</b> быстрый разбор\n"
            "• <b>Дневник саморефлексии</b> ведение дневника\n"
            "• <b>Привычки</b> поддержка при формировании\n"
            "• <b>Разбор гипносессии</b> анализ после медитации\n"
            "• <b>Стратегическая сессия</b> продающий диалог\n"
            "• <b>Возражения</b> работа с сомнениями\n\n"
            "Промпты меняются в Админка → AI Темы и Промпты. "
            "Там же можно сделать тему платной.\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "🤖 <b>НАСТРОЙКИ AI</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Три провайдера: OpenAI, DeepSeek и KIE. Переключаются одной кнопкой.\n\n"
            "KIE поддерживает чат, анализ фото, транскрибацию аудио, генерацию и редактирование изображений. "
            "Для каждого сценария модель выбирается отдельно в «Провайдеры и модели».\n\n"
            "<b>Память диалога:</b>\n"
            "• «Начало» сколько первых сообщений бот помнит всегда\n"
            "• «Контекст» сколько последних сообщений держит в памяти\n\n"
            "Без API ключа ИИ работать не будет!"
        ),

        # Часть 2: Оплата + Контент
        (
            "📖 <b>Инструкция (2/4)</b>\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "💳 <b>НАСТРОЙКИ ОПЛАТЫ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Три режима:\n"
            "• <b>Бесплатный</b> всё бесплатно, кошелёк скрыт\n"
            "• <b>По подписке</b> доступ по подписке. Создаёшь тарифы "
            "(например «1 месяц за 990₽»), пользователь платит через "
            "Telegram Stars и получает доступ на N дней\n"
            "• <b>Оплата за сообщения</b> оплата за каждое сообщение. Пополняет "
            "баланс, за каждый ответ ИИ списываются токены\n\n"
            "<b>Демо период:</b> бесплатный доступ для новых. 0 = отключён.\n\n"
            "Провайдеры оплаты настраиваются через BotFather.\n"
            "Текст «О подписке» меняется в «Контент» → «Подписка».\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "✏️ <b>КОНТЕНТ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Здесь настраиваются ВСЕ тексты и кнопки бота.\n\n"
            "Категории:\n"
            "• <b>Главная</b> приветствие, привычки, подписка\n"
            "• <b>Виталий</b> текст «О Виталии», ссылки на консультацию\n"
            "• <b>Клуб</b> закрытый клуб, рефералка, чат, материалы\n"
            "• <b>Доп. кнопки</b> Академия, Богатое мышление, Трансформации\n"
            "• <b>AI</b> вопросы для диагностики\n"
            "• <b>Книги</b> библиотека книг\n\n"
            "У каждого элемента: текст, медиа (фото/видео), ссылка для кнопки.\n\n"

            "⚠️ <b>Важно про кнопки:</b>\n"
            "Для каждой кнопки отдельно задаются надпись и ссылка или действие. "
            "Проверьте, что ссылка ведёт на нужную страницу, а не осталась примером. "
            "\n\n"
            "<b>Заполни в первую очередь:</b>\n"
            "• кнопка «Задать вопрос Виталию»\n"
            "• кнопка канала Виталия\n"
            "• кнопка чата закрытого клуба\n"
            "• кнопка записи на консультацию\n"
            "• кнопка формы спикерства"
        ),

        # Часть 3: Привычки, рефералка, база знаний, рассылка, клиенты
        (
            "📖 <b>Инструкция (3/4)</b>\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "🧘 <b>ПРИВЫЧКИ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Пользователь выбирает привычку (или создаёт свою), "
            "ставит время, бот каждый день присылает напоминание. "
            "Можно настроить серии дней и награды.\n\n"
            "В админке: шаблоны привычек, геймификация (дни цикла, "
            "награды, окно выполнения, текст победы и прерванной серии), платность.\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "🤝 <b>РЕФЕРАЛЬНАЯ ПРОГРАММА</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Пользователь создаёт ссылку приглашение. "
            "Когда по ней кто-то приходит, пригласивший получает баллы. "
            "Баллы за приглашение настраиваются в админке → Настройки Рефералки.\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "📚 <b>БАЗА ЗНАНИЙ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Загружай файлы (TXT, PDF, DOCX), бот разбирает текст "
            "и использует его при ответах ИИ. Это помогает дать ИИ материалы проекта.\n"
            "Для индексации нужен ключ OpenAI.\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "✉️ <b>РАССЫЛКА</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Отправляет сообщение ВСЕМ пользователям бота.\n"
            "Можно: текст, фото/видео, кнопка со ссылкой.\n\n"
            "⚠️ Если есть фото/видео, текст макс 1024 символа. "
            "Если длиннее, бот отправит медиа и текст отдельно.\n"
            "Перед отправкой покажет превью.\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "👥 <b>КЛИЕНТЫ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Список всех пользователей. В карточке: ID, имя, пол, баланс, "
            "подписка, сообщения, воронка, привычки, лендинг.\n\n"
            "Можно блокировать, смотреть историю, состояние воронки.\n\n"
            "<b>Сбросы для тестирования:</b>\n"
            "В карточке клиента кнопка «Сбросы». Можно сбросить: "
            "воронку, диалог, подписку, баланс, привычки, напоминания, "
            "лендинг, имя и пол. По отдельности или всё сразу. "
            "Удобно чтобы тестить бота с одного аккаунта."
        ),

        # Часть 4: Напоминания, вебхук, логи, админы, быстрый старт
        (
            "📖 <b>Инструкция (4/4)</b>\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "🔔 <b>НАПОМИНАНИЯ НЕАКТИВНЫМ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Если пользователь давно не писал, бот пришлёт напоминание. "
            "Настраивается интервал первого и последующих (в часах).\n"
            "Настройки и тексты доступны в «Автоматизации» → «Напоминания неактивным», "
            "а также в «Контент» → «Главное меню / Старт».\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "🌐 <b>WEBHOOK ЛЕНДИНГА</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Принимает оплаты с внешнего лендинга. Когда клиент "
            "платит на сайте, бот уведомляет клиента и вас.\n"
            "Настройки: Настройки Оплаты → Webhook лендинга.\n"
            "После изменений перезапустить бота.\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "📋 <b>ЛОГИ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Просмотр и скачивание:\n"
            "• Общий лог (всё подряд)\n"
            "• Ошибки\n"
            "• Воронка\n"
            "• AI (запросы к нейросети)\n"
            "• Платежи\n"
            "• Webhook (уведомления с лендинга)\n"
            "• Индексация базы знаний\n"
            "Хранятся 7 дней.\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "👥 <b>АДМИНИСТРАТОРЫ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "Добавляй других админов по Telegram ID. "
            "Главного владельца удалить нельзя.\n\n"

            "━━━━━━━━━━━━━━━━━━━━\n"
            "⚡️ <b>БЫСТРЫЙ СТАРТ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n\n"
            "1. Добавь API-ключ OpenAI в разделе «Настройки ИИ»\n"
            "2. Проверь названия и ссылки кнопок в разделе «Контент» → «Меню и разделы»\n"
            "3. Отредактируй приветствие в разделе «Контент» → «Главное меню / Старт»\n"
            "4. Добавь медитации в воронку\n"
            "5. Настрой оплату (или оставь режим «Бесплатный»)\n"
            "6. Протестируй на себе (Сбросы в карточке клиента)\n"
            "7. Запусти рассылку или раздай ссылку"
        ),
    ]

    for part in parts:
        await message.answer(part, parse_mode='HTML')


@router.callback_query(F.data == "admin_logs")
async def admin_logs(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    await _clear_admin_navigation_state(state)
    await callback.answer()
    await send_smart_content(callback, "📋 <b>Логи</b>\nВыберите файл для просмотра.", None, admin_logs_keyboard())


@router.callback_query(F.data.startswith("admin_log_view_"))
async def admin_log_view(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return

    await _clear_admin_navigation_state(state)
    log_key = callback.data.replace("admin_log_view_", "", 1)
    if log_key not in LOG_FILES:
        await callback.answer("Лог не найден", show_alert=True)
        return

    label, path = LOG_FILES[log_key]
    tail_text = read_log_tail(path)
    text = (
        f"📄 <b>{label}</b>\n\n"
        f"<pre>{html.escape(tail_text)}</pre>"
    )
    await callback.answer()
    await send_smart_content(callback, text, None, admin_log_view_keyboard(log_key))


@router.callback_query(F.data.startswith("admin_log_download_"))
async def admin_log_download(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return

    await _clear_admin_navigation_state(state)
    log_key = callback.data.replace("admin_log_download_", "", 1)
    if log_key not in LOG_FILES:
        await callback.answer("Лог не найден", show_alert=True)
        return

    label, path = LOG_FILES[log_key]
    if not path.exists():
        await callback.answer("Файл ещё не создан", show_alert=True)
        return

    file_size = path.stat().st_size
    truncated = file_size > MAX_LOG_DOWNLOAD_BYTES
    with path.open("rb") as fh:
        if truncated:
            fh.seek(file_size - MAX_LOG_DOWNLOAD_BYTES)
            raw_bytes = fh.read()
            nl_pos = raw_bytes.find(b"\n")
            if nl_pos != -1:
                raw_bytes = raw_bytes[nl_pos + 1:]
        else:
            raw_bytes = fh.read()
    sanitized_text = sanitize_secret_values(raw_bytes.decode("utf-8", errors="replace"))
    if truncated:
        sanitized_text = f"[TRUNCATED: показаны последние {MAX_LOG_DOWNLOAD_BYTES // (1024 * 1024)} MB файла]\n" + sanitized_text
    file_data = sanitized_text.encode("utf-8")
    input_file = BufferedInputFile(file_data, filename=path.name)
    await callback.answer()
    caption = f"📄 {label} (хвост {MAX_LOG_DOWNLOAD_BYTES // (1024 * 1024)} MB)" if truncated else f"📄 {label}"
    await callback.message.answer_document(input_file, caption=caption)


@router.callback_query(F.data == "admin_content_list")
async def admin_content_list(event, state: FSMContext | None = None):
    if hasattr(event, "from_user") and not await is_admin_actor(event.from_user.id):
        if isinstance(event, CallbackQuery):
            await event.answer("⛔️ Доступ запрещён.", show_alert=True)
        elif isinstance(event, Message):
            await event.answer("⛔️ Доступ запрещён.")
        return
    await _clear_admin_navigation_state(state)
    builder = kb.InlineKeyboardBuilder()
    builder.button(text="🧭 Меню и разделы", callback_data="admin_menu_sections")
    builder.button(text="📂 Главное меню / Старт", callback_data="admin_cat_main")
    builder.button(text="📂 Гипно-медитации и воронка", callback_data="admin_cat_funnel")
    builder.button(text="📂 Дневник", callback_data="admin_cat_journal")
    builder.button(text="📂 Привычки", callback_data="admin_cat_habits")
    builder.button(text="📂 Подписка", callback_data="admin_cat_subscription")
    builder.button(text="📂 Расширенное меню", callback_data="admin_cat_extended")
    builder.button(text="📂 Виталий Наумов", callback_data="admin_cat_vitaly")
    builder.button(text="📂 Закрытый клуб", callback_data="admin_cat_club")
    builder.button(text="📂 Книги (Библиотека)", callback_data="admin_cat_books")
    builder.button(text="📂 Доп. разделы (Академия и др.)", callback_data="admin_cat_extra")
    builder.button(text="📂 AI Диагностика", callback_data="admin_cat_ai")

    builder.button(text="⬅️ Назад", callback_data="admin_section_content")
    builder.adjust(1)

    await send_smart_content(
        event,
        "🛠 <b>Контент</b>\n\n"
        "Здесь меняются тексты, медиа и ссылки, которые видят пользователи.\n"
        "Для названий и порядка кнопок откройте «Меню и разделы».\n\n"
        "Откройте нужный раздел ниже:",
        None,
                             builder.as_markup())
    if isinstance(event, CallbackQuery):
        await event.answer()


def _menu_admin_back_keyboard(button_id: int):
    builder = kb.InlineKeyboardBuilder()
    builder.button(text="⬅️ Назад к кнопке", callback_data=f"admin_menu_button:{button_id}")
    builder.adjust(1)
    return builder.as_markup()


async def _menu_admin_allowed(user_id: int) -> bool:
    return await is_admin_actor(user_id)


_MENU_EDITOR_STATES = {
    AdminStates.menu_button_label.state,
    AdminStates.menu_button_action.state,
    AdminStates.menu_button_order.state,
}


async def _clear_menu_editor_state(state: FSMContext | None):
    if state is not None and await state.get_state() in _MENU_EDITOR_STATES:
        await state.clear()


@router.callback_query(F.data == "admin_menu_sections")
async def admin_menu_sections(callback: CallbackQuery, state: FSMContext | None = None):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        sections = (await session.scalars(
            select(MenuSection).order_by(MenuSection.order_num.asc(), MenuSection.key.asc())
        )).all()
    builder = kb.InlineKeyboardBuilder()
    for section in sections:
        builder.button(text=section.title, callback_data=f"admin_menu_section:{section.key}")
    builder.button(text="⬅️ Назад к контенту", callback_data="admin_content_list")
    builder.adjust(1)
    await send_smart_content(
        callback,
        "🧭 <b>Меню и разделы</b>\n\nВыбери раздел. Здесь можно переименовать кнопки, скрыть их и вернуть обратно.",
        None,
        builder.as_markup(),
    )
    await callback.answer()


@router.callback_query(F.data.startswith("admin_menu_section_move:"))
async def admin_menu_section_move(callback: CallbackQuery, state: FSMContext | None = None):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    _, section_key, direction = callback.data.split(":", 2)
    async with async_session_maker() as session:
        sections = list((await session.scalars(
            select(MenuSection).order_by(MenuSection.order_num.asc(), MenuSection.key.asc())
        )).all())
        index = next((idx for idx, item in enumerate(sections) if item.key == section_key), -1)
        neighbor = index - 1 if direction == "up" else index + 1
        if 0 <= index < len(sections) and 0 <= neighbor < len(sections):
            sections[index].order_num, sections[neighbor].order_num = sections[neighbor].order_num, sections[index].order_num
            await session.commit()
    await admin_menu_sections(callback, state=state)


@router.callback_query(F.data.startswith("admin_menu_section:"))
async def admin_menu_section(callback: CallbackQuery, state: FSMContext | None = None):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await _clear_admin_navigation_state(state)
    section_key = callback.data.split(":", 1)[1]
    if section_key == "books":
        async with async_session_maker() as session:
            await sync_book_menu_buttons(session)
            await session.commit()
    async with async_session_maker() as session:
        section = await session.get(MenuSection, section_key)
        buttons = (await session.scalars(
            select(MenuButton).where(MenuButton.section_key == section_key).order_by(MenuButton.order_num.asc(), MenuButton.id.asc())
        )).all()
        if section_key == "books":
            book_ids = set((await session.scalars(select(Book.id))).all())
            buttons = [
                button for button in buttons
                if button.source_type != "book" or button.source_id in book_ids
            ]
        display_labels = {}
        for button in buttons:
            label = button.label
            if button.content_key and not button.label_override:
                content = await session.get(Content, button.content_key)
                if content and content.button_text:
                    label = content.button_text
            display_labels[button.id] = label
    if not section:
        await callback.answer("Раздел не найден", show_alert=True)
        return
    builder = kb.InlineKeyboardBuilder()
    for button in buttons:
        status = "👁" if button.enabled else "🙈"
        builder.button(text=f"{status} {display_labels[button.id]}", callback_data=f"admin_menu_button:{button.id}")
    if section_key != "funnel_crisis":
        section_action = "🙈 Скрыть раздел" if section.enabled else "👁 Показать раздел"
        builder.button(text=section_action, callback_data=f"admin_menu_section_toggle:{section.key}")
    builder.button(text="⬅️ К разделам", callback_data="admin_menu_sections")
    builder.adjust(1)
    section_status = (
        "Экран помощи всегда доступен"
        if section_key == "funnel_crisis"
        else ("Раздел виден клиентам" if section.enabled else "Раздел скрыт от клиентов")
    )
    await send_smart_content(
        callback,
        f"🧩 <b>{html.escape(section.title)}</b>\n\n{section_status}.\nВыбери кнопку:",
        None,
        builder.as_markup(),
    )
    await callback.answer()


@router.callback_query(F.data.startswith("admin_menu_section_toggle:"))
async def admin_menu_section_toggle(callback: CallbackQuery, state: FSMContext | None = None):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    section_key = callback.data.split(":", 1)[1]
    if section_key == "funnel_crisis":
        await callback.answer("Экран помощи нельзя отключить.", show_alert=True)
        return
    blocked_last_root = False
    section_not_found = False
    async with _menu_section_toggle_lock:
        async with async_session_maker() as session:
            if section_key in _ROOT_MENU_SECTION_KEYS:
                sections = list((await session.scalars(
                    select(MenuSection)
                    .where(MenuSection.key.in_(_ROOT_MENU_SECTION_KEYS))
                    .order_by(MenuSection.key.asc())
                    .with_for_update()
                )).all())
                section_by_key = {section.key: section for section in sections}
                section = section_by_key.get(section_key)
                if section is None:
                    section_not_found = True
                else:
                    counterpart_key = next(
                        key for key in _ROOT_MENU_SECTION_KEYS if key != section_key
                    )
                    counterpart = section_by_key.get(counterpart_key)
                    if section.enabled and (counterpart is None or not counterpart.enabled):
                        blocked_last_root = True
                    else:
                        section.enabled = not section.enabled
                        await session.commit()
            else:
                result = await session.execute(
                    update(MenuSection)
                    .where(MenuSection.key == section_key)
                    .values(enabled=~MenuSection.enabled)
                )
                if not result.rowcount:
                    section_not_found = True
                else:
                    await session.commit()

    if section_not_found:
        await callback.answer("Раздел не найден", show_alert=True)
        return
    if blocked_last_root:
        await callback.answer(
            "Нельзя выключить оба основных меню. Оставьте включённым главное или расширенное меню.",
            show_alert=True,
        )
        return
    await admin_menu_section(
        callback.model_copy(update={"data": f"admin_menu_section:{section_key}"}),
        state=state,
    )


async def _get_menu_button_view(button_id: int):
    async with async_session_maker() as session:
        button = await session.get(MenuButton, button_id)
        if not button:
            return None
        buttons = list((await session.scalars(
            select(MenuButton)
            .where(MenuButton.section_key == button.section_key)
            .order_by(MenuButton.order_num.asc(), MenuButton.id.asc())
        )).all())
        position = next((index for index, item in enumerate(buttons) if item.id == button.id), None)
        if position is None:
            return None
        label = button.label
        if button.content_key and not button.label_override:
            content = await session.get(Content, button.content_key)
            if content and content.button_text:
                label = content.button_text
        topic = await session.scalar(select(Topic).where(Topic.slug == button.topic_slug)) if button.topic_slug else None
        return {
            "id": button.id,
            "section_key": button.section_key,
            "label": label,
            "enabled": bool(button.enabled),
            "position": position + 1,
            "total": len(buttons),
            "topic_slug": topic.slug if topic else None,
            "topic_name": topic.name if topic else None,
            "topic_paid": bool(topic.is_paid) if topic else None,
        }


def _menu_button_editor_keyboard(view: dict):
    builder = kb.InlineKeyboardBuilder()
    builder.button(text="✏️ Переименовать", callback_data=f"admin_menu_button_label:{view['id']}")
    if view["section_key"] == "thematic":
        builder.button(text="🧠 Выбрать ИИ-тему", callback_data=f"admin_menu_button_topic:{view['id']}")
    if view["section_key"] != "funnel_crisis":
        builder.button(text="🔗 Изменить ссылку или действие", callback_data=f"admin_menu_button_action:{view['id']}")
    builder.button(text="🔢 Изменить порядок", callback_data=f"admin_menu_button_order:{view['id']}")
    if view["section_key"] != "funnel_crisis":
        toggle_text = "🙈 Скрыть" if view["enabled"] else "👁 Показать"
        builder.button(text=toggle_text, callback_data=f"admin_menu_button_toggle:{view['id']}")
    builder.button(text="⬆️ Выше", callback_data=f"admin_menu_button_move:{view['id']}:up")
    builder.button(text="⬇️ Ниже", callback_data=f"admin_menu_button_move:{view['id']}:down")
    builder.button(text="⬅️ Назад к списку", callback_data=f"admin_menu_section:{view['section_key']}")
    builder.adjust(1)
    return builder.as_markup()


def _menu_button_editor_text(view: dict):
    status = "👁 Видна клиенту" if view["enabled"] else "🙈 Скрыта от клиентов"
    if view["section_key"] == "funnel_crisis":
        return (
            f"🔘 <b>{html.escape(view['label'])}</b>\n\n"
            "🔒 Экран помощи всегда показывает одну кнопку возврата в главное меню.\n"
            "Её действие и доступность закреплены системой.\n"
            f"Позиция: {view['position']} из {view['total']}."
        )
    topic_info = (
        f"ИИ-тема: <b>{html.escape(view['topic_name'])}</b> · "
        f"<code>{html.escape(view['topic_slug'])}</code> · "
        f"{'платная' if view['topic_paid'] else 'бесплатная'}.\n"
        if view.get("topic_slug") else "ИИ-тема не выбрана: используется прежний callback.\n"
    )
    return (
        f"🔘 <b>{html.escape(view['label'])}</b>\n\n"
        f"{status}.\n"
        f"{topic_info}"
        f"Позиция: {view['position']} из {view['total']}."
    )


async def _send_menu_button_editor_message(message: Message, button_id: int):
    view = await _get_menu_button_view(button_id)
    if not view:
        await message.answer("Кнопка не найдена. Открой меню ещё раз.")
        return False
    await message.answer(
        _menu_button_editor_text(view),
        parse_mode="HTML",
        reply_markup=_menu_button_editor_keyboard(view),
    )
    return True


@router.callback_query(F.data.startswith("admin_menu_button:"))
async def admin_menu_button(
    callback: CallbackQuery,
    state: FSMContext | None = None,
    *,
    answer: bool = True,
):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await _clear_admin_navigation_state(state)
    try:
        button_id = int(callback.data.split(":", 1)[1])
    except (TypeError, ValueError, IndexError):
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    view = await _get_menu_button_view(button_id)
    if not view:
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    await send_smart_content(
        callback,
        _menu_button_editor_text(view),
        None,
        _menu_button_editor_keyboard(view),
    )
    if answer:
        await callback.answer()


@router.callback_query(F.data.startswith("admin_menu_button_topic:"))
async def admin_menu_button_topic_picker(callback: CallbackQuery):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        button_id = int(callback.data.split(":", 1)[1])
    except (TypeError, ValueError, IndexError):
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    async with async_session_maker() as session:
        button = await session.get(MenuButton, button_id)
        topics = (await session.scalars(
            select(Topic).where(Topic.system_prompt.is_not(None)).order_by(Topic.name.asc(), Topic.slug.asc())
        )).all()
    if not button or button.section_key != "thematic":
        await callback.answer("Выбор темы доступен только для тематических кнопок.", show_alert=True)
        return
    visible_topics = [
        t
        for t in filter_visible_admin_topics(topics, keep_slug=button.topic_slug)
        if t.slug != "journal_note" or t.slug == button.topic_slug
    ]
    builder = InlineKeyboardBuilder()
    for topic in visible_topics:
        marker = "✅ " if topic.slug == button.topic_slug else ""
        paid = "платная" if topic.is_paid else "бесплатная"
        builder.button(
            text=f"{marker}{topic.name} · {topic.slug} · {paid}",
            callback_data=f"admin_menu_button_topic_set:{button_id}:{topic.slug}",
        )
    builder.button(text="↩️ Оставить прежний callback", callback_data=f"admin_menu_button_topic_clear:{button_id}")
    builder.button(text="⬅️ Назад к кнопке", callback_data=f"admin_menu_button:{button_id}")
    builder.adjust(1)
    await send_smart_content(callback, "Выберите существующую ИИ-тему для этой кнопки:", None, builder.as_markup())
    await callback.answer()


async def _set_thematic_button_topic(callback: CallbackQuery, button_id: int, topic_slug: str | None):
    async with async_session_maker() as session:
        button = await session.get(MenuButton, button_id)
        topic = await session.scalar(select(Topic).where(Topic.slug == topic_slug)) if topic_slug else None
        if not button or button.section_key != "thematic" or (topic_slug and not topic):
            await callback.answer("Кнопка или тема не найдены.", show_alert=True)
            return
        button.topic_slug = topic.slug if topic else None
        await session.commit()
    await admin_menu_button(
        callback.model_copy(update={"data": f"admin_menu_button:{button_id}"}),
        answer=False,
    )
    await callback.answer("ИИ-тема сохранена")


@router.callback_query(F.data.startswith("admin_menu_button_topic_set:"))
async def admin_menu_button_topic_set(callback: CallbackQuery):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        _, button_id, topic_slug = callback.data.split(":", 2)
        await _set_thematic_button_topic(callback, int(button_id), topic_slug)
    except (TypeError, ValueError, IndexError):
        await callback.answer("Некорректный выбор темы.", show_alert=True)


@router.callback_query(F.data.startswith("admin_menu_button_topic_clear:"))
async def admin_menu_button_topic_clear(callback: CallbackQuery):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        button_id = int(callback.data.split(":", 1)[1])
        await _set_thematic_button_topic(callback, button_id, None)
    except (TypeError, ValueError, IndexError):
        await callback.answer("Кнопка не найдена.", show_alert=True)


async def _move_menu_button(button_id: int, direction: str):
    async with async_session_maker() as session:
        button = await session.get(MenuButton, button_id)
        if not button:
            return None
        buttons = list((await session.scalars(
            select(MenuButton)
            .where(MenuButton.section_key == button.section_key)
            .order_by(MenuButton.order_num.asc(), MenuButton.id.asc())
        )).all())
        current_index = next((index for index, item in enumerate(buttons) if item.id == button_id), None)
        if current_index is None:
            return None
        neighbor_index = current_index - 1 if direction == "up" else current_index + 1
        if not 0 <= neighbor_index < len(buttons):
            return button.section_key, False
        buttons[current_index], buttons[neighbor_index] = buttons[neighbor_index], buttons[current_index]
        for index, item in enumerate(buttons):
            item.order_num = index
        await session.commit()
        return button.section_key, True


@router.callback_query(F.data.startswith("admin_menu_button_move:"))
async def admin_menu_button_move(callback: CallbackQuery, state: FSMContext | None = None):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        _, button_id_value, direction = callback.data.split(":", 2)
        button_id = int(button_id_value)
    except (TypeError, ValueError, IndexError):
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    if direction not in {"up", "down"}:
        await callback.answer("Действие недоступно", show_alert=True)
        return
    result = await _move_menu_button(button_id, direction)
    if result is None:
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    _, moved = result
    await admin_menu_button(
        callback.model_copy(update={"data": f"admin_menu_button:{button_id}"}),
        state=state,
        answer=False,
    )
    if moved:
        await callback.answer()
    elif direction == "up":
        await callback.answer("Кнопка уже сверху.", show_alert=True)
    else:
        await callback.answer("Кнопка уже снизу.", show_alert=True)


@router.callback_query(F.data.startswith("admin_menu_button_toggle:"))
async def admin_menu_button_toggle(callback: CallbackQuery, state: FSMContext | None = None):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        button_id = int(callback.data.split(":", 1)[1])
    except (TypeError, ValueError, IndexError):
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    async with async_session_maker() as session:
        button = await session.get(MenuButton, button_id)
        if not button:
            await callback.answer("Кнопка не найдена", show_alert=True)
            return
        if button.section_key == "funnel_crisis":
            await callback.answer("Кнопку возврата нельзя скрыть.", show_alert=True)
            return
        if not button.enabled and button.source_type == "book":
            book = await session.get(Book, button.source_id)
            if not book:
                await callback.answer("Книга удалена. Кнопка оставлена выключенной.", show_alert=True)
                return
            duplicate = await session.scalar(select(MenuButton.id).where(
                MenuButton.section_key == "books",
                MenuButton.source_type == "book",
                MenuButton.source_id == button.source_id,
                MenuButton.enabled == True,
                MenuButton.id != button.id,
            ))
            if duplicate:
                await callback.answer("Эта книга уже есть в меню.", show_alert=True)
                return
        result = await session.execute(
            update(MenuButton)
            .where(MenuButton.id == button_id)
            .values(enabled=~MenuButton.enabled)
        )
        if not result.rowcount:
            await callback.answer("Кнопка не найдена", show_alert=True)
            return
        try:
            await session.commit()
        except IntegrityError:
            await session.rollback()
            await callback.answer("Кнопка уже изменяется в другом запросе.", show_alert=True)
            return
    await admin_menu_button(callback, state=state)


@router.callback_query(F.data.startswith("admin_menu_button_label:"))
async def admin_menu_button_label_start(callback: CallbackQuery, state: FSMContext):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        button_id = int(callback.data.split(":", 1)[1])
    except (TypeError, ValueError, IndexError):
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    await state.set_state(AdminStates.menu_button_label)
    await state.update_data(menu_button_id=button_id)
    await callback.message.answer(
        "Напиши новое понятное название кнопки.",
        reply_markup=_menu_admin_back_keyboard(button_id),
    )
    await callback.answer()


@router.message(AdminStates.menu_button_label, F.text)
async def admin_menu_button_label_save(message: Message, state: FSMContext):
    if not await _menu_admin_allowed(message.from_user.id):
        await state.clear()
        await message.answer("⛔️ Доступ запрещён.")
        return
    value = " ".join((message.text or "").split())
    if not value or len(value) > 64:
        await message.answer("Название должно быть от 1 до 64 символов. Попробуй ещё раз.")
        return
    data = await state.get_data()
    button_id_value = data.get("menu_button_id")
    if button_id_value is None:
        return
    button_id = int(button_id_value)
    async with async_session_maker() as session:
        button = await session.get(MenuButton, button_id)
        if not button:
            await state.clear()
            await message.answer("Кнопка не найдена. Открой разделы ещё раз.")
            return
        button.label = value
        button.label_override = True
        await session.commit()
    await state.clear()
    await _send_menu_button_editor_message(message, button_id)


@router.callback_query(F.data.startswith("admin_menu_button_action:"))
async def admin_menu_button_action_start(callback: CallbackQuery, state: FSMContext):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        button_id = int(callback.data.split(":", 1)[1])
    except (TypeError, ValueError, IndexError):
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    async with async_session_maker() as session:
        button = await session.get(MenuButton, button_id)
    if not button:
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    if button.section_key == "funnel_crisis":
        await callback.answer("Действие кризисной кнопки закреплено за главным меню.", show_alert=True)
        return
    await state.set_state(AdminStates.menu_button_action)
    await state.update_data(menu_button_id=button_id)
    await callback.message.answer(
        "Напиши ссылку (https:// или tg://) или действие кнопки. "
        "Для возврата в меню напиши «меню».",
        reply_markup=_menu_admin_back_keyboard(button_id),
    )
    await callback.answer()


@router.message(AdminStates.menu_button_action, F.text)
async def admin_menu_button_action_save(message: Message, state: FSMContext):
    if not await _menu_admin_allowed(message.from_user.id):
        await state.clear()
        await message.answer("⛔️ Доступ запрещён.")
        return
    value = (message.text or "").strip()
    if not value or len(value) > 512:
        await message.answer("Укажи действие или ссылку длиной до 512 символов.")
        return
    try:
        action_type, action_value = classify_menu_action(value)
    except ValueError as exc:
        await message.answer(str(exc))
        return

    data = await state.get_data()
    button_id_value = data.get("menu_button_id")
    if button_id_value is None:
        await state.clear()
        return
    button_id = int(button_id_value)
    async with async_session_maker() as session:
        button = await session.get(MenuButton, button_id)
        if not button:
            await state.clear()
            await message.answer("Кнопка не найдена. Открой разделы ещё раз.")
            return
        if button.section_key == "funnel_crisis":
            button.action_type = "callback"
            button.action_value = "funnel_to_main"
            button.legacy_callback = "funnel_to_main"
            await session.commit()
            await state.clear()
            await message.answer("Действие кризисной кнопки закреплено за главным меню.")
            await _send_menu_button_editor_message(message, button_id)
            return
        if button.content_key and button.action_type in {"url", "web_app"}:
            if action_type not in {"url", "web_app"}:
                await message.answer("Для этой кнопки укажи ссылку, а не действие.")
                return
            content = await session.get(Content, button.content_key)
            if not content:
                await message.answer("У кнопки не найдено содержимое. Открой её настройки ещё раз.")
                return
            content.link_url = action_value
            button.action_type = action_type
            button.action_value = None
        else:
            button.action_type = action_type
            button.action_value = action_value
        await session.commit()
    await state.clear()
    await _send_menu_button_editor_message(message, button_id)


@router.callback_query(F.data.startswith("admin_menu_button_order:"))
async def admin_menu_button_order_start(callback: CallbackQuery, state: FSMContext):
    if not await _menu_admin_allowed(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        button_id = int(callback.data.split(":", 1)[1])
    except (TypeError, ValueError, IndexError):
        await callback.answer("Кнопка не найдена", show_alert=True)
        return
    await state.set_state(AdminStates.menu_button_order)
    await state.update_data(menu_button_id=button_id)
    await callback.message.answer(
        "Введи номер кнопки в списке (1, 2, 3...).",
        reply_markup=_menu_admin_back_keyboard(button_id),
    )
    await callback.answer()


@router.message(AdminStates.menu_button_order, F.text)
async def admin_menu_button_order_save(message: Message, state: FSMContext):
    if not await _menu_admin_allowed(message.from_user.id):
        await state.clear()
        await message.answer("⛔️ Доступ запрещён.")
        return
    try:
        order_num = max(1, int((message.text or "").strip())) - 1
    except ValueError:
        await message.answer("Нужен целый номер, например 2.")
        return
    data = await state.get_data()
    button_id_value = data.get("menu_button_id")
    if button_id_value is None:
        return
    button_id = int(button_id_value)
    async with async_session_maker() as session:
        button = await session.get(MenuButton, button_id)
        if not button:
            await state.clear()
            await message.answer("Кнопка не найдена. Открой разделы ещё раз.")
            return
        section_key = button.section_key
        buttons = list((await session.scalars(
            select(MenuButton).where(MenuButton.section_key == section_key).order_by(MenuButton.order_num.asc(), MenuButton.id.asc())
        )).all())
        target_index = buttons.index(button)
        order_num = min(order_num, len(buttons) - 1)
        buttons.pop(target_index)
        buttons.insert(order_num, button)
        for index, item in enumerate(buttons):
            item.order_num = index
        await session.commit()
    await state.clear()
    await _send_menu_button_editor_message(message, button_id)


# Kept for imports from older integrations. The visible editor uses the
# database-backed section registry above.
MENU_BUTTON_ITEMS = [
    ("main", "btn_book_session_main", "📅 Кнопка 'Запись на сессию'"),
    ("vitaly", "btn_vitaly_consult", "📅 Кнопка 'Консультация'"),
    ("vitaly", "btn_vitaly_speaker", "🎤 Кнопка 'Спикерство'"),
    ("club", "btn_club_materials", "📚 Кнопка 'Материалы'"),
    ("club", "btn_club_articles", "📰 Кнопка 'Статьи'"),
    ("club", "btn_club_chat", "💬 Кнопка 'Чат'"),
    ("club", "btn_club_session", "📅 Кнопка 'Сессия'"),
    ("club", "btn_club_question", "❓ Кнопка 'Вопрос'"),
    ("club", "btn_club_masterclass", "🎭 Кнопка 'Мастер-классы'"),
    ("extra", "btn_academy", "🎓 Академия Транскоучинг"),
    ("extra", "btn_rich_thinking", "💎 Богатое мышление"),
    ("extra", "btn_transfo", "🦋 Трансформации"),
]


@router.callback_query(F.data == "admin_manage_buttons")
@router.callback_query(F.data.startswith("admin_manage_buttons_page_"))
async def admin_manage_buttons(event, state: FSMContext | None = None):
    if hasattr(event, "from_user") and not await is_admin_actor(event.from_user.id):
        if isinstance(event, CallbackQuery):
            await event.answer("⛔️ Доступ запрещён.", show_alert=True)
        elif isinstance(event, Message):
            await event.answer("⛔️ Доступ запрещён.")
        return

    # Legacy callback kept as an alias so saved administrator messages do not
    # break. The old flat editor is intentionally no longer rendered.
    if isinstance(event, CallbackQuery):
        await admin_menu_sections(event, state=state)
    else:
        await event.answer("Откройте раздел «Контент», чтобы управлять кнопками.")
    return

DEFAULT_MAIN_REMINDER_FIRST_TEXT = (
    "Привет! Ты давно не заходил(а). Загляни — у нас есть практики, ИИ-диалоги и много полезного."
)
DEFAULT_MAIN_REMINDER_COMMON_TEXT = (
    "Напоминаю, что в боте доступны медитативные практики, персональные ИИ-сессии и библиотека книг. Возвращайся!"
)

NOTIFICATION_DEFAULT_TEXTS = {
    "main_reminder_first": DEFAULT_MAIN_REMINDER_FIRST_TEXT,
    "main_reminder_common": DEFAULT_MAIN_REMINDER_COMMON_TEXT,
    "habit_reminder_text": DEFAULT_HABIT_REMINDER_TEXT,
    "journal_reminder_text": DEFAULT_JOURNAL_REMINDER_TEXT,
    "notif_trial_expiring": DEFAULT_NOTIF_TRIAL_EXPIRING,
    "notif_trial_discount": DEFAULT_NOTIF_TRIAL_DISCOUNT,
    "notif_trial_finished": DEFAULT_NOTIF_TRIAL_FINISHED,
    "notif_sub_renewal": DEFAULT_NOTIF_SUB_RENEWAL,
    "notif_sub_expiring": DEFAULT_NOTIF_SUB_EXPIRING,
    "notif_sub_expired": DEFAULT_NOTIF_SUB_EXPIRED,
    "notif_low_balance": DEFAULT_NOTIF_LOW_BALANCE,
}

NOTIFICATION_DESCRIPTIONS = {
    "main_reminder_first": "Отправляется первый раз, когда пользователь давно не заходил в бот.",
    "main_reminder_common": "Отправляется повторно с заданным интервалом, если пользователь не вернулся.",
    "habit_reminder_text": "Отправляется каждый день в выбранное пользователем время напоминания о привычке.",
    "journal_reminder_text": "Отправляется вечером в выбранное пользователем время, если рефлексия за сегодня ещё не пройдена.",
    "notif_trial_expiring": "Отправляется пользователю перед окончанием пробного периода (без скидки).",
    "notif_trial_discount": "Отправляется перед окончанием пробного периода, если пользователю доступна скидка.",
    "notif_trial_finished": "Отправляется, когда пробный период закончился и нужен переход на тариф.",
    "notif_sub_renewal": "Отправляется перед запланированным автопродлением подписки.",
    "notif_sub_expiring": "Отправляется перед окончанием оплаченной подписки (за 48 ч., 24 ч. и 2 ч.).",
    "notif_sub_expired": "Отправляется, когда оплаченный доступ к программе истёк.",
    "notif_low_balance": "Отправляется в режиме оплаты токенами, когда баланс опустился ниже порога.",
}

NOTIFICATION_SAMPLE_VALUES = {
    "notif_trial_expiring": {"date": "25.11.2026 19:00", "time_left": "2 дн."},
    "notif_trial_discount": {"date": "25.11.2026 19:00", "time_left": "2 дн.", "discount": "20"},
    "notif_trial_finished": {"date": "25.11.2026 19:00"},
    "notif_sub_renewal": {"date": "25.11.2026 19:00", "plan_name": "Премиум", "price": "1990.00"},
    "notif_sub_expiring": {"date": "25.11.2026 19:00", "time_left": "24 часа"},
    "notif_sub_expired": {"date": "25.11.2026 19:00", "plan_name": "Премиум"},
    "notif_low_balance": {"threshold": "15"},
}

NOTIFICATION_AUTO_BUTTON_NOTES = {
    "main_reminder_first": "К сообщению автоматически добавится кнопка «Главное меню».",
    "main_reminder_common": "К сообщению автоматически добавится кнопка «Главное меню».",
    "habit_reminder_text": "К сообщению автоматически добавятся кнопки «✅ Сделано!» и «⚙️ Мои привычки».",
    "journal_reminder_text": "К сообщению автоматически добавятся кнопки «▶️ Начать рефлексию» и «⏰ Напомнить позже».",
}

TEXT_ONLY_NOTIFICATION_KEYS = frozenset(NOTIFICATION_DEFAULT_TEXTS.keys())
PLAIN_TEXT_CONTENT_KEYS = frozenset({"referral_link_text"})

ADMIN_TEXT_FORMATTING_HINT = (
    "🎨 <b>Оформление:</b> используйте обычное форматирование Telegram "
    "(жирный, курсив, подчёркивание, ссылки, списки) — бот сохранит его автоматически."
)
ADMIN_TEXT_ONLY_NOTE = (
    "ℹ️ <i>Это текстовое уведомление — фото, видео и другие вложения к нему не прикрепляются "
    "и пользователям не отправляются.</i>"
)
ADMIN_UNSUPPORTED_ATTACHMENT_ERROR = (
    "⚠️ <b>Фото, видео и другие вложения здесь не поддерживаются.</b>\n\n"
    "В этом сообщении бот отправляет пользователям только текст, без медиафайлов. "
    "Изменения не сохранены.\n\n"
    "Отправьте сообщение только текстом (без вложений) или нажмите «❌ Отмена»:"
)


def _has_unsupported_attachment(message: Message) -> bool:
    return bool(
        getattr(message, "photo", None)
        or getattr(message, "video", None)
        or getattr(message, "document", None)
        or getattr(message, "audio", None)
        or getattr(message, "voice", None)
        or getattr(message, "video_note", None)
        or getattr(message, "animation", None)
        or getattr(message, "sticker", None)
    )


def _render_notification_preview_example(
    key: str,
    template_text: str | None,
    *,
    low_balance_threshold: float | int | str | None = None,
) -> str | None:
    if key not in NOTIFICATION_DEFAULT_TEXTS:
        return None
    effective = (template_text or "").strip() or NOTIFICATION_DEFAULT_TEXTS[key]
    if key == "habit_reminder_text":
        return build_habit_reminder_text("Утренняя медитация", effective)
    if key == "notif_low_balance":
        threshold_value = low_balance_threshold if low_balance_threshold is not None else 10.0
        return render_notification_template(
            effective,
            NOTIFICATION_DEFAULT_TEXTS[key],
            threshold=threshold_value,
        )
    if key == "notif_sub_expired":
        if "{plan_name}" in effective:
            with_plan = render_notification_template(
                effective,
                NOTIFICATION_DEFAULT_TEXTS[key],
                date="25.11.2026 19:00",
                plan_name="Премиум",
            )
            without_plan = render_notification_template(
                effective,
                NOTIFICATION_DEFAULT_TEXTS[key],
                date="25.11.2026 19:00",
                plan_name="",
            )
            return (
                f"• Если тариф указан:\n{truncate_html_preview(with_plan, max_length=260)}\n\n"
                f"• Если тариф не передан (часть проверок):\n{truncate_html_preview(without_plan, max_length=260)}"
            )
        return render_notification_template(
            effective,
            NOTIFICATION_DEFAULT_TEXTS[key],
            date="25.11.2026 19:00",
            plan_name="",
        )
    sample_values = NOTIFICATION_SAMPLE_VALUES.get(key)
    if sample_values:
        return render_notification_template(effective, NOTIFICATION_DEFAULT_TEXTS[key], **sample_values)
    return effective


SUBSCRIPTION_NOTIFICATION_ITEMS = (
    ("notif_trial_expiring", "🔔 Окончание пробного периода"),
    ("notif_trial_discount", "🔔 Пробный период (со скидкой)"),
    ("notif_trial_finished", "🔔 Пробный период завершён"),
    ("notif_sub_renewal", "🔔 Напоминание об автопродлении"),
    ("notif_sub_expiring", "🔔 Окончание подписки"),
    ("notif_sub_expired", "🔔 Подписка истекла"),
    ("notif_low_balance", "🔔 Низкий баланс токенов"),
)

NOTIFICATION_PLACEHOLDER_HINTS = {
    "habit_reminder_text": (
        "Используйте <code>{habit_name}</code> для автоматической подстановки названия привычки "
        "(если не указать — название добавится в начале сообщения автоматически)."
    ),
    "notif_trial_expiring": (
        "Доступные переменные: <code>{date}</code> — дата окончания (МСК), "
        "<code>{time_left}</code> — сколько осталось (например: «2 дн.», «2 ч.»)."
    ),
    "notif_trial_discount": (
        "Доступные переменные: <code>{date}</code> — дата окончания (МСК), "
        "<code>{time_left}</code> — сколько осталось, <code>{discount}</code> — скидка в %."
    ),
    "notif_trial_finished": (
        "Доступная переменная: <code>{date}</code> — дата окончания пробного периода (необязательно)."
    ),
    "notif_sub_renewal": (
        "Доступные переменные: <code>{date}</code> — дата продления (МСК), "
        "<code>{plan_name}</code> — название тарифа, <code>{price}</code> — сумма к оплате (руб.)."
    ),
    "notif_sub_expiring": (
        "Доступные переменные: <code>{time_left}</code> — сколько осталось (например: «48 часов», «24 часа», «2 часа»), "
        "<code>{date}</code> — дата окончания (МСК)."
    ),
    "notif_sub_expired": (
        "Надёжно работает переменная <code>{date}</code> — дата окончания (МСК). "
        "Переменная <code>{plan_name}</code> подставляется не во всех проверках окончания доступа "
        "и может остаться пустой — не опирайтесь на неё как на обязательную."
    ),
    "notif_low_balance": (
        "Доступная переменная: <code>{threshold}</code> — текущий порог низкого баланса."
    ),
}

CATEGORIES = {
    "main": {
        "welcome_msg": "Приветственное сообщение",
        "start_msg": "Текст главного меню",
        "habits_text": "🧘 Раздел 'Привычки'",
        "subscription_info": "ℹ️ Информация о подписке",
        "main_reminder_first": "🔔 Первое напоминание неактивным",
        "main_reminder_common": "🔔 Повторное напоминание неактивным",
    },
    "vitaly": {
        "vitaly_intro": "👤 Виталий Наумов (Текст раздела)",
        "btn_vitaly_consult": "📅 Кнопка 'Консультация'",
        "btn_vitaly_speaker": "🎤 Кнопка 'Спикерство'",
    },
    "club": {
        "closed_club_intro": "🔐 Закрытый клуб (Текст раздела)",
        "referral_intro": "🤝 Реферальная программа (Текст)",
        "referral_link_text": "🔗 Текст самой ссылки (кликабельный)",
        "btn_club_materials": "📚 Кнопка 'Материалы'",
        "btn_club_articles": "📰 Кнопка 'Статьи'",
        "btn_club_chat": "💬 Кнопка 'Чат'",
        "btn_club_session": "📅 Кнопка 'Сессия'",
        "btn_club_question": "❓ Кнопка 'Вопрос'",
        "btn_club_masterclass": "🎭 Кнопка 'Мастер-классы'",
    },
    "extra": {
        "btn_academy": "🎓 Академия Транскоучинг",
        "btn_rich_thinking": "💎 Богатое мышление",
        "btn_transfo": "🦋 Трансформации",
    },
    "ai": {
        "diagnostics_questions": "🩺 Вопросы для диагностики",
        "btn_ai_finish_dialogue": "🔘 Кнопка «Завершить диалог»",
    },
    "funnel": {
        "funnel_intro": "Приветствие гипно-медитаций",
        "funnel_choice_intro": "Выбор практики",
        "funnel_listen_instruction": "Инструкция перед практикой",
        "funnel_reflection_prompt": "Запрос ощущений после практики",
        "funnel_fallback_text": "Ответ при технической ошибке разбора",
        "crisis_contacts": "Контакты помощи при кризисе",
        "funnel_strategy_sales": "Экран стратегической сессии",
        "funnel_vitaly_method": "Подробнее о Виталии",
        "funnel_no_strategy": "Экран отказа от оффера",
        "funnel_strategy_faq": "Вопросы о стратегической сессии",
        "funnel_objection_intro": "Диалог о сомнениях",
        "funnel_landing_intro": "Подводка к записи",
        "session_completed": "Экран завершения AI-сессии",
    },
    "journal": {
        "journal_intro": "Вход в дневник",
        "journal_video": "Видео дневника",
        "journal_reminder_text": "🔔 Напоминание о дневнике",
    },
    "habits": {
        "habits_text": "Экран полезных привычек",
        "habit_reminder_text": "🔔 Напоминание о привычке",
    },
    "subscription": {
        "subscription_info": "Экран подписки",
        **dict(SUBSCRIPTION_NOTIFICATION_ITEMS),
    },
    "extended": {
        "extended_menu_intro": "Вступление расширенного меню",
        "vitaly_intro": "Страница Виталия",
        "books_intro": "Страница библиотеки книг",
        "closed_club_intro": "Страница закрытого клуба",
        "referral_intro": "Страница реферальной программы",
        "thematic_sessions_intro": "Страница тематических сессий",
    },
}

HUMAN_NAMES = {
    "welcome_msg": "Приветственное сообщение",
    "start_msg": "Текст главного меню",
    "habits_text": "Раздел 'Привычки'",
    "subscription_info": "Информация о подписке",
    "main_reminder_first": "Первое напоминание неактивным",
    "main_reminder_common": "Повторное напоминание неактивным",
    "vitaly_intro": "Виталий Наумов (Текст)",
    "btn_vitaly_consult": "Кнопка 'Консультация'",
    "btn_vitaly_speaker": "Кнопка 'Спикерство'",
    "closed_club_intro": "Закрытый клуб (Текст)",
    "referral_intro": "Реферальная программа (Текст)",
    "referral_link_text": "Текст самой реферальной ссылки",
    "btn_club_materials": "Кнопка 'Материалы'",
    "btn_club_articles": "Кнопка 'Статьи'",
    "btn_club_chat": "Кнопка 'Чат'",
    "btn_club_session": "Кнопка 'Сессия'",
    "btn_club_question": "Кнопка 'Вопрос'",
    "btn_club_masterclass": "Кнопка 'Мастер-классы'",
    "books_intro": "Раздел 'Книги' (Описание)",
    "btn_academy": "Академия Транскоучинг",
    "btn_rich_thinking": "Богатое мышление",
    "btn_transfo": "Трансформации",
    "diagnostics_questions": "Вопросы диагностики",
    "btn_ai_finish_dialogue": "Кнопка «Завершить диалог»",
    "funnel_intro": "Приветствие гипно-медитаций",
    "funnel_choice_intro": "Выбор практики",
    "funnel_listen_instruction": "Инструкция перед практикой",
    "funnel_reflection_prompt": "Запрос ощущений после практики",
    "funnel_fallback_text": "Ответ при технической ошибке разбора",
    "crisis_contacts": "Контакты помощи при кризисе",
    "funnel_strategy_sales": "Экран стратегической сессии",
    "funnel_vitaly_method": "Подробнее о Виталии",
    "funnel_no_strategy": "Экран отказа от оффера",
    "funnel_strategy_faq": "Вопросы о стратегической сессии",
    "funnel_objection_intro": "Диалог о сомнениях",
    "funnel_landing_intro": "Подводка к записи",
    "session_completed": "Экран завершения AI-сессии",
    "journal_intro": "Вход в дневник",
    "journal_video": "Видео дневника",
    "journal_reminder_text": "Напоминание о дневнике",
    "habit_reminder_text": "Напоминание о привычке",
    "extended_menu_intro": "Вступление расширенного меню",
    "thematic_sessions_intro": "Страница тематических сессий",
    "notif_trial_expiring": "Уведомление: окончание пробного периода",
    "notif_trial_discount": "Уведомление: пробный период со скидкой",
    "notif_trial_finished": "Уведомление: пробный период завершён",
    "notif_sub_renewal": "Уведомление: напоминание об автопродлении",
    "notif_sub_expiring": "Уведомление: окончание подписки",
    "notif_sub_expired": "Уведомление: подписка истекла",
    "notif_low_balance": "Уведомление: низкий баланс токенов",
}


_CONTENT_EDITOR_DEFAULT_BACK = {
    "pay": "admin_payment_settings",
    "sub": "admin_sub_notifs",
    "buttons": "admin_manage_buttons",
}
_CONTENT_EDITOR_ALLOWED_BACK = {
    "admin_content_list",
    "admin_manage_buttons",
    "admin_payment_settings",
    "admin_prodamus_settings",
    "admin_sub_notifs",
    "admin_sub_notifs_auto",
    "admin_sub_notifs_rem",
    "admin_reminders_settings",
    "admin_habit_reminders",
    "admin_journal_reminders",
    "admin_habit_settings",
    "admin_journal_menu",
    "admin_cat_books",
}


def _content_editor_return_callback(data: dict) -> str:
    explicit = data.get("return_callback")
    if explicit in _CONTENT_EDITOR_ALLOWED_BACK:
        return explicit
    if isinstance(explicit, str) and explicit.startswith("admin_cat_"):
        category = explicit.removeprefix("admin_cat_").split("_page_", 1)[0]
        if category in CATEGORIES or category == "books":
            return explicit
    category = data.get("category", "main")
    return _CONTENT_EDITOR_DEFAULT_BACK.get(category, f"admin_cat_{category}")


async def _return_from_content_editor(
    event: Message,
    category: str,
    return_callback: str | None = None,
    state: FSMContext | None = None,
) -> None:
    callback_data = _content_editor_return_callback(
        {"category": category, "return_callback": return_callback}
    )
    role = await get_admin_role(getattr(event.from_user, "id", None))
    if callback_data == "admin_reminders_settings":
        if role_has_permission(role, AdminPermission.SYSTEM):
            await admin_reminders_settings(event, state=state)
        else:
            await admin_content_list(event, state=state)
        return
    if callback_data == "admin_habit_reminders":
        if role_has_permission(role, AdminPermission.SYSTEM):
            await admin_habit_reminders(event, state=state)
        else:
            await admin_content_list(event, state=state)
        return
    if callback_data == "admin_journal_reminders":
        if role_has_permission(role, AdminPermission.SYSTEM):
            await admin_journal_reminders(event, state=state)
        else:
            await admin_content_list(event, state=state)
        return
    if callback_data == "admin_habit_settings":
        if role_has_permission(role, AdminPermission.CONTENT):
            await admin_habit_settings(event, state=state)
        else:
            await admin_content_list(event, state=state)
        return
    if callback_data == "admin_journal_menu":
        if role_has_permission(role, AdminPermission.CONTENT):
            from journal_admin_handlers import admin_journal_menu_handler

            await admin_journal_menu_handler(event, state=state)
        else:
            await admin_content_list(event, state=state)
        return
    if callback_data == "admin_payment_settings":
        if role_has_permission(role, AdminPermission.PAYMENTS):
            await admin_payment_settings(event, state=state)
        else:
            await admin_content_list(event, state=state)
        return
    if callback_data == "admin_prodamus_settings":
        if role_has_permission(role, AdminPermission.PAYMENTS):
            await admin_prodamus_settings(event, state=state)
        else:
            await admin_content_list(event, state=state)
        return
    if callback_data in {"admin_sub_notifs", "admin_sub_notifs_auto", "admin_sub_notifs_rem"}:
        source_map = {
            "admin_sub_notifs": ("payments", AdminPermission.PAYMENTS),
            "admin_sub_notifs_auto": ("automation", AdminPermission.SYSTEM),
            "admin_sub_notifs_rem": ("legacy_reminders", AdminPermission.SYSTEM),
        }
        source, needed = source_map[callback_data]
        if role_has_permission(role, needed):
            await admin_sub_notifs(event, state=state, source=source)
        else:
            await admin_content_list(event, state=state)
        return
    if callback_data == "admin_content_list":
        await admin_content_list(event, state=state)
        return
    if callback_data == "admin_manage_buttons":
        await admin_manage_buttons(event, state=state)
        return

    class FakeUpdate:
        def __init__(self, msg, data):
            self.message = msg
            self.data = data
            self.from_user = msg.from_user
            self.bot = msg.bot
            self.chat = msg.chat

    await admin_content_category(FakeUpdate(event, callback_data), state=state)


@router.callback_query(F.data.startswith("admin_cat_"))
async def admin_content_category(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await _clear_admin_navigation_state(state)
    category_payload = callback.data.split("admin_cat_")[1]
    if "_page_" in category_payload:
        category, page_raw = category_payload.rsplit("_page_", 1)
        page = int(page_raw)
    else:
        category = category_payload
        page = 0

    if category == "books":
        await admin_books_manager(callback, state=state)
        return

    current_cat_items = CATEGORIES.get(category, {})

    builder = kb.InlineKeyboardBuilder()
    items = list(current_cat_items.items())
    page_size = 10
    total_pages = max(1, math.ceil(len(items) / page_size)) if items else 1
    page = max(0, min(page, total_pages - 1))
    page_items = items[page * page_size:(page + 1) * page_size]

    for key, name in page_items:
        builder.row(InlineKeyboardButton(text=f"✏️ {name}", callback_data=f"edit_cont_{category}:{key}"))

    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"admin_cat_{category}_page_{target}",
    ))
    builder.row(InlineKeyboardButton(text="⬅️ Назад к категориям", callback_data="admin_content_list"))

    category_names = {
        "main": "Главное меню / Старт",
        "funnel": "Гипно-медитации и воронка",
        "journal": "Дневник",
        "habits": "Привычки",
        "subscription": "Подписка",
        "extended": "Расширенное меню",
        "vitaly": "Виталий Наумов",
        "club": "Закрытый клуб",
        "extra": "Дополнительные разделы",
        "ai": "AI-диагностика",
    }
    await send_smart_content(
        callback,
        f"✏️ <b>{category_names.get(category, 'Раздел')}</b>\n\n"
        "Выберите, что изменить. После отправки нового текста бот покажет результат сохранения.",
        None,
        builder.as_markup(),
    )
    if isinstance(callback, CallbackQuery):
        await callback.answer()


@router.callback_query(F.data.startswith("edit_cont_"))
async def edit_content_start(callback: CallbackQuery, state: FSMContext):
    required_perm = permission_for_callback(callback.data) or AdminPermission.CONTENT
    if not await require_permission(callback, required_perm, state=state):
        return
    data_str = callback.data.split("edit_cont_")[1]
    source_callback = None
    if "__" in data_str:
        data_str, source_callback = data_str.rsplit("__", 1)

    if ":" in data_str:
        category, key, *return_parts = data_str.split(":", 2)
        return_callback = return_parts[0] if return_parts else source_callback
    else:
        category, key = "main", data_str
        return_callback = source_callback

    await state.clear()
    await state.set_state(AdminStates.edit_content)
    await state.update_data(key=key, category=category, return_callback=return_callback)

    readable_name = HUMAN_NAMES.get(key, key)

    async with async_session_maker() as session:
        content_obj = await session.get(Content, key, options=[selectinload(Content.media)])
        has_media = bool(content_obj and content_obj.media)
        low_balance_threshold = None
        if key == "notif_low_balance":
            pay_conf = await session.get(PaymentConfig, 1)
            if pay_conf is not None and pay_conf.low_balance_threshold is not None:
                low_balance_threshold = pay_conf.low_balance_threshold

    is_text_only_notification = key in TEXT_ONLY_NOTIFICATION_KEYS
    supports_formatting = not key.startswith("btn_") and key not in PLAIN_TEXT_CONTENT_KEYS

    info_parts = [f"📝 <b>Редактирование: {html.escape(readable_name)}</b>"]
    description = NOTIFICATION_DESCRIPTIONS.get(key)
    if description:
        info_parts.append(f"<i>{description}</i>")

    saved_text = (content_obj.text_content or "").strip() if content_obj else ""
    default_text = NOTIFICATION_DEFAULT_TEXTS.get(key)
    if saved_text:
        preview_text = truncate_html_preview(saved_text, max_length=900)
        info_parts.append(f"\n<b>Текущий текст:</b>\n{preview_text}")
    elif default_text:
        preview_text = truncate_html_preview(default_text, max_length=900)
        info_parts.append(f"\n<b>Текущий текст (стандартный):</b>\n{preview_text}")

    if content_obj:
        if content_obj.button_text:
            info_parts.append(f"<b>Текст кнопки:</b> <code>{html.escape(content_obj.button_text)}</code>")
        if content_obj.link_url:
            info_parts.append(f"<b>Ссылка:</b> <code>{html.escape(content_obj.link_url)}</code>")
        if content_obj.media and not is_text_only_notification:
            media_types = ", ".join(m.file_type for m in content_obj.media)
            info_parts.append(f"<b>Текущее медиа:</b> {html.escape(media_types)}")

    if supports_formatting:
        info_parts.append(f"\n{ADMIN_TEXT_FORMATTING_HINT}")

    placeholder_hint = NOTIFICATION_PLACEHOLDER_HINTS.get(key)
    if placeholder_hint:
        info_parts.append(f"💡 <b>Переменные:</b> <i>{placeholder_hint}</i>")

    example_text = _render_notification_preview_example(
        key,
        saved_text or default_text,
        low_balance_threshold=low_balance_threshold,
    )
    if example_text:
        if key == "notif_sub_expired" and "{plan_name}" in (saved_text or default_text or ""):
            info_parts.append(
                f"\n👁 <b>Пример того, как увидит пользователь:</b>\n{example_text}\n"
                "<i>⚠️ Проверьте, чтобы вариант без тарифа читался естественно.</i>"
            )
        else:
            info_parts.append(
                f"\n👁 <b>Пример того, как увидит пользователь:</b>\n"
                f"{truncate_html_preview(example_text, max_length=600)}"
            )
        auto_note = NOTIFICATION_AUTO_BUTTON_NOTES.get(key)
        if auto_note:
            info_parts.append(f"<i>{auto_note}</i>")

    if is_text_only_notification:
        info_parts.append(f"\n{ADMIN_TEXT_ONLY_NOTE}")
        info_parts.append(
            "Отправьте новый текст, чтобы сохранить изменения, "
            "или нажмите «❌ Отмена», чтобы вернуться без сохранения."
        )
    else:
        info_parts.append(
            "\nОтправьте новый текст (или фото/видео с подписью), чтобы сохранить изменения, "
            "или нажмите «❌ Отмена», чтобы вернуться без сохранения."
        )
    text = "\n".join(info_parts)

    back_callback = _content_editor_return_callback(
        {"category": category, "return_callback": return_callback}
    )

    back_kb = InlineKeyboardBuilder()
    if has_media and not is_text_only_notification:
        media_callback = f"confirm_del_cont_media_{category}:{key}"
        back_kb.button(text="🗑 Удалить медиа", callback_data=media_callback)
    back_kb.button(text="❌ Отмена", callback_data=back_callback)
    back_kb.adjust(1)

    if content_obj and content_obj.media and not is_text_only_notification:
        m = content_obj.media[0]
        try:
            if m.file_type == "photo":
                await callback.message.answer_photo(m.file_id, caption="Текущее медиа")
            elif m.file_type == "video":
                await callback.message.answer_video(m.file_id, caption="Текущее медиа")
        except Exception:
            pass

    if hasattr(callback.message, "answer") and callable(callback.message.answer):
        msg = await callback.message.answer(text, reply_markup=back_kb.as_markup(), parse_mode='HTML')
    else:
        bot = getattr(callback, "bot", getattr(callback.message, "bot", None))
        msg = await bot.send_message(callback.message.chat.id, text, reply_markup=back_kb.as_markup(), parse_mode='HTML')

    await state.update_data(last_msg_id=msg.message_id)

    try:
        await callback.message.delete()
    except:
        pass
    await callback.answer()


async def _execute_content_media_delete(callback: CallbackQuery, state: FSMContext | None, data_str: str):
    if ":" in data_str:
        category, key, *return_parts = data_str.split(":", 2)
        return_callback = return_parts[0] if return_parts else None
    else:
        category, key = "main", data_str
        return_callback = None
    if not return_callback:
        return_callback = (await state.get_data()).get("return_callback")
    async with async_session_maker() as session:
        await session.execute(delete(ContentMedia).where(ContentMedia.content_key == key))
        await session.commit()
    invalidate_content_cache(key)
    await callback.answer("Медиа удалено.")
    next_callback_data = f"edit_cont_{category}:{key}"
    if return_callback:
        next_callback_data += f":{return_callback}"
    await edit_content_start(
        _callback_with_data(callback, next_callback_data),
        state,
    )


@router.callback_query(F.data.startswith("del_cont_media_"))
async def del_cont_media(callback: CallbackQuery, state: FSMContext):
    if not await require_permission(callback, AdminPermission.CONTENT):
        return
    data_str = callback.data.split("del_cont_media_", 1)[1]
    if isinstance(callback, CallbackQuery):
        if ":" in data_str:
            category, key, *return_parts = data_str.split(":", 2)
            return_callback = return_parts[0] if return_parts else None
        else:
            category, key = "main", data_str
            return_callback = None
        if not key:
            await callback.answer("Медиа не найдено.", show_alert=True)
            return
        await _ask_admin_confirmation(
            callback,
            "Медиа этого элемента будет удалено. Текст и остальные настройки сохранятся.",
            f"confirmed_del_cont_media_{category}:{key}",
            return_callback or _content_editor_return_callback(await state.get_data()),
        )
        return
    await _execute_content_media_delete(callback, state, data_str)


@router.callback_query(F.data.startswith("confirmed_del_cont_media_"))
async def confirmed_del_cont_media(callback: CallbackQuery, state: FSMContext):
    if not await require_permission(callback, AdminPermission.CONTENT):
        return
    data_str = callback.data.removeprefix("confirmed_del_cont_media_")
    await _execute_content_media_delete(callback, state, data_str)


@router.callback_query(F.data.startswith("confirm_del_cont_media_"))
async def confirm_del_cont_media(callback: CallbackQuery, state: FSMContext):
    if not await require_permission(callback, AdminPermission.CONTENT):
        return
    data_str = callback.data.removeprefix("confirm_del_cont_media_")
    if ":" not in data_str:
        await callback.answer("Медиа не найдено.", show_alert=True)
        return
    category, key = data_str.split(":", 1)
    await _ask_admin_confirmation(
        callback,
        "Медиа этого элемента будет удалено. Текст и остальные настройки сохранятся.",
        f"confirmed_del_cont_media_{category}:{key}",
        _content_editor_return_callback(await state.get_data()),
    )


@router.message(AdminStates.edit_content, ~F.text.startswith('/'))
async def save_content(message: Message, state: FSMContext, bot: Bot):
    current_state = await state.get_state()
    if isinstance(current_state, str) and current_state != AdminStates.edit_content.state:
        return
    await clean_chat_after_input(message, state)
    if not await is_admin_actor(message.from_user.id):
        await message.answer("⛔️ Доступ запрещён.")
        await state.clear()
        return

    data = await state.get_data()
    key = data.get('key')
    if not key:
        await state.clear()
        return
    category = data.get('category', 'main')
    return_callback = data.get('return_callback')

    if key in TEXT_ONLY_NOTIFICATION_KEYS:
        cancel_cb = _content_editor_return_callback(data)
        if _has_unsupported_attachment(message):
            err_msg = await message.answer(
                ADMIN_UNSUPPORTED_ATTACHMENT_ERROR,
                reply_markup=_cancel_keyboard(cancel_cb),
                parse_mode="HTML",
            )
            await state.update_data(last_msg_id=getattr(err_msg, "message_id", None))
            return
        if not (message.text or "").strip():
            err_msg = await message.answer(
                "⚠️ Текст уведомления не может быть пустым. Отправьте обычный текст или нажмите «❌ Отмена»:",
                reply_markup=_cancel_keyboard(cancel_cb),
                parse_mode="HTML",
            )
            await state.update_data(last_msg_id=getattr(err_msg, "message_id", None))
            return

    if message.text != ".":
        # Определяем текст (из сообщения или из подписи к медиа)
        text = message.html_text or message.caption or message.text

        async with async_session_maker() as session:
            content = await session.get(Content, key, options=[selectinload(Content.media)])
            if not content:
                content = Content(key=key)
                session.add(content)

            # Обновляем текст, если он есть
            if text:
                content.text_content = text
                if key.startswith("btn_"):
                    content.button_text = text

            has_media = bool(content.media)
            # Если прислали медиа — обновляем его (только для разделов с поддержкой медиа)
            if (message.photo or message.video) and key not in TEXT_ONLY_NOTIFICATION_KEYS:
                # Сначала удаляем старое медиа для этого ключа
                await session.execute(delete(ContentMedia).where(ContentMedia.content_key == key))

                # Добавляем новое
                if message.photo:
                    session.add(ContentMedia(content_key=key, file_type='photo', file_id=message.photo[-1].file_id))
                elif message.video:
                    session.add(ContentMedia(content_key=key, file_type='video', file_id=message.video.file_id))
                has_media = True

            await session.commit()
        invalidate_content_cache(key)

        # Предупреждение о длине caption
        final_text = content.text_content or ""
        if has_media and len(final_text) > 1024:
            await message.answer(
                f"⚠️ Текст ({len(final_text)} символов) превышает лимит подписи к медиа (1024). "
                f"При отправке медиа и текст будут отдельными сообщениями. "
                f"Сократите текст до 1024 символов для отправки одним сообщением."
            )

    if key.startswith("btn_"):
        await state.set_state(AdminStates.edit_url)

        async with async_session_maker() as session:
            content = await session.get(Content, key)
            current_url = content.link_url if content else "нет"

        back_callback = _content_editor_return_callback(data)
        back_kb = InlineKeyboardBuilder()
        back_kb.button(text="⬅️ Отмена", callback_data=back_callback)

        msg = await message.answer(
            f"👇 <b>Ссылка для кнопки</b>\nТекущая: {current_url}\n\nОтправьте новую ссылку или точку «.»",
            reply_markup=back_kb.as_markup(),
            parse_mode='HTML'
        )
        await state.update_data(last_msg_id=msg.message_id)
        return

    asyncio.create_task(send_temp_notification(bot, message.chat.id, "✅ Контент обновлен!"))
    await state.clear()
    await _return_from_content_editor(message, category, return_callback)


@router.message(AdminStates.edit_url, ~F.text.startswith('/'))
async def save_content_url(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    if not await is_admin_actor(message.from_user.id):
        await message.answer("⛔️ Доступ запрещён.")
        await state.clear()
        return

    data = await state.get_data()
    key = data['key']
    category = data.get('category', 'main')
    return_callback = data.get('return_callback')
    new_url = message.text.strip()

    if new_url != ".":
        try:
            new_url = validate_menu_url(new_url)
        except ValueError as exc:
            msg = await message.answer(
                f"❌ {exc}",
                reply_markup=kb.back_to_previous_menu(_content_editor_return_callback(data)),
            )
            await state.update_data(last_msg_id=msg.message_id)
            return

        async with async_session_maker() as session:
            content = await session.get(Content, key)
            if content:
                content.link_url = new_url
                await session.commit()
        invalidate_content_cache(key)

    asyncio.create_task(send_temp_notification(bot, message.chat.id, "✅ Кнопка обновлена!"))
    await state.clear()
    await _return_from_content_editor(message, category, return_callback)


# -- Topics/Prompt Editing --
TOPIC_ADMIN_SECTION_ORDER = (
    ("funnel", "Воронка"),
    ("ai_sessions", "ИИ-сессии"),
    ("thematic", "Тематические"),
    ("journal", "Дневник"),
    ("non_ai", "⚠️ Без ИИ-диалога"),
)
TOPIC_ADMIN_SECTION_SLUGS = {
    "funnel": ("funnel_demo", "strategy_objections", "strategy_session"),
    "ai_sessions": ("free_session", "diagnostics", "express"),
    "thematic": (
        "stress",
        "self_esteem",
        "relationships",
        "sleep_recovery",
        "motivation_goals",
        "emotional_intelligence",
    ),
    "journal": ("journal", "journal_note"),
    "non_ai": ("habits",),
}
LEGACY_DUPLICATE_TOPIC_REPLACEMENTS = {
    "sleep": "sleep_recovery",
    "motivation": "motivation_goals",
    "emotions": "emotional_intelligence",
}


def filter_visible_admin_topics(topics, *, keep_slug: str | None = None) -> list:
    present_slugs = {
        str(getattr(topic, "slug", "") or "").strip()
        for topic in topics
    }
    keep_norm = str(keep_slug or "").strip()
    visible = []
    for topic in topics:
        slug = str(getattr(topic, "slug", "") or "").strip()
        replacement = LEGACY_DUPLICATE_TOPIC_REPLACEMENTS.get(slug)
        if replacement and replacement in present_slugs and slug != keep_norm:
            continue
        visible.append(topic)
    return visible


def classify_topic_admin_section(topic) -> str:
    slug = str(getattr(topic, "slug", "") or "").strip().casefold()
    for section, slugs in TOPIC_ADMIN_SECTION_SLUGS.items():
        if slug in slugs:
            return section
    if getattr(topic, "system_prompt", None):
        return "thematic"
    return "non_ai"


def group_topics_for_admin(topics) -> dict[str, list]:
    grouped = {section: [] for section, _ in TOPIC_ADMIN_SECTION_ORDER}
    section_order = {
        slug: index
        for section, slugs in TOPIC_ADMIN_SECTION_SLUGS.items()
        for index, slug in enumerate(slugs)
    }
    for topic in filter_visible_admin_topics(topics):
        grouped[classify_topic_admin_section(topic)].append(topic)
    for section, topics_in_section in grouped.items():
        topics_in_section.sort(
            key=lambda topic: (
                section_order.get(getattr(topic, "slug", ""), 10_000),
                str(getattr(topic, "name", "") or "").casefold(),
                int(getattr(topic, "id", 0) or 0),
            )
        )
    return grouped


def topic_admin_button_text(topic, section: str) -> str:
    paid_icon = "💰" if topic.is_paid else "🆓"
    if section == "non_ai":
        return f"⚠️ {topic.name} (без ИИ-диалога)"
    return f"📝 {topic.name} {paid_icon}"


def _build_edit_topic_view(topic: Topic | None, slug: str) -> tuple[str, InlineKeyboardMarkup]:
    topic_name = topic.name if topic else slug
    current_prompt = topic.system_prompt if topic and topic.system_prompt else "Стандартный (не задан)"
    is_paid = topic.is_paid if topic else True

    preview = current_prompt[:200] + "..." if len(current_prompt) > 200 else current_prompt
    paid_status = "💰 Платная" if is_paid else "🆓 Бесплатная"

    text = (
        f"⚙️ <b>Настройки темы: {html.escape(topic_name)}</b>\n"
        f"🆔 <b>ID темы:</b> <code>{html.escape(slug)}</code>\n"
        f"💳 <b>Доступ:</b> {paid_status}\n\n"
        f"📝 <b>Текущий системный промпт (начало):</b>\n"
        f"<i>{html.escape(preview)}</i>\n\n"
        f"👇 <b>Что можно сделать:</b>\n"
        f"1. <b>Переименовать тему</b> — изменить отображаемое название в админке.\n"
        f"2. <b>Изменить промпт</b> — задать новую инструкцию для AI в этом режиме.\n"
        f"3. <b>Прикрепить файл</b> — выбрать документы из Базы Знаний, которые AI будет использовать для ответов в этой теме.\n"
        f"4. <b>Скачать</b> — получить текущий промпт файлом.\n"
        f"5. <b>Переключить платный/бесплатный</b> — сделать тему доступной всем или только по подписке."
    )

    toggle_text = "🆓 Сделать бесплатной" if is_paid else "💰 Сделать платной"
    builder = InlineKeyboardBuilder()
    builder.button(text="✏️ Переименовать тему", callback_data=f"rename_topic_{slug}")
    builder.button(text="✏️ Изменить промпт", callback_data=f"set_prompt_{slug}")
    builder.button(text="📥 Скачать текущий промпт (.txt)", callback_data=f"download_prompt_{slug}")
    builder.button(text="📎 База знаний (привязка)", callback_data=f"attach_kb_{slug}")
    builder.button(text=toggle_text, callback_data=f"toggle_topic_paid_{slug}")
    builder.button(text="⚙️ Параметры диалога", callback_data=f"admin_topic_dialogue_cfg_{slug}")
    builder.button(text="⬅️ Назад", callback_data="admin_topics_list")
    builder.adjust(1)
    return text, builder.as_markup()


@router.callback_query(F.data == "admin_topics_list")
@router.callback_query(F.data.startswith("admin_topics_list_"))
@router.callback_query(F.data.startswith("admin_topics_page_"))
async def admin_topics_list(event, state: FSMContext | None = None):
    if hasattr(event, "from_user") and event.from_user:
        if not await require_permission(event, AdminPermission.CONTENT, state=state):
            return
    await _clear_admin_navigation_state(state)
    raw_page = str(getattr(event, "data", "") or "")
    try:
        page = (
            int(raw_page.rsplit("_", 1)[1])
            if raw_page.startswith(("admin_topics_list_", "admin_topics_page_"))
            else 0
        )
    except ValueError:
        page = 0
    async with async_session_maker() as session:
        topics = await session.execute(
            select(Topic).order_by(Topic.id.asc())
        )
        topics = topics.scalars().all()

    grouped = group_topics_for_admin(topics)
    ordered_topics = [
        (section, topic)
        for section, _ in TOPIC_ADMIN_SECTION_ORDER
        for topic in grouped[section]
    ]
    page_size = 10
    total_pages = max(1, (len(ordered_topics) + page_size - 1) // page_size)
    page = max(0, min(page, total_pages - 1))
    page_topics = ordered_topics[page * page_size:(page + 1) * page_size]
    builder = kb.InlineKeyboardBuilder()
    text_lines = [
        "💬 <b>Темы диалогов</b>",
        "",
        f"Страница {page + 1} из {total_pages}. Выберите тему для настройки:",
    ]
    current_section = None
    for section, topic in page_topics:
        if section != current_section:
            label = dict(TOPIC_ADMIN_SECTION_ORDER).get(section, section)
            text_lines.extend(["", f"<b>{html.escape(label)}</b>"])
            current_section = section
        text_lines.append(f"• {html.escape(topic.name)}")
        builder.row(InlineKeyboardButton(
            text=topic_admin_button_text(topic, section),
            callback_data=f"edit_topic_{topic.slug}",
        ))
    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"admin_topics_list_{target}",
    ))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_section_ai"))

    await send_smart_content(event, "\n".join(text_lines), None, builder.as_markup())
    if isinstance(event, CallbackQuery):
        await event.answer()


@router.callback_query(F.data.startswith("edit_topic_"))
async def edit_topic_menu(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.CONTENT, state=state):
        return
    await _clear_admin_navigation_state(state)
    slug = callback.data.removeprefix("edit_topic_")

    async with async_session_maker() as session:
        topic = await session.scalar(select(Topic).where(Topic.slug == slug))

    if not topic:
        await callback.answer("Тема не найдена.", show_alert=True)
        return

    text, markup = _build_edit_topic_view(topic, slug)
    await send_smart_content(callback, text, None, markup)
    await callback.answer()


@router.callback_query(F.data.startswith("rename_topic_"))
async def rename_topic_start(callback: CallbackQuery, state: FSMContext):
    if not await require_permission(callback, AdminPermission.CONTENT, state=state):
        return
    slug = callback.data.removeprefix("rename_topic_")
    async with async_session_maker() as session:
        topic = await session.scalar(select(Topic).where(Topic.slug == slug))
    if not topic:
        await callback.answer("Тема не найдена.", show_alert=True)
        return

    await state.set_state(AdminStates.edit_topic_name)
    await state.update_data(slug=slug)

    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Назад", callback_data=f"edit_topic_{slug}")
    builder.adjust(1)

    prompt_text = (
        f"✏️ <b>Переименование темы</b>\n\n"
        f"🆔 ID темы: <code>{html.escape(slug)}</code>\n"
        f"Текущее название: <b>{html.escape(topic.name)}</b>\n\n"
        f"Отправьте новое название темы (до 120 символов):"
    )
    await send_smart_content(callback, prompt_text, None, builder.as_markup())
    await callback.answer()


@router.message(AdminStates.edit_topic_name, F.text, ~F.text.startswith('/'))
async def save_topic_name(message: Message, state: FSMContext):
    if not await require_permission(message, AdminPermission.CONTENT, state=state):
        return
    data = await state.get_data()
    slug = data.get("slug")
    if not slug:
        await state.clear()
        return

    new_name = " ".join((message.text or "").splitlines()).strip()
    cancel_builder = InlineKeyboardBuilder()
    cancel_builder.button(text="⬅️ Назад", callback_data=f"edit_topic_{slug}")
    cancel_builder.adjust(1)

    if not new_name:
        await message.answer("Название не может быть пустым. Отправьте новое название:", reply_markup=cancel_builder.as_markup())
        return
    if len(new_name) > 120:
        await message.answer("Название слишком длинное (максимум 120 символов). Отправьте более короткий вариант:", reply_markup=cancel_builder.as_markup())
        return

    async with async_session_maker() as session:
        topic = await session.scalar(select(Topic).where(Topic.slug == slug))
        if not topic:
            await state.clear()
            await message.answer("Тема не найдена.")
            return
        topic.name = new_name
        await session.commit()
        text, markup = _build_edit_topic_view(topic, slug)

    await state.clear()
    await message.answer("✅ Название темы обновлено!\n\n" + text, reply_markup=markup, parse_mode="HTML")


@router.callback_query(F.data.startswith("download_prompt_"))
async def download_topic_prompt(callback: CallbackQuery, bot: Bot):
    slug = callback.data.removeprefix("download_prompt_")

    async with async_session_maker() as session:
        topic = await session.scalar(select(Topic).where(Topic.slug == slug))
        content = topic.system_prompt if topic and topic.system_prompt else "Prompt is empty."
        topic_name = topic.name if topic else slug

    file_data = content.encode('utf-8')
    input_file = BufferedInputFile(file_data, filename=f"prompt_{slug}.txt")

    await callback.message.answer_document(
        input_file,
        caption=f"📄 Промпт для темы: <b>{html.escape(topic_name)}</b>",
        parse_mode='HTML',
    )
    await callback.answer()


@router.callback_query(F.data.startswith("set_prompt_"))
async def set_prompt_start(callback: CallbackQuery, state: FSMContext):
    slug = callback.data.removeprefix("set_prompt_")
    await state.set_state(AdminStates.edit_topic_prompt)
    await state.update_data(slug=slug)

    # Кнопка назад ведет к редактированию темы, а не в главное меню
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Назад", callback_data=f"edit_topic_{slug}")

    msg = await callback.message.answer("Пришлите новый системный промпт (можно .txt файл):",
                                        reply_markup=builder.as_markup())
    await state.update_data(last_msg_id=msg.message_id)
    try:
        await callback.message.delete()
    except:
        pass


@router.message(AdminStates.edit_topic_prompt, ~F.text.startswith('/'))
async def save_topic_prompt(message: Message, state: FSMContext, bot: Bot):
    data = await state.get_data()
    slug = data.get('slug')
    if not slug:
        await state.clear()
        await message.answer("⚠️ Сессия редактирования промпта устарела. Откройте тему заново.")
        return

    prompt = ""
    if message.document:
        file = await bot.download(message.document)
        raw_bytes = file.read() if file is not None else b""
        try:
            prompt = raw_bytes.decode('utf-8-sig')
        except UnicodeDecodeError:
            try:
                prompt = raw_bytes.decode('cp1251')
            except UnicodeDecodeError:
                await message.answer("❌ Не удалось прочитать файл промпта (поддерживаются UTF-8 и Windows-1251).")
                return
    elif message.text:
        prompt = message.text
    else:
        await message.answer("❌ Пришлите новый системный промпт текстом или .txt файлом.")
        return

    prompt = (prompt or "").strip()
    if not prompt:
        await message.answer("❌ Системный промпт не может быть пустым.")
        return

    await clean_chat_after_input(message, state)
    async with async_session_maker() as session:
        topic = await session.scalar(select(Topic).where(Topic.slug == slug))
        if not topic:
            await state.clear()
            await message.answer("⚠️ Тема не найдена.")
            return
        topic.system_prompt = prompt
        await session.commit()

    asyncio.create_task(send_temp_notification(bot, message.chat.id, "✅ Промпт обновлен!"))
    await state.clear()

    await admin_topics_list(message)


@router.callback_query(F.data.startswith("toggle_topic_paid_"))
async def toggle_topic_paid(callback: CallbackQuery):
    slug = callback.data.removeprefix("toggle_topic_paid_")
    async with async_session_maker() as session:
        topic = await session.scalar(select(Topic).where(Topic.slug == slug))
        if topic:
            topic.is_paid = not topic.is_paid
            await session.commit()
    await callback.answer("Обновлено")
    await edit_topic_menu(_callback_with_data(callback, f"edit_topic_{slug}"))


@router.callback_query(F.data.startswith("attach_kb_"))
async def attach_kb_list(callback: CallbackQuery):
    payload = callback.data.removeprefix("attach_kb_")
    if "_page_" in payload:
        slug, page_raw = payload.rsplit("_page_", 1)
        try:
            page = int(page_raw)
        except (TypeError, ValueError):
            page = 0
    else:
        slug = payload
        page = 0
    page_size = 10

    async with async_session_maker() as session:
        topic = await session.scalar(
            select(Topic).where(Topic.slug == slug).options(selectinload(Topic.knowledge_base_files)))
        if not topic:
            await callback.answer("Тема не найдена или удалена.", show_alert=True)
            return
        total = await session.scalar(select(func.count(KnowledgeBase.id))) or 0
        total_pages = max(1, math.ceil(total / page_size)) if total else 1
        page = max(0, min(page, total_pages - 1))
        files = await session.execute(
            select(KnowledgeBase).order_by(KnowledgeBase.id.desc()).limit(page_size).offset(page * page_size)
        )
        files = files.scalars().all()
        attached_ids = [f.id for f in topic.knowledge_base_files]
        topic_name = topic.name or slug

    builder = InlineKeyboardBuilder()
    for f in files:
        icon = "✅" if f.id in attached_ids else "⭕️"
        builder.row(InlineKeyboardButton(text=f"{icon} {f.filename}", callback_data=f"toggle_kb_{slug}_{f.id}"))

    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"attach_kb_{slug}_page_{target}",
    ))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data=f"edit_topic_{slug}"))

    text = (
        f"📎 <b>Управление знаниями для: {html.escape(topic_name)}</b>\n\n"
        f"Здесь вы решаете, какие документы AI должен читать при ответе на вопросы в этой теме.\n\n"
        f"✅ — Файл используется (AI его видит)\n"
        f"⭕️ — Файл отключен (AI его игнорирует)\n\n"
        f"<i>Нажимайте на кнопки ниже, чтобы переключить статус:</i>"
    )

    await send_smart_content(callback, text, None, builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("toggle_kb_"))
async def toggle_kb(callback: CallbackQuery):
    parts = callback.data.split("_")
    try:
        fid = int(parts[-1])
    except (IndexError, ValueError):
        await callback.answer("Некорректный файл.", show_alert=True)
        return
    slug = "_".join(parts[2:-1])

    async with async_session_maker() as session:
        topic = await session.scalar(
            select(Topic).where(Topic.slug == slug).options(selectinload(Topic.knowledge_base_files)))
        kb_file = await session.get(KnowledgeBase, fid)
        if not topic or not kb_file:
            await callback.answer("Тема или файл базы знаний уже удалены.", show_alert=True)
            return

        if kb_file in topic.knowledge_base_files:
            topic.knowledge_base_files.remove(kb_file)
        else:
            topic.knowledge_base_files.append(kb_file)
        await session.commit()

    new_callback = callback.model_copy(update={"data": f"attach_kb_{slug}"})
    await attach_kb_list(new_callback)


@router.callback_query(F.data == "admin_mailing")
async def mailing_start(callback: CallbackQuery, state: FSMContext):
    if not await require_permission(callback, AdminPermission.MAILING, state=state):
        return
    await state.clear()
    await state.set_state(AdminStates.mailing_content)
    # Сбрасываем данные рассылки при новом старте
    await state.update_data(mail_text="", mail_media_id=None, mail_media_type=None, mail_btn_text=None,
                            mail_btn_action=None, mail_audience="all")

    msg = await callback.message.answer(
        "📣 <b>Создание рассылки</b>\n\nПришлите сообщение (текст, фото или видео), которое хотите отправить пользователям:",
        reply_markup=kb.back_to_previous_menu("admin_section_automation"), parse_mode='HTML')
    await state.update_data(last_msg_id=msg.message_id)
    try:
        await callback.message.delete()
    except:
        pass
    await callback.answer()


@router.message(AdminStates.mailing_content, ~F.text.startswith('/'))
async def mailing_receive_first(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)

    text = message.html_text or message.caption or message.text or ""
    mid = None
    mtype = None
    if message.photo:
        mid = message.photo[-1].file_id
        mtype = 'photo'
    elif message.video:
        mid = message.video.file_id
        mtype = 'video'

    if not text and not mid:
        await message.answer("Добавьте текст, фото или видео для рассылки.")
        return

    await state.update_data(mail_text=text, mail_media_id=mid, mail_media_type=mtype)

    if mid and text and len(text) > 1024:
        await message.answer(
            f"⚠️ <b>Внимание:</b> текст ({len(text)} символов) превышает лимит подписи к медиа (1024).\n"
            f"Рассылка будет отправлена двумя сообщениями: сначала медиа, затем текст с кнопкой.\n\n"
            f"Чтобы отправить одним сообщением — сократите текст до 1024 символов.",
            parse_mode='HTML'
        )

    await show_mailing_preview(message.chat.id, state, bot)


async def show_mailing_preview(chat_id, state: FSMContext, bot: Bot):
    data = await state.get_data()
    text = data.get('mail_text', '')
    mid = data.get('mail_media_id')
    mtype = data.get('mail_media_type')

    btn_text = data.get('mail_btn_text')
    btn_action = data.get('mail_btn_action')

    # Формируем кнопку для предпросмотра
    preview_markup = None
    if btn_text and btn_action:
        builder = InlineKeyboardBuilder()
        if btn_action.startswith("http") or btn_action.startswith("tg://"):
            builder.button(text=btn_text, url=btn_action)
        else:
            builder.button(text=btn_text, callback_data="dummy_btn")
        preview_markup = builder.as_markup()

    # Отправляем "черновик"
    await bot.send_message(chat_id, "👁 <b>ПРЕДПРОСМОТР (так увидит пользователь):</b>", parse_mode='HTML')

    try:
        if mid:
            if text and len(text) > 1024:
                if mtype == 'photo':
                    await bot.send_photo(chat_id, mid)
                elif mtype == 'video':
                    await bot.send_video(chat_id, mid)
                await bot.send_message(chat_id, text, reply_markup=preview_markup, parse_mode='HTML')
            else:
                if mtype == 'photo':
                    await bot.send_photo(chat_id, mid, caption=text, reply_markup=preview_markup, parse_mode='HTML')
                elif mtype == 'video':
                    await bot.send_video(chat_id, mid, caption=text, reply_markup=preview_markup, parse_mode='HTML')
        else:
            await bot.send_message(chat_id, text, reply_markup=preview_markup, parse_mode='HTML')
    except Exception as e:
        await bot.send_message(chat_id, f"⚠️ Ошибка предпросмотра: {e}")

    # Меню управления
    audience = data.get('mail_audience', 'all')
    await bot.send_message(chat_id, "⚙️ <b>Меню рассылки:</b>", reply_markup=kb.mailing_preview_keyboard(audience),
                           parse_mode='HTML')


@router.callback_query(F.data == "mail_preview_back")
async def mail_preview_back_handler(callback: CallbackQuery, state: FSMContext, bot: Bot):
    await state.set_state(AdminStates.mailing_content)
    try:
        await callback.message.delete()
    except:
        pass
    await show_mailing_preview(callback.message.chat.id, state, bot)


@router.callback_query(F.data == "mail_edit_text")
async def mail_edit_text_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.mailing_edit_text)
    msg = await callback.message.answer(
        "✏️ Введите новый текст рассылки:",
        reply_markup=kb.back_to_previous_menu("mail_preview_back"),
    )
    await state.update_data(last_msg_id=msg.message_id)
    await callback.answer()


@router.message(AdminStates.mailing_edit_text, ~F.text.startswith('/'))
async def mail_edit_text_save(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    text = message.html_text or message.text
    await state.update_data(mail_text=text)

    data = await state.get_data()
    if data.get('mail_media_id') and text and len(text) > 1024:
        await message.answer(
            f"⚠️ Текст ({len(text)} символов) превышает лимит подписи к медиа (1024). "
            f"Рассылка будет отправлена двумя сообщениями.",
            parse_mode='HTML'
        )

    await show_mailing_preview(message.chat.id, state, bot)


@router.callback_query(F.data == "mail_edit_media")
async def mail_edit_media_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.mailing_edit_media)
    msg = await callback.message.answer(
        "🖼 Пришлите новое фото или видео (или напишите «нет», чтобы удалить медиа):",
        reply_markup=kb.back_to_previous_menu("mail_preview_back"),
    )
    await state.update_data(last_msg_id=msg.message_id)
    await callback.answer()


@router.message(AdminStates.mailing_edit_media, ~F.text.startswith('/'))
async def mail_edit_media_save(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)

    if message.text and message.text.lower() == 'нет':
        await state.update_data(mail_media_id=None, mail_media_type=None)
    else:
        mid = None
        mtype = None
        if message.photo:
            mid = message.photo[-1].file_id
            mtype = 'photo'
        elif message.video:
            mid = message.video.file_id
            mtype = 'video'

        if mid:
            await state.update_data(mail_media_id=mid, mail_media_type=mtype)

    await show_mailing_preview(message.chat.id, state, bot)


@router.callback_query(F.data == "mail_setup_btn")
async def mail_setup_btn(callback: CallbackQuery, state: FSMContext | None = None):
    if state is not None:
        await state.set_state(AdminStates.mailing_content)
    await send_smart_content(callback, "🔘 <b>Настройка кнопки</b>\nВыберите действие:", None,
                             kb.mailing_buttons_type_keyboard())


@router.callback_query(F.data.in_({"mail_btn_clear", "mail_btn_clear_confirmed"}))
async def mail_btn_clear(callback: CallbackQuery, state: FSMContext, bot: Bot):
    if callback.data != "mail_btn_clear_confirmed":
        await _ask_admin_confirmation(
            callback,
            "Кнопка из черновика рассылки будет удалена. Текст и аудитория рассылки сохранятся.",
            "mail_btn_clear_confirmed",
            "mail_setup_btn",
        )
        return
    await state.set_state(AdminStates.mailing_content)
    await state.update_data(mail_btn_text=None, mail_btn_action=None)
    await show_mailing_preview(callback.message.chat.id, state, bot)


@router.callback_query(F.data.startswith("mail_btn_preset_"))
async def mail_btn_preset(callback: CallbackQuery, state: FSMContext, bot: Bot):
    await state.set_state(AdminStates.mailing_content)
    preset = callback.data.split("mail_btn_preset_")[1]

    text = ""
    action = ""

    if preset == "sub":
        text = "💳 Продлить доступ к программе"
        action = "pay_buy_subscription"
    elif preset == "topup":
        text = "💰 Пополнить баланс"
        action = "open_payment_menu"

    await state.update_data(mail_btn_text=text, mail_btn_action=action)
    await show_mailing_preview(callback.message.chat.id, state, bot)


@router.callback_query(F.data == "mail_btn_custom_link")
async def mail_btn_custom_link(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.mailing_btn_text)
    msg = await callback.message.answer(
        "📝 Введите текст для кнопки:",
        reply_markup=kb.back_to_previous_menu("mail_preview_back"),
    )
    await state.update_data(last_msg_id=msg.message_id)
    await callback.answer()


@router.message(AdminStates.mailing_btn_text, ~F.text.startswith('/'))
async def mail_save_btn_text(message: Message, state: FSMContext):
    await clean_chat_after_input(message, state)
    button_text = (message.text or "").strip()
    if not button_text:
        await message.answer("Текст кнопки не может быть пустым. Попробуйте ещё раз:")
        return
    await state.update_data(mail_btn_text=button_text)

    await state.set_state(AdminStates.mailing_btn_url)
    msg = await message.answer(
        "🔗 Введите ссылку (https://... или tg://...):",
        reply_markup=kb.back_to_previous_menu("mail_preview_back"),
    )
    await state.update_data(last_msg_id=msg.message_id)


@router.message(AdminStates.mailing_btn_url, ~F.text.startswith('/'))
async def mail_save_btn_url(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    url = message.text.strip()
    if not url.startswith("http") and not url.startswith("tg://"):
        msg = await message.answer(
            "❌ Ссылка должна начинаться с http://, https:// или tg://",
            reply_markup=kb.back_to_previous_menu("mail_preview_back"),
        )
        asyncio.create_task(send_temp_notification(bot, message.chat.id, "❌ Некорректная ссылка"))
        return

    await state.update_data(mail_btn_action=url)
    await show_mailing_preview(message.chat.id, state, bot)


@router.callback_query(F.data.in_({"mail_send_final", "mail_send_final_confirmed"}))
async def mail_send_final(callback: CallbackQuery, state: FSMContext, bot: Bot):
    if callback.data != "mail_send_final_confirmed":
        await _ask_admin_confirmation(
            callback,
            "Рассылка будет поставлена в очередь для выбранной аудитории. Продолжить?",
            "mail_send_final_confirmed",
            "mail_preview_back",
        )
        return
    data = await state.get_data()

    text = data.get('mail_text')
    mid = data.get('mail_media_id')
    mtype = data.get('mail_media_type')
    btn_text = data.get('mail_btn_text')
    btn_action = data.get('mail_btn_action')

    audience = data.get('mail_audience', 'all')

    async with async_session_maker() as session:
        session.add(Mailing(
            text=text,
            media_file_id=mid,
            media_file_type=mtype,
            button_text=btn_text,
            button_action=btn_action,
            target_audience=audience
        ))
        await session.commit()

    from keyboards import AUDIENCE_LABELS
    label = AUDIENCE_LABELS.get(audience, audience)
    asyncio.create_task(send_temp_notification(bot, callback.message.chat.id, f"✅ Рассылка в очередь! Аудитория: {label}"))
    await state.clear()

    class FakeUpdate:
        def __init__(self, msg, data):
            self.message = msg
            self.data = data
            self.from_user = msg.from_user
            self.bot = msg.bot
            self.chat = msg.chat
            self.answer = callback.answer

    fake_cb = FakeUpdate(callback.message, "admin_section_automation")
    await admin_section_menu(fake_cb)


@router.callback_query(F.data == "mail_set_audience")
async def mail_set_audience(callback: CallbackQuery, state: FSMContext | None = None):
    if state is not None:
        await state.set_state(AdminStates.mailing_content)
    await send_smart_content(
        callback,
        "🎯 <b>Кому отправить рассылку?</b>\n\n"
        "👥 <b>Все пользователи</b> — всем кто когда-либо запускал бота\n"
        "👤 <b>Только мне</b> — тестовая отправка только вам\n"
        "🟢 <b>Активные</b> — писали боту за последние 7 дней\n"
        "🔴 <b>Неактивные</b> — молчат больше 7 дней\n"
        "💳 <b>С подпиской</b> — у кого сейчас активная подписка\n"
        "🚫 <b>Без подписки</b> — подписка истекла или не оформлялась\n"
        "🌀 <b>Не прошли воронку</b> — начали, но не дошли до конца\n"
        "💰 <b>Оплатили с лендинга</b> — есть оплата через лендинг/GetCourse",
        None,
        kb.mailing_audience_keyboard()
    )


@router.callback_query(F.data.startswith("mail_audience_"))
async def mail_audience_selected(callback: CallbackQuery, state: FSMContext, bot: Bot):
    await state.set_state(AdminStates.mailing_content)
    audience = callback.data.split("mail_audience_")[1]
    await state.update_data(mail_audience=audience)
    await callback.answer(f"Выбрано: {kb.AUDIENCE_LABELS.get(audience, audience)}")
    try:
        await callback.message.delete()
    except:
        pass
    await show_mailing_preview(callback.message.chat.id, state, bot)


@router.callback_query(F.data == "admin_ai_settings")
async def admin_ai_settings(event, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)

        provider = normalize_provider(conf.provider)
        or_model = getattr(conf, "openrouter_model", None) or OPENROUTER_DEFAULT_MODEL
        if provider == "OpenRouter":
            model_name = or_model
        else:
            model_name = getattr(conf, f"{provider.lower()}_model", None) or conf.openai_model

        oa_key = "✅ Установлен" if conf.openai_api_key else "❌ Не установлен"
        ds_key = "✅ Установлен" if conf.deepseek_api_key else "❌ Не установлен"
        kie_key = "✅ Установлен" if getattr(conf, "kie_api_key", None) else "❌ Не установлен"
        or_key = "✅ Установлен" if getattr(conf, "openrouter_api_key", None) else "❌ Не установлен"
        fb_status = (
            f"🟢 Вкл ({conf.fallback_provider or 'не задан'} / {conf.fallback_model or 'по умолчанию'})"
            if getattr(conf, "allow_fallback", False)
            else "⚪️ Выкл"
        )
        temp_val = 0.7 if getattr(conf, "temperature", None) is None else float(conf.temperature)
        max_tok = int(getattr(conf, "max_tokens", None) or 4096)

    text = (
        f"🤖 <b>Настройки ИИ</b>\n\n"
        f"▫️ Текущий провайдер: <b>{provider}</b>\n"
        f"▫️ Активная модель: <code>{model_name}</code>\n"
        f"▫️ Fallback: <b>{fb_status}</b>\n"
        f"▫️ Temperature: <b>{temp_val:g}</b> | Max Tokens: <b>{max_tok}</b>\n\n"
        f"🔑 <b>Ключи:</b>\n"
        f"▫️ OpenAI: <b>{oa_key}</b>\n"
        f"▫️ DeepSeek: <b>{ds_key}</b>\n"
        f"▫️ KIE: <b>{kie_key}</b>\n"
        f"▫️ OpenRouter: <b>{or_key}</b>"
    )
    await send_smart_content(event, text, None, kb.ai_settings_keyboard(provider))


@router.callback_query(F.data == "admin_ai_runtime_settings")
async def admin_ai_runtime_settings(event, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        allow_fb = bool(getattr(conf, "allow_fallback", False))
        fb_prov = getattr(conf, "fallback_provider", None)
        fb_mod = getattr(conf, "fallback_model", None)
        temp_val = 0.7 if getattr(conf, "temperature", None) is None else float(conf.temperature)
        max_tok = int(getattr(conf, "max_tokens", None) or 4096)
        trans_prov = normalize_provider(getattr(conf, "transcription_provider", "OpenAI") or "OpenAI")
        max_voice = int(getattr(conf, "max_voice_duration_sec", 180) or 180)

    text = (
        "🛡 <b>Параметры и Fallback ИИ</b>\n\n"
        f"▫️ Fallback: <b>{'Включён' if allow_fb else 'Выключен'}</b>\n"
        f"▫️ Fallback провайдер: <b>{fb_prov or 'не задан'}</b>\n"
        f"▫️ Fallback модель: <code>{fb_mod or 'по умолчанию'}</code>\n"
        f"▫️ Temperature: <b>{temp_val:g}</b> (0.0 – 2.0)\n"
        f"▫️ Max Tokens: <b>{max_tok}</b> (256 – 16384)\n"
        f"▫️ Транскрибация аудио: <b>{trans_prov}</b>\n"
        f"▫️ Лимит голосовых: <b>{max_voice} сек</b>"
    )
    markup = kb.ai_runtime_settings_keyboard(
        allow_fallback=allow_fb,
        fallback_provider=fb_prov,
        fallback_model=fb_mod,
        temperature=temp_val,
        max_tokens=max_tok,
        transcription_provider=trans_prov,
        max_voice_duration_sec=max_voice,
    )
    await send_smart_content(event, text, None, markup)


@router.callback_query(F.data == "admin_ai_toggle_fallback")
async def admin_ai_toggle_fallback(callback: CallbackQuery, state: FSMContext | None = None):
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.allow_fallback = not bool(getattr(conf, "allow_fallback", False))
        new_val = conf.allow_fallback
        await session.commit()
    await callback.answer(f"Fallback {'включён' if new_val else 'выключен'}")
    await admin_ai_runtime_settings(callback, state=state)


@router.callback_query(F.data == "admin_ai_fb_prov_menu")
async def admin_ai_fb_prov_menu(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        cur_fb = getattr(conf, "fallback_provider", None)
    await send_smart_content(
        callback,
        "🔁 Выберите резервного провайдера (Fallback):",
        None,
        kb.ai_fallback_provider_keyboard(cur_fb),
    )
    await callback.answer()


@router.callback_query(F.data.startswith("admin_ai_fb_prov_"))
async def admin_ai_fb_prov_select(callback: CallbackQuery, state: FSMContext | None = None):
    raw_choice = callback.data.removeprefix("admin_ai_fb_prov_")
    if raw_choice == "menu":
        return
    new_fb = None if raw_choice == "off" else normalize_provider(raw_choice)
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.fallback_provider = new_fb
        await session.commit()
    await callback.answer(f"Fallback провайдер: {new_fb or 'не задан'}")
    await admin_ai_runtime_settings(callback, state=state)


@router.callback_query(F.data == "admin_ai_set_fb_model")
async def admin_ai_set_fb_model_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_fallback_model)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        "🎯 Введите ID резервной модели (Fallback) или отправьте <code>-</code> чтобы использовать модель провайдера по умолчанию:",
        reply_markup=kb.back_to_previous_menu("admin_ai_runtime_settings"),
        parse_mode="HTML",
    )
    await callback.answer()


@router.message(AdminStates.set_fallback_model, ~F.text.startswith('/'))
async def save_ai_fallback_model(message: Message, state: FSMContext, bot: Bot):
    raw_val = (message.text or "").strip()
    new_val = None if raw_val in ("", "-", "none", "null") else raw_val
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.fallback_model = new_val
        await session.commit()
    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    callback_mock = type("obj", (object,), {
        "message": type("obj", (object,), {
            "chat": message.chat,
            "bot": bot,
            "message_id": msg_id,
            "edit_text": lambda *args, **kwargs: bot.edit_message_text(chat_id=message.chat.id, message_id=msg_id, *args, **kwargs),
        }),
        "bot": bot,
    })()
    await admin_ai_runtime_settings(callback_mock)


@router.callback_query(F.data == "admin_ai_set_temperature")
async def admin_ai_set_temperature_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_ai_temperature)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        "🌡 Введите значение <b>temperature</b> от <code>0.0</code> до <code>2.0</code> (рекомендуется 0.5–0.8):",
        reply_markup=kb.back_to_previous_menu("admin_ai_runtime_settings"),
        parse_mode="HTML",
    )
    await callback.answer()


@router.message(AdminStates.set_ai_temperature, ~F.text.startswith('/'))
async def save_ai_temperature(message: Message, state: FSMContext, bot: Bot):
    try:
        val = float((message.text or "").strip().replace(",", "."))
        if not math.isfinite(val) or val < 0.0 or val > 2.0:
            raise ValueError
    except (ValueError, TypeError):
        await message.answer("❌ Введите число от 0.0 до 2.0.")
        return
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.temperature = round(val, 2)
        await session.commit()
    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    callback_mock = type("obj", (object,), {
        "message": type("obj", (object,), {
            "chat": message.chat,
            "bot": bot,
            "message_id": msg_id,
            "edit_text": lambda *args, **kwargs: bot.edit_message_text(chat_id=message.chat.id, message_id=msg_id, *args, **kwargs),
        }),
        "bot": bot,
    })()
    await admin_ai_runtime_settings(callback_mock)


@router.callback_query(F.data == "admin_ai_set_max_tokens")
async def admin_ai_set_max_tokens_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_ai_max_tokens)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        "📏 Введите лимит <b>max_tokens</b> ответа ИИ (целое число от <code>256</code> до <code>16384</code>, по умолчанию 4096):",
        reply_markup=kb.back_to_previous_menu("admin_ai_runtime_settings"),
        parse_mode="HTML",
    )
    await callback.answer()


@router.message(AdminStates.set_ai_max_tokens, ~F.text.startswith('/'))
async def save_ai_max_tokens(message: Message, state: FSMContext, bot: Bot):
    try:
        val = int((message.text or "").strip())
        if val < 256 or val > 16384:
            raise ValueError
    except (ValueError, TypeError):
        await message.answer("❌ Введите целое число от 256 до 16384.")
        return
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.max_tokens = val
        await session.commit()
    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    callback_mock = type("obj", (object,), {
        "message": type("obj", (object,), {
            "chat": message.chat,
            "bot": bot,
            "message_id": msg_id,
            "edit_text": lambda *args, **kwargs: bot.edit_message_text(chat_id=message.chat.id, message_id=msg_id, *args, **kwargs),
        }),
        "bot": bot,
    })()
    await admin_ai_runtime_settings(callback_mock)


@router.callback_query(F.data == "admin_ai_toggle_transcription_provider")
async def admin_ai_toggle_transcription_provider(callback: CallbackQuery, state: FSMContext | None = None):
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        cur = normalize_provider(getattr(conf, "transcription_provider", "OpenAI") or "OpenAI")
        conf.transcription_provider = "KIE" if cur == "OpenAI" else "OpenAI"
        new_prov = conf.transcription_provider
        await session.commit()
    await callback.answer(f"Транскрибация: {new_prov}")
    await admin_ai_runtime_settings(callback, state=state)


@router.callback_query(F.data == "admin_ai_set_max_voice_sec")
async def admin_ai_set_max_voice_sec_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_max_voice_duration)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        "⏱ Введите максимальную длительность голосового сообщения в секундах (от <code>10</code> до <code>3600</code>):",
        reply_markup=kb.back_to_previous_menu("admin_ai_runtime_settings"),
        parse_mode="HTML",
    )
    await callback.answer()


@router.message(AdminStates.set_max_voice_duration, ~F.text.startswith('/'))
async def save_max_voice_duration(message: Message, state: FSMContext, bot: Bot):
    try:
        val = int((message.text or "").strip())
        if val < 10 or val > 3600:
            raise ValueError
    except (ValueError, TypeError):
        await message.answer("❌ Введите целое число от 10 до 3600 секунд.")
        return
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.max_voice_duration_sec = val
        await session.commit()
    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    callback_mock = type("obj", (object,), {
        "message": type("obj", (object,), {
            "chat": message.chat,
            "bot": bot,
            "message_id": msg_id,
            "edit_text": lambda *args, **kwargs: bot.edit_message_text(chat_id=message.chat.id, message_id=msg_id, *args, **kwargs),
        }),
        "bot": bot,
    })()
    await admin_ai_runtime_settings(callback_mock)


@router.callback_query(F.data.startswith("ai_provider_"))
async def set_ai_provider(callback: CallbackQuery, bot: Bot):
    provider = normalize_provider(callback.data.split("_")[-1])
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.provider = provider
        await session.commit()
    await callback.answer(f"Провайдер изменен на {provider}")
    await admin_ai_settings(callback)


@router.callback_query(F.data == "admin_ai_keys")
async def admin_ai_keys(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)

    or_model = getattr(conf, "openrouter_model", None) or OPENROUTER_DEFAULT_MODEL
    text = (
        "⚙️ <b>Провайдеры и модели</b>\n\n"
        f"▫️ Модель OpenAI: <code>{conf.openai_model}</code>\n"
        f"▫️ Модель DeepSeek: <code>{conf.deepseek_model}</code>\n"
        f"▫️ Модель KIE: <code>{conf.kie_model}</code>\n"
        f"▫️ Модель OpenRouter: <code>{or_model}</code>\n"
        f"▫️ Vision KIE: <code>{conf.vision_model}</code>\n"
        f"▫️ Генерация KIE: <code>{conf.image_generation_model}</code>\n"
        f"▫️ Редактирование KIE: <code>{conf.image_edit_model}</code>\n"
        f"▫️ Транскрибация KIE: <code>{conf.kie_transcription_model}</code>\n"
        f"▫️ Первых ходов диалога (пар вопрос-ответ): <b>{conf.context_limit_first}</b>\n"
        f"▫️ Последних ходов диалога (пар вопрос-ответ): <b>{conf.context_limit_recent}</b>"
    )
    await send_smart_content(
        callback,
        text,
        None,
        kb.ai_keys_models_keyboard(
            conf.context_limit_first,
            conf.context_limit_recent,
            conf.openai_model,
            conf.deepseek_model,
            conf.kie_model,
            conf.vision_model,
            conf.image_generation_model,
            conf.image_edit_model,
            conf.kie_transcription_model,
            openrouter_model=or_model,
        ),
    )


# --- Настройка памяти ---

@router.callback_query(F.data == "set_mem_first")
async def set_mem_first_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_limit_first)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        "Введите количество <b>ПЕРВЫХ ходов</b> (пар вопрос-ответ), которые бот должен помнить всегда.\n\nОбычно: 2–5.",
        reply_markup=kb.back_to_previous_menu("admin_ai_keys"),
        parse_mode='HTML'
    )
    await callback.answer()


async def _refresh_admin_ai_keys(chat, bot: Bot, msg_id: int | None):
    """Render admin_ai_keys cleanly either by editing the tracked message or sending a new one."""
    async def _edit_or_send(*args, **kwargs):
        if msg_id:
            try:
                return await bot.edit_message_text(chat_id=chat.id, message_id=msg_id, *args, **kwargs)
            except Exception:
                pass
        return await bot.send_message(chat_id=chat.id, *args, **kwargs)

    proxy_event = SimpleNamespace(
        message=SimpleNamespace(
            chat=chat,
            bot=bot,
            message_id=msg_id,
            edit_text=_edit_or_send,
        ),
        bot=bot,
    )
    await admin_ai_keys(proxy_event)


@router.message(AdminStates.set_limit_first, F.text, ~F.text.startswith('/'))
async def save_mem_first(message: Message, state: FSMContext, bot: Bot):
    try:
        val = int((message.text or "").strip())
        if val < 0:
            raise ValueError
        async with async_session_maker() as session:
            conf = await session.get(AIConfig, 1)
            conf.context_limit_first = val
            await session.commit()
    except (TypeError, ValueError):
        await message.answer("❌ Введите целое неотрицательное число.")
        return

    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    await _refresh_admin_ai_keys(message.chat, bot, msg_id)


@router.callback_query(F.data == "set_mem_recent")
async def set_mem_recent_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_limit_recent)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        "Введите количество <b>ПОСЛЕДНИХ ходов</b> (пар вопрос-ответ), которые бот должен помнить.\n\nОбычно: 10–20.",
        reply_markup=kb.back_to_previous_menu("admin_ai_keys"),
        parse_mode='HTML'
    )
    await callback.answer()


@router.message(AdminStates.set_limit_recent, F.text, ~F.text.startswith('/'))
async def save_mem_recent(message: Message, state: FSMContext, bot: Bot):
    try:
        val = int((message.text or "").strip())
        if val < 0:
            raise ValueError
        async with async_session_maker() as session:
            conf = await session.get(AIConfig, 1)
            conf.context_limit_recent = val
            await session.commit()
    except (TypeError, ValueError):
        await message.answer("❌ Введите целое неотрицательное число.")
        return

    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    await _refresh_admin_ai_keys(message.chat, bot, msg_id)


# -- Провайдеры --

@router.callback_query(F.data == "set_prov_deepseek")
async def set_provider_deepseek(callback: CallbackQuery):
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.provider = 'DeepSeek'
        await session.commit()
    await admin_ai_settings(callback)


@router.callback_query(F.data == "set_prov_openai")
async def set_provider_openai(callback: CallbackQuery):
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.provider = 'OpenAI'
        await session.commit()
    await admin_ai_settings(callback)


# -- Ключи --

@router.callback_query(F.data == "set_ai_apikey")
async def set_ai_apikey(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_ai_key)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        "Пожалуйста, отправьте новый API ключ для OpenAI.",
        reply_markup=kb.back_to_previous_menu("admin_ai_keys")
    )
    await callback.answer()


@router.message(AdminStates.set_ai_key, F.text, ~F.text.startswith('/'))
async def save_ai_key(message: Message, state: FSMContext, bot: Bot):
    key_val = (message.text or "").strip()
    if not key_val:
        await message.answer("❌ API-ключ не может быть пустым.")
        return
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.openai_api_key = key_val
        await session.commit()
    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    await _refresh_admin_ai_keys(message.chat, bot, msg_id)


@router.callback_query(F.data == "set_ds_apikey")
async def set_ds_apikey(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_deepseek_key)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        "Пожалуйста, отправьте новый API ключ для DeepSeek.",
        reply_markup=kb.back_to_previous_menu("admin_ai_keys")
    )
    await callback.answer()


@router.callback_query(F.data == "set_kie_apikey")
async def set_kie_apikey(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_kie_key)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text("Отправьте API ключ KIE.", reply_markup=kb.back_to_previous_menu("admin_ai_keys"))
    await callback.answer()


@router.message(AdminStates.set_kie_key, F.text, ~F.text.startswith('/'))
async def save_kie_key(message: Message, state: FSMContext, bot: Bot):
    key_val = (message.text or "").strip()
    if not key_val:
        await message.answer("❌ API-ключ не может быть пустым.")
        return
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.kie_api_key = key_val
        conf.kie_credit_alert_sent = False
        await session.commit()
    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    await _refresh_admin_ai_keys(message.chat, bot, msg_id)


@router.message(AdminStates.set_deepseek_key, F.text, ~F.text.startswith('/'))
async def save_ds_key(message: Message, state: FSMContext, bot: Bot):
    key_val = (message.text or "").strip()
    if not key_val:
        await message.answer("❌ API-ключ не может быть пустым.")
        return
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.deepseek_api_key = key_val
        await session.commit()
    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    await _refresh_admin_ai_keys(message.chat, bot, msg_id)


@router.callback_query(F.data == "set_openrouter_apikey")
async def set_openrouter_apikey(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.set_openrouter_key)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        "Пожалуйста, отправьте новый API ключ для OpenRouter.",
        reply_markup=kb.back_to_previous_menu("admin_ai_keys"),
        parse_mode='HTML',
    )
    await callback.answer()


@router.message(AdminStates.set_openrouter_key, F.text, ~F.text.startswith('/'))
async def save_openrouter_key(message: Message, state: FSMContext, bot: Bot):
    key_val = (message.text or "").strip()
    if not key_val:
        await message.answer("❌ API-ключ не может быть пустым.")
        return
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.openrouter_api_key = key_val
        await session.commit()
    data = await state.get_data()
    msg_id = data.get("message_id_to_edit")
    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    await _refresh_admin_ai_keys(message.chat, bot, msg_id)


@router.callback_query(F.data == "set_model_openrouter")
async def set_model_openrouter_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        cur_model = getattr(conf, "openrouter_model", None) or OPENROUTER_DEFAULT_MODEL

    await callback.message.edit_text(
        "📝 Выберите модель для <b>OpenRouter</b> из списка ниже:",
        reply_markup=kb.openrouter_models_keyboard(cur_model),
        parse_mode='HTML',
    )
    await callback.answer()


@router.callback_query(F.data.startswith("or_mod_"))
async def save_openrouter_model_cb(callback: CallbackQuery, bot: Bot):
    from openrouter_models import get_openrouter_model_by_index
    raw_idx = callback.data.removeprefix("or_mod_")
    try:
        idx = int(raw_idx)
    except (ValueError, TypeError):
        await callback.answer("Недопустимый параметр модели.", show_alert=True)
        return

    model_id = get_openrouter_model_by_index(idx)
    if not model_id:
        await callback.answer("Модель не найдена в каталоге.", show_alert=True)
        return

    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        conf.openrouter_model = model_id
        await session.commit()

    await callback.answer(f"Выбрана модель: {model_id}")
    await admin_ai_keys(callback)


# -- Модели --

@router.callback_query(F.data.startswith("set_model_"))
async def set_model_start(callback: CallbackQuery, state: FSMContext):
    target = callback.data.split("_")[2]
    if target not in ("openai", "deepseek", "kie"):
        await callback.answer("Неизвестный провайдер.", show_alert=True)
        return
    await state.set_state(AdminStates.set_model_name)
    await state.update_data(target_provider=target, message_id_to_edit=callback.message.message_id)

    builder = InlineKeyboardBuilder()

    # Предлагаем популярные модели кнопками (провайдер закодирован в callback_data — устойчиво к перезапуску)
    if target == 'openai':
        builder.button(text="gpt-4o", callback_data="quick_model_openai:gpt-4o")
        builder.button(text="gpt-4o-mini", callback_data="quick_model_openai:gpt-4o-mini")
    elif target == 'deepseek':
        builder.button(text="deepseek-chat", callback_data="quick_model_deepseek:deepseek-chat")
        builder.button(text="deepseek-reasoner", callback_data="quick_model_deepseek:deepseek-reasoner")
    else:
        for model in KIE_CHAT_MODELS:
            builder.button(text=model, callback_data=f"quick_model_kie:{model}")

    builder.button(text="⬅️ Назад", callback_data="admin_ai_keys")
    builder.adjust(2, 1)

    await callback.message.edit_text(
        f"📝 Введите название модели для <b>{target.upper()}</b>\n"
        f"(Или выберите из списка ниже):",
        reply_markup=builder.as_markup(),
        parse_mode='HTML'
    )
    await callback.answer()


@router.callback_query(F.data.startswith("quick_model_"))
async def quick_set_model(callback: CallbackQuery, state: FSMContext, bot: Bot):
    raw_payload = callback.data.removeprefix("quick_model_")
    data = await state.get_data()
    if ":" in raw_payload:
        target, model = raw_payload.split(":", 1)
    else:
        target = data.get("target_provider")
        model = raw_payload
    if target not in ("openai", "deepseek", "kie") or not (model or "").strip():
        await callback.answer("⚠️ Сессия выбора модели устарела. Откройте провайдера заново.", show_alert=True)
        return
    model = model.strip()
    msg_id = data.get("message_id_to_edit") or getattr(callback.message, "message_id", None)

    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        setattr(conf, f"{target}_model", model)
        await session.commit()

    await state.clear()
    await callback.answer(f"Выбрана модель: {model}")
    await _refresh_admin_ai_keys(callback.message.chat, bot, msg_id)


@router.message(AdminStates.set_model_name, F.text, ~F.text.startswith('/'))
async def save_model_name(message: Message, state: FSMContext, bot: Bot):
    data = await state.get_data()
    target = data.get("target_provider")
    if target not in ("openai", "deepseek", "kie"):
        await state.clear()
        await message.answer("⚠️ Сессия выбора модели устарела. Откройте провайдера заново.")
        return
    model = (message.text or "").strip()
    if not model:
        await message.answer("❌ Название модели не может быть пустым.")
        return
    msg_id = data.get("message_id_to_edit")

    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        setattr(conf, f"{target}_model", model)
        await session.commit()

    await state.clear()
    try:
        await message.delete()
    except Exception:
        pass
    await _refresh_admin_ai_keys(message.chat, bot, msg_id)


async def _show_kie_model_picker(callback: CallbackQuery, title: str, field: str, models: tuple[str, ...]):
    builder = InlineKeyboardBuilder()
    for model in models:
        builder.button(text=model, callback_data=f"save_kie_field_{field}_{model}")
    builder.button(text="⬅️ Назад", callback_data="admin_ai_keys")
    builder.adjust(1)
    await callback.message.edit_text(title, reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data == "set_kie_vision_model")
async def set_kie_vision_model(callback: CallbackQuery):
    await _show_kie_model_picker(callback, "Выберите KIE-модель для анализа фото:", "vision_model", KIE_VISION_MODELS)


@router.callback_query(F.data == "set_kie_image_model")
async def set_kie_image_model(callback: CallbackQuery):
    await _show_kie_model_picker(callback, "Выберите KIE-модель для генерации изображений:", "image_generation_model", KIE_IMAGE_MODELS)


@router.callback_query(F.data == "set_kie_image_edit_model")
async def set_kie_image_edit_model(callback: CallbackQuery):
    await _show_kie_model_picker(callback, "Выберите KIE-модель для редактирования изображений:", "image_edit_model", KIE_IMAGE_EDIT_MODELS)


@router.callback_query(F.data == "set_kie_transcription_model")
async def set_kie_transcription_model(callback: CallbackQuery):
    await _show_kie_model_picker(callback, "Выберите KIE-модель для транскрибации:", "kie_transcription_model", KIE_TRANSCRIPTION_MODELS)


@router.callback_query(F.data.startswith("save_kie_field_"))
async def save_kie_field(callback: CallbackQuery):
    allowed = {"vision_model", "image_generation_model", "image_edit_model", "kie_transcription_model"}
    payload = callback.data.removeprefix("save_kie_field_")
    field = next((name for name in allowed if payload.startswith(f"{name}_")), None)
    model = payload[len(field) + 1:] if field else ""
    if field not in allowed or not model:
        await callback.answer("Некорректная настройка", show_alert=True)
        return
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        setattr(conf, field, model)
        await session.commit()
    await callback.answer("Модель сохранена")
    await admin_ai_keys(callback)


@router.callback_query(F.data == "check_kie_credits")
async def check_kie_credits(callback: CallbackQuery):
    async with async_session_maker() as session:
        conf = await session.get(AIConfig, 1)
        key = conf.kie_api_key if conf else None
        base_url = conf.kie_base_url if conf else None
    if not key:
        await callback.answer("Ключ KIE не задан", show_alert=True)
        return
    try:
        credits = await remaining_credits(key, base_url or "https://api.kie.ai")
        await callback.answer(f"Остаток KIE: {credits:g}", show_alert=True)
    except Exception:
        logger.exception("KIE credits check failed")
        await callback.answer("Не удалось проверить кредиты KIE. Подробности в логах.", show_alert=True)


# --- ADMIN: Knowledge Base ---

_KB_ALLOWED_EXTENSIONS = {".pdf", ".docx", ".txt", ".md", ".xlsx"}
_KB_MAX_UPLOAD_BYTES = 15 * 1024 * 1024


@router.callback_query(F.data.startswith("admin_kb_page_"))
async def admin_kb_list(event, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    if isinstance(event, CallbackQuery):
        try:
            page = int(event.data.split("_")[-1])
        except (TypeError, ValueError):
            page = 0
    else:
        page = 0

    page_size = 10
    async with async_session_maker() as session:
        total = await session.scalar(select(func.count(KnowledgeBase.id))) or 0
        ai_conf = await session.get(AIConfig, 1)
    total_pages = max(1, math.ceil(total / page_size)) if total else 1
    page = max(0, min(page, total_pages - 1))

    async with async_session_maker() as session:
        files = await session.execute(
            select(KnowledgeBase).limit(page_size).offset(page * page_size).order_by(KnowledgeBase.id.desc())
        )
        files = files.scalars().all()

    import vector_store as _vector_store
    _vs_status_fn = getattr(_vector_store, "get_vector_store_status", None)
    vs_status = _vs_status_fn() if callable(_vs_status_fn) else {"ready": False, "last_error": None}
    has_openai_key = bool(ai_conf and (ai_conf.openai_api_key or "").strip())
    if has_openai_key:
        emb_status = "OpenAI embeddings ✅"
    else:
        emb_status = "⚠️ отключён (не задан OpenAI API ключ для embeddings)"
    if vs_status.get("last_error"):
        chroma_status = "⚠️ недоступна"
    elif vs_status.get("ready"):
        chroma_status = "OK ✅"
    else:
        chroma_status = "инициализируется"

    builder = kb.InlineKeyboardBuilder()
    for f in files:
        builder.row(kb.InlineKeyboardButton(text=f"🗑 {f.filename}", callback_data=f"confirm_del_kb_{f.id}_{page}"))

    builder.row(*kb.standard_pagination_row(page, total_pages, lambda target: f"admin_kb_page_{target}"))
    builder.row(kb.InlineKeyboardButton(text="➕ Загрузить файл", callback_data="upload_kb_start"))
    builder.row(kb.InlineKeyboardButton(text="⬅️ В раздел ИИ и знаний", callback_data="admin_section_ai"))

    await send_smart_content(
        event,
        f"📚 <b>База знаний ({total} файлов)</b>\n"
        f"🔎 RAG: {emb_status} | Векторная БД: {chroma_status}",
        None,
        builder.as_markup(),
    )


@router.callback_query(F.data == "upload_kb_start")
async def upload_kb_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AdminStates.upload_kb)

    # Кнопка назад ведет к списку файлов (страница 0)
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Назад", callback_data="admin_kb_page_0")

    msg = await callback.message.answer(
        "Пришлите файл (PDF, DOCX, TXT, MD, XLSX, до 15 МБ) для добавления в базу знаний:",
        reply_markup=builder.as_markup(),
    )
    await state.update_data(last_msg_id=msg.message_id)
    try:
        await callback.message.delete()
    except Exception:
        pass
    await callback.answer()


@router.message(AdminStates.upload_kb, F.document)
async def process_kb_upload(message: Message, state: FSMContext, bot: Bot):
    doc = message.document
    raw_name = (getattr(doc, "file_name", None) or "").strip()
    if not raw_name:
        await message.answer("❌ Не удалось определить имя файла. Отправьте документ с расширением PDF, DOCX, TXT, MD или XLSX.")
        return
    ext = Path(raw_name).suffix.lower()
    if ext not in _KB_ALLOWED_EXTENSIONS:
        await message.answer(
            f"❌ Неподдерживаемый формат файла (<code>{html.escape(ext or 'без расширения')}</code>). "
            "Поддерживаются: PDF, DOCX, TXT, MD, XLSX.",
            parse_mode="HTML",
        )
        return
    file_size = getattr(doc, "file_size", None)
    if isinstance(file_size, int) and file_size > _KB_MAX_UPLOAD_BYTES:
        await message.answer("❌ Файл слишком большой (максимум 15 МБ).")
        return

    await clean_chat_after_input(message, state)
    async with async_session_maker() as session:
        session.add(IndexingQueue(file_id=doc.file_id, filename=raw_name, uploader_id=message.from_user.id))
        await session.commit()

    asyncio.create_task(send_temp_notification(bot, message.chat.id, f"✅ Файл {raw_name} добавлен в очередь."))
    await state.clear()

    await admin_kb_list(message)


async def _execute_kb_file_delete(callback: CallbackQuery, state: FSMContext | None, fid: int, page: int):
    await _clear_admin_navigation_state(state)

    # 1. Сначала удаляем векторы из ChromaDB через единый singleton vector_store (в отдельном потоке).
    # При недоступности или ошибке ChromaDB НЕ удаляем запись из SQL и НЕ сообщаем об успехе,
    # чтобы исключить осиротевшие векторы и попадание старых чанков при повторном использовании ID (AI-033).
    try:
        import vector_store as _vector_store

        def _delete_vectors(file_id: int) -> None:
            col = _vector_store.get_collection()
            if col is None:
                raise RuntimeError("ChromaDB collection is unavailable")
            col.delete(where={"file_id": int(file_id)})

        await asyncio.to_thread(_delete_vectors, fid)
    except Exception as e:
        vector_logger.error("Vector delete error for file_id=%s: error_type=%s", fid, type(e).__name__)
        await callback.answer(
            "❌ Не удалось удалить векторы из ChromaDB. Файл не удалён, повторите попытку позже.",
            show_alert=True,
        )
        await admin_kb_list(callback)
        return

    # 2. Удаление из SQL: сначала дочерние связи topic_kb_association (критично для PostgreSQL FK!), затем knowledge_base
    async with async_session_maker() as session:
        await session.execute(text("DELETE FROM topic_kb_association WHERE knowledge_base_id = :fid"), {"fid": fid})
        await session.execute(text("DELETE FROM knowledge_base WHERE id = :fid"), {"fid": fid})
        await session.commit()

    await callback.answer("Файл удален.")
    await admin_kb_list(callback)


@router.callback_query(F.data.startswith("del_kb_"))
async def delete_kb_file(callback: CallbackQuery, state: FSMContext | None = None):
    try:
        _, _, fid_raw, page_raw = callback.data.split("_")
        fid, page = int(fid_raw), int(page_raw)
    except (ValueError, IndexError):
        await callback.answer("Файл не найден.", show_alert=True)
        return
    if isinstance(callback, CallbackQuery):
        async with async_session_maker() as session:
            knowledge_file = await session.get(KnowledgeBase, fid)
        if not knowledge_file:
            await callback.answer("Файл уже удалён.", show_alert=True)
            return
        await _ask_admin_confirmation(
            callback,
            f"Файл «{html.escape(knowledge_file.filename)}» и его связи с темами будут удалены.",
            f"confirmed_del_kb_{fid}_{page}",
            f"admin_kb_page_{page}",
        )
        return
    await _execute_kb_file_delete(callback, state, fid, page)


@router.callback_query(F.data.startswith("confirmed_del_kb_"))
async def confirmed_delete_kb_file(callback: CallbackQuery, state: FSMContext | None = None):
    try:
        _, _, _, fid_raw, page_raw = callback.data.split("_")
        fid, page = int(fid_raw), int(page_raw)
    except (ValueError, IndexError):
        await callback.answer("Файл не найден.", show_alert=True)
        return
    await _execute_kb_file_delete(callback, state, fid, page)


@router.callback_query(F.data.startswith("confirm_del_kb_"))
async def confirm_delete_kb_file(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    parts = callback.data.split("_")
    try:
        file_id = int(parts[3])
        page = int(parts[4])
    except (IndexError, ValueError):
        await callback.answer("Файл не найден.", show_alert=True)
        return
    async with async_session_maker() as session:
        knowledge_file = await session.get(KnowledgeBase, file_id)
    if not knowledge_file:
        await callback.answer("Файл уже удалён.", show_alert=True)
        return
    await _ask_admin_confirmation(
        callback,
        f"Файл «{html.escape(knowledge_file.filename)}» и его связи с темами будут удалены.",
        f"confirmed_del_kb_{file_id}_{page}",
        f"admin_kb_page_{page}",
    )


# --- ADMIN: Referral Settings ---

@router.callback_query(F.data == "admin_referral_settings")
async def admin_referral_settings(event, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        ref_conf = await session.get(ReferralConfig, 1)
        sub_conf = await _ensure_subscription_config(session)

    status_str = "✅ Включена" if sub_conf.referral_enabled else "❌ Выключена"
    mode_str = "Баллы (1 балл = 1 руб)" if sub_conf.referral_reward_mode == "points" else "Бонусные дни"

    text = (
        "🤝 <b>Настройки реферальной программы</b>\n\n"
        f"• <b>Статус:</b> {status_str}\n"
        f"• <b>Режим вознаграждения:</b> {mode_str}\n"
        f"• <b>Баллы за регистрацию друга:</b> {ref_conf.points_per_invite}\n"
        f"• <b>% от первой оплаты:</b> {sub_conf.referral_first_pay_percent}%\n"
        f"• <b>% от повторных оплат:</b> {sub_conf.referral_recurring_pay_percent}%\n"
        f"• <b>Фиксированные бонусные дни:</b> {sub_conf.referral_pay_bonus_days} дн.\n\n"
        "Нажмите на нужный пункт для переключения или изменения значения:"
    )

    markup = kb.admin_referral_settings_keyboard(ref_conf, sub_conf)
    await send_smart_content(event, text, None, markup)


@router.callback_query(F.data == "admin_ref_toggle_enabled")
async def admin_ref_toggle_enabled(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    async with async_session_maker() as session:
        sub_conf = await _ensure_subscription_config(session)
        sub_conf.referral_enabled = not sub_conf.referral_enabled
        await session.commit()
    await admin_referral_settings(callback, state)
    await callback.answer("Статус реферальной программы изменен.")


@router.callback_query(F.data == "admin_ref_toggle_mode")
async def admin_ref_toggle_mode(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    async with async_session_maker() as session:
        sub_conf = await _ensure_subscription_config(session)
        sub_conf.referral_reward_mode = "bonus_days" if sub_conf.referral_reward_mode == "points" else "points"
        await session.commit()
    await admin_referral_settings(callback, state)
    await callback.answer("Режим вознаграждения изменен.")


@router.callback_query(F.data == "admin_ref_edit_reg_points")
async def admin_ref_edit_reg_points(callback: CallbackQuery, state: FSMContext):
    async with async_session_maker() as session:
        ref_conf = await session.get(ReferralConfig, 1)
        cur_val = ref_conf.points_per_invite

    await state.set_state(AdminStates.edit_ref_reg_points)
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Отмена", callback_data="admin_referral_settings")
    msg = await callback.message.answer(
        f"Текущее значение: <b>{cur_val}</b> баллов.\n\n"
        f"Введите новое количество баллов за регистрацию друга (целое число >= 0):",
        reply_markup=builder.as_markup(),
        parse_mode="HTML",
    )
    await state.update_data(last_msg_id=msg.message_id)
    try:
        await callback.message.delete()
    except Exception:
        pass
    await callback.answer()


@router.message(AdminStates.edit_ref_reg_points, ~F.text.startswith('/'))
async def save_ref_reg_points(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    try:
        val = int(message.text.strip())
        if val < 0:
            raise ValueError
    except ValueError:
        asyncio.create_task(send_temp_notification(bot, message.chat.id, "❌ Введите целое неотрицательное число."))
        return

    async with async_session_maker() as session:
        ref_conf = await session.get(ReferralConfig, 1)
        ref_conf.points_per_invite = val
        await session.commit()

    await state.clear()
    asyncio.create_task(send_temp_notification(bot, message.chat.id, "✅ Баллы за регистрацию обновлены."))
    await admin_referral_settings(message, state)


@router.callback_query(F.data == "admin_ref_edit_first_percent")
async def admin_ref_edit_first_percent(callback: CallbackQuery, state: FSMContext):
    async with async_session_maker() as session:
        sub_conf = await _ensure_subscription_config(session)
        cur_val = sub_conf.referral_first_pay_percent

    await state.set_state(AdminStates.edit_ref_first_percent)
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Отмена", callback_data="admin_referral_settings")
    msg = await callback.message.answer(
        f"Текущее значение: <b>{cur_val}%</b>.\n\n"
        f"Введите процент вознаграждения от первой оплаты реферала (целое число от 0 до 100):",
        reply_markup=builder.as_markup(),
        parse_mode="HTML",
    )
    await state.update_data(last_msg_id=msg.message_id)
    try:
        await callback.message.delete()
    except Exception:
        pass
    await callback.answer()


@router.message(AdminStates.edit_ref_first_percent, ~F.text.startswith('/'))
async def save_ref_first_percent(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    try:
        val = int(message.text.strip())
        if not (0 <= val <= 100):
            raise ValueError
    except ValueError:
        asyncio.create_task(send_temp_notification(bot, message.chat.id, "❌ Введите целое число от 0 до 100."))
        return

    async with async_session_maker() as session:
        sub_conf = await _ensure_subscription_config(session)
        sub_conf.referral_first_pay_percent = val
        await session.commit()

    await state.clear()
    asyncio.create_task(send_temp_notification(bot, message.chat.id, "✅ Процент от первой оплаты обновлен."))
    await admin_referral_settings(message, state)


@router.callback_query(F.data == "admin_ref_edit_recurring_percent")
async def admin_ref_edit_recurring_percent(callback: CallbackQuery, state: FSMContext):
    async with async_session_maker() as session:
        sub_conf = await _ensure_subscription_config(session)
        cur_val = sub_conf.referral_recurring_pay_percent

    await state.set_state(AdminStates.edit_ref_recurring_percent)
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Отмена", callback_data="admin_referral_settings")
    msg = await callback.message.answer(
        f"Текущее значение: <b>{cur_val}%</b>.\n\n"
        f"Введите процент вознаграждения от повторных оплат реферала (целое число от 0 до 100):",
        reply_markup=builder.as_markup(),
        parse_mode="HTML",
    )
    await state.update_data(last_msg_id=msg.message_id)
    try:
        await callback.message.delete()
    except Exception:
        pass
    await callback.answer()


@router.message(AdminStates.edit_ref_recurring_percent, ~F.text.startswith('/'))
async def save_ref_recurring_percent(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    try:
        val = int(message.text.strip())
        if not (0 <= val <= 100):
            raise ValueError
    except ValueError:
        asyncio.create_task(send_temp_notification(bot, message.chat.id, "❌ Введите целое число от 0 до 100."))
        return

    async with async_session_maker() as session:
        sub_conf = await _ensure_subscription_config(session)
        sub_conf.referral_recurring_pay_percent = val
        await session.commit()

    await state.clear()
    asyncio.create_task(send_temp_notification(bot, message.chat.id, "✅ Процент от повторных оплат обновлен."))
    await admin_referral_settings(message, state)


@router.callback_query(F.data == "admin_ref_edit_bonus_days")
async def admin_ref_edit_bonus_days(callback: CallbackQuery, state: FSMContext):
    async with async_session_maker() as session:
        sub_conf = await _ensure_subscription_config(session)
        cur_val = sub_conf.referral_pay_bonus_days

    await state.set_state(AdminStates.edit_ref_bonus_days)
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Отмена", callback_data="admin_referral_settings")
    msg = await callback.message.answer(
        f"Текущее значение: <b>{cur_val}</b> дн.\n\n"
        f"Введите количество бонусных дней за оплату реферала (целое число >= 0):",
        reply_markup=builder.as_markup(),
        parse_mode="HTML",
    )
    await state.update_data(last_msg_id=msg.message_id)
    try:
        await callback.message.delete()
    except Exception:
        pass
    await callback.answer()


@router.message(AdminStates.edit_ref_bonus_days, ~F.text.startswith('/'))
async def save_ref_bonus_days(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    try:
        val = int(message.text.strip())
        if val < 0:
            raise ValueError
    except ValueError:
        asyncio.create_task(send_temp_notification(bot, message.chat.id, "❌ Введите целое неотрицательное число."))
        return

    async with async_session_maker() as session:
        sub_conf = await _ensure_subscription_config(session)
        sub_conf.referral_pay_bonus_days = val
        await session.commit()

    await state.clear()
    asyncio.create_task(send_temp_notification(bot, message.chat.id, "✅ Бонусные дни обновлены."))
    await admin_referral_settings(message, state)



@router.callback_query(F.data == "admin_section_admins")
@router.callback_query(F.data == "admin_manage_admins")
@router.callback_query(F.data.startswith("admin_manage_admins_"))
async def admin_manage_admins(event, state: FSMContext | None = None):
    if not await require_permission(event, AdminPermission.ADMIN_MANAGEMENT):
        return
    await _clear_admin_navigation_state(state)
    if isinstance(event, CallbackQuery) and event.data.startswith("admin_manage_admins_"):
        page = int(event.data.split("_")[-1])
    else:
        page = 0
    page_size = 10
    async with async_session_maker() as session:
        admins = list((await session.execute(
            select(User).where(User.is_admin == True).order_by(User.id.asc())
        )).scalars().all())
        known_ids = {admin.id for admin in admins}
        for owner_id in OWNER_IDS:
            if owner_id not in known_ids:
                admins.append(User(id=owner_id, first_name="Владелец", is_admin=True))
        admins.sort(key=lambda admin: admin.id)

        total = len(admins)
        total_pages = max(1, math.ceil(total / page_size)) if total else 1
        page = max(0, min(page, total_pages - 1))
        admins = admins[page * page_size:(page + 1) * page_size]

    text = "👮\u200d♂️ <b>Администраторы:</b>\n\n"

    builder = InlineKeyboardBuilder()

    for a in admins:
        # Формируем красивую строку
        # Имя - ссылка на профиль (tg://user?id=...)
        # Юзернейм - просто текст @username (телеграм сам делает его ссылкой)
        first_name_display = a.first_name or a.username or f"User {a.id}"
        name_link = f"<a href='tg://user?id={a.id}'>{html.escape(first_name_display)}</a>"
        username_text = f"(@{a.username})" if a.username else ""
        current_role = AdminRole.OWNER if a.id in OWNER_IDS else getattr(a, "admin_role", None)

        text += f"- {name_link} {username_text} <code>{a.id}</code>: {html.escape(role_label(current_role))}\n"

        if a.id not in OWNER_IDS and a.id != event.from_user.id:
            builder.row(
                InlineKeyboardButton(
                    text=f"🎭 Изменить роль: {first_name_display}",
                    callback_data=f"admin_role_edit_{a.id}",
                )
            )
            builder.row(InlineKeyboardButton(
                text=f"🗑 Удалить: {first_name_display}",
                callback_data=f"confirm_del_admin_{a.id}",
            ))

    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"admin_manage_admins_{target}",
    ))
    builder.row(InlineKeyboardButton(text="➕ Добавить админа", callback_data="add_admin_start"))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_panel"))

    await send_smart_content(event, text, None, builder.as_markup())


def _admin_role_keyboard(user_id: int):
    builder = InlineKeyboardBuilder()
    for role in (AdminRole.FULL_ADMIN, AdminRole.CONTENT_EDITOR, AdminRole.SUPPORT):
        builder.button(
            text=f"{role_label(role)}",
            callback_data=f"admin_role_set_{user_id}_{role.value}",
        )
    builder.button(text="⬅️ Назад", callback_data="admin_manage_admins")
    builder.adjust(1)
    return builder.as_markup()


@router.callback_query(F.data.startswith("admin_role_edit_"))
async def edit_admin_role(callback: CallbackQuery):
    if not await require_permission(callback, AdminPermission.ADMIN_MANAGEMENT):
        return
    target_id = int(callback.data.removeprefix("admin_role_edit_"))
    if target_id in OWNER_IDS or target_id == callback.from_user.id:
        await callback.answer("❌ Нельзя менять права владельца или свои права.", show_alert=True)
        return

    async with async_session_maker() as session:
        user = await session.get(User, target_id)
    if not user or not user.is_admin:
        await callback.answer("❌ Администратор не найден.", show_alert=True)
        return

    await callback.message.edit_text(
        f"Выберите роль для пользователя <code>{target_id}</code>:\n"
        f"Текущая роль: <b>{html.escape(role_label(user.admin_role))}</b>",
        reply_markup=_admin_role_keyboard(target_id),
        parse_mode="HTML",
    )
    await callback.answer()


@router.callback_query(F.data.startswith("admin_role_set_"))
async def set_admin_role(callback: CallbackQuery):
    if not await require_permission(callback, AdminPermission.ADMIN_MANAGEMENT):
        return

    payload = callback.data.removeprefix("admin_role_set_")
    target_raw, separator, role_raw = payload.partition("_")
    if not separator:
        await callback.answer("❌ Некорректная роль.", show_alert=True)
        return
    try:
        target_id = int(target_raw)
        target_role = AdminRole(role_raw)
    except (TypeError, ValueError):
        await callback.answer("❌ Некорректная роль.", show_alert=True)
        return

    if target_id in OWNER_IDS or target_id == callback.from_user.id:
        await callback.answer("❌ Нельзя менять права владельца или свои права.", show_alert=True)
        return
    actor_role = await get_admin_role(callback.from_user.id)
    if target_role == AdminRole.OWNER:
        await callback.answer("❌ Роль владельца задаётся конфигурацией.", show_alert=True)
        return
    if target_role != AdminRole.FULL_ADMIN and actor_role != AdminRole.OWNER:
        await callback.answer("❌ Ограниченные роли назначает только владелец.", show_alert=True)
        return

    async with async_session_maker() as session:
        user = await session.get(User, target_id)
        if not user:
            await callback.answer("❌ Пользователь не найден.", show_alert=True)
            return
        user.is_admin = True
        user.admin_role = target_role.value
        await session.commit()

    await callback.answer(f"✅ Назначена роль: {role_label(target_role)}")
    await admin_manage_admins(callback)


async def _execute_admin_delete(callback: CallbackQuery, bot: Bot, user_id: int):
    if user_id in OWNER_IDS or user_id == callback.from_user.id:
        await callback.answer("❌ Нельзя удалить владельца или отозвать свои права.", show_alert=True)
        return

    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user:
            user.is_admin = False
            user.admin_role = None
            await session.commit()

            # Сбрасываем меню команд у удаленного админа на обычное
            try:
                user_commands = [BotCommand(command="start", description="🚀 Перезапустить бота")]
                await bot.set_my_commands(user_commands, scope=BotCommandScopeChat(chat_id=user_id))
            except:
                pass

    await callback.answer("✅ Права администратора отозваны.")

    # Обновляем список
    await admin_manage_admins(callback)


@router.callback_query(F.data.startswith("del_admin_"))
async def delete_admin_handler(callback: CallbackQuery, bot: Bot):
    if not await require_permission(callback, AdminPermission.ADMIN_MANAGEMENT):
        return
    try:
        user_id = int(callback.data.removeprefix("del_admin_"))
    except ValueError:
        await callback.answer("Администратор не найден.", show_alert=True)
        return
    if isinstance(callback, CallbackQuery):
        async with async_session_maker() as session:
            user = await session.get(User, user_id)
        if not user or not user.is_admin:
            await callback.answer("Администратор уже удалён.", show_alert=True)
            return
        if user_id in OWNER_IDS or user_id == callback.from_user.id:
            await callback.answer("❌ Нельзя удалить владельца или отозвать свои права.", show_alert=True)
            return
        name = html.escape(user.first_name or user.username or str(user_id))
        await _ask_admin_confirmation(
            callback,
            f"Права администратора у пользователя «{name}» будут отозваны.",
            f"confirmed_del_admin_{user_id}",
            "admin_manage_admins",
        )
        return
    await _execute_admin_delete(callback, bot, user_id)


@router.callback_query(F.data.startswith("confirmed_del_admin_"))
async def confirmed_delete_admin(callback: CallbackQuery, bot: Bot):
    if not await require_permission(callback, AdminPermission.ADMIN_MANAGEMENT):
        return
    try:
        user_id = int(callback.data.removeprefix("confirmed_del_admin_"))
    except ValueError:
        await callback.answer("Администратор не найден.", show_alert=True)
        return
    await _execute_admin_delete(callback, bot, user_id)


@router.callback_query(F.data.startswith("confirm_del_admin_"))
async def confirm_delete_admin(callback: CallbackQuery):
    if not await require_permission(callback, AdminPermission.ADMIN_MANAGEMENT):
        return
    try:
        user_id = int(callback.data.removeprefix("confirm_del_admin_"))
    except ValueError:
        await callback.answer("Администратор не найден.", show_alert=True)
        return
    if user_id in OWNER_IDS or user_id == callback.from_user.id:
        await callback.answer("❌ Нельзя отозвать эти права.", show_alert=True)
        return
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
    if not user or not user.is_admin:
        await callback.answer("Администратор уже удалён.", show_alert=True)
        return
    name = html.escape(user.first_name or user.username or str(user_id))
    await _ask_admin_confirmation(
        callback,
        f"Права администратора у пользователя «{name}» будут отозваны.",
        f"confirmed_del_admin_{user_id}",
        "admin_manage_admins",
    )


@router.callback_query(F.data == "add_admin_start")
async def add_admin_start(callback: CallbackQuery, state: FSMContext):
    if not await require_permission(callback, AdminPermission.ADMIN_MANAGEMENT, state=state):
        return
    await state.set_state(AdminStates.add_admin)

    # Кнопка назад ведет в управление админами
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Назад", callback_data="admin_manage_admins")

    msg = await callback.message.answer(
        "Пришлите Telegram ID пользователя, которого нужно назначить администратором.\n"
        "Например: 123456789",
                                        reply_markup=builder.as_markup())
    await state.update_data(last_msg_id=msg.message_id)
    try:
        await callback.message.delete()
    except:
        pass


@router.message(AdminStates.add_admin, ~F.text.startswith('/'))
async def add_admin_save(message: Message, state: FSMContext, bot: Bot):
    if not await require_permission(message, AdminPermission.ADMIN_MANAGEMENT, state=state):
        return
    await clean_chat_after_input(message, state)
    if (message.text or "").strip().lower() in {"отмена", "назад", "/cancel"}:
        await state.clear()
        await admin_manage_admins(message)
        return
    try:
        uid = int((message.text or "").strip())
        if uid == message.from_user.id or uid in OWNER_IDS:
            await state.clear()
            await message.answer("❌ Нельзя менять свои права или права владельца.")
            return
        async with async_session_maker() as session:
            user = await session.get(User, uid)
            if user:
                user.is_admin = True
                user.admin_role = AdminRole.FULL_ADMIN.value
                await session.commit()

                try:
                    admin_commands = [
                        BotCommand(command="start", description="🚀 Перезапустить бота"),
                        BotCommand(command="admin", description="⚙️ Админ-панель"),
                        BotCommand(command="help", description="📖 Инструкция по настройке")
                    ]
                    await bot.set_my_commands(admin_commands, scope=BotCommandScopeChat(chat_id=uid))
                except Exception as e:
                    pass

                asyncio.create_task(send_temp_notification(bot, message.chat.id,
                                                           f"✅ Пользователь {uid} теперь админ (меню обновлено)."))
            else:
                asyncio.create_task(send_temp_notification(bot, message.chat.id,
                                                           "❌ Пользователь не найден (он должен сначала запустить бота)."))

        await state.clear()
        await admin_manage_admins(message)

    except ValueError:
        asyncio.create_task(send_temp_notification(bot, message.chat.id, "❌ Введите корректный ID (число)."))


# --- SMART MESSAGE SPLITTER ---

async def send_safe_response(chat_id, text, bot, reply_markup=None):
    """
    Конвертирует markdown AI-ответ в Telegram HTML, разбивает на части
    с корректным закрытием тегов и отправляет с обработкой RateLimit/Forbidden.
    """
    from md_utils import markdown_to_html, split_html_message, remove_markdown

    html_text = markdown_to_html(text)
    chunks = split_html_message(html_text, 4090)
    last_message = None
    delivered_count = 0
    _last_send_blocked.set(False)
    _last_send_error.set(None)

    async def _record_send_failure(err: BaseException) -> None:
        _last_send_error.set(err)
        try:
            from error_reporting import is_transient_telegram_network_error, record_telegram_network_error
            if is_transient_telegram_network_error(err):
                await record_telegram_network_error(bot, err, stage="send_message", method_name="SendMessage")
        except Exception:
            pass

    for i, chunk in enumerate(chunks):
        markup = reply_markup if i == len(chunks) - 1 else None

        async def _send_chunk(content: str, *, mode: str | None) -> Any:
            return await bot.send_message(chat_id, content, parse_mode=mode, reply_markup=markup)

        try:
            last_message = await _send_chunk(chunk, mode='HTML')
            delivered_count += 1
        except TelegramForbiddenError:
            _last_send_blocked.set(True)
            logger.info(
                "Delivery skipped: user blocked bot chat_id=%s trace_id=%s",
                chat_id,
                get_trace_id(),
            )
            break
        except TelegramRetryAfter as exc:
            wait_s = min(float(getattr(exc, "retry_after", 1.0) or 1.0) + 0.5, 5.0)
            logger.warning(
                "Telegram rate-limited delivery chat_id=%s retry_after=%.1fs trace_id=%s",
                chat_id,
                wait_s,
                get_trace_id(),
            )
            await asyncio.sleep(wait_s)
            try:
                last_message = await _send_chunk(chunk, mode='HTML')
                delivered_count += 1
            except TelegramForbiddenError:
                _last_send_blocked.set(True)
                logger.info("Delivery skipped after retry: user blocked bot chat_id=%s", chat_id)
                break
            except Exception as retry_exc:
                logger.error(
                    "Delivery failed after TelegramRetryAfter chat_id=%s error_type=%s trace_id=%s",
                    chat_id,
                    type(retry_exc).__name__,
                    get_trace_id(),
                )
                await _record_send_failure(retry_exc)
        except TelegramBadRequest:
            # HTML сломан в текущем чанке — снимаем теги именно с него без рассинхрона индексов
            try:
                from md_utils import strip_telegram_html
                plain_chunk = strip_telegram_html(chunk) or remove_markdown(chunk)
                last_message = await _send_chunk(plain_chunk[:4090], mode=None)
                delivered_count += 1
            except TelegramForbiddenError:
                _last_send_blocked.set(True)
                logger.info("Delivery skipped (plain fallback): user blocked bot chat_id=%s", chat_id)
                break
            except Exception as e:
                logger.error(
                    "Failed to send message chunk (plain fallback) chat_id=%s error_type=%s trace_id=%s",
                    chat_id,
                    type(e).__name__,
                    get_trace_id(),
                )
                await _record_send_failure(e)
        except Exception as e:
            logger.error(
                "General send error chat_id=%s error_type=%s trace_id=%s",
                chat_id,
                type(e).__name__,
                get_trace_id(),
            )
            await _record_send_failure(e)

        if i < len(chunks) - 1:
            await asyncio.sleep(0.3)

    _last_send_delivered.set(delivered_count > 0 or len(chunks) == 0)
    return last_message


async def _clear_previous_ai_response_keyboard(state: FSMContext | None, bot: Bot, chat_id: int) -> None:
    if state is None:
        return
    try:
        data = await state.get_data()
    except Exception:
        return
    if not isinstance(data, dict):
        return
    message_id = data.get("ai_last_response_message_id")
    if not isinstance(message_id, int):
        return
    try:
        await bot.edit_message_reply_markup(
            chat_id=chat_id,
            message_id=message_id,
            reply_markup=None,
        )
    except TelegramBadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            logger.debug("Could not clear previous AI response keyboard: %s", exc)
    except Exception as exc:
        logger.debug("Could not clear previous AI response keyboard: %s", exc)


async def _remember_ai_response_message(state: FSMContext | None, message) -> None:
    if state is None:
        return
    message_id = getattr(message, "message_id", None)
    if isinstance(message_id, int):
        try:
            await state.update_data(ai_last_response_message_id=message_id)
        except Exception:
            pass


async def send_ai_response(
    chat_id: int,
    text: str,
    bot: Bot,
    state: FSMContext | None,
    reply_markup=None,
    *,
    user_id: int | None = None,
):
    target_user_id = user_id if user_id is not None else chat_id
    await _clear_previous_ai_response_keyboard(state, bot, chat_id)
    crisis_detected_now = crisis_was_detected_in_turn(target_user_id)
    crisis_active = False
    async with async_session_maker() as session:
        crisis_active = await is_crisis_active(session, target_user_id)
    sent_message = await send_safe_response(
        chat_id,
        text,
        bot,
        None if crisis_active else reply_markup,
    )
    await _remember_ai_response_message(state, sent_message)
    if crisis_detected_now:
        await send_crisis_contacts_if_active(bot, target_user_id, chat_id)
    return sent_message


@router.callback_query(F.data.startswith("menu_books"))
async def show_books(callback: CallbackQuery, bot: Bot):
    if not await is_menu_section_enabled("books"):
        await send_smart_content(callback, "Этот раздел сейчас недоступен.", None, await kb.extended_menu_keyboard(), bot)
        return
    page = 0
    if "_pg_" in callback.data:
        page = int(callback.data.split("_pg_")[1])

    content = await get_content("books_intro")
    text = content.text_content if content else "Библиотека книг"
    media = content.media if content else None

    reply_markup = await kb.books_keyboard(page)
    await send_smart_content(callback, text, media, reply_markup, bot)


# --- ADMIN: Habit Settings ---

@router.callback_query(F.data == "admin_habit_settings")
async def admin_habit_settings(event, state: FSMContext | None = None, answer_callback: bool = True):
    await _clear_admin_navigation_state(state)
    await send_smart_content(
        event,
        "🧘 <b>Настройки раздела «Привычки»</b>\n\n"
        "Выберите режим для пользователей, шаблоны, правила наград или текст ежедневного напоминания.\n"
        "Текущие значения показываются внутри каждого раздела.",
        None,
        await kb.admin_habit_keyboard(),
    )
    if answer_callback and isinstance(event, CallbackQuery):
        await event.answer()


@router.callback_query(F.data == "admin_toggle_habits_paid")
async def admin_toggle_habits_paid(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    await callback.answer("Раздел «Привычки» всегда бесплатный для всех пользователей.", show_alert=True)
    await admin_habit_settings(callback, state=state, answer_callback=False)


@router.callback_query(F.data == "admin_habit_modes")
async def admin_habit_modes(event, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        current_mode = conf.mode

    modes_desc = {
        "catalog": "📚 <b>Каталог</b> — клиент выбирает привычку из готовых шаблонов, которые вы добавили в админке. Свои привычки создавать нельзя.",
        "custom": "🛠 <b>Конструктор</b> — клиент сам придумывает и создаёт свои привычки. Готовые шаблоны не показываются.",
        "hybrid": "🚀 <b>Гибрид</b> — клиент видит готовые шаблоны и может создавать свои привычки. Оба варианта доступны."
    }

    text = (
        f"⚙️ <b>Режим привычек</b>\n\n"
        f"Этот параметр определяет, как клиенты работают с привычками:\n"
        f"могут ли они только выбирать из ваших шаблонов, "
        f"только создавать свои, или и то и другое.\n\n"
        f"Текущий режим:\n{modes_desc.get(current_mode, current_mode)}"
    )

    builder = InlineKeyboardBuilder()
    btn_cat = "✅ Каталог" if current_mode == 'catalog' else "📚 Каталог"
    btn_cus = "✅ Конструктор" if current_mode == 'custom' else "🛠 Конструктор"
    btn_hyb = "✅ Гибрид" if current_mode == 'hybrid' else "🚀 Гибрид"

    builder.button(text=btn_cat, callback_data="set_habit_mode_catalog")
    builder.button(text=btn_cus, callback_data="set_habit_mode_custom")
    builder.button(text=btn_hyb, callback_data="set_habit_mode_hybrid")
    builder.button(text="⬅️ Назад", callback_data="admin_habit_settings")
    builder.adjust(1)

    await send_smart_content(event, text, None, builder.as_markup())


@router.callback_query(F.data == "admin_habit_templates")
@router.callback_query(F.data.startswith("admin_habit_templates_"))
async def admin_habit_templates(event, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    if isinstance(event, CallbackQuery) and event.data.startswith("admin_habit_templates_"):
        page = int(event.data.split("_")[-1])
    else:
        page = 0
    page_size = 10
    async with async_session_maker() as session:
        total = await session.scalar(select(func.count(Habit.id)).where(Habit.user_id == None)) or 0
        total_pages = max(1, math.ceil(total / page_size)) if total else 1
        page = max(0, min(page, total_pages - 1))
        templates = await session.execute(select(Habit).where(Habit.user_id == None).order_by(Habit.id.asc()).limit(page_size).offset(page * page_size))
        templates = templates.scalars().all()

    text = (
        f"📚 <b>Шаблоны привычек ({total}):</b>\n"
        "Готовые варианты, которые пользователи увидят в каталоге.\n"
        "Удаление потребует подтверждения."
    )
    builder = InlineKeyboardBuilder()

    for t in templates:
        builder.row(InlineKeyboardButton(text=f"🗑 {t.name}", callback_data=f"confirm_adm_del_tpl_{t.id}"))

    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"admin_habit_templates_{target}",
    ))
    builder.row(InlineKeyboardButton(text="➕ Добавить шаблон", callback_data="adm_add_tpl_start"))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_habit_settings"))

    await send_smart_content(event, text, None, builder.as_markup())


@router.callback_query(F.data == "adm_add_tpl_start")
async def adm_add_tpl_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AdminStates.add_habit_template)

    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Отмена", callback_data="admin_habit_templates")

    await callback.message.answer("📝 Введите название нового шаблона привычки:", reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("set_habit_mode_"))
async def set_habit_mode_handler(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    mode = callback.data.split("set_habit_mode_")[1]
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        conf.mode = mode
        await session.commit()

    await admin_habit_modes(callback, state=state)


@router.message(AdminStates.add_habit_template, ~F.text.startswith('/'))
async def adm_save_new_template(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    name = message.text.strip()

    async with async_session_maker() as session:
        session.add(Habit(name=name, user_id=None))
        await session.commit()

    asyncio.create_task(send_temp_notification(bot, message.chat.id, f"✅ Шаблон «{name}» добавлен!"))
    await state.clear()
    await admin_habit_templates(message)


async def _execute_template_delete(callback: CallbackQuery, state: FSMContext | None, tid: int):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        tpl = await session.get(Habit, tid)
        if tpl and tpl.user_id is None:
            await session.delete(tpl)
            await session.commit()

    await callback.answer("Шаблон удален")
    await admin_habit_templates(callback)


@router.callback_query(F.data.startswith("adm_del_tpl_"))
async def adm_delete_template(callback: CallbackQuery, state: FSMContext | None = None):
    try:
        tid = int(callback.data.split("_")[-1])
    except (ValueError, IndexError):
        await callback.answer("Шаблон не найден.", show_alert=True)
        return
    if isinstance(callback, CallbackQuery):
        async with async_session_maker() as session:
            template = await session.get(Habit, tid)
        if not template or template.user_id is not None:
            await callback.answer("Шаблон уже удалён.", show_alert=True)
            return
        await _ask_admin_confirmation(
            callback,
            f"Шаблон «{html.escape(template.name)}» будет удалён из каталога.",
            f"confirmed_adm_del_tpl_{tid}",
            "admin_habit_templates",
        )
        return
    await _execute_template_delete(callback, state, tid)


@router.callback_query(F.data.startswith("confirmed_adm_del_tpl_"))
async def confirmed_delete_template(callback: CallbackQuery, state: FSMContext | None = None):
    try:
        tid = int(callback.data.removeprefix("confirmed_adm_del_tpl_"))
    except ValueError:
        await callback.answer("Шаблон не найден.", show_alert=True)
        return
    await _execute_template_delete(callback, state, tid)


@router.callback_query(F.data.startswith("confirm_adm_del_tpl_"))
async def confirm_delete_template(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    try:
        template_id = int(callback.data.removeprefix("confirm_adm_del_tpl_"))
    except ValueError:
        await callback.answer("Шаблон не найден.", show_alert=True)
        return
    async with async_session_maker() as session:
        template = await session.get(Habit, template_id)
    if not template or template.user_id is not None:
        await callback.answer("Шаблон уже удалён.", show_alert=True)
        return
    await _ask_admin_confirmation(
        callback,
        f"Шаблон «{html.escape(template.name)}» будет удалён из каталога.",
        f"confirmed_adm_del_tpl_{template_id}",
        "admin_habit_templates",
    )


@router.callback_query(F.data == "admin_habit_game")
async def admin_habit_game(event, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        if not conf:
            conf = HabitConfig(id=1)
            session.add(conf)
            await session.commit()

    final_msg = conf.final_message or ""
    broken_msg = conf.broken_streak_message or DEFAULT_HABIT_BROKEN_STREAK_MESSAGE
    text = (
        f"🏆 <b>Настройки геймификации</b>\n\n"
        f"🗓 <b>Дней в цикле:</b> {conf.streak_days}\n"
        f"🎁 <b>Награды:</b> {html.escape(conf.reward_sequence or '')}\n"
        f"⏳ <b>Окно выполнения:</b> {conf.time_window_minutes} мин.\n"
        f"🎉 <b>Сообщение победы:</b>\n<i>{html.escape(final_msg[:100])}...</i>\n"
        f"💔 <b>Сообщение прерванной серии:</b>\n<i>{html.escape(broken_msg[:100])}...</i>"
    )

    builder = InlineKeyboardBuilder()
    builder.button(text="✏️ Изменить кол-во дней", callback_data="set_game_days")
    builder.button(text="✏️ Изменить награды (буквы)", callback_data="set_game_rewards")
    builder.button(text="✏️ Изменить время (минуты)", callback_data="set_game_window")
    builder.button(text="✏️ Изменить текст победы", callback_data="set_game_msg")
    builder.button(text="✏️ Изменить текст прерванной серии", callback_data="set_game_broken_msg")
    builder.button(text="⬅️ Назад", callback_data="admin_habit_settings")
    builder.adjust(1)

    await send_smart_content(event, text, None, builder.as_markup())
    if isinstance(event, CallbackQuery):
        await event.answer()


# Хендлеры настроек геймификации

@router.callback_query(F.data == "set_game_days")
async def set_game_days_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AdminStates.set_game_days)
    await callback.message.answer(
        "Введите количество дней для полного цикла.\n"
        "Пример: 7. Допустимо целое число от 1 и выше.",
        reply_markup=kb.back_to_previous_menu("admin_habit_game"),
    )
    await callback.answer()


@router.message(AdminStates.set_game_days, ~F.text.startswith('/'))
async def set_game_days_save(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    try:
        val = int(message.text)
        if val < 1:
            raise ValueError
        async with async_session_maker() as session:
            conf = await session.get(HabitConfig, 1)
            conf.streak_days = val
            await session.commit()
        await state.clear()
        await admin_habit_game(message)
    except:
        await message.answer("Нужно число.")


@router.callback_query(F.data == "set_game_rewards")
async def set_game_rewards_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AdminStates.set_game_rewards)
    await callback.message.answer(
        "Введите награды через запятую.\n"
        "Пример: M,O,L,O,D,E,C. Количество элементов должно совпадать с числом дней.",
        reply_markup=kb.back_to_previous_menu("admin_habit_game"),
    )
    await callback.answer()


@router.message(AdminStates.set_game_rewards, ~F.text.startswith('/'))
async def set_game_rewards_save(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        conf.reward_sequence = message.text.strip()
        await session.commit()
    await state.clear()
    await admin_habit_game(message)


def _cancel_keyboard(callback_data: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="❌ Отмена", callback_data=callback_data)]]
    )


def _habit_game_return_callback(callback_data: str | None) -> str:
    if isinstance(callback_data, str) and ":" in callback_data:
        target = callback_data.split(":", 1)[1]
        if target in {"admin_habit_reminders", "admin_habit_game"}:
            return target
    return "admin_habit_game"


async def _return_after_habit_game_edit(
    message: Message,
    return_callback: str | None,
    state: FSMContext | None = None,
) -> None:
    if return_callback == "admin_habit_reminders":
        role = await get_admin_role(getattr(message.from_user, "id", None))
        if role_has_permission(role, AdminPermission.SYSTEM):
            await admin_habit_reminders(message, state=state)
            return
    await admin_habit_game(message, state=state)


@router.callback_query(F.data == "set_game_window")
@router.callback_query(F.data.startswith("set_game_window:"))
async def set_game_window_start(callback: CallbackQuery, state: FSMContext):
    return_callback = _habit_game_return_callback(getattr(callback, "data", None))
    required_perm = (
        AdminPermission.SYSTEM
        if return_callback == "admin_habit_reminders"
        else AdminPermission.CONTENT
    )
    if not await require_permission(callback, required_perm, state=state):
        return
    await state.clear()
    await state.set_state(AdminStates.set_game_window)
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        current_minutes = conf.time_window_minutes if conf else 60
    msg = await callback.message.answer(
        "⏳ <b>Окно выполнения привычки</b>\n\n"
        f"Текущее значение: <b>{current_minutes} мин.</b>\n\n"
        "Столько минут после напоминания у пользователя есть, чтобы отметить привычку выполненной. "
        "Если не успеть — серия прервётся и начнётся заново.\n\n"
        "Введите целое число минут (например, <code>60</code>) или нажмите «❌ Отмена», чтобы вернуться без изменений:",
        reply_markup=_cancel_keyboard(return_callback),
        parse_mode="HTML",
    )
    await state.update_data(
        game_return_callback=return_callback,
        last_msg_id=getattr(msg, "message_id", None),
    )
    await callback.answer()


@router.message(AdminStates.set_game_window, ~F.text.startswith('/'))
async def set_game_window_save(message: Message, state: FSMContext, bot: Bot):
    if await state.get_state() != AdminStates.set_game_window.state:
        return
    data = await state.get_data()
    return_callback = data.get("game_return_callback") or "admin_habit_game"
    await clean_chat_after_input(message, state)
    try:
        val = int((message.text or "").strip())
        if val < 1:
            raise ValueError
        async with async_session_maker() as session:
            conf = await session.get(HabitConfig, 1)
            if not conf:
                conf = HabitConfig(id=1)
                session.add(conf)
            conf.time_window_minutes = val
            await session.commit()
        await state.clear()
        await _return_after_habit_game_edit(message, return_callback)
    except ValueError:
        await message.answer(
            "Нужно ввести целое число от 1 и выше (например, 60):",
            reply_markup=_cancel_keyboard(return_callback),
        )


@router.callback_query(F.data == "set_game_msg")
async def set_game_msg_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AdminStates.set_game_msg)
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        current_text = (conf.final_message or "") if conf else ""
        rewards = [item.strip() for item in (conf.reward_sequence or "М,О,Л,О,Д,Е,Ц").split(",") if item.strip()] if conf else ["М", "О", "Л", "О", "Д", "Е", "Ц"]
        max_days = conf.streak_days if conf and conf.streak_days else len(rewards)
        sample_word = html.escape("".join(rewards[:max_days]))
    parts = [
        "🎉 <b>Редактирование: Сообщение победы в цикле привычек</b>",
        "<i>Отправляется пользователю, когда он завершает полный цикл привычки.</i>",
    ]
    if current_text:
        safe_current = html.escape(current_text[:900])
        parts.append(f"\n<b>Текущий текст победы:</b>\n{safe_current}")
        parts.append(
            "\n👁 <b>Пример того, как увидит пользователь:</b>\n"
            f"🎉 <b>ПОБЕДА! ЦИКЛ ЗАВЕРШЕН!</b>\n"
            f"Собрано: <b>{sample_word}</b>\n\n"
            f"{html.escape(current_text[:500])}"
        )
    parts.append(
        "\nℹ️ <i>Сообщение отправляется обычным текстом без форматирования и вложений "
        "(жирный/курсив, HTML-теги, фото и видео не применяются).</i>\n"
        "Отправьте новый текст поздравления или нажмите «❌ Отмена», чтобы вернуться без сохранения:"
    )
    msg = await callback.message.answer(
        "\n".join(parts),
        reply_markup=_cancel_keyboard("admin_habit_game"),
        parse_mode="HTML",
    )
    await state.update_data(last_msg_id=getattr(msg, "message_id", None))
    await callback.answer()


@router.message(AdminStates.set_game_msg, ~F.text.startswith('/'))
async def set_game_msg_save(message: Message, state: FSMContext, bot: Bot):
    if await state.get_state() != AdminStates.set_game_msg.state:
        return
    await clean_chat_after_input(message, state)
    if _has_unsupported_attachment(message):
        err_msg = await message.answer(
            ADMIN_UNSUPPORTED_ATTACHMENT_ERROR,
            reply_markup=_cancel_keyboard("admin_habit_game"),
            parse_mode="HTML",
        )
        await state.update_data(last_msg_id=getattr(err_msg, "message_id", None))
        return
    plain_text = (message.text or "").strip()
    if not plain_text:
        err_msg = await message.answer(
            "Текст не может быть пустым. Отправьте обычный текст или нажмите «❌ Отмена»:",
            reply_markup=_cancel_keyboard("admin_habit_game"),
        )
        await state.update_data(last_msg_id=getattr(err_msg, "message_id", None))
        return
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        if not conf:
            conf = HabitConfig(id=1)
            session.add(conf)
        conf.final_message = plain_text
        await session.commit()
    await state.clear()
    await admin_habit_game(message)


@router.callback_query(F.data == "set_game_broken_msg")
@router.callback_query(F.data.startswith("set_game_broken_msg:"))
async def set_game_broken_msg_start(callback: CallbackQuery, state: FSMContext):
    return_callback = _habit_game_return_callback(getattr(callback, "data", None))
    required_perm = (
        AdminPermission.SYSTEM
        if return_callback == "admin_habit_reminders"
        else AdminPermission.CONTENT
    )
    if not await require_permission(callback, required_perm, state=state):
        return
    await state.clear()
    await state.set_state(AdminStates.set_game_broken_msg)
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        current_text = (
            conf.broken_streak_message
            if conf and conf.broken_streak_message
            else DEFAULT_HABIT_BROKEN_STREAK_MESSAGE
        )
        rewards = [item.strip() for item in (conf.reward_sequence or "М").split(",") if item.strip()] if conf else ["М"]
        sample_reward = rewards[0] if rewards else "М"
    example_text = build_habit_broken_streak_text(sample_reward, current_text)
    msg = await callback.message.answer(
        "💔 <b>Редактирование: Сообщение при прерванной серии</b>\n"
        "<i>Отправляется, если пользователь пропустил день или не успел отметить привычку в окно выполнения.</i>\n\n"
        f"<b>Текущий текст:</b>\n{truncate_html_preview(current_text, max_length=900)}\n\n"
        f"{ADMIN_TEXT_FORMATTING_HINT}\n"
        "💡 <b>Переменная:</b> <i>используйте <code>{reward}</code> для подстановки первой награды нового цикла "
        "(если не указать — награда добавится в конце автоматически).</i>\n\n"
        f"👁 <b>Пример того, как увидит пользователь:</b>\n"
        f"{truncate_html_preview(example_text, max_length=600)}\n\n"
        f"{ADMIN_TEXT_ONLY_NOTE}\n"
        "Отправьте новый текст, чтобы сохранить изменения, или нажмите «❌ Отмена», чтобы вернуться без сохранения:",
        reply_markup=_cancel_keyboard(return_callback),
        parse_mode="HTML",
    )
    await state.update_data(
        game_return_callback=return_callback,
        last_msg_id=getattr(msg, "message_id", None),
    )
    await callback.answer()


@router.message(AdminStates.set_game_broken_msg, ~F.text.startswith('/'))
async def set_game_broken_msg_save(message: Message, state: FSMContext, bot: Bot):
    if await state.get_state() != AdminStates.set_game_broken_msg.state:
        return
    data = await state.get_data()
    return_callback = data.get("game_return_callback") or "admin_habit_game"
    await clean_chat_after_input(message, state)
    if _has_unsupported_attachment(message):
        err_msg = await message.answer(
            ADMIN_UNSUPPORTED_ATTACHMENT_ERROR,
            reply_markup=_cancel_keyboard(return_callback),
            parse_mode="HTML",
        )
        await state.update_data(last_msg_id=getattr(err_msg, "message_id", None))
        return
    if not (message.html_text or message.text or "").strip():
        err_msg = await message.answer(
            "Текст не может быть пустым. Попробуйте ещё раз:",
            reply_markup=_cancel_keyboard(return_callback),
        )
        await state.update_data(last_msg_id=getattr(err_msg, "message_id", None))
        return
    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        if not conf:
            conf = HabitConfig(id=1)
            session.add(conf)
        conf.broken_streak_message = message.html_text or message.text
        await session.commit()
    await state.clear()
    await _return_after_habit_game_edit(message, return_callback)


@router.callback_query(F.data == "admin_section_payments")
@router.callback_query(F.data == "admin_payment_settings")
async def admin_payment_settings(event, state: FSMContext | None = None):
    if not await require_permission(event, AdminPermission.PAYMENTS, state=state):
        return
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(admin_payment_stats_return="admin_payment_settings")
    async with async_session_maker() as session:
        conf = await session.get(PaymentConfig, 1)
        mode = conf.mode

    mode_label = {
        "free": "Бесплатный",
        "subscription": "По подписке",
        "token": "Оплата за сообщения",
    }.get(mode, mode)
    text = (
        f"💳 <b>Подписки и оплата</b>\n\n"
        f"Текущий режим: <b>{mode_label}</b>\n\n"
        f"<b>Бесплатный</b> - доступ открыт всем.\n"
        f"<b>По подписке</b> - доступ через тарифы и оплату.\n"
        f"<b>Оплата за сообщения</b> - расходуются токены за ответы ИИ.\n\n"
        f"Ниже собраны все экраны управления подписками и оплатой: тарифы, промокоды, подписчики, платежи, данные Prodamus, токены и лендинг."
    )
    await send_smart_content(event, text, None, kb.admin_payment_keyboard())


@router.callback_query(F.data.startswith("admin_pay_mode"))
async def admin_pay_mode(callback: CallbackQuery, state: FSMContext | None = None):
    return_callback = _admin_payment_action_source(callback.data)
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(admin_payment_return_callback=return_callback)
    async with async_session_maker() as session:
        conf = await session.get(PaymentConfig, 1)
    mode_labels = {
        "free": "Бесплатный",
        "subscription": "По подписке",
        "token": "Оплата за сообщения",
    }
    await send_smart_content(
        callback,
        "⚙️ <b>Режим оплаты</b>\n\n"
        f"Сейчас выбран: <b>{mode_labels.get(conf.mode, conf.mode)}</b>.\n"
        "Смена режима влияет на способ доступа пользователей и требует подтверждения.",
        None,
        kb.admin_pay_mode_keyboard(conf.mode, return_callback=return_callback),
    )


@router.callback_query(F.data.startswith("confirm_set_pay_mode_"))
async def confirm_set_pay_mode(callback: CallbackQuery, state: FSMContext | None = None):
    raw_mode = callback.data.removeprefix("confirm_set_pay_mode_")
    mode, separator, source = raw_mode.partition("__")
    return_callback = _normalize_admin_payment_return(source if separator else None)
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(admin_payment_return_callback=return_callback)
    labels = {"free": "Бесплатный", "subscription": "По подписке", "token": "Оплата за сообщения"}
    if mode not in labels:
        await callback.answer("Режим не найден.", show_alert=True)
        return
    await _ask_admin_confirmation(
        callback,
        f"Переключить режим оплаты на «{labels[mode]}»? Это изменит доступ и способ оплаты для пользователей.",
        f"set_pay_mode_{mode}__{return_callback}",
        f"admin_pay_mode__{return_callback}",
    )


@router.callback_query(F.data.startswith("set_pay_mode_"))
async def set_pay_mode(callback: CallbackQuery, state: FSMContext | None = None):
    raw_mode = callback.data.removeprefix("set_pay_mode_")
    mode, separator, source = raw_mode.partition("__")
    return_callback = _normalize_admin_payment_return(source if separator else None)
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        conf = await session.get(PaymentConfig, 1)
        conf.mode = mode
        await session.commit()
    labels = {"free": "Бесплатный", "subscription": "По подписке", "token": "Оплата за сообщения"}
    await callback.answer(f"Режим изменён: {labels.get(mode, mode)}")
    await _render_admin_payment_return(callback, state, return_callback)


@router.callback_query(F.data == "admin_pay_demo")
async def admin_pay_demo(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    await callback.answer()
    await admin_prodamus_settings(callback)


@router.callback_query(F.data == "admin_pay_demo_edit")
async def admin_pay_demo_edit(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await admin_set_welcome_bonus(callback, state)


@router.callback_query(F.data == "admin_pay_providers")
@router.callback_query(F.data.startswith("admin_pay_providers_"))
async def admin_pay_providers(
    event,
    state: FSMContext | None = None,
    requested_page: int | None = None,
):
    event_data = getattr(event, "data", None)
    state_return = await _admin_payment_state_return(state)
    return_callback = _admin_payment_action_source(event_data, state_return)
    base_data = event_data.split("__", 1)[0] if isinstance(event_data, str) else event_data
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(admin_payment_return_callback=return_callback)
    if requested_page is not None:
        page = requested_page
    elif isinstance(event, CallbackQuery) and isinstance(base_data, str) and base_data.startswith("admin_pay_providers_"):
        page = int(base_data.removeprefix("admin_pay_providers_") or 0)
    else:
        page = 0
    page_size = 10
    async with async_session_maker() as session:
        total = await session.scalar(select(func.count(PaymentProvider.id))) or 0
        total_pages = max(1, math.ceil(total / page_size)) if total else 1
        page = max(0, min(page, total_pages - 1))
        providers = await session.execute(select(PaymentProvider).order_by(PaymentProvider.id.asc()).limit(page_size).offset(page * page_size))
        providers = providers.scalars().all()

    builder = InlineKeyboardBuilder()
    for p in providers:
        status = "✅" if p.is_active else "❌"
        builder.row(InlineKeyboardButton(
            text=f"{status} {p.name}",
            callback_data=_admin_payment_action_callback(
                f"toggle_prov_{p.id}_page_{page}",
                return_callback,
            ),
        ))

    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: _admin_payment_action_callback(f"admin_pay_providers_{target}", return_callback),
    ))
    builder.row(InlineKeyboardButton(
        text="➕ Добавить провайдера",
        callback_data=_admin_payment_action_callback(
            f"add_prov_start_page_{page}",
            return_callback,
        ),
    ))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data=return_callback))

    if state is not None:
        await state.update_data(
            admin_payment_return_callback=return_callback,
            admin_payment_resume_callback=_admin_payment_action_callback(
                f"admin_pay_providers_{page}",
                return_callback,
            ),
        )

    await send_smart_content(
        event,
        "🏦 <b>Способы оплаты в Telegram</b>\n\n"
        "Добавьте токен провайдера из BotFather, затем включите нужный способ кнопкой.\n"
        "✅ означает, что способ доступен пользователям.",
        None,
        builder.as_markup(),
    )


@router.callback_query(F.data.startswith("add_prov_start"))
async def add_prov_start(callback: CallbackQuery, state: FSMContext):
    base_data = callback.data.split("__", 1)[0]
    page_match = re.fullmatch(r"add_prov_start_page_(\d+)", base_data)
    requested_page = int(page_match.group(1)) if page_match else 0
    return_callback = _admin_payment_action_source(
        callback.data,
        await _admin_payment_state_return(state, _ADMIN_PAYMENT_MAIN_CALLBACK),
    )
    resume_callback = await _admin_payment_state_resume(state, return_callback)
    if resume_callback is None:
        resume_action = (
            f"admin_pay_providers_{requested_page}"
            if page_match
            else "admin_pay_providers"
        )
        resume_callback = _admin_payment_action_callback(
            resume_action,
            return_callback,
        )
    await state.clear()
    await state.set_state(PaymentStates.add_provider_name)
    await state.update_data(
        admin_payment_return_callback=return_callback,
        admin_payment_resume_callback=resume_callback,
    )
    await callback.message.answer(
        "Введите название способа оплаты.\nПример: YooKassa.",
        reply_markup=kb.back_to_previous_menu(resume_callback),
    )
    await callback.answer()


@router.message(PaymentStates.add_provider_name, ~F.text.startswith('/'))
async def add_prov_name(message: Message, state: FSMContext):
    name = (message.text or "").strip()
    if not name:
        await message.answer("Название не может быть пустым. Попробуйте ещё раз:")
        return
    await state.update_data(name=name)
    await state.set_state(PaymentStates.add_provider_token)
    await message.answer(
        "Теперь введите токен оплаты от BotFather для этого способа:",
        reply_markup=kb.back_to_previous_menu(
            await _admin_payment_state_resume(state)
            or _admin_payment_action_callback(
                "admin_pay_providers_0",
                await _admin_payment_state_return(state),
            )
        ),
    )


@router.message(PaymentStates.add_provider_token, ~F.text.startswith('/'))
async def add_prov_token(message: Message, state: FSMContext, bot: Bot):
    token = (message.text or "").strip()
    if not token:
        await message.answer("Токен не может быть пустым. Попробуйте ещё раз:")
        return
    data = await state.get_data()
    async with async_session_maker() as session:
        session.add(PaymentProvider(name=data['name'], provider_token=token))
        await session.commit()

    return_callback = await _admin_payment_state_return(state)
    resume_callback = await _admin_payment_state_resume(state, return_callback)
    await state.clear()
    await state.update_data(
        admin_payment_return_callback=return_callback,
        admin_payment_resume_callback=resume_callback,
    )
    await message.answer("✅ Провайдер добавлен.")
    await _render_admin_payment_resume(message, state, resume_callback, return_callback)


@router.callback_query(F.data.startswith("toggle_prov_"))
async def toggle_provider(callback: CallbackQuery, state: FSMContext | None = None):
    base_data, _, _ = callback.data.partition("__")
    provider_payload = base_data.removeprefix("toggle_prov_")
    provider_id_raw, _, page_raw = provider_payload.partition("_page_")
    try:
        provider_id = int(provider_id_raw)
        requested_page = int(page_raw) if page_raw else 0
    except ValueError:
        await callback.answer("Способ оплаты не найден.", show_alert=True)
        return
    return_callback = await _admin_payment_state_return(
        state,
        _admin_payment_action_source(callback.data),
    )
    resume_callback = await _admin_payment_state_resume(state, return_callback)
    if resume_callback is None:
        resume_callback = _admin_payment_action_callback(
            f"admin_pay_providers_{requested_page}",
            return_callback,
        )
    await _clear_admin_navigation_state(state)
    return_callback = _admin_payment_action_source(callback.data, return_callback)
    async with async_session_maker() as session:
        p = await session.get(PaymentProvider, provider_id)
        if p is None:
            await callback.answer("Способ оплаты не найден.", show_alert=True)
            return
        p.is_active = not p.is_active
        await session.commit()
    if state is not None:
        await state.update_data(
            admin_payment_return_callback=return_callback,
            admin_payment_resume_callback=resume_callback,
        )
    await _render_admin_payment_resume(callback, state, resume_callback, return_callback)


@router.callback_query(F.data.startswith("admin_pay_prices"))
async def admin_pay_prices(event, state: FSMContext | None = None):
    state_return = await _admin_payment_state_return(state)
    return_callback = _admin_payment_action_source(getattr(event, "data", None), state_return)
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(
            admin_payment_return_callback=return_callback,
            admin_payment_resume_callback=_admin_payment_action_callback(
                "admin_pay_prices",
                return_callback,
            ),
        )
    async with async_session_maker() as session:
        conf = await session.get(PaymentConfig, 1)

    text = (
        f"💰 <b>Баланс и стоимость сообщений</b>\n\n"
        f"Списывается за один ответ ИИ: <b>{conf.cost_per_message} токенов</b>\n"
        f"Пополнение: 1 рубль = <b>{conf.currency_ratio} токенов</b>\n\n"
        "Эти значения используются только в режиме «Оплата за сообщения»."
    )

    builder = InlineKeyboardBuilder()
    builder.button(
        text="✏️ Стоимость одного ответа",
        callback_data=_admin_payment_action_callback("edit_msg_cost", return_callback),
    )
    builder.button(text="⬅️ Назад", callback_data=return_callback)
    builder.adjust(1)

    await send_smart_content(event, text, None, builder.as_markup())


@router.callback_query(F.data == "edit_sub_price")
async def edit_sub_price(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer("Стоимость доступа к образовательной программе теперь настраивается в тарифах.", show_alert=True)
    await admin_subscriptions_menu(callback)


@router.callback_query(F.data.startswith("edit_msg_cost"))
async def edit_msg_cost(callback: CallbackQuery, state: FSMContext):
    return_callback = _admin_payment_action_source(callback.data)
    resume_callback = await _admin_payment_state_resume(state, return_callback)
    if resume_callback is None:
        resume_callback = _admin_payment_action_callback("admin_pay_prices", return_callback)
    await state.clear()
    await state.set_state(PaymentStates.set_token_price)
    await state.update_data(
        admin_payment_return_callback=return_callback,
        admin_payment_resume_callback=resume_callback,
    )
    await callback.message.answer(
        "Сколько токенов списывать за 1 сообщение ИИ?\n"
        "Пример: 1 или 0.5. Значение должно быть неотрицательным.",
        reply_markup=kb.back_to_previous_menu(resume_callback),
    )
    await callback.answer()


@router.message(PaymentStates.set_token_price, ~F.text.startswith('/'))
async def save_token_price(message: Message, state: FSMContext):
    try:
        raw_text = (message.text or "").strip().replace(",", ".")
        val = float(raw_text)
        if not math.isfinite(val) or val <= 0:
            raise ValueError("Token price must be finite and positive")
        async with async_session_maker() as session:
            conf = await session.get(PaymentConfig, 1)
            conf.cost_per_message = round_tokens(val)
            await session.commit()
        return_callback = await _admin_payment_state_return(state)
        resume_callback = await _admin_payment_state_resume(state, return_callback)
        await state.clear()
        await state.update_data(
            admin_payment_return_callback=return_callback,
            admin_payment_resume_callback=resume_callback,
        )
        await _render_admin_payment_resume(message, state, resume_callback, return_callback)
    except (ValueError, TypeError):
        await message.answer("❌ Введите положительное конечное число (например, 1 или 2.5).")


@router.callback_query(F.data == "open_payment_menu")
async def open_payment_menu(callback: CallbackQuery, bot: Bot, state: FSMContext | None = None):
    if state is not None:
        await state.clear()
    async with async_session_maker() as session:
        user = await session.get(User, callback.from_user.id)
        conf = await session.get(PaymentConfig, 1)
        mode = conf.mode if conf else "free"
        if mode == 'subscription':
            await _send_subscription_info(callback.from_user.id, callback.message.chat.id, bot)
            try:
                await callback.message.delete()
            except Exception:
                pass
            await callback.answer()
            return

        # ВАЖНО: Загружаем контент через единый content_service
        sub_info_content = await cs_get_content("subscription_info")
        sub_info_text = sub_info_content.text_content if sub_info_content and sub_info_content.text_content else "Подписка на образовательную программу даёт доступ ко всем функциям."
        # Получаем медиа объект, если он есть
        media = sub_info_content.media if sub_info_content else None

    # Формируем итоговый текст сообщения из редактируемого контента
    text = sub_info_text

    if mode == 'token':
        text += (
            f"\n\nБаланс токенов: <b>{round_tokens(user.balance) if user else 0:g}</b>\n"
            f"Стоимость 1 сообщения: {round_tokens(conf.cost_per_message):g} токенов."
        )
    # ВАЖНО: Передаем media в функцию отправки
    await send_smart_content(
        callback,
        text,
        media,
        await kb.configured_payment_main_keyboard(mode, user.balance if user else 0, user.subscription_end if user else None),
        bot,
    )


@router.callback_query(F.data == "show_subscription_info")
async def show_subscription_info(callback: CallbackQuery, bot: Bot, state: FSMContext | None = None):
    if state is not None:
        await state.clear()
    await _send_subscription_info(callback.from_user.id, callback.message.chat.id, bot)
    try:
        await callback.message.delete()
    except Exception:
        pass
    await callback.answer()


@router.callback_query(F.data == "show_subscription_info_from_chat")
async def show_subscription_info_from_chat(callback: CallbackQuery, bot: Bot, state: FSMContext | None = None):
    if state is not None:
        await state.clear()
    await _send_subscription_info(callback.from_user.id, callback.message.chat.id, bot)
    try:
        await callback.message.delete()
    except Exception:
        pass
    await callback.answer()


@router.callback_query(F.data == "sub_select_plan")
async def show_subscription_plans(callback: CallbackQuery):
    async with async_session_maker() as session:
        user = await session.get(
            User,
            callback.from_user.id,
            options=[
                selectinload(User.subscription),
                selectinload(User.promo_codes).selectinload(PromoCode.applicable_plans),
            ]
        )
        is_admin_user = callback.from_user.id in OWNER_IDS or bool(user and user.is_admin)
        spent_promo_ids = await get_spent_full_discount_promo_ids(session, callback.from_user.id)
        pending_cancel_intents = await get_pending_cancellable_intents(session, callback.from_user.id)
        discount = (
            _calculate_effective_discount(
                user.subscription if user else None,
                list(user.promo_codes or []),
                None,
                spent_one_time_promo_ids=spent_promo_ids,
            )
            if user
            else 0
        )
        user_sub = user.subscription if user else None

    header_text = "👇 <b>Выбери тариф образовательной программы:</b>"
    if pending_cancel_intents:
        total_locked = sum(int(it.points_reserved or 0) for it in pending_cancel_intents)
        if total_locked > 0:
            header_text += (
                f"\n\n⏳ В неоплаченном заказе зарезервировано <b>{total_locked}</b> реф. баллов. "
                "Если не планируешь его оплачивать, отмени его кнопкой ниже — баллы сразу вернутся."
            )

    await send_smart_content(
        callback,
        header_text,
        None,
        await kb.user_plans_keyboard(
            user_promos=list(user.promo_codes or []) if user else None,
            current_discount=discount,
            is_admin=is_admin_user,
            user_sub=user_sub,
            user_id=callback.from_user.id,
            spent_promo_ids=spent_promo_ids,
            pending_cancel_intents=pending_cancel_intents,
        )
    )


@router.callback_query(F.data == "pay_buy_subscription")
async def pay_buy_subscription(callback: CallbackQuery):
    await show_subscription_plans(callback)


@router.callback_query(F.data.startswith("select_plan_"))
async def process_plan_selection(callback: CallbackQuery):
    try:
        plan_id = int(callback.data.split("_")[-1])
    except (ValueError, IndexError):
        await callback.answer("Тариф недоступен", show_alert=True)
        return

    async with async_session_maker() as session:
        plan = await session.get(
            SubscriptionPlan,
            plan_id,
            options=[selectinload(SubscriptionPlan.upgrades_to_plan)]
        )
        if not plan:
            await callback.answer("Тариф недоступен", show_alert=True)
            return

        user = await session.get(
            User,
            callback.from_user.id,
            options=[
                selectinload(User.subscription),
                selectinload(User.promo_codes).selectinload(PromoCode.applicable_plans),
            ]
        )
        if not user:
            await callback.answer("Профиль не найден. Нажми /start и попробуй снова.", show_alert=True)
            return

        is_admin_user = callback.from_user.id in OWNER_IDS or bool(user.is_admin)
        eligible, reason = await check_plan_eligibility(
            session,
            user_id=callback.from_user.id,
            plan=plan,
            is_admin=is_admin_user,
        )
        if not eligible:
            await callback.answer(reason or "Тариф недоступен.", show_alert=True)
            return

        # Cancel any previous uncompleted pending choice intents for this user to release reservations
        # DO NOT cancel intents already handed to providers (telegram_pay or prodamus)
        await session.execute(
            update(PaymentIntent)
            .where(
                PaymentIntent.user_id == user.id,
                PaymentIntent.status == "pending",
                PaymentIntent.provider.in_(["checkout", "pending_choice"]),
            )
            .values(status="cancelled")
        )
        await session.commit()

        try:
            intent = await create_payment_intent(
                session,
                callback.from_user.id,
                plan.id,
                provider="pending_choice",
                bot=callback.bot,
                notify_user=False,
                is_admin=is_admin_user,
            )
        except PlanNotEligibleError as exc:
            await callback.answer(str(exc), show_alert=True)
            return

        final_price = intent.final_amount
        duration_text = _duration_text(plan)

        if intent.status == "paid" or final_price <= 0.0:
            if intent.status != "paid":
                await callback.answer(
                    "Не удалось активировать бесплатный доступ (тариф или промокод уже использованы). Выбери другой тариф.",
                    show_alert=True,
                )
                return
            builder = InlineKeyboardBuilder()
            builder.button(text="⬅️ В главное меню", callback_data="back_to_main_menu_text")
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user.id))
            end_date_str = format_msk(sub.end_date, "%d.%m.%Y %H:%M") if (sub and sub.end_date) else ""
            discount_line = ""
            if intent.points_reserved and intent.points_reserved > 0:
                discount_line = f"Оплачено баллами: <b>{intent.points_reserved}</b>\n"
            elif intent.promo_discount_rub and intent.promo_discount_rub > 0:
                discount_line = "Скидка по промокоду: <b>100% (бесплатно)</b>\n"
            elif plan.is_trial:
                discount_line = "Пробный период: <b>бесплатно</b>\n"
            success_text = (
                f"🎉 <b>Доступ к образовательной программе успешно активирован!</b>\n\n"
                f"Тариф: <b>{html.escape(plan.name or '')}</b>\n"
                f"{discount_line}"
                f"К оплате: <b>0.00 RUB</b>\n"
            )
            if end_date_str:
                success_text += f"Действует до: <b>{end_date_str} МСК</b>.\n"
            success_text += "\nПриятного пользования образовательной программой!"
            await send_smart_content(callback, success_text, None, builder.as_markup())
            return

        provider_markup = await kb.payment_provider_keyboard(plan_id, final_price, intent_token=intent.token)
        # If only the "Назад" button is present, no payment provider is configured
        has_provider_btn = any(
            btn.callback_data and (btn.callback_data.startswith("pay_prodamus_") or btn.callback_data.startswith("pay_prov_sub_"))
            for row in provider_markup.inline_keyboard
            for btn in row
        )
        if not has_provider_btn:
            await session.execute(
                update(PaymentIntent)
                .where(PaymentIntent.id == intent.id, PaymentIntent.status == "pending")
                .values(status="cancelled")
            )
            await session.commit()
            await callback.answer("Способы оплаты временно не настроены. Попробуй позже.", show_alert=True)
            return

        pending_cancel_intents = await get_pending_cancellable_intents(session, user.id)
        if pending_cancel_intents:
            extra_rows = [
                [
                    InlineKeyboardButton(
                        text=f"❌ Отменить прошлый неоплаченный заказ (вернуть {int(it.points_reserved or 0)} баллов)",
                        callback_data=f"cancel_payment_intent_{it.token}",
                    )
                ]
                for it in pending_cancel_intents
            ]
            provider_markup = InlineKeyboardMarkup(inline_keyboard=list(provider_markup.inline_keyboard) + extra_rows)

        price_lines = [f"💰 Базовая стоимость: {intent.gross_amount:.2f} RUB"]
        if intent.promo_discount_rub and intent.promo_discount_rub > 0:
            price_lines.append(f"🎁 Скидка по промокоду: −{intent.promo_discount_rub:.2f} RUB")
        if intent.points_reserved and intent.points_reserved > 0:
            price_lines.append(f"⭐ Реферальные баллы: −{intent.points_reserved} RUB")
        price_lines.append(f"💳 <b>К оплате: {final_price:.2f} RUB</b>")

        text = (
            f"🎫 <b>Выбран тариф образовательной программы: {html.escape(plan.name or '')}</b>\n"
            + "\n".join(price_lines) + "\n"
            f"🗓 Срок: {duration_text}\n\n"
            f"<i>{html.escape(plan.description or '')}</i>\n\n"
            f"Выбери способ оплаты доступа:"
        )
        if pending_cancel_intents:
            locked_pts = sum(int(it.points_reserved or 0) for it in pending_cancel_intents)
            if locked_pts > 0:
                text += (
                    f"\n\n⏳ В прошлом неоплаченном заказе зарезервировано <b>{locked_pts}</b> реф. баллов. "
                    "Можешь отменить его кнопкой ниже, чтобы сразу применить эти баллы здесь."
                )
        if plan.is_trial and plan.upgrades_to_plan:
            text += (
                f"\n\nПосле пробного периода: {html.escape(plan.upgrades_to_plan.name or '')}"
                f" ({plan.upgrades_to_plan.price:.2f} RUB / {_duration_text(plan.upgrades_to_plan)})"
            )

    await send_smart_content(callback, text, None, provider_markup)


@router.callback_query(F.data == "pay_topup_balance")
async def pay_topup_balance(callback: CallbackQuery, state: FSMContext):
    await state.set_state(PaymentStates.set_token_amount)

    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Отмена", callback_data="open_payment_menu")

    await callback.message.answer(
        f"Введи сумму пополнения в рублях (целое число от {TELEGRAM_RUB_MIN_INT} до 500000):",
        reply_markup=builder.as_markup(),
    )
    await callback.answer()


@router.message(PaymentStates.set_token_amount, F.text, ~F.text.startswith('/'))
async def process_token_amount(message: Message, state: FSMContext):
    try:
        amount = int((message.text or "").strip())
        if amount < TELEGRAM_RUB_MIN_INT or amount > 500000:
            raise ValueError
    except ValueError:
        await message.answer(
            f"Сумма должна быть целым числом от {TELEGRAM_RUB_MIN_INT} до 500000 рублей "
            f"(минимальная сумма оплаты в Telegram — {TELEGRAM_RUB_MIN_INT} ₽). Попробуй ещё раз."
        )
        return

    async with async_session_maker() as session:
        conf = await session.get(PaymentConfig, 1)
        ratio = float(conf.currency_ratio) if conf and conf.currency_ratio else 1.0
    expected_tokens = round_tokens(amount * ratio)
    await state.update_data(amount=amount)
    await message.answer(
        f"💳 Пополнение баланса: <b>{amount} ₽</b>\n"
        f"🪙 Будет начислено: <b>{expected_tokens:g} токенов</b>\n\n"
        "Выбери способ оплаты:",
        reply_markup=await kb.payment_providers_keyboard(is_subscription=False),
        parse_mode="HTML",
    )


@router.callback_query(F.data.startswith("pay_prov_"))
async def process_payment_invoice(callback: CallbackQuery, state: FSMContext, bot: Bot):
    parts = callback.data.split("_")

    try:
        if "sub" in parts:
            prov_id = int(parts[3])
            token_or_plan_id = "_".join(parts[4:])
            action = 'sub'
        else:
            prov_id = int(parts[2])
            action = 'token'
    except (ValueError, IndexError):
        await callback.answer("Некорректные параметры оплаты.", show_alert=True)
        return

    async with async_session_maker() as session:
        prices = []
        title = ""
        description = ""
        payload = ""
        amount_kops = 0
        intent = None

        provider = await session.get(PaymentProvider, prov_id)
        if not provider or not provider.is_active or not (provider.provider_token or "").strip():
            await callback.answer("Этот способ оплаты сейчас недоступен.", show_alert=True)
            return

        if action == 'sub':
            intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token_or_plan_id))
            if intent:
                plan = await session.get(SubscriptionPlan, intent.plan_id) if intent.plan_id else None
                if not plan and getattr(intent, "duration_value_snapshot", None) is None:
                    await callback.answer("Тариф не найден", show_alert=True)
                    return
                if intent.user_id != callback.from_user.id:
                    await callback.answer("Заказ принадлежит другому пользователю.", show_alert=True)
                    return
                if intent.status in ("paid", "settling", "cancelled", "expired", "refunded"):
                    status_ru = format_payment_intent_status(intent.status)
                    await callback.answer(f"Этот заказ уже {status_ru}. Пожалуйста, выбери тариф заново.", show_alert=True)
                    return
                if intent.status == "authorized":
                    await callback.answer("Оплата по этому счёту уже подтверждена и обрабатывается.", show_alert=True)
                    return
                now = msk_now()
                if intent.expires_at and normalize_msk_naive(intent.expires_at) < now:
                    await session.execute(
                        update(PaymentIntent)
                        .where(PaymentIntent.id == intent.id, PaymentIntent.status == "pending")
                        .values(status="expired")
                    )
                    await session.commit()
                    await callback.answer("Срок действия заказа истёк, выбери тариф заново.", show_alert=True)
                    return
                # Check Telegram minimum RUB amount BEFORE locking provider to telegram_pay
                if intent.final_amount > 0.0 and int(round(intent.final_amount * 100)) < TELEGRAM_RUB_MIN_KOPS:
                    await callback.answer(
                        f"В Telegram Pay минимальная сумма оплаты — {TELEGRAM_RUB_MIN_INT} ₽. "
                        f"Для оплаты {intent.final_amount:.2f} ₽ выбери Prodamus (карта/СБП).",
                        show_alert=True,
                    )
                    return
                # Atomic provider claim and idempotency guard
                if intent.provider == "telegram_pay":
                    await callback.answer("Счет на оплату уже выставлен в чате.", show_alert=False)
                    return
                elif intent.provider == "prodamus":
                    await callback.answer("Для этого заказа уже выбран Prodamus. Сформируй новый заказ.", show_alert=True)
                    return
                elif intent.provider in ("pending_choice", "checkout"):
                    claim_res = await session.execute(
                        update(PaymentIntent)
                        .where(
                            PaymentIntent.id == intent.id,
                            PaymentIntent.user_id == callback.from_user.id,
                            PaymentIntent.status == "pending",
                            PaymentIntent.provider.in_(["pending_choice", "checkout"]),
                        )
                        .values(
                            provider="telegram_pay",
                            expires_at=now + timedelta(minutes=30),
                        )
                    )
                    await session.commit()
                    if claim_res.rowcount == 0:
                        fresh = await session.get(PaymentIntent, intent.id)
                        if fresh and fresh.provider == "prodamus":
                            await callback.answer("Для этого заказа уже выбран Prodamus. Сформируй новый заказ.", show_alert=True)
                        else:
                            await callback.answer("Заказ более недоступен. Выбери тариф заново.", show_alert=True)
                        return
                    intent.provider = "telegram_pay"
                    intent.expires_at = now + timedelta(minutes=30)
                else:
                    await callback.answer("Для этого заказа уже выбран другой способ оплаты.", show_alert=True)
                    return
            else:
                try:
                    plan_id = int(token_or_plan_id)
                    plan = await session.get(SubscriptionPlan, plan_id)
                except Exception:
                    plan = None
                if not plan:
                    await callback.answer("Тариф не найден", show_alert=True)
                    return
                user_obj = await session.get(User, callback.from_user.id)
                is_admin_user = callback.from_user.id in OWNER_IDS or bool(user_obj and user_obj.is_admin)
                eligible, reason = await check_plan_eligibility(
                    session,
                    user_id=callback.from_user.id,
                    plan=plan,
                    is_admin=is_admin_user,
                )
                if not eligible:
                    await callback.answer(reason or "Тариф недоступен.", show_alert=True)
                    return
                try:
                    intent = await create_payment_intent(
                        session,
                        callback.from_user.id,
                        plan.id,
                        provider="telegram_pay",
                        bot=bot,
                        notify_user=False,
                        is_admin=is_admin_user,
                    )
                except PlanNotEligibleError as exc:
                    await callback.answer(str(exc), show_alert=True)
                    return

            plan_name_disp = getattr(intent, "plan_name_snapshot", None) or (plan.name if plan else "Подписка")
            dur_val = getattr(intent, "duration_value_snapshot", None) or (plan.duration_value if plan else 1)
            dur_unit = getattr(intent, "duration_unit_snapshot", None) or (plan.duration_unit if plan else "days")
            dur_disp = f"{dur_val} {'мес.' if dur_unit == 'months' else 'дн.'}"

            if intent.final_amount <= 0.0:
                if intent.status != "paid":
                    await callback.answer("Не удалось активировать бесплатный доступ. Выбери другой тариф.", show_alert=True)
                    return
                await callback.message.answer(f"✅ Доступ к образовательной программе по тарифу «{plan_name_disp}» успешно оформлен!")
                await callback.answer()
                return

            amount_kops = int(round(intent.final_amount * 100))
            if amount_kops < TELEGRAM_RUB_MIN_KOPS:
                await session.execute(
                    update(PaymentIntent)
                    .where(PaymentIntent.id == intent.id, PaymentIntent.status == "pending")
                    .values(status="cancelled")
                )
                await session.commit()
                await callback.answer(
                    f"В Telegram Pay минимальная сумма оплаты — {TELEGRAM_RUB_MIN_INT} ₽. "
                    f"Для оплаты {intent.final_amount:.2f} ₽ выбери Prodamus (карта/СБП).",
                    show_alert=True,
                )
                return
            title = f"Образовательная программа: {plan_name_disp}"[:32]
            description = f"Доступ к образовательной программе на {dur_disp}"
            payload = f"pi_{intent.token}"

        else:
            data = await state.get_data() if state is not None else {}
            raw_amount = data.get("amount")
            try:
                rub_amount = int(raw_amount)
            except (TypeError, ValueError):
                rub_amount = 0
            if rub_amount < TELEGRAM_RUB_MIN_INT or rub_amount > 500000:
                await callback.answer(
                    f"Сумма пополнения должна быть от {TELEGRAM_RUB_MIN_INT} до 500000 ₽. "
                    "Нажми «Пополнить баланс» и введи сумму заново.",
                    show_alert=True,
                )
                return
            pay_conf_tok = await session.get(PaymentConfig, 1)
            ratio_tok = float(pay_conf_tok.currency_ratio) if pay_conf_tok and pay_conf_tok.currency_ratio else 1.0
            expected_tokens = round_tokens(rub_amount * ratio_tok)
            amount_kops = rub_amount * 100
            title = "Пополнение баланса"
            description = f"Пополнение баланса на {rub_amount} ₽ ({expected_tokens:g} токенов)"
            payload = f"token_{callback.from_user.id}_{rub_amount}_{secrets.token_hex(6)}"

        prices.append(LabeledPrice(label=title, amount=amount_kops))

        try:
            payments_logger.info(
                "Creating Telegram invoice: user_id=%s action=%s provider=%s amount_kops=%s payload=%s",
                callback.from_user.id,
                action,
                provider.name,
                amount_kops,
                payload,
            )
            await bot.send_invoice(
                callback.message.chat.id,
                title=title,
                description=description,
                provider_token=provider.provider_token,
                currency="RUB",
                prices=prices,
                start_parameter="pay",
                payload=payload
            )
            if action == 'token' and state is not None:
                await state.clear()
        except TelegramBadRequest as e:
            if action == 'sub' and intent:
                async with async_session_maker() as cleanup_session:
                    await cleanup_session.execute(
                        update(PaymentIntent)
                        .where(PaymentIntent.id == intent.id, PaymentIntent.status == "pending")
                        .values(status="cancelled")
                    )
                    await cleanup_session.commit()
            error_text = str(e)
            payments_logger.error(
                "Telegram invoice error: user_id=%s provider=%s error=%s",
                callback.from_user.id,
                provider.name,
                error_text,
            )
            if "PAYMENT_PROVIDER_INVALID" in error_text:
                await callback.message.answer("⚠️ Извини, платёжная система временно недоступна. Администратор уже уведомлён.")
                from error_reporting import format_admin_alert_card
                prov_name = (provider.name or "не указан").strip()
                alert_msg = format_admin_alert_card(
                    icon="🚨",
                    title="Ошибка настройки приёма оплат",
                    operation="Создание счёта Telegram Pay",
                    what_happened=(
                        f"Платёжный провайдер «{prov_name}» отклонил токен оплаты "
                        "(токен недействителен, устарел или указан с ошибкой)."
                    ),
                    consequence="Клиенты сейчас не могут создать счёт и оплатить этим способом. Деньги не списывались.",
                    action=(
                        "Требуется вмешательство администратора: откройте настройки платежей в админке бота "
                        "и обновите платёжный токен провайдера."
                    ),
                )
                for owner_id in OWNER_IDS:
                    try:
                        await bot.send_message(owner_id, alert_msg, parse_mode='HTML')
                    except Exception:
                        pass
            else:
                await callback.message.answer("⚠️ Не удалось создать счёт на оплату. Попробуй позже или выбери другой способ оплаты.")
        except Exception:
            if action == 'sub' and intent:
                async with async_session_maker() as cleanup_session:
                    await cleanup_session.execute(
                        update(PaymentIntent)
                        .where(PaymentIntent.id == intent.id, PaymentIntent.status == "pending")
                        .values(status="cancelled")
                    )
                    await cleanup_session.commit()
            payments_logger.exception(
                "Unknown invoice creation error: user_id=%s provider=%s",
                callback.from_user.id,
                provider.name,
            )
            await callback.message.answer("Произошла ошибка при создании счёта. Попробуй позже.")

    await callback.answer()


def _parse_token_invoice_payload(payload: str) -> tuple[int, int] | None:
    """Parse `token_<uid>_<rub>[_<nonce>]` strictly."""
    parts = (payload or "").split("_")
    if len(parts) < 3 or parts[0] != "token":
        return None
    try:
        uid = int(parts[1])
        rub = int(parts[2])
    except (ValueError, TypeError):
        return None
    if uid <= 0 or rub <= 0:
        return None
    return uid, rub


def _parse_legacy_sub_payload(payload: str) -> tuple[int, int | None] | None:
    """Parse legacy `sub_<plan_id>[_<uid>]` strictly."""
    parts = (payload or "").split("_")
    if len(parts) < 2 or parts[0] != "sub":
        return None
    try:
        plan_id = int(parts[1])
        uid = int(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else None
    except (ValueError, TypeError):
        return None
    if plan_id <= 0:
        return None
    return plan_id, uid


@payment_events_router.pre_checkout_query()
async def process_pre_checkout(pre_checkout_query: PreCheckoutQuery, bot: Bot):
    try:
        payload = (pre_checkout_query.invoice_payload or "").strip()
        from_uid = pre_checkout_query.from_user.id if pre_checkout_query.from_user else None
        currency = (pre_checkout_query.currency or "").upper()

        if payload.startswith("pi_"):
            token = payload[3:]
            async with async_session_maker() as session:
                intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token))
                if not intent:
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Счёт не найден. Пожалуйста, выбери тариф заново.")
                    return
                if intent.provider != "telegram_pay":
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Неверный провайдер оплаты.")
                    return
                if intent.status not in ("pending", "authorized"):
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Счёт устарел или уже оплачен. Пожалуйста, выбери тариф заново.")
                    return

                expected_amount = int(round(intent.final_amount * 100))
                if pre_checkout_query.total_amount != expected_amount:
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Неверная сумма счета.")
                    return
                expected_currency = (getattr(intent, "currency", None) or "RUB").upper()
                if currency != expected_currency:
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Неверная валюта счета.")
                    return
                if from_uid and from_uid != intent.user_id:
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Счет выставлен другому пользователю.")
                    return

                now = msk_now()
                # Enforce expiry strictly on EVERY pre_checkout_query (even if an earlier pre_checkout
                # was approved and then the card declined) — prevents replaying expired invoices to double-spend points!
                if intent.expires_at and normalize_msk_naive(intent.expires_at) <= now:
                    await session.execute(
                        update(PaymentIntent)
                        .where(
                            PaymentIntent.id == intent.id,
                            PaymentIntent.status.in_(["pending", "authorized"]),
                            PaymentIntent.paid_at.is_(None),
                        )
                        .values(status="expired")
                    )
                    await session.commit()
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Срок действия счёта истёк. Сформируй новый заказ.")
                    return

                # Re-check trial eligibility before authorizing payment
                if getattr(intent, "is_trial_snapshot", False):
                    plan_obj = await session.get(SubscriptionPlan, intent.plan_id) if intent.plan_id else None
                    probe_plan = plan_obj or SimpleNamespace(
                        id=intent.plan_id, is_active=True, admin_only=False, is_trial=True, trial_cooldown_days=0
                    )
                    user_obj = await session.get(User, intent.user_id)
                    eligible_now, reason_now = await check_plan_eligibility(
                        session,
                        user_id=intent.user_id,
                        plan=probe_plan,
                        is_admin=(intent.user_id in OWNER_IDS or bool(user_obj and user_obj.is_admin)),
                        now=now,
                    )
                    if not eligible_now:
                        await bot.answer_pre_checkout_query(
                            pre_checkout_query.id,
                            ok=False,
                            error_message=(reason_now or "Пробный тариф уже использован.")[:200],
                        )
                        return

                cas_res = await session.execute(
                    update(PaymentIntent)
                    .where(
                        PaymentIntent.id == intent.id,
                        PaymentIntent.status.in_(["pending", "authorized"]),
                    )
                    .values(status="authorized", pre_checkout_approved_at=now)
                )
                await session.commit()
                if cas_res.rowcount == 0:
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Счёт уже обработан или отменён.")
                    return
                await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=True)
                return

        if payload.startswith("token_"):
            parsed = _parse_token_invoice_payload(payload)
            if not parsed:
                await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Некорректный счёт пополнения.")
                return
            target_uid, rub_amount = parsed
            if from_uid and from_uid != target_uid:
                await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Этот счёт выставлен другому пользователю.")
                return
            if currency != "RUB":
                await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Неверная валюта счёта.")
                return
            if pre_checkout_query.total_amount != rub_amount * 100:
                await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Неверная сумма счёта.")
                return
            async with async_session_maker() as session:
                user = await session.get(User, target_uid)
                if not user:
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Профиль не найден. Нажми /start и попробуй снова.")
                    return
            await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=True)
            return

        if payload.startswith("sub_"):
            parsed_sub = _parse_legacy_sub_payload(payload)
            if not parsed_sub:
                await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Некорректный счёт подписки.")
                return
            plan_id, payload_uid = parsed_sub
            if payload_uid and from_uid and from_uid != payload_uid:
                await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Этот счёт выставлен другому пользователю.")
                return
            if currency != "RUB":
                await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Неверная валюта счёта.")
                return
            async with async_session_maker() as session:
                plan = await session.get(SubscriptionPlan, plan_id)
                if not plan or not plan.is_active:
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Тариф сейчас недоступен.")
                    return
                expected_amount = int(round(plan.price * 100))
                if pre_checkout_query.total_amount != expected_amount:
                    await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Неверная сумма счёта.")
                    return
            await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=True)
            return

        await bot.answer_pre_checkout_query(pre_checkout_query.id, ok=False, error_message="Неизвестный тип счёта.")
    except Exception as exc:
        payments_logger.exception("pre_checkout_query failed unexpectedly: %s", exc)
        try:
            await bot.answer_pre_checkout_query(
                pre_checkout_query.id,
                ok=False,
                error_message="Временная техническая ошибка при проверке счёта. Попробуй оплатить ещё раз через минуту.",
            )
        except Exception:
            pass
        await _notify_admins_telegram_reconciliation(
            bot,
            "Ошибка проверки счёта Telegram Pay",
            f"• Клиент ID: <code>{getattr(getattr(pre_checkout_query, 'from_user', None), 'id', None)}</code>\n"
            f"• Что произошло: при проверке счёта перед оплатой произошла техническая ошибка.\n"
            f"• Последствия: списание у клиента было отменено до оплаты, деньги не списаны.\n"
            f"• Что делать: если ошибка повторяется — передайте разработчику номер события <code>{html.escape(get_trace_id())}</code>.",
        )


async def _notify_client_telegram_hold(
    bot: Bot | None,
    chat_id: int | None,
    from_uid: int | None,
    text: str,
) -> None:
    target = chat_id or from_uid
    if bot is None or not target:
        return
    try:
        await bot.send_message(target, text, parse_mode="HTML")
    except Exception:
        pass


async def _notify_admins_telegram_reconciliation(bot: Bot, title: str, details: str) -> None:
    if bot is None:
        return
    try:
        admin_ids = await get_all_admin_ids()
    except Exception:
        admin_ids = list(OWNER_IDS)
    for aid in set(admin_ids):
        try:
            await bot.send_message(aid, f"🚨 <b>{html.escape(title)}</b>\n\n{details}", parse_mode="HTML")
        except Exception:
            pass


async def _execute_telegram_payment_event(
    bot: Bot | None,
    *,
    invoice_payload: str,
    currency: str,
    total_minor: int,
    tg_charge_id: str,
    prov_charge_id: str,
    from_uid: int | None,
    chat_id: int | None = None,
    reply_message: Message | None = None,
    session_maker=None,
) -> str:
    """Process a Telegram successful_payment idempotently. Returns 'processed' | 'reconciliation' | 'duplicate'."""
    maker = session_maker or async_session_maker
    payload = (invoice_payload or "").strip()
    tg_charge_id = (tg_charge_id or "").strip()
    prov_charge_id = (prov_charge_id or "").strip()
    currency = (currency or "").upper()
    total_minor = int(total_minor or 0)
    amount_rub = round(total_minor / 100.0, 2)

    charge_dedup_key = (
        f"tg_charge:{tg_charge_id}" if tg_charge_id
        else (f"tg_prov:{prov_charge_id}" if prov_charge_id else None)
    )
    raw_tg_payload = {
        "invoice_payload": payload,
        "currency": currency,
        "total_amount": total_minor,
        "telegram_payment_charge_id": tg_charge_id,
        "provider_payment_charge_id": prov_charge_id,
        "from_user_id": from_uid,
    }

    payments_logger.info(
        "Successful Telegram payment: user_id=%s payload=%s amount=%s currency=%s tg_charge_id=%s provider_charge_id=%s",
        from_uid,
        payload,
        total_minor,
        currency,
        tg_charge_id or "-",
        prov_charge_id or "-",
    )

    async with maker() as session:
        # 1. Global DB-level idempotency check (new columns AND legacy pre-upgrade Transaction.provider!)
        existing_tx = None
        tx_conds = []
        if tg_charge_id:
            tx_conds.append(Transaction.telegram_payment_charge_id == tg_charge_id)
            if tg_charge_id.lower() not in GENERIC_LEGACY_PROVIDERS:
                tx_conds.append(Transaction.provider == tg_charge_id)
                tx_conds.append(Transaction.provider_payment_charge_id == tg_charge_id)
        if charge_dedup_key:
            tx_conds.append(Transaction.payment_key == charge_dedup_key)
        if prov_charge_id:
            tx_conds.append(Transaction.provider_payment_charge_id == prov_charge_id)
            if prov_charge_id.lower() not in GENERIC_LEGACY_PROVIDERS:
                tx_conds.append(Transaction.provider == prov_charge_id)
                tx_conds.append(Transaction.payment_key == f"tg_prov:{prov_charge_id}")
        if tx_conds:
            existing_tx = await session.scalar(select(Transaction).where(or_(*tx_conds)))

        if existing_tx is not None:
            if existing_tx.status == "refunded":
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="late_success_after_refund_review",
                    event_dedup_key=f"tg:late_after_refund:{tg_charge_id or prov_charge_id or payload}",
                    user_id=from_uid or existing_tx.user_id,
                    intent_token=payload[3:] if payload.startswith("pi_") else None,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"Запоздалый successful_payment по ранее возвращённой транзакции #{existing_tx.id}.",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Заблокирована повторная активация возвращённого платежа Telegram Pay",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Номер платежа: <code>{html.escape(tg_charge_id or prov_charge_id)}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency or 'RUB')}</b>\n\n"
                    "По этому платежу ранее был оформлен возврат, поэтому доступ повторно не выдавался.",
                )
                return "reconciliation"
            payments_logger.info(
                "Duplicate/legacy Telegram payment ignored (tg_charge_id=%s prov_charge_id=%s tx_id=%s)",
                tg_charge_id,
                prov_charge_id,
                existing_tx.id,
            )
            return "duplicate"

        # 2. Refund tombstone guard BEFORE any credit or access activation
        if await is_payment_refunded(
            session,
            provider="telegram_pay",
            payment_key=charge_dedup_key,
            telegram_charge_id=tg_charge_id or None,
            provider_charge_id=prov_charge_id or None,
            intent_token=payload[3:] if payload.startswith("pi_") else None,
            is_initial_intent=payload.startswith("pi_"),
        ):
            rec_ev, _ = await record_reconciliation_event(
                session,
                provider="telegram_pay",
                issue_type="late_success_after_refund_review",
                event_dedup_key=f"tg:late_after_refund:{tg_charge_id or prov_charge_id or payload}",
                user_id=from_uid,
                intent_token=payload[3:] if payload.startswith("pi_") else None,
                provider_payment_id=tg_charge_id or prov_charge_id or None,
                amount=amount_rub,
                currency=currency or "RUB",
                details="Поступило событие successful_payment для ранее возвращённого платежа. Активация заблокирована.",
                payload=raw_tg_payload,
            )
            await session.commit()
            await _notify_admins_telegram_reconciliation(
                bot,
                "Заблокирована повторная активация возвращённого платежа Telegram Pay",
                f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                f"• Номер платежа: <code>{html.escape(tg_charge_id or prov_charge_id)}</code>\n"
                f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency or 'RUB')}</b>\n\n"
                "По этому платежу ранее был оформлен возврат, поэтому доступ повторно не выдавался.",
            )
            return "reconciliation"

        if payload.startswith("pi_"):
            token = payload[3:]
            intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token))
            if not intent:
                rec_dedup = f"tg:unmatched_pi:{tg_charge_id or prov_charge_id or token}"
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="telegram_unmatched_review",
                    event_dedup_key=rec_dedup,
                    user_id=from_uid,
                    intent_token=token,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"PaymentIntent token={token} not found on successful_payment",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: заказ не найден",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Клиент ID: <code>{from_uid}</code>\n"
                    f"• Номер заказа: <code>{html.escape(token)}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency or 'RUB')}</b>\n"
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
                )
                await _notify_client_telegram_hold(
                    bot,
                    chat_id,
                    from_uid,
                    "⚠️ Мы получили твою оплату, но не смогли автоматически найти заказ. "
                    "Информация уже передана администратору — доступ проверят и подключат вручную.",
                )
                return "reconciliation"

            if intent.status == "paid" or intent.paid_at is not None:
                same_charge = bool(
                    (tg_charge_id and getattr(intent, "telegram_payment_charge_id", None) == tg_charge_id)
                    or (prov_charge_id and intent.provider_payment_id == prov_charge_id)
                    or (not tg_charge_id and not prov_charge_id)
                )
                if same_charge:
                    return "duplicate"
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="duplicate_order_paid_review",
                    event_dedup_key=f"tg:dup_paid:{tg_charge_id or prov_charge_id}:{token}",
                    user_id=from_uid or intent.user_id,
                    plan_id=intent.plan_id,
                    intent_token=intent.token,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"Distinct Telegram charge arrived for already-paid intent {intent.token}",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: повторная оплата уже оплаченного заказа",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Заказ: <code>{intent.token}</code>\n"
                    f"• Платёж Telegram: <code>{html.escape(tg_charge_id or prov_charge_id)}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency or 'RUB')}</b>\n"
                    "Откройте «Подписки и оплата → Сверка платежей», чтобы проверить повторное списание.",
                )
                await _notify_client_telegram_hold(
                    bot,
                    chat_id,
                    from_uid or intent.user_id,
                    "⚠️ Похоже, прошла повторная оплата по уже оплаченному заказу. "
                    "Данные переданы администратору — мы проверим списание и поможем с возвратом.",
                )
                return "reconciliation"

            if intent.provider != "telegram_pay":
                payments_logger.error(
                    "Telegram payment rejected: wrong provider for intent %s (provider=%s)",
                    intent.token,
                    intent.provider,
                )
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="wrong_provider_review",
                    event_dedup_key=f"tg:wrong_provider:{tg_charge_id or prov_charge_id or intent.token}",
                    user_id=from_uid or intent.user_id,
                    plan_id=intent.plan_id,
                    intent_token=intent.token,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"Intent provider={intent.provider}, received via Telegram Pay",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: неверный способ оплаты заказа",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Заказ: <code>{intent.token}</code> (ожидался способ: {html.escape(str(intent.provider))})\n"
                    f"• Клиент ID: <code>{from_uid}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency or 'RUB')}</b>\n"
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
                )
                await _notify_client_telegram_hold(
                    bot,
                    chat_id,
                    from_uid or intent.user_id,
                    "⚠️ Мы получили твою оплату, но заказ был оформлен через другой способ оплаты. "
                    "Данные переданы администратору — мы проверим оплату и подключим доступ вручную.",
                )
                return "reconciliation"

            expected_amount = int(round(intent.final_amount * 100))
            expected_currency = (getattr(intent, "currency", None) or "RUB").upper()
            if (from_uid and from_uid != intent.user_id) or currency != expected_currency or total_minor != expected_amount:
                if from_uid and from_uid != intent.user_id:
                    mismatch_issue = "wrong_user_review"
                    mismatch_title = "Сверка Telegram Pay: оплата от другого пользователя"
                elif currency != expected_currency:
                    mismatch_issue = "currency_mismatch_review"
                    mismatch_title = "Сверка Telegram Pay: неверная валюта оплаты"
                else:
                    mismatch_issue = "amount_mismatch_review"
                    mismatch_title = "Сверка Telegram Pay: расхождение суммы оплаты"
                payments_logger.error(
                    "Telegram payment mismatch (%s): user_id=%s, intent_user=%s, total_amount=%s, expected=%s, currency=%s",
                    mismatch_issue,
                    from_uid,
                    intent.user_id,
                    total_minor,
                    expected_amount,
                    currency,
                )
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type=mismatch_issue,
                    event_dedup_key=f"tg:mismatch:{tg_charge_id or prov_charge_id or intent.token}",
                    user_id=from_uid or intent.user_id,
                    plan_id=intent.plan_id,
                    intent_token=intent.token,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"Expected {expected_amount} {expected_currency} for user={intent.user_id}, got {total_minor} {currency} from user={from_uid}",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    mismatch_title,
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Заказ: <code>{intent.token}</code>\n"
                    f"• Получено: <b>{amount_rub:.2f} {html.escape(currency)}</b> от клиента <code>{from_uid}</code>\n"
                    f"• Ожидалось: <b>{intent.final_amount:.2f} {expected_currency}</b> от клиента <code>{intent.user_id}</code>\n"
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
                )
                await _notify_client_telegram_hold(
                    bot,
                    chat_id,
                    from_uid or intent.user_id,
                    "⚠️ Мы получили твою оплату, но её параметры отличаются от заказа. "
                    "Информация уже передана администратору — мы всё проверим и поможем подключить доступ.",
                )
                return "reconciliation"

            if not (intent.pre_checkout_approved_at or intent.status == "authorized"):
                payments_logger.error(
                    "Telegram payment rejected: intent %s not pre-checkout authorized",
                    intent.token,
                )
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="unauthorized_payment_review",
                    event_dedup_key=f"tg:unauth:{tg_charge_id or prov_charge_id or intent.token}",
                    user_id=from_uid or intent.user_id,
                    plan_id=intent.plan_id,
                    intent_token=intent.token,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"successful_payment arrived for intent {intent.token} without pre_checkout authorization (status={intent.status})",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: оплата без предварительного подтверждения",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Заказ: <code>{intent.token}</code> (статус: {html.escape(format_payment_intent_status(intent.status))})\n"
                    f"• Клиент ID: <code>{from_uid}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency)}</b>\n"
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
                )
                await _notify_client_telegram_hold(
                    bot,
                    chat_id,
                    from_uid or intent.user_id,
                    "⚠️ Мы получили твою оплату, но потребуется быстрая проверка администратором перед активацией доступа. "
                    "Данные уже переданы, мы скоро всё проверим.",
                )
                return "reconciliation"

            settle_res = await settle_payment_intent(
                session,
                bot,
                intent,
                payment_charge_id=prov_charge_id or tg_charge_id,
                telegram_charge_id=tg_charge_id,
            )
            if settle_res and settle_res.get("settled"):
                return "processed"

            # Post-CAS verification: distinguish a true duplicate retry from a SECOND distinct charge
            # concurrently paying the same PaymentIntent (or a concurrent refund)!
            reason = (settle_res or {}).get("reason")
            await session.rollback()
            fresh_intent = await session.scalar(
                select(PaymentIntent)
                .where(PaymentIntent.token == token)
                .execution_options(populate_existing=True)
            )
            if reason == "refunded" or (fresh_intent is not None and fresh_intent.status == "refunded"):
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="late_success_after_refund_review",
                    event_dedup_key=f"tg:late_after_refund:{tg_charge_id or prov_charge_id or token}",
                    user_id=from_uid or (fresh_intent.user_id if fresh_intent else None),
                    plan_id=fresh_intent.plan_id if fresh_intent else None,
                    intent_token=token,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"successful_payment arrived concurrently with or after refund for intent {token}.",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Заблокирована повторная активация возвращённого платежа Telegram Pay",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Заказ: <code>{token}</code>\n"
                    f"• Номер платежа: <code>{html.escape(tg_charge_id or prov_charge_id)}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency or 'RUB')}</b>\n\n"
                    "По этому платежу ранее был оформлен возврат, поэтому доступ повторно не выдавался.",
                )
                return "reconciliation"

            if fresh_intent is not None and (fresh_intent.status == "paid" or fresh_intent.paid_at is not None):
                same_charge = bool(
                    (tg_charge_id and getattr(fresh_intent, "telegram_payment_charge_id", None) == tg_charge_id)
                    or (prov_charge_id and fresh_intent.provider_payment_id == prov_charge_id)
                    or (not tg_charge_id and not prov_charge_id)
                )
                if same_charge:
                    return "duplicate"
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="duplicate_order_paid_review",
                    event_dedup_key=f"tg:dup_paid:{tg_charge_id or prov_charge_id}:{token}",
                    user_id=from_uid or fresh_intent.user_id,
                    plan_id=fresh_intent.plan_id,
                    intent_token=fresh_intent.token,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=(
                        f"Distinct concurrent Telegram charge ({tg_charge_id or prov_charge_id}) arrived for "
                        f"already-paid intent {fresh_intent.token} "
                        f"(original_tg={getattr(fresh_intent, 'telegram_payment_charge_id', None)}, "
                        f"original_prov={fresh_intent.provider_payment_id})"
                    ),
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: повторная оплата оплаченного заказа",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Заказ: <code>{fresh_intent.token}</code>\n"
                    f"• Новый номер платежа: <code>{html.escape(tg_charge_id or prov_charge_id)}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency or 'RUB')}</b>\n\n"
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки и решения.",
                )
                return "reconciliation"

            if fresh_intent is not None and fresh_intent.status == "settling":
                raise RuntimeError(f"Concurrent settlement still in progress for intent {token}")

            if reason == "insufficient_points":
                issue_code = "points_shortfall_review"
                reason_ru = "баланс реферальных баллов изменился до завершения оплаты"
            elif reason == "trial_ineligible":
                issue_code = "trial_ineligible_review"
                reason_ru = "пробный тариф уже был использован ранее"
            else:
                issue_code = "late_success_review"
                st_ru = format_payment_intent_status(fresh_intent.status) if fresh_intent else "не найден"
                reason_ru = f"заказ находился в статусе «{st_ru}»"

            rec_ev, _ = await record_reconciliation_event(
                session,
                provider="telegram_pay",
                issue_type=issue_code,
                event_dedup_key=f"tg:unsettle:{tg_charge_id or prov_charge_id or token}",
                user_id=from_uid or (fresh_intent.user_id if fresh_intent else None),
                plan_id=fresh_intent.plan_id if fresh_intent else None,
                intent_token=token,
                provider_payment_id=tg_charge_id or prov_charge_id or None,
                amount=amount_rub,
                currency=currency or "RUB",
                details=f"Оплата Telegram Pay получена, но автоматическая активация остановлена ({reason_ru}).",
                payload=raw_tg_payload,
            )
            await session.commit()
            await _notify_admins_telegram_reconciliation(
                bot,
                "Сверка Telegram Pay: требуется решение администратора",
                f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                f"• Заказ: <code>{html.escape(token)}</code>\n"
                f"• Клиент ID: <code>{from_uid or (fresh_intent.user_id if fresh_intent else 'не определён')}</code>\n"
                f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency or 'RUB')}</b>\n"
                f"• Причина: {html.escape(reason_ru)}.\n\n"
                "Откройте «Подписки и оплата → Сверка платежей», чтобы выдать доступ или зафиксировать возврат.",
            )
            await _notify_client_telegram_hold(
                bot,
                chat_id,
                from_uid or (fresh_intent.user_id if fresh_intent else None),
                f"⚠️ Мы получили твою оплату ({amount_rub:.2f} ₽), но не смогли автоматически активировать доступ ({reason_ru}).\n"
                "Данные уже переданы администратору — мы проверим оплату и подключим доступ вручную.",
            )
            return "reconciliation"

        if payload.startswith("token_"):
            parsed_tok = _parse_token_invoice_payload(payload)
            if not parsed_tok or not charge_dedup_key:
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="telegram_invalid_token_payment",
                    event_dedup_key=f"tg:invalid_tok:{tg_charge_id or prov_charge_id or payload}:{total_minor}",
                    user_id=from_uid,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"Malformed token payload or missing charge_id: payload={payload}",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: некорректное пополнение токенов",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Клиент ID: <code>{from_uid}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency)}</b>\n"
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
                )
                await _notify_client_telegram_hold(
                    bot,
                    chat_id,
                    from_uid,
                    "⚠️ Мы получили твой платёж, но не смогли автоматически зачислить токены. "
                    "Информация уже передана администратору — баланс проверят и пополнят вручную.",
                )
                return "reconciliation"

            payload_uid, rub_amount = parsed_tok
            if (from_uid and from_uid != payload_uid) or currency != "RUB" or total_minor != rub_amount * 100:
                if from_uid and from_uid != payload_uid:
                    tok_issue = "wrong_user_review"
                elif currency != "RUB":
                    tok_issue = "currency_mismatch_review"
                else:
                    tok_issue = "amount_mismatch_review"
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type=tok_issue,
                    event_dedup_key=f"tg:tok_mismatch:{charge_dedup_key}",
                    user_id=from_uid or payload_uid,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"Token topup mismatch: payload_uid={payload_uid}, from_uid={from_uid}, expected={rub_amount * 100} RUB, got={total_minor} {currency}",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: несоответствие пополнения токенов",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Получено: <b>{amount_rub:.2f} {html.escape(currency)}</b> от клиента <code>{from_uid}</code>\n"
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
                )
                await _notify_client_telegram_hold(
                    bot,
                    chat_id,
                    from_uid or payload_uid,
                    "⚠️ Мы получили твой платёж, но сумма или валюта пополнения отличаются от счёта. "
                    "Информация уже передана администратору — мы проверим платёж и начислим токены.",
                )
                return "reconciliation"

            user = await session.get(User, payload_uid)
            conf = await session.get(PaymentConfig, 1)
            if not user:
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="telegram_unmatched_review",
                    event_dedup_key=f"tg:tok_no_user:{charge_dedup_key}",
                    user_id=payload_uid,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency="RUB",
                    details=f"User {payload_uid} not found for token topup",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: пользователь не найден при пополнении",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Клиент ID: <code>{payload_uid}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} RUB</b>\n\n"
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
                )
                return "reconciliation"

            tokens = round_tokens(rub_amount * (conf.currency_ratio if conf else 1.0))

            # Lock User row FIRST before inserting child Transaction (prevents PG FOR KEY SHARE -> FOR UPDATE deadlock)
            bind_tok = session.get_bind()
            if bind_tok and bind_tok.dialect.name != "sqlite":
                await session.execute(select(User.id).where(User.id == payload_uid).with_for_update())

            if await is_payment_refunded(
                session,
                provider="telegram_pay",
                payment_key=charge_dedup_key,
                telegram_charge_id=tg_charge_id or None,
                provider_charge_id=prov_charge_id or None,
                is_initial_intent=False,
            ):
                await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="late_success_after_refund_review",
                    event_dedup_key=f"tg:late_after_refund:{tg_charge_id or prov_charge_id or payload}",
                    user_id=payload_uid,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency="RUB",
                    details="Поступило пополнение токенов по ранее возвращённому платежу. Начисление заблокировано.",
                    payload=raw_tg_payload,
                )
                await session.commit()
                return "reconciliation"

            # Atomic DB-level deduplication BEFORE crediting balance!
            try:
                async with session.begin_nested():
                    session.add(Transaction(
                        user_id=payload_uid,
                        amount=total_minor,
                        amount_unit="minor",
                        currency="RUB",
                        provider=prov_charge_id or tg_charge_id or "TelegramPay",
                        payment_source="telegram_token",
                        payment_key=charge_dedup_key,
                        telegram_payment_charge_id=tg_charge_id or None,
                        provider_payment_charge_id=prov_charge_id or None,
                        status="success",
                    ))
                    await session.flush()
            except IntegrityError:
                await session.rollback()
                payments_logger.info("Duplicate token topup blocked by DB unique key: %s", charge_dedup_key)
                return "duplicate"

            await session.execute(
                update(User)
                .where(User.id == payload_uid)
                .values(
                    balance=cast(
                        func.round(cast(func.coalesce(User.balance, 0.0) + tokens, Numeric(18, 4)), 4),
                        Float,
                    ),
                    low_balance_notified=False,
                )
            )
            # Commit BEFORE sending Telegram notification so notification failure never rolls back credit!
            await session.commit()

            try:
                if reply_message is not None:
                    await reply_message.answer(f"✅ Баланс пополнен на {tokens:g} токенов.")
                elif bot is not None:
                    await bot.send_message(chat_id or payload_uid, f"✅ Баланс пополнен на {tokens:g} токенов.")
            except Exception:
                payments_logger.exception("Failed to notify user %s after committed token topup", payload_uid)
            return "processed"

        if payload.startswith("sub_"):
            parsed_sub = _parse_legacy_sub_payload(payload)
            if not parsed_sub or not charge_dedup_key:
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="telegram_invalid_sub_payment",
                    event_dedup_key=f"tg:invalid_sub:{tg_charge_id or prov_charge_id or payload}:{total_minor}",
                    user_id=from_uid,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"Malformed legacy sub payload or missing charge_id: payload={payload}",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: некорректные данные платежа подписки",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency)}</b>\n\n"
                    "Платёж поступил в устаревшем или неполном формате, доступ автоматически не выдавался. "
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
                )
                return "reconciliation"

            plan_id, payload_uid = parsed_sub
            target_uid = from_uid or payload_uid
            plan = await session.get(SubscriptionPlan, plan_id)
            user = await session.get(User, target_uid) if target_uid else None
            if (
                not plan
                or not user
                or (payload_uid and from_uid and from_uid != payload_uid)
                or currency != "RUB"
                or total_minor != int(round(plan.price * 100))
            ):
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="amount_mismatch_review" if (plan and user) else "telegram_unmatched_review",
                    event_dedup_key=f"tg:sub_invalid:{charge_dedup_key}",
                    user_id=target_uid,
                    plan_id=plan_id,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency=currency or "RUB",
                    details=f"Legacy sub payment validation failed: plan_id={plan_id}, expected={int(round(plan.price * 100)) if plan else None} RUB, got={total_minor} {currency}",
                    payload=raw_tg_payload,
                )
                await session.commit()
                await _notify_admins_telegram_reconciliation(
                    bot,
                    "Сверка Telegram Pay: несоответствие платежа подписки",
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Клиент ID: <code>{target_uid}</code>\n"
                    f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency)}</b>\n"
                    "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
                )
                await _notify_client_telegram_hold(
                    bot,
                    chat_id,
                    target_uid,
                    "⚠️ Мы получили твою оплату, но параметры счёта отличаются от тарифа. "
                    "Информация уже передана администратору — мы проверим и подключим доступ вручную.",
                )
                return "reconciliation"

            now = msk_now()
            # Lock User -> UserSubscription FIRST before inserting child FK rows (prevents PG deadlock)
            bind = session.get_bind()
            dialect_name = bind.dialect.name if bind else ""
            if dialect_name != "sqlite":
                await session.execute(select(User.id).where(User.id == user.id).with_for_update())
                user_sub = await session.scalar(
                    select(UserSubscription)
                    .where(UserSubscription.user_id == user.id)
                    .with_for_update()
                    .execution_options(populate_existing=True)
                )
            else:
                await session.execute(update(User).where(User.id == user.id).values(subscription_end=User.subscription_end))
                user_sub = await session.scalar(
                    select(UserSubscription)
                    .where(UserSubscription.user_id == user.id)
                    .execution_options(populate_existing=True)
                )

            if await is_payment_refunded(
                session,
                provider="telegram_pay",
                payment_key=charge_dedup_key,
                telegram_charge_id=tg_charge_id or None,
                provider_charge_id=prov_charge_id or None,
                is_initial_intent=False,
            ):
                await record_reconciliation_event(
                    session,
                    provider="telegram_pay",
                    issue_type="late_success_after_refund_review",
                    event_dedup_key=f"tg:late_after_refund:{tg_charge_id or prov_charge_id or payload}",
                    user_id=user.id,
                    plan_id=plan.id,
                    provider_payment_id=tg_charge_id or prov_charge_id or None,
                    amount=amount_rub,
                    currency="RUB",
                    details="Поступило событие legacy sub по ранее возвращённому платежу. Активация заблокирована.",
                    payload=raw_tg_payload,
                )
                await session.commit()
                return "reconciliation"

            # Atomic DB-level dedup BEFORE granting access (and do NOT drain referral points!)
            try:
                async with session.begin_nested():
                    session.add(Transaction(
                        user_id=user.id,
                        amount=total_minor,
                        amount_unit="minor",
                        currency="RUB",
                        provider=prov_charge_id or tg_charge_id or "TelegramPay",
                        payment_source="telegram_legacy_sub",
                        payment_key=charge_dedup_key,
                        telegram_payment_charge_id=tg_charge_id or None,
                        provider_payment_charge_id=prov_charge_id or None,
                        status="success",
                    ))
                    await session.flush()
            except IntegrityError:
                await session.rollback()
                payments_logger.info("Duplicate legacy sub payment blocked by DB unique key: %s", charge_dedup_key)
                return "duplicate"

            existing_end = normalize_msk_naive(user_sub.end_date) if (user_sub and user_sub.end_date) else None
            grant_start = existing_end if (existing_end and existing_end > now) else now
            end_date = _extend_subscription_end_date(existing_end, now, plan.duration_value, plan.duration_unit)

            grant_ok = await record_subscription_grant(
                session,
                user_id=user.id,
                plan_id=plan.id,
                payment_key=charge_dedup_key,
                provider="telegram_pay",
                granted_start_at=grant_start,
                granted_end_at=end_date,
                amount=amount_rub,
                currency="RUB",
                created_at=now,
            )
            if not grant_ok:
                await session.rollback()
                return "duplicate"

            if user_sub:
                user_sub.plan_id = plan.id
                user_sub.start_date = user_sub.start_date if (existing_end and existing_end > now) else now
                user_sub.end_date = end_date
                user_sub.auto_renewal = False
                user_sub.payment_provider = "TelegramPay"
                user_sub.payment_attempt_count = 0
                user_sub.last_payment_attempt = None
            else:
                session.add(UserSubscription(
                    user_id=user.id,
                    plan_id=plan.id,
                    start_date=now,
                    end_date=end_date,
                    auto_renewal=False,
                    payment_provider="TelegramPay",
                    payment_attempt_count=0,
                    discount_percent=0,
                ))
            user.subscription_end = end_date
            if plan.is_trial:
                session.add(TrialUsageHistory(user_id=user.id, plan_id=plan.id, used_at=now))

            ref_notif = await grant_referral_payment_reward(
                session,
                bot,
                paying_user_id=user.id,
                amount=amount_rub,
                source_payment_key=charge_dedup_key,
                send_notification=False,
            )
            sub_config = await session.get(SubscriptionConfig, 1)
            notify_admins = bool(sub_config and sub_config.notifications_enabled)
            plan_name_disp = plan.name or f"Тариф #{plan.id}"
            await session.commit()

            if bot is not None:
                try:
                    await bot.send_message(
                        user.id,
                        f"✅ Доступ к образовательной программе по тарифу «{plan_name_disp}» успешно оформлен!\n"
                        f"Действует до: {format_msk(end_date, '%d.%m.%Y %H:%M')} МСК.",
                    )
                except Exception:
                    pass
                if ref_notif:
                    try:
                        await bot.send_message(ref_notif["referrer_id"], ref_notif["text"], parse_mode="HTML")
                    except Exception:
                        pass
                if notify_admins:
                    for admin_id in set(await get_all_admin_ids()):
                        try:
                            await bot.send_message(
                                admin_id,
                                f"🔔 Новый платеж (TelegramPay)!\n\n"
                                f"Пользователь: {user.id}\n"
                                f"Тариф программы: {plan_name_disp}\n"
                                f"Сумма: {amount_rub:.2f} руб.",
                            )
                        except Exception:
                            pass
            return "processed"

        # Unknown payload -> ALWAYS persist for reconciliation so paid money is never silently lost!
        rec_ev, _ = await record_reconciliation_event(
            session,
            provider="telegram_pay",
            issue_type="telegram_unknown_payload_review",
            event_dedup_key=f"tg:unknown:{tg_charge_id or prov_charge_id or payload}:{total_minor}",
            user_id=from_uid,
            provider_payment_id=tg_charge_id or prov_charge_id or None,
            amount=amount_rub,
            currency=currency or "RUB",
            details=f"Unknown successful_payment payload: {payload}",
            payload=raw_tg_payload,
        )
        await session.commit()
        await _notify_admins_telegram_reconciliation(
            bot,
            "Сверка Telegram Pay: неизвестный тип платежа",
            f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
            f"• Клиент ID: <code>{from_uid}</code>\n"
            f"• Сумма: <b>{amount_rub:.2f} {html.escape(currency or 'RUB')}</b>\n"
            "Откройте «Подписки и оплата → Сверка платежей» для проверки.",
        )
        await _notify_client_telegram_hold(
            bot,
            chat_id,
            from_uid,
            "⚠️ Мы получили твою оплату, но не смогли автоматически определить услугу. "
            "Информация уже передана администратору — мы проверим платёж и всё подключим.",
        )
        return "reconciliation"


async def process_telegram_payment_inbox_item(
    inbox_id: int,
    bot: Bot | None,
    *,
    session_maker=None,
    reply_message: Message | None = None,
    stale_seconds: int = 60,
) -> bool:
    """Atomically claim and process one durably persisted TelegramPaymentInbox event."""
    maker = session_maker or async_session_maker
    now = msk_now()
    stale_cutoff = now - timedelta(seconds=stale_seconds)

    async with maker() as session:
        claim = await session.execute(
            update(TelegramPaymentInbox)
            .where(
                TelegramPaymentInbox.id == inbox_id,
                or_(
                    TelegramPaymentInbox.status.in_(["received", "failed"]),
                    and_(
                        TelegramPaymentInbox.status == "processing",
                        or_(
                            TelegramPaymentInbox.claimed_at.is_(None),
                            TelegramPaymentInbox.claimed_at <= stale_cutoff,
                        ),
                    ),
                ),
            )
            .values(
                status="processing",
                attempt_count=func.coalesce(TelegramPaymentInbox.attempt_count, 0) + 1,
                claimed_at=now,
            )
        )
        await session.commit()
        if not claim.rowcount:
            return False
        row = await session.get(TelegramPaymentInbox, inbox_id)
        if row is None:
            return False
        inbox_data = {
            "invoice_payload": row.invoice_payload,
            "currency": row.currency,
            "total_amount": row.total_amount,
            "telegram_payment_charge_id": row.telegram_payment_charge_id or "",
            "provider_payment_charge_id": row.provider_payment_charge_id or "",
            "user_id": row.user_id,
            "chat_id": row.chat_id,
        }

    try:
        outcome = await _execute_telegram_payment_event(
            bot,
            invoice_payload=inbox_data["invoice_payload"],
            currency=inbox_data["currency"],
            total_minor=inbox_data["total_amount"],
            tg_charge_id=inbox_data["telegram_payment_charge_id"],
            prov_charge_id=inbox_data["provider_payment_charge_id"],
            from_uid=inbox_data["user_id"],
            chat_id=inbox_data["chat_id"],
            reply_message=reply_message,
            session_maker=maker,
        )
    except Exception as exc:
        escalated = False
        rec_ev_id = None
        attempts_now = 0
        try:
            async with maker() as err_session:
                cur_row = await err_session.get(TelegramPaymentInbox, inbox_id)
                attempts_now = int(getattr(cur_row, "attempt_count", 0) or 0) if cur_row else 0
                if cur_row is not None and attempts_now >= TELEGRAM_INBOX_MAX_ATTEMPTS:
                    escalated = True
                    payload_str = cur_row.invoice_payload or ""
                    amt_rub = round(int(cur_row.total_amount or 0) / 100.0, 2)
                    rec_ev, _ = await record_reconciliation_event(
                        err_session,
                        provider="telegram_pay",
                        issue_type="telegram_inbox_failed_review",
                        event_dedup_key=f"tg:inbox_failed:{cur_row.dedup_key}",
                        user_id=cur_row.user_id,
                        intent_token=payload_str[3:] if payload_str.startswith("pi_") else None,
                        provider_payment_id=cur_row.telegram_payment_charge_id or cur_row.provider_payment_charge_id,
                        amount=amt_rub,
                        currency=(cur_row.currency or "RUB").upper(),
                        details=(
                            f"Оплата Telegram Pay не обработалась после {attempts_now} попыток. "
                            f"Последняя ошибка: {str(exc)[:300]}"
                        ),
                        payload={
                            "invoice_payload": payload_str,
                            "currency": cur_row.currency,
                            "total_amount": cur_row.total_amount,
                            "telegram_payment_charge_id": cur_row.telegram_payment_charge_id,
                            "provider_payment_charge_id": cur_row.provider_payment_charge_id,
                        },
                    )
                    rec_ev_id = rec_ev.id if rec_ev else None
                    cur_row.status = "reconciliation"
                    cur_row.processed_at = msk_now()
                    cur_row.last_error = str(exc)[:500]
                    await err_session.commit()
                else:
                    await err_session.execute(
                        update(TelegramPaymentInbox)
                        .where(TelegramPaymentInbox.id == inbox_id)
                        .values(status="failed", last_error=str(exc)[:500])
                    )
                    await err_session.commit()
        except Exception:
            payments_logger.exception("Failed updating TelegramPaymentInbox #%s after processing error", inbox_id)

        if escalated:
            amt_rub = round(int(inbox_data["total_amount"] or 0) / 100.0, 2)
            payments_logger.critical(
                "TG_PAYMENT_INBOX_ESCALATED | inbox_id=%s | rec_id=%s | attempts=%s | user_id=%s | err=%s",
                inbox_id,
                rec_ev_id,
                attempts_now,
                inbox_data["user_id"],
                exc,
            )
            await _notify_admins_telegram_reconciliation(
                bot,
                "Оплата Telegram Pay передана в сверку после сбоев обработки",
                f"• Запись в сверке: #<code>{rec_ev_id or '-'}</code>\n"
                f"• Клиент ID: <code>{inbox_data['user_id'] or 'не определён'}</code>\n"
                f"• Сумма: <b>{amt_rub:.2f} {html.escape(inbox_data['currency'] or 'RUB')}</b>\n"
                f"• Попыток обработки: {attempts_now}\n\n"
                "Откройте «Подписки и оплата → Сверка платежей», чтобы выдать доступ клиенту.",
            )
            await _notify_client_telegram_hold(
                bot,
                inbox_data["chat_id"],
                inbox_data["user_id"],
                "⚠️ Мы получили твою оплату, но из-за временного технического сбоя не смогли сразу выдать доступ.\n"
                "Данные уже переданы администратору — мы проверим оплату и активируем доступ в ближайшее время.",
            )
            return True
        raise

    final_status = "reconciliation" if outcome == "reconciliation" else "processed"
    async with maker() as done_session:
        await done_session.execute(
            update(TelegramPaymentInbox)
            .where(TelegramPaymentInbox.id == inbox_id)
            .values(status=final_status, processed_at=msk_now(), last_error=None)
        )
        await done_session.commit()
    return True


@payment_events_router.message(F.successful_payment)
async def process_successful_payment(message: Message, bot: Bot):
    payment = message.successful_payment
    payload = (payment.invoice_payload or "").strip()
    from_uid = message.from_user.id if message.from_user else None
    chat_id = getattr(getattr(message, "chat", None), "id", None) or from_uid
    tg_charge_id = (getattr(payment, "telegram_payment_charge_id", None) or "").strip()
    prov_charge_id = (getattr(payment, "provider_payment_charge_id", None) or "").strip()
    currency = (payment.currency or "").upper()
    total_minor = int(getattr(payment, "total_amount", 0) or 0)

    inbox_id = await persist_telegram_payment_inbox(
        invoice_payload=payload,
        currency=currency,
        total_amount=total_minor,
        telegram_payment_charge_id=tg_charge_id or None,
        provider_payment_charge_id=prov_charge_id or None,
        user_id=from_uid,
        chat_id=chat_id,
        session_maker=async_session_maker,
    )
    await process_telegram_payment_inbox_item(
        inbox_id,
        bot,
        session_maker=async_session_maker,
        reply_message=message,
    )


async def admin_books_manager(event, page=0, state: FSMContext | None = None):
    if hasattr(event, "from_user") and not await is_admin_actor(event.from_user.id):
        if isinstance(event, CallbackQuery):
            await event.answer("⛔️ Доступ запрещён.", show_alert=True)
        elif isinstance(event, Message):
            await event.answer("⛔️ Доступ запрещён.")
        return
    await _clear_admin_navigation_state(state)

    if isinstance(event, CallbackQuery):
        data_parts = event.data.split("_")
        if len(data_parts) > 3 and data_parts[2].isdigit():
            page = int(data_parts[2])

    page_size = 10
    async with async_session_maker() as session:
        total = await session.scalar(select(func.count(Book.id))) or 0
    total_pages = max(1, math.ceil(total / page_size)) if total else 1
    page = max(0, min(page, total_pages - 1))

    async with async_session_maker() as session:
        books = await session.execute(
            select(Book).limit(page_size).offset(page * page_size).order_by(Book.id.desc())
        )
        books = books.scalars().all()

    builder = InlineKeyboardBuilder()

    for b in books:
        builder.row(InlineKeyboardButton(text=f"📖 {b.title}", callback_data=f"admin_book:{b.id}:{page}"))

    builder.row(*kb.standard_pagination_row(page, total_pages, lambda target: f"adm_books_pg_{target}"))
    builder.row(InlineKeyboardButton(text="📝 Описание и фото библиотеки", callback_data="edit_cont_extended:books_intro:admin_cat_books"))
    builder.row(InlineKeyboardButton(text="➕ Добавить книгу", callback_data="add_book_start"))
    builder.row(InlineKeyboardButton(text="⬅️ К категориям", callback_data="admin_content_list"))

    text = f"📚 <b>Управление книгами ({total} шт)</b>\nВыберите книгу для просмотра и редактирования."
    await send_smart_content(event, text, None, builder.as_markup())


def book_card_text(book: Book) -> str:
    description = html.escape(book.description or "Описание не заполнено.")
    safe_url = html.escape(book.url, quote=True)
    return (
        f"📖 <b>{html.escape(book.title)}</b>\n\n"
        f"<b>Описание:</b>\n{description}\n\n"
        f"<b>Ссылка:</b> {safe_url}"
    )


async def _book_card(callback: CallbackQuery, book_id: int, page: int = 0, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        book = await session.get(Book, book_id)
    if not book:
        await callback.answer("Книга уже удалена.", show_alert=True)
        await admin_books_manager(callback, page)
        return
    text = book_card_text(book)
    builder = InlineKeyboardBuilder()
    builder.button(text="✏️ Изменить название", callback_data=f"admin_book_edit_title:{book_id}:{page}")
    builder.button(text="✏️ Изменить описание", callback_data=f"admin_book_edit_description:{book_id}:{page}")
    builder.button(text="🔗 Изменить ссылку", callback_data=f"admin_book_edit_url:{book_id}:{page}")
    builder.button(text="🗑 Удалить книгу", callback_data=f"admin_book_delete:{book_id}:{page}")
    builder.button(text="⬅️ К списку книг", callback_data=f"adm_books_pg_{page}")
    builder.adjust(1)
    await send_smart_content(callback, text, None, builder.as_markup())
    if hasattr(callback, "answer"):
        await callback.answer()


@router.callback_query(F.data.startswith("admin_book:"))
async def admin_book_card(callback: CallbackQuery, state: FSMContext | None = None):
    try:
        _, book_id, page = callback.data.split(":")
        await _book_card(callback, int(book_id), int(page), state=state)
    except (ValueError, IndexError):
        await callback.answer("Книга не найдена.", show_alert=True)


async def _start_book_edit(callback: CallbackQuery, state: FSMContext, field: str):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        _, book_id, page = callback.data.split(":")
        book_id, page = int(book_id), int(page)
    except (ValueError, IndexError):
        await callback.answer("Книга не найдена.", show_alert=True)
        return
    async with async_session_maker() as session:
        book = await session.get(Book, book_id)
    if not book:
        await callback.answer("Книга уже удалена.", show_alert=True)
        return
    state_name = getattr(AdminStates, f"edit_book_{field}")
    await state.set_state(state_name)
    await state.update_data(book_id=book_id, book_page=page)
    prompts = {
        "title": f"Текущее название: {book.title}\n\nВведите новое название:",
        "description": "Введите новое описание. Отправьте точку «.» чтобы очистить описание:",
        "url": f"Текущая ссылка: {book.url}\n\nВведите новую ссылку (https://...):",
    }
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Отмена", callback_data=f"admin_book:{book_id}:{page}")
    await callback.message.answer(prompts[field], reply_markup=builder.as_markup())
    await callback.answer()


@router.callback_query(F.data.startswith("admin_book_edit_title:"))
async def admin_book_edit_title_start(callback: CallbackQuery, state: FSMContext):
    await _start_book_edit(callback, state, "title")


@router.callback_query(F.data.startswith("admin_book_edit_description:"))
async def admin_book_edit_description_start(callback: CallbackQuery, state: FSMContext):
    await _start_book_edit(callback, state, "description")


@router.callback_query(F.data.startswith("admin_book_edit_url:"))
async def admin_book_edit_url_start(callback: CallbackQuery, state: FSMContext):
    await _start_book_edit(callback, state, "url")


async def _save_book_field(message: Message, state: FSMContext, field: str, value: str):
    if not await is_admin_actor(message.from_user.id):
        await state.clear()
        await message.answer("⛔️ Доступ запрещён.")
        return
    data = await state.get_data()
    try:
        book_id, page = int(data["book_id"]), int(data.get("book_page", 0))
    except (TypeError, ValueError, KeyError):
        await state.clear()
        await message.answer("Книга не найдена.")
        return
    value = value.strip()
    if field == "title" and not value:
        await message.answer("Название не должно быть пустым.")
        return
    if field == "url":
        try:
            value = validate_menu_url(value)
        except ValueError as exc:
            await message.answer(f"❌ {exc}")
            return
    if field == "description" and value == ".":
        value = ""
    async with async_session_maker() as session:
        book = await session.get(Book, book_id)
        if not book:
            await state.clear()
            await message.answer("Книга уже удалена.")
            return
        setattr(book, field, value)
        if field in {"title", "url"}:
            await sync_book_menu_buttons(session)
        await session.commit()
    await state.clear()
    await message.answer("✅ Данные книги сохранены.")
    class FakeUpdate:
        def __init__(self, msg, data):
            self.message, self.data = msg, data
            self.from_user, self.bot, self.chat = msg.from_user, msg.bot, msg.chat
    await _book_card(FakeUpdate(message, f"admin_book:{book_id}:{page}"), book_id, page, state=state)


@router.message(AdminStates.edit_book_title, ~F.text.startswith('/'))
async def admin_book_edit_title_save(message: Message, state: FSMContext):
    await _save_book_field(message, state, "title", message.text or "")


@router.message(AdminStates.edit_book_description, ~F.text.startswith('/'))
async def admin_book_edit_description_save(message: Message, state: FSMContext):
    await _save_book_field(message, state, "description", message.text or "")


@router.message(AdminStates.edit_book_url, ~F.text.startswith('/'))
async def admin_book_edit_url_save(message: Message, state: FSMContext):
    await _save_book_field(message, state, "url", message.text or "")


@router.callback_query(F.data.startswith("admin_book_delete:"))
async def admin_book_delete_start(callback: CallbackQuery):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    try:
        _, book_id, page = callback.data.split(":")
        book_id, page = int(book_id), int(page)
    except (ValueError, IndexError):
        await callback.answer("Книга не найдена.", show_alert=True)
        return
    async with async_session_maker() as session:
        book = await session.get(Book, book_id)
    if not book:
        await callback.answer("Книга уже удалена.", show_alert=True)
        return
    await _ask_admin_confirmation(
        callback,
        f"Книга «{html.escape(book.title)}» будет удалена из библиотеки.",
        f"confirmed_del_book_{book_id}_{page}",
        f"admin_book:{book_id}:{page}",
    )


@router.callback_query(F.data.startswith("adm_books_pg_"))
async def admin_books_pagination(callback: CallbackQuery, state: FSMContext | None = None):
    page = int(callback.data.split("_")[-1])
    await admin_books_manager(callback, page, state=state)


@router.callback_query(F.data == "add_book_start")
async def add_book_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AdminStates.add_book_title)

    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Отмена", callback_data="admin_cat_books")

    msg = await callback.message.answer("Введите название книги:", reply_markup=builder.as_markup())
    await state.update_data(last_msg_id=msg.message_id)
    await callback.answer()


@router.message(AdminStates.add_book_title, ~F.text.startswith('/'))
async def save_book_title(message: Message, state: FSMContext):
    await clean_chat_after_input(message, state)
    title = (message.text or "").strip()
    if title.lower() in {"отмена", "назад", "/cancel"}:
        await state.clear()
        await admin_books_manager(message)
        return
    if not title:
        await message.answer(
            "Название книги не должно быть пустым. Введите его ещё раз.",
            reply_markup=kb.back_to_previous_menu("admin_cat_books"),
        )
        return
    await state.update_data(title=title)
    await state.set_state(AdminStates.add_book_description)

    msg = await message.answer(
        "Добавьте короткое описание книги или отправьте точку «.» чтобы пропустить.",
        reply_markup=kb.back_to_previous_menu("admin_cat_books"),
    )
    await state.update_data(last_msg_id=msg.message_id)


@router.message(AdminStates.add_book_description, ~F.text.startswith('/'))
async def save_book_description(message: Message, state: FSMContext):
    await clean_chat_after_input(message, state)
    value = (message.text or "").strip()
    if value.lower() in {"отмена", "назад", "/cancel"}:
        await state.clear()
        await admin_books_manager(message)
        return
    await state.update_data(description="" if value == "." else value)
    await state.set_state(AdminStates.add_book_url)
    msg = await message.answer(
        "Теперь отправьте ссылку на книгу, например https://example.com.",
        reply_markup=kb.back_to_previous_menu("admin_cat_books"),
    )
    await state.update_data(last_msg_id=msg.message_id)


@router.message(AdminStates.add_book_url, ~F.text.startswith('/'))
async def save_book_url(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    url = message.text.strip()
    data = await state.get_data()
    if url.lower() in {"отмена", "назад", "/cancel"}:
        await state.clear()
        await admin_books_manager(message)
        return
    try:
        url = validate_menu_url(url)
    except ValueError as exc:
        await message.answer(
            f"❌ {exc}",
            reply_markup=kb.back_to_previous_menu("admin_cat_books"),
        )
        return
    title = data['title']
    description = data.get("description") or None


    async with async_session_maker() as session:
        session.add(Book(title=title, description=description, url=url))
        await session.commit()
    async with async_session_maker() as session:
        await sync_book_menu_buttons(session)
        await session.commit()

    asyncio.create_task(send_temp_notification(bot, message.chat.id, "✅ Книга добавлена!"))
    await state.clear()

    class FakeUpdate:
        def __init__(self, msg, data):
            self.message = msg
            self.data = data
            self.from_user = msg.from_user
            self.bot = msg.bot
            self.chat = msg.chat

    fake_cb = FakeUpdate(message, "admin_cat_books")
    await admin_books_manager(fake_cb)


async def _execute_book_delete(callback: CallbackQuery, state: FSMContext | None, bid: int, page: int):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await _clear_admin_navigation_state(state)

    async with async_session_maker() as session:
        b = await session.get(Book, bid)
        if b:
            menu_button = await session.scalar(select(MenuButton).where(
                MenuButton.section_key == "books",
                MenuButton.source_type == "book",
                MenuButton.source_id == bid,
            ))
            if menu_button:
                menu_button.enabled = False
            await session.delete(b)
            await session.commit()

    await callback.answer("Книга удалена")
    await admin_books_manager(callback, page)


@router.callback_query(F.data.startswith("del_book_"))
async def delete_book(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    parts = callback.data.split("_")
    try:
        bid, page = int(parts[2]), int(parts[3])
    except (IndexError, ValueError):
        await callback.answer("Книга не найдена.", show_alert=True)
        return
    async with async_session_maker() as session:
        book = await session.get(Book, bid)
    if not book:
        await callback.answer("Книга уже удалена.", show_alert=True)
        return
    await _ask_admin_confirmation(
        callback,
        f"Книга «{html.escape(book.title)}» будет удалена из библиотеки.",
        f"confirmed_del_book_{bid}_{page}",
        "admin_cat_books",
    )


@router.callback_query(F.data.startswith("confirmed_del_book_"))
async def confirmed_delete_book(callback: CallbackQuery, state: FSMContext | None = None):
    parts = callback.data.split("_")
    try:
        bid, page = int(parts[3]), int(parts[4])
    except (IndexError, ValueError):
        await callback.answer("Книга не найдена.", show_alert=True)
        return
    await _execute_book_delete(callback, state, bid, page)


@router.callback_query(F.data.startswith("confirm_del_book_"))
async def confirm_delete_book(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    parts = callback.data.split("_")
    try:
        bid = int(parts[3])
        page = int(parts[4])
    except (IndexError, ValueError):
        await callback.answer("Книга не найдена.", show_alert=True)
        return
    async with async_session_maker() as session:
        book = await session.get(Book, bid)
    if not book:
        await callback.answer("Книга уже удалена.", show_alert=True)
        return
    await _ask_admin_confirmation(
        callback,
        f"Книга «{html.escape(book.title)}» будет удалена из библиотеки.",
        f"confirmed_del_book_{bid}_{page}",
        "admin_cat_books",
    )


@router.callback_query(F.data == "admin_manage_plans")
@router.callback_query(F.data.startswith("admin_manage_plans_"))
async def admin_manage_plans(event, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    if isinstance(event, CallbackQuery) and event.data.startswith("admin_manage_plans_"):
        page = int(event.data.split("_")[-1])
    else:
        page = 0
    await send_smart_content(event, "📈 <b>Управление тарифными планами</b>\nНажмите на тариф для управления.", None, await kb.admin_plans_keyboard(page))


@router.callback_query(F.data == "adm_add_plan_start")
async def admin_add_plan_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AdminStates.plan_name)

    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Отмена", callback_data="admin_manage_plans")

    msg = await callback.message.answer("Введите название для нового тарифа (например, «Базовый месяц»):",
                                        reply_markup=builder.as_markup(), parse_mode='HTML')
    await state.update_data(last_msg_id=msg.message_id)
    await callback.answer()


@router.message(AdminStates.plan_name, ~F.text.startswith('/'))
async def save_plan_name(message: Message, state: FSMContext):
    await clean_chat_after_input(message, state)
    p_name = (message.text or "").strip()
    if not p_name:
        await message.answer("❌ Название тарифа не может быть пустым. Введите название:")
        return
    await state.update_data(p_name=p_name)

    await state.set_state(AdminStates.plan_price)
    msg = await message.answer(
        "Отлично. Теперь введите стоимость тарифа в рублях (например, 990.50):",
        reply_markup=kb.back_to_previous_menu("admin_manage_plans"),
    )
    await state.update_data(last_msg_id=msg.message_id)


@router.message(AdminStates.plan_price, ~F.text.startswith('/'))
async def save_plan_price(message: Message, state: FSMContext):
    await clean_chat_after_input(message, state)
    try:
        price = float(message.text.replace(',', '.'))
        if price < 0:
            raise ValueError
        await state.update_data(p_price=price)

        await state.set_state(AdminStates.plan_days)
        msg = await message.answer(
            "Отлично. Теперь введите длительность тарифа в формате `число дни` или `число месяцы`.\n"
            "Примеры: `30 дни`, `1 месяц`",
            parse_mode='Markdown',
            reply_markup=kb.back_to_previous_menu("admin_manage_plans"),
        )
        await state.update_data(last_msg_id=msg.message_id)
    except:
        await message.answer("❌ Ошибка: Введите корректное число для цены.")


@router.message(AdminStates.plan_days, ~F.text.startswith('/'))
async def save_plan_days(message: Message, state: FSMContext):
    await clean_chat_after_input(message, state)
    try:
        raw = message.text.strip().lower().replace("ё", "е")
        parts = raw.split()
        duration_value = int(parts[0])
        if duration_value < 1:
            raise ValueError
        duration_unit = 'months' if len(parts) > 1 and parts[1].startswith('мес') else 'days'
        await state.update_data(p_days=duration_value, p_duration_unit=duration_unit)

        await state.set_state(AdminStates.plan_desc)
        msg = await message.answer(
            "Отлично. Теперь введите краткое описание тарифа:",
            reply_markup=kb.back_to_previous_menu("admin_manage_plans"),
        )
        await state.update_data(last_msg_id=msg.message_id)
    except:
        await message.answer("❌ Ошибка: Введите корректную длительность в формате `30 дни` или `1 месяц`.", parse_mode='Markdown')


@router.message(AdminStates.plan_desc, ~F.text.startswith('/'))
async def save_plan_desc(message: Message, state: FSMContext, bot: Bot):
    await clean_chat_after_input(message, state)
    data = await state.get_data()

    name = data['p_name']
    price_value = data['p_price']
    duration_value = data['p_days']
    duration_unit = data.get('p_duration_unit', 'days')
    desc = message.text.strip()
    if not desc:
        await message.answer("Описание не может быть пустым. Попробуйте ещё раз:")
        return

    async with async_session_maker() as session:
        new_plan = SubscriptionPlan(
            name=name,
            price=price_value,
            duration_value=duration_value,
            duration_unit=duration_unit,
            description=desc,
            is_active=True
        )
        session.add(new_plan)
        await session.commit()

    asyncio.create_task(send_temp_notification(bot, message.chat.id, f"✅ Новый тариф «{name}» создан! Теперь можно настроить его."))
    await state.clear()

    class FakeUpdate:
        def __init__(self, msg):
            self.message = msg
            self.from_user = msg.from_user
            self.bot = msg.bot
            self.chat = msg.chat

    await admin_manage_plans(FakeUpdate(message))


@router.callback_query(F.data.startswith("adm_edit_plan_"))
async def admin_edit_plan_menu(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    pid = int(callback.data.split("_")[-1])
    await _show_admin_edit_plan_menu(callback.bot, callback.message.chat.id, callback.message.message_id, pid)
    await callback.answer()


@router.callback_query(F.data.startswith("adm_toggle_plan_"))
async def admin_toggle_plan(callback: CallbackQuery):
    pid = int(callback.data.split("_")[-1])

    async with async_session_maker() as session:
        plan = await session.get(SubscriptionPlan, pid)
        if plan:
            plan.is_active = not plan.is_active
            await session.commit()
    await _show_admin_edit_plan_menu(callback.bot, callback.message.chat.id, callback.message.message_id, pid)
    await callback.answer()


async def _check_plan_deletable(session, plan_id: int) -> tuple[bool, str | None]:
    sub_count = await session.scalar(select(func.count(UserSubscription.id)).where(UserSubscription.plan_id == plan_id)) or 0
    if sub_count:
        return False, "На тарифе есть подписчики — удалить нельзя. Вместо удаления деактивируйте тариф."
    intent_count = await session.scalar(select(func.count(PaymentIntent.id)).where(PaymentIntent.plan_id == plan_id)) or 0
    if intent_count:
        return False, "По тарифу есть заказы/история оплат — удалить нельзя. Вместо удаления деактивируйте тариф."
    pmt_count = await session.scalar(select(func.count(ProdamusPayment.id)).where(ProdamusPayment.plan_id == plan_id)) or 0
    if pmt_count:
        return False, "По тарифу есть платежи Prodamus — удалить нельзя. Вместо удаления деактивируйте тариф."
    grant_count = await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.plan_id == plan_id)) or 0
    if grant_count:
        return False, "По тарифу есть выданные периоды подписки — удалить нельзя. Вместо удаления деактивируйте тариф."
    open_rec_count = await session.scalar(
        select(func.count(PaymentReconciliationEvent.id)).where(
            PaymentReconciliationEvent.plan_id == plan_id,
            PaymentReconciliationEvent.status == "open",
        )
    ) or 0
    if open_rec_count:
        return False, "По тарифу есть открытые события в сверке платежей — сначала разберите их или деактивируйте тариф."
    upgrade_refs = await session.scalar(
        select(func.count(SubscriptionPlan.id)).where(SubscriptionPlan.upgrades_to_plan_id == plan_id)
    ) or 0
    if upgrade_refs:
        return False, "На этот тариф ссылается пробный тариф (автопереход). Сначала уберите связь."
    return True, None


async def _execute_legacy_plan_delete(callback: CallbackQuery, pid: int):
    async with async_session_maker() as session:
        can_del, reason = await _check_plan_deletable(session, pid)
        if not can_del:
            await callback.answer(reason or "Тариф нельзя удалить.", show_alert=True)
            return
        plan = await session.get(SubscriptionPlan, pid)
        if plan:
            await session.delete(plan)
            await session.commit()

    await callback.answer("Тариф удален")
    await admin_manage_plans(callback)


@router.callback_query(F.data.startswith("adm_del_plan_"))
async def admin_delete_plan(callback: CallbackQuery):
    try:
        pid = int(callback.data.split("_")[-1])
    except (ValueError, IndexError):
        await callback.answer("Тариф не найден.", show_alert=True)
        return
    if isinstance(callback, CallbackQuery):
        async with async_session_maker() as session:
            plan = await session.get(SubscriptionPlan, pid)
        if not plan:
            await callback.answer("Тариф уже удалён.", show_alert=True)
            return
        await _ask_admin_confirmation(
            callback,
            f"Тариф «{html.escape(plan.name)}» будет удалён. Действие нельзя отменить.",
            f"confirmed_adm_del_plan_{pid}",
            f"adm_edit_plan_{pid}",
        )
        return
    await _execute_legacy_plan_delete(callback, pid)


@router.callback_query(F.data.startswith("confirmed_adm_del_plan_"))
async def confirmed_admin_delete_plan(callback: CallbackQuery):
    try:
        pid = int(callback.data.removeprefix("confirmed_adm_del_plan_"))
    except ValueError:
        await callback.answer("Тариф не найден.", show_alert=True)
        return
    await _execute_legacy_plan_delete(callback, pid)


@router.callback_query(F.data == "admin_subscriptions")
async def admin_subscriptions_menu(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.PAYMENTS, state=state):
        return
    await _clear_admin_navigation_state(state)
    await callback.message.edit_text(
        "💳 <b>Подписки и оплата</b>\n\n"
        "Управляйте тарифами, подписчиками, промокодами, статистикой, платежами и реферальной программой.",
        reply_markup=kb.admin_payment_keyboard(),
        parse_mode="HTML",
    )
    await callback.answer()


@router.callback_query(F.data == "admin_prodamus_settings")
async def admin_prodamus_settings(event: CallbackQuery | Message, state: FSMContext | None = None):
    if not await require_permission(event, AdminPermission.PAYMENTS, state=state):
        return
    return_callback = _ADMIN_PAYMENT_MAIN_CALLBACK
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(
            admin_prodamus_return=return_callback,
        )
    async with async_session_maker() as session:
        config = await _ensure_subscription_config(session)
        await session.commit()
    text = (
        "⚙️ <b>Настройки оплаты</b>\n\n"
        "Технические параметры оплаты, провайдеры, стоимость сообщений и уведомления."
    )
    markup = kb.admin_prodamus_settings_keyboard(config, return_callback)
    if isinstance(event, CallbackQuery) or hasattr(event, "data"):
        await event.message.edit_text(
            text,
            reply_markup=markup,
            parse_mode="HTML",
        )
        await event.answer()
    else:
        await send_smart_content(event, text, None, markup)


def _resolve_sub_notifs_source(
    event,
    from_reminders: bool | None = None,
    source: str | None = None,
) -> str:
    if source in {"payments", "automation", "legacy_reminders"}:
        return source
    if from_reminders is not None:
        return "automation" if from_reminders else "payments"
    data = getattr(event, "data", "") or ""
    if data == "admin_sub_notifs_auto":
        return "automation"
    if data == "admin_sub_notifs_rem":
        return "legacy_reminders"
    return "payments"


@router.callback_query(F.data.in_({"admin_sub_notifs", "admin_sub_notifs_auto", "admin_sub_notifs_rem"}))
async def admin_sub_notifs(
    event,
    state: FSMContext | None = None,
    from_reminders: bool | None = None,
    source: str | None = None,
    answer_callback: bool = True,
):
    resolved_source = _resolve_sub_notifs_source(event, from_reminders=from_reminders, source=source)
    source_meta = {
        "payments": (AdminPermission.PAYMENTS, "admin_sub_notifs", "admin_prodamus_settings"),
        "automation": (AdminPermission.SYSTEM, "admin_sub_notifs_auto", "admin_section_automation"),
        "legacy_reminders": (AdminPermission.SYSTEM, "admin_sub_notifs_rem", "admin_section_automation"),
    }
    required_perm, self_callback, back_callback = source_meta[resolved_source]
    if not await require_permission(event, required_perm, state=state):
        return
    await _clear_admin_navigation_state(state)

    async with async_session_maker() as session:
        config = await _ensure_subscription_config(session)
        await session.commit()
        notif_enabled = bool(config.notifications_enabled)

    notif_status = "✅ Включены" if notif_enabled else "❌ Выключены"
    builder = InlineKeyboardBuilder()
    for key, label in SUBSCRIPTION_NOTIFICATION_ITEMS:
        builder.button(text=label, callback_data=f"edit_cont_sub:{key}:{self_callback}")
    builder.button(
        text=f"📣 Оповещения админам (оплаты и истечения): {notif_status}",
        callback_data=f"admin_toggle_sub_notifs__{self_callback}",
    )
    builder.button(text="⬅️ Назад", callback_data=back_callback)
    builder.adjust(1)

    text = (
        "💳 <b>Уведомления о подписке и оплате</b>\n\n"
        "Автоматические сообщения пользователям о пробном периоде, автопродлении, окончании подписки и низком балансе.\n"
        f"• <b>Оповещения админам (оплаты, промокоды и истечения подписок):</b> {notif_status}\n\n"
        "Выберите шаблон, чтобы увидеть текущий текст, переменные, пример сообщения и изменить его. "
        "Изменения применяются сразу и синхронизируются со всеми разделами админки."
    )
    await send_smart_content(event, text, None, builder.as_markup())
    if answer_callback and isinstance(event, CallbackQuery):
        await event.answer()


@router.callback_query(F.data.startswith("admin_prodamus_keys"))
async def admin_prodamus_keys(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        config = await _ensure_subscription_config(session)
    back_callback = "admin_payment_settings"
    if callback.data.endswith("_from_settings"):
        back_callback = "admin_prodamus_settings"

    def _preview(value: str | None, limit: int = 120) -> str:
        if not value:
            return "не задан"
        compact = " ".join(value.split())
        return compact if len(compact) <= limit else f"{compact[:limit - 1]}…"

    text = (
        "<b>Текущие ключи Prodamus</b>\n\n"
        f"URL формы: <code>{html.escape(config.prodamus_url or 'не задан')}</code>\n"
        f"Секретный ключ: <code>{html.escape(mask_secret(config.prodamus_secret_key))}</code>\n"
        f"Контент / доступы для чека: <code>{html.escape(_preview(config.prodamus_paid_content))}</code>\n"
        f"Telegram Pay Token (не обязателен для Prodamus): <code>{html.escape(mask_secret(config.telegram_pay_token))}</code>\n\n"
        "ℹ️ <i>URL вебхука Prodamus: <code>https://ваш_домен/webhooks/prodamus</code> (HTTP POST с подписью <code>Sign</code>).</i>"
    )
    await callback.message.edit_text(
        text,
        reply_markup=kb.admin_prodamus_keys_keyboard(back_callback),
        parse_mode="HTML"
    )
    await callback.answer()


@router.callback_query(F.data.startswith("admin_toggle_sub_notifs"))
async def admin_toggle_sub_notifs(callback: CallbackQuery, state: FSMContext | None = None):
    raw_source = callback.data.split("__", 1)[1] if "__" in (callback.data or "") else ""
    if raw_source in {"admin_sub_notifs", "admin_sub_notifs_auto", "admin_sub_notifs_rem"}:
        source_map = {
            "admin_sub_notifs": ("payments", AdminPermission.PAYMENTS),
            "admin_sub_notifs_auto": ("automation", AdminPermission.SYSTEM),
            "admin_sub_notifs_rem": ("legacy_reminders", AdminPermission.SYSTEM),
        }
        source, required_perm = source_map[raw_source]
        if not await require_permission(callback, required_perm, state=state):
            return
        await _clear_admin_navigation_state(state)
        async with async_session_maker() as session:
            config = await _ensure_subscription_config(session)
            config.notifications_enabled = not config.notifications_enabled
            new_state = config.notifications_enabled
            await session.commit()
        await callback.answer("✅ Оповещения включены" if new_state else "❌ Оповещения выключены")
        await admin_sub_notifs(callback, state=state, source=source, answer_callback=False)
        return

    current_screen = _admin_payment_action_source(callback.data, _ADMIN_PAYMENT_SETTINGS_CALLBACK)
    parent_callback = _admin_payment_settings_parent(current_screen)
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(
            admin_prodamus_return=current_screen,
        )
    async with async_session_maker() as session:
        config = await _ensure_subscription_config(session)
        config.notifications_enabled = not config.notifications_enabled
        await session.commit()
        reply_markup = kb.admin_prodamus_settings_keyboard(config, parent_callback)
    await callback.message.edit_reply_markup(reply_markup=reply_markup)
    await callback.answer("Настройка обновлена")


@router.callback_query(F.data.startswith("admin_toggle_subscriptions"))
async def admin_toggle_subscriptions(callback: CallbackQuery, state: FSMContext | None = None):
    current_screen = _admin_payment_action_source(callback.data, _ADMIN_PAYMENT_SETTINGS_CALLBACK)
    parent_callback = _admin_payment_settings_parent(current_screen)
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(
            admin_prodamus_return=current_screen,
        )
    async with async_session_maker() as session:
        config = await _ensure_subscription_config(session)
        config.subscriptions_enabled = not config.subscriptions_enabled
        await session.commit()
        reply_markup = kb.admin_prodamus_settings_keyboard(config, parent_callback)
    await callback.message.edit_reply_markup(reply_markup=reply_markup)
    await callback.answer("Настройка обновлена")


@router.callback_query(F.data.startswith("admin_payment_stats"))
async def admin_payment_stats(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.PAYMENTS, state=state):
        return
    state_back_callback = None
    if state is not None:
        state_back_callback = (await state.get_data()).get("admin_payment_stats_return")
    back_callback = _normalize_admin_payment_return(state_back_callback)
    if ":" in callback.data:
        back_callback = _normalize_admin_payment_return(callback.data.split(":", 1)[1], back_callback)
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        now = msk_now()

        total_users = (await session.execute(select(func.count(User.id)))).scalar() or 0

        active_subs = (
            await session.execute(
                select(UserSubscription)
                .where(UserSubscription.end_date > now)
                .options(selectinload(UserSubscription.plan))
            )
        ).scalars().all()

        non_paid_providers = {"Admin", "Trial Promo", "Trial Welcome", "Referral Bonus"}
        active_paid_count = 0
        active_trials_count = 0
        current_mrr = 0.0
        for sub in active_subs:
            plan = sub.plan
            if sub.plan_id is None or (plan is not None and bool(plan.is_trial)):
                active_trials_count += 1
            else:
                active_paid_count += 1
                if plan is not None and (sub.payment_provider or "") not in non_paid_providers:
                    dur_val = max(1, int(plan.duration_value or 1))
                    if (plan.duration_unit or "days") == "months":
                        current_mrr += float(plan.price or 0.0) / dur_val
                    else:
                        current_mrr += float(plan.price or 0.0) * 30.0 / dur_val
        current_mrr = round(current_mrr, 2)

        expired_count = (
            await session.execute(
                select(func.count(UserSubscription.id)).where(UserSubscription.end_date <= now)
            )
        ).scalar() or 0

        rev_stats = await compute_payment_revenue_stats(session)
        total_prodamus_revenue = rev_stats["prodamus_rub"]
        total_telegram_sub_revenue = rev_stats["telegram_sub_rub"]
        total_telegram_token_revenue = rev_stats["telegram_token_rub"]
        total_landing_revenue = rev_stats["landing_rub"]
        landing_other_currencies = rev_stats.get("landing_other_currencies") or {}
        total_subscription_revenue = rev_stats["subscription_rub"]
        total_revenue = rev_stats["total_rub"]
        unclassified_legacy_count = rev_stats["unclassified_legacy_count"]
        partial_refunds_count = rev_stats.get("partial_refunds_count", 0)
        partial_refunds_rub = rev_stats.get("partial_refunds_rub", 0.0)

        open_reconciliation_count = await count_open_reconciliation_events(session)

        plan_breakdown = (
            await session.execute(
                select(
                    SubscriptionPlan.name,
                    func.count(UserSubscription.id),
                )
                .join(UserSubscription)
                .where(UserSubscription.end_date > now)
                .group_by(SubscriptionPlan.name)
                .order_by(func.count(UserSubscription.id).desc(), SubscriptionPlan.name.asc())
            )
        ).all()

    other_curr_note = ""
    if landing_other_currencies:
        parts_curr = [f"{val:,.2f} {html.escape(curr)}" for curr, val in sorted(landing_other_currencies.items())]
        other_curr_note = f" (+ {', '.join(parts_curr)})"
    partial_refund_note = (
        f"• ↩️ Частичные возвраты на проверке: {partial_refunds_count} шт. ({partial_refunds_rub:,.2f} руб.)\n"
        if partial_refunds_count > 0
        else ""
    )
    legacy_note = (
        f"• 🗂 Неразобранные исторические платежи: {unclassified_legacy_count} (см. сверку)\n"
        if unclassified_legacy_count > 0
        else ""
    )
    text = (
        "<b>📊 Расширенная статистика</b>\n\n"
        f"👥 <b>Пользователи:</b>\n"
        f"• Всего в базе: {total_users}\n"
        f"• Активные платные: {active_paid_count}\n"
        f"• На пробном периоде / бонусе: {active_trials_count}\n"
        f"• Истекшие подписки: {expired_count}\n\n"
        f"💰 <b>Финансы:</b>\n"
        f"• Ожидаемый ежемесячный доход от активных подписок (MRR): {current_mrr:,.2f} руб.\n"
        f"• Доход подписок через Prodamus: {float(total_prodamus_revenue):,.2f} руб.\n"
        f"• Доход подписок через Telegram Pay: {float(total_telegram_sub_revenue):,.2f} руб.\n"
        f"• Доход от пополнения токенов (Telegram Pay): {float(total_telegram_token_revenue):,.2f} руб.\n"
        f"• Доход с лендинга / покупок: {float(total_landing_revenue):,.2f} руб.{other_curr_note}\n"
        f"• Общий доход (RUB): {total_revenue:,.2f} руб.\n"
        f"• Доход только по подпискам: {total_subscription_revenue:,.2f} руб.\n"
        f"{partial_refund_note}"
        f"{legacy_note}"
        f"• ⚠️ Требуют сверки: {open_reconciliation_count}\n\n"
        f"📉 <b>Популярность тарифов (Активные):</b>\n"
    )

    if plan_breakdown:
        for name, count in plan_breakdown:
            text += f"• {html.escape(name)}: {count} шт.\n"
    else:
        text += "• Нет активных тарифов\n"

    stats_kb = InlineKeyboardBuilder()
    rec_label = (
        f"⚠️ Сверка платежей ({open_reconciliation_count})"
        if open_reconciliation_count > 0
        else "🔍 Сверка платежей (0)"
    )
    stats_kb.row(InlineKeyboardButton(text=rec_label, callback_data="admin_preconcile_0:stats"))
    stats_kb.row(InlineKeyboardButton(text="⬅️ Назад", callback_data=back_callback))

    await callback.message.edit_text(
        text,
        reply_markup=stats_kb.as_markup(),
        parse_mode="HTML",
    )
    await callback.answer()


@router.callback_query(F.data.startswith("admin_set_welcome_bonus"))
async def admin_set_welcome_bonus(callback: CallbackQuery, state: FSMContext):
    return_callback = _admin_payment_action_source(callback.data, _ADMIN_PAYMENT_SETTINGS_CALLBACK)
    await state.clear()
    await state.update_data(admin_prodamus_return=return_callback)
    await state.set_state(AdminStates.set_welcome_bonus_days)
    await state.update_data(
        last_msg_id=callback.message.message_id,
        admin_prodamus_return=return_callback,
    )
    await callback.message.edit_text(
        "Введите количество приветственных бонусных дней:",
        reply_markup=kb.back_to_previous_menu(return_callback),
    )
    await callback.answer()


@router.message(AdminStates.set_welcome_bonus_days, F.text)
async def process_welcome_bonus_days(message: Message, state: FSMContext, bot: Bot):
    data = await state.get_data()
    message_id_to_edit = data.get("last_msg_id")
    current_screen = data.get("admin_prodamus_return", _ADMIN_PAYMENT_MAIN_CALLBACK)
    parent_callback = _admin_payment_settings_parent(current_screen)
    try:
        days = int(message.text.strip())
        if days < 0:
            raise ValueError
    except ValueError:
        await message.answer("Введите неотрицательное целое число (0 или больше).")
        return

    async with async_session_maker() as session:
        config = await _ensure_subscription_config(session)
        config.welcome_bonus_days = days
        await session.commit()

    await state.clear()
    await message.delete()
    if message_id_to_edit:
        await bot.edit_message_text(
            "⚙️ <b>Настройки оплаты</b>",
            chat_id=message.chat.id,
            message_id=message_id_to_edit,
            reply_markup=kb.admin_prodamus_settings_keyboard(config, parent_callback),
            parse_mode="HTML",
        )


@router.callback_query(
    F.data.startswith("set_prodamus_key_url")
    | F.data.startswith("set_prodamus_key_secret")
    | F.data.startswith("set_prodamus_key_paid_content")
    | F.data.startswith("set_prodamus_key_tg_token")
)
async def set_prodamus_key_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    key_map = {
        "set_prodamus_key_url": ("prodamus_url", "URL формы Prodamus"),
        "set_prodamus_key_secret": ("prodamus_secret_key", "секретный ключ Prodamus"),
        "set_prodamus_key_paid_content": ("prodamus_paid_content", "контент / доступы для чека Prodamus"),
        "set_prodamus_key_tg_token": ("telegram_pay_token", "Telegram Pay Token (не обязателен для Prodamus)"),
    }
    raw_key, back_callback = (callback.data.split("__", 1) + ["admin_payment_settings"])[:2]
    key_to_edit, key_name = key_map[raw_key]
    await state.set_state(AdminStates.set_single_payment_key)
    await state.update_data(
        key_to_edit=key_to_edit,
        key_source=back_callback,
        message_id_to_edit=callback.message.message_id
    )
    await callback.message.edit_text(
        f"Введите новое значение для <b>{key_name}</b>:",
        reply_markup=kb.back_to_previous_menu(f"admin_prodamus_keys_from_{'settings' if back_callback == 'admin_prodamus_settings' else 'root'}"),
        parse_mode="HTML"
    )
    await callback.answer()


@router.message(AdminStates.set_single_payment_key, F.text)
async def process_single_payment_key(message: Message, state: FSMContext, bot: Bot):
    data = await state.get_data()
    key_to_edit = data["key_to_edit"]
    key_source = data.get("key_source", "admin_payment_settings")
    message_id_to_edit = data["message_id_to_edit"]

    async with async_session_maker() as session:
        config = await _ensure_subscription_config(session)
        setattr(config, key_to_edit, message.text.strip())
        await session.commit()

    await state.clear()
    await message.delete()
    def _preview(value: str | None, limit: int = 120) -> str:
        if not value:
            return "не задан"
        compact = " ".join(value.split())
        return compact if len(compact) <= limit else f"{compact[:limit - 1]}…"

    text = (
        "<b>Текущие ключи Prodamus</b>\n\n"
        f"URL формы: <code>{html.escape(config.prodamus_url or 'не задан')}</code>\n"
        f"Секретный ключ: <code>{html.escape(mask_secret(config.prodamus_secret_key))}</code>\n"
        f"Контент / доступы для чека: <code>{html.escape(_preview(config.prodamus_paid_content))}</code>\n"
        f"Telegram Pay Token (не обязателен для Prodamus): <code>{html.escape(mask_secret(config.telegram_pay_token))}</code>\n\n"
        "ℹ️ <i>URL вебхука Prodamus: <code>https://ваш_домен/webhooks/prodamus</code> (HTTP POST с подписью <code>Sign</code>).</i>"
    )
    await bot.edit_message_text(
        text,
        chat_id=message.chat.id,
        message_id=message_id_to_edit,
        reply_markup=kb.admin_prodamus_keys_keyboard(key_source),
        parse_mode="HTML"
    )


@router.callback_query(F.data.startswith("toggle_plan_activity_"))
async def toggle_plan_activity(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    plan_id = int(callback.data.split("_")[-1])
    async with async_session_maker() as session:
        plan = await session.get(SubscriptionPlan, plan_id)
        if plan:
            plan.is_active = not plan.is_active
            await session.commit()
    await _show_admin_edit_plan_menu(callback.bot, callback.message.chat.id, callback.message.message_id, plan_id)
    await callback.answer()


@router.callback_query(F.data.startswith("toggle_plan_admin_only_"))
async def toggle_plan_admin_only(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    plan_id = int(callback.data.split("_")[-1])
    async with async_session_maker() as session:
        plan = await session.get(SubscriptionPlan, plan_id)
        if plan:
            plan.admin_only = not plan.admin_only
            await session.commit()
    await _show_admin_edit_plan_menu(callback.bot, callback.message.chat.id, callback.message.message_id, plan_id)
    await callback.answer()


@router.callback_query(F.data.startswith("toggle_plan_allow_auto_renewal_"))
async def toggle_plan_allow_auto_renewal(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    plan_id = int(callback.data.split("_")[-1])
    async with async_session_maker() as session:
        plan = await session.get(SubscriptionPlan, plan_id)
        if plan:
            plan.allow_auto_renewal = not plan.allow_auto_renewal
            await session.commit()
    await _show_admin_edit_plan_menu(callback.bot, callback.message.chat.id, callback.message.message_id, plan_id)
    await callback.answer()


@router.callback_query(F.data.startswith("toggle_plan_is_trial_"))
async def toggle_plan_is_trial(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    plan_id = int(callback.data.split("_")[-1])
    async with async_session_maker() as session:
        plan = await session.get(SubscriptionPlan, plan_id)
        if plan:
            plan.is_trial = not plan.is_trial
            if not plan.is_trial:
                plan.upgrades_to_plan_id = None
            await session.commit()
    await _show_admin_edit_plan_menu(callback.bot, callback.message.chat.id, callback.message.message_id, plan_id)
    await callback.answer()


@router.callback_query(F.data.startswith("set_plan_upgrade_target_"))
async def set_plan_upgrade_target_start(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    plan_id = int(callback.data.split("_")[-1])
    await callback.message.edit_text("Выберите тариф для автоперехода после пробного периода:", reply_markup=await kb.admin_select_upgrade_plan_keyboard(plan_id))
    await callback.answer()


@router.callback_query(F.data.startswith("set_upgrade_plan_"))
async def set_upgrade_plan(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    parts = callback.data.split("_")
    current_plan_id = int(parts[3])
    target_raw = parts[4]
    async with async_session_maker() as session:
        plan = await session.get(SubscriptionPlan, current_plan_id)
        if plan:
            plan.upgrades_to_plan_id = None if target_raw == "none" else int(target_raw)
            await session.commit()
    await _show_admin_edit_plan_menu(callback.bot, callback.message.chat.id, callback.message.message_id, current_plan_id)
    await callback.answer()


@router.callback_query(F.data.startswith("edit_plan_field_"))
async def edit_plan_field_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    parts = callback.data.split("_")
    plan_id = int(parts[-1])
    field_to_edit = "_".join(parts[3:-1])
    field_map = {
        "name": "название",
        "description": "описание",
        "price": "цену (в рублях)",
        "duration_value": "длительность (число)",
        "duration_unit": "единицу длительности",
        "trial_cooldown_days": "повторный пробный период (в днях, 0 = нельзя повторно)",
        "prodamus_subscription_id": "код подписки в Prodamus",
        "prodamus_autopayments_limit": "лимит автосписаний Prodamus",
    }
    if field_to_edit == "duration_unit":
        await state.set_state(AdminStates.edit_plan_field)
        await state.update_data(plan_id=plan_id, field=field_to_edit, message_id_to_edit=callback.message.message_id)
        await callback.message.edit_text("Выберите новую единицу длительности:", reply_markup=kb.admin_select_duration_unit_keyboard())
        await callback.answer()
        return

    await state.set_state(AdminStates.edit_plan_field)
    await state.update_data(plan_id=plan_id, field=field_to_edit, message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text(
        f"Введите новое {field_map.get(field_to_edit, 'значение')} для тарифа:",
        reply_markup=kb.back_to_previous_menu(f"adm_edit_plan_{plan_id}")
    )
    await callback.answer()


@router.callback_query(AdminStates.edit_plan_field, F.data.startswith("set_duration_unit_"))
async def edit_plan_duration_unit(callback: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    plan_id = data["plan_id"]
    duration_unit = callback.data.split("_")[-1]
    async with async_session_maker() as session:
        plan = await session.get(SubscriptionPlan, plan_id)
        if plan:
            plan.duration_unit = duration_unit
            await session.commit()
    await state.clear()
    await _show_admin_edit_plan_menu(callback.bot, callback.message.chat.id, callback.message.message_id, plan_id)
    await callback.answer()


@router.message(AdminStates.edit_plan_field, F.text)
async def process_edit_plan_field(message: Message, state: FSMContext, bot: Bot):
    data = await state.get_data()
    plan_id = data["plan_id"]
    field = data["field"]
    message_id_to_edit = data["message_id_to_edit"]
    raw_value = message.text.strip()

    converters = {
        "name": str,
        "description": str,
        "price": lambda x: float(x.replace(',', '.')),
        "duration_value": int,
        "trial_cooldown_days": int,
        "prodamus_subscription_id": lambda x: int(x) if x.strip() not in {"", "0", "-"} else None,
        "prodamus_autopayments_limit": lambda x: int(x) if x.strip() not in {"", "0", "-"} else None,
    }
    try:
        new_value = converters.get(field, str)(raw_value)
    except ValueError:
        await message.answer("❌ Ошибка: Введите корректное значение.")
        return

    if field == "name" and not str(new_value).strip():
        await message.answer("❌ Название тарифа не может быть пустым.")
        return
    if field == "price" and float(new_value) < 0:
        await message.answer("❌ Цена тарифа не может быть отрицательной.")
        return
    if field == "duration_value" and int(new_value) < 1:
        await message.answer("❌ Длительность тарифа должна быть не меньше 1.")
        return
    if field == "trial_cooldown_days" and int(new_value) < 0:
        await message.answer("❌ Повторный пробный период не может быть отрицательным.")
        return
    if field in ("prodamus_subscription_id", "prodamus_autopayments_limit") and new_value is not None and int(new_value) < 1:
        await message.answer("❌ Значение должно быть положительным числом или «0» для сброса.")
        return

    async with async_session_maker() as session:
        plan = await session.get(SubscriptionPlan, plan_id)
        if plan:
            setattr(plan, field, new_value)
            await session.commit()
    await state.clear()
    await message.delete()
    await _show_admin_edit_plan_menu(bot, message.chat.id, message_id_to_edit, plan_id)


async def _execute_admin_delete_plan(callback: CallbackQuery, state: FSMContext | None, plan_id: int):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        can_del, reason = await _check_plan_deletable(session, plan_id)
        if not can_del:
            await callback.answer(reason or "Тариф нельзя удалить.", show_alert=True)
            return
        plan = await session.get(SubscriptionPlan, plan_id)
        if plan:
            await session.delete(plan)
            await session.commit()
    await admin_manage_plans(callback)
    await callback.answer("Тариф удалён")


@router.callback_query(F.data.startswith("admin_delete_plan_"))
async def admin_delete_plan_new(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    try:
        plan_id = int(callback.data.removeprefix("admin_delete_plan_"))
    except ValueError:
        await callback.answer("Тариф не найден.", show_alert=True)
        return
    if isinstance(callback, CallbackQuery):
        async with async_session_maker() as session:
            can_del, reason = await _check_plan_deletable(session, plan_id)
            plan = await session.get(SubscriptionPlan, plan_id)
        if not can_del:
            await callback.answer(reason or "Тариф нельзя удалить.", show_alert=True)
            return
        if not plan:
            await callback.answer("Тариф уже удалён.", show_alert=True)
            return
        await _ask_admin_confirmation(
            callback,
            f"Тариф «{html.escape(plan.name)}» будет удалён. Действие нельзя отменить.",
            f"confirmed_admin_delete_plan_{plan_id}",
            f"adm_edit_plan_{plan_id}",
        )
        return
    await _execute_admin_delete_plan(callback, state, plan_id)


@router.callback_query(F.data.startswith("confirmed_admin_delete_plan_"))
async def confirmed_admin_delete_plan(callback: CallbackQuery, state: FSMContext | None = None):
    try:
        plan_id = int(callback.data.removeprefix("confirmed_admin_delete_plan_"))
    except ValueError:
        await callback.answer("Тариф не найден.", show_alert=True)
        return
    await _execute_admin_delete_plan(callback, state, plan_id)


@router.callback_query(F.data.startswith("confirm_admin_delete_plan_"))
async def confirm_delete_plan(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    try:
        plan_id = int(callback.data.removeprefix("confirm_admin_delete_plan_"))
    except ValueError:
        await callback.answer("Тариф не найден.", show_alert=True)
        return
    async with async_session_maker() as session:
        plan = await session.get(SubscriptionPlan, plan_id)
    if not plan:
        await callback.answer("Тариф уже удалён.", show_alert=True)
        return
    await _ask_admin_confirmation(
        callback,
        f"Тариф «{html.escape(plan.name)}» будет удалён. Действие нельзя отменить.",
        f"confirmed_admin_delete_plan_{plan_id}",
        f"adm_edit_plan_{plan_id}",
    )


@router.callback_query(F.data == "admin_promocodes")
@router.callback_query(F.data.startswith("admin_promocodes_"))
async def admin_promocodes(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    if callback.data.startswith("admin_promocodes_"):
        page = int(callback.data.split("_")[-1])
    else:
        page = 0
    page_size = 10
    async with async_session_maker() as session:
        total = await session.scalar(select(func.count(PromoCode.id))) or 0
        total_pages = max(1, math.ceil(total / page_size)) if total else 1
        page = max(0, min(page, total_pages - 1))
        promos = (
            await session.execute(
                select(PromoCode).order_by(PromoCode.id.desc()).limit(page_size).offset(page * page_size)
            )
        ).scalars().all()
    await callback.message.edit_text("🎁 Управление промокодами", reply_markup=kb.admin_promocodes_keyboard(promos, page, total_pages))
    await callback.answer()


@router.callback_query(F.data == "admin_create_promo")
async def admin_create_promo(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AdminStates.set_promo_code)
    await state.update_data(message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text("Введите текст промокода:", reply_markup=kb.back_to_previous_menu("admin_promocodes"))
    await callback.answer()


@router.message(AdminStates.set_promo_code, F.text)
async def process_promo_code(message: Message, state: FSMContext, bot: Bot):
    norm = normalize_promo_code(message.text)
    if not norm:
        await message.answer("Код промокода не может быть пустым. Введите текст промокода:")
        return
    await state.update_data(code=norm)
    await state.set_state(AdminStates.set_promo_discount)
    data = await state.get_data()
    await message.delete()
    await bot.edit_message_text(
        "Введите скидку в процентах (0-100):",
        chat_id=message.chat.id,
        message_id=data["message_id_to_edit"],
        reply_markup=kb.back_to_previous_menu("admin_promocodes"),
    )



@router.message(AdminStates.set_promo_discount, F.text)
async def process_promo_discount(message: Message, state: FSMContext, bot: Bot):
    try:
        discount = int(message.text.strip())
    except ValueError:
        await message.answer("Введите целое число.")
        return
    if not 0 <= discount <= 100:
        await message.answer("Введите скидку от 0 до 100%.")
        return
    await state.update_data(discount_percent=discount)
    await state.set_state(AdminStates.set_promo_days)
    data = await state.get_data()
    await message.delete()
    await bot.edit_message_text(
        "Введите количество бесплатных дней:",
        chat_id=message.chat.id,
        message_id=data["message_id_to_edit"],
        reply_markup=kb.back_to_previous_menu("admin_promocodes"),
    )


@router.message(AdminStates.set_promo_days, F.text)
async def process_promo_days(message: Message, state: FSMContext, bot: Bot):
    try:
        free_days = int(message.text.strip())
    except ValueError:
        await message.answer("Введите целое число.")
        return
    if free_days < 0:
        await message.answer("Количество бесплатных дней не может быть отрицательным.")
        return
    await state.update_data(free_days=free_days)
    await state.set_state(AdminStates.set_promo_uses)
    data = await state.get_data()
    await message.delete()
    await bot.edit_message_text(
        "Введите максимальное число использований:",
        chat_id=message.chat.id,
        message_id=data["message_id_to_edit"],
        reply_markup=kb.back_to_previous_menu("admin_promocodes"),
    )


@router.message(AdminStates.set_promo_uses, F.text)
async def process_promo_uses(message: Message, state: FSMContext, bot: Bot):
    try:
        max_uses = int(message.text.strip())
    except ValueError:
        await message.answer("Введите целое число.")
        return
    if max_uses < 1:
        await message.answer("Максимальное число использований должно быть не меньше 1.")
        return
    data = await state.get_data()
    norm_code = normalize_promo_code(data["code"])
    async with async_session_maker() as session:
        existing = await session.scalar(select(PromoCode).where(PromoCode.code == norm_code))
        if existing:
            await message.answer("Промокод с таким текстом уже существует.")
            return
        promo = PromoCode(
            code=norm_code,
            discount_percent=data["discount_percent"],
            free_days=data["free_days"],
            max_uses=max_uses,
        )
        session.add(promo)
        await session.commit()
        promo_id = promo.id
    await state.clear()
    await message.delete()
    await _show_admin_edit_promo_menu(bot, message.chat.id, data["message_id_to_edit"], promo_id)


@router.callback_query(F.data.startswith("admin_edit_promo_"))
async def admin_edit_promo(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    promo_id = int(callback.data.split("_")[-1])
    await _show_admin_edit_promo_menu(callback.bot, callback.message.chat.id, callback.message.message_id, promo_id)
    await callback.answer()


async def _sync_banked_discounts_for_promo(session, promo_id: int) -> None:
    """Recompute UserSubscription.discount_percent when an admin deactivates or edits a promo code."""
    assoc_uids = (
        await session.scalars(
            select(user_promo_association.c.user_id).where(
                user_promo_association.c.promo_code_id == promo_id
            )
        )
    ).all()
    direct_uids = (
        await session.scalars(
            select(UserSubscription.user_id).where(
                UserSubscription.discount_promo_code_id == promo_id
            )
        )
    ).all()
    affected_uids = sorted(set(assoc_uids) | set(direct_uids))
    if not affected_uids:
        return

    users = (
        await session.scalars(
            select(User)
            .where(User.id.in_(affected_uids))
            .options(
                selectinload(User.subscription),
                selectinload(User.promo_codes).selectinload(PromoCode.applicable_plans),
            )
        )
    ).all()
    for user in users:
        user_sub = user.subscription
        if not user_sub:
            continue
        spent_ids = await get_spent_full_discount_promo_ids(session, user.id)
        best_pct = 0
        best_promo_id = None
        for p in (user.promo_codes or []):
            if not p.is_active:
                continue
            if not p.applies_to_all_plans:
                continue
            pct = int(p.discount_percent or 0)
            if pct >= 100 and p.id in spent_ids:
                continue
            if pct > best_pct:
                best_pct = pct
                best_promo_id = p.id
        user_sub.discount_percent = best_pct
        user_sub.discount_promo_code_id = best_promo_id


@router.callback_query(F.data.startswith("toggle_promo_active_"))
async def toggle_promo_active(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    promo_id = int(callback.data.split("_")[-1])
    async with async_session_maker() as session:
        promo = await session.get(PromoCode, promo_id)
        if promo:
            promo.is_active = not promo.is_active
            await session.flush()
            await _sync_banked_discounts_for_promo(session, promo.id)
            await session.commit()
    await _show_admin_edit_promo_menu(callback.bot, callback.message.chat.id, callback.message.message_id, promo_id)
    await callback.answer()


async def _execute_promo_delete(callback: CallbackQuery, state: FSMContext | None, promo_id: int):
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        promo = await session.get(PromoCode, promo_id)
        if promo and promo.times_used == 0:
            await session.delete(promo)
            await session.commit()
        elif promo:
            await callback.answer("Использованный промокод удалять нельзя.", show_alert=True)
            return
    await admin_promocodes(callback)
    await callback.answer("Промокод удалён")


@router.callback_query(F.data.startswith("delete_promo_"))
async def delete_promo(callback: CallbackQuery, state: FSMContext | None = None):
    try:
        promo_id = int(callback.data.split("_")[-1])
    except (ValueError, IndexError):
        await callback.answer("Промокод не найден.", show_alert=True)
        return
    if isinstance(callback, CallbackQuery):
        async with async_session_maker() as session:
            promo = await session.get(PromoCode, promo_id)
        if not promo:
            await callback.answer("Промокод уже удалён.", show_alert=True)
            return
        await _ask_admin_confirmation(
            callback,
            f"Промокод «{html.escape(promo.code)}» будет удалён.",
            f"confirmed_delete_promo_{promo_id}",
            f"admin_edit_promo_{promo_id}",
        )
        return
    await _execute_promo_delete(callback, state, promo_id)


@router.callback_query(F.data.startswith("confirmed_delete_promo_"))
async def confirmed_delete_promo(callback: CallbackQuery, state: FSMContext | None = None):
    try:
        promo_id = int(callback.data.removeprefix("confirmed_delete_promo_"))
    except ValueError:
        await callback.answer("Промокод не найден.", show_alert=True)
        return
    await _execute_promo_delete(callback, state, promo_id)


@router.callback_query(F.data.startswith("confirm_delete_promo_"))
async def confirm_delete_promo(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    try:
        promo_id = int(callback.data.removeprefix("confirm_delete_promo_"))
    except ValueError:
        await callback.answer("Промокод не найден.", show_alert=True)
        return
    async with async_session_maker() as session:
        promo = await session.get(PromoCode, promo_id)
    if not promo:
        await callback.answer("Промокод уже удалён.", show_alert=True)
        return
    await _ask_admin_confirmation(
        callback,
        f"Промокод «{html.escape(promo.code)}» будет удалён.",
        f"confirmed_delete_promo_{promo_id}",
        f"admin_edit_promo_{promo_id}",
    )


@router.callback_query(F.data.startswith("edit_promo_field_"))
async def edit_promo_field_start(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    parts = callback.data.split("_")
    promo_id = int(parts[-1])
    field_map = {
        "code": "code",
        "discount": "discount_percent",
        "days": "free_days",
        "max_uses": "max_uses",
    }
    field_alias = "_".join(parts[3:-1])
    await state.set_state(AdminStates.edit_promo_field)
    await state.update_data(promo_id=promo_id, field=field_map[field_alias], message_id_to_edit=callback.message.message_id)
    await callback.message.edit_text("Введите новое значение:", reply_markup=kb.back_to_previous_menu(f"admin_edit_promo_{promo_id}"))
    await callback.answer()


@router.callback_query(F.data.startswith("admin_assign_promo_"))
async def admin_assign_promo(callback: CallbackQuery):
    parts = callback.data.split("_")
    promo_id = int(parts[3])
    page = int(parts[5])
    await _show_assign_promo_to_plan_menu(
        callback.bot,
        callback.message.chat.id,
        callback.message.message_id,
        promo_id,
        page,
    )
    await callback.answer()


@router.callback_query(F.data.startswith("promo_plan_toggle_"))
async def promo_plan_toggle(callback: CallbackQuery):
    parts = callback.data.split("_")
    action = parts[3]
    promo_id = int(parts[4])
    plan_id = int(parts[5])
    page = int(parts[6])

    async with async_session_maker() as session:
        promo = await session.get(PromoCode, promo_id, options=[selectinload(PromoCode.applicable_plans)])
        plan = await session.get(SubscriptionPlan, plan_id)
        if not promo or not plan:
            await callback.answer("Промокод или тариф не найден.", show_alert=True)
            return
        if action == "add" and plan not in promo.applicable_plans:
            promo.applicable_plans.append(plan)
        elif action == "remove" and plan in promo.applicable_plans:
            promo.applicable_plans.remove(plan)
        await session.commit()

    await _show_assign_promo_to_plan_menu(
        callback.bot,
        callback.message.chat.id,
        callback.message.message_id,
        promo_id,
        page,
    )
    await callback.answer()


@router.callback_query(F.data.startswith("promo_toggle_all_plans_"))
async def promo_toggle_all_plans(callback: CallbackQuery):
    parts = callback.data.split("_")
    promo_id = int(parts[4])
    page = int(parts[5])

    async with async_session_maker() as session:
        promo = await session.get(PromoCode, promo_id)
        if not promo:
            await callback.answer("Промокод не найден.", show_alert=True)
            return
        promo.applies_to_all_plans = not promo.applies_to_all_plans
        await session.flush()
        await _sync_banked_discounts_for_promo(session, promo.id)
        await session.commit()

    await _show_assign_promo_to_plan_menu(
        callback.bot,
        callback.message.chat.id,
        callback.message.message_id,
        promo_id,
        page,
    )
    await callback.answer()


@router.message(AdminStates.edit_promo_field, F.text)
async def process_edit_promo_field(message: Message, state: FSMContext, bot: Bot):
    data = await state.get_data()
    promo_id = data["promo_id"]
    field = data["field"]
    message_id_to_edit = data["message_id_to_edit"]
    raw_value = message.text.strip()
    if field == "code":
        new_value = normalize_promo_code(raw_value)
        if not new_value:
            await message.answer("Код промокода не может быть пустым.")
            return
    else:
        try:
            new_value = int(raw_value)
        except ValueError:
            await message.answer("Введите корректное значение.")
            return
        if field == "discount_percent" and not 0 <= new_value <= 100:
            await message.answer("Введите скидку от 0 до 100%.")
            return
        if field == "free_days" and new_value < 0:
            await message.answer("Количество бесплатных дней не может быть отрицательным.")
            return
        if field == "max_uses" and new_value < 1:
            await message.answer("Максимальное число использований должно быть не меньше 1.")
            return
    async with async_session_maker() as session:
        promo = await session.get(PromoCode, promo_id)
        if promo:
            if field == "code":
                existing = await session.scalar(
                    select(PromoCode).where(
                        PromoCode.code == new_value,
                        PromoCode.id != promo_id,
                    )
                )
                if existing:
                    await message.answer("Промокод с таким текстом уже существует.")
                    return
            setattr(promo, field, new_value)
            if field == "discount_percent":
                await session.flush()
                await _sync_banked_discounts_for_promo(session, promo.id)
            await session.commit()
    await state.clear()
    await message.delete()
    await _show_admin_edit_promo_menu(bot, message.chat.id, message_id_to_edit, promo_id)


@router.callback_query(F.data == "sub_enter_promo")
async def sub_enter_promo(callback: CallbackQuery, state: FSMContext):
    await state.set_state(UserStates.awaiting_promo_code)
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Отмена", callback_data="show_subscription_info_from_chat")
    await callback.message.answer("Введи промокод:", reply_markup=builder.as_markup())
    await callback.answer()


@router.message(UserStates.awaiting_promo_code, F.text)
async def process_user_promo_code(message: Message, state: FSMContext, bot: Bot):
    code_text = normalize_promo_code(message.text)
    now = msk_now()
    back_kb = kb.back_to_previous_menu("show_subscription_info_from_chat")
    if not code_text:
        await message.answer("❌ Промокод не может быть пустым. Попробуй ещё раз или нажми «Назад».", reply_markup=back_kb)
        return

    trial_activated = False
    discount_banked = False
    is_active_sub = False
    promo_discount = 0
    promo_free_days = 0
    final_sub_end = None
    notify_admins = False
    user_ref_pc = ""

    async with async_session_maker() as session:
        promo = await session.scalar(
            select(PromoCode).where(
                PromoCode.code == code_text,
                PromoCode.is_active == True,
                PromoCode.times_used < PromoCode.max_uses
            ).options(selectinload(PromoCode.applicable_plans))
        )
        if not promo:
            await message.answer("❌ Промокод не найден, истёк или недействителен. Попробуй ещё раз или нажми «Назад».", reply_markup=back_kb)
            return

        bind = session.get_bind()
        dialect_name = bind.dialect.name if bind else ""
        if dialect_name != "sqlite":
            await session.execute(select(User.id).where(User.id == message.from_user.id).with_for_update())

        user = await session.get(
            User,
            message.from_user.id,
            options=[
                selectinload(User.subscription),
                selectinload(User.promo_codes).selectinload(PromoCode.applicable_plans),
            ]
        )
        if not user:
            await state.clear()
            await message.answer("Не удалось найти профиль пользователя. Нажми /start и попробуй снова.", reply_markup=back_kb)
            return
        user_sub = user.subscription
        if any(p.id == promo.id for p in (user.promo_codes or [])):
            await state.clear()
            await message.answer("❌ Ты уже активировал(а) этот промокод.", reply_markup=back_kb)
            return
        if promo.discount_percent == 0 and promo.free_days == 0:
            await state.clear()
            await message.answer("❌ Этот промокод неактивен (0% скидки и 0 дней). Обратись к администратору.", reply_markup=back_kb)
            return

        is_active_sub = bool(
            user_sub
            and user_sub.end_date is not None
            and normalize_msk_naive(user_sub.end_date) > now
            and user_sub.plan_id is not None
        )
        # Do NOT burn promo usage when promo only grants free days and user already has an active paid plan
        if promo.free_days > 0 and is_active_sub and promo.discount_percent == 0:
            await state.clear()
            await message.answer(
                f"ℹ️ Этот промокод даёт пробный период ({promo.free_days} дн.). Активируй его после окончания текущего доступа к образовательной программе.",
                reply_markup=back_kb,
            )
            return

        # 1. Atomically claim per-user activation via primary key (user_id, promo_code_id)
        try:
            async with session.begin_nested():
                await session.execute(
                    user_promo_association.insert().values(
                        user_id=user.id,
                        promo_code_id=promo.id,
                    )
                )
                await session.flush()
        except IntegrityError:
            await state.clear()
            await message.answer("❌ Ты уже активировал(а) этот промокод.", reply_markup=back_kb)
            return

        # 2. Atomically claim global usage quota BEFORE mutating subscription/access
        claim_res = await session.execute(
            update(PromoCode)
            .where(
                PromoCode.id == promo.id,
                PromoCode.is_active == True,
                PromoCode.times_used < PromoCode.max_uses,
            )
            .values(times_used=PromoCode.times_used + 1)
        )
        if claim_res.rowcount == 0:
            await session.rollback()
            await state.clear()
            await message.answer("❌ Промокод уже исчерпан. Попробуй другой.", reply_markup=back_kb)
            return

        if dialect_name != "sqlite" and user_sub is not None:
            user_sub = await session.scalar(
                select(UserSubscription)
                .where(UserSubscription.user_id == user.id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        if not user_sub:
            user_sub = UserSubscription(
                user_id=message.from_user.id,
                start_date=now,
                end_date=now,
                auto_renewal=False,
                payment_provider="Trial Promo",
                discount_percent=0,
            )
            session.add(user_sub)

        if promo.free_days > 0 and not is_active_sub:
            user_sub.plan_id = None
            user_sub.start_date = (
                user_sub.start_date
                if (user_sub.start_date and normalize_msk_naive(user_sub.start_date) < now)
                else now
            )
            user_sub.end_date = _extend_subscription_end_date(
                normalize_msk_naive(user_sub.end_date) if user_sub.end_date else None,
                now,
                promo.free_days,
                "days",
            )
            user_sub.auto_renewal = False
            user_sub.payment_provider = "Trial Promo"
            user_sub.payment_method_id = None
            user_sub.last_payment_attempt = None
            user_sub.payment_attempt_count = 0
            session.add(TrialUsageHistory(user_id=message.from_user.id, plan_id=None, used_at=now))
            trial_activated = True

        if promo.discount_percent > 0:
            if promo.applies_to_all_plans and promo.discount_percent > (user_sub.discount_percent or 0):
                user_sub.discount_percent = promo.discount_percent
                user_sub.discount_promo_code_id = promo.id
            discount_banked = True

        promo_discount = int(promo.discount_percent or 0)
        promo_free_days = int(promo.free_days or 0)

        safe_first = html.escape(message.from_user.first_name or "")
        safe_username = f" (@{html.escape(message.from_user.username)})" if message.from_user.username else ""
        user_ref_pc = f"{safe_first}{safe_username} [id=<code>{message.from_user.id}</code>]"

        config = await _ensure_subscription_config(session)
        notify_admins = bool(config.notifications_enabled)

        effective_sub_end = normalize_msk_naive(user_sub.end_date) if user_sub.end_date else None
        user.subscription_end = effective_sub_end if (effective_sub_end and effective_sub_end > now) else None
        final_sub_end = user.subscription_end

        # Commit ALL mutations BEFORE sending any Telegram messages!
        await session.commit()

    logger.info(
        "ПРОМОКОД | user_id=%s | код=%s | скидка=%s%% | дней=%s",
        message.from_user.id,
        code_text,
        promo_discount,
        promo_free_days,
    )

    if notify_admins:
        safe_code = html.escape(code_text)
        for admin_id in set(await get_all_admin_ids()):
            try:
                await bot.send_message(
                    admin_id,
                    f"🎁 Активирован промокод «{safe_code}»\nПользователь: {user_ref_pc}\nСкидка: {promo_discount}%\nДней: {promo_free_days}",
                    parse_mode="HTML",
                )
            except Exception:
                pass

    await state.clear()
    if promo_free_days > 0 and is_active_sub and discount_banked:
        await message.answer(
            f"✅ Скидка <b>{promo_discount}%</b> сохранена! Пробный период ({promo_free_days} дн.) нельзя активировать, пока у тебя есть другой активный платный доступ к образовательной программе.",
            parse_mode="HTML",
        )
    elif promo_free_days > 0 and trial_activated and discount_banked:
        await message.answer(
            f"✅ Тебе начислен пробный период: <b>{promo_free_days} дн.</b> (до {format_msk(final_sub_end, '%d.%m.%Y %H:%M')} МСК).\n\n"
            f"🔥 Также тебе назначена скидка <b>{promo_discount}%</b>! "
            f"Она применится при оплате первого периода доступа, <b>если ты оформишь тариф до окончания пробного периода</b> "
            f"(дальнейшие автопродления — по стандартной стоимости тарифа).",
            parse_mode="HTML",
        )
    elif promo_free_days > 0 and trial_activated:
        await message.answer(
            f"✅ Пробный период успешно активирован!\n"
            f"Тебе начислено: <b>{promo_free_days} бесплатных дней</b>.\n"
            f"Доступ активен до: {format_msk(final_sub_end, '%d.%m.%Y %H:%M')} МСК.",
            parse_mode="HTML",
        )
    elif discount_banked:
        if not is_active_sub:
            await message.answer(
                f"✅ Скидка <b>{promo_discount}%</b> сохранена!\n"
                "Она автоматически применится при выборе и оплате тарифа образовательной программы "
                "(на первый платёж; дальнейшие автопродления — по стандартной стоимости тарифа).",
                parse_mode="HTML",
            )
        else:
            await message.answer(
                f"✅ Скидка <b>{promo_discount}%</b> сохранена! Она применится при оформлении нового тарифа или ручном продлении (действует на первый платёж).",
                parse_mode="HTML",
            )
    await _send_subscription_info(message.from_user.id, message.chat.id, bot)


@router.callback_query(F.data == "sub_toggle_renewal")
async def sub_toggle_renewal(callback: CallbackQuery, bot: Bot):
    admin_alert_text = None
    async with async_session_maker() as session:
        config = await _ensure_subscription_config(session)
        user_sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == callback.from_user.id).options(selectinload(UserSubscription.plan)))
        now = msk_now()
        if not user_sub or not user_sub.plan or not user_sub.end_date or normalize_msk_naive(user_sub.end_date) <= now:
            await callback.answer("Активный платный доступ к образовательной программе не найден.", show_alert=True)
            return
        if user_sub.payment_provider == "Prodamus" and user_sub.prodamus_subscription_id:
            if user_sub.auto_renewal:
                ok, details = await _call_prodamus_set_activity(
                    config,
                    subscription_id=user_sub.prodamus_subscription_id,
                    active_user=0,
                    active_manager=None,
                    profile_id=user_sub.prodamus_profile_id,
                    tg_user_id=callback.from_user.id,
                )
                if not ok:
                    user_obj = await session.get(User, callback.from_user.id)
                    safe_name = html.escape(
                        (user_obj.first_name if user_obj and user_obj.first_name else None)
                        or getattr(callback.from_user, "first_name", None)
                        or f"ID {callback.from_user.id}"
                    )
                    uname = (user_obj.username if user_obj else None) or getattr(callback.from_user, "username", None)
                    uname_part = f" (@{html.escape(uname)})" if uname else ""
                    plan_name_safe = html.escape(user_sub.plan.name if user_sub.plan else f"Тариф #{user_sub.plan_id}")
                    payments_logger.warning(
                        "PRODAMUS_DISABLE_RENEWAL_FAILED | user_id=%s | sub_id=%s | profile_id=%s | details=%s",
                        callback.from_user.id,
                        user_sub.prodamus_subscription_id,
                        user_sub.prodamus_profile_id,
                        details,
                    )
                    admin_alert_text = (
                        "⚠️ <b>Не удалось отключить автопродление в Prodamus</b>\n\n"
                        "Клиент нажал «Отключить автопродление», но Prodamus вернул ошибку. "
                        "Автосписание в кабинете Prodamus всё ещё может быть активно — проверьте и отключите его вручную.\n\n"
                        f"• Клиент: {safe_name}{uname_part} [ID: <code>{callback.from_user.id}</code>]\n"
                        f"• Тариф: {plan_name_safe}\n"
                        f"• ID подписки Prodamus: <code>{html.escape(str(user_sub.prodamus_subscription_id))}</code>\n"
                        f"• Профиль Prodamus: <code>{html.escape(str(user_sub.prodamus_profile_id or 'не указан'))}</code>\n"
                        f"• Ответ Prodamus: <code>{html.escape(sanitize_secret_values(str(details))[:250])}</code>"
                    )
                else:
                    user_sub.auto_renewal = False
            else:
                await callback.answer(
                    "После отключения автосписания в Prodamus доступ к образовательной программе нужно будет оформить заново через оплату тарифа.",
                    show_alert=True,
                )
                return
        else:
            if user_sub.auto_renewal:
                user_sub.auto_renewal = False
            else:
                await callback.answer(
                    "Автопродление доступно только при оплате тарифа с автопродлением через Prodamus.",
                    show_alert=True,
                )
                return
        if admin_alert_text is None:
            await session.commit()
            state_text = "включено" if user_sub.auto_renewal else "выключено"

    if admin_alert_text is not None:
        for aid in set(await get_all_admin_ids()):
            try:
                await bot.send_message(aid, admin_alert_text, parse_mode="HTML")
            except Exception:
                pass
        await callback.answer(
            "Не удалось автоматически отключить автопродление в платёжной системе. "
            "Администратор уже уведомлён и поможет отключить подписку.",
            show_alert=True,
        )
        return

    await callback.answer(f"Автопродление {state_text}.", show_alert=True)
    await _send_subscription_info(callback.from_user.id, callback.message.chat.id, bot)
    try:
        await callback.message.delete()
    except Exception:
        pass


@router.callback_query(F.data.startswith("cancel_payment_intent_"))
async def cancel_payment_intent(callback: CallbackQuery):
    token = callback.data[len("cancel_payment_intent_"):].strip()
    if not token:
        await callback.answer("Заказ не найден.", show_alert=True)
        return
    async with async_session_maker() as session:
        intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token))
        if not intent:
            await callback.answer("Заказ не найден.", show_alert=True)
            return
        if intent.user_id != callback.from_user.id:
            await callback.answer("Заказ принадлежит другому пользователю.", show_alert=True)
            return
        if intent.status == "paid":
            await callback.answer("Заказ уже оплачен и не может быть отменён.", show_alert=True)
            return
        if intent.status in ("cancelled", "expired"):
            await callback.answer("Заказ уже отменён.", show_alert=True)
            return
        cas_res = await session.execute(
            update(PaymentIntent)
            .where(
                PaymentIntent.id == intent.id,
                PaymentIntent.user_id == callback.from_user.id,
                PaymentIntent.status == "pending",
            )
            .values(status="cancelled")
        )
        if cas_res.rowcount == 0:
            await callback.answer("Заказ уже обработан.", show_alert=True)
            return
        order_num = f"pi_{intent.token}"
        await session.execute(
            update(ProdamusPayment)
            .where(
                or_(ProdamusPayment.order_id == order_num, ProdamusPayment.merchant_order_num == order_num),
                ProdamusPayment.status == "pending",
            )
            .values(status="cancelled")
        )
        released_pts = int(intent.points_reserved or 0)
        await session.commit()

    builder = InlineKeyboardBuilder()
    builder.button(text="💳 Выбрать тариф", callback_data="sub_select_plan")
    builder.button(text="⬅️ В главное меню", callback_data="back_to_main_menu_text")
    builder.adjust(1)
    msg = "❌ Заказ отменён."
    if released_pts > 0:
        msg += f"\n⭐ Зарезервированные реферальные баллы ({released_pts}) возвращены на твой баланс."
    try:
        await callback.message.edit_text(msg, reply_markup=builder.as_markup())
    except Exception:
        await callback.message.answer(msg, reply_markup=builder.as_markup())
    await callback.answer("Заказ отменён")


@router.callback_query(F.data.startswith("pay_prodamus_"))
async def pay_prodamus(callback: CallbackQuery):
    payload_str = callback.data[len("pay_prodamus_"):]
    token_or_plan_id = payload_str
    async with async_session_maker() as session:
        config = await _ensure_subscription_config(session)
        intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token_or_plan_id))
        if not intent and "_" in token_or_plan_id:
            first_part = token_or_plan_id.split("_")[0]
            candidate_intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == first_part))
            if candidate_intent:
                intent = candidate_intent
                token_or_plan_id = first_part
            else:
                token_or_plan_id = first_part
        if intent:
            if intent.user_id != callback.from_user.id:
                await callback.answer("Заказ принадлежит другому пользователю.", show_alert=True)
                return
            if intent.status in ("paid", "settling", "authorized", "cancelled", "expired", "refunded"):
                status_human = format_payment_intent_status(intent.status)
                await callback.answer(
                    f"Заказ сейчас в статусе «{status_human}». Выбери тариф заново.",
                    show_alert=True,
                )
                return
            now = msk_now()
            if intent.expires_at and normalize_msk_naive(intent.expires_at) < now:
                await session.execute(
                    update(PaymentIntent)
                    .where(PaymentIntent.id == intent.id, PaymentIntent.status == "pending")
                    .values(status="expired")
                )
                await session.commit()
                await callback.answer("Срок действия заказа истёк, выбери тариф заново.", show_alert=True)
                return

            plan = await session.get(
                SubscriptionPlan,
                intent.plan_id,
                options=[selectinload(SubscriptionPlan.upgrades_to_plan)]
            )
        else:
            try:
                plan_id = int(token_or_plan_id)
                plan = await session.get(
                    SubscriptionPlan,
                    plan_id,
                    options=[selectinload(SubscriptionPlan.upgrades_to_plan)]
                )
            except Exception:
                plan = None

            if plan:
                user_obj = await session.get(User, callback.from_user.id)
                is_admin_user = callback.from_user.id in OWNER_IDS or bool(user_obj and user_obj.is_admin)
                eligible, reason = await check_plan_eligibility(
                    session,
                    user_id=callback.from_user.id,
                    plan=plan,
                    is_admin=is_admin_user,
                )
                if not eligible:
                    await callback.answer(reason or "Тариф недоступен.", show_alert=True)
                    return

        if (not plan and not (intent and getattr(intent, "plan_name_snapshot", None))) or not config.prodamus_url or not config.prodamus_secret_key:
            await callback.answer("Prodamus не настроен полностью.", show_alert=True)
            return

        target_plan = (plan.upgrades_to_plan if plan and plan.is_trial and plan.upgrades_to_plan else plan)
        if intent is not None and getattr(intent, "allow_auto_renewal_snapshot", None) is not None:
            eff_allow_renewal = bool(intent.allow_auto_renewal_snapshot)
        elif plan and plan.is_trial and plan.upgrades_to_plan:
            eff_allow_renewal = bool(plan.allow_auto_renewal and target_plan.allow_auto_renewal)
        else:
            eff_allow_renewal = bool(plan.allow_auto_renewal if plan else False)

        if eff_allow_renewal:
            if intent is not None and getattr(intent, "target_plan_id_snapshot", None) is not None:
                eff_target_sub_id = getattr(intent, "prodamus_subscription_id_snapshot", None)
            elif intent is not None and getattr(intent, "prodamus_subscription_id_snapshot", None) is not None:
                eff_target_sub_id = getattr(intent, "prodamus_subscription_id_snapshot", None)
            else:
                eff_target_sub_id = target_plan.prodamus_subscription_id if target_plan else None
        else:
            # One-time payment MUST NEVER pass subscription ID to Prodamus even if filled on the plan!
            eff_target_sub_id = None

        if eff_allow_renewal and not eff_target_sub_id:
            await callback.answer("Для тарифа не задан код подписки в Prodamus.", show_alert=True)
            return

        if intent:
            # Atomic provider claim and idempotency guard
            if intent.provider == "prodamus":
                pass
            elif intent.provider in ("pending_choice", "checkout"):
                claim_res = await session.execute(
                    update(PaymentIntent)
                    .where(
                        PaymentIntent.id == intent.id,
                        PaymentIntent.user_id == callback.from_user.id,
                        PaymentIntent.status == "pending",
                        PaymentIntent.provider.in_(["pending_choice", "checkout"]),
                    )
                    .values(
                        provider="prodamus",
                        expires_at=None,
                    )
                )
                await session.commit()
                if claim_res.rowcount == 0:
                    fresh = await session.get(PaymentIntent, intent.id)
                    if fresh and fresh.provider == "telegram_pay":
                        await callback.answer("Для этого заказа уже выбран Telegram Pay.", show_alert=True)
                    else:
                        await callback.answer("Заказ более недоступен. Выбери тариф заново.", show_alert=True)
                    return
                intent.provider = "prodamus"
                intent.expires_at = None
            else:
                await callback.answer("Для этого заказа уже выбран другой способ оплаты.", show_alert=True)
                return
        else:
            try:
                intent = await create_payment_intent(session, callback.from_user.id, plan.id, provider="prodamus", bot=callback.bot)
            except PlanNotEligibleError as exc:
                await callback.answer(str(exc), show_alert=True)
                return

        if intent.final_amount <= 0.0:
            builder = InlineKeyboardBuilder()
            builder.button(text="⬅️ Главное меню", callback_data="back_to_main_menu_text")
            plan_disp = getattr(intent, "plan_name_snapshot", None) or (plan.name if plan else "")
            await callback.message.edit_text(
                f"✅ Доступ к образовательной программе по тарифу «{html.escape(plan_disp or '')}» успешно оформлен за счет баллов!",
                reply_markup=builder.as_markup(),
                parse_mode="HTML",
            )
            await callback.answer()
            return

        final_price = round(float(intent.final_amount), 2)
        order_id = f"pi_{intent.token}"
        intent_token = str(intent.token)
        intent_id = int(intent.id)
        # Re-read snapshotted order terms so plan edits after checkout never mutate link params!
        if getattr(intent, "allow_auto_renewal_snapshot", None) is not None:
            eff_allow_renewal = bool(intent.allow_auto_renewal_snapshot)
        target_sub_id = (
            (
                getattr(intent, "prodamus_subscription_id_snapshot", None)
                if getattr(intent, "target_plan_id_snapshot", None) is not None
                else (
                    getattr(intent, "prodamus_subscription_id_snapshot", None)
                    or (target_plan.prodamus_subscription_id if target_plan else None)
                )
            )
            if eff_allow_renewal
            else None
        )
        target_autopay_limit = (
            (
                getattr(intent, "prodamus_autopayments_limit_snapshot", None)
                if getattr(intent, "target_plan_id_snapshot", None) is not None
                else (
                    getattr(intent, "prodamus_autopayments_limit_snapshot", None)
                    or (target_plan.prodamus_autopayments_limit if target_plan else None)
                )
            )
            if eff_allow_renewal
            else None
        )
        is_trial = (
            bool(intent.is_trial_snapshot)
            if getattr(intent, "is_trial_snapshot", None) is not None
            else bool(plan.is_trial if plan else False)
        )
        plan_duration_value = int(
            getattr(intent, "duration_value_snapshot", None) or (plan.duration_value if plan else 0) or 0
        )
        plan_duration_unit = str(
            getattr(intent, "duration_unit_snapshot", None) or (plan.duration_unit if plan else "days") or "days"
        )
        plan_id = int(intent.plan_id or (plan.id if plan else 0))
        plan_name = str(getattr(intent, "plan_name_snapshot", None) or (plan.name if plan else f"Тариф #{plan_id}"))
        eff_target_plan_id = getattr(intent, "target_plan_id_snapshot", None) or (target_plan.id if target_plan else plan_id)
        target_plan_name = str(
            getattr(intent, "target_plan_name_snapshot", None)
            or (target_plan.name if target_plan else plan_name)
        )
        target_plan_base_price = round(
            float(
                getattr(intent, "target_plan_price_snapshot", None)
                if getattr(intent, "target_plan_price_snapshot", None) is not None
                else (target_plan.price if target_plan else final_price)
            ),
            2,
        )
        prodamus_url = str(config.prodamus_url or "").strip()
        prodamus_secret_key = str(config.prodamus_secret_key or "").strip()
        prodamus_paid_content = (config.prodamus_paid_content or "").strip()

        existing_pmt = await session.scalar(
            select(ProdamusPayment).where(ProdamusPayment.order_id == order_id)
        )
        if not existing_pmt:
            session.add(ProdamusPayment(
                user_id=callback.from_user.id,
                plan_id=plan_id,
                amount=final_price,
                order_id=order_id,
                merchant_order_num=order_id,
                currency="RUB",
                prodamus_subscription_id=target_sub_id,
                event_type="link_created",
                status="pending",
            ))
            try:
                await session.commit()
            except IntegrityError:
                await session.rollback()
                existing_pmt = await session.scalar(
                    select(ProdamusPayment).where(ProdamusPayment.order_id == order_id)
                )

    try:
        extra_parts = [f"pi_token={intent_token}", f"user_id={callback.from_user.id}", f"plan_id={plan_id}"]
        if is_trial and eff_target_plan_id and eff_target_plan_id != plan_id:
            extra_parts.append(f"target_plan_id={eff_target_plan_id}")
        payload: dict[str, object] = {
            "do": "pay",
            "order_id": order_id,
            "currency": "rub",
            "customer_extra": ";".join(extra_parts),
        }
        if prodamus_paid_content:
            payload["paid_content"] = prodamus_paid_content

        if target_sub_id:
            # Per official Prodamus docs: when `subscription` is passed, `products` is ignored;
            # first-payment discount (promo/points/trial price) must be sent via `discount_value`,
            # and `subscription_demo_period` is strictly in DAYS.
            payload["subscription"] = str(target_sub_id)
            first_payment_discount = round(max(0.0, target_plan_base_price - final_price), 2)
            if first_payment_discount > 0:
                payload["discount_value"] = f"{first_payment_discount:.2f}"
            if target_autopay_limit:
                payload["subscription_limit_autopayments"] = str(target_autopay_limit)
            if is_trial and plan_duration_value > 0:
                demo_days = plan_duration_value * 30 if plan_duration_unit == "months" else plan_duration_value
                payload["subscription_demo_period"] = str(demo_days)
        else:
            payload["products"] = [{
                "name": target_plan_name,
                "price": f"{final_price:.2f}",
                "quantity": "1",
                "type": "service",
            }]
            payload["order_sum"] = f"{final_price:.2f}"
            payload["payments_limit"] = "1"

        payload["signature"] = _build_prodamus_signature(payload, prodamus_secret_key)
        query = urlencode(_flatten_prodamus_query("", payload))
        pay_url = f"{prodamus_url}{'&' if '?' in prodamus_url else '?'}{query}"
        builder = InlineKeyboardBuilder()
        builder.button(text="💳 Оплатить через Prodamus", url=pay_url)
        builder.button(text="❌ Отменить заказ", callback_data=f"cancel_payment_intent_{intent_token}")
        builder.button(text="⬅️ К выбору тарифа", callback_data="sub_select_plan")
        builder.adjust(1)
        payment_mode_line = (
            "Тип оплаты: <b>подписка с автопродлением</b> (можно отключить в любой момент в разделе «Подписка»)"
            if target_sub_id
            else "Тип оплаты: <b>разовая оплата</b> (без автосписаний)"
        )
        await callback.message.edit_text(
            f"Ссылка на оплату доступа к образовательной программе по тарифу <b>{html.escape(plan_name)}</b> готова.\n\n"
            f"Сумма: <b>{final_price:.2f} руб.</b>\n"
            f"{payment_mode_line}",
            reply_markup=builder.as_markup(),
            parse_mode="HTML",
        )
        await callback.answer()
    except Exception as e:
        payments_logger.exception("Prodamus link generation failed: %s", e)
        if intent_id:
            async with async_session_maker() as cleanup_session:
                await cleanup_session.execute(
                    update(PaymentIntent)
                    .where(PaymentIntent.id == intent_id, PaymentIntent.status == "pending")
                    .values(status="cancelled")
                )
                await cleanup_session.commit()
        await callback.answer("Ошибка при создании ссылки на оплату. Попробуй позже.", show_alert=True)


@router.callback_query(F.data == "admin_subscribers")
@router.callback_query(F.data == "admin_subs_list")
@router.callback_query(F.data.startswith("admin_subs_"))
@router.callback_query(F.data.startswith("admin_subs_list_"))
async def admin_subscribers(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.PAYMENTS, state=state):
        return
    await _clear_admin_navigation_state(state)
    if callback.data in {"admin_subscribers", "admin_subs_list"}:
        page = 0
        filter_key = "all"
    else:
        parts = callback.data.split("_")
        if parts[2] == "list":
            page = int(parts[3])
            filter_key = parts[4] if len(parts) > 4 else "all"
        else:
            page = int(parts[2])
            filter_key = parts[3] if len(parts) > 3 else "all"
    page_size = 10
    now = msk_now()
    filters = {"all": None, "paid": False, "bonus": True}

    async with async_session_maker() as session:
        query = select(UserSubscription).options(selectinload(UserSubscription.plan)).order_by(UserSubscription.end_date.asc())
        if filters.get(filter_key) is True:
            query = query.where(UserSubscription.plan_id == None, UserSubscription.end_date > now)
        elif filters.get(filter_key) is False:
            query = query.where(UserSubscription.plan_id != None, UserSubscription.end_date > now)
        else:
            query = query.where(UserSubscription.end_date > now)
        total = await session.scalar(select(func.count()).select_from(query.subquery()))
        total_pages = max(1, (total + page_size - 1) // page_size)
        page = max(0, min(page, total_pages - 1))
        rows = (await session.execute(query.offset(page * page_size).limit(page_size))).scalars().all()

        users = {u.id: u for u in (await session.execute(select(User).where(User.id.in_([row.user_id for row in rows])))).scalars().all()} if rows else {}

    lines = [f"👥 Подписчики: {total} · стр. {page + 1}/{total_pages}", ""]
    for sub in rows:
        user = users.get(sub.user_id)
        name = html.escape(user.first_name) if user and user.first_name else str(sub.user_id)
        username = f" @{html.escape(user.username)}" if user and user.username else ""
        plan_name = html.escape(sub.plan.name) if sub.plan and sub.plan.name else html.escape(sub.payment_provider or "Бонус")
        lines.append(f"• {name}{username} [{sub.user_id}] · {plan_name} · до {format_msk(sub.end_date, '%d.%m.%Y %H:%M')}")
    if not rows:
        lines.append("Нет активных записей.")

    builder = InlineKeyboardBuilder()
    builder.row(
        InlineKeyboardButton(text="Все", callback_data="admin_subs_0_all"),
        InlineKeyboardButton(text="Платные", callback_data="admin_subs_0_paid"),
        InlineKeyboardButton(text="Бонусные", callback_data="admin_subs_0_bonus"),
    )
    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"admin_subs_{target}_{filter_key}",
    ))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_payment_settings"))
    await callback.message.edit_text("\n".join(lines), reply_markup=builder.as_markup(), parse_mode="HTML")
    await callback.answer()


@router.callback_query(F.data.startswith("admin_plog_"))
async def admin_payment_log(callback: CallbackQuery, state: FSMContext | None = None):
    await _clear_admin_navigation_state(state)
    parts = callback.data.split("_")
    page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
    filter_key = parts[3] if len(parts) > 3 else "all"
    await _render_payment_log(callback, page, filter_key)


def _shorten_payment_log_entry(line: str, limit: int = _PLOG_ENTRY_MAX_LEN) -> str:
    normalized_line = re.sub(r"</?[^>]+>", "", line.strip())
    if len(normalized_line) <= limit:
        return normalized_line
    return f"{normalized_line[:limit - 3]}..."


async def _render_payment_log(callback: CallbackQuery, page: int, filter_key: str):
    if filter_key not in _PLOG_FILTERS:
        filter_key = "all"

    async with async_session_maker() as session:
        open_rec_count = await count_open_reconciliation_events(session)

    rec_button_label = (
        f"⚠️ Сверка платежей ({open_rec_count})"
        if open_rec_count > 0
        else "🔍 Сверка платежей (0)"
    )

    def empty_log_keyboard():
        builder = InlineKeyboardBuilder()
        builder.row(*kb.standard_pagination_row(0, 1, lambda target: f"admin_plog_{target}_{filter_key}"))
        builder.row(InlineKeyboardButton(text=rec_button_label, callback_data="admin_preconcile_0:plog"))
        builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_payment_settings"))
        return builder.as_markup()

    log_page_size = 10
    max_log_lines = 400
    log_path = Path("logs/payments.log")

    if not log_path.exists():
        await callback.message.edit_text(
            "📋 Лог пуст, платёжных событий ещё не было.",
            reply_markup=empty_log_keyboard(),
        )
        await callback.answer()
        return

    try:
        all_lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        await callback.message.edit_text(
            "Не удалось прочитать лог платежей.",
            reply_markup=empty_log_keyboard(),
        )
        await callback.answer()
        return

    recent_lines = list(reversed(all_lines[-max_log_lines:]))
    keywords, filter_label = _PLOG_FILTERS[filter_key]
    if keywords:
        recent_lines = [line for line in recent_lines if any(keyword in line for keyword in keywords)]

    if not recent_lines:
        filtered_text = f"📋 Лог платежей · {filter_label}\n\nЗаписей по этому фильтру нет."
        total_pages = 1
    else:
        total_pages = max(1, math.ceil(len(recent_lines) / log_page_size))
        page = min(page, total_pages - 1)
        start = page * log_page_size
        page_lines = recent_lines[start:start + log_page_size]
        separator = "─" * 38
        entries = [_shorten_payment_log_entry(line) for line in page_lines if line.strip()]
        log_body = f"\n{separator}\n".join(entries)
        max_body_len = _PLOG_MESSAGE_MAX_LEN - 120
        if len(log_body) > max_body_len:
            log_body = f"{log_body[:max_body_len - 4]} ..."
        filtered_text = (
            f"📋 Лог платежей · {filter_label} · стр. {page + 1}/{total_pages}\n\n"
            f"<pre>{html.escape(log_body)}</pre>"
        )

    builder = InlineKeyboardBuilder()
    row1 = []
    row2 = []
    for index, (key, (_, label)) in enumerate(_PLOG_FILTERS.items()):
        text = f"· {label} ·" if key == filter_key else label
        button = InlineKeyboardButton(text=text, callback_data=f"admin_plog_0_{key}")
        if index < 3:
            row1.append(button)
        else:
            row2.append(button)
    if row1:
        builder.row(*row1)
    if row2:
        builder.row(*row2)

    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"admin_plog_{target}_{filter_key}",
    ))
    builder.row(InlineKeyboardButton(text=rec_button_label, callback_data="admin_preconcile_0:plog"))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data="admin_payment_settings"))
    await callback.message.edit_text(filtered_text, reply_markup=builder.as_markup(), parse_mode="HTML")
    await callback.answer()


_RECONCILIATION_PROVIDER_LABELS = {
    "prodamus": "Prodamus",
    "telegram_pay": "Telegram Pay",
    "landing": "Лендинг",
    "legacy_migration": "Историческая миграция",
}

_RECONCILIATION_ORIGINS = {
    "settings": ("admin_payment_settings", ""),
    "stats": ("admin_payment_stats:admin_payment_settings", ":stats"),
    "plog": ("admin_plog_0_all", ":plog"),
}


def _split_reconciliation_origin(raw_data: str | None) -> tuple[str, str]:
    base, sep, suffix = (raw_data or "").partition(":")
    if sep and suffix in _RECONCILIATION_ORIGINS:
        return base, suffix
    return base, "settings"


def _format_reconciliation_client(user: User | None, user_id: int | None) -> str:
    if not user_id:
        return "не определён"
    if not user:
        return f"ID <code>{user_id}</code> (нет в базе)"
    name = html.escape(user.first_name or "Без имени")
    uname = f" (@{html.escape(user.username)})" if user.username else ""
    return f"{name}{uname} [ID: <code>{user_id}</code>]"


def _format_reconciliation_plan(plan: SubscriptionPlan | None, plan_id: int | None, intent: PaymentIntent | None = None) -> str:
    if intent is not None and getattr(intent, "plan_name_snapshot", None):
        snap_name = html.escape(intent.plan_name_snapshot)
        snap_price = getattr(intent, "gross_amount", None)
        snap_dv = getattr(intent, "duration_value_snapshot", None)
        snap_du = getattr(intent, "duration_unit_snapshot", None)
        details = []
        if snap_price is not None:
            details.append(f"{float(snap_price):.2f} руб.")
        if snap_dv:
            unit_lbl = "мес." if snap_du == "months" else "дн."
            details.append(f"{int(snap_dv)} {unit_lbl}")
        if details:
            return f"{snap_name} ({', '.join(details)})"
        return f"{snap_name} (снимок заказа)"
    if plan:
        return f"{html.escape(plan.name or f'Тариф #{plan.id}')} ({plan.price:.2f} руб., {_duration_text(plan)})"
    if plan_id:
        return f"Тариф #{plan_id} (удалён)"
    return "не определён"


@router.callback_query(F.data.startswith("admin_preconcile_view_"))
async def admin_reconciliation_view(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.PAYMENTS, state=state):
        return
    await _clear_admin_navigation_state(state)
    base_data, origin = _split_reconciliation_origin(callback.data)
    suffix = _RECONCILIATION_ORIGINS[origin][1]
    parts = base_data.split("_")
    try:
        event_id = int(parts[3])
        page = int(parts[4]) if len(parts) > 4 else 0
    except (ValueError, IndexError):
        await callback.answer("Событие не найдено.", show_alert=True)
        return

    async with async_session_maker() as session:
        ev = await session.get(PaymentReconciliationEvent, event_id)
        user = await session.get(User, ev.user_id) if (ev and ev.user_id) else None
        plan = await session.get(SubscriptionPlan, ev.plan_id) if (ev and ev.plan_id) else None
        intent = (
            await session.scalar(select(PaymentIntent).where(PaymentIntent.token == ev.intent_token))
            if (ev and ev.intent_token)
            else None
        )

    if not ev:
        await callback.answer("Событие сверки не найдено.", show_alert=True)
        await _render_admin_reconciliation_list(callback, page, origin=origin, answer_callback=False)
        return

    status_label = RECONCILIATION_STATUS_LABELS.get(ev.status, ev.status)
    issue_label = RECONCILIATION_ISSUE_LABELS.get(ev.issue_type, ev.issue_type)
    provider_label = _RECONCILIATION_PROVIDER_LABELS.get(ev.provider, ev.provider)
    client_label = _format_reconciliation_client(user, ev.user_id)
    plan_label = _format_reconciliation_plan(plan, ev.plan_id, intent)
    if ev.issue_type == "legacy_transaction_review" and ev.amount is not None:
        amount_str = f"{int(round(float(ev.amount)))} (в базе: {float(ev.amount):.2f} руб. или {float(ev.amount) / 100.0:.2f} руб.)"
    elif ev.amount is not None:
        amount_str = f"{ev.amount:.2f} {ev.currency or 'RUB'}"
    else:
        amount_str = "—"

    text = (
        f"🔍 <b>Сверка платежа #{ev.id}</b>\n\n"
        f"• <b>Статус:</b> {html.escape(status_label)}\n"
        f"• <b>Ситуация:</b> {html.escape(issue_label)}\n"
        f"• <b>Платёжная система:</b> {html.escape(provider_label)}\n"
        f"• <b>Клиент:</b> {client_label}\n"
        f"• <b>Тариф:</b> {plan_label}\n"
        f"• <b>Сумма:</b> <b>{html.escape(amount_str)}</b>\n"
    )
    if intent is not None:
        intent_status_human = format_payment_intent_status(intent.status)
        text += (
            f"• <b>Ожидалось по заказу:</b> {intent.final_amount:.2f} {html.escape(intent.currency or 'RUB')} "
            f"(статус: {html.escape(intent_status_human)})\n"
        )
    text += f"• <b>Дата:</b> {format_msk(ev.created_at, '%d.%m.%Y %H:%M')} МСК\n"

    id_lines = []
    if ev.prodamus_order_id:
        id_lines.append(f"• Номер операции Prodamus: <code>{html.escape(ev.prodamus_order_id)}</code>")
    if ev.merchant_order_num:
        id_lines.append(f"• Номер заказа: <code>{html.escape(ev.merchant_order_num)}</code>")
    if ev.provider_payment_id and ev.provider_payment_id != ev.prodamus_order_id:
        id_lines.append(f"• ID платежа в системе: <code>{html.escape(ev.provider_payment_id)}</code>")
    if ev.intent_token:
        id_lines.append(f"• Код заказа в боте: <code>{html.escape(ev.intent_token)}</code>")
    if id_lines:
        text += "\n<b>Служебные номера (для проверки в кабинете):</b>\n" + "\n".join(id_lines) + "\n"

    if ev.details:
        text += f"\n<b>Что произошло:</b>\n{html.escape(ev.details[:450])}\n"
    if ev.resolution_note:
        text += f"\n<b>Итог обработки:</b> {html.escape(ev.resolution_note[:300])}\n"

    has_intent_mismatch_conflict = bool(
        intent is not None
        and (
            (ev.currency and ev.currency.strip().upper() != (getattr(intent, "currency", None) or "RUB").strip().upper())
            or (ev.provider and intent.provider and ev.provider != intent.provider)
            or (ev.user_id and ev.user_id != intent.user_id)
        )
    )
    uses_unpaid_intent = bool(
        intent is not None
        and ev.issue_type != "duplicate_order_paid_review"
        and intent.status not in ("paid", "refunded")
        and intent.paid_at is None
    )
    has_recovery_target = uses_unpaid_intent or bool(ev.user_id and ev.plan_id)
    path2_amount_missing = bool(not uses_unpaid_intent and (ev.amount is None or float(ev.amount) <= 0))
    path2_price_mismatch = bool(
        not uses_unpaid_intent
        and plan is not None
        and ev.amount is not None
        and float(ev.amount) > 0
        and abs(float(ev.amount) - float(plan.price or 0.0)) > 0.01
    )
    needs_override = (ev.issue_type in MISMATCH_ISSUES) or path2_price_mismatch

    can_recover_normal = (
        ev.status == "open"
        and ev.issue_type not in NON_RECOVERABLE_ISSUES
        and not needs_override
        and not has_intent_mismatch_conflict
        and has_recovery_target
        and not path2_amount_missing
    )
    can_recover_override = (
        ev.status == "open"
        and ev.issue_type not in NON_RECOVERABLE_ISSUES
        and needs_override
        and not has_intent_mismatch_conflict
        and has_recovery_target
        and not path2_amount_missing
        and (ev.issue_type != "amount_mismatch_review" or (ev.amount is not None and float(ev.amount) > 0))
    )
    can_classify_legacy = (
        ev.status == "open"
        and ev.issue_type == "legacy_transaction_review"
        and ev.amount is not None
    )
    can_record_refund = (
        ev.status == "open"
        and ev.provider != "landing"
        and ev.issue_type not in NON_REFUND_ACTION_ISSUES
        and bool(ev.user_id or ev.intent_token or ev.provider_payment_id)
    )

    if ev.status == "open":
        action_hints = []
        if can_classify_legacy:
            action_hints.append(
                "• <b>Учесть как рубли / Учесть как копейки</b> — уточнит единицы измерения старого платежа, чтобы статистика доходов была точной."
            )
        elif can_recover_normal:
            if ev.issue_type == "duplicate_order_paid_review":
                action_hints.append(
                    "• <b>Выдать дополнительный период по дублю</b> — добавит клиенту ещё один период подписки. "
                    "Если это ошибочное двойное списание, лучше верните деньги в кабинете провайдера и закройте запись."
                )
            else:
                action_hints.append(
                    "• <b>Восстановить и выдать доступ</b> — активирует оплаченный период без дублей (единый ключ с вебхуком)."
                )
        elif can_recover_override:
            action_hints.append(
                "• <b>Подтвердить расхождение и выдать доступ</b> — выдаст доступ по фактически полученной сумме в той же валюте после вашей проверки в кабинете провайдера."
            )
        elif ev.issue_type in BLOCKED_MISMATCH_ISSUES or has_intent_mismatch_conflict:
            action_hints.append(
                "• Автоматическое проведение по исходному заказу запрещено: не совпадает валюта, провайдер или клиент. "
                "Проверьте операцию в кабинете провайдера; при необходимости откройте карточку клиента или оформите возврат."
            )
        elif ev.issue_type in ("refund_partial_review", "refund_ambiguous_review", "refund_unmatched_review"):
            action_hints.append(
                "• Автоматический пересчёт доступа не выполнялся, чтобы случайно не отключить действующую подписку. "
                "Откройте карточку клиента и при необходимости скорректируйте срок доступа вручную, затем закройте эту запись."
            )
        elif ev.issue_type == "landing_refund_notice":
            action_hints.append(
                "• Это уведомление о возврате по покупке с лендинга (подписка в боте этим событием не меняется). "
                "Проверьте статус в кабинете и закройте запись."
            )
        elif not has_recovery_target and ev.issue_type not in NON_RECOVERABLE_ISSUES:
            action_hints.append(
                "• Автоматическое восстановление недоступно: не удалось определить клиента или тариф. "
                "Проверьте платёж в кабинете провайдера и при необходимости выдайте доступ вручную в карточке клиента."
            )
        elif ev.issue_type in NON_RECOVERABLE_ISSUES:
            action_hints.append(
                "• Восстановление недоступно: это событие не является подтверждённой действующей оплатой."
            )
        if can_record_refund:
            action_hints.append(
                "• <b>Зафиксировать возврат в боте</b> — <u>НЕ возвращает деньги</u> через Prodamus/Telegram "
                "(возврат средств нужно сделать в кабинете провайдера); в боте снимает только период этой операции "
                "(сохраняя другие оплаченные периоды) и сторнирует реферальную награду."
            )
        action_hints.append(
            "• <b>Закрыть без начисления</b> — переведёт запись в архив без изменения баланса и подписки."
        )
        text += "\n<b>Что можно сделать:</b>\n" + "\n".join(action_hints) + "\n"

    builder = InlineKeyboardBuilder()
    if ev.status == "open":
        if can_classify_legacy:
            rub_opt = float(ev.amount)
            minor_opt = float(ev.amount) / 100.0
            builder.row(InlineKeyboardButton(
                text=f"💰 Учесть как рубли ({rub_opt:.2f} руб.)",
                callback_data=f"confirm_admin_preconcile_legacyrub_{ev.id}_{page}{suffix}",
            ))
            builder.row(InlineKeyboardButton(
                text=f"🪙 Учесть как копейки ({minor_opt:.2f} руб.)",
                callback_data=f"confirm_admin_preconcile_legacyminor_{ev.id}_{page}{suffix}",
            ))
        elif can_recover_normal:
            recover_btn_text = (
                "✅ Выдать дополнительный период по дублю"
                if ev.issue_type == "duplicate_order_paid_review"
                else "✅ Восстановить и выдать доступ"
            )
            builder.row(InlineKeyboardButton(
                text=recover_btn_text,
                callback_data=f"confirm_admin_preconcile_recover_{ev.id}_{page}{suffix}",
            ))
        elif can_recover_override:
            builder.row(InlineKeyboardButton(
                text="⚠️ Подтвердить расхождение и выдать доступ",
                callback_data=f"confirm_admin_preconcile_recoveroverride_{ev.id}_{page}{suffix}",
            ))
        if can_record_refund:
            builder.row(InlineKeyboardButton(
                text="↩️ Зафиксировать возврат в боте (без возврата денег)",
                callback_data=f"confirm_admin_preconcile_refund_{ev.id}_{page}{suffix}",
            ))
        builder.row(InlineKeyboardButton(
            text="⚪️ Закрыть без начисления",
            callback_data=f"confirm_admin_preconcile_ignore_{ev.id}_{page}{suffix}",
        ))
    if user is not None:
        builder.row(InlineKeyboardButton(
            text="👤 Открыть карточку клиента",
            callback_data=f"admin_user_profile_{ev.user_id}",
        ))
    builder.row(InlineKeyboardButton(text="⬅️ К списку сверки", callback_data=f"admin_preconcile_{page}{suffix}"))
    await callback.message.edit_text(text, reply_markup=builder.as_markup(), parse_mode="HTML")
    await callback.answer()


@router.callback_query(F.data.startswith("confirm_admin_preconcile_"))
async def confirm_admin_reconciliation_action(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.PAYMENTS, state=state):
        return
    await _clear_admin_navigation_state(state)
    base_data, origin = _split_reconciliation_origin(callback.data)
    suffix = _RECONCILIATION_ORIGINS[origin][1]
    parts = base_data.split("_")
    try:
        action = parts[3]
        event_id = int(parts[4])
        page = int(parts[5]) if len(parts) > 5 else 0
    except (ValueError, IndexError):
        await callback.answer("Некорректный запрос.", show_alert=True)
        return

    async with async_session_maker() as session:
        ev = await session.get(PaymentReconciliationEvent, event_id)
        user = await session.get(User, ev.user_id) if (ev and ev.user_id) else None
        plan = await session.get(SubscriptionPlan, ev.plan_id) if (ev and ev.plan_id) else None
        intent = (
            await session.scalar(select(PaymentIntent).where(PaymentIntent.token == ev.intent_token))
            if (ev and ev.intent_token)
            else None
        )

    if not ev:
        await callback.answer("Событие сверки не найдено.", show_alert=True)
        return

    amt_str = f"{ev.amount:.2f} {ev.currency or 'RUB'}" if ev.amount is not None else "—"
    client_str = _format_reconciliation_client(user, ev.user_id)
    plan_str = _format_reconciliation_plan(plan, ev.plan_id, intent)
    header = (
        f"Событие #{event_id} · {html.escape(RECONCILIATION_ISSUE_LABELS.get(ev.issue_type, ev.issue_type))}\n"
        f"Клиент: {client_str}\n"
        f"Тариф: {plan_str}\n"
        f"Сумма: <b>{html.escape(amt_str)}</b>\n\n"
    )
    if intent is not None:
        expected_str = f"Ожидалось по заказу: <b>{intent.final_amount:.2f} {html.escape(intent.currency or 'RUB')}</b>.\n"
    elif plan is not None:
        expected_str = f"Стоимость тарифа: <b>{plan.price:.2f} RUB</b>.\n"
    else:
        expected_str = ""

    legacy_rub_val = f"{float(ev.amount or 0):.2f}"
    legacy_minor_val = f"{float(ev.amount or 0) / 100.0:.2f}"
    prompts = {
        "recover": (
            f"{header}{expected_str}"
            "Восстановить подтверждённый платёж и выдать клиенту доступ?\n"
            "Операция использует единый финансовый ключ с вебхуками и защищена от повторного начисления."
        ),
        "recoveroverride": (
            f"{header}{expected_str}"
            "⚠️ <b>Внимание: обнаружено расхождение условий заказа или суммы.</b>\n"
            "Подтвердите, что вы проверили фактическое поступление денег в кабинете провайдера "
            "и разрешаете выдать доступ с фиксацией фактически полученной суммы."
        ),
        "refund": (
            f"{header}"
            "⚠️ <b>Важно: это действие НЕ возвращает деньги через Prodamus или Telegram!</b> "
            "Возврат средств клиенту необходимо оформить вручную в кабинете платёжной системы.\n\n"
            "В боте будет зафиксирован возврат именно этой операции: пересчитается только её период доступа "
            "(другие оплаченные периоды клиента сохранятся) и сторнируется связанная реферальная награда."
        ),
        "ignore": (
            f"{header}"
            "Закрыть событие сверки без выдачи доступа и без каких-либо финансовых изменений?"
        ),
        "legacyrub": (
            f"{header}"
            f"Учесть этот исторический платёж в статистике как <b>{legacy_rub_val} руб.</b> (значение в базе указано в рублях)?"
        ),
        "legacyminor": (
            f"{header}"
            f"Учесть этот исторический платёж в статистике как <b>{legacy_minor_val} руб.</b> (значение в базе указано в копейках)?"
        ),
    }
    if action not in prompts:
        await callback.answer("Неизвестное действие.", show_alert=True)
        return

    await _ask_admin_confirmation(
        callback,
        prompts[action],
        f"confirmed_admin_preconcile_{action}_{event_id}_{page}{suffix}",
        f"admin_preconcile_view_{event_id}_{page}{suffix}",
    )


@router.callback_query(F.data.startswith("confirmed_admin_preconcile_"))
async def confirmed_admin_reconciliation_action(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.PAYMENTS, state=state):
        return
    await _clear_admin_navigation_state(state)
    base_data, origin = _split_reconciliation_origin(callback.data)
    parts = base_data.split("_")
    try:
        action = parts[3]
        event_id = int(parts[4])
        page = int(parts[5]) if len(parts) > 5 else 0
    except (ValueError, IndexError):
        await callback.answer("Некорректный запрос.", show_alert=True)
        return

    admin_id = callback.from_user.id
    if action in ("recover", "recoveroverride"):
        async with async_session_maker() as session:
            ok, msg = await recover_reconciliation_event(
                session,
                callback.bot,
                event_id=event_id,
                admin_id=admin_id,
                allow_mismatch_override=(action == "recoveroverride"),
            )
        payments_logger.info(
            "ADMIN_RECONCILE | admin_id=%s | action=%s | event_id=%s | ok=%s | result=%s",
            admin_id, action, event_id, ok, msg,
        )
        await callback.answer(msg[:190], show_alert=True)
    elif action in ("legacyrub", "legacyminor"):
        unit = "rub" if action == "legacyrub" else "minor"
        async with async_session_maker() as session:
            ok, msg = await classify_legacy_transaction_event(
                session,
                event_id=event_id,
                admin_id=admin_id,
                unit=unit,
            )
        payments_logger.info(
            "ADMIN_RECONCILE | admin_id=%s | action=%s | event_id=%s | ok=%s | result=%s",
            admin_id, action, event_id, ok, msg,
        )
        await callback.answer(msg[:190], show_alert=True)
    elif action == "refund":
        # 1. Validate issue eligibility & atomically claim event (prevents concurrent recover/refund races)
        async with async_session_maker() as session:
            ev = await session.get(PaymentReconciliationEvent, event_id)
            if not ev or ev.status != "open":
                await callback.answer("Запись уже обработана или не найдена.", show_alert=True)
                await _render_admin_reconciliation_list(callback, page, origin=origin, answer_callback=False)
                return
            if ev.provider == "landing" or ev.issue_type in NON_REFUND_ACTION_ISSUES:
                await callback.answer(
                    "Для этого события автоматическая фиксация возврата не применяется. "
                    "Проверьте подписку в карточке клиента и при необходимости закройте запись.",
                    show_alert=True,
                )
                await _render_admin_reconciliation_list(callback, page, origin=origin, answer_callback=False)
                return
            claimed = await claim_reconciliation_refund(session, event_id=event_id)
            if not claimed:
                await session.rollback()
                await callback.answer("Запись уже обрабатывается или закрыта другим администратором.", show_alert=True)
                await _render_admin_reconciliation_list(callback, page, origin=origin, answer_callback=False)
                return
            ev_provider = ev.provider
            ev_prodamus_order_id = ev.prodamus_order_id
            ev_provider_payment_id = ev.provider_payment_id
            ev_dedup_key = ev.event_dedup_key
            ev_user_id = ev.user_id
            ev_merchant_order_num = ev.merchant_order_num
            ev_intent_token = ev.intent_token
            ev_amount = ev.amount
            ev_currency = ev.currency or "RUB"
            await session.commit()

        # 2. Execute refund safely; restore 'open' if an unexpected error occurs
        client_notify_user_id = None
        client_notify_text = None
        try:
            async with async_session_maker() as session:
                refund_res = await process_payment_refund(
                    session,
                    provider=ev_provider,
                    payment_key=ev_prodamus_order_id or ev_provider_payment_id or ev_dedup_key,
                    user_id=ev_user_id,
                    prodamus_order_id=ev_prodamus_order_id,
                    merchant_order_num=ev_merchant_order_num,
                    intent_token=ev_intent_token,
                    amount=ev_amount,
                    currency=ev_currency,
                    reason=f"manual_refund_by_admin_{admin_id}",
                    revoke_access=True,
                )
                if refund_res.get("manual_review"):
                    if refund_res.get("reconciliation_id") == event_id:
                        await session.execute(
                            update(PaymentReconciliationEvent)
                            .where(PaymentReconciliationEvent.id == event_id)
                            .values(status="open", claimed_at=None)
                        )
                    else:
                        await resolve_reconciliation_event(
                            session,
                            event_id=event_id,
                            admin_id=admin_id,
                            new_status="resolved_ignored",
                            note=(
                                f"Переведено на ручную проверку админом {admin_id}: операция несопоставлена, "
                                "частична или неоднозначна — подписка клиента не изменена"
                            ),
                            allowed_from_statuses=("refunding", "open"),
                        )
                    alert_text = (
                        "Автоматический пересчёт не выполнен: операция несопоставлена, частична или неоднозначна. "
                        "Подписка клиента сохранена — проверьте её в карточке клиента."
                    )
                elif refund_res.get("already_processed"):
                    await resolve_reconciliation_event(
                        session,
                        event_id=event_id,
                        admin_id=admin_id,
                        new_status="resolved_refunded",
                        note=f"Возврат уже был учтён ранее (подтверждено админом {admin_id}, повторных изменений нет)",
                        allowed_from_statuses=("refunding", "open"),
                    )
                    alert_text = "Этот возврат уже был учтён ранее. Подписка и баланс клиента не изменились."
                elif refund_res.get("never_granted"):
                    await resolve_reconciliation_event(
                        session,
                        event_id=event_id,
                        admin_id=admin_id,
                        new_status="resolved_refunded",
                        note=(
                            f"Возврат зафиксирован в боте админом {admin_id}: "
                            "доступ по этому платежу не выдавался — текущая подписка клиента не изменена"
                        ),
                        allowed_from_statuses=("refunding", "open"),
                    )
                    alert_text = (
                        "Возврат зафиксирован в боте (деньги через провайдера не возвращаются). "
                        "Доступ по этому платежу не выдавался — текущая подписка клиента сохранена."
                    )
                    client_notify_user_id = refund_res.get("user_id")
                    client_notify_text = (
                        "ℹ️ Мы зафиксировали возврат по неактивированному платежу. "
                        "Если у тебя есть действующий доступ — он сохранён без изменений."
                    )
                else:
                    await resolve_reconciliation_event(
                        session,
                        event_id=event_id,
                        admin_id=admin_id,
                        new_status="resolved_refunded",
                        note=(
                            f"Возврат зафиксирован в боте админом {admin_id} "
                            f"(access_revoked={bool(refund_res.get('access_revoked'))}, "
                            f"other_paid_preserved={bool(refund_res.get('other_paid_preserved'))}, "
                            f"referral_reversed={bool(refund_res.get('referral_reversed'))})"
                        ),
                        allowed_from_statuses=("refunding", "open"),
                    )
                    client_notify_user_id = refund_res.get("user_id")
                    new_end = refund_res.get("new_end_date")
                    if refund_res.get("other_paid_preserved") and new_end:
                        alert_text = (
                            "Возврат зафиксирован в боте (деньги через провайдера не возвращаются). "
                            "Период этой операции снят, другие оплаченные периоды клиента сохранены."
                        )
                        client_notify_text = (
                            "ℹ️ По одному из твоих платежей зафиксирован возврат.\n\n"
                            "Остальные оплаченные периоды сохранены — твой доступ действует до "
                            f"<b>{format_msk(new_end, '%d.%m.%Y %H:%M')} МСК</b>."
                        )
                    elif refund_res.get("access_revoked"):
                        alert_text = (
                            "Возврат зафиксирован в боте (деньги через провайдера не возвращаются). "
                            "Доступ по этому платежу закрыт"
                            + (", реферальная награда сторнирована." if refund_res.get("referral_reversed") else ".")
                        )
                        client_notify_text = (
                            "ℹ️ По твоему платежу зафиксирован возврат, доступ по этому периоду закрыт.\n\n"
                            "Если у тебя остались вопросы, напиши в поддержку."
                        )
                    else:
                        alert_text = (
                            "Возврат зафиксирован в боте (деньги через провайдера не возвращаются). "
                            "Действующий доступ клиента не затронут"
                            + (", реферальная награда сторнирована." if refund_res.get("referral_reversed") else ".")
                        )
                await session.commit()
        except Exception as exc:
            payments_logger.exception("ADMIN_RECONCILE refund failed for event_id=%s: %s", event_id, exc)
            async with async_session_maker() as reset_session:
                await reset_session.execute(
                    update(PaymentReconciliationEvent)
                    .where(
                        PaymentReconciliationEvent.id == event_id,
                        PaymentReconciliationEvent.status == "refunding",
                    )
                    .values(status="open", claimed_at=None)
                )
                await reset_session.commit()
            await callback.answer(
                "Не удалось обработать возврат из-за технической ошибки. Попробуйте ещё раз.",
                show_alert=True,
            )
            await _render_admin_reconciliation_list(callback, page, origin=origin, answer_callback=False)
            return

        payments_logger.info(
            "ADMIN_RECONCILE | admin_id=%s | action=refund | event_id=%s | res=%s",
            admin_id, event_id, refund_res,
        )
        if client_notify_user_id and client_notify_text and getattr(callback, "bot", None) is not None:
            try:
                await callback.bot.send_message(client_notify_user_id, client_notify_text, parse_mode="HTML")
            except Exception:
                pass
        await callback.answer(alert_text[:190], show_alert=True)
    elif action == "ignore":
        async with async_session_maker() as session:
            ok = await resolve_reconciliation_event(
                session,
                event_id=event_id,
                admin_id=admin_id,
                new_status="resolved_ignored",
                note=f"Закрыто без начисления админом {admin_id}",
            )
            await session.commit()
        payments_logger.info(
            "ADMIN_RECONCILE | admin_id=%s | action=ignore | event_id=%s | ok=%s",
            admin_id, event_id, ok,
        )
        await callback.answer("Запись закрыта без финансовых изменений." if ok else "Запись уже обработана.", show_alert=True)
    else:
        await callback.answer("Неизвестное действие.", show_alert=True)
        return

    await _render_admin_reconciliation_list(callback, page, origin=origin, answer_callback=False)


async def _render_admin_reconciliation_list(
    callback: CallbackQuery,
    page: int = 0,
    *,
    origin: str = "settings",
    answer_callback: bool = True,
):
    page_size = 8
    back_callback, suffix = _RECONCILIATION_ORIGINS.get(origin, _RECONCILIATION_ORIGINS["settings"])
    async with async_session_maker() as session:
        total_open = await count_open_reconciliation_events(session)
        total_all = await session.scalar(select(func.count(PaymentReconciliationEvent.id))) or 0
        total_pages = max(1, math.ceil(total_all / page_size)) if total_all else 1
        page = max(0, min(page, total_pages - 1))
        events = (
            await session.execute(
                select(PaymentReconciliationEvent)
                .order_by(
                    case((PaymentReconciliationEvent.status == "open", 0), else_=1),
                    PaymentReconciliationEvent.id.desc(),
                )
                .offset(page * page_size)
                .limit(page_size)
            )
        ).scalars().all()

        uids = list({ev.user_id for ev in events if ev.user_id})
        pids = list({ev.plan_id for ev in events if ev.plan_id})
        users_map = (
            {u.id: u for u in (await session.scalars(select(User).where(User.id.in_(uids)))).all()}
            if uids
            else {}
        )
        plans_map = (
            {p.id: p for p in (await session.scalars(select(SubscriptionPlan).where(SubscriptionPlan.id.in_(pids)))).all()}
            if pids
            else {}
        )

    lines = [
        f"🔍 <b>Сверка платежей</b> (требуют решения: {total_open}, всего: {total_all})",
        "Здесь отображаются несопоставленные оплаты, расхождения сумм, поздние списания и возвраты.",
        "",
    ]
    builder = InlineKeyboardBuilder()
    status_icons = {
        "open": "🔴",
        "recovering": "⏳",
        "refunding": "⏳",
        "resolved_recovered": "✅",
        "resolved_refunded": "↩️",
        "resolved_ignored": "⚪️",
        "resolved_duplicate": "ℹ️",
    }
    for ev in events:
        marker = status_icons.get(ev.status, "•")
        amt = f"{ev.amount:.0f} {ev.currency or 'RUB'}" if ev.amount is not None else "—"
        issue_human = RECONCILIATION_ISSUE_LABELS.get(ev.issue_type, ev.issue_type)
        provider_human = _RECONCILIATION_PROVIDER_LABELS.get(ev.provider, ev.provider)
        user_obj = users_map.get(ev.user_id) if ev.user_id else None
        plan_obj = plans_map.get(ev.plan_id) if ev.plan_id else None
        client_short = (
            html.escape(user_obj.first_name or str(ev.user_id))
            if user_obj
            else (f"ID {ev.user_id}" if ev.user_id else "клиент не определён")
        )
        plan_short = f" · {html.escape(plan_obj.name)}" if (plan_obj and plan_obj.name) else ""
        lines.append(
            f"{marker} <b>#{ev.id}</b> · {html.escape(provider_human)} · {html.escape(amt)} · "
            f"{client_short}{plan_short}\n   <i>{html.escape(issue_human)}</i>"
        )
        btn_label = f"{marker} #{ev.id} · {amt} · {issue_human}"[:60]
        builder.row(InlineKeyboardButton(
            text=btn_label,
            callback_data=f"admin_preconcile_view_{ev.id}_{page}{suffix}",
        ))

    if not events:
        lines.append("Необработанных расхождений нет.")

    builder.row(*kb.standard_pagination_row(
        page,
        total_pages,
        lambda target: f"admin_preconcile_{target}{suffix}",
    ))
    builder.row(InlineKeyboardButton(text="⬅️ Назад", callback_data=back_callback))
    await callback.message.edit_text("\n".join(lines), reply_markup=builder.as_markup(), parse_mode="HTML")
    if answer_callback:
        await callback.answer()


@router.callback_query(F.data.startswith("admin_preconcile_"))
async def admin_reconciliation_list(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.PAYMENTS, state=state):
        return
    await _clear_admin_navigation_state(state)
    base_data, origin = _split_reconciliation_origin(callback.data)
    parts = base_data.split("_")
    page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
    await _render_admin_reconciliation_list(callback, page, origin=origin)


@router.callback_query(F.data.in_({"noop", "ignore"}))
async def noop_callback(callback: CallbackQuery):
    await callback.answer()


async def _render_admin_clients_list(
    callback: CallbackQuery,
    state: FSMContext,
    requested_page: int,
    context_value: str | None = None,
    parent_callback: str | None = None,
):
    context = await _load_admin_client_context(callback, context_value)
    if context_value and context is None:
        await callback.answer("Экран списка устарел. Откройте список клиентов заново.", show_alert=True)
        return
    await state.set_state(None)
    page = requested_page
    limit = 10
    offset = page * limit
    data = await state.get_data()
    search_query = (
        (context.search_query or "").strip()
        if context is not None
        else (data.get("client_search_query") or "").strip()
    )
    reset_callback = (
        context.reset_callback
        if context is not None
        else _admin_client_return_callback(data.get("admin_client_search_reset_callback"))
    )
    reset_query = (
        context.reset_query
        if context is not None
        else data.get("admin_client_search_reset_query")
    )
    parent_callback = _admin_client_parent_callback(
        context.parent_callback if context is not None else parent_callback
    )

    async with async_session_maker() as session:
        activity_union = union_all(
            select(User.id.label("u_id"), User.last_activity_at.label("ts")),
            select(User.id.label("u_id"), User.created_at.label("ts")),
            select(
                DBMessage.user_id.label("u_id"),
                func.max(DBMessage.timestamp).label("ts"),
            )
            .where(DBMessage.role == "user")
            .group_by(DBMessage.user_id),
            select(
                FunnelState.user_id.label("u_id"),
                FunnelState.last_user_action_at.label("ts"),
            ),
            select(
                JournalEntry.user_id.label("u_id"),
                func.max(JournalEntry.started_at).label("ts"),
            ).group_by(JournalEntry.user_id),
            select(
                JournalEntry.user_id.label("u_id"),
                func.max(JournalEntry.completed_at).label("ts"),
            ).group_by(JournalEntry.user_id),
            select(
                QuickNote.user_id.label("u_id"),
                func.max(QuickNote.created_at).label("ts"),
            ).group_by(QuickNote.user_id),
            select(
                TestAttempt.user_id.label("u_id"),
                func.max(TestAttempt.started_at).label("ts"),
            ).group_by(TestAttempt.user_id),
            select(
                TestAttempt.user_id.label("u_id"),
                func.max(TestAttempt.completed_at).label("ts"),
            ).group_by(TestAttempt.user_id),
        ).subquery("user_activity_union")

        activity_sq = (
            select(
                activity_union.c.u_id.label("u_id"),
                func.max(activity_union.c.ts).label("last_action_at"),
            )
            .group_by(activity_union.c.u_id)
            .subquery("user_last_action")
        )

        base_query = select(User).outerjoin(activity_sq, User.id == activity_sq.c.u_id)
        count_query = select(func.count(User.id))

        if search_query:
            search_filter = or_(
                User.first_name.ilike(f"%{search_query}%"),
                User.name.ilike(f"%{search_query}%"),
                User.username.ilike(f"%{search_query}%"),
                cast(User.id, String).ilike(f"%{search_query}%"),
            )
            base_query = base_query.where(search_filter)
            count_query = count_query.select_from(User).where(search_filter)
        else:
            count_query = count_query.select_from(User)

        total_users = await session.scalar(count_query)
        total_pages = max(1, (total_users + limit - 1) // limit)
        page = max(0, min(page, total_pages - 1))
        offset = page * limit

        crisis_first = case((User.crisis_detected_at.is_not(None), 0), else_=1).asc()
        null_action_last = case((activity_sq.c.last_action_at.is_(None), 1), else_=0).asc()
        users_result = await session.execute(
            base_query.order_by(
                crisis_first,
                null_action_last,
                activity_sq.c.last_action_at.desc(),
                User.id.desc(),
            )
            .limit(limit)
            .offset(offset)
        )
        users = users_result.scalars().all()

    current_callback = f"admin_clients_list_{page}"
    if not search_query or not reset_callback:
        reset_callback = current_callback
        reset_query = None
    context_token = await _create_admin_client_context(
        callback,
        return_callback=current_callback,
        search_query=search_query,
        reset_callback=reset_callback,
        reset_query=reset_query,
        parent_callback=parent_callback,
    )
    await state.update_data(
        admin_client_return_callback=current_callback,
        admin_client_parent_callback=parent_callback,
        client_search_query=search_query or None,
        admin_client_search_reset_callback=reset_callback if search_query else None,
        admin_client_search_reset_query=reset_query if search_query else None,
        admin_client_navigation_token=context_token,
    )

    if search_query:
        text = f"🔎 <b>Результаты поиска:</b> {html.escape(search_query)}\nНайдено: {total_users}\nСтраница {page + 1} из {total_pages}"
    else:
        text = f"👥 <b>Список клиентов ({total_users} чел.)</b>\nСтраница {page + 1} из {total_pages}"

    rendered = await send_smart_content(
        callback,
        text,
        None,
        kb.admin_clients_keyboard(
            users,
            page,
            total_pages,
            is_searching=bool(search_query),
            navigation_token=context_token,
        ),
    )
    await _bind_admin_client_context_message(context_token, callback, rendered)


@router.callback_query(F.data.startswith("admin_clients_list_"))
async def admin_clients_list(
    callback: CallbackQuery,
    state: FSMContext,
    parent_callback: str | None = None,
):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    parsed_callback = (0, None) if callback.data == "admin_section_clients" else _parse_admin_client_list_callback(callback.data)
    if parsed_callback is None:
        await callback.answer("Некорректная страница списка клиентов.", show_alert=True)
        return
    requested_page, context_value = parsed_callback
    state_data = await state.get_data()
    if parent_callback is None and callback.data in {"admin_section_clients", "admin_clients_list_0"}:
        parent_callback = "admin_panel"
    await _render_admin_clients_list(
        callback,
        state,
        requested_page,
        context_value,
        parent_callback or state_data.get("admin_client_parent_callback"),
    )


@router.callback_query(F.data.regexp(r"^admin_clients_back:clientctx_[0-9a-f]{16}$"))
async def admin_clients_back(callback: CallbackQuery, state: FSMContext):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    _, _, context_value = (callback.data or "").partition(":")
    context = await _load_admin_client_context(callback, context_value)
    if context is None:
        await callback.answer("Экран списка устарел. Откройте список клиентов заново.", show_alert=True)
        return
    parent_callback = _admin_client_parent_callback(context.parent_callback)
    await state.clear()
    if parent_callback == "admin_panel":
        await admin_panel_cb(callback, state=state)
        return
    if _parse_admin_client_list_callback(parent_callback) is not None:
        await admin_clients_list(
            callback.model_copy(update={"data": parent_callback}),
            state,
            parent_callback=parent_callback,
        )
        return
    await admin_panel_cb(callback, state=state)


@router.callback_query(F.data.startswith("view_client_"))
async def legacy_view_client(callback: CallbackQuery, state: FSMContext | None = None):
    try:
        user_id = int(callback.data.removeprefix("view_client_"))
    except (TypeError, ValueError):
        await callback.answer("Пользователь не найден.", show_alert=True)
        return
    await admin_user_profile(
        callback.model_copy(update={"data": f"admin_user_profile_{user_id}"}),
        state=state,
    )


@router.callback_query(F.data.regexp(r"^admin_clients_start_search(?::clientctx_[0-9a-f]{16})?$"))
async def start_client_search(callback: CallbackQuery, state: FSMContext):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    _, _, context_value = (callback.data or "").partition(":")
    context = await _load_admin_client_context(callback, context_value or None)
    if context_value and context is None:
        await callback.answer("Экран списка устарел. Откройте список клиентов заново.", show_alert=True)
        return
    state_data = await state.get_data()
    return_callback = (
        context.return_callback
        if context is not None
        else _admin_client_return_callback(state_data.get("admin_client_return_callback"))
    ) or "admin_clients_list_0"
    return_query = context.search_query if context is not None else (state_data.get("client_search_query") or None)
    parent_callback = _admin_client_parent_callback(
        context.parent_callback if context is not None else state_data.get("admin_client_parent_callback")
    )
    await state.set_state(AdminStates.search_client)
    await state.update_data(
        message_id_to_edit=callback.message.message_id,
        admin_client_search_input_return_callback=return_callback,
        admin_client_search_input_return_query=return_query,
        admin_client_parent_callback=parent_callback,
    )
    cancel_callback = (
        f"admin_clients_cancel_search:{context_value}"
        if context_value
        else return_callback
    )
    await callback.message.edit_text(
        "Введите имя, username или ID клиента для поиска:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="⬅️ Отмена поиска", callback_data=cancel_callback),
        ]]),
    )
    await callback.answer()


@router.message(AdminStates.search_client, F.text)
async def process_client_search(message: Message, state: FSMContext, bot: Bot):
    if not await is_admin_actor(message.from_user.id):
        return
    query = message.text.strip()
    data = await state.get_data()
    return_callback = _admin_client_return_callback(
        data.get("admin_client_search_input_return_callback")
    ) or _admin_client_return_callback(data.get("admin_client_return_callback")) or "admin_clients_list_0"
    return_query = data.get("admin_client_search_input_return_query")
    parent_callback = _admin_client_parent_callback(data.get("admin_client_parent_callback"))
    await state.update_data(
        client_search_query=query,
        admin_client_search_reset_callback=return_callback,
        admin_client_search_reset_query=return_query,
    )
    data = await state.get_data()
    message_id_to_edit = data.get("message_id_to_edit")
    await message.delete()
    await state.set_state(None)

    callback_mock = type("obj", (object,), {
        "message": type("obj", (object,), {
            "chat": message.chat,
            "bot": bot,
            "message_id": message_id_to_edit,
            "edit_text": lambda *args, **kwargs: bot.edit_message_text(chat_id=message.chat.id, message_id=message_id_to_edit, *args, **kwargs),
            "answer": lambda *args, **kwargs: bot.send_message(chat_id=message.chat.id, *args, **kwargs),
        }),
        "bot": bot,
        "data": "admin_clients_list_0",
        "from_user": message.from_user,
        "answer": lambda *args, **kwargs: None,
    })()

    await _render_admin_clients_list(callback_mock, state, 0, parent_callback=parent_callback)


@router.callback_query(F.data.regexp(r"^admin_clients_cancel_search(?::clientctx_[0-9a-f]{16})?$"))
async def cancel_client_search(callback: CallbackQuery, state: FSMContext):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    _, _, context_value = (callback.data or "").partition(":")
    context = await _load_admin_client_context(callback, context_value or None)
    if context_value and context is None:
        await callback.answer("Экран поиска устарел. Откройте список клиентов заново.", show_alert=True)
        return
    state_data = await state.get_data()
    return_callback = (
        context.return_callback
        if context is not None
        else _admin_client_return_callback(state_data.get("admin_client_search_input_return_callback"))
    ) or "admin_clients_list_0"
    return_query = context.search_query if context is not None else state_data.get("client_search_query")
    parent_callback = _admin_client_parent_callback(
        context.parent_callback if context is not None else state_data.get("admin_client_parent_callback")
    )
    await state.clear()
    await state.update_data(
        client_search_query=return_query or None,
        admin_client_search_reset_callback=(
            context.reset_callback if context is not None else None
        ),
        admin_client_search_reset_query=(
            context.reset_query if context is not None else None
        ),
        admin_client_parent_callback=parent_callback,
    )
    parsed_return = _parse_admin_client_list_callback(return_callback)
    await _render_admin_clients_list(
        callback,
        state,
        parsed_return[0] if parsed_return is not None else 0,
        parent_callback=parent_callback,
    )
    await callback.answer()


@router.callback_query(F.data.regexp(r"^admin_clients_reset_search(?::clientctx_[0-9a-f]{16})?$"))
async def reset_client_search(callback: CallbackQuery, state: FSMContext):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    _, _, context_value = (callback.data or "").partition(":")
    context = await _load_admin_client_context(callback, context_value or None)
    if context_value and context is None:
        await callback.answer("Экран списка устарел. Откройте список клиентов заново.", show_alert=True)
        return
    state_data = await state.get_data()
    return_callback = (
        context.reset_callback
        if context is not None
        else _admin_client_return_callback(state_data.get("admin_client_search_reset_callback"))
    ) or "admin_clients_list_0"
    return_query = context.reset_query if context is not None else None
    parent_callback = _admin_client_parent_callback(
        context.parent_callback if context is not None else state_data.get("admin_client_parent_callback")
    )
    await state.clear()
    await state.update_data(
        client_search_query=return_query,
        admin_client_search_reset_callback=None,
        admin_client_search_reset_query=None,
        admin_client_parent_callback=parent_callback,
    )
    parsed_return = _parse_admin_client_list_callback(return_callback)
    await _render_admin_clients_list(
        callback,
        state,
        parsed_return[0] if parsed_return is not None else 0,
        parent_callback=parent_callback,
    )
    await callback.answer()


@router.callback_query(F.data.startswith("admin_user_profile_"))
async def admin_user_profile(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    payload = callback.data.removeprefix("admin_user_profile_")
    user_id_raw, _, callback_return = payload.partition(":")
    client_context = await _load_admin_client_context(callback, callback_return)
    if _admin_client_context_token(callback_return) and client_context is None:
        await callback.answer("Экран списка устарел. Откройте список клиентов заново.", show_alert=True)
        return
    return_callback = (
        _admin_client_return_callback(client_context.return_callback)
        if client_context is not None
        else _admin_client_return_callback(callback_return)
    ) or "admin_clients_list_0"
    context_token = _admin_client_context_token(callback_return)
    if state is not None:
        state_data = await state.get_data()
        if client_context is None and not _admin_client_return_callback(callback_return):
            return_callback = _admin_client_return_callback(
                state_data.get("admin_client_return_callback")
            ) or return_callback
        await state.set_state(None)
        await state.update_data(
            admin_client_return_callback=return_callback,
            admin_client_parent_callback=_admin_client_parent_callback(
                client_context.parent_callback
                if client_context is not None
                else state_data.get("admin_client_parent_callback")
            ),
            client_search_query=(
                client_context.search_query
                if client_context is not None
                else state_data.get("client_search_query")
            ),
            admin_client_search_reset_callback=(
                client_context.reset_callback if client_context is not None
                else state_data.get("admin_client_search_reset_callback")
            ),
            admin_client_search_reset_query=(
                client_context.reset_query if client_context is not None
                else state_data.get("admin_client_search_reset_query")
            ),
            admin_client_navigation_token=(
                callback_return if client_context is not None else state_data.get("admin_client_navigation_token")
            ),
        )

    profile_return_callback = return_callback
    parsed_return = _parse_admin_client_list_callback(return_callback)
    if client_context is not None and context_token and parsed_return is not None:
        profile_return_callback = _admin_client_list_callback(
            parsed_return[0],
            callback_return,
        )

    try:
        user_id = int(user_id_raw)
    except ValueError:
        await callback.answer("Пользователь не найден", show_alert=True)
        return

    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if not user:
            await callback.answer("Пользователь не найден")
            return

        landing_total = await session.scalar(
            select(func.count(FunnelLanding.id)).where(FunnelLanding.user_id == user_id)
        )
        landing_paid = await session.scalar(
            select(func.count(FunnelLanding.id)).where(FunnelLanding.user_id == user_id, FunnelLanding.status == 'paid')
        )
        last_landing = await session.scalar(
            select(FunnelLanding).where(FunnelLanding.user_id == user_id).order_by(FunnelLanding.id.desc())
        )
        msg_count = await session.scalar(
            select(func.count(DBMessage.id)).where(DBMessage.user_id == user_id)
        )
        habit_count = await session.scalar(
            select(func.count(Habit.id)).where(Habit.user_id == user_id)
        )
        funnel_state = await session.get(FunnelState, user_id)

        reg_str = format_msk(user.created_at, "%d-%m-%Y %H:%M")
        username_txt = f"@{user.username}" if user.username else "нет"
        name_communication = user.name if user.name else "не задано"
        gender_txt = user.gender if user.gender else "не задан"
        sub_txt = format_msk(user.subscription_end, "%d-%m-%Y %H:%M") if user.subscription_end else "нет"
        funnel_stage_labels = {
            "idle": "Не запущена",
            "intro": "Старт воронки",
            "choice": "Выбор практики",
            "meditation_card": "Карточка практики",
            "listening": "Прослушивание практики",
            "waiting_reflection": "Ожидается ответ после практики",
            "post_analysis": "После AI-разбора",
            "vitaly_method": "Блок о методе Виталия",
            "strategy_offer": "Оффер стратегической сессии",
            "strategy_faq": "FAQ по сессии",
            "strategy_chat": "Диалог по сессии",
            "objection_chat": "Диалог по возражениям",
        }
        funnel_txt = funnel_stage_labels.get(funnel_state.stage, funnel_state.stage) if funnel_state else "нет"
        funnel_active = "да" if funnel_state and funnel_state.is_active else "нет"
        landing_status_labels = {"paid": "оплачено", "opened": "открыта", "failed": "не оплачена"}
        crisis_txt = (
            f"🚨 Кризисный флаг: активен с {format_msk(user.crisis_detected_at, '%d-%m-%Y %H:%M')}\n"
            if user.crisis_detected_at
            else "Кризисный флаг: нет\n"
        )

        text = (
            f"👤 <b>Карточка клиента</b>\n\n"
            f"ID клиента: <code>{user.id}</code>\n"
            f"Имя для общения: {name_communication}\n"
            f"Пол: {gender_txt}\n"
            f"Имя в Telegram: {user.first_name}\n"
            f"Ник в Telegram: {username_txt}\n"
            f"Дата регистрации: {reg_str}\n\n"
            f"💬 Сообщений: {msg_count or 0}\n"
            f"💰 Баланс: {user.balance}\n"
            f"📅 Подписка до: {sub_txt}\n"
            f"🔔 Напоминаний отправлено: {user.main_reminder_count}\n\n"
            f"🌀 Текущий этап сценария: {funnel_txt}\n"
            f"🌀 Сценарий активен: {funnel_active}\n"
            f"🎗 Привычек: {habit_count or 0}\n"
            f"🌐 Переходов на страницу оплаты: {landing_total or 0}\n"
            f"🌐 Оплат со страницы: {landing_paid or 0}\n"
            f"Последний статус заявки: {landing_status_labels.get(last_landing.status, last_landing.status) if last_landing else 'нет'}\n\n"
            f"{crisis_txt}"
            f"Заблокирован: {'да' if user.is_blocked else 'нет'}"
        )

        is_blocked = user.is_blocked
        crisis_detected = bool(user.crisis_detected_at)

    await send_smart_content(
        callback,
        text,
        None,
        kb.admin_user_profile_keyboard(
            user_id,
            is_blocked,
            crisis_detected,
            profile_return_callback,
            navigation_token=callback_return if client_context is not None else None,
        ),
    )


@router.callback_query(F.data.startswith("admin_block_toggle_"))
async def admin_block_toggle(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    if state is not None:
        await state.set_state(None)
    payload = callback.data.removeprefix("admin_block_toggle_")
    user_id_raw, _, context_value = payload.partition(":")
    client_context = await _load_admin_client_context(callback, context_value or None)
    if context_value and client_context is None:
        await callback.answer("Экран профиля устарел. Откройте список клиентов заново.", show_alert=True)
        return
    try:
        user_id = int(user_id_raw)
    except ValueError:
        await callback.answer("Пользователь не найден.", show_alert=True)
        return

    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user:
            user.is_blocked = not user.is_blocked
            await session.commit()

            status = "заблокирован" if user.is_blocked else "разблокирован"
            await callback.answer(f"Клиент {status}")

    new_cb = callback.model_copy(update={
        "data": f"admin_user_profile_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_profile(new_cb, state=state)


@router.callback_query(F.data.startswith("admin_crisis_clear_"))
async def admin_crisis_clear(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    if state is not None:
        await state.set_state(None)
    context_value = _admin_client_action_context(callback.data)
    client_context = await _load_admin_client_context(callback, context_value)
    if context_value and client_context is None:
        await callback.answer("Экран профиля устарел. Откройте список клиентов заново.", show_alert=True)
        return
    confirmed = callback.data.startswith("admin_crisis_clear_confirm_") or not isinstance(callback, CallbackQuery)
    prefix = (
        "admin_crisis_clear_confirm_"
        if callback.data.startswith("admin_crisis_clear_confirm_")
        else "admin_crisis_clear_"
    )
    user_id_raw = callback.data.removeprefix(prefix).split(":", 1)[0]
    try:
        user_id = int(user_id_raw)
    except ValueError:
        await callback.answer("Пользователь не найден.", show_alert=True)
        return
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if not user:
            await callback.answer("Пользователь не найден", show_alert=True)
            return
        if not confirmed:
            await _ask_admin_confirmation(
                callback,
                "Кризисный флаг будет снят вручную. После нового кризисного сигнала защита снова включится.",
                f"admin_crisis_clear_confirm_{user_id}{_admin_client_action_suffix(callback.data)}",
                f"admin_user_profile_{user_id}{_admin_client_action_suffix(callback.data)}",
            )
            return
        previous_crisis_at = user.crisis_detected_at
        user.crisis_detected_at = None
        await session.commit()
    clear_crisis_delivery_tracking(user_id)
    actor_role = await get_admin_role(callback.from_user.id)
    logger.warning(
        "crisis_flag_cleared_manually actor_id=%s actor_role=%s user_id=%s previous_crisis_at=%s trace_id=%s",
        callback.from_user.id,
        actor_role.value if actor_role else "unknown",
        user_id,
        previous_crisis_at.isoformat() if previous_crisis_at else "none",
        get_trace_id() or "-",
    )
    await callback.answer("Кризисный флаг снят вручную")
    await admin_user_profile(
        callback.model_copy(update={
            "data": f"admin_user_profile_{user_id}{_admin_client_action_suffix(callback.data)}",
        }),
        state=state,
    )


# ───── Меню сбросов клиента (для тестирования) ─────

_USER_RESET_LABELS = {
    "funnel": "состояние воронки",
    "dialog": "история диалога и активные сессии",
    "sub": "подписка клиента",
    "balance": "баланс клиента",
    "habits": "привычки и прогресс клиента",
    "remind": "счётчик напоминаний",
    "landing": "неоплаченные заявки на странице",
    "name": "имя и пол клиента",
    "full": "онбординг и тестовые данные клиента",
}


def _reset_user_id(data: str, kind: str) -> int:
    prefix = "ureset_confirmed_" if data.startswith("ureset_confirmed_") else "ureset_"
    return _admin_client_action_user_id(data, f"{prefix}{kind}_")


async def _reset_funnel_state(session, user_id: int):
    await session.execute(
        update(FunnelState).where(FunnelState.user_id == user_id).values(
            is_active=False, stage="idle", meditation_id=None, next_followup_at=None,
            reminder_count=0, last_ai_reply=None, completed_at=None, started_at=None,
            followup_sequence_anchor=None, stage_timeout_at=None, stage_timeout_sent=False,
            strategy_origin=None,
        )
    )


async def _reset_unpaid_landings(session, user_id: int):
    unpaid = (
        FunnelLanding.user_id == user_id,
        FunnelLanding.paid_at.is_(None),
        FunnelLanding.status != "paid",
        FunnelLanding.external_payment_id.is_(None),
    )
    await session.execute(
        delete(LandingNotificationClaim).where(
            LandingNotificationClaim.landing_id.in_(select(FunnelLanding.id).where(*unpaid))
        )
    )
    await session.execute(delete(FunnelLanding).where(*unpaid))


def _expire_client_subscription(user):
    user.subscription_end = None
    if user.subscription:
        user.subscription.end_date = min(user.subscription.end_date, msk_now())
        user.subscription.auto_renewal = False


async def _ensure_user_reset_confirmed(
    callback: CallbackQuery,
    kind: str,
    user_id: int,
    state: FSMContext | None = None,
) -> bool:
    await _clear_admin_navigation_state(state, preserve_client_context=True)
    if callback.data.startswith("ureset_confirmed_") or not isinstance(callback, CallbackQuery):
        return True
    await _ask_admin_confirmation(
        callback,
        f"Будет сброшено: <b>{_USER_RESET_LABELS[kind]}</b>. Действие нельзя отменить.",
        f"ureset_confirmed_{kind}_{user_id}",
        f"admin_user_resets_{user_id}",
    )
    return False

@router.callback_query(F.data.startswith("admin_user_resets_"))
async def admin_user_resets(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    context_value = _admin_client_action_context(callback.data)
    client_context = await _load_admin_client_context(callback, context_value)
    if context_value and client_context is None:
        await callback.answer("Экран профиля устарел. Откройте список клиентов заново.", show_alert=True)
        return
    await _clear_admin_navigation_state(state, preserve_client_context=True)

    try:
        user_id = int(callback.data.removeprefix("admin_user_resets_").split(":", 1)[0])
    except ValueError:
        await callback.answer("Пользователь не найден.", show_alert=True)
        return
    if state is not None and client_context is not None:
        await state.update_data(
            admin_client_return_callback=client_context.return_callback,
            admin_client_parent_callback=_admin_client_parent_callback(client_context.parent_callback),
            client_search_query=client_context.search_query,
            admin_client_search_reset_callback=client_context.reset_callback,
            admin_client_search_reset_query=client_context.reset_query,
            admin_client_navigation_token=context_value,
        )

    text = (
        f"🔄 <b>Сбросы для клиента</b> <code>{user_id}</code>\n\n"
        f"Здесь можно сбросить отдельные данные клиента, чтобы протестировать бота "
        f"с одного и того же аккаунта как будто с нуля.\n\n"
        f"<b>Что можно сбросить:</b>\n\n"
        f"🌀 <b>Воронка</b>\nСбрасывает состояние воронки гипносессий. "
        f"Клиент снова начнёт путь по воронке с самого начала.\n\n"
        f"💬 <b>Диалог</b>\nУдаляет всю историю переписки с ботом. "
        f"Бот «забудет» все прошлые сообщения клиента.\n\n"
        f"📅 <b>Подписка</b>\nСнимает активную подписку. "
        f"Клиент потеряет доступ к платному контенту (если режим подписки включён).\n\n"
        f"💰 <b>Баланс</b>\nОбнуляет баланс токенов. "
        f"В режиме оплаты за сообщения клиент не сможет писать, пока не пополнит.\n\n"
        f"🎗 <b>Привычки</b>\nУдаляет все привычки клиента и их прогресс.\n\n"
        f"🔔 <b>Напоминания</b>\nСбрасывает счётчик отправленных напоминаний. "
        f"Клиент снова получит первое напоминание.\n\n"
        f"🌐 <b>Страница оплаты</b>\nУдаляет неоплаченные заявки. Оплаченные заявки сохраняются.\n\n"
        f"👤 <b>Имя и пол</b>\nСбрасывает имя для общения и пол. "
        f"Бот заново спросит клиента как его зовут.\n\n"
        f"⚡️ <b>Полный сброс</b>\nНачинает знакомство с ботом заново и сбрасывает перечисленные данные. Оплаченная подписка и история платежей сохраняются."
    )

    builder = InlineKeyboardBuilder()
    reset_buttons = [
        ("🌀 Сбросить воронку", f"confirm_ureset_funnel_{user_id}{_admin_client_action_suffix(callback.data)}"),
        ("💬 Очистить диалог", f"confirm_ureset_dialog_{user_id}{_admin_client_action_suffix(callback.data)}"),
        ("📅 Сбросить подписку", f"confirm_ureset_sub_{user_id}{_admin_client_action_suffix(callback.data)}"),
        ("💰 Обнулить баланс", f"confirm_ureset_balance_{user_id}{_admin_client_action_suffix(callback.data)}"),
        ("🎗 Удалить привычки", f"confirm_ureset_habits_{user_id}{_admin_client_action_suffix(callback.data)}"),
        ("🔔 Сбросить напоминания", f"confirm_ureset_remind_{user_id}{_admin_client_action_suffix(callback.data)}"),
        ("🌐 Очистить лендинг", f"confirm_ureset_landing_{user_id}{_admin_client_action_suffix(callback.data)}"),
        ("👤 Сбросить имя и пол", f"confirm_ureset_name_{user_id}{_admin_client_action_suffix(callback.data)}"),
        ("⚡️ ПОЛНЫЙ СБРОС", f"confirm_ureset_full_{user_id}{_admin_client_action_suffix(callback.data)}"),
    ]
    role = await get_admin_role(callback.from_user.id)
    for text, callback_data in reset_buttons:
        permission = permission_for_callback(callback_data)
        if role is None or permission is None or role_has_permission(role, permission):
            builder.button(text=text, callback_data=callback_data)
    builder.button(
        text="⬅️ Назад",
        callback_data=f"admin_user_profile_{user_id}{_admin_client_action_suffix(callback.data)}",
    )
    builder.adjust(1)

    await send_smart_content(callback, text, None, builder.as_markup())


@router.callback_query(F.data.startswith("confirm_ureset_"))
async def confirm_user_reset(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    await _clear_admin_navigation_state(state, preserve_client_context=True)
    payload = callback.data.removeprefix("confirm_ureset_")
    payload_without_context = payload.split(":", 1)[0]
    kind, separator, user_id_raw = payload_without_context.rpartition("_")
    if not separator or kind not in _USER_RESET_LABELS:
        await callback.answer("Некорректный сброс.", show_alert=True)
        return
    try:
        user_id = int(user_id_raw)
    except ValueError:
        await callback.answer("Некорректный клиент.", show_alert=True)
        return
    await _ask_admin_confirmation(
        callback,
        f"Будет сброшено: <b>{_USER_RESET_LABELS[kind]}</b>. Действие нельзя отменить.",
        f"ureset_confirmed_{kind}_{user_id}{_admin_client_action_suffix(callback.data)}",
        f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    )


@router.callback_query(F.data.startswith("ureset_confirmed_"))
async def execute_confirmed_user_reset(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    await _clear_admin_navigation_state(state, preserve_client_context=True)
    payload = callback.data.removeprefix("ureset_confirmed_")
    payload_without_context = payload.split(":", 1)[0]
    kind, separator, user_id_raw = payload_without_context.rpartition("_")
    reset_handlers = {
        "funnel": ureset_funnel,
        "dialog": ureset_dialog,
        "sub": ureset_sub,
        "balance": ureset_balance,
        "habits": ureset_habits,
        "remind": ureset_remind,
        "landing": ureset_landing,
        "name": ureset_name,
        "full": ureset_full,
    }
    if not separator or kind not in reset_handlers:
        await callback.answer("Некорректный сброс.", show_alert=True)
        return
    try:
        user_id = int(user_id_raw)
    except ValueError:
        await callback.answer("Некорректный клиент.", show_alert=True)
        return
    await reset_handlers[kind](callback, state=state)


@router.callback_query(F.data.startswith("ureset_funnel_"))
async def ureset_funnel(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    user_id = _reset_user_id(callback.data, "funnel")
    if not await _ensure_user_reset_confirmed(callback, "funnel", user_id, state):
        return
    async with async_session_maker() as session:
        await _reset_funnel_state(session, user_id)
        await session.commit()
    await callback.answer("🌀 Воронка сброшена")
    new_cb = callback.model_copy(update={
        "data": f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_resets(new_cb, state=state)


@router.callback_query(F.data.startswith("ureset_dialog_"))
async def ureset_dialog(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.SYSTEM):
        return
    user_id = _reset_user_id(callback.data, "dialog")
    if not await _ensure_user_reset_confirmed(callback, "dialog", user_id, state):
        return
    async with async_session_maker() as session:
        # Delete conversation messages
        await session.execute(delete(DBMessage).where(DBMessage.user_id == user_id))

        # Clear UserTopicSession rows so Preserve cannot reopen old active IDs
        await session.execute(delete(UserTopicSession).where(UserTopicSession.user_id == user_id))

        # Clear active transient dialogue/test state that should not survive
        await session.execute(delete(TestSession).where(TestSession.user_id == user_id))
        await session.execute(delete(PendingAiFlow).where(PendingAiFlow.user_id == user_id))

        # Clear active in-progress claims
        await session.execute(
            delete(SummaryClaim).where(
                SummaryClaim.user_id == user_id,
                SummaryClaim.status == "in_progress",
            )
        )
        await session.execute(
            delete(PreTestClaim).where(
                PreTestClaim.user_id == user_id,
                PreTestClaim.status == "in_progress",
            )
        )

        user = await session.get(User, user_id)
        if user:
            user.current_topic_slug = None
            # DO NOT lower user.current_dialogue_id if dialogue-scoped records remain.
            # Monotonic counter stays at high-water mark so future allocations receive fresh ID.

        # Preserve TestAttempt audit trail on ordinary dialog reset, but mark in-progress attempt abandoned
        await session.execute(
            update(TestAttempt)
            .where(
                TestAttempt.user_id == user_id,
                TestAttempt.status == "in_progress",
            )
            .values(
                status="abandoned",
                completed_at=msk_now(),
            )
        )
        # Clear quick-note dialogue/handoff pointers referencing deleted DBMessage rows
        await session.execute(
            delete(JournalAiOperation).where(
                JournalAiOperation.user_id == user_id,
                or_(
                    JournalAiOperation.operation_key.like("quick_note_msg:%"),
                    JournalAiOperation.operation_key.like("quick_note_handoff:%"),
                ),
            )
        )
        # Clear persisted FSM state rows for target user so stale chatting/test states do not survive reset
        await session.execute(
            delete(FSMStateRecord).where(FSMStateRecord.key.like(f"%:{user_id}:{user_id}"))
        )
        await session.commit()

    # Also clear in-memory/active FSM storage for target user if accessible
    if state is not None and getattr(state, "storage", None) is not None:
        bot_id = getattr(getattr(callback, "bot", None), "id", None) or getattr(getattr(state, "key", None), "bot_id", None)
        if bot_id is not None:
            try:
                target_key = StorageKey(bot_id=bot_id, chat_id=user_id, user_id=user_id)
                await state.storage.set_state(target_key, None)
                await state.storage.set_data(target_key, {})
            except Exception as fsm_exc:
                logger.warning("Failed to clear live FSM state for reset user_id=%s: %s", user_id, type(fsm_exc).__name__)
    await callback.answer("💬 Диалог очищен")
    new_cb = callback.model_copy(update={
        "data": f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_resets(new_cb, state=state)


@router.callback_query(F.data.startswith("ureset_sub_"))
async def ureset_sub(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    user_id = _reset_user_id(callback.data, "sub")
    if not await _ensure_user_reset_confirmed(callback, "sub", user_id, state):
        return
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user:
            _expire_client_subscription(user)
        await session.commit()
    await callback.answer("📅 Подписка сброшена")
    new_cb = callback.model_copy(update={
        "data": f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_resets(new_cb, state=state)


@router.callback_query(F.data.startswith("ureset_balance_"))
async def ureset_balance(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    user_id = _reset_user_id(callback.data, "balance")
    if not await _ensure_user_reset_confirmed(callback, "balance", user_id, state):
        return
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user:
            user.balance = 0.0
            user.low_balance_notified = False
        await session.commit()
    await callback.answer("💰 Баланс обнулён")
    new_cb = callback.model_copy(update={
        "data": f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_resets(new_cb, state=state)


@router.callback_query(F.data.startswith("ureset_habits_"))
async def ureset_habits(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.SYSTEM):
        return
    user_id = _reset_user_id(callback.data, "habits")
    if not await _ensure_user_reset_confirmed(callback, "habits", user_id, state):
        return
    async with async_session_maker() as session:
        await session.execute(delete(Habit).where(Habit.user_id == user_id))
        await session.commit()
    await callback.answer("🎗 Привычки удалены")
    new_cb = callback.model_copy(update={
        "data": f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_resets(new_cb, state=state)


@router.callback_query(F.data.startswith("ureset_remind_"))
async def ureset_remind(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    user_id = _reset_user_id(callback.data, "remind")
    if not await _ensure_user_reset_confirmed(callback, "remind", user_id, state):
        return
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user:
            user.main_reminder_count = 0
            user.next_main_reminder_at = None
        await session.commit()
    await callback.answer("🔔 Напоминания сброшены")
    new_cb = callback.model_copy(update={
        "data": f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_resets(new_cb, state=state)


@router.callback_query(F.data.startswith("ureset_landing_"))
async def ureset_landing(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    user_id = _reset_user_id(callback.data, "landing")
    if not await _ensure_user_reset_confirmed(callback, "landing", user_id, state):
        return
    async with async_session_maker() as session:
        await _reset_unpaid_landings(session, user_id)
        await session.commit()
    await callback.answer("🌐 Лендинг очищен")
    new_cb = callback.model_copy(update={
        "data": f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_resets(new_cb, state=state)


@router.callback_query(F.data.startswith("ureset_name_"))
async def ureset_name(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    user_id = _reset_user_id(callback.data, "name")
    if not await _ensure_user_reset_confirmed(callback, "name", user_id, state):
        return
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user:
            user.name = None
            user.gender = None
        await session.commit()
    await callback.answer("👤 Имя и пол сброшены")
    new_cb = callback.model_copy(update={
        "data": f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_resets(new_cb, state=state)


@router.callback_query(F.data.startswith("ureset_full_"))
async def ureset_full(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    user_id = _reset_user_id(callback.data, "full")
    if not await _ensure_user_reset_confirmed(callback, "full", user_id, state):
        return
    async with async_session_maker() as session:
        # Воронка
        await _reset_funnel_state(session, user_id)

        # V6 dialogue-scoped records cleanup to prevent collisions when resetting counter to 1
        await session.execute(delete(UserTopicSession).where(UserTopicSession.user_id == user_id))
        await session.execute(delete(PendingAiFlow).where(PendingAiFlow.user_id == user_id))
        await session.execute(delete(PreTestClaim).where(PreTestClaim.user_id == user_id))
        await session.execute(delete(TopicPrerecordedDelivery).where(TopicPrerecordedDelivery.user_id == user_id))
        await session.execute(delete(SummaryClaim).where(SummaryClaim.user_id == user_id))
        await session.execute(delete(SessionSummary).where(SessionSummary.user_id == user_id))
        await session.execute(delete(TestSession).where(TestSession.user_id == user_id))
        await session.execute(delete(TestAttempt).where(TestAttempt.user_id == user_id))

        # Диалог
        await session.execute(delete(DBMessage).where(DBMessage.user_id == user_id))

        # Дневник и оперативные заметки (JournalAnswer удаляется первым по FK -> JournalEntry)
        user_entry_ids = (
            await session.scalars(select(JournalEntry.id).where(JournalEntry.user_id == user_id))
        ).all()
        if user_entry_ids:
            await session.execute(delete(JournalAnswer).where(JournalAnswer.entry_id.in_(user_entry_ids)))
        await session.execute(delete(JournalEntry).where(JournalEntry.user_id == user_id))
        await session.execute(delete(JournalReward).where(JournalReward.user_id == user_id))
        await session.execute(delete(JournalAiOperation).where(JournalAiOperation.user_id == user_id))
        await session.execute(delete(JournalSettings).where(JournalSettings.user_id == user_id))
        await session.execute(delete(QuickNote).where(QuickNote.user_id == user_id))
        await session.execute(
            delete(FSMStateRecord).where(FSMStateRecord.key.like(f"%:{user_id}:{user_id}"))
        )

        # Привычки
        await session.execute(delete(Habit).where(Habit.user_id == user_id))

        # Лендинг
        await _reset_unpaid_landings(session, user_id)

        # Пользователь
        user = await session.get(User, user_id)
        if user:
            user.name = None
            user.gender = None
            user.age = None
            user.welcome_shown_at = None
            user.ai_disclaimer_shown = False
            user.ai_disclaimer_accepted_at = None
            user.ai_disclaimer_version = 0
            user.journal_points = 0
            await session.execute(delete(AiDisclaimerClaim).where(AiDisclaimerClaim.user_id == user_id))
            if user.subscription and user.subscription.payment_provider in {"Trial Welcome", "Trial Promo"}:
                _expire_client_subscription(user)
            user.balance = 0.0
            user.low_balance_notified = False
            user.main_reminder_count = 0
            user.next_main_reminder_at = None
            user.current_dialogue_id = 1
            user.current_topic_slug = None

        await session.commit()
    if state is not None:
        client_key = StorageKey(bot_id=state.key.bot_id, chat_id=user_id, user_id=user_id)
        await FSMContext(storage=state.storage, key=client_key).clear()
    await callback.answer("⚡️ Полный сброс выполнен!")
    new_cb = callback.model_copy(update={
        "data": f"admin_user_resets_{user_id}{_admin_client_action_suffix(callback.data)}",
    })
    await admin_user_resets(new_cb, state=state)


@router.callback_query(F.data.startswith("admin_history_view_"))
async def admin_history_view(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    context_value = _admin_client_action_context(callback.data)
    client_context = await _load_admin_client_context(callback, context_value)
    if context_value and client_context is None:
        await callback.answer("Экран истории устарел. Откройте список клиентов заново.", show_alert=True)
        return
    await _clear_admin_navigation_state(state, preserve_client_context=True)
    parts = callback.data.split(":", 1)[0].split("_")
    user_id = int(parts[3])
    requested_page = int(parts[4])
    if state is not None and client_context is not None:
        await state.update_data(
            admin_client_return_callback=client_context.return_callback,
            admin_client_parent_callback=_admin_client_parent_callback(client_context.parent_callback),
            client_search_query=client_context.search_query,
            admin_client_search_reset_callback=client_context.reset_callback,
            admin_client_search_reset_query=client_context.reset_query,
            admin_client_navigation_token=context_value,
        )

    limit = 5
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user is None:
            await callback.answer("Пользователь не найден.", show_alert=True)
            return
        total_msgs = await session.scalar(
            select(func.count(DBMessage.id)).where(DBMessage.user_id == user_id)
        )
        total_pages = max(1, (total_msgs + limit - 1) // limit)
        page = max(0, min(requested_page, total_pages - 1))
        messages_res = await session.execute(
            select(DBMessage)
            .where(DBMessage.user_id == user_id)
            .order_by(DBMessage.id.asc())
            .limit(limit)
            .offset(page * limit)
        )
        messages = messages_res.scalars().all()
    text_header = f"📜 <b>История клиента:</b> {html.escape(str(user.first_name or ''))} ({user.id})\n\n"
    content_text = text_header

    current_dialogue = None

    for m in messages:
        if m.dialogue_id != current_dialogue:
            content_text += f"--- <b>Диалог №{m.dialogue_id}</b> ---\n\n"
            current_dialogue = m.dialogue_id

        time_str = format_msk(m.timestamp, "%d-%m-%Y %H:%M")

        role_icon = "👤 (Клиент)" if m.role == 'user' else "🤖 (Бот)"

        msg_block = f"{role_icon} [{time_str}]:\n{html.escape(str(m.content))}\n"

        if len(content_text) + len(msg_block) > 4000:
            content_text += "\n<i>... (часть сообщений не влезла, листайте дальше) ...</i>"
            break

        content_text += msg_block

    if not messages:
        content_text += "История пуста."

    await send_smart_content(
        callback,
        content_text,
        None,
        kb.admin_history_keyboard(user_id, page, total_pages, navigation_token=context_value),
    )


@router.callback_query(F.data.startswith("admin_history_download_"))
async def admin_history_download(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    context_value = _admin_client_action_context(callback.data)
    client_context = await _load_admin_client_context(callback, context_value)
    if context_value and client_context is None:
        await callback.answer("Экран истории устарел. Откройте список клиентов заново.", show_alert=True)
        return
    await _clear_admin_navigation_state(state, preserve_client_context=True)
    user_id = _admin_client_action_user_id(callback.data, "admin_history_download_")
    if state is not None and client_context is not None:
        await state.update_data(
            admin_client_return_callback=client_context.return_callback,
            admin_client_parent_callback=_admin_client_parent_callback(client_context.parent_callback),
            client_search_query=client_context.search_query,
            admin_client_search_reset_callback=client_context.reset_callback,
            admin_client_search_reset_query=client_context.reset_query,
            admin_client_navigation_token=context_value,
        )

    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user is None:
            await callback.answer("Пользователь не найден.", show_alert=True)
            return
        messages_res = await session.execute(
            select(DBMessage).where(DBMessage.user_id == user_id).order_by(DBMessage.id.asc())
        )
        messages = messages_res.scalars().all()

    username_txt = f"@{user.username}" if user.username else "Нет"

    file_content = (
        f"История диалога с клиентом: {user.first_name} ({username_txt}, ID: {user.id})\n"
        f"==================================================\n\n"
    )

    current_dialogue = None

    for m in messages:
        if m.dialogue_id != current_dialogue:
            file_content += f"\n==================== ДИАЛОГ №{m.dialogue_id} ====================\n\n"
            current_dialogue = m.dialogue_id

        time_str = format_msk(m.timestamp, "%d-%m-%Y %H:%M:%S")

        topic_name = "Общий режим"
        if m.topic_slug:
            if m.topic_slug == 'diagnostics':
                topic_name = "Диагностика"
            elif m.topic_slug == 'free_session':
                topic_name = "Свободная сессия"
            elif m.topic_slug == 'express':
                topic_name = "Экспресс"
            elif m.topic_slug == 'journal':
                topic_name = "Дневник"
            elif m.topic_slug == 'habits':
                topic_name = "Привычки"
            else:
                topic_name = m.topic_slug

        role_str = "Клиент" if m.role == 'user' else "Бот"

        file_content += (
            f"[{time_str}] (Тема: {topic_name}) {role_str}:\n"
            f"{m.content}\n\n"
            f"----------------------------------------\n\n"
        )

    file_data = file_content.encode('utf-8')
    input_file = BufferedInputFile(file_data, filename=f"history_{user.id}.txt")

    await callback.message.answer_document(
        input_file,
        caption=f"📄 Полная история: <b>{html.escape(str(user.first_name or ''))}</b>",
        parse_mode='HTML',
    )
    await callback.answer()


# ───── Настройки напоминаний неактивным ─────

@router.callback_query(F.data == "admin_reminders_settings")
async def admin_reminders_settings(
    event,
    state: FSMContext | None = None,
    answer_callback: bool = True,
):
    if not await require_permission(event, AdminPermission.SYSTEM, state=state):
        return
    await _clear_admin_navigation_state(state)

    async with async_session_maker() as session:
        conf = await session.get(BotConfig, 1)
        if not conf:
            conf = BotConfig(id=1)
            session.add(conf)
            await session.commit()
        first_item = await session.get(Content, "main_reminder_first")
        common_item = await session.get(Content, "main_reminder_common")

    first_text = (
        (first_item.text_content or "").strip()
        if first_item and first_item.text_content
        else DEFAULT_MAIN_REMINDER_FIRST_TEXT
    )
    common_text = (
        (common_item.text_content or "").strip()
        if common_item and common_item.text_content
        else DEFAULT_MAIN_REMINDER_COMMON_TEXT
    )
    enabled_text = "✅ Включены" if conf.main_reminders_enabled else "❌ Выключены"
    text = (
        "🔔 <b>Напоминания неактивным пользователям</b>\n\n"
        f"• <b>Статус:</b> {enabled_text}\n"
        f"• <b>Первое напоминание:</b> через <b>{conf.main_first_reminder_hours} ч.</b> после последнего действия\n"
        f"• <b>Повторные напоминания:</b> каждые <b>{conf.main_next_reminder_hours} ч.</b>, если человек не ответил\n\n"
        "<b>Как это работает:</b>\n"
        "Если пользователь давно не писал и не нажимал кнопки, бот мягко напомнит о себе. "
        "Если напоминания выключены, неактивным пользователям ничего не отправляется.\n\n"
        f"<b>Текущий текст первого напоминания:</b>\n{truncate_html_preview(first_text, max_length=280)}\n\n"
        f"<b>Текущий текст повторного напоминания:</b>\n{truncate_html_preview(common_text, max_length=280)}\n\n"
        "<i>Тексты можно редактировать здесь или в разделе «Контент» → «Главное меню / Старт».</i>"
    )

    builder = InlineKeyboardBuilder()
    toggle_text = "❌ Выключить напоминания" if conf.main_reminders_enabled else "✅ Включить напоминания"
    builder.button(text=toggle_text, callback_data="admin_toggle_reminders")
    builder.button(
        text=f"⏱ Первое напоминание ({conf.main_first_reminder_hours} ч.)",
        callback_data="admin_set_reminder_first",
    )
    builder.button(
        text=f"⏱ Повторные напоминания ({conf.main_next_reminder_hours} ч.)",
        callback_data="admin_set_reminder_next",
    )
    builder.button(
        text="✏️ Текст первого напоминания",
        callback_data="edit_cont_main:main_reminder_first:admin_reminders_settings",
    )
    builder.button(
        text="✏️ Текст повторного напоминания",
        callback_data="edit_cont_main:main_reminder_common:admin_reminders_settings",
    )
    builder.button(text="⬅️ Назад", callback_data="admin_section_automation")
    builder.adjust(1)

    await send_smart_content(event, text, None, builder.as_markup())
    if answer_callback and isinstance(event, CallbackQuery):
        await event.answer()


@router.callback_query(F.data == "admin_toggle_reminders")
async def admin_toggle_reminders(callback: CallbackQuery, state: FSMContext | None = None):
    if not await require_permission(callback, AdminPermission.SYSTEM, state=state):
        return
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        conf = await session.get(BotConfig, 1)
        if not conf:
            conf = BotConfig(id=1)
            session.add(conf)
        conf.main_reminders_enabled = not conf.main_reminders_enabled
        new_state = conf.main_reminders_enabled
        await session.commit()
    await callback.answer("✅ Включены" if new_state else "❌ Выключены")
    await admin_reminders_settings(callback, state=state, answer_callback=False)


@router.callback_query(F.data == "admin_set_reminder_first")
async def admin_set_reminder_first(callback: CallbackQuery, state: FSMContext):
    if not await require_permission(callback, AdminPermission.SYSTEM, state=state):
        return
    await state.clear()
    await state.set_state(AdminStates.set_reminder_first_hours)
    async with async_session_maker() as session:
        conf = await session.get(BotConfig, 1)
        current_hours = conf.main_first_reminder_hours if conf else 24
    await callback.answer()

    msg = await callback.message.answer(
        "⏱ <b>Первое напоминание неактивным</b>\n\n"
        f"Текущее значение: <b>{current_hours} ч.</b>\n\n"
        "Через сколько часов после последнего действия пользователя отправить первое напоминание?\n"
        "Введите целое число (например, <code>24</code> — через сутки неактивности) или нажмите «❌ Отмена»:",
        reply_markup=_cancel_keyboard("admin_reminders_settings"),
        parse_mode='HTML',
    )
    await state.update_data(last_msg_id=getattr(msg, "message_id", None))


@router.message(AdminStates.set_reminder_first_hours, ~F.text.startswith("/"))
async def save_reminder_first_hours(message: Message, state: FSMContext, bot: Bot):
    if await state.get_state() != AdminStates.set_reminder_first_hours.state:
        return
    if not await require_permission(message, AdminPermission.SYSTEM, state=state):
        return
    try:
        hours = int((message.text or "").strip())
        if hours < 1:
            await message.answer(
                "Минимум 1 час. Введите целое число от 1 или нажмите «❌ Отмена»:",
                reply_markup=_cancel_keyboard("admin_reminders_settings"),
            )
            return
        async with async_session_maker() as session:
            conf = await session.get(BotConfig, 1)
            if not conf:
                conf = BotConfig(id=1)
                session.add(conf)
            conf.main_first_reminder_hours = hours
            await session.commit()
        await state.clear()
        asyncio.create_task(send_temp_notification(bot, message.chat.id, f"✅ Первое напоминание: через {hours} ч. неактивности"))
        await admin_reminders_settings(message)
    except ValueError:
        await message.answer(
            "Нужно целое число (например, 24). Попробуйте ещё раз или нажмите «❌ Отмена»:",
            reply_markup=_cancel_keyboard("admin_reminders_settings"),
        )


@router.callback_query(F.data == "admin_set_reminder_next")
async def admin_set_reminder_next(callback: CallbackQuery, state: FSMContext):
    if not await require_permission(callback, AdminPermission.SYSTEM, state=state):
        return
    await state.clear()
    await state.set_state(AdminStates.set_reminder_next_hours)
    async with async_session_maker() as session:
        conf = await session.get(BotConfig, 1)
        current_hours = conf.main_next_reminder_hours if conf else 48
    await callback.answer()

    msg = await callback.message.answer(
        "⏱ <b>Повторные напоминания неактивным</b>\n\n"
        f"Текущее значение: <b>{current_hours} ч.</b>\n\n"
        "С каким интервалом (в часах) отправлять последующие напоминания, если пользователь так и не вернулся?\n"
        "Введите целое число (например, <code>48</code> — раз в двое суток) или нажмите «❌ Отмена»:",
        reply_markup=_cancel_keyboard("admin_reminders_settings"),
        parse_mode='HTML',
    )
    await state.update_data(last_msg_id=getattr(msg, "message_id", None))


@router.message(AdminStates.set_reminder_next_hours, ~F.text.startswith("/"))
async def save_reminder_next_hours(message: Message, state: FSMContext, bot: Bot):
    if await state.get_state() != AdminStates.set_reminder_next_hours.state:
        return
    if not await require_permission(message, AdminPermission.SYSTEM, state=state):
        return
    try:
        hours = int((message.text or "").strip())
        if hours < 1:
            await message.answer(
                "Минимум 1 час. Введите целое число от 1 или нажмите «❌ Отмена»:",
                reply_markup=_cancel_keyboard("admin_reminders_settings"),
            )
            return
        async with async_session_maker() as session:
            conf = await session.get(BotConfig, 1)
            if not conf:
                conf = BotConfig(id=1)
                session.add(conf)
            conf.main_next_reminder_hours = hours
            await session.commit()
        await state.clear()
        asyncio.create_task(send_temp_notification(bot, message.chat.id, f"✅ Повторные напоминания: каждые {hours} ч."))
        await admin_reminders_settings(message)
    except ValueError:
        await message.answer(
            "Нужно целое число (например, 48). Попробуйте ещё раз или нажмите «❌ Отмена»:",
            reply_markup=_cancel_keyboard("admin_reminders_settings"),
        )


# ───── Настройки напоминаний о привычках (из Автоматизаций) ─────

@router.callback_query(F.data == "admin_habit_reminders")
async def admin_habit_reminders(
    event,
    state: FSMContext | None = None,
    answer_callback: bool = True,
):
    if not await require_permission(event, AdminPermission.SYSTEM, state=state):
        return
    await _clear_admin_navigation_state(state)

    async with async_session_maker() as session:
        conf = await session.get(HabitConfig, 1)
        if not conf:
            conf = HabitConfig(id=1)
            session.add(conf)
            await session.commit()
        reminder_item = await session.get(Content, "habit_reminder_text")
        active_habits_count = (
            await session.scalar(
                select(func.count(Habit.id)).where(Habit.user_id.is_not(None), Habit.is_active == True)
            )
        ) or 0

    reminder_text = (
        (reminder_item.text_content or "").strip()
        if reminder_item and reminder_item.text_content
        else DEFAULT_HABIT_REMINDER_TEXT
    )
    broken_text = (
        (conf.broken_streak_message or "").strip()
        if conf and conf.broken_streak_message
        else DEFAULT_HABIT_BROKEN_STREAK_MESSAGE
    )

    text = (
        "🧘 <b>Напоминания о привычках</b>\n\n"
        "Каждый день в выбранное пользователем время (с учётом его часового пояса) "
        "бот напоминает отметить привычку.\n\n"
        f"• <b>Окно выполнения:</b> {conf.time_window_minutes} мин. после напоминания\n"
        f"• <b>Активных привычек у пользователей:</b> {active_habits_count}\n\n"
        f"<b>Текущий текст напоминания:</b>\n{truncate_html_preview(reminder_text, max_length=420)}\n\n"
        f"<b>Текст при прерванной серии:</b>\n{truncate_html_preview(broken_text, max_length=420)}\n\n"
        "<i>Изменения применяются сразу и синхронизируются с разделом «Контент и программы» → «Привычки».</i>"
    )

    builder = InlineKeyboardBuilder()
    builder.button(
        text="✏️ Текст напоминания о привычке",
        callback_data="edit_cont_habits:habit_reminder_text:admin_habit_reminders",
    )
    builder.button(
        text=f"⏳ Окно выполнения ({conf.time_window_minutes} мин.)",
        callback_data="set_game_window:admin_habit_reminders",
    )
    builder.button(
        text="💔 Текст при прерванной серии",
        callback_data="set_game_broken_msg:admin_habit_reminders",
    )
    builder.button(text="⬅️ Назад", callback_data="admin_section_automation")
    builder.adjust(1)

    await send_smart_content(event, text, None, builder.as_markup())
    if answer_callback and isinstance(event, CallbackQuery):
        await event.answer()


# ───── Настройки напоминаний о дневнике (из Автоматизаций) ─────

@router.callback_query(F.data == "admin_journal_reminders")
async def admin_journal_reminders(
    event,
    state: FSMContext | None = None,
    answer_callback: bool = True,
):
    if not await require_permission(event, AdminPermission.SYSTEM, state=state):
        return
    await _clear_admin_navigation_state(state)

    async with async_session_maker() as session:
        reminder_item = await session.get(Content, "journal_reminder_text")
        enabled_users_count = (
            await session.scalar(
                select(func.count(JournalSettings.user_id)).where(JournalSettings.reminders_enabled == True)
            )
        ) or 0

    reminder_text = (
        (reminder_item.text_content or "").strip()
        if reminder_item and reminder_item.text_content
        else DEFAULT_JOURNAL_REMINDER_TEXT
    )

    text = (
        "📔 <b>Напоминания о дневнике</b>\n\n"
        "Вечером в выбранное пользователем время бот напоминает пройти Дневник саморефлексии, "
        "если запись за сегодня ещё не завершена.\n"
        "К сообщению автоматически добавляются кнопки «▶️ Начать рефлексию» и «⏰ Напомнить позже».\n\n"
        f"• <b>Пользователей с включённым напоминанием:</b> {enabled_users_count}\n\n"
        f"<b>Текущий текст напоминания:</b>\n{truncate_html_preview(reminder_text, max_length=650)}\n\n"
        "<i>Изменения применяются сразу и синхронизируются с разделом «Контент и программы» → «Дневник».</i>"
    )

    builder = InlineKeyboardBuilder()
    builder.button(
        text="✏️ Изменить текст напоминания",
        callback_data="edit_cont_journal:journal_reminder_text:admin_journal_reminders",
    )
    builder.button(text="⬅️ Назад", callback_data="admin_section_automation")
    builder.adjust(1)

    await send_smart_content(event, text, None, builder.as_markup())
    if answer_callback and isinstance(event, CallbackQuery):
        await event.answer()


# ───── Настройки Webhook лендинга ─────

@router.callback_query(F.data.startswith("admin_webhook_settings"))
async def admin_webhook_settings(event, state: FSMContext | None = None):
    if not await is_admin_actor(event.from_user.id):
        await event.answer("Недостаточно прав", show_alert=True)
        return
    state_return = await _admin_payment_state_return(state)
    return_callback = _admin_payment_action_source(getattr(event, "data", None), state_return)
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(admin_payment_return_callback=return_callback)

    async with async_session_maker() as session:
        conf = await session.get(BotConfig, 1)

    enabled_text = "✅ Включён" if conf.webhook_enabled else "❌ Выключен"
    secret_display = mask_secret(conf.webhook_secret)
    port = conf.webhook_port or 8081
    text = (
        f"🌐 <b>Прием уведомлений об оплате</b>\n\n"
        f"Статус вебхука лендинга: <b>{enabled_text}</b>\n"
        f"🔑 Секретный код: <code>{html.escape(secret_display)}</code>\n"
        f"🔌 Порт HTTP-сервера: <b>{port}</b>\n\n"

        f"<b>Что это такое:</b>\n"
        f"Этот адрес принимает уведомления об оплатах с вашей страницы оплаты или из GetCourse. "
        f"На этом же порту работает приём вебхуков Prodamus (<code>/webhooks/prodamus</code>), "
        f"который запускается автоматически при наличии настроек Prodamus — даже если вебхук лендинга выключен.\n\n"

        f"<b>Как подключить:</b>\n"
        f"1. Включите прием уведомлений кнопкой ниже\n"
        f"2. Задайте секрет (или сгенерируйте случайный)\n"
        f"3. Укажите свободный порт на сервере\n"
        f"4. Перезапустите бота\n"
        f"5. Укажите этот адрес для уведомлений:\n"
        f"<code>http://ваш_IP:{port}/webhook/landing-payment/ваш_секрет</code>\n\n"

        f"<b>Подключение GetCourse:</b>\n"
        f"В GetCourse зайдите в Процессы, создайте процесс на смену статуса заказа. "
        f"Добавьте блок \"HTTP-запрос\", метод POST, URL как выше. "
        f"В теле передайте поля: deal_status, deal_id, deal_cost, deal_currency, "
        f"user_email, user_phone, user_name. "
        f"В поле token или deal_number передайте идентификатор страницы оплаты из бота.\n\n"

        f"Поддерживаемые статусы: payed (оплачен), new (новый), "
        f"cancelled (отменён), returned (возврат), part_payed (частично).\n\n"

        f"<b>Если выключено</b>, бот не принимает такие уведомления. "
        f"Оплаты продолжат работать, но бот не узнает о них.\n\n"
        f"⚠️ После изменений нужно <b>перезапустить бота</b>."
    )

    builder = InlineKeyboardBuilder()
    toggle_text = "❌ Выключить" if conf.webhook_enabled else "✅ Включить"
    builder.button(text=toggle_text, callback_data=_admin_payment_action_callback("admin_toggle_webhook", return_callback))
    builder.button(text="🔑 Задать секрет вручную", callback_data=_admin_payment_action_callback("admin_set_webhook_secret", return_callback))
    builder.button(text="🎲 Сгенерировать новый секрет", callback_data=_admin_payment_action_callback("admin_confirm_gen_webhook_secret", return_callback))
    builder.button(text="🔌 Изменить порт", callback_data=_admin_payment_action_callback("admin_set_webhook_port", return_callback))
    builder.button(text="⬅️ Назад", callback_data=return_callback)
    builder.adjust(1)

    await send_smart_content(event, text, None, builder.as_markup())


@router.callback_query(F.data.startswith("admin_toggle_webhook"))
async def admin_toggle_webhook(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    return_callback = await _admin_payment_state_return(
        state,
        _admin_payment_action_source(callback.data),
    )
    await _clear_admin_navigation_state(state)
    async with async_session_maker() as session:
        conf = await session.get(BotConfig, 1)
        conf.webhook_enabled = not conf.webhook_enabled
        new_state = conf.webhook_enabled
        await session.commit()
    status = "✅ Включён" if new_state else "❌ Выключен"
    await callback.answer(f"{status}. Перезапустите бота!")
    if state is not None:
        await state.update_data(admin_payment_return_callback=return_callback)
    await admin_webhook_settings(callback, state=state)


async def _execute_generate_webhook_secret(callback: CallbackQuery, state: FSMContext | None = None):
    return_callback = await _admin_payment_state_return(
        state,
        _admin_payment_action_source(getattr(callback, "data", None)),
    )
    await _clear_admin_navigation_state(state)
    import secrets as _secrets
    new_secret = _secrets.token_urlsafe(32)
    async with async_session_maker() as session:
        conf = await session.get(BotConfig, 1)
        conf.webhook_secret = new_secret
        await session.commit()
    await callback.answer("🎲 Секрет сгенерирован! Перезапустите бота.")
    if state is not None:
        await state.update_data(admin_payment_return_callback=return_callback)
    await admin_webhook_settings(callback, state=state)


@router.callback_query(F.data.startswith("admin_gen_webhook_secret"))
async def admin_gen_webhook_secret(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    if isinstance(callback, CallbackQuery):
        return_callback = _admin_payment_action_source(callback.data)
        await _ask_admin_confirmation(
            callback,
            "Старый секрет перестанет работать после применения нового. Продолжить?",
            _admin_payment_action_callback("confirmed_admin_gen_webhook_secret", return_callback),
            _admin_payment_action_callback("admin_webhook_settings", return_callback),
        )
        return
    await _execute_generate_webhook_secret(callback, state)


@router.callback_query(F.data.startswith("admin_confirm_gen_webhook_secret"))
async def admin_confirm_gen_webhook_secret(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    return_callback = _admin_payment_action_source(callback.data)
    await _clear_admin_navigation_state(state)
    if state is not None:
        await state.update_data(admin_payment_return_callback=return_callback)
    await _ask_admin_confirmation(
        callback,
        "Старый секрет перестанет работать после применения нового. Продолжить?",
        f"confirmed_admin_gen_webhook_secret__{return_callback}",
        _admin_payment_action_callback("admin_webhook_settings", return_callback),
    )


@router.callback_query(F.data.startswith("confirmed_admin_gen_webhook_secret"))
async def confirmed_admin_gen_webhook_secret(callback: CallbackQuery, state: FSMContext | None = None):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    return_callback = _admin_payment_action_source(callback.data)
    if state is not None:
        await state.update_data(admin_payment_return_callback=return_callback)
    await _execute_generate_webhook_secret(callback, state)


@router.callback_query(F.data.startswith("admin_set_webhook_secret"))
async def admin_set_webhook_secret(callback: CallbackQuery, state: FSMContext):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    return_callback = _admin_payment_action_source(callback.data)
    await state.clear()
    await state.set_state(AdminStates.set_webhook_secret)
    await state.update_data(admin_payment_return_callback=return_callback)
    await callback.answer()

    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Отмена", callback_data=_admin_payment_action_callback("admin_webhook_settings", return_callback))
    await callback.message.answer(
        "🔑 <b>Секретный код для уведомлений</b>\n\n"
        "Секрет используется как часть URL, чтобы посторонние не могли отправлять ложные уведомления об оплате.\n\n"
        "Введите любую строку без пробелов (или нажмите «Отмена» и используйте кнопку «Сгенерировать секрет»):",
        reply_markup=builder.as_markup(),
        parse_mode='HTML'
    )


@router.message(AdminStates.set_webhook_secret, ~F.text.startswith("/"))
async def save_webhook_secret(message: Message, state: FSMContext, bot: Bot):
    if not await is_admin_actor(message.from_user.id):
        await state.clear()
        return
    return_callback = await _admin_payment_state_return(state)
    secret = message.text.strip()
    if not secret:
        await message.answer("Секрет не может быть пустым. Введите строку или нажмите «Отмена»:")
        return
    if " " in secret:
        await message.answer("Секрет не должен содержать пробелов. Попробуйте ещё раз:")
        return
    async with async_session_maker() as session:
        conf = await session.get(BotConfig, 1)
        conf.webhook_secret = secret
        await session.commit()
    await state.clear()
    await state.update_data(admin_payment_return_callback=return_callback)
    asyncio.create_task(send_temp_notification(bot, message.chat.id, "✅ Секрет сохранён. Перезапустите бота для применения."))
    await admin_webhook_settings(message, state=state)


@router.callback_query(F.data.startswith("admin_set_webhook_port"))
async def admin_set_webhook_port(callback: CallbackQuery, state: FSMContext):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    return_callback = _admin_payment_action_source(callback.data)
    await state.clear()
    await state.set_state(AdminStates.set_webhook_port)
    await state.update_data(admin_payment_return_callback=return_callback)
    await callback.answer()

    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Отмена", callback_data=_admin_payment_action_callback("admin_webhook_settings", return_callback))
    await callback.message.answer(
        "🔌 <b>Порт для приема уведомлений</b>\n\n"
        "На этом порту бот будет слушать входящие уведомления об оплатах с лендинга.\n\n"
        "Убедитесь, что порт не занят другими сервисами на сервере и открыт в файрволе.\n"
        "Стандартное значение: 8081\n\n"
        "Введите номер порта (от 1 до 65535):",
        reply_markup=builder.as_markup(),
        parse_mode='HTML'
    )


@router.message(AdminStates.set_webhook_port, ~F.text.startswith("/"))
async def save_webhook_port(message: Message, state: FSMContext, bot: Bot):
    if not await is_admin_actor(message.from_user.id):
        await state.clear()
        return
    return_callback = await _admin_payment_state_return(state)
    try:
        port = int(message.text.strip())
        if port < 1 or port > 65535:
            await message.answer("Порт должен быть от 1 до 65535. Попробуйте ещё раз:")
            return
        async with async_session_maker() as session:
            conf = await session.get(BotConfig, 1)
            conf.webhook_port = port
            await session.commit()
        await state.clear()
        await state.update_data(admin_payment_return_callback=return_callback)
        asyncio.create_task(send_temp_notification(bot, message.chat.id, f"✅ Порт: {port}. Перезапустите бота для применения."))
        await admin_webhook_settings(message, state=state)
    except ValueError:
        await message.answer("Нужно целое число. Попробуйте ещё раз:")


# ───── Настройки клиента ─────

def _settings_text(user) -> str:
    return (
        "⚙️ <b>Настройки</b>\n\n"
        f"<b>Имя:</b> {html.escape(user.name or user.first_name or 'Не указано')}\n"
        f"<b>Пол:</b> {'👨 Мужской' if user.gender == 'male' else ('👩 Женский' if user.gender == 'female' else '❓ Не указан')}\n"
        f"<b>Возраст:</b> {user.age or 'Не указан'}\n"
        f"<b>Длина ответов:</b> {'📏 Обычный' if getattr(user, 'response_length', 'normal') != 'short' else '📏 Короткий'}\n"
    )


@router.callback_query(F.data == "settings_change_name")
async def settings_change_name_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(UserStates.awaiting_new_name)
    await state.update_data(settings_message_id=callback.message.message_id)
    await callback.message.edit_text("Введи новое имя, как к тебе обращаться:")
    await callback.answer()


@router.message(UserStates.awaiting_new_name, F.text)
async def process_new_name(message: Message, state: FSMContext, bot: Bot):
    user_id = message.from_user.id
    user_name = message.text.strip()

    if len(user_name) > 50 or not user_name:
        await message.answer("Пожалуйста, введи корректное имя.")
        return

    async with async_session_maker() as session:
        stmt = update(User).where(User.id == user_id).values(name=user_name)
        await session.execute(stmt)
        await session.commit()
        user = await session.get(User, user_id)

    data = await state.get_data()
    await state.clear()

    text = f"✅ Имя изменено: {html.escape(user_name)}\n\n" + _settings_text(user)
    settings_msg_id = data.get('settings_message_id')
    if settings_msg_id:
        try:
            await bot.edit_message_text(text, chat_id=message.chat.id, message_id=settings_msg_id,
                                        parse_mode='HTML', reply_markup=kb.user_settings_keyboard(user))
        except Exception:
            await message.answer(text, parse_mode='HTML', reply_markup=kb.user_settings_keyboard(user))
    else:
        await message.answer(text, parse_mode='HTML', reply_markup=kb.user_settings_keyboard(user))

    try:
        await message.delete()
    except Exception:
        pass


@router.callback_query(F.data == "settings_change_gender")
async def settings_change_gender(callback: CallbackQuery, state: FSMContext):
    await state.set_state(UserStates.awaiting_gender)
    await callback.message.edit_text("Выбери свой пол:", reply_markup=kb.gender_selection_keyboard())
    await callback.answer()


@router.callback_query(UserStates.awaiting_gender, F.data.startswith("gender_"))
async def process_gender(callback: CallbackQuery, state: FSMContext):
    gender_code = callback.data.split("_")[-1]
    user_id = callback.from_user.id

    async with async_session_maker() as session:
        stmt = update(User).where(User.id == user_id).values(gender=gender_code)
        await session.execute(stmt)
        await session.commit()
        user = await session.get(User, user_id)

    await state.clear()

    gender_label = "👨 Мужской" if gender_code == "male" else "👩 Женский"
    text = f"✅ Пол изменён: {gender_label}\n\n" + _settings_text(user)
    try:
        await callback.message.edit_text(text, parse_mode='HTML', reply_markup=kb.user_settings_keyboard(user))
    except Exception:
        pass
    await callback.answer()


@router.callback_query(F.data == "settings_change_age")
async def settings_change_age(callback: CallbackQuery, state: FSMContext):
    await state.set_state(UserStates.awaiting_age)
    await state.update_data(settings_message_id=callback.message.message_id)
    await callback.message.edit_text("Введи свой возраст числом (например, 25):")
    await callback.answer()


@router.message(UserStates.awaiting_age, F.text)
async def process_age(message: Message, state: FSMContext, bot: Bot):
    if not message.text or not message.text.strip().isdigit():
        await message.answer("Пожалуйста, введи возраст числом (например, 25).")
        return

    age = int(message.text.strip())
    if age < 1 or age > 120:
        await message.answer("Пожалуйста, введи реальный возраст.")
        return

    user_id = message.from_user.id

    async with async_session_maker() as session:
        stmt = update(User).where(User.id == user_id).values(age=str(age))
        await session.execute(stmt)
        await session.commit()
        user = await session.get(User, user_id)

    data = await state.get_data()
    await state.clear()

    text = f"✅ Возраст: {age}\n\n" + _settings_text(user)
    settings_msg_id = data.get('settings_message_id')
    if settings_msg_id:
        try:
            await bot.edit_message_text(text, chat_id=message.chat.id, message_id=settings_msg_id,
                                        parse_mode='HTML', reply_markup=kb.user_settings_keyboard(user))
        except Exception:
            await message.answer(text, parse_mode='HTML', reply_markup=kb.user_settings_keyboard(user))
    else:
        await message.answer(text, parse_mode='HTML', reply_markup=kb.user_settings_keyboard(user))

    try:
        await message.delete()
    except Exception:
        pass


@router.callback_query(F.data == "settings_toggle_length")
async def settings_toggle_length(callback: CallbackQuery):
    user_id = callback.from_user.id
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if not user:
            await callback.answer("Пользователь не найден")
            return
        new_length = 'short' if getattr(user, 'response_length', 'normal') != 'short' else 'normal'
        stmt = update(User).where(User.id == user_id).values(response_length=new_length)
        await session.execute(stmt)
        await session.commit()
        user = await session.get(User, user_id)

    length_text = "📏 Короткий" if new_length == 'short' else "📏 Обычный"
    text = f"✅ Длина ответов: {length_text}\n\n" + _settings_text(user)
    try:
        await callback.message.edit_text(text, parse_mode='HTML', reply_markup=kb.user_settings_keyboard(user))
    except Exception:
        pass
    await callback.answer()


@router.callback_query(F.data == "settings_close")
async def settings_close(callback: CallbackQuery):
    try:
        await callback.message.delete()
    except Exception:
        pass
    await callback.answer()


install_admin_route_guards(router, globals())
