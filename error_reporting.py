import html
import json
import logging
import os
import re
import sys
import traceback
from datetime import datetime, timedelta
from typing import Any, Optional, Sequence, Union
from unittest.mock import AsyncMock

from aiogram import Bot

from alert_cooldown import KeyedAlertCooldown

logger = logging.getLogger("error_reporting")

# Patterns for scrubbing secrets from error strings, URLs, tracebacks, and headers
_SECRET_PATTERNS = [
    # Credentials embedded in URLs (proxy URLs, PostgreSQL URLs, Redis URLs, etc.)
    (re.compile(r"([a-zA-Z][a-zA-Z0-9+.\-]*://[^:/\s'\"@]+:)([^@/\s'\"]+)(@)"), r"\1[REDACTED]\3"),
    # Landing webhook secret embedded in URL path
    (re.compile(r"(/webhook/landing-payment/)([^/?#\s'\"]+)", re.IGNORECASE), r"\1[REDACTED]"),
    # Query parameters containing secrets/tokens/keys
    (re.compile(r"([?&](?:key|token|secret|api_key|apikey|password|sig|signature)=)[^&\s'\"]+", re.IGNORECASE), r"\1[REDACTED]"),
    # Authorization / Bearer / X-API-Key headers
    (re.compile(r"(Bearer\s+)[A-Za-z0-9_\-\.]{8,}", re.IGNORECASE), r"\1[REDACTED]"),
    (re.compile(r"((?:x-api-key|api-key|authorization)\s*[:=]\s*[\"']?)[^\"'\s,}&]+", re.IGNORECASE), r"\1[REDACTED]"),
    # Provider keys (OpenAI, OpenRouter, Anthropic, DeepSeek, Google)
    (re.compile(r"(sk-(?:or-v1-|proj-|ant-)?[A-Za-z0-9_\-]{8,})", re.IGNORECASE), r"sk-[REDACTED]"),
    (re.compile(r"(AIza[0-9A-Za-z\-_]{20,})", re.IGNORECASE), r"AIza[REDACTED]"),
    # Telegram bot tokens (with or without 'bot' prefix)
    (re.compile(r"\b(?:bot)?\d{6,12}:[A-Za-z0-9_\-]{25,50}\b"), r"[REDACTED_TELEGRAM_TOKEN]"),
    (re.compile(r"\b\d{8,10}:[A-Za-z0-9_\-]{35}\b"), r"[REDACTED_API_KEY]"),
    # Generic key/secret/password assignments
    (
        re.compile(
            r"((?:openrouter_|openai_|deepseek_|kie_|prodamus_|bot_)?api[_-]?key[\"'\s:=]+)[A-Za-z0-9_\-\.]{8,}",
            re.IGNORECASE,
        ),
        r"\1[REDACTED]",
    ),
    (
        re.compile(
            r"((?:password|passwd|secret|signature(?:value)?|token|access_token|client_secret|"
            r"merchant_password|merchant_pass[12]|pass[12]|authorization|shop_id|webhook_secret|"
            r"landing_webhook_secret|bot_token)\s*[:=]\s*[\"']?)[^\"'\s,}&]+",
            re.IGNORECASE,
        ),
        r"\1[REDACTED]",
    ),
]

_ENV_SECRET_KEYS = (
    "BOT_TOKEN",
    "LANDING_WEBHOOK_SECRET",
    "OPENROUTER_API_KEY",
    "OPENAI_API_KEY",
    "DEEPSEEK_API_KEY",
    "KIE_API_KEY",
    "PRODAMUS_SECRET_KEY",
)


def sanitize_secret_values(text: Any) -> str:
    """Scrub known secret tokens, proxy/DB passwords, webhook paths, and API keys from diagnostic strings."""
    if text is None:
        return ""
    result = str(text)
    for pattern, replacement in _SECRET_PATTERNS:
        result = pattern.sub(replacement, result)
    for env_key in _ENV_SECRET_KEYS:
        secret_val = os.getenv(env_key, "").strip()
        if len(secret_val) >= 8 and secret_val in result:
            result = result.replace(secret_val, "[REDACTED]")
    return result


def is_testing_mode() -> bool:
    """Check if execution is under automated test harness."""
    from config import detect_testing_mode

    return detect_testing_mode()


# In-memory alert capture for test assertions
_captured_test_alerts: list[dict[str, Any]] = []


def get_captured_test_alerts() -> list[dict[str, Any]]:
    return list(_captured_test_alerts)


def reset_alert_cooldowns_for_tests() -> None:
    """Explicit test-only reset of all alert cooldown states."""
    _terminal_failure_cooldown.clear()
    _fallback_used_cooldown.clear()
    _default_admin_alert_cooldown.clear()
    _degraded_ai_services.clear()


def clear_captured_test_alerts() -> None:
    _captured_test_alerts.clear()
    reset_alert_cooldowns_for_tests()


def _user_ref(user_id: Optional[int], username: Optional[str] = None, full_name: Optional[str] = None) -> str:
    """Format user reference safely: never prepend @ to full name, only to valid Telegram username."""
    if user_id is None:
        return "неизвестно"
    link = f"<a href='tg://user?id={user_id}'>профиль</a>"
    clean_username = username.lstrip("@").strip() if username else None
    clean_name = full_name.strip() if full_name else None

    if clean_username and clean_name:
        return f"{html.escape(clean_name)} (@{html.escape(clean_username)}, {link})"
    elif clean_username:
        return f"@{html.escape(clean_username)} ({link})"
    elif clean_name:
        return f"{html.escape(clean_name)} ({link})"
    return f"<code>{user_id}</code> ({link})"


def _shorten(value: str, limit: int = 1400) -> str:
    if len(value) <= limit:
        return value
    return f"{value[:limit]} ... [truncated]"


def exception_chain(exception: Optional[Exception], *, include_context: bool = True) -> list[Exception]:
    """Return a finite outer-to-inner exception chain without cycles."""
    chain: list[Exception] = []
    seen: set[int] = set()
    current = exception
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        chain.append(current)
        current = current.__cause__
        if current is None and include_context and len(chain) > 0:
            current = chain[-1].__context__
    return chain


def root_cause_exception(exception: Optional[Exception], *, include_context: bool = True) -> Optional[Exception]:
    """Choose the deepest meaningful exception without following cycles."""
    chain = exception_chain(exception, include_context=include_context)
    if not chain:
        return None
    meaningful = [item for item in chain if str(item).strip()]
    return meaningful[-1] if meaningful else chain[-1]


def exception_summary(exception: Exception, *, include_context: bool = True) -> str:
    root = root_cause_exception(exception, include_context=include_context) or exception
    message = str(root).strip()
    return message or type(root).__name__


_ERROR_CLASS_DESCRIPTIONS = {
    "network_ssl": "Ошибка SSL/TLS при обращении к провайдеру",
    "network_connection": "Ошибка сетевого соединения с провайдером",
    "timeout": "Провайдер не ответил вовремя (timeout)",
    "auth": "Провайдер отклонил учетные данные или авторизацию",
    "rate_limit": "Провайдер ограничил частоту запросов (rate limit)",
    "insufficient_balance": "Недостаточно средств/квоты у провайдера",
    "provider_5xx": "Внутренняя ошибка сервиса провайдера (5xx)",
    "provider_rejection": "Провайдер отклонил запрос",
    "configuration": "Ошибка конфигурации приложения или ключей",
    "application_internal": "Внутренняя ошибка приложения",
    "unknown": "Неизвестная ошибка",
}


def classify_external_error(
    exception: Optional[Exception],
    provider: Optional[str] = None,
) -> tuple[str, str]:
    if exception is None:
        return "unknown", _ERROR_CLASS_DESCRIPTIONS["unknown"]

    chain = exception_chain(exception, include_context=True)
    status_code: Optional[int] = None
    for item in chain:
        raw_status = getattr(item, "status_code", getattr(item, "http_status", None))
        if isinstance(raw_status, int) and not isinstance(raw_status, bool):
            status_code = raw_status
            break

    combined_msg = " ".join(str(item).lower() for item in chain if str(item).strip())
    combined_types = " ".join(type(item).__name__.lower() for item in chain)

    # 1. Explicit quota / insufficient balance checks BEFORE generic 429 rate-limit check
    if (
        status_code == 402
        or "kiequotaerror" in combined_types
        or "insufficient_quota" in combined_msg
        or "insufficient_balance" in combined_msg
        or "insufficient credits" in combined_msg
        or "out of credits" in combined_msg
        or "quota" in combined_msg
        or "balance" in combined_msg
        or "billing" in combined_msg
        or "status=402" in combined_msg
        or " 402 " in combined_msg
    ):
        return "insufficient_balance", _ERROR_CLASS_DESCRIPTIONS["insufficient_balance"]

    # 2. SSL / Timeout / Connection errors (including empty TimeoutError / ReadTimeout messages)
    if "ssl" in combined_msg or "certificate" in combined_msg or "sslerror" in combined_types:
        return "network_ssl", _ERROR_CLASS_DESCRIPTIONS["network_ssl"]
    if "timeout" in combined_types or "timeout" in combined_msg or "timed out" in combined_msg:
        return "timeout", _ERROR_CLASS_DESCRIPTIONS["timeout"]
    if (
        "connect" in combined_types
        or "connection" in combined_msg
        or "networkerror" in combined_types
        or "remotedisconnected" in combined_types
    ):
        return "network_connection", _ERROR_CLASS_DESCRIPTIONS["network_connection"]

    # 3. HTTP status code classification
    if status_code in (401, 403):
        return "auth", _ERROR_CLASS_DESCRIPTIONS["auth"]
    if status_code == 429:
        return "rate_limit", _ERROR_CLASS_DESCRIPTIONS["rate_limit"]
    if status_code is not None and 500 <= status_code <= 599:
        return "provider_5xx", _ERROR_CLASS_DESCRIPTIONS["provider_5xx"]
    if status_code in (400, 404, 422):
        return "provider_rejection", _ERROR_CLASS_DESCRIPTIONS["provider_rejection"]

    # 4. Fallback message heuristics
    if "401" in combined_msg or "unauthorized" in combined_msg or "invalid api key" in combined_msg or "forbidden" in combined_msg:
        return "auth", _ERROR_CLASS_DESCRIPTIONS["auth"]
    if "429" in combined_msg or "rate limit" in combined_msg or "too many requests" in combined_msg:
        return "rate_limit", _ERROR_CLASS_DESCRIPTIONS["rate_limit"]
    if any(code in combined_msg for code in ("500", "502", "503", "504", "520", "522", "524", "internal server error", "bad gateway", "service unavailable")):
        return "provider_5xx", _ERROR_CLASS_DESCRIPTIONS["provider_5xx"]
    if (
        "emptyairesponseerror" in combined_types
        or "invalidairesponseerror" in combined_types
        or "truncatedairesponseerror" in combined_types
        or "content_filter" in combined_msg
        or "400" in combined_msg
        or "404" in combined_msg
        or "bad request" in combined_msg
    ):
        return "provider_rejection", _ERROR_CLASS_DESCRIPTIONS["provider_rejection"]

    return "unknown", _ERROR_CLASS_DESCRIPTIONS["unknown"]


# Global keyed cooldowns & degraded-service registry for recovery notifications
_default_admin_alert_cooldown = KeyedAlertCooldown(timedelta(minutes=15))
_terminal_failure_cooldown = KeyedAlertCooldown(timedelta(minutes=30))
_fallback_used_cooldown = KeyedAlertCooldown(timedelta(minutes=15))
_degraded_ai_services: dict[str, dict[str, Any]] = {}

_REQUEST_TYPE_LABELS = {
    "chat": "в текстовом диалоге",
    "journal_summary": "в дневном итоге Дневника",
    "journal_dynamics": "в анализе динамики Дневника",
    "journal_note": "в анализе быстрой заметки",
    "session_summary": "в генерации резюме сессии",
    "test_interpretation": "в интерпретации теста",
    "followup": "в догоняющем AI-сообщении",
    "standalone": "в автономном AI-запросе",
    "vision": "в анализе изображения",
    "transcription": "в распознавании аудио",
    "rag_embedding": "в поиске по базе знаний",
}


def _request_type_label(request_type: Optional[str]) -> str:
    key = (request_type or "chat").strip().lower()
    return _REQUEST_TYPE_LABELS.get(key, f"в сценарии {key}")

_active_bot: Optional[Bot] = None


def set_active_bot(bot: Bot) -> None:
    global _active_bot
    _active_bot = bot


def get_active_bot() -> Optional[Bot]:
    return _active_bot


async def _dispatch_admin_alert_text(
    bot: Optional[Bot],
    text: str,
    *,
    alert_type: str = "alert",
    metadata: Optional[dict[str, Any]] = None,
) -> bool:
    """Centralized dispatcher for admin alerts.

    Guarantees:
    - In testing mode, strictly prevents calling live Telegram API.
    - If bot or mock is passed with AsyncMock send_message, invokes it so test assertions work.
    - Captures alerts in memory (_captured_test_alerts) during testing for inspection.
    """
    if is_testing_mode():
        logger.info("TESTING MODE: Admin alert intercepted (suppressing live Telegram API): %s", text[:80])
        _captured_test_alerts.append({
            "type": alert_type,
            "text": text,
            "metadata": metadata or {},
        })
        if bot and hasattr(bot, "send_message") and isinstance(bot.send_message, AsyncMock):
            try:
                from database import get_all_admin_ids
                admin_ids = await get_all_admin_ids()
            except Exception:
                admin_ids = {999999999}
            if not admin_ids:
                admin_ids = {999999999}
            delivered = 0
            for admin_id in admin_ids:
                try:
                    await bot.send_message(admin_id, text, parse_mode="HTML")
                    delivered += 1
                except Exception:
                    pass
            return delivered > 0
        return True

    target_bot = bot or get_active_bot()
    created_bot = False
    if not target_bot:
        try:
            from config import BOT_TOKEN
            if BOT_TOKEN:
                from telegram_client import create_telegram_bot
                target_bot = create_telegram_bot(BOT_TOKEN)
                created_bot = True
        except Exception:
            target_bot = None

    if not target_bot:
        logger.warning("No bot instance available to send admin alert")
        return False

    try:
        from database import get_all_admin_ids
        admin_ids = await get_all_admin_ids()
        if not admin_ids:
            return False

        delivered = 0
        for admin_id in admin_ids:
            try:
                await target_bot.send_message(admin_id, text, parse_mode="HTML")
                delivered += 1
            except Exception as exc:
                logger.error("Failed to send admin alert to %s: %s", admin_id, sanitize_secret_values(exc))
        return delivered > 0
    except Exception as exc:
        logger.error("Admin alert delivery failed: %s", sanitize_secret_values(exc))
        return False
    finally:
        if created_bot and getattr(target_bot, "session", None) is not None:
            try:
                await target_bot.session.close()
            except Exception:
                pass


async def send_terminal_ai_failure_alert(
    bot: Optional[Bot] = None,
    *,
    platform: str = "Telegram",
    user_id: Optional[int] = None,
    user: Any = None,
    chat_id: Optional[int] = None,
    bot_name: Optional[str] = None,
    request_type: str = "chat",
    primary_provider: Optional[str] = None,
    primary_model: Optional[str] = None,
    fallback_provider: Optional[str] = None,
    fallback_model: Optional[str] = None,
    exception: Optional[Exception] = None,
    classification: Optional[str] = None,
    error_type: Optional[str] = None,
    error_message: Optional[str] = None,
    ai_log_ids: Optional[Sequence[Union[int, str]]] = None,
    provider_attempts: Optional[Sequence[dict[str, Any]]] = None,
    attempts: Optional[Sequence[dict[str, Any]]] = None,
    username: Optional[str] = None,
    full_name: Optional[str] = None,
    details: Optional[str] = None,
    stage: Optional[str] = None,
) -> bool:
    """Send realtime terminal AI failure alert to Telegram admins with 30m cooldown (PsychoBot 1:1 architecture & UX)."""
    if user is not None:
        user_id = getattr(user, "user_id", None) or getattr(user, "id", None) or user_id
        chat_id = getattr(user, "chat_id", None) or chat_id
        username = getattr(user, "username", None) or username
        full_name = getattr(user, "full_name", None) or getattr(user, "name", None) or getattr(user, "first_name", None) or full_name

    primary_provider = primary_provider or "Unknown"
    primary_model = primary_model or "—"
    eff_fallback_provider = (
        None if (not fallback_provider or str(fallback_provider).strip().lower() == "none") else str(fallback_provider).strip()
    )
    eff_fallback_model = (
        None if (not fallback_model or str(fallback_model).strip().lower() == "none") else str(fallback_model).strip()
    )
    eff_attempts = provider_attempts or attempts
    raw_err = error_message or details or (str(exception) if exception is not None else "Unknown error")
    cls_str = classification or "provider_failure"
    b_name = bot_name or "Vitaliy Bot"

    fingerprint = f"Telegram:{b_name}:{primary_provider}:{eff_fallback_provider or 'none'}:{cls_str}"
    if not _terminal_failure_cooldown.can_send(fingerprint):
        _terminal_failure_cooldown.record_suppressed(fingerprint)
        return False

    suppressed_prev = _terminal_failure_cooldown.get_suppressed_count(fingerprint)
    suppressed_line = f"\nПодавлено повторов за окно cooldown: <code>{suppressed_prev}</code>" if suppressed_prev > 0 else ""

    err_type_str = error_type or (type(exception).__name__ if exception is not None else "AIServiceError")
    err_msg_str = sanitize_secret_values(str(raw_err))
    err_msg_short = _shorten(err_msg_str, 500)

    user_line = f"Пользователь: {_user_ref(user_id, username, full_name)}\n" if user_id is not None else ""
    id_label = f"Telegram ID: <code>{user_id}</code>\n" if user_id is not None else ""
    chat_line = f"Chat ID: <code>{chat_id}</code>\n" if chat_id is not None else ""

    fb_lines = ""
    if eff_fallback_provider:
        fb_lines = f"Fallback: {html.escape(eff_fallback_provider)} / {html.escape(eff_fallback_model or '—')} ❌\n"

    attempts_block = ""
    if eff_attempts:
        lines = []
        for att in eff_attempts:
            p = att.get("provider", "Unknown")
            m = att.get("model", "—")
            st = att.get("status", "UNKNOWN")
            c = att.get("classification")
            mark = "✅" if (st in ("SUCCESS", "success", True) or str(st).upper() == "SUCCESS") else "❌"
            cls_info = f" ({c})" if c else ""
            lines.append(f"• {html.escape(str(p))} / {html.escape(str(m))} {mark}{cls_info}")
        attempts_block = "\nПопытки:\n" + "\n".join(lines) + "\n"

    if ai_log_ids:
        logs_str = ", ".join(f"#{i}" if str(i).isdigit() else str(i) for i in ai_log_ids)
        label = "AI Log:" if len(ai_log_ids) == 1 else "AI Log IDs:"
        ai_log_line = f"\n{label} {logs_str}"
    else:
        ai_log_line = "\nAI Log: не удалось сохранить"

    text = (
        f"🚨 <b>[Telegram] Сбой ИИ {html.escape(_request_type_label(request_type))}</b>\n\n"
        f"Бот: <code>{html.escape(b_name)}</code>\n"
        f"{id_label}"
        f"{chat_line}"
        f"{user_line}"
        f"Primary: {html.escape(primary_provider)} / {html.escape(primary_model)} ❌\n"
        f"{fb_lines}"
        f"{attempts_block}\n"
        f"Ошибка:\n"
        f"<code>{html.escape(err_type_str)}</code> / <code>{html.escape(err_msg_short)}</code>\n\n"
        f"Классификация:\n"
        f"<code>{html.escape(cls_str)}</code>"
        f"{suppressed_line}"
        f"{ai_log_line}"
    )

    sent = await _dispatch_admin_alert_text(
        bot,
        text,
        alert_type="terminal_ai_failure",
        metadata={
            "primary_provider": primary_provider,
            "primary_model": primary_model,
            "fallback_provider": eff_fallback_provider,
            "fallback_model": eff_fallback_model,
            "ai_log_ids": ai_log_ids,
            "classification": cls_str,
            "error_type": err_type_str,
            "request_type": request_type,
        },
    )
    if sent:
        _terminal_failure_cooldown.mark_sent(fingerprint)
        service_key = f"{primary_provider}:{primary_model}"
        _degraded_ai_services[service_key] = {
            "provider": primary_provider,
            "model": primary_model,
            "classification": cls_str,
            "failed_at": datetime.utcnow(),
        }
    return sent


async def send_ai_service_recovered_alert(
    bot: Optional[Bot] = None,
    *,
    provider: str,
    model: Optional[str] = None,
    request_type: str = "chat",
    bot_name: Optional[str] = None,
) -> bool:
    """Send ONE deduplicated recovery notification when a previously degraded AI provider succeeds."""
    service_key = f"{provider}:{model or '—'}"
    prev_incident = _degraded_ai_services.pop(service_key, None)
    if prev_incident is None:
        return False

    b_name = bot_name or "Vitaliy Bot"
    failed_at = prev_incident.get("failed_at")
    downtime_str = ""
    if isinstance(failed_at, datetime):
        downtime_sec = max(0, int((datetime.utcnow() - failed_at).total_seconds()))
        downtime_str = f"\nДлительность сбоя: <code>{downtime_sec} сек</code>"
    prev_cls = prev_incident.get("classification") or "unknown"

    text = (
        f"✅ <b>[Telegram] Сервис ИИ восстановлен ({html.escape(_request_type_label(request_type))})</b>\n\n"
        f"Бот: <code>{html.escape(b_name)}</code>\n"
        f"Провайдер: <b>{html.escape(provider)}</b> / <code>{html.escape(model or '—')}</code>\n"
        f"Предыдущая категория сбоя: <code>{html.escape(str(prev_cls))}</code>"
        f"{downtime_str}"
    )
    return await _dispatch_admin_alert_text(
        bot,
        text,
        alert_type="ai_service_recovered",
        metadata={
            "provider": provider,
            "model": model,
            "previous_classification": prev_cls,
            "request_type": request_type,
        },
    )


async def send_ai_fallback_used_alert(
    bot: Optional[Bot] = None,
    *,
    platform: str = "Telegram",
    user_id: Optional[int] = None,
    user: Any = None,
    chat_id: Optional[int] = None,
    bot_name: Optional[str] = None,
    request_type: str = "chat",
    primary_provider: Optional[str] = None,
    primary_model: Optional[str] = None,
    failed_provider: Optional[str] = None,
    failed_model: Optional[str] = None,
    fallback_provider: str = "",
    fallback_model: Optional[str] = None,
    primary_error: Optional[Union[str, Exception]] = None,
    reason: Optional[Union[str, Exception]] = None,
    failure_reason: Optional[Union[str, Exception]] = None,
    ai_log_ids: Optional[Sequence[Union[int, str]]] = None,
    provider_attempts: Optional[Sequence[dict[str, Any]]] = None,
    attempts: Optional[Sequence[dict[str, Any]]] = None,
    username: Optional[str] = None,
    full_name: Optional[str] = None,
) -> bool:
    """Send realtime notification that reserve AI provider was used successfully (PsychoBot 1:1 architecture & UX)."""
    if user is not None:
        user_id = getattr(user, "user_id", None) or getattr(user, "id", None) or user_id
        chat_id = getattr(user, "chat_id", None) or chat_id
        username = getattr(user, "username", None) or username
        full_name = getattr(user, "full_name", None) or getattr(user, "name", None) or getattr(user, "first_name", None) or full_name

    primary_provider = primary_provider or failed_provider or "Unknown"
    primary_model = primary_model or failed_model or "—"
    primary_error = primary_error or reason or failure_reason
    fallback_model = fallback_model or "—"
    b_name = bot_name or "Vitaliy Bot"

    fingerprint = f"fallback:Telegram:{b_name}:{primary_provider}:{fallback_provider}"
    if not _fallback_used_cooldown.can_send(fingerprint):
        _fallback_used_cooldown.record_suppressed(fingerprint)
        return False

    id_label = f"Telegram ID: <code>{user_id}</code>\n" if user_id is not None else ""
    chat_line = f"Chat ID: <code>{chat_id}</code>\n" if chat_id is not None else ""
    user_line = f"Пользователь: {_user_ref(user_id, username, full_name)}\n" if user_id is not None else ""

    raw_err = str(primary_error) if primary_error is not None else "Не зафиксирована"
    err_str = sanitize_secret_values(str(raw_err))
    err_short = _shorten(err_str, 300)

    eff_attempts = provider_attempts or attempts
    attempts_block = ""
    if eff_attempts:
        lines = []
        for att in eff_attempts:
            p = att.get("provider", "Unknown")
            m = att.get("model", "—")
            st = att.get("status", "UNKNOWN")
            c = att.get("classification")
            mark = "✅" if (st in ("SUCCESS", "success", True) or str(st).upper() == "SUCCESS") else "❌"
            cls_info = f" ({c})" if c else ""
            lines.append(f"• {html.escape(str(p))} / {html.escape(str(m))} {mark}{cls_info}")
        attempts_block = "\nПопытки:\n" + "\n".join(lines) + "\n"

    ai_log_line = ""
    if ai_log_ids:
        logs_str = ", ".join(f"#{i}" if str(i).isdigit() else str(i) for i in ai_log_ids)
        label = "AI Log:" if len(ai_log_ids) == 1 else "AI Log IDs:"
        ai_log_line = f"\n{label} {logs_str}"

    text = (
        f"ℹ️ <b>[Telegram] Использован резервный AI-провайдер {html.escape(_request_type_label(request_type))}</b>\n\n"
        f"Бот: <code>{html.escape(b_name)}</code>\n"
        f"{id_label}"
        f"{chat_line}"
        f"{user_line}"
        f"Основной: {html.escape(primary_provider)} / {html.escape(primary_model)} ❌\n"
        f"Резервный: {html.escape(fallback_provider)} / {html.escape(fallback_model)} ✅\n"
        f"{attempts_block}\n"
        f"Причина переключения:\n"
        f"<code>{html.escape(err_short)}</code>\n"
        f"{ai_log_line}"
    )

    sent = await _dispatch_admin_alert_text(
        bot,
        text,
        alert_type="fallback_used",
        metadata={
            "primary_provider": primary_provider,
            "primary_model": primary_model,
            "fallback_provider": fallback_provider,
            "fallback_model": fallback_model,
            "ai_log_ids": ai_log_ids,
            "request_type": request_type,
        },
    )
    if sent:
        _fallback_used_cooldown.mark_sent(fingerprint)
    return sent


async def notify_admins_about_error(
    bot: Optional[Bot] = None,
    *,
    title: str,
    user_id: Optional[int] = None,
    username: Optional[str] = None,
    full_name: Optional[str] = None,
    provider: Optional[str] = None,
    model: Optional[str] = None,
    stage: Optional[str] = None,
    details: Optional[str] = None,
    extra: Optional[dict[str, Any]] = None,
    exception: Optional[Exception] = None,
    classification_override: Optional[str] = None,
    include_traceback: bool = True,
    cooldown_key: Optional[str] = None,
    cooldown: Optional[KeyedAlertCooldown] = None,
) -> bool:
    """General admin error notification with deduplication, secret sanitization, and test isolation."""
    try:
        active_cooldown = cooldown or _default_admin_alert_cooldown
        dedup_key = cooldown_key
        if not dedup_key:
            err_sig = type(exception).__name__ if exception else (details or title)
            dedup_key = f"{stage}:{provider}:{err_sig}"

        if not active_cooldown.can_send(dedup_key):
            active_cooldown.record_suppressed(dedup_key)
            logger.debug("Admin notification throttled by cooldown: %s", dedup_key)
            return False

        root_exc = root_cause_exception(exception)
        classification = classification_override
        if not classification and exception:
            classification, _ = classify_external_error(exception, provider=provider)
        classification_desc = _ERROR_CLASS_DESCRIPTIONS.get(classification or "", "")

        root_target = root_exc or exception
        root_summary = ""
        if root_target is not None:
            cls_part = f"category={classification}, " if classification else ""
            prov_part = f"provider={provider}, " if provider else ""
            root_summary = f"{type(root_target).__name__} ({prov_part}{cls_part}detail_redacted=true)"
        raw_trace = ""
        if exception and include_traceback and getattr(exception, "__traceback__", None) is not None:
            # Emit stack frames only — omit raw exception message line to avoid leaking private user content
            raw_trace = "".join(traceback.format_tb(exception.__traceback__))
        trace = sanitize_secret_values(raw_trace)
        sanitized_details = sanitize_secret_values(details) if details else ""

        message_lines = [f"⚠️ <b>{html.escape(title)}</b>"]
        if stage:
            message_lines.append(f"<b>Этап:</b> <code>{html.escape(stage)}</code>")
        if user_id is not None:
            message_lines.append(f"<b>Пользователь:</b> {_user_ref(user_id, username, full_name)}")
        if provider:
            message_lines.append(f"<b>Провайдер:</b> <code>{html.escape(provider)}</code>")
        if model:
            message_lines.append(f"<b>Модель:</b> <code>{html.escape(model)}</code>")
        if classification:
            message_lines.append(f"<b>Классификация:</b> <code>{html.escape(classification)}</code> ({html.escape(classification_desc)})")
        if root_exc:
            message_lines.append(f"<b>Исключение:</b> <code>{html.escape(type(root_exc).__name__)}</code>")
        if root_summary:
            message_lines.append(f"<b>Причина:</b> <code>{html.escape(_shorten(root_summary, 800))}</code>")
        if sanitized_details and sanitized_details != root_summary:
            message_lines.append(f"<b>Детали:</b> <code>{html.escape(_shorten(sanitized_details, 800))}</code>")
        if extra:
            try:
                extra_clean = {k: sanitize_secret_values(v) for k, v in extra.items()}
                extra_json = json.dumps(extra_clean, ensure_ascii=False, indent=2, default=str)
                message_lines.append(f"<b>Контекст:</b> <pre>{html.escape(_shorten(extra_json, 600))}</pre>")
            except Exception:
                pass
        if trace and trace.strip() and trace.strip() != "NoneType: None":
            message_lines.append(f"<b>Traceback:</b>\n<pre>{html.escape(_shorten(trace, 1200))}</pre>")

        admin_text = "\n".join(message_lines)
        sent = await _dispatch_admin_alert_text(
            bot,
            admin_text,
            alert_type="general_error",
            metadata={"title": title, "provider": provider, "model": model, "stage": stage},
        )
        if sent:
            active_cooldown.mark_sent(dedup_key)
        return sent
    except Exception as exc:
        logger.error("Error in notify_admins_about_error (safely ignored): %s", exc, exc_info=True)
        return False
