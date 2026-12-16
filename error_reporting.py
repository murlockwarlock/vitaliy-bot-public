import asyncio
import html
import logging
import os
import re
import traceback
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Sequence, Union
from unittest.mock import AsyncMock
from weakref import WeakKeyDictionary

from aiogram import Bot

from alert_cooldown import KeyedAlertCooldown
from time_utils import MSK_TZ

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

_SENSITIVE_EXTRA_KEY = re.compile(
    r"(?:password|passwd|secret|signature|token|api[_-]?key|authorization|credential)",
    re.IGNORECASE,
)

_ENV_SECRET_KEYS = (
    "BOT_TOKEN",
    "LANDING_WEBHOOK_SECRET",
    "OPENROUTER_API_KEY",
    "OPENAI_API_KEY",
    "DEEPSEEK_API_KEY",
    "KIE_API_KEY",
    "PRODAMUS_SECRET_KEY",
)

# Canonical classification taxonomy aligned with PsychoBot main (provider_failures.py / error_reporting.py)
RETRYABLE_CLASSES = frozenset({
    "timeout",
    "network_connection",
    "network_ssl",
    "proxy_error",
    "rate_limit",
    "provider_overloaded",
    "provider_unavailable",
    "provider_5xx",
    "empty_response",
    "invalid_response",
})
OPERATOR_CLASSES = frozenset({
    "configuration",
    "auth",
    "permission",
    "forbidden_geo",
    "insufficient_balance_quota",
    "invalid_model_or_resource",
})
CANONICAL_CLASSES = RETRYABLE_CLASSES | OPERATOR_CLASSES | frozenset({
    "invalid_request",
    "context_limit",
    "output_budget_exhausted",
    "content_policy",
    "provider_rejection",
    "cancelled",
    "application_internal",
    "unknown",
})
LEGACY_ALIASES = {
    "auth_invalid_key": "auth",
    "auth_forbidden": "permission",
    "geo_blocked": "forbidden_geo",
    "rate_limited": "rate_limit",
    "insufficient_balance": "insufficient_balance_quota",
    "quota": "insufficient_balance_quota",
    "insufficient_quota": "insufficient_balance_quota",
    "server_error": "provider_5xx",
    "network": "network_connection",
    "network_error": "network_connection",
    "invalid_model": "invalid_model_or_resource",
    "malformed_response": "invalid_response",
    "provider": "unknown",
    "provider_failure": "unknown",
}

KNOWN_EXCEPTION_NAMES = frozenset({
    "AIServiceError",
    "AIConfigurationError",
    "EmptyAIResponseError",
    "InvalidAIResponseError",
    "TruncatedAIResponseError",
    "InsufficientBalanceError",
    "KIEError",
    "KIEQuotaError",
    "APIConnectionError",
    "APITimeoutError",
    "APIStatusError",
    "AuthenticationError",
    "PermissionDeniedError",
    "RateLimitError",
    "BadRequestError",
    "NotFoundError",
    "InternalServerError",
    "TimeoutError",
    "ReadTimeout",
    "ConnectTimeout",
    "ConnectError",
    "ConnectionError",
    "ClientConnectorError",
    "ClientHttpProxyError",
    "ServerDisconnectedError",
    "SSLError",
    "TelegramNetworkError",
    "TelegramServerError",
    "TelegramRetryAfter",
    "TelegramBadRequest",
    "TelegramForbiddenError",
    "TelegramUnauthorizedError",
    "TelegramNotFound",
    "ProviderFailure",
})

_SAFE_DETAIL_CODES = frozenset({
    "unspecified",
    "queued",
    "in_progress",
    "incomplete",
    "internal_server_error",
    "fallback_api_key_missing",
    "fallback_configuration_incomplete",
    "length",
    "content_filter",
    "context_length_exceeded",
    "invalid_api_key",
    "insufficient_quota",
    "quota_exceeded",
    "credit_balance_exhausted",
    "payment_required",
    "spend_limit",
    "billing_error",
    "billing_or_credit_exhaustion",
    "openrouter_in_flight_budget",
    "overloaded_error",
    "rate_limit_exceeded",
    "model_not_found",
    "not_found",
    "access_policy",
    "permission_denied",
    "unsupported_country_region_territory",
    "invalid_image",
    "safety",
    "refusal",
})

_NOT_CALLED_DETAIL_CODES = frozenset({
    "fallback_api_key_missing",
    "fallback_configuration_incomplete",
})

_ERROR_CLASS_DESCRIPTIONS: dict[str, str] = {
    "permission": "Нет разрешения на ресурс провайдера",
    "proxy_error": "Ошибка соединения через прокси",
    "provider_overloaded": "Провайдер временно перегружен",
    "provider_unavailable": "Провайдер временно недоступен",
    "invalid_request": "Некорректные параметры запроса",
    "invalid_model_or_resource": "Модель или ресурс недоступны",
    "context_limit": "Превышен допустимый размер запроса",
    "content_policy": "Запрос отклонён правилами обработки содержимого",
    "cancelled": "Запрос отменён",
    "network_ssl": "Ошибка SSL/TLS при обращении к провайдеру",
    "network_connection": "Ошибка сетевого соединения с провайдером",
    "timeout": "Провайдер не ответил вовремя",
    "auth": "Провайдер отклонил учётные данные или авторизацию",
    "forbidden_geo": "Провайдер запретил доступ или ограничил его по региону",
    "rate_limit": "Провайдер ограничил частоту запросов",
    "insufficient_balance_quota": "Недостаточно баланса, кредитов или квоты провайдера",
    "output_budget_exhausted": "Исчерпан лимит длины ответа модели",
    "provider_rejection": "Провайдер отклонил запрос",
    "provider_5xx": "Внутренняя ошибка или перегрузка сервиса провайдера",
    "empty_response": "Провайдер вернул пустой ответ",
    "invalid_response": "Провайдер вернул пустой или некорректный ответ",
    "configuration": "Ошибка конфигурации приложения или провайдера",
    "application_internal": "Внутренняя ошибка обработки в боте",
    "unknown": "Причина сбоя точно не определена",
}

_TELEGRAM_CLASS_DESCRIPTIONS: dict[str, str] = {
    "proxy_error": "Ошибка соединения с Telegram через прокси-сервер",
    "network_ssl": "Ошибка защищённого соединения (SSL/TLS) с Telegram",
    "network_connection": "Временный обрыв сетевого соединения с Telegram",
    "timeout": "Telegram не ответил вовремя",
    "rate_limit": "Telegram временно ограничил частоту запросов",
    "provider_overloaded": "Серверы Telegram временно перегружены",
    "provider_unavailable": "Серверы Telegram временно недоступны",
    "provider_5xx": "Временный сбой на стороне серверов Telegram",
    "auth": "Telegram отклонил токен бота",
    "permission": "У бота недостаточно прав для этого действия в Telegram",
    "provider_rejection": "Telegram отклонил запрос",
    "unknown": "Причина сбоя при обращении к Telegram точно не определена",
}

_ERROR_CLASS_ADMIN_GUIDANCE: dict[str, str] = {
    "auth": "Требуется вмешательство администратора: проверьте и обновите API-ключ провайдера в настройках ИИ бота.",
    "permission": "Требуется вмешательство администратора: проверьте права доступа API-ключа и разрешения аккаунта у провайдера.",
    "forbidden_geo": "Требуется вмешательство администратора: проверьте регион доступа, разрешённые IP и настройки прокси для этого провайдера.",
    "insufficient_balance_quota": "Требуется вмешательство администратора: пополните баланс, проверьте кредиты или лимиты расходов в кабинете провайдера.",
    "invalid_model_or_resource": "Требуется вмешательство администратора: выбранная модель недоступна или отключена — выберите актуальную модель в настройках ИИ бота.",
    "configuration": "Требуется вмешательство администратора: проверьте настройки ИИ бота — выбранного провайдера, модель, API-ключ и параметры запроса.",
    "timeout": "Если случай единичный — срочных действий не требуется. Если повторяется — проверьте доступность провайдера, прокси и настройте резервный провайдер.",
    "network_connection": "Если случай единичный — срочных действий не требуется. Если повторяется — проверьте сетевую доступность провайдера и прокси или переключите провайдера в настройках ИИ.",
    "network_ssl": "Если случай единичный — срочных действий не требуется. Если повторяется — проверьте SSL/TLS-соединение и прокси до провайдера.",
    "proxy_error": "Требуется проверка: проверьте работоспособность и параметры прокси-сервера.",
    "rate_limit": "Провайдер временно ограничил частоту запросов (пополнение баланса не требуется). Если случай единичный — подождите немного; если повторяется — проверьте лимиты частоты или подключите резервный провайдер.",
    "provider_overloaded": "Провайдер временно перегружен; обычно проходит само. При длительной проблеме переключите основного провайдера в настройках ИИ.",
    "provider_unavailable": "Сервис провайдера временно недоступен. При затяжном сбое проверьте статус провайдера или переключите провайдера в настройках ИИ.",
    "provider_5xx": "Внутренний сбой на стороне провайдера; обычно временный. Если повторяется — проверьте статус сервиса или переключите провайдера в настройках ИИ.",
    "empty_response": "Если случай единичный — срочных действий не требуется. Если повторяется — откройте «Диагностика ИИ» / «Логи запросов ИИ» в админке бота и проверьте выбранную модель.",
    "invalid_response": "Если случай единичный — срочных действий не требуется. Если повторяется — откройте «Логи запросов ИИ» и проверьте совместимость выбранной модели в настройках ИИ.",
    "output_budget_exhausted": "Если случай единичный — срочных действий не требуется. Если повторяется — откройте «Логи запросов ИИ», проверьте лимит длины ответа или выберите другую модель в настройках ИИ бота.",
    "context_limit": "Запрос превысил допустимый размер контекста модели. Если повторяется — сократите системный промпт или глубину истории диалога.",
    "content_policy": "Если случай единичный — срочных действий не требуется (сработал фильтр контента провайдера, это не поломка аккаунта или ключа). При частых срабатываниях проверьте системный промпт.",
    "provider_rejection": "Откройте «Логи запросов ИИ» и проверьте параметры запроса и выбранную модель в настройках ИИ бота.",
    "invalid_request": "Проверьте выбранную модель и параметры ИИ в настройках бота и разделе «Логи запросов ИИ».",
    "cancelled": "Если случай единичный — срочных действий не требуется. Если повторяется — проверьте раздел «Логи запросов ИИ» и стабильность соединения.",
    "application_internal": "Требуется проверка разработчиком: произошла внутренняя ошибка обработки. Передайте разработчику номер события и время из строки ниже.",
    "unknown": "Срочных действий не требуется при единичном случае. При повторении откройте диагностику в админке или передайте разработчику номер события из строки ниже.",
}

_FALLBACK_CLASS_ADMIN_GUIDANCE: dict[str, str] = {
    "auth": "Требуется вмешательство администратора: основной провайдер остаётся неисправным — проверьте и обновите его API-ключ в настройках ИИ бота.",
    "permission": "Требуется вмешательство администратора: основной провайдер остаётся недоступным — проверьте права доступа его API-ключа и аккаунта.",
    "forbidden_geo": "Требуется вмешательство администратора: доступ к основному провайдеру ограничен по IP или региону — проверьте прокси или смените основного провайдера.",
    "insufficient_balance_quota": "Требуется вмешательство администратора: пополните баланс или проверьте лимиты/квоту основного провайдера, иначе запросы будут постоянно уходить на резерв.",
    "invalid_model_or_resource": "Требуется вмешательство администратора: модель основного провайдера недоступна — выберите актуальную модель в настройках ИИ бота.",
    "configuration": "Требуется вмешательство администратора: проверьте настройки основного провайдера, модель, параметры и API-ключ в настройках ИИ бота.",
    "timeout": "Срочных действий не требуется, если это разовый случай. Если повторяется — проверьте доступность основного провайдера и работу прокси.",
    "network_connection": "Срочных действий не требуется при единичном сбое. Если повторяется — проверьте сетевую доступность и прокси для основного провайдера.",
    "network_ssl": "Срочных действий не требуется при единичном сбое. Если повторяется — проверьте SSL/TLS-соединение и прокси до основного провайдера.",
    "proxy_error": "Срочных действий не требуется при единичном сбое. Если повторяется — проверьте работу прокси-сервера для основного провайдера.",
    "rate_limit": "Срочных действий не требуется при разовом всплеске нагрузки (пополнение баланса не требуется). Если повторяется — проверьте лимиты частоты основного провайдера.",
    "provider_overloaded": "Срочных действий не требуется — перегрузка на стороне основного провайдера обычно временная. Если затянется — проверьте его статус.",
    "provider_unavailable": "Срочных действий не требуется при кратковременном сбое. Если повторяется — проверьте статус основного провайдера.",
    "provider_5xx": "Срочных действий не требуется — сбой на стороне серверов основного провайдера обычно временный. При повторении проверьте его статус.",
    "empty_response": "Срочных действий не требуется, если это разовый случай. Если повторяется — откройте «Логи запросов ИИ» в админке бота и проверьте выбранную модель основного провайдера.",
    "invalid_response": "Срочных действий не требуется при единичном сбое. Если повторяется — откройте «Логи запросов ИИ» и проверьте выбранную модель основного провайдера.",
    "output_budget_exhausted": "Если случай единичный — срочных действий не требуется. Если повторяется — откройте «Логи запросов ИИ», проверьте лимит длины ответа или модель основного провайдера.",
    "context_limit": "Срочных действий не требуется при единичном случае. Если повторяется — проверьте длину промпта и историю диалога.",
    "content_policy": "Срочных действий не требуется — сработал фильтр контента основного провайдера (это не поломка аккаунта или ключа). При частых срабатываниях проверьте промпт.",
    "provider_rejection": "Срочных действий не требуется при единичном случае. Если повторяется — откройте «Логи запросов ИИ» и проверьте настройки основного провайдера.",
    "invalid_request": "Если повторяется — откройте «Логи запросов ИИ» и проверьте параметры запроса и модель основного провайдера в настройках ИИ.",
    "cancelled": "Срочных действий не требуется при единичном сбое. Если повторяется — проверьте «Логи запросов ИИ» и стабильность сети.",
    "application_internal": "Рекомендуется проверить «Логи запросов ИИ» и логи сервера — возможна внутренняя ошибка обработки основного провайдера.",
    "unknown": "Срочных действий не требуется, если это единичный случай. Для точной диагностики откройте «Логи запросов ИИ» в админке бота.",
}

_OPERATION_LABELS: dict[str, str] = {
    "chat": "Текстовый диалог",
    "vision": "Анализ изображения",
    "transcription": "Распознавание речи (транскрибация)",
    "image_generation": "Генерация изображения",
    "image_edit": "Редактирование изображения",
    "followup": "Автоматическое продолжение диалога",
    "standalone": "Автономный запрос ИИ",
    "journal_summary": "Дневной итог Дневника",
    "journal_dynamics": "Анализ динамики Дневника",
    "journal_note": "Анализ быстрой заметки",
    "session_summary": "Генерация резюме сессии",
    "test_interpretation": "Интерпретация теста",
    "rag_embedding": "Поиск по базе знаний",
    "kb_indexing": "Индексация базы знаний",
    "dispatcher": "Обработка сообщения в боте",
    "dispatcher_callback": "Обработка нажатия кнопки",
    "payment_dispatcher": "Обработка платежа в Telegram",
    "token_refund": "Автоматический возврат токенов",
    "telegram_auth": "Авторизация бота в Telegram",
    "paid_delivery": "Доставка оплаченного ответа",
    "webhook_server": "Сервер приёма платежей",
    "telegram_invoice": "Создание счёта Telegram Pay",
    "pre_checkout": "Проверка счёта Telegram Pay",
}

_REQUEST_TYPE_LABELS: dict[str, str] = {
    "chat": "в текстовом диалоге",
    "journal_summary": "в дневном итоге Дневника",
    "journal_dynamics": "в анализе динамики Дневника",
    "journal_note": "в анализе быстрой заметки",
    "session_summary": "при генерации резюме сессии",
    "test_interpretation": "в интерпретации теста",
    "followup": "при автоматическом продолжении диалога",
    "standalone": "в автономном AI-запросе",
    "vision": "при анализе изображения",
    "transcription": "при распознавании речи",
    "image_generation": "при генерации изображения",
    "image_edit": "при редактировании изображения",
    "rag_embedding": "в поиске по базе знаний",
}

WORKER_LABELS: dict[str, str] = {
    "process_queue": "Обработка очереди загрузки базы знаний",
    "process_mailings": "Отправка массовых рассылок",
    "habits_worker": "Напоминания по привычкам",
    "payment_monitor_worker": "Мониторинг баланса и оплат",
    "process_funnel_followups": "Напоминания по воронке",
    "main_bot_reminder_worker": "Основные напоминания пользователям",
    "subscription_scheduler_worker": "Проверка и уведомления по подпискам",
    "webhook_http_server": "Сервер приёма платежей (Prodamus / лендинг)",
    "followup_worker": "Отправка догоняющих сообщений",
    "journal_reminder_worker": "Напоминания Дневника",
    "ai_logs_retention_worker": "Плановая очистка старых AI-логов",
    "telegram_payment_inbox_worker": "Обработка входящих платежей Telegram Pay",
    "telegram_network_recovery_worker": "Проверка восстановления связи с Telegram",
}

CRITICAL_STAGES_PREFIXES = (
    "token_refund",
    "payment",
    "pre_checkout",
    "reconciliation",
    "prodamus",
    "landing_webhook",
    "webhook_http_server",
    "webhook_server",
    "telegram_pay",
    "telegram_invoice",
    "telegram_auth",
    "crisis",
    "paid_delivery",
    "subscription_scheduler",
    "data_loss",
)

_BENIGN_TELEGRAM_BAD_REQUEST_MARKERS = (
    "query is too old",
    "response timeout expired",
    "query id is invalid",
    "message is not modified",
    "message to edit not found",
    "message to delete not found",
    "message can't be deleted",
    "message can't be edited",
    "message to reply not found",
)

_BENIGN_TELEGRAM_FORBIDDEN_MARKERS = (
    "bot was blocked by the user",
    "user is deactivated",
    "bot was kicked",
    "chat not found",
    "bot can't initiate conversation",
)

_NON_NETWORK_AUTH_MARKERS = (
    "http 401",
    "http 403",
    "unauthorized",
    "forbidden",
    "invalid token",
    "token is invalid",
)

_GENERIC_PLACEHOLDER_BOT_NAMES = frozenset({
    "tgpsychobot",
    "psychobot",
    "maxbot",
})

# Prolonged Telegram network outage policy (aligned with PsychoBot monitor_psychobots.py)
TELEGRAM_NETWORK_ALERT_THRESHOLD = 3
TELEGRAM_NETWORK_ALERT_WINDOW_SECONDS = 600  # 10 minutes
TELEGRAM_NETWORK_REPEAT_SECONDS = 6 * 3600  # 6 hours (matches DEFAULT_NETWORK_REPEAT_SECONDS)
TELEGRAM_NETWORK_RECOVERY_QUIET_SECONDS = 60  # Require error-free window before confirming recovery
TELEGRAM_NETWORK_RECOVERY_PROBE_INTERVAL_SECONDS = 30  # Rate-limit getMe probes

# Critical stages that represent a single ongoing service (not distinct per-customer payment events)
_SERVICE_LEVEL_CRITICAL_STAGES = frozenset({
    "telegram_auth",
    "webhook_server",
    "webhook_http_server",
})

_EXTRA_EVENT_ID_KEYS = (
    "event_id",
    "payment_event_id",
    "charge_id",
    "telegram_payment_charge_id",
    "provider_payment_charge_id",
    "pre_checkout_query_id",
    "payment_id",
    "order_id",
    "operation_key",
    "reconciliation_id",
    "update_id",
)

# Global keyed cooldowns, concurrency guards & incident state
_default_admin_alert_cooldown = KeyedAlertCooldown(timedelta(minutes=15))
_terminal_failure_cooldown = KeyedAlertCooldown(timedelta(minutes=30))
_fallback_used_cooldown = KeyedAlertCooldown(timedelta(minutes=30))
_kb_quota_alert_cooldown = KeyedAlertCooldown(timedelta(hours=6))
_degraded_ai_services: dict[str, dict[str, Any]] = {}
_telegram_network_error_events: deque[tuple[datetime, str]] = deque(maxlen=200)
_telegram_network_error_seq: int = 0
_active_telegram_network_incident: Optional[dict[str, Any]] = None
_telegram_network_locks: "WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]" = WeakKeyDictionary()
_active_worker_incidents: dict[str, dict[str, Any]] = {}
_in_flight_alert_keys: set[str] = set()

_active_bot: Optional[Bot] = None
_bot_display_name: Optional[str] = None
_captured_test_alerts: list[dict[str, Any]] = []


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _format_msk_timestamp(now_utc: Optional[datetime] = None) -> str:
    base = (now_utc or _utc_now()).replace(tzinfo=timezone.utc).astimezone(MSK_TZ)
    return base.strftime("%d.%m.%Y %H:%M МСК")


def format_age(seconds: float | int) -> str:
    """Format elapsed duration in plain Russian (aligned with PsychoBot monitor_psychobots.format_age)."""
    total_seconds = max(0, int(seconds))
    if total_seconds < 60:
        return "менее 1 мин"
    days, rem = divmod(total_seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, _ = divmod(rem, 60)

    parts: list[str] = []
    if days > 0:
        parts.append(f"{days}д")
    if hours > 0:
        parts.append(f"{hours}ч")
    if minutes > 0 or not parts:
        parts.append(f"{minutes}м")
    return "".join(parts)


def set_active_bot(bot: Optional[Bot]) -> None:
    global _active_bot
    _active_bot = bot


def get_active_bot() -> Optional[Bot]:
    return _active_bot


def set_bot_display_name(name: Optional[str]) -> None:
    global _bot_display_name
    cleaned = str(name or "").strip()
    if cleaned and cleaned.lstrip("@").lower() not in _GENERIC_PLACEHOLDER_BOT_NAMES:
        _bot_display_name = sanitize_secret_values(cleaned)[:64]
    elif name is None:
        _bot_display_name = None


def resolve_bot_display_name(bot_name: Optional[str] = None) -> str:
    """Resolve display name for VitaliyBot without foreign PsychoBot/MAX identifiers."""
    for cand in (bot_name, _bot_display_name, os.getenv("BOT_DISPLAY_NAME", "")):
        cleaned = str(cand or "").strip()
        if cleaned and cleaned.lstrip("@").lower() not in _GENERIC_PLACEHOLDER_BOT_NAMES:
            return sanitize_secret_values(cleaned)[:64]
    return "Vitaliy Bot"


def format_bot_identity_line(bot_display: str) -> str:
    return f"<code>{html.escape(bot_display)}</code> (Telegram)"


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


def get_captured_test_alerts() -> list[dict[str, Any]]:
    return list(_captured_test_alerts)


def reset_alert_cooldowns_for_tests() -> None:
    """Explicit test-only reset of all alert cooldown, concurrency, and incident states."""
    global _active_telegram_network_incident, _telegram_network_error_seq, _bot_display_name
    _terminal_failure_cooldown.clear()
    _fallback_used_cooldown.clear()
    _default_admin_alert_cooldown.clear()
    _kb_quota_alert_cooldown.clear()
    _degraded_ai_services.clear()
    _telegram_network_error_events.clear()
    _telegram_network_error_seq = 0
    _active_telegram_network_incident = None
    _telegram_network_locks.clear()
    _active_worker_incidents.clear()
    _in_flight_alert_keys.clear()
    _bot_display_name = None


def clear_captured_test_alerts() -> None:
    _captured_test_alerts.clear()
    reset_alert_cooldowns_for_tests()


def _user_ref(user_id: Optional[int], username: Optional[str] = None, full_name: Optional[str] = None) -> str:
    """Format user reference safely without prepending @ to a full name."""
    if user_id is None:
        return "неизвестно"
    link = f"<a href='tg://user?id={user_id}'>перейти в профиль</a>"
    clean_username = username.lstrip("@").strip() if username else None
    clean_name = full_name.strip() if full_name else None

    if clean_username and clean_name:
        return f"{html.escape(clean_name)} (@{html.escape(clean_username)}, {link})"
    if clean_username:
        return f"@{html.escape(clean_username)} ({link})"
    if clean_name:
        return f"{html.escape(clean_name)} ({link})"
    return f"<code>{user_id}</code> ({link})"


def _shorten(value: str, limit: int = 1400) -> str:
    if len(value) <= limit:
        return value
    return f"{value[:limit]}..."


def _lowercase_first(text: str) -> str:
    if not text:
        return text
    if len(text) >= 2 and text[0].isupper() and text[1].isupper():
        return text
    return text[0].lower() + text[1:]


def _safe_extra_text(extra: dict[str, Any]) -> str:
    safe_items = []
    for key, value in extra.items():
        key_text = str(key)
        safe_value = "[REDACTED]" if _SENSITIVE_EXTRA_KEY.search(key_text) else sanitize_secret_values(str(value))
        safe_items.append(f"{key_text}={safe_value}")
    return ", ".join(safe_items)


def _current_trace_id() -> Optional[str]:
    try:
        from logging_config import get_trace_id
        tid = get_trace_id()
        return tid if tid and tid != "-" else None
    except Exception:
        return None


def canonical_classification(value: Any) -> str:
    """Map legacy or canonical classification string to PsychoBot's canonical taxonomy."""
    norm = str(value or "unknown").strip().lower()
    if not norm:
        return "unknown"
    return LEGACY_ALIASES.get(norm, norm if norm in CANONICAL_CLASSES else "unknown")


def exception_chain(exception: Optional[BaseException], *, include_context: bool = True) -> list[BaseException]:
    """Return a finite outer-to-inner exception chain without cycles."""
    if not isinstance(exception, BaseException):
        return []
    chain: list[BaseException] = []
    seen: set[int] = set()
    current: Optional[BaseException] = exception
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        chain.append(current)
        current = current.__cause__
        if current is None and include_context and chain:
            current = chain[-1].__context__
    return chain


def root_cause_exception(
    exception: Optional[BaseException],
    *,
    include_context: bool = True,
) -> Optional[BaseException]:
    """Choose the deepest meaningful exception without following cycles."""
    chain = exception_chain(exception, include_context=include_context)
    if not chain:
        return None
    meaningful = [item for item in chain if str(item).strip()]
    return meaningful[-1] if meaningful else chain[-1]


def exception_summary(exception: BaseException, *, include_context: bool = True) -> str:
    root = root_cause_exception(exception, include_context=include_context) or exception
    message = str(root).strip()
    return message or type(root).__name__


def _extract_http_status(exception: Optional[BaseException], *, include_context: bool = True) -> Optional[int]:
    if exception is None:
        return None
    for item in exception_chain(exception, include_context=include_context):
        resp = getattr(item, "response", None)
        if resp is not None:
            sc = getattr(resp, "status_code", getattr(resp, "status", None))
            if isinstance(sc, int) and not isinstance(sc, bool) and 100 <= sc <= 599:
                return sc
        for attr in ("http_status", "status_code", "status"):
            val = getattr(item, attr, None)
            if isinstance(val, int) and not isinstance(val, bool) and 100 <= val <= 599:
                return val
    return None


def _extract_provider_error_code(exception: Optional[BaseException]) -> Optional[str]:
    if exception is None:
        return None
    for item in exception_chain(exception, include_context=True):
        for attr in ("detail_code", "provider_error_code", "provider_code", "code"):
            raw = getattr(item, attr, None)
            if raw is not None:
                safe = _sanitize_optional_tech_code(raw)
                if safe:
                    return safe
        body = getattr(item, "body", None)
        if isinstance(body, dict):
            err_obj = body.get("error") if isinstance(body.get("error"), dict) else body
            raw = err_obj.get("code") or err_obj.get("type")
            safe = _sanitize_optional_tech_code(raw)
            if safe:
                return safe
    return None


def _sanitize_optional_tech_code(code: Any) -> Optional[str]:
    if code is None:
        return None
    s = str(code).strip()
    if not s:
        return None
    s_lower = s.lower()
    if s in KNOWN_EXCEPTION_NAMES or s_lower in CANONICAL_CLASSES or s_lower in _SAFE_DETAIL_CODES or s_lower in LEGACY_ALIASES:
        return s[:64]
    if s.isdigit() and len(s) == 3 and 400 <= int(s) <= 599:
        return s
    return None


def is_critical_payment_or_safety_stage(stage: Optional[str]) -> bool:
    if not stage:
        return False
    norm = str(stage).strip().lower()
    if norm.startswith("worker:"):
        norm = norm[len("worker:"):]
    return any(norm.startswith(prefix) or prefix in norm for prefix in CRITICAL_STAGES_PREFIXES)


def is_benign_telegram_error(exception: Optional[BaseException]) -> bool:
    """Return True for expected, non-actionable Telegram API responses (expired callback, blocked user, unchanged edit)."""
    if exception is None:
        return False
    for item in exception_chain(exception, include_context=True):
        t_name = type(item).__name__
        msg = str(item).lower()
        if t_name == "TelegramBadRequest":
            if any(marker in msg for marker in _BENIGN_TELEGRAM_BAD_REQUEST_MARKERS):
                return True
        if t_name in {"TelegramForbiddenError", "TelegramNotFound"}:
            if any(marker in msg for marker in _BENIGN_TELEGRAM_FORBIDDEN_MARKERS):
                return True
    return False


def is_transient_telegram_network_error(exception: Optional[BaseException]) -> bool:
    """Return True for transient Telegram API / proxy / network failures (excluding auth/forbidden errors)."""
    if exception is None:
        return False
    chain = exception_chain(exception, include_context=True)
    types = {type(item).__name__ for item in chain}
    combined_msg = " ".join(str(item).lower() for item in chain)

    # Explicitly exclude authentication / authorization errors
    if types & {"TelegramUnauthorizedError", "TelegramForbiddenError"}:
        return False
    if any(marker in combined_msg for marker in _NON_NETWORK_AUTH_MARKERS):
        return False

    if types & {"TelegramNetworkError", "TelegramServerError", "TelegramRetryAfter"}:
        return True

    # Transport-level aiohttp/socket timeouts & proxy resets
    if types & {
        "ClientConnectorError",
        "ClientHttpProxyError",
        "ClientProxyConnectionError",
        "ServerDisconnectedError",
        "ServerTimeoutError",
        "ClientOSError",
        "ConnectionResetError",
    }:
        return True
    if "telegram" in combined_msg and any(
        k in combined_msg for k in ("request timeout", "bad gateway", "timed out", "connection refused", "proxy")
    ):
        return True
    return False


def classify_external_error(
    exception: Optional[BaseException],
    provider: Optional[str] = None,
    *,
    include_context: bool = True,
) -> tuple[str, str]:
    """Classify an error into PsychoBot's canonical taxonomy with deterministic precedence."""
    is_telegram = str(provider or "").strip().lower() == "telegram"
    desc_table = _TELEGRAM_CLASS_DESCRIPTIONS if is_telegram else _ERROR_CLASS_DESCRIPTIONS

    def _ret(code: str) -> tuple[str, str]:
        canon = canonical_classification(code)
        return canon, desc_table.get(canon, _ERROR_CLASS_DESCRIPTIONS.get(canon, _ERROR_CLASS_DESCRIPTIONS["unknown"]))

    if exception is None:
        return _ret("unknown")

    chain = exception_chain(exception, include_context=include_context)
    type_names = [type(item).__name__ for item in chain]
    type_names_lower = [t.lower() for t in type_names]
    combined_types = " ".join(type_names_lower)
    combined_msg = " ".join(str(item).lower() for item in chain if str(item).strip())
    combined = f"{combined_types} {combined_msg}"

    # Detect Telegram provider automatically from aiogram exception types
    if any(t.startswith("Telegram") for t in type_names):
        desc_table = _TELEGRAM_CLASS_DESCRIPTIONS

    # 1. Explicit transport timeout wrapping (ReadTimeout -> SSLWantReadError => timeout)
    if (
        any(t in {"timeouterror", "readtimeout", "connecttimeout", "apitimeouterror", "servertimeouterror"} for t in type_names_lower)
        or "request timeout" in combined_msg
        or "timed out" in combined_msg
        or "timeout" in combined_types
    ):
        return _ret("timeout")

    # 2. Typed Telegram API exceptions
    if "TelegramUnauthorizedError" in type_names:
        return _ret("auth")
    if "TelegramForbiddenError" in type_names:
        return _ret("permission")
    if "TelegramRetryAfter" in type_names:
        return _ret("rate_limit")
    if "TelegramServerError" in type_names:
        if "overload" in combined_msg:
            return _ret("provider_overloaded")
        return _ret("provider_5xx")
    if "TelegramNetworkError" in type_names:
        if any(m in combined for m in ("proxy", "clienthttpproxyerror", "clientproxyconnectionerror")):
            return _ret("proxy_error")
        if any(m in combined for m in ("ssl", "certificate", "sslerror")):
            return _ret("network_ssl")
        if "timeout" in combined_msg:
            return _ret("timeout")
        return _ret("network_connection")
    if "TelegramBadRequest" in type_names:
        return _ret("provider_rejection")

    # 3. Explicit classification attribute on exception or attached failure
    for item in chain:
        attached = getattr(item, "failure", None)
        if attached is not None:
            f_cls = getattr(attached, "classification", None)
            if f_cls:
                canon = canonical_classification(f_cls)
                if canon != "unknown":
                    return _ret(canon)
        explicit_cls = getattr(item, "classification", None)
        if explicit_cls:
            canon = canonical_classification(explicit_cls)
            if canon != "unknown":
                return _ret(canon)

    # 4. Proxy / SSL / Connection transport errors
    if any(m in combined for m in ("clienthttpproxyerror", "clientproxyconnectionerror", "proxyerror", "couldn't connect to proxy", "cannot connect to proxy")):
        return _ret("proxy_error")
    if "sslerror" in combined_types or "ssl" in combined_msg or "certificate" in combined_msg:
        return _ret("network_ssl")
    if "timeout" in combined_msg:
        return _ret("timeout")

    # 5. Authoritative non-2xx HTTP status code
    status_code = _extract_http_status(exception, include_context=include_context)
    is_quota_or_balance = any(
        m in combined
        for m in (
            "kiequotaerror",
            "insufficient_quota",
            "insufficient_balance",
            "insufficient balance",
            "insufficient credits",
            "credit balance",
            "out of credits",
            "balance exhausted",
            "purchase credits",
            "quota_exceeded",
            "quota exceeded",
            "spend limit",
            "billing",
        )
    )
    if status_code is not None and status_code != 200:
        if status_code == 529:
            return _ret("provider_overloaded")
        if 500 <= status_code <= 599:
            return _ret("provider_5xx")
        if status_code == 402:
            return _ret("insufficient_balance_quota")
        if status_code == 429:
            if is_quota_or_balance:
                return _ret("insufficient_balance_quota")
            return _ret("rate_limit")
        if status_code == 401:
            return _ret("auth")
        if status_code == 403:
            if any(m in combined_msg for m in ("api key", "unauthorized", "invalid key", "authentication")):
                return _ret("auth")
            if any(m in combined_msg for m in ("location", "country", "region", "territory", "geo-block", "geoblock")):
                return _ret("forbidden_geo")
            return _ret("permission")
        if status_code == 404:
            if any(m in combined_msg for m in ("model", "endpoint", "not found", "does not exist")):
                return _ret("invalid_model_or_resource")
            return _ret("provider_rejection")
        if status_code in (400, 409, 422):
            if any(m in combined_msg for m in ("content_filter", "content_policy", "safety", "prohibited_content", "refusal")):
                return _ret("content_policy")
            if any(m in combined_msg for m in ("context_length", "maximum context length", "token limit")):
                return _ret("context_limit")
            return _ret("provider_rejection")

    # 6. Network connection errors
    if any(
        m in combined_types
        for m in (
            "connect",
            "networkerror",
            "remotedisconnected",
            "serverdisconnected",
            "clientoserror",
            "connectionreset",
            "brokenpipe",
        )
    ) or any(m in combined_msg for m in ("connection refused", "connection reset", "cannot connect to host", "server disconnected")):
        return _ret("network_connection")

    # 7. Domain/typed & message heuristics (aligned with PsychoBot error_reporting.py)
    if is_quota_or_balance or "status=402" in combined_msg or " 402 " in combined_msg:
        return _ret("insufficient_balance_quota")
    if any(m in combined for m in ("authenticationerror", "invalid api key", "invalid_api_key", "unauthorized", "invalid credentials", "authentication failed")) or " 401 " in combined_msg:
        return _ret("auth")
    if any(m in combined for m in ("user location is not supported", "location not supported", "geo-block", "geoblock", "country, region, or territory")):
        return _ret("forbidden_geo")
    if "permissiondeniederror" in combined_types or "forbidden" in combined_msg or " 403 " in combined_msg:
        return _ret("permission")
    if "ratelimiterror" in combined_types or "rate limit" in combined_msg or "too many requests" in combined_msg or "429" in combined_msg:
        return _ret("rate_limit")
    if any(m in combined for m in ("internalservererror", "service unavailable", "bad gateway", "server error", "overloaded", "500", "502", "503", "504")):
        return _ret("provider_5xx")
    if any(m in combined for m in ("truncatedairesponseerror", "output budget exhausted", "output_budget_exhausted")):
        return _ret("output_budget_exhausted")
    if "emptyairesponseerror" in combined_types or any(m in combined_msg for m in ("empty response", "empty content", "no response data")):
        return _ret("empty_response")
    if any(m in combined_types for m in ("invalidairesponseerror", "airesponseerror", "jsondecodeerror", "invalidresponse")) or any(
        m in combined_msg for m in ("invalid response", "cannot decode", "no taskid")
    ):
        return _ret("invalid_response")
    if any(m in combined_msg for m in ("context_length", "maximum context length")):
        return _ret("context_limit")
    if any(m in combined_msg for m in ("content_filter", "content_policy", "safety")):
        return _ret("content_policy")
    if "modelunavailableerror" in combined_types or any(m in combined_msg for m in ("model unavailable", "модель недоступна", "unsupported model")):
        return _ret("invalid_model_or_resource")
    if "aiconfigurationerror" in combined_types or any(
        m in combined_msg for m in ("not configured", "не настро", "missing config", "api ключ", "unsupported provider", "unknown provider")
    ):
        return _ret("configuration")
    if "badrequesterror" in combined_types or "bad request" in combined_msg or "400" in combined_msg:
        return _ret("provider_rejection")
    if "connection" in combined_msg:
        return _ret("network_connection")

    # 8. Internal application / DB errors (do not misclassify arbitrary external provider RuntimeError)
    internal_types = {
        "AttributeError",
        "KeyError",
        "TypeError",
        "AssertionError",
        "NameError",
        "UnboundLocalError",
        "IndexError",
        "ZeroDivisionError",
        "MissingGreenlet",
    }
    if not provider:
        internal_types = internal_types | {"ValueError", "RuntimeError"}
    if any(
        t in internal_types
        or any(db_k in t for db_k in ("SQLAlchemy", "OperationalError", "DatabaseError", "IntegrityError", "ProgrammingError", "InterfaceError"))
        for t in type_names
    ):
        return _ret("application_internal")

    return _ret("unknown")


def format_operation_label(operation: Optional[str]) -> str:
    """Return a plain-Russian label for an operation, stage, or background worker."""
    raw = str(operation or "").strip()
    if not raw:
        return "Операция бота"
    key = raw.lower()
    if key in _OPERATION_LABELS:
        return _OPERATION_LABELS[key]
    if key.startswith("worker:"):
        worker_key = raw.split(":", 1)[1].strip()
        return WORKER_LABELS.get(worker_key, "Фоновая задача бота")
    if raw in WORKER_LABELS:
        return WORKER_LABELS[raw]
    return "Операция бота"


def _format_operation_title_suffix(operation: Optional[str]) -> str:
    key = str(operation or "chat").strip().lower()
    return _REQUEST_TYPE_LABELS.get(key, "в текстовом диалоге")


def describe_error_classification(
    classification: Optional[str],
    *,
    provider: Optional[str] = None,
    detail_code: Optional[str] = None,
) -> str:
    """Return a plain-Russian explanation for a canonical classification without raw exception text."""
    raw = str(classification or "").strip().lower()
    if raw == "low_credit_warning":
        return "Низкий баланс кредитов провайдера"
    if raw in ("fallback_recovery", "provider_failure", ""):
        return "Сбой при обращении к AI-провайдеру (точная причина не подтверждена структурированным кодом)"

    canon = canonical_classification(raw)
    eff_detail = str(detail_code or "").strip().lower()
    if str(provider or "").strip().lower() == "telegram":
        return _TELEGRAM_CLASS_DESCRIPTIONS.get(canon, _ERROR_CLASS_DESCRIPTIONS.get(canon, _ERROR_CLASS_DESCRIPTIONS["unknown"]))

    if canon == "insufficient_balance_quota":
        if eff_detail == "openrouter_in_flight_budget":
            return "Временное ограничение OpenRouter на одновременные выполняющиеся запросы"
        if eff_detail in {"spend_limit"}:
            return "Превышен лимит расходов аккаунта или проекта у провайдера"
        if eff_detail in {"quota_exceeded", "insufficient_quota"}:
            return "Исчерпана квота API провайдера (дневная, месячная или проектная)"
        if eff_detail in {"credit_balance_exhausted", "payment_required", "billing_error", "billing_or_credit_exhaustion", "402"}:
            return "Недостаточно средств или кредитов на балансе провайдера"
    elif canon == "content_policy" and eff_detail in {"content_filter", "safety", "refusal"}:
        return "Сработал фильтр безопасности контента провайдера"
    elif canon == "auth" and eff_detail in {"invalid_api_key", "401"}:
        return "Провайдер отклонил API-ключ (ключ недействителен, отозван или указан неверно)"
    elif canon == "provider_overloaded" and eff_detail == "overloaded_error":
        return "Серверы провайдера временно перегружены"

    if canon == "unknown":
        return "Причина сбоя не подтверждена структурированным кодом провайдера"
    return _ERROR_CLASS_DESCRIPTIONS.get(canon, _ERROR_CLASS_DESCRIPTIONS["unknown"])


def describe_admin_action(
    classification: Optional[str],
    *,
    fallback_succeeded: bool = False,
    has_fallback_configured: bool = False,
    provider: Optional[str] = None,
    detail_code: Optional[str] = None,
    per_provider: bool = False,
) -> str:
    """Return clear, factual plain-Russian admin guidance (aligned with PsychoBot error_reporting.py)."""
    canon = canonical_classification(classification)
    eff_detail = str(detail_code or "").strip().lower()

    if str(provider or "").strip().lower() == "telegram":
        if canon == "auth":
            return "Требуется вмешательство администратора: проверьте токен бота Telegram в настройках сервера."
        if canon == "proxy_error":
            return "Если сбой продолжается — проверьте работоспособность и параметры прокси-сервера для Telegram."
        if canon in RETRYABLE_CLASSES:
            return "Если сбой продолжается — проверьте доступность Telegram API и работу прокси-сервера. Когда связь восстановится, придёт отдельное уведомление."
        return "При повторении передайте разработчику номер события и время из строки ниже."

    if canon == "insufficient_balance_quota" and eff_detail == "openrouter_in_flight_budget":
        return "Срочного пополнения баланса не требуется — это временное ограничение на параллельные запросы. Если повторяется часто, проверьте лимит ключа OpenRouter."

    if not fallback_succeeded and per_provider:
        if canon == "timeout":
            return "Если случай единичный — срочных действий не требуется. Если повторяется — проверьте доступность этого провайдера и работу прокси."
        if canon == "rate_limit":
            return "Провайдер временно ограничил частоту запросов (пополнение баланса не требуется). Если повторяется — проверьте лимиты частоты этого провайдера."
    if not fallback_succeeded and has_fallback_configured:
        if canon == "timeout":
            return "Если случай единичный — срочных действий не требуется. Если повторяется — проверьте доступность основного и резервного провайдеров и работу прокси."
        if canon == "rate_limit":
            return "Провайдер временно ограничил частоту запросов (пополнение баланса не требуется). Если повторяется — проверьте лимиты частоты основного и резервного провайдеров."

    table = _FALLBACK_CLASS_ADMIN_GUIDANCE if fallback_succeeded else _ERROR_CLASS_ADMIN_GUIDANCE
    return table.get(canon, table["unknown"])


def format_admin_alert_card(
    *,
    icon: str,
    title: str,
    what_happened: str,
    consequence: str,
    action: str,
    operation: Optional[str] = None,
    bot_name: Optional[str] = None,
    user_line_html: Optional[str] = None,
    extra_lines_html: Optional[Sequence[str]] = None,
    tech_lines_html: Optional[Sequence[str]] = None,
    tech_header: str = "Технические детали:",
) -> str:
    """Render a unified plain-Russian admin alert card matching PsychoBot's canonical layout."""
    b_name = resolve_bot_display_name(bot_name)
    lines = [
        f"{icon} <b>[Telegram] {html.escape(title)}</b>",
        "",
        f"<b>Бот:</b> {format_bot_identity_line(b_name)}",
    ]
    if operation:
        lines.append(f"<b>Операция:</b> {html.escape(operation)}")
    if user_line_html:
        lines.append(user_line_html)
    lines.append(f"<b>Что произошло:</b> {html.escape(what_happened)}")
    for item in extra_lines_html or ():
        if item:
            lines.append(item)
    lines.append(f"<b>Последствия:</b> {html.escape(consequence)}")
    lines.append(f"<b>Что делать:</b> {html.escape(action)}")

    clean_tech = [line for line in (tech_lines_html or ()) if line]
    if clean_tech:
        lines.append("")
        lines.append(f"<i>{html.escape(tech_header)}</i>")
        lines.extend(clean_tech)

    return sanitize_secret_values("\n".join(lines))


async def _dispatch_admin_alert_text(
    bot: Optional[Bot],
    text: str,
    *,
    alert_type: str = "alert",
    metadata: Optional[dict[str, Any]] = None,
    recipient_ids: Optional[Sequence[int]] = None,
) -> bool:
    """Centralized dispatcher for admin alerts preserving VitaliyBot recipient routing.

    - In testing mode, strictly prevents calling live Telegram API.
    - If bot is passed with AsyncMock send_message, invokes it so test assertions work.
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
            if recipient_ids is not None:
                admin_ids = set(recipient_ids)
            else:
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
        if recipient_ids is not None:
            admin_ids = set(recipient_ids)
        else:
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
                logger.error("Failed to send admin alert to %s: %s", admin_id, type(exc).__name__)
        return delivered > 0
    except Exception as exc:
        logger.error("Admin alert delivery failed: %s", type(exc).__name__)
        return False
    finally:
        if created_bot and getattr(target_bot, "session", None) is not None:
            try:
                await target_bot.session.close()
            except Exception:
                pass


def _summarize_telegram_network_categories(categories: Sequence[str]) -> tuple[str, str]:
    labels_map = {
        "proxy_error": "ошибка соединения через прокси",
        "timeout": "превышено время ожидания ответа",
        "provider_5xx": "временный сбой серверов Telegram",
        "provider_overloaded": "временная перегрузка серверов Telegram",
        "rate_limit": "ограничение частоты запросов",
        "network_ssl": "ошибка защищённого соединения",
        "network_connection": "обрыв сетевого соединения",
    }
    ordered_codes: list[str] = []
    for cat in categories:
        if cat not in ordered_codes:
            ordered_codes.append(cat)
    labels = [labels_map.get(c, "сбой сетевого соединения") for c in ordered_codes]
    if not labels:
        return "временный сбой сетевого соединения", "network_connection"
    return ", ".join(labels[:3]), " / ".join(ordered_codes[:3])


def _get_telegram_network_lock() -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    lock = _telegram_network_locks.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _telegram_network_locks[loop] = lock
    return lock


def has_active_telegram_network_incident() -> bool:
    return _active_telegram_network_incident is not None


def note_telegram_network_error_if_active(*, now: Optional[datetime] = None) -> None:
    """Advance the monotonic Telegram error sequence and refresh `last_seen` when a critical path sees a network error."""
    global _telegram_network_error_seq
    _telegram_network_error_seq += 1
    inc = _active_telegram_network_incident
    if inc is not None:
        current = now or _utc_now()
        prev_last = inc.get("last_seen")
        inc["last_seen"] = current if (prev_last is None or current >= prev_last) else prev_last
        inc["error_seq"] = _telegram_network_error_seq


async def record_telegram_network_error(
    bot: Optional[Bot],
    exception: Optional[BaseException],
    *,
    stage: str = "dispatcher",
    method_name: Optional[str] = None,
    bot_name: Optional[str] = None,
    now: Optional[datetime] = None,
    threshold: Optional[int] = None,
    window_seconds: Optional[int] = None,
    repeat_seconds: Optional[int] = None,
) -> bool:
    """Record a transient Telegram network failure and alert ONLY on repeated/prolonged outages (concurrency-safe)."""
    global _active_telegram_network_incident, _telegram_network_error_seq
    current = now or _utc_now()
    eff_threshold = max(1, int(TELEGRAM_NETWORK_ALERT_THRESHOLD if threshold is None else threshold))
    eff_window = max(10, int(TELEGRAM_NETWORK_ALERT_WINDOW_SECONDS if window_seconds is None else window_seconds))
    eff_repeat = max(60, int(TELEGRAM_NETWORK_REPEAT_SECONDS if repeat_seconds is None else repeat_seconds))

    cls_code, _ = classify_external_error(exception, provider="Telegram")
    if cls_code == "unknown":
        cls_code = "network_connection"

    lock = _get_telegram_network_lock()
    async with lock:
        _telegram_network_error_seq += 1
        cutoff = current - timedelta(seconds=eff_window)
        while _telegram_network_error_events and _telegram_network_error_events[0][0] < cutoff:
            _telegram_network_error_events.popleft()
        _telegram_network_error_events.append((current, cls_code))

        count = len(_telegram_network_error_events)
        if _active_telegram_network_incident is None and count < eff_threshold:
            logger.debug(
                "Transient Telegram network error suppressed (%s/%s in %ss): stage=%s method=%s class=%s",
                count,
                eff_threshold,
                eff_window,
                stage,
                method_name or "-",
                cls_code,
            )
            return False

        categories = [cat for _, cat in _telegram_network_error_events]
        summary_ru, summary_code = _summarize_telegram_network_categories(categories)

        if _active_telegram_network_incident is None:
            _active_telegram_network_incident = {
                "first_seen": _telegram_network_error_events[0][0],
                "last_seen": current,
                "last_alerted": None,
                "alert_count": 0,
                "error_count": count,
                "error_seq": _telegram_network_error_seq,
                "categories": list(dict.fromkeys(categories)),
                "bot_name": bot_name,
                "alert_in_flight": False,
                "probe_in_flight": False,
                "recovery_in_flight": False,
                "last_probe_at": None,
            }
            observed_inc = _active_telegram_network_incident
            is_reminder = False
        else:
            observed_inc = _active_telegram_network_incident
            prev_last = observed_inc.get("last_seen")
            observed_inc["last_seen"] = current if (prev_last is None or current >= prev_last) else prev_last
            observed_inc["error_count"] = int(observed_inc.get("error_count", 0)) + 1
            observed_inc["error_seq"] = _telegram_network_error_seq
            for cat in categories:
                if cat not in observed_inc["categories"]:
                    observed_inc["categories"].append(cat)
            if observed_inc.get("alert_in_flight"):
                return False
            last_alerted = observed_inc.get("last_alerted")
            if last_alerted is not None and (current - last_alerted).total_seconds() < eff_repeat:
                return False
            is_reminder = int(observed_inc.get("alert_count", 0)) > 0

        observed_inc["alert_in_flight"] = True
        eff_bot_name = bot_name or observed_inc.get("bot_name")

    window_min = max(1, eff_window // 60)
    if is_reminder:
        icon = "⏰"
        title = "Напоминание: сбой связи с Telegram API / прокси сохраняется"
        what_happened = f"Ошибки связи с Telegram продолжаются ({summary_ru})."
    else:
        icon = "⚠️"
        title = "Временный сбой связи с Telegram API / прокси"
        what_happened = (
            f"За последние {window_min} мин зафиксировано {count} ошибок связи с Telegram ({summary_ru})."
        )

    text = format_admin_alert_card(
        icon=icon,
        title=title,
        bot_name=eff_bot_name,
        what_happened=what_happened,
        consequence=(
            "Ответы бота, нажатия кнопок и уведомления могут временно приходить с задержкой "
            "или не доставляться с первой попытки. Единичные задержки обычно проходят сами."
        ),
        action=(
            "Если сбой продолжается более 10–15 минут — проверьте доступность Telegram API "
            "и работу настроенного прокси-сервера. Когда связь восстановится, придёт отдельное уведомление."
        ),
        tech_lines_html=[
            f"Сбоев в окне: <code>{count}</code> | Характер: <code>{html.escape(summary_code)}</code>",
            f"Время: <code>{_format_msk_timestamp(current)}</code>",
        ],
    )
    sent = False
    try:
        sent = await _dispatch_admin_alert_text(
            bot,
            text,
            alert_type="telegram_network_incident",
            metadata={
                "count": count,
                "summary_code": summary_code,
                "is_reminder": is_reminder,
                "stage": stage,
            },
        )
    finally:
        observed_inc["alert_in_flight"] = False
        if sent:
            observed_inc["last_alerted"] = current
            observed_inc["alert_count"] = int(observed_inc.get("alert_count", 0)) + 1
    return sent


async def record_telegram_network_success(
    bot: Optional[Bot] = None,
    *,
    bot_name: Optional[str] = None,
    now: Optional[datetime] = None,
    min_quiet_seconds: Optional[int] = None,
    probe_interval_seconds: Optional[int] = None,
) -> bool:
    """Confirm Telegram API recovery via getMe after an error-free quiet window, then send ONE recovery alert.

    Matches PsychoBot's monitor_psychobots.py principle: handler completion is never treated as proof of recovery.
    Concurrency-safe: parallel callers share one probe and cannot emit duplicate recovery alerts; any new network
    error recorded before or during the getMe probe aborts recovery.
    """
    global _active_telegram_network_incident, _telegram_network_error_seq
    if _active_telegram_network_incident is None:
        return False

    current = now or _utc_now()
    eff_quiet = (
        TELEGRAM_NETWORK_RECOVERY_QUIET_SECONDS
        if min_quiet_seconds is None
        else max(0, int(min_quiet_seconds))
    )
    eff_probe_interval = (
        TELEGRAM_NETWORK_RECOVERY_PROBE_INTERVAL_SECONDS
        if probe_interval_seconds is None
        else max(0, int(probe_interval_seconds))
    )
    target_bot = bot or get_active_bot()

    lock = _get_telegram_network_lock()
    async with lock:
        observed_inc = _active_telegram_network_incident
        if observed_inc is None:
            return False
        if (
            observed_inc.get("alert_in_flight")
            or observed_inc.get("probe_in_flight")
            or observed_inc.get("recovery_in_flight")
        ):
            return False

        last_seen = observed_inc.get("last_seen")
        if last_seen is not None and (current - last_seen).total_seconds() < eff_quiet:
            return False

        last_probe_at = observed_inc.get("last_probe_at")
        if last_probe_at is not None and eff_probe_interval > 0:
            if (current - last_probe_at).total_seconds() < eff_probe_interval:
                return False

        get_me_fn = getattr(target_bot, "get_me", None) if target_bot is not None else None
        if not callable(get_me_fn):
            return False

        observed_seq = _telegram_network_error_seq
        observed_inc["probe_in_flight"] = True
        observed_inc["last_probe_at"] = current

    probe_ok = False
    probe_transient_err = False
    try:
        try:
            me = await get_me_fn()
            probe_ok = me is not None and bool(getattr(me, "id", None))
        except Exception as probe_exc:
            probe_ok = False
            probe_transient_err = is_transient_telegram_network_error(probe_exc)
            logger.warning(
                "Telegram recovery getMe probe failed: error_type=%s",
                type(probe_exc).__name__,
            )
    except BaseException:
        observed_inc["probe_in_flight"] = False
        raise

    async with lock:
        observed_inc["probe_in_flight"] = False
        if not probe_ok:
            if probe_transient_err:
                _telegram_network_error_seq += 1
                prev_last = observed_inc.get("last_seen")
                observed_inc["last_seen"] = current if (prev_last is None or current >= prev_last) else prev_last
                observed_inc["error_seq"] = _telegram_network_error_seq
            return False

        # Abort if another error arrived while getMe was in flight or state changed concurrently
        if (
            _active_telegram_network_incident is not observed_inc
            or _telegram_network_error_seq != observed_seq
            or observed_inc.get("alert_in_flight")
            or observed_inc.get("recovery_in_flight")
        ):
            return False

        if int(observed_inc.get("alert_count", 0)) <= 0:
            # Outage alert was never delivered — close silently without confusing recovery notice
            _active_telegram_network_incident = None
            _telegram_network_error_events.clear()
            return False

        observed_inc["recovery_in_flight"] = True
        first_seen = observed_inc.get("first_seen") or current
        eff_bot_name = bot_name or observed_inc.get("bot_name")

    duration_str = format_age((current - first_seen).total_seconds())
    text = format_admin_alert_card(
        icon="✅",
        title="Восстановление: связь с Telegram API / прокси в норме",
        bot_name=eff_bot_name,
        what_happened="Связь с Telegram подтверждена повторной проверкой, бот снова стабильно обрабатывает запросы.",
        consequence="Временные задержки и ошибки доставки завершены; бот работает в штатном режиме.",
        action="Вмешательство администратора не требуется; если сбой повторится, придёт новое уведомление.",
        tech_lines_html=[
            f"Длительность сбоя: <code>{html.escape(duration_str)}</code> | Время: <code>{_format_msk_timestamp(current)}</code>",
        ],
    )
    sent = False
    try:
        sent = await _dispatch_admin_alert_text(
            target_bot,
            text,
            alert_type="telegram_network_recovered",
            metadata={"duration": duration_str},
        )
    finally:
        observed_inc["recovery_in_flight"] = False
        if sent and _active_telegram_network_incident is observed_inc:
            _active_telegram_network_incident = None
            while _telegram_network_error_events and _telegram_network_error_events[0][0] <= current:
                _telegram_network_error_events.popleft()
    return sent


def _sanitize_provider_token(value: Any, *, default: str = "") -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_\-\.]", "", str(value or ""))[:32]
    return cleaned or default


def _sanitize_model_token(value: Any, *, default: str = "—") -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_\-\./:]", "", str(value or ""))[:64]
    return cleaned or default


def _format_safe_technical_meta(
    *,
    http_status: Optional[int] = None,
    detail_code: Optional[str] = None,
    classification: Optional[str] = None,
    err_type_str: Optional[str] = None,
) -> str:
    parts: list[str] = []
    if isinstance(http_status, int) and not isinstance(http_status, bool) and 100 <= http_status <= 599:
        parts.append(f"HTTP: <code>{http_status}</code>")
    safe_detail = _sanitize_optional_tech_code(detail_code)
    cls_norm = str(classification or "").strip().lower()
    err_norm = str(err_type_str or "").strip().lower()
    if safe_detail and safe_detail != str(http_status or "") and safe_detail.lower() not in {cls_norm, err_norm, "unspecified"}:
        parts.append(f"Код: <code>{html.escape(safe_detail)}</code>")
    return " | ".join(parts)


def _extract_attempt_info(
    att: Optional[dict[str, Any]],
    *,
    provider: Optional[str] = None,
    model: Optional[str] = None,
    exc: Any = None,
    explicit_classification: Optional[str] = None,
    has_executed_fallback: bool = False,
    per_provider: bool = False,
) -> dict[str, Any]:
    att_dict = att if isinstance(att, dict) else None
    p = _sanitize_provider_token((att_dict.get("provider") if att_dict else None) or provider, default="")
    m = _sanitize_model_token((att_dict.get("model") if att_dict else None) or model, default="—")
    st = str((att_dict.get("status") if att_dict else None) or "FAILED").strip().upper()
    is_success = st in ("SUCCESS", "TRUE", "1")
    is_not_called = st in ("CONFIGURATION_ERROR", "NOT_CALLED", "SKIPPED")

    detail_code = None
    if att_dict and att_dict.get("detail_code"):
        detail_code = _sanitize_optional_tech_code(att_dict.get("detail_code"))
    if detail_code is None and isinstance(exc, BaseException):
        detail_code = _extract_provider_error_code(exc)

    http_status = None
    if att_dict and isinstance(att_dict.get("http_status"), int):
        http_status = att_dict["http_status"]
    if http_status is None and isinstance(exc, BaseException):
        http_status = _extract_http_status(exc)

    canon_cls = "unknown"
    for cand in (
        att_dict.get("classification") if att_dict else None,
        explicit_classification,
        getattr(exc, "classification", None) if exc is not None else None,
    ):
        if cand:
            c = canonical_classification(cand)
            if c != "unknown":
                canon_cls = c
                break
    if canon_cls == "unknown" and isinstance(exc, BaseException):
        canon_cls, _ = classify_external_error(exc, provider=p or None)

    if detail_code and detail_code.lower() in _NOT_CALLED_DETAIL_CODES:
        is_not_called = True

    if is_success:
        reason_desc = "Ответ получен успешно"
        admin_action = ""
        tech_summary = "<code>success</code>"
    elif is_not_called:
        if detail_code and detail_code.lower() == "fallback_api_key_missing":
            reason_desc = "не вызывался: не указан API-ключ резервного провайдера"
        else:
            reason_desc = "не вызывался: некорректная конфигурация резервного провайдера"
        admin_action = "Требуется вмешательство администратора: проверьте настройки резервного провайдера и его API-ключ в админке бота."
        tech_summary = "<code>not_called</code> | <code>configuration</code>"
    else:
        reason_desc = describe_error_classification(canon_cls, provider=p or None, detail_code=detail_code)
        admin_action = describe_admin_action(
            canon_cls,
            fallback_succeeded=False,
            has_fallback_configured=has_executed_fallback,
            provider=p or None,
            detail_code=detail_code,
            per_provider=per_provider,
        )
        cls_label = canon_cls if canon_cls != "unknown" else "provider_failure"
        meta = _format_safe_technical_meta(http_status=http_status, detail_code=detail_code, classification=cls_label)
        tech_summary = f"<code>{html.escape(cls_label)}</code> | {meta}" if meta else f"<code>{html.escape(cls_label)}</code>"

    return {
        "provider": p,
        "has_provider": bool(p),
        "model": m,
        "has_model": m != "—",
        "is_success": is_success,
        "is_not_called": is_not_called,
        "classification": canon_cls,
        "detail_code": detail_code,
        "http_status": http_status,
        "reason_desc": reason_desc,
        "admin_action": admin_action,
        "tech_summary": tech_summary,
    }


def _format_ai_log_line(ai_log_ids: Optional[Sequence[Union[int, str]]], *, include_missing: bool) -> str:
    if ai_log_ids:
        safe_logs = [f"#{i}" for i in ai_log_ids if str(i).isdigit()]
        if safe_logs:
            label = "AI Log:" if len(safe_logs) == 1 else "AI Log IDs:"
            return f"{label} {', '.join(safe_logs)}"
    return "AI Log: не удалось сохранить" if include_missing else ""


def _resolve_safe_err_type(error_type: Optional[str], exception: Optional[BaseException], default: str = "AIServiceError") -> str:
    if error_type:
        et = str(error_type).strip()
        if et in KNOWN_EXCEPTION_NAMES or et.lower() in CANONICAL_CLASSES:
            return et
    if isinstance(exception, BaseException):
        t_name = type(exception).__name__
        if t_name in KNOWN_EXCEPTION_NAMES:
            return t_name
    return default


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
    provider: Optional[str] = None,
    model: Optional[str] = None,
    title: Optional[str] = None,
    fallback_provider: Optional[str] = None,
    fallback_model: Optional[str] = None,
    exception: Optional[Exception] = None,
    primary_error: Optional[Any] = None,
    fallback_error: Optional[Any] = None,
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
    """Send realtime terminal AI failure alert matching PsychoBot main (plain Russian, zero PII, 30m cooldown)."""
    clean_primary_prov = _sanitize_provider_token(primary_provider or provider, default="unknown")
    clean_primary_mod = _sanitize_model_token(primary_model or model, default="—")
    raw_fb = None if (not fallback_provider or str(fallback_provider).strip().lower() == "none") else str(fallback_provider).strip()
    clean_fb_prov = _sanitize_provider_token(raw_fb, default="") if raw_fb else None
    raw_fb_mod = None if (not fallback_model or str(fallback_model).strip().lower() == "none") else str(fallback_model).strip()
    clean_fb_mod = _sanitize_model_token(raw_fb_mod, default="—") if raw_fb_mod else "—"

    req_type_clean = str(request_type or "chat").strip().lower() or "chat"
    valid_attempts = [att for att in (provider_attempts or attempts or ()) if isinstance(att, dict)]

    canon_cls = canonical_classification(classification) if classification else "unknown"
    if canon_cls == "unknown" and isinstance(exception, BaseException):
        canon_cls, _ = classify_external_error(exception, provider=clean_primary_prov)
    cls_str = canon_cls if canon_cls != "unknown" else "provider_failure"

    b_name = resolve_bot_display_name(bot_name)
    fingerprint = f"Telegram:{b_name}:{req_type_clean}:{clean_primary_prov}:{clean_fb_prov or 'none'}:{cls_str}"
    flight_key = f"terminal:{fingerprint}"
    if flight_key in _in_flight_alert_keys or not _terminal_failure_cooldown.can_send(fingerprint):
        _terminal_failure_cooldown.record_suppressed(fingerprint)
        return False

    err_type_str = _resolve_safe_err_type(error_type, exception, default="AIServiceError")
    suppressed_prev = _terminal_failure_cooldown.get_suppressed_count(fingerprint)

    # Identify primary and fallback attempt dicts
    primary_att: Optional[dict[str, Any]] = None
    fallback_att: Optional[dict[str, Any]] = None
    for att in valid_attempts:
        r_role = str(att.get("attempt_role") or att.get("role") or "").strip().lower()
        r_kind = str(att.get("fallback_kind") or "").strip().lower()
        if r_kind == "provider" or (r_role == "fallback" and r_kind != "model"):
            fallback_att = att
        elif r_role == "primary" and primary_att is None:
            primary_att = att
    if primary_att is None and valid_attempts:
        primary_att = valid_attempts[0]
    if fallback_att is None and len(valid_attempts) >= 2:
        if clean_fb_prov:
            for idx in range(len(valid_attempts) - 1, 0, -1):
                if str(valid_attempts[idx].get("fallback_kind") or "").strip().lower() == "model":
                    continue
                if str(valid_attempts[idx].get("provider") or "").strip().lower() == clean_fb_prov.lower() or idx == len(valid_attempts) - 1:
                    fallback_att = valid_attempts[idx]
                    break
        else:
            last_att = valid_attempts[-1]
            if str(last_att.get("status") or "").strip().upper() in ("CONFIGURATION_ERROR", "NOT_CALLED", "SKIPPED"):
                fallback_att = last_att

    has_fallback_context = bool(clean_fb_prov or fallback_error is not None or fallback_att is not None)
    has_rich_pair = bool(primary_error is not None or fallback_error is not None or (primary_att is not None and fallback_att is not None))

    extra_lines: list[str] = []
    tech_lines: list[str] = []

    if has_fallback_context and has_rich_pair:
        primary_exc = primary_error if primary_error is not None else (
            exception if (fallback_error is None and fallback_att is not None and str(fallback_att.get("status") or "").upper() in ("CONFIGURATION_ERROR", "NOT_CALLED", "SKIPPED")) else None
        )
        fallback_exc = fallback_error if fallback_error is not None else (
            exception if (primary_error is not None and primary_error is not exception) else (exception if fallback_att is not None else None)
        )
        fb_info = _extract_attempt_info(
            fallback_att,
            provider=clean_fb_prov,
            model=clean_fb_mod,
            exc=fallback_exc,
            explicit_classification=cls_str if (fallback_exc is None and fallback_att is None) else None,
            has_executed_fallback=True,
            per_provider=True,
        )
        prim_info = _extract_attempt_info(
            primary_att,
            provider=clean_primary_prov,
            model=clean_primary_mod,
            exc=primary_exc,
            has_executed_fallback=not fb_info["is_not_called"],
            per_provider=True,
        )
        prim_disp = f"{prim_info['provider'] or clean_primary_prov} / {prim_info['model'] or clean_primary_mod}"
        if fb_info["is_not_called"]:
            what_happened = "Основной AI-провайдер не сработал, а резервный провайдер настроен некорректно и не был вызван."
            consequence = "AI-запрос завершился сбоем (резервный запрос не отправлялся), ответ от ИИ по этому запросу не получен."
            fb_disp = (
                f"{fb_info['provider']} / {fb_info['model']}"
                if fb_info["has_provider"]
                else "не настроен"
            )
            extra_lines.append(
                f"<b>Основной:</b> {html.escape(prim_disp)} ❌ — {html.escape(_lowercase_first(prim_info['reason_desc']))}"
            )
            extra_lines.append(
                f"<b>Резервный:</b> {html.escape(fb_disp)} ⚙️ — {html.escape(fb_info['reason_desc'])}"
            )
            tech_lines.append(f"Основной сбой: {prim_info['tech_summary']}")
            tech_lines.append(f"Резервный: {fb_info['tech_summary']}")
            eff_cls_display = prim_info["classification"] if prim_info["classification"] != "unknown" else cls_str
        else:
            causes_differ = (
                prim_info["classification"] != fb_info["classification"]
                or prim_info["reason_desc"] != fb_info["reason_desc"]
            )
            prim_http = prim_info["http_status"]
            fb_http = fb_info["http_status"]
            if prim_http is not None and fb_http is not None and prim_http == fb_http and causes_differ:
                what_happened = f"Не сработали основной и резервный AI-провайдеры (оба вернули HTTP {prim_http}, но причины сбоя разные)."
            elif causes_differ:
                what_happened = "Не сработали основной и резервный AI-провайдеры (причины сбоя у них разные)."
            else:
                what_happened = "Не сработали основной и резервный AI-провайдеры."
            consequence = "AI-запрос завершился сбоем на обоих провайдерах, ответ от ИИ по этому запросу не получен."
            fb_disp = f"{fb_info['provider'] or clean_fb_prov or 'не указан'} / {fb_info['model'] or clean_fb_mod}"
            extra_lines.append(
                f"<b>Основной:</b> {html.escape(prim_disp)} ❌ — {html.escape(_lowercase_first(prim_info['reason_desc']))}"
            )
            extra_lines.append(
                f"<b>Резервный:</b> {html.escape(fb_disp)} ❌ — {html.escape(_lowercase_first(fb_info['reason_desc']))}"
            )
            tech_lines.append(f"Основной сбой: {prim_info['tech_summary']}")
            tech_lines.append(f"Резервный сбой: {fb_info['tech_summary']}")
            eff_cls_display = cls_str

        prim_label = f"Основной ({prim_info['provider'] or clean_primary_prov})"
        fb_label = f"Резервный ({fb_info['provider']})" if fb_info["has_provider"] else "Резервный"
        action_html = (
            f"\n• <b>{html.escape(prim_label)}:</b> {html.escape(prim_info['admin_action'])}\n"
            f"• <b>{html.escape(fb_label)}:</b> {html.escape(fb_info['admin_action'])}"
        )
    elif has_fallback_context:
        detail_code = _extract_provider_error_code(exception)
        reason_desc = describe_error_classification(cls_str, provider=clean_primary_prov, detail_code=detail_code)
        reason_lower = _lowercase_first(reason_desc)
        extra_lines.append(f"<b>Основной:</b> {html.escape(clean_primary_prov)} / {html.escape(clean_primary_mod)} ❌")
        if cls_str == "configuration":
            what_happened = f"Основной AI-провайдер не сработал, а резервный провайдер настроен некорректно и не был вызван — {reason_lower}."
            consequence = "AI-запрос завершился сбоем (резервный запрос не отправлялся), ответ от ИИ по этому запросу не получен."
            extra_lines.append(f"<b>Резервный:</b> {html.escape(clean_fb_prov or 'не настроен')} / {html.escape(clean_fb_mod)} ⚙️ — не вызывался")
        else:
            what_happened = f"Не сработали основной и резервный AI-провайдеры — {reason_lower}."
            consequence = "AI-запрос завершился сбоем на обоих провайдерах, ответ от ИИ по этому запросу не получен."
            extra_lines.append(f"<b>Резервный:</b> {html.escape(clean_fb_prov or 'не указан')} / {html.escape(clean_fb_mod)} ❌")
        action_text = describe_admin_action(
            cls_str,
            fallback_succeeded=False,
            has_fallback_configured=bool(clean_fb_prov and cls_str != "configuration"),
            provider=clean_primary_prov,
            detail_code=detail_code,
        )
        action_html = f" {html.escape(action_text)}"
        meta = _format_safe_technical_meta(http_status=_extract_http_status(exception), detail_code=detail_code, classification=cls_str, err_type_str=err_type_str)
        if meta:
            tech_lines.append(meta)
        eff_cls_display = cls_str
    else:
        single_exc = primary_error if primary_error is not None else exception
        prim_info = _extract_attempt_info(
            primary_att,
            provider=clean_primary_prov,
            model=clean_primary_mod,
            exc=single_exc,
            explicit_classification=cls_str if cls_str != "provider_failure" else None,
            has_executed_fallback=False,
            per_provider=False,
        )
        what_happened = f"AI-провайдер не смог выполнить запрос — {_lowercase_first(prim_info['reason_desc'])}."
        consequence = "AI-запрос завершился сбоем (резервный провайдер не вызывался), ответ от ИИ по этому запросу не получен."
        extra_lines.append(f"<b>Основной:</b> {html.escape(clean_primary_prov)} / {html.escape(clean_primary_mod)} ❌")
        action_html = f" {html.escape(prim_info['admin_action'])}"
        eff_cls_display = prim_info["classification"] if prim_info["classification"] != "unknown" else cls_str
        meta = _format_safe_technical_meta(http_status=prim_info["http_status"], detail_code=prim_info["detail_code"], classification=eff_cls_display, err_type_str=err_type_str)
        if meta:
            tech_lines.append(meta)

    # Show intermediate attempts only when there are more than 2 (avoid duplicating Основной/Резервный)
    if len(valid_attempts) > 2:
        attempt_lines = []
        for att in valid_attempts:
            info = _extract_attempt_info(att, per_provider=True)
            mark = "✅" if info["is_success"] else ("⚙️" if info["is_not_called"] else "❌")
            p_disp = info["provider"] or "не указан"
            m_disp = info["model"] or "—"
            suffix = "" if info["is_success"] else f" — {html.escape(_lowercase_first(info['reason_desc']))}"
            attempt_lines.append(f"• {html.escape(p_disp)} / {html.escape(m_disp)} {mark}{suffix}")
        extra_lines.append("<b>Попытки:</b>\n" + "\n".join(attempt_lines))

    title_suffix = _format_operation_title_suffix(req_type_clean)
    if title:
        clean_title = sanitize_secret_values(str(title).strip())
        match_header = re.match(r"^🚨\s*<b>(?:\[.*?\])?\s*(.*?)\s*</b>$", clean_title, flags=re.DOTALL)
        inner_title = match_header.group(1) if match_header else clean_title
    else:
        inner_title = f"Сбой ИИ {title_suffix}"

    if suppressed_prev > 0:
        tech_lines.append(f"Подавлено повторов за окно паузы: <code>{suppressed_prev}</code>")
    tech_lines.append(f"Канал: <code>{html.escape(req_type_clean)}</code> | Классификация: <code>{html.escape(eff_cls_display)}</code>")
    tech_lines.append(_format_ai_log_line(ai_log_ids, include_missing=True))

    text_lines = [
        f"🚨 <b>[Telegram] {html.escape(inner_title)}</b>",
        "",
        f"<b>Бот:</b> {format_bot_identity_line(b_name)}",
        f"<b>Операция:</b> {html.escape(format_operation_label(req_type_clean))}",
        f"<b>Что произошло:</b> {html.escape(what_happened)}",
        *extra_lines,
        f"<b>Последствия:</b> {html.escape(consequence)}",
        f"<b>Что делать:</b>{action_html}",
        "",
        "<i>Технические детали:</i>",
        *tech_lines,
    ]
    text = sanitize_secret_values("\n".join(text_lines))

    _in_flight_alert_keys.add(flight_key)
    try:
        sent = await _dispatch_admin_alert_text(
            bot,
            text,
            alert_type="terminal_ai_failure",
            metadata={
                "primary_provider": clean_primary_prov,
                "primary_model": clean_primary_mod,
                "fallback_provider": clean_fb_prov,
                "fallback_model": clean_fb_mod if clean_fb_prov else None,
                "ai_log_ids": ai_log_ids,
                "classification": eff_cls_display,
                "error_type": err_type_str,
                "request_type": req_type_clean,
            },
        )
    finally:
        _in_flight_alert_keys.discard(flight_key)
    if sent:
        _terminal_failure_cooldown.mark_sent(fingerprint)
        service_key = f"{clean_primary_prov}:{clean_primary_mod}:{req_type_clean}"
        _degraded_ai_services[service_key] = {
            "provider": clean_primary_prov,
            "model": clean_primary_mod,
            "request_type": req_type_clean,
            "classification": eff_cls_display,
            "failed_at": _utc_now(),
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
    """Send ONE deduplicated recovery notification matching PsychoBot ai_incident_manager (resolved)."""
    clean_prov = _sanitize_provider_token(provider, default="unknown")
    clean_mod = _sanitize_model_token(model, default="—")
    req_type_clean = str(request_type or "chat").strip().lower() or "chat"
    service_key = f"{clean_prov}:{clean_mod}:{req_type_clean}"

    prev_incident = _degraded_ai_services.get(service_key)
    flight_key = f"ai_rec:{service_key}"
    if prev_incident is None or flight_key in _in_flight_alert_keys:
        return False

    now = _utc_now()
    failed_at = prev_incident.get("failed_at")
    duration_str = format_age((now - failed_at).total_seconds()) if isinstance(failed_at, datetime) else "менее 1 мин"
    prev_cls = str(prev_incident.get("classification") or "unknown")
    canon_prev = canonical_classification(prev_cls)
    prev_reason = ""
    if canon_prev != "unknown":
        prev_reason = f" («{_lowercase_first(describe_error_classification(canon_prev, provider=clean_prov))}»)"

    text = format_admin_alert_card(
        icon="✅",
        title="AI-провайдер восстановил работу",
        operation=format_operation_label(req_type_clean),
        bot_name=bot_name,
        what_happened=(
            f"После ранее зафиксированного сбоя{prev_reason} подтверждено успешное выполнение "
            "AI-запроса для этой операции."
        ),
        extra_lines_html=[
            f"<b>Провайдер и модель:</b> <code>{html.escape(clean_prov)}</code> / <code>{html.escape(clean_mod)}</code> ✅"
        ],
        consequence=(
            "Активный инцидент для указанной операции и модели закрыт по факту успешного выполнения запроса "
            "(это не гарантирует стабильность по другим операциям и моделям)."
        ),
        action="Срочное вмешательство администратора не требуется; если сбой повторится, придёт новое уведомление.",
        tech_lines_html=[
            f"Канал: <code>{html.escape(req_type_clean)}</code> | Предыдущий сбой: <code>{html.escape(prev_cls)}</code>",
            f"Длительность: <code>{html.escape(duration_str)}</code> | Время: <code>{_format_msk_timestamp(now)}</code>",
        ],
    )
    _in_flight_alert_keys.add(flight_key)
    try:
        sent = await _dispatch_admin_alert_text(
            bot,
            text,
            alert_type="ai_service_recovered",
            metadata={
                "provider": clean_prov,
                "model": clean_mod,
                "previous_classification": prev_cls,
                "request_type": req_type_clean,
                "duration": duration_str,
            },
        )
    finally:
        _in_flight_alert_keys.discard(flight_key)
    if sent:
        _degraded_ai_services.pop(service_key, None)
    return sent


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
    """Send notification that reserve AI provider succeeded, matching PsychoBot main (plain Russian, zero PII, 30m cooldown)."""
    clean_primary_prov = _sanitize_provider_token(primary_provider or failed_provider, default="Unknown")
    clean_primary_mod = _sanitize_model_token(primary_model or failed_model, default="—")
    clean_fallback_prov = _sanitize_provider_token(fallback_provider, default="Unknown")
    clean_fallback_mod = _sanitize_model_token(fallback_model, default="—")
    req_type_clean = str(request_type or "chat").strip().lower() or "chat"
    b_name = resolve_bot_display_name(bot_name)

    fingerprint = f"fallback:Telegram:{b_name}:{req_type_clean}:{clean_primary_prov}:{clean_fallback_prov}"
    flight_key = f"fallback:{fingerprint}"
    if flight_key in _in_flight_alert_keys or not _fallback_used_cooldown.can_send(fingerprint):
        _fallback_used_cooldown.record_suppressed(fingerprint)
        return False

    err_target = primary_error or reason or failure_reason
    eff_attempts = [att for att in (provider_attempts or attempts or ()) if isinstance(att, dict)]

    # Resolve canonical classification strictly from typed exception, allowlisted code, or primary attempt metadata
    canon_cls = "unknown"
    detail_code: Optional[str] = None
    http_status: Optional[int] = None
    if isinstance(err_target, BaseException):
        canon_cls, _ = classify_external_error(err_target, provider=clean_primary_prov)
        detail_code = _extract_provider_error_code(err_target)
        http_status = _extract_http_status(err_target)
    elif isinstance(err_target, str):
        safe_token = _sanitize_optional_tech_code(err_target)
        if safe_token:
            canon_cls = canonical_classification(safe_token)
            detail_code = safe_token.lower()

    if canon_cls == "unknown" and eff_attempts:
        for att in eff_attempts:
            st = str(att.get("status") or "").strip().lower()
            if st not in ("success", "true", "1"):
                att_cls = canonical_classification(att.get("classification"))
                if att_cls != "unknown":
                    canon_cls = att_cls
                if detail_code is None and att.get("detail_code"):
                    detail_code = _sanitize_optional_tech_code(att.get("detail_code"))
                if http_status is None and isinstance(att.get("http_status"), int):
                    http_status = att["http_status"]
                break

    cls_str = canon_cls if canon_cls != "unknown" else "fallback_recovery"
    reason_desc = describe_error_classification(cls_str, provider=clean_primary_prov, detail_code=detail_code)
    what_happened = (
        f"Основной AI-провайдер не сработал — {_lowercase_first(reason_desc)}. "
        "Бот автоматически переключился на резервный провайдер."
    )
    if canon_cls in OPERATOR_CLASSES and (detail_code or "").lower() != "openrouter_in_flight_budget":
        consequence = "Ответ от резервного AI-провайдера получен успешно, но основной провайдер остаётся неисправным."
    else:
        consequence = "Ответ от резервного AI-провайдера получен успешно."

    admin_action = describe_admin_action(
        cls_str,
        fallback_succeeded=True,
        provider=clean_primary_prov,
        detail_code=detail_code,
    )

    extra_lines = [
        f"<b>Основной:</b> {html.escape(clean_primary_prov)} / {html.escape(clean_primary_mod)} ❌",
        f"<b>Резервный:</b> {html.escape(clean_fallback_prov)} / {html.escape(clean_fallback_mod)} ✅",
    ]
    if len(eff_attempts) > 2:
        attempt_lines = []
        for att in eff_attempts:
            info = _extract_attempt_info(att, per_provider=True)
            mark = "✅" if info["is_success"] else ("⚙️" if info["is_not_called"] else "❌")
            suffix = "" if info["is_success"] else f" — {html.escape(_lowercase_first(info['reason_desc']))}"
            attempt_lines.append(f"• {html.escape(info['provider'] or 'не указан')} / {html.escape(info['model'])} {mark}{suffix}")
        extra_lines.append("<b>Попытки:</b>\n" + "\n".join(attempt_lines))

    tech_lines = [
        f"Канал: <code>{html.escape(req_type_clean)}</code> | Классификация: <code>{html.escape(cls_str)}</code>",
    ]
    meta = _format_safe_technical_meta(http_status=http_status, detail_code=detail_code, classification=cls_str)
    if meta:
        tech_lines.append(meta)
    ai_log_line = _format_ai_log_line(ai_log_ids, include_missing=False)
    if ai_log_line:
        tech_lines.append(ai_log_line)

    title_type = _format_operation_title_suffix(req_type_clean)
    text = format_admin_alert_card(
        icon="ℹ️",
        title=f"Использован резервный AI-провайдер {title_type}",
        operation=format_operation_label(req_type_clean),
        bot_name=b_name,
        what_happened=what_happened,
        extra_lines_html=extra_lines,
        consequence=consequence,
        action=admin_action,
        tech_lines_html=tech_lines,
    )

    _in_flight_alert_keys.add(flight_key)
    try:
        sent = await _dispatch_admin_alert_text(
            bot,
            text,
            alert_type="fallback_used",
            metadata={
                "primary_provider": clean_primary_prov,
                "primary_model": clean_primary_mod,
                "fallback_provider": clean_fallback_prov,
                "fallback_model": clean_fallback_mod,
                "ai_log_ids": ai_log_ids,
                "request_type": req_type_clean,
                "classification": cls_str,
            },
        )
    finally:
        _in_flight_alert_keys.discard(flight_key)
    if sent:
        _fallback_used_cooldown.mark_sent(fingerprint)
        if canon_cls in OPERATOR_CLASSES and (detail_code or "").lower() != "openrouter_in_flight_budget":
            service_key = f"{clean_primary_prov}:{clean_primary_mod}:{req_type_clean}"
            _degraded_ai_services[service_key] = {
                "provider": clean_primary_prov,
                "model": clean_primary_mod,
                "request_type": req_type_clean,
                "classification": cls_str,
                "failed_at": _utc_now(),
            }
    return sent


def _looks_like_technical_details(text: str) -> bool:
    if not text:
        return True
    low = text.lower()
    return any(
        marker in low
        for marker in (
            "traceback (most recent call last)",
            "detail_redacted=",
            "error_type=",
            "trace_id=",
            "application_internal",
            '{"',
            "'{",
        )
    )


async def send_worker_recovered_alert(
    bot: Optional[Bot],
    *,
    worker_name: str,
    downtime_seconds: Optional[float] = None,
    bot_name: Optional[str] = None,
) -> bool:
    """Send ONE recovery notice when a previously alerted background task resumes normally."""
    flight_key = f"wrk_rec:{worker_name}"
    if flight_key in _in_flight_alert_keys:
        return False
    prev = _active_worker_incidents.get(worker_name)
    now = _utc_now()
    if downtime_seconds is None and prev and isinstance(prev.get("failed_at"), datetime):
        downtime_seconds = (now - prev["failed_at"]).total_seconds()
    duration_str = format_age(downtime_seconds or 0)
    label = WORKER_LABELS.get(worker_name, worker_name)
    text = format_admin_alert_card(
        icon="✅",
        title="Фоновая задача восстановила работу",
        operation=label,
        bot_name=bot_name,
        what_happened=f"Задача «{label}» успешно перезапустилась и снова работает штатно.",
        consequence="Временная пауза в работе этой задачи завершена.",
        action="Вмешательство администратора не требуется.",
        tech_lines_html=[
            f"Длительность: <code>{html.escape(duration_str)}</code> | Время: <code>{_format_msk_timestamp(now)}</code>",
        ],
    )
    _in_flight_alert_keys.add(flight_key)
    try:
        sent = await _dispatch_admin_alert_text(
            bot,
            text,
            alert_type="worker_recovered",
            metadata={"worker": worker_name, "duration": duration_str},
        )
    finally:
        _in_flight_alert_keys.discard(flight_key)
    if sent:
        _active_worker_incidents.pop(worker_name, None)
    return sent


def mark_worker_incident_alerted(worker_name: str) -> None:
    _active_worker_incidents[worker_name] = {"failed_at": _utc_now()}


def has_active_worker_incident(worker_name: str) -> bool:
    return worker_name in _active_worker_incidents


async def send_kb_quota_alert(
    bot: Optional[Bot],
    *,
    filename: str,
    recipient_ids: Optional[Sequence[int]] = None,
) -> bool:
    """Send deduplicated plain-Russian alert when KB indexing provider runs out of quota/balance."""
    key = "kb_indexing:insufficient_balance_quota"
    flight_key = f"kb_quota:{key}"
    if flight_key in _in_flight_alert_keys or not _kb_quota_alert_cooldown.can_send(key):
        _kb_quota_alert_cooldown.record_suppressed(key)
        return False
    safe_name = sanitize_secret_values(str(filename or "файл"))[:120]
    text = format_admin_alert_card(
        icon="🚨",
        title="Недостаточно средств для индексации базы знаний",
        operation="Индексация базы знаний",
        what_happened=(
            f"На балансе API-провайдера (OpenAI) закончились средства или исчерпана квота, "
            f"поэтому файл «{safe_name}» не удалось обработать."
        ),
        consequence="Новые материалы базы знаний не будут добавляться в поиск ИИ до пополнения баланса.",
        action="Требуется вмешательство администратора: пополните баланс OpenAI в кабинете провайдера и повторите загрузку файла.",
        tech_lines_html=[
            f"Время: <code>{_format_msk_timestamp()}</code>",
        ],
    )
    _in_flight_alert_keys.add(flight_key)
    try:
        sent = await _dispatch_admin_alert_text(
            bot,
            text,
            alert_type="kb_quota_exhausted",
            metadata={"filename": safe_name},
            recipient_ids=recipient_ids,
        )
    finally:
        _in_flight_alert_keys.discard(flight_key)
    if sent:
        _kb_quota_alert_cooldown.mark_sent(key)
    return sent


def _is_service_level_critical_stage(stage: Optional[str]) -> bool:
    norm = str(stage or "").strip().lower()
    return norm in _SERVICE_LEVEL_CRITICAL_STAGES or norm.startswith("worker:")


def _resolve_event_id(event_id: Optional[str], extra: Optional[dict[str, Any]]) -> Optional[str]:
    if event_id is not None and str(event_id).strip():
        return str(event_id).strip()[:160]
    if isinstance(extra, dict):
        for key in _EXTRA_EVENT_ID_KEYS:
            val = extra.get(key)
            if val is not None and str(val).strip():
                return f"{key}:{str(val).strip()}"[:160]
    return None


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
    what_happened: Optional[str] = None,
    consequence: Optional[str] = None,
    action: Optional[str] = None,
    operation_label: Optional[str] = None,
    critical: bool = False,
    suppress_transient: bool = True,
    trace_id: Optional[str] = None,
    event_id: Optional[str] = None,
) -> bool:
    """General admin error notification: full diagnostics in logs, plain-Russian card in Telegram.

    Guarantees:
    - Never includes JSON blobs, Python tracebacks, raw str(exc), or internal jargon in Telegram alerts.
    - Suppresses single benign or transient Telegram network errors (escalating prolonged outages via
      record_telegram_network_error), EXCEPT when `critical=True` or the stage is payment/crisis/data-loss.
    - Records cooldown strictly AFTER confirmed delivery to at least one admin.
    """
    try:
        eff_trace_id = trace_id or (str(extra.get("trace_id")) if isinstance(extra, dict) and extra.get("trace_id") else None) or _current_trace_id()
        root_exc = root_cause_exception(exception)
        if classification_override:
            classification = canonical_classification(classification_override)
        elif exception is not None:
            classification, _ = classify_external_error(exception, provider=provider)
        else:
            classification = "unknown"

        is_critical = bool(critical or is_critical_payment_or_safety_stage(stage))

        # Log full privacy-safe technical context (stack frames only — never raw str(exc) with user text)
        log_parts = [f"admin_error_event title={title!r}"]
        if stage:
            log_parts.append(f"stage={stage}")
        if user_id is not None:
            log_parts.append(f"user_id={user_id}")
        if provider:
            log_parts.append(f"provider={provider}")
        if model:
            log_parts.append(f"model={model}")
        log_parts.append(f"classification={classification}")
        if root_exc is not None:
            log_parts.append(f"error_type={type(root_exc).__name__}")
        if eff_trace_id:
            log_parts.append(f"trace_id={eff_trace_id}")
        if details:
            log_parts.append(f"details={sanitize_secret_values(details)[:400]}")
        if extra:
            log_parts.append(f"extra=({_safe_extra_text(extra)[:400]})")
        tb_frames = ""
        if exception is not None and include_traceback and getattr(exception, "__traceback__", None) is not None:
            tb_frames = "\n" + sanitize_secret_values("".join(traceback.format_tb(exception.__traceback__)))[-1500:]

        is_benign_tg = exception is not None and is_benign_telegram_error(exception)
        is_transient_tg = exception is not None and is_transient_telegram_network_error(exception)

        if is_critical:
            logger.critical("%s%s", " ".join(log_parts), tb_frames)
        elif is_benign_tg or is_transient_tg:
            logger.warning("%s", " ".join(log_parts))
        else:
            logger.error("%s%s", " ".join(log_parts), tb_frames)

        if is_critical and is_transient_tg:
            note_telegram_network_error_if_active()

        # Suppress single benign / transient Telegram network errors for non-critical flows
        if suppress_transient and not is_critical:
            if is_benign_tg:
                return False
            if is_transient_tg:
                method = getattr(exception, "method", None)
                method_name = type(method).__name__ if method is not None else None
                return await record_telegram_network_error(
                    bot,
                    exception,
                    stage=stage or "telegram",
                    method_name=method_name,
                )

        active_cooldown = cooldown or _default_admin_alert_cooldown
        err_sig = type(exception).__name__ if exception is not None else (details or title)
        eff_event_id = _resolve_event_id(event_id, extra)
        if is_critical and not _is_service_level_critical_stage(stage):
            # Per-event deduplication for critical payments, refunds, paid delivery, crisis, and data-loss alerts:
            # deduplicate retries of the SAME event, never independent events sharing an exception type.
            if eff_event_id:
                base_key = cooldown_key or f"{stage}:{provider}:{err_sig}"
                has_exact_id = (
                    base_key == eff_event_id
                    or base_key.endswith(f":{eff_event_id}")
                    or f":{eff_event_id}:" in base_key
                )
                dedup_key = base_key if has_exact_id else f"{base_key}:event:{eff_event_id}"
            elif cooldown_key:
                dedup_key = f"{cooldown_key}:uniq:{uuid.uuid4().hex}"
            else:
                dedup_key = f"critical:{stage}:{uuid.uuid4().hex}"
        else:
            dedup_key = cooldown_key or f"{stage}:{provider}:{err_sig}"

        flight_key = f"notify:{id(active_cooldown)}:{dedup_key}"
        if flight_key in _in_flight_alert_keys or not active_cooldown.can_send(dedup_key):
            active_cooldown.record_suppressed(dedup_key)
            logger.debug("Admin notification throttled by cooldown/in-flight: %s", dedup_key)
            return False

        eff_provider = provider
        if not eff_provider and exception is not None and any(
            type(item).__name__.startswith("Telegram") for item in exception_chain(exception)
        ):
            eff_provider = "Telegram"

        detail_code = _extract_provider_error_code(exception)
        if what_happened:
            eff_what = sanitize_secret_values(what_happened.strip())
        elif details and not _looks_like_technical_details(details.strip()):
            eff_what = sanitize_secret_values(_shorten(details.strip(), 400))
        elif exception is not None or classification != "unknown":
            eff_what = f"{describe_error_classification(classification, provider=eff_provider, detail_code=detail_code)}."
        else:
            eff_what = "Произошёл сбой; точная причина не определена."

        if consequence:
            eff_consequence = sanitize_secret_values(consequence.strip())
        elif is_critical:
            eff_consequence = "Операция могла не завершиться корректно. Подробности записаны в технические логи."
        else:
            eff_consequence = "Текущая операция завершилась сбоем. Бот продолжает работу."

        if action:
            eff_action = sanitize_secret_values(action.strip())
        else:
            eff_action = describe_admin_action(
                classification,
                fallback_succeeded=False,
                provider=eff_provider,
                detail_code=detail_code,
            )

        extra_lines: list[str] = []
        if provider:
            if model:
                extra_lines.append(f"<b>Провайдер и модель:</b> <code>{html.escape(provider)}</code> / <code>{html.escape(model)}</code>")
            else:
                extra_lines.append(f"<b>Сервис:</b> <code>{html.escape(provider)}</code>")

        diag_parts: list[str] = []
        if eff_trace_id:
            diag_parts.append(f"Событие: <code>{html.escape(eff_trace_id)}</code>")
        diag_parts.append(f"Время: <code>{_format_msk_timestamp()}</code>")

        admin_text = format_admin_alert_card(
            icon="🚨" if is_critical else "⚠️",
            title=sanitize_secret_values(title),
            operation=operation_label or format_operation_label(stage),
            user_line_html=(f"<b>Пользователь:</b> {_user_ref(user_id, username, full_name)}" if user_id is not None else None),
            what_happened=eff_what,
            extra_lines_html=extra_lines,
            consequence=eff_consequence,
            action=eff_action,
            tech_lines_html=[" | ".join(diag_parts)],
            tech_header="Для диагностики:",
        )

        _in_flight_alert_keys.add(flight_key)
        try:
            sent = await _dispatch_admin_alert_text(
                bot,
                admin_text,
                alert_type="general_error",
                metadata={
                    "title": title,
                    "provider": eff_provider,
                    "model": model,
                    "stage": stage,
                    "classification": classification,
                    "critical": is_critical,
                    "trace_id": eff_trace_id,
                    "event_id": eff_event_id,
                },
            )
        finally:
            _in_flight_alert_keys.discard(flight_key)
        if sent:
            active_cooldown.mark_sent(dedup_key)
        return sent
    except Exception as exc:
        logger.error("Error in notify_admins_about_error (safely ignored): %s", type(exc).__name__, exc_info=True)
        return False
