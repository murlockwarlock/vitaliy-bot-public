import html
import json
import logging
import re
from datetime import datetime, timedelta
from typing import Any, Optional

from database import AILog, Base, async_session_maker
from error_reporting import sanitize_secret_values
from logging_config import get_trace_id

logger = logging.getLogger("ai_logs")

REDACTED_PRIVATE_CONTENT_NOTICE = "[REDACTED: приватное содержимое скрыто по политике доступа]"

# Strictly allowlisted technical keys permitted inside sanitized diagnostics_json and SUPPORT views.
# Free-form provider error prose (e.g. provider_message, raw_body, prompt, messages) is excluded.
SAFE_DIAGNOSTIC_KEYS = frozenset({
    "provider",
    "model",
    "trace_id",
    "request_group_id",
    "usage",
    "cost_usd",
    "period_days",
    "quick_note_id",
    "entry_id",
    "command",
    "prompt_chars",
    "result_bytes",
    "http_status",
    "provider_code",
    "finish_reason",
    "attempt_no",
    "attempt_role",
    "error_classification",
    "error_type",
    "redacted",
    "mock",
})
_SAFE_CODE_TOKEN_RE = re.compile(r"^[A-Za-z0-9_.:/-]{1,64}$")
_SAFE_TECH_TOKEN_RE = re.compile(r"^[A-Za-z0-9_.:/@ -]{1,80}$")
_ALLOWED_USAGE_KEYS = ("prompt_tokens", "completion_tokens", "total_tokens")
_SAFE_INT_DIAG_KEYS = frozenset({
    "period_days",
    "quick_note_id",
    "entry_id",
    "prompt_chars",
    "result_bytes",
    "http_status",
    "attempt_no",
})
_SAFE_BOOL_DIAG_KEYS = frozenset({"redacted", "mock"})
_SAFE_CODE_DIAG_KEYS = frozenset({
    "trace_id",
    "request_group_id",
    "command",
    "provider_code",
    "finish_reason",
    "attempt_role",
    "error_classification",
    "error_type",
})
_SAFE_LABEL_DIAG_KEYS = frozenset({"provider", "model"})


def format_safe_metadata_token(value: Any, fallback: str = "не зафиксировано") -> str:
    """Return value only if it is a short ASCII technical identifier; otherwise redact."""
    if value is None:
        return fallback
    text = sanitize_secret_values(str(value)).strip()
    if not text:
        return fallback
    if _SAFE_CODE_TOKEN_RE.match(text):
        return text
    return REDACTED_PRIVATE_CONTENT_NOTICE


def sanitize_diagnostics_allowlist(diagnostics: Any) -> dict[str, Any]:
    """Extract strictly allowlisted technical fields from diagnostics (dict or JSON string).

    Drops arbitrary free-form fields (such as provider_message, raw_body, prompt, messages, or
    unstructured strings) that may echo private user dialogue/diary text from an AI provider.
    """
    parsed = diagnostics
    if isinstance(parsed, str):
        raw = parsed.strip()
        if not raw:
            return {}
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return {}
    if not isinstance(parsed, dict):
        return {}

    clean: dict[str, Any] = {}
    for key, value in parsed.items():
        if key not in SAFE_DIAGNOSTIC_KEYS or value is None:
            continue
        if key == "usage":
            if isinstance(value, dict):
                safe_usage: dict[str, int] = {}
                for ukey in _ALLOWED_USAGE_KEYS:
                    uval = value.get(ukey)
                    if isinstance(uval, int) and not isinstance(uval, bool) and uval >= 0:
                        safe_usage[ukey] = uval
                if safe_usage:
                    clean["usage"] = safe_usage
        elif key == "cost_usd":
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                clean["cost_usd"] = float(value)
        elif key in _SAFE_INT_DIAG_KEYS:
            if isinstance(value, int) and not isinstance(value, bool):
                clean[key] = value
        elif key in _SAFE_BOOL_DIAG_KEYS:
            if isinstance(value, bool):
                clean[key] = value
        elif key in _SAFE_CODE_DIAG_KEYS:
            if isinstance(value, int) and not isinstance(value, bool):
                clean[key] = str(value)
            elif isinstance(value, str):
                candidate = sanitize_secret_values(value).strip()
                if candidate and _SAFE_CODE_TOKEN_RE.match(candidate):
                    clean[key] = candidate
        elif key in _SAFE_LABEL_DIAG_KEYS:
            if isinstance(value, str):
                candidate = sanitize_secret_values(value).strip()
                if candidate and _SAFE_TECH_TOKEN_RE.match(candidate):
                    clean[key] = candidate
    return clean


def build_safe_error_summary(
    exc: Any,
    *,
    error_classification: Optional[str] = None,
    http_status: Optional[int] = None,
    provider: Optional[str] = None,
    allow_raw: bool = False,
) -> str:
    """Build a technical error summary that NEVER leaks raw provider/user prose by default.

    AI provider SDK exceptions frequently quote user prompts, diary excerpts, or safety-filtered
    fragments inside str(exc). When allow_raw=False (default), only structured technical tokens
    (exception class, error classification, provider, HTTP status, allowlisted code, char length)
    are emitted.
    """
    if allow_raw:
        raw_text = sanitize_secret_values(str(exc) if exc is not None else "")
        return raw_text[:500] or "UnknownError"

    exc_type = type(exc).__name__ if isinstance(exc, BaseException) else "AIServiceError"
    eff_http = http_status
    if eff_http is None and isinstance(exc, BaseException):
        raw_http = getattr(exc, "status_code", getattr(exc, "http_status", None))
        if isinstance(raw_http, int) and not isinstance(raw_http, bool):
            eff_http = raw_http

    raw_code = getattr(exc, "code", None) if isinstance(exc, BaseException) else None
    safe_code: Optional[str] = None
    if isinstance(raw_code, str) and _SAFE_CODE_TOKEN_RE.match(raw_code.strip()):
        safe_code = raw_code.strip()
    elif isinstance(raw_code, int) and not isinstance(raw_code, bool):
        safe_code = str(raw_code)

    cls_token = (
        error_classification.strip()
        if isinstance(error_classification, str) and _SAFE_CODE_TOKEN_RE.match(error_classification.strip())
        else "unknown"
    )
    parts = [f"category={cls_token}"]
    if isinstance(provider, str) and _SAFE_TECH_TOKEN_RE.match(provider.strip()):
        parts.append(f"provider={provider.strip()}")
    if isinstance(eff_http, int) and not isinstance(eff_http, bool):
        parts.append(f"http_status={eff_http}")
    if safe_code:
        parts.append(f"code={safe_code}")
    raw_len = len(str(exc)) if exc is not None else 0
    parts.append("detail_redacted=true")
    parts.append(f"raw_chars={raw_len}")
    return f"{exc_type} [{', '.join(parts)}]"


def build_safe_error_diagnostics(
    exc: Any,
    *,
    provider: Optional[str] = None,
    model: Optional[str] = None,
    error_classification: Optional[str] = None,
    http_status: Optional[int] = None,
    extra: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Build strictly allowlisted technical diagnostics for an AI error attempt."""
    eff_http = http_status
    if eff_http is None and isinstance(exc, BaseException):
        raw_http = getattr(exc, "status_code", getattr(exc, "http_status", None))
        if isinstance(raw_http, int) and not isinstance(raw_http, bool):
            eff_http = raw_http

    raw_code = getattr(exc, "code", None) if isinstance(exc, BaseException) else None
    payload: dict[str, Any] = dict(extra or {})
    if provider is not None:
        payload["provider"] = provider
    if model is not None:
        payload["model"] = model
    if isinstance(exc, BaseException):
        payload["error_type"] = type(exc).__name__
    if error_classification is not None:
        payload["error_classification"] = error_classification
    if eff_http is not None:
        payload["http_status"] = eff_http
    if raw_code is not None:
        payload["provider_code"] = raw_code
    trace_id = get_trace_id()
    if trace_id and trace_id != "-":
        payload.setdefault("trace_id", trace_id)
    payload["redacted"] = True
    return sanitize_diagnostics_allowlist(payload)

AI_PLATFORM_TELEGRAM = "telegram"
AI_CONTEXT_MAIN = "main"
AI_CONTEXT_TOPIC = "topic"


def apply_ai_log_context(
    log: Any,
    *,
    platform: str = "telegram",
    topic_id: Optional[int] = None,
    topic_slug: Optional[str] = None,
    topic_name: Optional[str] = None,
) -> None:
    log.platform = platform
    if topic_slug or (topic_id is not None and topic_id != 0):
        log.context_kind = AI_CONTEXT_TOPIC
        log.topic_id = topic_id
        log.topic_slug = topic_slug
        log.topic_name_snapshot = topic_name or topic_slug
    else:
        log.context_kind = AI_CONTEXT_MAIN
        log.topic_id = None
        log.topic_slug = None
        log.topic_name_snapshot = None


def ai_log_context_label(log: Any) -> str:
    context_kind = getattr(log, "context_kind", None)
    if context_kind == AI_CONTEXT_MAIN:
        return "Основной диалог"
    if context_kind == AI_CONTEXT_TOPIC:
        name = (getattr(log, "topic_name_snapshot", None) or getattr(log, "topic_slug", None) or "").strip()
        if name:
            return f"Тема диалога — «{name}»"
        t_id = getattr(log, "topic_id", None)
        if t_id is not None:
            return f"Тема диалога — ID {t_id}"
    slug = getattr(log, "topic_slug", None)
    if slug:
        return f"Тема диалога — «{slug}»"
    return "Основной диалог"


def format_msk(dt: Optional[datetime], fmt: str = "%d.%m %H:%M") -> str:
    if dt is None:
        return "--.-- --:--"
    # MSK is UTC+3
    msk_dt = dt + timedelta(hours=3)
    return msk_dt.strftime(fmt)


def build_ai_attempt_txt_file(log_entry: Any, *, redact_private_content: bool = False) -> str:
    """Format downloadable diagnostic log file with mandatory secret sanitization and optional content redaction."""
    status = (getattr(log_entry, "status", None) or "success").upper()
    req_group = getattr(log_entry, "request_group_id", None) or "не зафиксирован"
    attempt = getattr(log_entry, "attempt_no", None) or 1
    role = (getattr(log_entry, "attempt_role", None) or "primary").upper()

    created_at = getattr(log_entry, "created_at", None)
    ts_str = str(created_at) if created_at else "не зафиксирован"

    platform = getattr(log_entry, "platform", None) or "telegram"
    user_id = getattr(log_entry, "user_id", None)
    disp_user_id = str(user_id) if user_id is not None else "не указан"

    dialogue_id = getattr(log_entry, "dialogue_id", None) or "не зафиксирован"
    topic_str = ai_log_context_label(log_entry)

    provider = getattr(log_entry, "provider", None) or "не указан"
    model = getattr(log_entry, "model", None) or "не указан"
    lat = getattr(log_entry, "latency_ms", None)
    lat_str = f"{lat} ms ({lat / 1000:.2f} сек)" if lat is not None else "не измерялось"

    http_status = getattr(log_entry, "http_status", None)
    http_str = str(http_status) if http_status is not None else "не зафиксирован"

    raw_error_type = getattr(log_entry, "error_type", None)
    raw_error_cls = getattr(log_entry, "error_classification", None)
    raw_error_msg = getattr(log_entry, "error_message", None)
    raw_diagnostics = getattr(log_entry, "diagnostics_json", None)
    raw_finish_reason = getattr(log_entry, "finish_reason", None)

    if redact_private_content:
        error_type = format_safe_metadata_token(raw_error_type, "не зафиксировано")
        error_cls = format_safe_metadata_token(raw_error_cls, "не зафиксировано")
        finish_reason = format_safe_metadata_token(raw_finish_reason, "не зафиксирован")
        error_msg = (
            REDACTED_PRIVATE_CONTENT_NOTICE
            if (status == "ERROR" or (raw_error_msg is not None and str(raw_error_msg).strip()))
            else "не зафиксировано"
        )
        safe_diag = sanitize_diagnostics_allowlist(raw_diagnostics)
        if safe_diag:
            diagnostics = json.dumps(safe_diag, ensure_ascii=False)
        elif raw_diagnostics is not None and str(raw_diagnostics).strip():
            diagnostics = REDACTED_PRIVATE_CONTENT_NOTICE
        else:
            diagnostics = "не зафиксировано"
        req_payload_content = REDACTED_PRIVATE_CONTENT_NOTICE
        raw_provider_resp = REDACTED_PRIVATE_CONTENT_NOTICE
        clean_text = REDACTED_PRIVATE_CONTENT_NOTICE
        app_error = (
            f"{error_type} ({error_cls}) — {REDACTED_PRIVATE_CONTENT_NOTICE}"
            if status == "ERROR"
            else "не зафиксировано"
        )
    else:
        error_type = raw_error_type or "не зафиксировано"
        error_cls = raw_error_cls or "не зафиксировано"
        error_msg = raw_error_msg or "не зафиксировано"
        diagnostics = raw_diagnostics or "не зафиксировано"
        finish_reason = raw_finish_reason or "не зафиксирован"
        request_payload = getattr(log_entry, "request_payload", None) or "<none>"
        raw_provider_resp = (
            getattr(log_entry, "provider_response_payload", None)
            or getattr(log_entry, "raw_response", None)
            or "<none>"
        )

        if status == "ERROR":
            app_error = f"{error_type}: {error_msg}"
            clean_text = getattr(log_entry, "clean_text", None) or "не зафиксирован"
        else:
            app_error = "не зафиксировано"
            clean_text = (
                getattr(log_entry, "clean_text", None)
                or getattr(log_entry, "raw_response", None)
                or "не зафиксирован"
            )

        req_payload_content = (
            request_payload
            if (request_payload and request_payload.strip() and request_payload != "<none>")
            else "не зафиксирован"
        )

    rendered = (
        f"========================================\n"
        f"AI LOG RECORD #{getattr(log_entry, 'id', 0)}\n"
        f"========================================\n\n"
        f"Status: {status}\n"
        f"Request Group: {req_group}\n"
        f"Attempt: {attempt} ({role})\n"
        f"Platform: {platform}\n"
        f"User ID: {disp_user_id}\n"
        f"Timestamp: {ts_str}\n"
        f"Dialogue: {dialogue_id}\n"
        f"Topic: {topic_str}\n\n"
        f"Provider: {provider}\n"
        f"Model: {model}\n"
        f"Latency: {lat_str}\n\n"
        f"HTTP Status: {http_str}\n"
        f"Error Type: {error_type}\n"
        f"Error Classification: {error_cls}\n"
        f"Error Message: {error_msg}\n"
        f"Diagnostics: {diagnostics}\n"
        f"Finish Reason: {finish_reason}\n\n"
        f"========================================\n"
        f"📤 [1] FULL REQUEST PAYLOAD:\n"
        f"----------------------------------------\n"
        f"{req_payload_content}\n\n"
        f"========================================\n"
        f"🤖 [2] RAW RESPONSE FROM LLM:\n"
        f"----------------------------------------\n"
        f"{raw_provider_resp}\n\n"
        f"========================================\n"
        f"🚨 [3] APPLICATION ERROR:\n"
        f"----------------------------------------\n"
        f"{app_error}\n\n"
        f"========================================\n"
        f"💬 [4] CLEAN TEXT SENT TO USER:\n"
        f"----------------------------------------\n"
        f"{clean_text}\n"
    )
    return sanitize_secret_values(rendered)


async def record_ai_attempt_log(
    *,
    user_id: Optional[int] = None,
    dialogue_id: Optional[int] = None,
    topic_slug: Optional[str] = None,
    topic_id: Optional[int] = None,
    topic_name: Optional[str] = None,
    platform: str = "telegram",
    context_kind: Optional[str] = None,
    request_type: str = "chat",
    provider: str,
    model: str,
    request_group_id: Optional[str] = None,
    attempt_no: int = 1,
    attempt_role: str = "primary",
    status: str = "success",
    latency_ms: Optional[int] = None,
    prompt_summary: Optional[str] = None,
    request_capture: Optional[Any] = None,
    raw_response: Optional[str] = None,
    clean_text: Optional[str] = None,
    error_type: Optional[str] = None,
    error_message: Optional[str] = None,
    error_classification: Optional[str] = None,
    http_status: Optional[int] = None,
    finish_reason: Optional[str] = None,
    diagnostics: Optional[Any] = None,
    provider_response_payload: Optional[str] = None,
    prompt_tokens: Optional[int] = None,
    completion_tokens: Optional[int] = None,
    total_tokens: Optional[int] = None,
    cost_usd: Optional[float] = None,
    session: Optional[Any] = None,
    enforce_allowlist: bool = False,
) -> Optional[int]:
    """Safely records structured AI attempt in AILog table.

    CRITICAL: Best-effort only. If database insertion fails for any reason,
    it logs a warning and returns None without raising, preserving user flow.
    Secrets are always sanitized.
    """
    try:
        # Sanitize payload
        payload_str: Optional[str] = None
        if request_capture is not None:
            try:
                if isinstance(request_capture, (dict, list)):
                    payload_str = sanitize_secret_values(
                        json.dumps(request_capture, ensure_ascii=False, indent=2, default=str)
                    )
                else:
                    payload_str = sanitize_secret_values(str(request_capture))
            except Exception:
                payload_str = sanitize_secret_values(str(request_capture))

        sanitized_raw_resp = sanitize_secret_values(raw_response) if raw_response is not None else None
        sanitized_clean_text = sanitize_secret_values(clean_text) if clean_text is not None else None
        sanitized_err_msg = sanitize_secret_values(error_message) if error_message is not None else None
        sanitized_prompt_sum = sanitize_secret_values(prompt_summary) if prompt_summary is not None else None

        diag_str: Optional[str] = None
        trace_id = get_trace_id()
        effective_diagnostics = diagnostics
        if enforce_allowlist:
            effective_diagnostics = sanitize_diagnostics_allowlist(effective_diagnostics)
        if trace_id and trace_id != "-":
            if isinstance(effective_diagnostics, dict):
                if "trace_id" not in effective_diagnostics:
                    effective_diagnostics = {**effective_diagnostics, "trace_id": trace_id}
            elif effective_diagnostics is None:
                effective_diagnostics = {"trace_id": trace_id}
        if enforce_allowlist and isinstance(effective_diagnostics, dict):
            effective_diagnostics = sanitize_diagnostics_allowlist(effective_diagnostics)
        if effective_diagnostics is not None:
            try:
                if isinstance(effective_diagnostics, (dict, list)):
                    diag_str = sanitize_secret_values(json.dumps(effective_diagnostics, ensure_ascii=False, default=str))
                else:
                    diag_str = sanitize_secret_values(str(effective_diagnostics))
            except Exception:
                diag_str = sanitize_secret_values(str(effective_diagnostics))

        provider_resp_str: Optional[str] = None
        if provider_response_payload is not None:
            provider_resp_str = sanitize_secret_values(str(provider_response_payload))

        eff_context_kind = context_kind
        if not eff_context_kind:
            eff_context_kind = AI_CONTEXT_TOPIC if (topic_slug or (topic_id not in (None, 0))) else AI_CONTEXT_MAIN

        eff_prompt_tokens = prompt_tokens
        eff_completion_tokens = completion_tokens
        eff_total_tokens = total_tokens
        eff_cost_usd = cost_usd
        if isinstance(effective_diagnostics, dict):
            diag_usage = effective_diagnostics.get("usage")
            if isinstance(diag_usage, dict):
                if eff_prompt_tokens is None and isinstance(diag_usage.get("prompt_tokens"), int):
                    eff_prompt_tokens = diag_usage["prompt_tokens"]
                if eff_completion_tokens is None and isinstance(diag_usage.get("completion_tokens"), int):
                    eff_completion_tokens = diag_usage["completion_tokens"]
                if eff_total_tokens is None and isinstance(diag_usage.get("total_tokens"), int):
                    eff_total_tokens = diag_usage["total_tokens"]
            if eff_cost_usd is None and isinstance(effective_diagnostics.get("cost_usd"), (int, float)) and not isinstance(effective_diagnostics.get("cost_usd"), bool):
                eff_cost_usd = float(effective_diagnostics["cost_usd"])
        if eff_total_tokens is None and eff_prompt_tokens is not None and eff_completion_tokens is not None:
            eff_total_tokens = eff_prompt_tokens + eff_completion_tokens

        entry = AILog(
            user_id=user_id,
            dialogue_id=dialogue_id,
            topic_slug=topic_slug,
            topic_id=topic_id,
            topic_name_snapshot=topic_name or topic_slug,
            platform=platform,
            context_kind=eff_context_kind,
            request_type=request_type,
            provider=provider or "unknown",
            model=model or "unknown",
            request_group_id=request_group_id,
            attempt_no=attempt_no,
            attempt_role=attempt_role,
            status=status,
            latency_ms=latency_ms,
            prompt_summary=sanitized_prompt_sum,
            request_payload=payload_str,
            raw_response=sanitized_raw_resp,
            clean_text=sanitized_clean_text,
            error_type=error_type,
            error_message=sanitized_err_msg,
            error_classification=error_classification,
            http_status=http_status,
            finish_reason=finish_reason,
            diagnostics_json=diag_str,
            provider_response_payload=provider_resp_str,
            prompt_tokens=eff_prompt_tokens,
            completion_tokens=eff_completion_tokens,
            total_tokens=eff_total_tokens,
            cost_usd=eff_cost_usd,
            created_at=datetime.utcnow(),
        )

        if session is not None:
            try:
                async with session.begin_nested():
                    session.add(entry)
                    await session.flush()
                return entry.id
            except Exception as exc:
                logger.warning("Failed to record AILog in nested transaction (suppressed): %s", exc)
                return None
        else:
            async with async_session_maker() as new_session:
                new_session.add(entry)
                await new_session.commit()
                return entry.id
    except Exception as exc:
        logger.warning("Failed to record AILog (suppressed to preserve conversation flow): %s", exc)
        return None
