"""Core payment integrity, official Prodamus HMAC/parsing, redaction, and reconciliation helpers."""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.exc import IntegrityError

from time_utils import msk_now, normalize_msk_naive

log = logging.getLogger("payments")
MSK = timezone(timedelta(hours=3))
TOKEN_EPSILON = 1e-6
# Per official Telegram Bot API currencies.json (RUB exp=2, min_amount=8773 -> 87.73 RUB)
TELEGRAM_RUB_MIN_KOPS = 8773
TELEGRAM_RUB_MIN_INT = 88
TELEGRAM_INBOX_MAX_ATTEMPTS = 5

PAYMENT_INTENT_STATUS_LABELS: dict[str, str] = {
    "pending": "ожидает оплаты",
    "authorized": "подтверждён к оплате",
    "settling": "обрабатывается",
    "paid": "уже оплачен",
    "cancelled": "отменён",
    "expired": "истёк по времени",
    "refunded": "возвращён",
}


def format_payment_intent_status(status: str | None) -> str:
    if not status:
        return "неизвестно"
    return PAYMENT_INTENT_STATUS_LABELS.get(str(status).strip().lower(), str(status))

_KEY_PATTERN = re.compile(r"^([^\[]+)((?:\[[^\]]*\])+)$")
_SEGMENT_PATTERN = re.compile(r"\[([^\]]*)\]")

_SENSITIVE_LOG_KEYS = frozenset({
    "customer_phone",
    "customer_email",
    "customer_name",
    "phone",
    "email",
    "user_phone",
    "user_email",
    "user_name",
    "first_name",
    "last_name",
    "full_name",
    "client_name",
    "fio",
    "signature",
    "sign",
    "secret",
    "secret_key",
    "prodamus_secret_key",
    "provider_token",
    "telegram_pay_token",
    "webhook_secret",
    "card",
    "pan",
    "cvv",
})

PRODAMUS_ERROR_DESCRIPTIONS: dict[str, str] = {
    "insufficient_funds": "Недостаточно средств на карте. Пополни счёт — банк повторит попытку списания.",
    "card_expired": "Срок действия привязанной карты истёк. Оформи подписку заново с новой картой.",
    "card_limit": "Превышен лимит операций по карте. Проверь лимиты в приложении банка.",
    "card_lost": "Карта заблокирована или утеряна. Используй другую карту для продления подписки.",
    "operation_rejected": "Операция отклонена банком-эмитентом. Уточни причину в банке.",
    "operation_denied": "Банк отклонил списание по карте. Уточни ограничения в банке или используй другую карту.",
    "3ds_error": "Ошибка автосписания по связке (3DS). Возможно, потребуется оформить подписку повторно.",
    "system_error": "Временная системная ошибка платёжного шлюза. Попробуй позже или обратись в поддержку.",
}


# ---------------------------------------------------------------------------
# Official Prodamus HMAC & Bracket Form Engine (aligned with prodamus_hmac.py)
# ---------------------------------------------------------------------------

def stringify_prodamus_value(value: Any) -> Any:
    """Convert scalars to strings matching PHP strval() / official Prodamus HmacHelper."""
    if isinstance(value, dict):
        return {str(k): stringify_prodamus_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [stringify_prodamus_value(item) for item in value]
    if value is None:
        return ""
    if isinstance(value, bool):
        return "1" if value else ""
    return str(value)


def sort_prodamus_recursive(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: sort_prodamus_recursive(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [sort_prodamus_recursive(item) for item in value]
    return value


def build_prodamus_signature_payload(data: Mapping[str, Any]) -> str:
    payload = {k: v for k, v in data.items() if k != "signature"}
    normalized = sort_prodamus_recursive(stringify_prodamus_value(payload))
    raw = json.dumps(normalized, ensure_ascii=False, separators=(",", ":"))
    return raw.replace("/", "\\/")


def create_prodamus_signature(data: Mapping[str, Any], secret_key: str) -> str:
    return hmac.new(
        secret_key.encode("utf-8"),
        build_prodamus_signature_payload(data).encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def verify_prodamus_signature(data: Mapping[str, Any], secret_key: str, received_signature: str) -> bool:
    if not secret_key or not received_signature:
        return False
    expected = create_prodamus_signature(data, secret_key)
    return hmac.compare_digest(expected.lower(), str(received_signature).strip().lower())


def flatten_prodamus_form(data: Any, prefix: str = "") -> list[tuple[str, str]]:
    """Flatten nested dict/list structure into PHP bracket keys (e.g. products[0][name])."""
    items: list[tuple[str, str]] = []
    iterator = data.items() if isinstance(data, dict) else enumerate(data)
    for key, value in iterator:
        full_key = f"{prefix}[{key}]" if prefix else str(key)
        if isinstance(value, (dict, list, tuple)):
            items.extend(flatten_prodamus_form(value, full_key))
        elif value is None:
            items.append((full_key, ""))
        elif isinstance(value, bool):
            items.append((full_key, "1" if value else ""))
        else:
            items.append((full_key, str(value)))
    return items


def _is_bracket_index(segment: str) -> bool:
    return segment == "" or segment.isdigit()


def parse_prodamus_bracket_form(flat: Mapping[str, Any] | list[tuple[str, Any]]) -> dict[str, Any]:
    """Parse flat form keys like ``products[0][name]`` into nested dicts/lists matching PHP $_POST."""
    result: dict[str, Any] = {}
    pairs = flat.items() if isinstance(flat, Mapping) else flat

    for key, value in pairs:
        key_str = str(key)
        match = _KEY_PATTERN.match(key_str)
        if not match:
            result[key_str] = value
            continue

        root = match.group(1)
        segments = _SEGMENT_PATTERN.findall(match.group(2))

        if root not in result or not isinstance(result[root], (dict, list)):
            result[root] = [] if _is_bracket_index(segments[0]) else {}

        current: Any = result[root]
        for idx, segment in enumerate(segments):
            is_last = idx == len(segments) - 1
            next_is_list = _is_bracket_index(segments[idx + 1]) if not is_last else False

            if isinstance(current, list):
                index = len(current) if segment == "" else int(segment)
                while len(current) <= index:
                    current.append(None)
                if is_last:
                    current[index] = value
                    break
                if not isinstance(current[index], (dict, list)):
                    current[index] = [] if next_is_list else {}
                current = current[index]
            else:
                if is_last:
                    current[segment] = value
                    break
                if not isinstance(current.get(segment), (dict, list)):
                    current[segment] = [] if next_is_list else {}
                current = current[segment]

    return result


# ---------------------------------------------------------------------------
# Redaction, Rounding & Datetime Normalization
# ---------------------------------------------------------------------------

def mask_secret(value: str | None) -> str:
    if not value:
        return "не задан"
    clean = str(value).strip()
    if len(clean) < 12:
        return "****"
    return f"{clean[:3]}...{clean[-3:]}"


def redact_payment_payload(data: Any, *, _parent_key: str | None = None) -> Any:
    """Return a log-safe copy of a payment payload with PII and secrets masked."""
    if isinstance(data, dict):
        redacted: dict[str, Any] = {}
        for key, value in data.items():
            key_low = str(key).lower()
            is_person_name = (
                key_low == "name" and (_parent_key or "").lower() not in {"products", "subscription", "product", "plan"}
            )
            if (
                key_low in _SENSITIVE_LOG_KEYS
                or is_person_name
                or any(frag in key_low for frag in ("secret", "token", "password", "phone", "email"))
            ):
                redacted[key] = "[REDACTED]" if value not in (None, "") else ""
            else:
                redacted[key] = redact_payment_payload(value, _parent_key=key_low)
        return redacted
    if isinstance(data, list):
        return [redact_payment_payload(item, _parent_key=_parent_key) for item in data]
    if isinstance(data, str) and len(data) > 500:
        return data[:500] + "…"
    return data


def round_tokens(value: float) -> float:
    rounded = round(float(value), 4)
    return 0.0 if abs(rounded) < TOKEN_EPSILON else rounded


def to_int(value: Any) -> int | None:
    if value in (None, "", "None"):
        return None
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def to_float(value: Any) -> float | None:
    if value in (None, "", "None"):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    cleaned = str(value).strip().replace("\u00a0", "").replace(" ", "")
    # Extract leading/embedded numeric amount like "1500,50 руб."
    match = re.search(r"-?\d+(?:[.,]\d+)?", cleaned)
    if not match:
        return None
    try:
        return float(match.group(0).replace(",", "."))
    except ValueError:
        return None


def parse_prodamus_datetime_msk_naive(raw_value: str | None) -> datetime | None:
    """Parse Prodamus timestamp and normalize to naive MSK datetime matching msk_now()."""
    if not raw_value:
        return None
    text_val = str(raw_value).strip()
    if not text_val:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%d.%m.%Y %H:%M:%S", "%d.%m.%Y %H:%M"):
        try:
            return datetime.strptime(text_val, fmt)
        except ValueError:
            continue
    try:
        dt = datetime.fromisoformat(text_val.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is not None:
        return dt.astimezone(MSK).replace(tzinfo=None)
    return dt


# ---------------------------------------------------------------------------
# Prodamus Identity Separation & Event Classification
# ---------------------------------------------------------------------------

def _looks_like_merchant_order(value: str | None) -> bool:
    if not value:
        return False
    s = str(value).strip()
    return s.startswith("pi_") or s.startswith("prod_")


def extract_prodamus_identities(
    payload: Mapping[str, Any],
    customer_extra: Mapping[str, Any],
    subscription_data: Mapping[str, Any],
) -> dict[str, Any]:
    """Separate Prodamus transaction ID (order_id) from merchant order number (order_num)."""
    raw_order_id = str(payload.get("order_id") or "").strip() or None
    # Per official Prodamus docs, non-payment lifecycle events (deactivation, reactivation, finish)
    # send order_id="0" — treat "0" strictly as absent transaction ID so distinct events never collide!
    if raw_order_id == "0":
        raw_order_id = None
    raw_order_num = str(payload.get("order_num") or "").strip() or None

    # Per Prodamus docs:
    # - order_id in webhook = Prodamus internal transaction/order ID (e.g. "44916874").
    # - order_num in webhook = merchant order number sent when creating link (e.g. "pi_<token>").
    # Legacy synthetic tests sometimes send ONLY order_id="pi_<token>" with no order_num.
    if raw_order_num:
        merchant_order_num = raw_order_num
        prodamus_order_id = raw_order_id
    elif raw_order_id and _looks_like_merchant_order(raw_order_id):
        merchant_order_num = raw_order_id
        prodamus_order_id = None
    else:
        merchant_order_num = None
        prodamus_order_id = raw_order_id

    if not merchant_order_num and customer_extra.get("pi_token"):
        merchant_order_num = f"pi_{str(customer_extra['pi_token']).strip()}"

    intent_token = None
    if merchant_order_num and merchant_order_num.startswith("pi_"):
        intent_token = merchant_order_num[3:].strip() or None
    elif customer_extra.get("pi_token"):
        intent_token = str(customer_extra["pi_token"]).strip() or None

    raw_sub = payload.get("subscription")
    subscription_id = to_int(
        subscription_data.get("id")
        or (raw_sub if not isinstance(raw_sub, dict) else None)
    )
    profile_id = to_int(
        subscription_data.get("profile_id")
        or subscription_data.get("profile")
        or payload.get("profile_id")
        or payload.get("profile")
    )

    payment_num = to_int(subscription_data.get("payment_num"))
    autopayments_num = to_int(subscription_data.get("autopayments_num"))
    # Per official Prodamus docs:
    # - subscription[current_attempt] = bank charge attempt number.
    # - top-level payload[attempt] = HTTP webhook delivery retry counter.
    charge_attempt = to_int(subscription_data.get("current_attempt") or subscription_data.get("attempt"))
    delivery_attempt = to_int(payload.get("attempt"))
    attempt = charge_attempt if charge_attempt is not None else delivery_attempt
    autopayment_flag = str(subscription_data.get("autopayment", "")).strip().lower() in {"1", "true", "yes"}
    payment_init = str(payload.get("payment_init", "")).strip().lower()
    action_type = str(subscription_data.get("type", "")).strip().lower()
    action_code = str(subscription_data.get("action_code", "")).strip().lower()
    notification_code = str(subscription_data.get("notification_code", "")).strip().lower()
    payment_status = str(payload.get("payment_status", "")).strip().lower()

    is_recurring_renewal = bool(
        (action_type in {"", "action"} and action_code == "auto_payment")
        or autopayment_flag
        or payment_init == "auto"
    )

    is_demo_mode = str(payload.get("demo_mode", "")).strip().lower() in {"1", "true", "yes"}
    currency = (
        str(payload.get("currency") or subscription_data.get("currency") or "").strip().upper() or None
    )

    return {
        "prodamus_order_id": prodamus_order_id,
        "merchant_order_num": merchant_order_num,
        "intent_token": intent_token,
        "subscription_id": subscription_id,
        "profile_id": profile_id,
        "payment_num": payment_num,
        "autopayments_num": autopayments_num,
        "attempt": attempt,
        "charge_attempt": charge_attempt,
        "delivery_attempt": delivery_attempt,
        "is_recurring_renewal": is_recurring_renewal,
        "is_demo_mode": is_demo_mode,
        "currency": currency,
        "payment_status": payment_status,
        "action_type": action_type,
        "action_code": action_code,
        "notification_code": notification_code,
        "error_code": str(subscription_data.get("error_code") or "").strip().lower() or None,
        "error_text": str(subscription_data.get("error") or payload.get("payment_status_description") or "").strip() or None,
        "last_attempt": str(subscription_data.get("last_attempt") or "").strip().lower() or None,
        "initiator": str(subscription_data.get("initiator") or "").strip().lower() or None,
        "action_reason": str(subscription_data.get("action_reason") or "").strip().lower() or None,
    }


def classify_prodamus_event(identities: Mapping[str, Any]) -> str:
    payment_status = identities["payment_status"]
    action_type = identities["action_type"]
    action_code = identities["action_code"]
    notification_code = identities["notification_code"]

    if notification_code == "auto_payment_reminder":
        return "auto_payment_reminder"
    if (action_type == "notification" and notification_code == "auto_payment") or (
        action_code == "auto_payment"
        and payment_status in {"failed", "canceled", "cancelled", "declined", "error", "rejected"}
    ):
        return "auto_payment_failed"
    if (action_type in {"", "action"} and action_code == "deactivation") or (
        action_type == "notification" and notification_code == "deactivation"
    ):
        return "subscription_deactivation"
    if (action_type == "notification" and notification_code in {"activation", "reactivation"}) or (
        action_type in {"", "action"} and action_code in {"activation", "reactivation"}
    ):
        return "subscription_activation"
    if action_type in {"", "action"} and action_code == "finish":
        return "subscription_finish"
    if payment_status in {"refund", "refunded", "order_refunded", "return", "returned"} or action_code in {
        "refund",
        "refunded",
    }:
        return "refund"
    if payment_status in {"success", "paid", "completed"} or (
        action_type in {"", "action"} and action_code == "auto_payment"
    ):
        return "payment_success"
    # Per official Prodamus docs, order_canceled & order_denied are installment application outcomes;
    # the order link remains payable by card/SBP and MUST NOT be cancelled!
    if payment_status in {"order_canceled", "order_cancelled", "order_denied"}:
        return "installment_declined"
    if payment_status in {"failed", "canceled", "cancelled", "declined", "error", "rejected"}:
        return "payment_failed"
    return "unknown_event"


def build_prodamus_payment_key(
    identities: Mapping[str, Any],
    event_code: str,
    payload: Mapping[str, Any] | None = None,
    subscription_data: Mapping[str, Any] | None = None,
) -> str | None:
    """Build a unique per-transaction deduplication key separating transaction ID from merchant order."""
    prodamus_order_id = identities.get("prodamus_order_id")
    merchant_order_num = identities.get("merchant_order_num")
    subscription_id = identities.get("subscription_id")
    profile_id = identities.get("profile_id")
    is_recurring_renewal = bool(identities.get("is_recurring_renewal"))

    # 1. Real Prodamus transaction order_id (unique for every charge, including each renewal).
    if prodamus_order_id:
        return str(prodamus_order_id).strip()

    # 2. Explicit provider payment/transaction ID fields.
    sources = []
    if payload:
        sources.append(payload)
    if subscription_data:
        sources.append(subscription_data)
    id_keys = (
        "payment_id",
        "transaction_id",
        "pay_id",
        "autopayment_id",
        "paymentId",
        "transactionId",
        "auto_payment_id",
        "provider_payment_id",
    )
    for src in sources:
        for key in id_keys:
            val = src.get(key)
            if val not in (None, "", "None"):
                if subscription_id and profile_id:
                    return f"sub-{subscription_id}-prof-{profile_id}-{val}"
                if subscription_id:
                    return f"sub-{subscription_id}-{val}"
                return f"pmt-{val}"

    # 3. For initial (non-renewal) legacy payloads where only merchant_order_num was sent as order_id.
    if merchant_order_num and not is_recurring_renewal:
        return str(merchant_order_num).strip()

    # 4. Stable recurring cycle identity (payment_num / autopayments_num / date) scoped by profile_id when available.
    cycle_keys = (
        "payment_num",
        "autopayments_num",
        "date_payment",
        "payment_date",
        "paid_at",
        "date",
        "created_at",
        "date_current_payment",
        "date_last_payment",
        "last_payment_date",
        "current_cycle",
        "cycle",
        "iteration",
        "period",
    )
    for src in sources:
        for key in cycle_keys:
            val = src.get(key)
            if val not in (None, "", "None"):
                if subscription_id and profile_id:
                    return f"sub-{subscription_id}-prof-{profile_id}-{event_code}-{val}"
                if subscription_id:
                    return f"sub-{subscription_id}-{event_code}-{val}"
                return f"pmt-{event_code}-{val}"

    # 5. Lacks any stable provider payment identity -> refuse to fabricate a collision-prone key.
    return None


# ---------------------------------------------------------------------------
# Plan Eligibility & Trial Cooldown
# ---------------------------------------------------------------------------

async def check_plan_eligibility(
    session,
    *,
    user_id: int,
    plan,
    is_admin: bool = False,
    now: datetime | None = None,
) -> tuple[bool, str | None]:
    """Validate whether a user may start checkout for ``plan``."""
    from database import TrialUsageHistory

    if plan is None:
        return False, "Тариф недоступен."
    if not getattr(plan, "is_active", True):
        return False, "Этот тариф сейчас отключён. Выбери другой тариф."
    if getattr(plan, "admin_only", False) and not is_admin:
        return False, "Этот тариф недоступен."

    if getattr(plan, "is_trial", False):
        current_now = now or msk_now()
        last_used = await session.scalar(
            select(func.max(TrialUsageHistory.used_at)).where(
                TrialUsageHistory.user_id == user_id,
                TrialUsageHistory.plan_id == plan.id,
            )
        )
        if last_used is not None:
            cooldown_days = int(getattr(plan, "trial_cooldown_days", 0) or 0)
            if cooldown_days <= 0:
                return False, "Ты уже использовал(а) этот пробный тариф. Выбери основной тариф."
            next_allowed_at = last_used + timedelta(days=cooldown_days)
            if current_now < next_allowed_at:
                days_left = max(1, int(((next_allowed_at - current_now).total_seconds() + 86399) // 86400))
                return (
                    False,
                    f"Повторно активировать этот пробный тариф можно через {days_left} дн. Выбери основной тариф.",
                )

    return True, None


async def get_spent_full_discount_promo_ids(session, user_id: int) -> set[int]:
    """Return IDs of 100%-discount promo codes already redeemed by ``user_id`` in a paid order."""
    from database import PaymentIntent, PromoCode

    rows = (
        await session.scalars(
            select(PaymentIntent.promo_code_id)
            .join(PromoCode, PromoCode.id == PaymentIntent.promo_code_id)
            .where(
                PaymentIntent.user_id == user_id,
                PaymentIntent.status == "paid",
                PaymentIntent.promo_code_id.is_not(None),
                PromoCode.discount_percent >= 100,
            )
            .distinct()
        )
    ).all()
    return {int(pid) for pid in rows if pid is not None}


def get_effective_promo_discount(
    user_sub: Any,
    user_promos: list[Any] | None,
    plan_id: int | None,
    *,
    spent_one_time_promo_ids: set[int] | None = None,
    now: datetime | None = None,
) -> tuple[int, int | None]:
    """Single source of truth for effective promo discount across checkout, keyboards, and scheduler.

    - Strictly respects ``PromoCode.is_active`` (including for banked ``user_sub.discount_percent``
      when tied to ``discount_promo_code_id``).
    - Prevents 100%-discount promo codes from being stacked infinitely once redeemed.
    """
    spent_ids = spent_one_time_promo_ids or set()
    all_user_promos = list(user_promos or [])
    promos_by_id = {getattr(p, "id", None): p for p in all_user_promos if getattr(p, "id", None) is not None}

    active_promos = [
        p
        for p in all_user_promos
        if getattr(p, "is_active", True)
        and not (int(getattr(p, "discount_percent", 0) or 0) >= 100 and getattr(p, "id", None) in spent_ids)
    ]

    discount_percent = 0
    selected_promo_id: int | None = None

    if user_sub is not None and (getattr(user_sub, "discount_percent", 0) or 0) > 0:
        ref_now = normalize_msk_naive(now) if now is not None else msk_now()
        is_expired_trial_promo = (
            getattr(user_sub, "plan_id", None) is None
            and getattr(user_sub, "end_date", None) is not None
            and normalize_msk_naive(user_sub.end_date) <= ref_now
        )
        if not is_expired_trial_promo:
            banked_promo_id = getattr(user_sub, "discount_promo_code_id", None)
            banked_val = int(getattr(user_sub, "discount_percent", 0) or 0)
            if banked_promo_id is not None:
                linked = promos_by_id.get(banked_promo_id)
                if linked is not None:
                    linked_active = bool(getattr(linked, "is_active", True))
                    linked_spent = int(getattr(linked, "discount_percent", 0) or 0) >= 100 and banked_promo_id in spent_ids
                    if linked_active and not linked_spent:
                        discount_percent = int(getattr(linked, "discount_percent", banked_val) or 0)
                        selected_promo_id = banked_promo_id
                # If linked promo was deleted or not active for this user, do not apply stale banked discount
            else:
                # Legacy banked discount without discount_promo_code_id:
                # if user has ONLY inactive/spent matching all-plans promos and no active one, do not apply stale discount
                matching_all_promos = [
                    p
                    for p in all_user_promos
                    if getattr(p, "applies_to_all_plans", False)
                    and int(getattr(p, "discount_percent", 0) or 0) == banked_val
                ]
                if not matching_all_promos:
                    # Pure manual/trial-welcome banked discount (not backed by a PromoCode row)
                    discount_percent = banked_val
                else:
                    usable = [
                        p
                        for p in matching_all_promos
                        if getattr(p, "is_active", True)
                        and not (banked_val >= 100 and getattr(p, "id", None) in spent_ids)
                    ]
                    if usable:
                        discount_percent = banked_val
                        selected_promo_id = getattr(usable[0], "id", None)

    if not plan_id:
        all_plans_candidates = [p for p in active_promos if getattr(p, "applies_to_all_plans", False)]
        if all_plans_candidates:
            best_all = max(all_plans_candidates, key=lambda p: int(getattr(p, "discount_percent", 0) or 0))
            best_pct = int(getattr(best_all, "discount_percent", 0) or 0)
            if best_pct > discount_percent:
                discount_percent = best_pct
                selected_promo_id = best_all.id
        return discount_percent, selected_promo_id

    plan_specific_candidates = [
        p
        for p in active_promos
        if not getattr(p, "applies_to_all_plans", False)
        and any(getattr(ap, "id", None) == plan_id for ap in (getattr(p, "applicable_plans", None) or []))
    ]
    if plan_specific_candidates:
        best_specific = max(plan_specific_candidates, key=lambda p: int(getattr(p, "discount_percent", 0) or 0))
        best_pct = int(getattr(best_specific, "discount_percent", 0) or 0)
        if best_pct > discount_percent:
            discount_percent = best_pct
            selected_promo_id = best_specific.id

    all_plans_candidates = [p for p in active_promos if getattr(p, "applies_to_all_plans", False)]
    if all_plans_candidates:
        best_all = max(all_plans_candidates, key=lambda p: int(getattr(p, "discount_percent", 0) or 0))
        best_pct = int(getattr(best_all, "discount_percent", 0) or 0)
        if best_pct > discount_percent:
            discount_percent = best_pct
            selected_promo_id = best_all.id

    return discount_percent, selected_promo_id


# ---------------------------------------------------------------------------
# Reconciliation Persistence, Idempotent Recovery & Refund Handling
# ---------------------------------------------------------------------------

async def record_reconciliation_event(
    session,
    *,
    provider: str,
    issue_type: str,
    event_dedup_key: str,
    user_id: int | None = None,
    plan_id: int | None = None,
    intent_token: str | None = None,
    provider_payment_id: str | None = None,
    prodamus_order_id: str | None = None,
    merchant_order_num: str | None = None,
    prodamus_subscription_id: int | None = None,
    prodamus_profile_id: int | None = None,
    amount: float | None = None,
    currency: str | None = None,
    details: str | None = None,
    payload: Any = None,
):
    """Idempotently persist an anomaly/unmatched/mismatched/refund payment for reconciliation."""
    from database import PaymentReconciliationEvent

    existing = await session.scalar(
        select(PaymentReconciliationEvent).where(
            PaymentReconciliationEvent.event_dedup_key == event_dedup_key
        )
    )
    if existing is not None:
        return existing, False

    redacted_json = None
    if payload is not None:
        try:
            redacted_json = json.dumps(redact_payment_payload(payload), ensure_ascii=False)
        except Exception:
            redacted_json = "{}"

    event = PaymentReconciliationEvent(
        event_dedup_key=event_dedup_key,
        provider=provider,
        issue_type=issue_type,
        status="open",
        user_id=user_id,
        plan_id=plan_id,
        intent_token=intent_token,
        provider_payment_id=provider_payment_id,
        prodamus_order_id=prodamus_order_id,
        merchant_order_num=merchant_order_num,
        prodamus_subscription_id=prodamus_subscription_id,
        prodamus_profile_id=prodamus_profile_id,
        amount=amount,
        currency=currency,
        details=details,
        redacted_payload=redacted_json,
        created_at=msk_now(),
    )
    try:
        async with session.begin_nested():
            session.add(event)
            await session.flush()
        return event, True
    except IntegrityError:
        existing = await session.scalar(
            select(PaymentReconciliationEvent).where(
                PaymentReconciliationEvent.event_dedup_key == event_dedup_key
            )
        )
        return existing, False


async def count_open_reconciliation_events(session) -> int:
    from database import PaymentReconciliationEvent

    return int(
        await session.scalar(
            select(func.count(PaymentReconciliationEvent.id)).where(
                PaymentReconciliationEvent.status == "open"
            )
        )
        or 0
    )


RECONCILIATION_STATUS_LABELS: dict[str, str] = {
    "open": "🔴 Требует решения",
    "recovering": "⏳ Восстановление в процессе",
    "refunding": "⏳ Возврат в процессе",
    "resolved_recovered": "✅ Восстановлено (доступ выдан)",
    "resolved_refunded": "↩️ Возврат зафиксирован в боте",
    "resolved_ignored": "⚪️ Закрыто без начисления",
    "resolved_duplicate": "ℹ️ Дубликат (уже проведено)",
}

RECONCILIATION_ISSUE_LABELS: dict[str, str] = {
    "late_success_review": "Поздняя оплата отменённого/истёкшего заказа",
    "amount_mismatch_review": "Расхождение суммы оплаты и заказа",
    "currency_mismatch_review": "Оплата в другой валюте",
    "wrong_provider_review": "Оплата пришла через другой платёжный сервис",
    "wrong_user_review": "Оплата поступила от другого клиента",
    "unmatched_review": "Несопоставленный платёж (не найден клиент или тариф)",
    "ambiguous_subscriber_review": "Не удалось однозначно определить клиента по подписке Prodamus",
    "demo_payment_ignored": "Тестовый демо-платёж (деньги не списывались)",
    "missing_identity_review": "Провайдер не передал номер платежа",
    "duplicate_order_paid_review": "Повторная оплата уже оплаченного заказа",
    "unauthorized_payment_review": "Оплата Telegram без предварительного подтверждения",
    "points_shortfall_review": "Изменился баланс бонусных баллов до завершения оплаты",
    "trial_ineligible_review": "Повторная оплата уже использованного пробного тарифа",
    "telegram_inbox_failed_review": "Оплата Telegram не обработалась после нескольких попыток",
    "refund_review": "Возврат платежа",
    "refund_partial_review": "Частичный возврат (нужна ручная проверка)",
    "refund_unmatched_review": "Возврат несопоставленного платежа",
    "refund_ambiguous_review": "Возврат исторической оплаты (нужна ручная проверка)",
    "late_success_after_refund_review": "Позднее уведомление об оплате после возврата",
    "telegram_unmatched_review": "Несопоставленный платёж Telegram Pay",
    "telegram_unknown_payload_review": "Неизвестный тип платежа Telegram Pay",
    "telegram_invalid_token_payment": "Некорректное пополнение токенов",
    "telegram_invalid_sub_payment": "Некорректный платёж подписки Telegram",
    "landing_unmatched_user": "Событие с лендинга: клиент не найден в базе",
    "landing_refund_notice": "Уведомление о возврате с лендинга",
    "legacy_transaction_review": "Исторический платёж без данных об источнике и валютных единицах",
}

BLOCKED_MISMATCH_ISSUES: frozenset[str] = frozenset({
    "currency_mismatch_review",
    "wrong_provider_review",
    "wrong_user_review",
})

NON_RECOVERABLE_ISSUES: frozenset[str] = frozenset({
    "demo_payment_ignored",
    "refund_review",
    "refund_partial_review",
    "refund_unmatched_review",
    "refund_ambiguous_review",
    "landing_refund_notice",
    "late_success_after_refund_review",
    "missing_identity_review",
    "landing_unmatched_user",
    "telegram_unknown_payload_review",
    "telegram_invalid_token_payment",
    "telegram_invalid_sub_payment",
    "legacy_transaction_review",
    "currency_mismatch_review",
    "wrong_provider_review",
    "wrong_user_review",
})

MISMATCH_ISSUES: frozenset[str] = frozenset({
    "amount_mismatch_review",
    "points_shortfall_review",
    "trial_ineligible_review",
})

NON_REFUND_ACTION_ISSUES: frozenset[str] = frozenset({
    "demo_payment_ignored",
    "legacy_transaction_review",
    "refund_review",
    "refund_partial_review",
    "refund_unmatched_review",
    "refund_ambiguous_review",
    "late_success_after_refund_review",
    "landing_refund_notice",
    "landing_unmatched_user",
})

GENERIC_LEGACY_PROVIDERS: frozenset[str] = frozenset({
    "",
    "prodamus",
    "telegrampay",
    "telegram",
    "telegram_pay",
    "points",
    "zero_cash",
})


def canonical_payment_key(
    provider: str,
    *,
    external_id: str | None = None,
    telegram_charge_id: str | None = None,
    provider_charge_id: str | None = None,
    intent_token: str | None = None,
) -> str | None:
    """Single canonical financial key shared across webhooks, handlers, grants, and manual recovery."""
    prov = (provider or "").strip().lower()
    ext = (str(external_id).strip() if external_id not in (None, "") else "")
    tg_chg = (str(telegram_charge_id).strip() if telegram_charge_id not in (None, "") else "")
    prov_chg = (str(provider_charge_id).strip() if provider_charge_id not in (None, "") else "")
    tok = (str(intent_token).strip() if intent_token not in (None, "") else "")

    if prov == "prodamus":
        if ext:
            return ext if ext.startswith("prodamus:") else f"prodamus:{ext}"
        if prov_chg:
            return prov_chg if prov_chg.startswith("prodamus:") else f"prodamus:{prov_chg}"
        if tok:
            return f"pi:{tok}"
        return None

    if prov in ("telegram_pay", "telegram", "tg", "telegram_token", "telegram_legacy_sub"):
        if tg_chg:
            return tg_chg if tg_chg.startswith("tg_charge:") else f"tg_charge:{tg_chg}"
        if ext:
            if ext.startswith(("tg_charge:", "tg_prov:", "pi:")):
                return ext
            return f"tg_prov:{ext}"
        if prov_chg:
            return prov_chg if prov_chg.startswith("tg_prov:") else f"tg_prov:{prov_chg}"
        if tok:
            return f"pi:{tok}"
        return None

    if prov in ("zero_cash", "points"):
        return f"pi:{tok}" if tok else (f"zero:{ext}" if ext else None)

    if ext:
        return f"{prov}:{ext}" if prov else ext
    if tok:
        return f"pi:{tok}"
    return None


def strip_prodamus_prefix(key: str | None) -> str | None:
    if not key:
        return None
    s = str(key).strip()
    return s[len("prodamus:"):] if s.startswith("prodamus:") else s


async def is_payment_refunded(
    session,
    *,
    provider: str,
    payment_key: str | None = None,
    prodamus_order_id: str | None = None,
    telegram_charge_id: str | None = None,
    provider_charge_id: str | None = None,
    intent_token: str | None = None,
    is_initial_intent: bool = False,
) -> bool:
    """Check durable refund tombstones strictly for THIS specific payment transaction."""
    from database import (
        PaymentIntent,
        PaymentReconciliationEvent,
        ProdamusPayment,
        SubscriptionGrant,
        Transaction,
    )

    raw_key = strip_prodamus_prefix(payment_key)
    canon_key = canonical_payment_key(
        provider,
        external_id=prodamus_order_id or raw_key,
        telegram_charge_id=telegram_charge_id,
        provider_charge_id=provider_charge_id,
        intent_token=intent_token if is_initial_intent else None,
    )
    candidate_keys = list(dict.fromkeys(k for k in (payment_key, canon_key, raw_key) if k))
    candidate_keys_with_pi = list(candidate_keys)
    if is_initial_intent and intent_token:
        candidate_keys_with_pi.append(f"pi:{intent_token}")

    # 1. SubscriptionGrant tombstone
    grant_conds = []
    if candidate_keys_with_pi:
        grant_conds.append(SubscriptionGrant.payment_key.in_(candidate_keys_with_pi))
    if prodamus_order_id:
        grant_conds.append(SubscriptionGrant.prodamus_order_id == str(prodamus_order_id))
    if is_initial_intent and intent_token:
        grant_conds.append(SubscriptionGrant.intent_token == str(intent_token))
    if grant_conds:
        refunded_grant = await session.scalar(
            select(SubscriptionGrant.id).where(
                SubscriptionGrant.status.in_(["refunded", "partially_refunded"]),
                or_(*grant_conds),
            )
        )
        if refunded_grant is not None:
            return True

    # 2. ProdamusPayment tombstone (exact transaction ID only, NOT shared merchant_order_num!)
    pmt_conds = []
    if prodamus_order_id:
        pmt_conds.append(ProdamusPayment.prodamus_order_id == str(prodamus_order_id))
        pmt_conds.append(ProdamusPayment.order_id == str(prodamus_order_id))
    if raw_key:
        pmt_conds.append(ProdamusPayment.order_id == str(raw_key))
    if pmt_conds:
        refunded_pmt = await session.scalar(
            select(ProdamusPayment.id).where(
                ProdamusPayment.status == "refunded",
                or_(*pmt_conds),
            )
        )
        if refunded_pmt is not None:
            return True

    # 3. Transaction tombstone
    tx_conds = []
    if candidate_keys_with_pi:
        tx_conds.append(Transaction.payment_key.in_(candidate_keys_with_pi))
    if telegram_charge_id:
        tx_conds.append(Transaction.telegram_payment_charge_id == str(telegram_charge_id))
    if provider_charge_id:
        tx_conds.append(Transaction.provider_payment_charge_id == str(provider_charge_id))
    if prodamus_order_id:
        tx_conds.append(Transaction.provider_payment_charge_id == str(prodamus_order_id))
    if tx_conds:
        refunded_tx = await session.scalar(
            select(Transaction.id).where(
                Transaction.status == "refunded",
                or_(*tx_conds),
            )
        )
        if refunded_tx is not None:
            return True

    # 4. Initial PaymentIntent refunded tombstone (NEVER checked for recurring renewals)
    if is_initial_intent and intent_token:
        refunded_intent = await session.scalar(
            select(PaymentIntent.id).where(
                PaymentIntent.token == str(intent_token),
                PaymentIntent.status == "refunded",
            )
        )
        if refunded_intent is not None:
            return True

    # 5. Refund Reconciliation tombstone (catches out-of-order refund arriving BEFORE success webhook!)
    refund_rec_issue_types = (
        "refund_review",
        "refund_partial_review",
        "refund_unmatched_review",
        "refund_ambiguous_review",
    )
    rec_conds = []
    if prodamus_order_id:
        rec_conds.append(PaymentReconciliationEvent.prodamus_order_id == str(prodamus_order_id))
        rec_conds.append(PaymentReconciliationEvent.provider_payment_id == str(prodamus_order_id))
    if raw_key:
        rec_conds.append(PaymentReconciliationEvent.provider_payment_id == str(raw_key))
    if telegram_charge_id:
        rec_conds.append(PaymentReconciliationEvent.provider_payment_id == str(telegram_charge_id))
    if provider_charge_id:
        rec_conds.append(PaymentReconciliationEvent.provider_payment_id == str(provider_charge_id))
    for k in candidate_keys:
        rec_conds.append(PaymentReconciliationEvent.event_dedup_key == f"refund:{provider}:{k}")
        rec_conds.append(
            PaymentReconciliationEvent.event_dedup_key.startswith(
                f"refund:{provider}:{k}:", autoescape=True
            )
        )
    rec_match_clauses = []
    if rec_conds:
        rec_match_clauses.append(
            and_(
                or_(
                    PaymentReconciliationEvent.issue_type.in_(refund_rec_issue_types),
                    PaymentReconciliationEvent.status == "resolved_refunded",
                ),
                or_(*rec_conds),
            )
        )
    if is_initial_intent and intent_token:
        rec_match_clauses.append(
            and_(
                PaymentReconciliationEvent.issue_type.in_(refund_rec_issue_types),
                PaymentReconciliationEvent.intent_token == str(intent_token),
            )
        )
    if rec_match_clauses:
        refunded_rec = await session.scalar(
            select(PaymentReconciliationEvent.id).where(or_(*rec_match_clauses))
        )
        if refunded_rec is not None:
            return True

    return False


async def record_subscription_grant(
    session,
    *,
    user_id: int,
    plan_id: int | None,
    payment_key: str,
    provider: str,
    granted_start_at: datetime,
    granted_end_at: datetime,
    amount: float = 0.0,
    currency: str = "RUB",
    prodamus_order_id: str | None = None,
    merchant_order_num: str | None = None,
    intent_token: str | None = None,
    created_at: datetime | None = None,
) -> bool:
    """Atomically claim & persist an immutable per-payment subscription grant.

    Returns False on IntegrityError (duplicate payment_key), signaling caller to abort/rollback.
    """
    from database import SubscriptionGrant

    start_naive = normalize_msk_naive(granted_start_at)
    end_naive = normalize_msk_naive(granted_end_at)
    granted_seconds = max(0, int((end_naive - start_naive).total_seconds()))
    grant = SubscriptionGrant(
        user_id=user_id,
        plan_id=plan_id,
        payment_key=payment_key,
        provider=provider,
        prodamus_order_id=str(prodamus_order_id) if prodamus_order_id else None,
        merchant_order_num=str(merchant_order_num) if merchant_order_num else None,
        intent_token=str(intent_token) if intent_token else None,
        amount=round(float(amount or 0.0), 2),
        currency=(currency or "RUB").upper(),
        granted_start_at=start_naive,
        granted_end_at=end_naive,
        granted_seconds=granted_seconds,
        status="active",
        created_at=normalize_msk_naive(created_at) if created_at else msk_now(),
    )
    try:
        async with session.begin_nested():
            session.add(grant)
            await session.flush()
        return True
    except IntegrityError:
        return False


def _evaluate_refund_end_date(
    all_grants: list[Any],
    refunded_grant: Any,
    current_end_date: datetime | None,
    now: datetime,
) -> tuple[datetime | None, str | None]:
    """Safely isolate ONLY the unused portion of refunded_grant without cutting other paid/bonus periods.

    Returns (new_end_date, None) when safe, or (None, reason) when the timeline is ambiguous
    and must be routed to manual reconciliation without shortening access.
    """
    now_naive = normalize_msk_naive(now)
    cur_end = normalize_msk_naive(current_end_date) if current_end_date else now_naive

    if (
        refunded_grant.granted_start_at is None
        or refunded_grant.granted_end_at is None
        or normalize_msk_naive(refunded_grant.granted_end_at) <= normalize_msk_naive(refunded_grant.granted_start_at)
    ):
        return None, "missing_or_invalid_grant_interval"

    if cur_end <= now_naive:
        return cur_end, None

    ordered_all = sorted(
        all_grants,
        key=lambda g: (normalize_msk_naive(g.granted_start_at), int(g.id or 0)),
    )

    # Reconstruct exact shifts caused by earlier completed refunds (where refunded_at is set)
    # in chronological refund order so multi-refund timelines stay exact.
    prior_refunded = sorted(
        (
            g for g in ordered_all
            if g.status == "refunded" and g.id != refunded_grant.id and g.refunded_at is not None
        ),
        key=lambda g: (normalize_msk_naive(g.refunded_at), int(g.id or 0)),
    )
    applied_refunds: list[tuple[datetime, datetime, float]] = []
    for pr in prior_refunded:
        if pr.granted_start_at is None or pr.granted_end_at is None:
            return None, "incomplete_grant_history"
        pr_start = normalize_msk_naive(pr.granted_start_at)
        pr_end = normalize_msk_naive(pr.granted_end_at)
        pr_created = normalize_msk_naive(pr.created_at) if pr.created_at else pr_start
        pr_ref_at = normalize_msk_naive(pr.refunded_at)
        pr_shift = sum(
            u_secs
            for ar_orig_end, ar_ref_at, u_secs in applied_refunds
            if pr_created < ar_ref_at and pr_start >= ar_orig_end - timedelta(seconds=5)
        )
        pr_eff_start = pr_start - timedelta(seconds=pr_shift)
        pr_eff_end = pr_end - timedelta(seconds=pr_shift)
        unused_pr = max(0.0, (pr_eff_end - max(pr_ref_at, pr_eff_start)).total_seconds())
        applied_refunds.append((pr_end, pr_ref_at, unused_pr))

    effective_active: list[tuple[Any, datetime, datetime]] = []
    target_eff_start: datetime | None = None
    target_eff_end: datetime | None = None

    for g in ordered_all:
        if g.granted_start_at is None or g.granted_end_at is None:
            return None, "incomplete_grant_history"
        g_start = normalize_msk_naive(g.granted_start_at)
        g_end = normalize_msk_naive(g.granted_end_at)
        if g_end <= g_start:
            return None, "invalid_grant_bounds"

        is_target = (g.id == refunded_grant.id)
        is_still_active = g.status in ("active", "partially_refunded")
        if not is_target and not is_still_active:
            continue

        g_created = normalize_msk_naive(g.created_at) if g.created_at else g_start
        shift_secs = sum(
            u_secs
            for ar_orig_end, ar_ref_at, u_secs in applied_refunds
            if g_created < ar_ref_at and g_start >= ar_orig_end - timedelta(seconds=5)
        )
        eff_start = g_start - timedelta(seconds=shift_secs)
        eff_end = g_end - timedelta(seconds=shift_secs)
        if is_target:
            target_eff_start = eff_start
            target_eff_end = eff_end
        effective_active.append((g, eff_start, eff_end))

    if target_eff_start is None or target_eff_end is None:
        return None, "target_grant_not_found"

    # Overlapping active grants mean the intervals cannot be cleanly isolated
    effective_active.sort(key=lambda item: (item[1], int(item[0].id or 0)))
    for idx in range(1, len(effective_active)):
        prev_end = effective_active[idx - 1][2]
        next_start = effective_active[idx][1]
        if next_start < prev_end - timedelta(seconds=5):
            return None, "overlapping_active_grants"

    # If subscription end_date was manually reduced below active grants' effective end,
    # we cannot determine which period was shortened — require manual review without cutting access.
    latest_eff_end = max(item[2] for item in effective_active)
    if cur_end < latest_eff_end - timedelta(seconds=5):
        return None, "subscription_end_shorter_than_active_grants"

    # Subtract ONLY the remaining unused portion of refunded_grant in [now, target_eff_end].
    # Elapsed days of refunded_grant (<= now) never cut into subsequent paid periods,
    # and untracked bonus / admin extensions (cur_end > latest_eff_end) are preserved in full.
    unused_secs = max(0.0, (target_eff_end - max(now_naive, target_eff_start)).total_seconds())
    new_end = cur_end - timedelta(seconds=unused_secs)
    if new_end < now_naive:
        new_end = now_naive
    return min(cur_end, new_end), None


def recompute_end_date_after_refund(
    all_grants: list[Any],
    refunded_grant: Any,
    current_end_date: datetime | None,
    now: datetime,
) -> datetime:
    """Deterministically recompute subscription end_date preserving ALL other active paid & bonus periods."""
    new_end, reason = _evaluate_refund_end_date(all_grants, refunded_grant, current_end_date, now)
    if reason is not None or new_end is None:
        return normalize_msk_naive(current_end_date) if current_end_date else normalize_msk_naive(now)
    return new_end


async def process_payment_refund(
    session,
    *,
    provider: str,
    payment_key: str,
    user_id: int | None = None,
    prodamus_order_id: str | None = None,
    merchant_order_num: str | None = None,
    intent_token: str | None = None,
    amount: float | None = None,
    currency: str | None = "RUB",
    reason: str = "provider_refund",
    revoke_access: bool = True,
    payload: Any = None,
) -> dict[str, Any]:
    """Surgically process a refund for ONE specific payment without destroying other paid periods.

    - Strictly matches the exact transaction (never treats a recurring refund as refunding the initial intent).
    - Idempotent on repeated refunds even after subsequent renewals.
    - Routes unmatched, partial, and ambiguous historical refunds to manual reconciliation without revoking access.
    """
    from database import (
        PaymentIntent,
        PaymentReconciliationEvent,
        ProdamusPayment,
        SubscriptionGrant,
        Transaction,
        User,
        UserSubscription,
    )
    from referral_service import reverse_referral_reward_for_payment

    now = msk_now()
    refund_amount: float | None = float(amount) if amount is not None else None
    amount_minor: int | None = int(round(refund_amount * 100)) if refund_amount is not None else None
    raw_key = strip_prodamus_prefix(payment_key) or str(payment_key)
    canon_key = canonical_payment_key(
        provider,
        external_id=prodamus_order_id or raw_key,
        intent_token=None,
    ) or payment_key
    refund_base_key = f"refund:{provider}:{prodamus_order_id or raw_key}"
    partial_refund_dedup_key = (
        f"{refund_base_key}:partial:{amount_minor}"
        if amount_minor is not None
        else f"{refund_base_key}:partial"
    )
    unmatched_refund_dedup_key = (
        f"{refund_base_key}:unmatched:{amount_minor}"
        if amount_minor is not None
        else f"{refund_base_key}:unmatched"
    )

    async def _lock_user_and_sub(uid: int | None):
        if not uid:
            return None, None
        bind = session.get_bind()
        dialect_name = bind.dialect.name if bind else ""
        if dialect_name == "sqlite":
            await session.execute(
                update(User).where(User.id == uid).values(subscription_end=User.subscription_end)
            )
            u_obj = await session.scalar(
                select(User).where(User.id == uid).execution_options(populate_existing=True)
            )
            u_sub = await session.scalar(
                select(UserSubscription)
                .where(UserSubscription.user_id == uid)
                .execution_options(populate_existing=True)
            )
            return u_obj, u_sub
        u_obj = await session.scalar(
            select(User).where(User.id == uid).with_for_update().execution_options(populate_existing=True)
        )
        u_sub = await session.scalar(
            select(UserSubscription)
            .where(UserSubscription.user_id == uid)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return u_obj, u_sub

    # 0. Discover user_id & lock User -> UserSubscription BEFORE reading/writing refund state
    # so concurrent success and refund webhooks strictly serialize in a consistent order!
    lock_uid = user_id
    if lock_uid is None and intent_token:
        lock_uid = await session.scalar(
            select(PaymentIntent.user_id).where(PaymentIntent.token == str(intent_token))
        )
    if lock_uid is None and prodamus_order_id:
        lock_uid = await session.scalar(
            select(ProdamusPayment.user_id).where(
                or_(
                    ProdamusPayment.prodamus_order_id == str(prodamus_order_id),
                    ProdamusPayment.order_id == str(prodamus_order_id),
                )
            )
        )
    if lock_uid is None and raw_key:
        lock_uid = await session.scalar(
            select(SubscriptionGrant.user_id).where(
                or_(SubscriptionGrant.payment_key == canon_key, SubscriptionGrant.payment_key == raw_key)
            )
        )
    if lock_uid is None and raw_key:
        lock_uid = await session.scalar(
            select(Transaction.user_id).where(
                or_(
                    Transaction.payment_key == canon_key,
                    Transaction.payment_key == raw_key,
                    Transaction.provider_payment_charge_id == str(prodamus_order_id or raw_key),
                    Transaction.telegram_payment_charge_id == str(raw_key),
                )
            )
        )

    user_obj, user_sub = await _lock_user_and_sub(lock_uid)

    async def _load_exact_records():
        g_conds = [SubscriptionGrant.payment_key == canon_key, SubscriptionGrant.payment_key == raw_key]
        if prodamus_order_id:
            g_conds.append(SubscriptionGrant.prodamus_order_id == str(prodamus_order_id))
        _grant = await session.scalar(
            select(SubscriptionGrant).where(or_(*g_conds)).execution_options(populate_existing=True)
        )

        _pmt = None
        if prodamus_order_id:
            _pmt = await session.scalar(
                select(ProdamusPayment).where(
                    or_(
                        ProdamusPayment.prodamus_order_id == str(prodamus_order_id),
                        ProdamusPayment.order_id == str(prodamus_order_id),
                    )
                ).execution_options(populate_existing=True)
            )
        if _pmt is None and raw_key:
            _pmt = await session.scalar(
                select(ProdamusPayment)
                .where(ProdamusPayment.order_id == str(raw_key))
                .execution_options(populate_existing=True)
            )
        if _pmt is None and not prodamus_order_id and merchant_order_num:
            _matches = (
                await session.scalars(
                    select(ProdamusPayment).where(
                        ProdamusPayment.merchant_order_num == str(merchant_order_num),
                        ProdamusPayment.status.in_(["completed", "refunded"]),
                    ).execution_options(populate_existing=True)
                )
            ).all()
            if len(_matches) == 1:
                _pmt = _matches[0]

        _tx = await session.scalar(
            select(Transaction).where(
                or_(
                    Transaction.payment_key == canon_key,
                    Transaction.payment_key == raw_key,
                    Transaction.provider_payment_charge_id == str(prodamus_order_id or raw_key),
                    Transaction.telegram_payment_charge_id == str(raw_key),
                    Transaction.provider == str(prodamus_order_id or raw_key),
                )
            ).execution_options(populate_existing=True)
        )

        _matched_intent = None
        _cand_intent = None
        _eff_tok = intent_token or (_grant.intent_token if _grant else None)
        if _eff_tok:
            _cand_intent = await session.scalar(
                select(PaymentIntent)
                .where(PaymentIntent.token == str(_eff_tok))
                .execution_options(populate_existing=True)
            )
        if _cand_intent is not None:
            is_same_initial_charge = False
            if _grant is not None and _grant.intent_token == _cand_intent.token:
                is_same_initial_charge = True
            elif prodamus_order_id and _cand_intent.provider_payment_id:
                is_same_initial_charge = (str(prodamus_order_id) == str(_cand_intent.provider_payment_id))
            elif not prodamus_order_id and (
                (raw_key and _cand_intent.provider_payment_id and str(raw_key) == str(_cand_intent.provider_payment_id))
                or (raw_key and _cand_intent.telegram_payment_charge_id and str(raw_key) == str(_cand_intent.telegram_payment_charge_id))
                or (raw_key == f"pi_{_cand_intent.token}")
                or (raw_key == f"pi:{_cand_intent.token}")
            ):
                is_same_initial_charge = True
            elif _pmt is not None and _pmt.payment_num in (None, 1) and (_pmt.event_type or "").lower() != "auto_payment":
                if not _cand_intent.provider_payment_id or str(_pmt.prodamus_order_id or _pmt.order_id) == str(_cand_intent.provider_payment_id):
                    is_same_initial_charge = True

            if is_same_initial_charge:
                _matched_intent = _cand_intent
                if _grant is None:
                    _grant = await session.scalar(
                        select(SubscriptionGrant)
                        .where(SubscriptionGrant.intent_token == _cand_intent.token)
                        .execution_options(populate_existing=True)
                    )
                if _tx is None:
                    _tx = await session.scalar(
                        select(Transaction)
                        .where(Transaction.payment_key == f"pi:{_cand_intent.token}")
                        .execution_options(populate_existing=True)
                    )

        return _grant, _pmt, _tx, _matched_intent

    # 1. Exact transaction matching UNDER User lock (strictly by transaction ID, never blindly by shared order_num)
    grant, pmt, tx, matched_initial_intent = await _load_exact_records()

    if user_id is None:
        user_id = (
            (grant.user_id if grant else None)
            or (pmt.user_id if pmt else None)
            or (tx.user_id if tx else None)
            or (matched_initial_intent.user_id if matched_initial_intent else None)
            or lock_uid
        )
    if user_id and user_id != lock_uid:
        user_obj, user_sub = await _lock_user_and_sub(user_id)
        grant, pmt, tx, matched_initial_intent = await _load_exact_records()

    plan_id = (
        (grant.plan_id if grant else None)
        or (pmt.plan_id if pmt else None)
        or (matched_initial_intent.plan_id if matched_initial_intent else None)
    )

    # 2. Strict idempotency: if THIS exact payment was ALREADY fully refunded, never touch subscription again!
    # Earlier partial/unmatched reconciliation events (open OR closed) MUST NOT block a subsequent full refund
    # or a refund with a changed amount.
    already_refunded = bool(
        (grant is not None and grant.status == "refunded")
        or (pmt is not None and pmt.status == "refunded")
        or (tx is not None and tx.status == "refunded")
        or (matched_initial_intent is not None and matched_initial_intent.status == "refunded")
    )
    existing_base_rec = await session.scalar(
        select(PaymentReconciliationEvent)
        .where(PaymentReconciliationEvent.event_dedup_key == refund_base_key)
        .execution_options(populate_existing=True)
    )
    existing_full_fallback_rec = await session.scalar(
        select(PaymentReconciliationEvent)
        .where(PaymentReconciliationEvent.event_dedup_key == f"{refund_base_key}:full")
        .execution_options(populate_existing=True)
    )
    full_issue_types = ("refund_review", "refund_ambiguous_review")
    existing_full_rec = existing_full_fallback_rec or (
        existing_base_rec
        if (existing_base_rec is not None and existing_base_rec.issue_type in full_issue_types)
        else None
    )
    if already_refunded or (
        existing_full_rec is not None
        and (
            existing_full_rec.status != "open"
            or existing_full_rec.issue_type == "refund_ambiguous_review"
        )
    ):
        return {
            "already_processed": True,
            "reconciliation_id": existing_full_rec.id if existing_full_rec else None,
            "user_id": user_id,
            "access_revoked": False,
            "referral_reversed": False,
            "manual_review": False,
        }

    # If a legacy non-full row already occupies refund_base_key, persist the subsequent full refund under :full
    # so it never collides with or gets swallowed by the legacy partial/unmatched event.
    full_refund_dedup_key = (
        f"{refund_base_key}:full"
        if (existing_base_rec is not None and existing_base_rec.issue_type not in full_issue_types)
        else refund_base_key
    )

    async def _supersede_open_partial_refund_events(note: str) -> None:
        partial_conds = [
            PaymentReconciliationEvent.event_dedup_key == f"{refund_base_key}:partial",
            PaymentReconciliationEvent.event_dedup_key.startswith(
                f"{refund_base_key}:partial:", autoescape=True
            ),
            PaymentReconciliationEvent.event_dedup_key == refund_base_key,
        ]
        if prodamus_order_id:
            partial_conds.append(PaymentReconciliationEvent.prodamus_order_id == str(prodamus_order_id))
        if matched_initial_intent is not None:
            partial_conds.append(
                PaymentReconciliationEvent.intent_token == str(matched_initial_intent.token)
            )
        await session.execute(
            update(PaymentReconciliationEvent)
            .where(
                PaymentReconciliationEvent.issue_type == "refund_partial_review",
                PaymentReconciliationEvent.status == "open",
                PaymentReconciliationEvent.provider == provider,
                or_(*partial_conds),
            )
            .values(
                status="resolved_refunded",
                resolved_at=now,
                claimed_at=None,
                resolution_note=note,
            )
        )

    # 3. Unmatched refund -> persist reconciliation event WITHOUT touching any subscription!
    # Deduplicate exact repeat deliveries (open or closed), while recording any changed refund amount.
    if grant is None and pmt is None and tx is None and matched_initial_intent is None:
        existing_unm_rec = await session.scalar(
            select(PaymentReconciliationEvent)
            .where(PaymentReconciliationEvent.event_dedup_key == unmatched_refund_dedup_key)
            .execution_options(populate_existing=True)
        )
        if (
            existing_unm_rec is None
            and existing_base_rec is not None
            and existing_base_rec.issue_type == "refund_unmatched_review"
            and (
                (existing_base_rec.amount is None and refund_amount is None)
                or (
                    existing_base_rec.amount is not None
                    and refund_amount is not None
                    and abs(float(existing_base_rec.amount) - refund_amount) <= 0.01
                )
            )
        ):
            existing_unm_rec = existing_base_rec
        if existing_unm_rec is not None:
            return {
                "already_processed": True,
                "reconciliation_id": existing_unm_rec.id,
                "user_id": user_id,
                "access_revoked": False,
                "referral_reversed": False,
                "manual_review": False,
                "issue_type": "refund_unmatched_review",
            }
        rec_event, created = await record_reconciliation_event(
            session,
            provider=provider,
            issue_type="refund_unmatched_review",
            event_dedup_key=unmatched_refund_dedup_key,
            user_id=user_id,
            plan_id=plan_id,
            intent_token=None,
            provider_payment_id=prodamus_order_id or raw_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            amount=refund_amount,
            currency=currency,
            details=f"Возврат несопоставленного платежа ({reason}). Подписка не изменялась автоматически.",
            payload=payload,
        )
        await session.flush()
        if not created:
            return {
                "already_processed": True,
                "reconciliation_id": rec_event.id if rec_event else None,
                "user_id": user_id,
                "access_revoked": False,
                "referral_reversed": False,
                "manual_review": False,
                "issue_type": "refund_unmatched_review",
            }
        return {
            "already_processed": False,
            "reconciliation_id": rec_event.id if rec_event else None,
            "user_id": user_id,
            "access_revoked": False,
            "referral_reversed": False,
            "manual_review": True,
            "issue_type": "refund_unmatched_review",
        }

    # 4. Determine payment grant state & original paid amount BEFORE the never-granted branch so
    # partial refunds on never-granted payments are NEVER recorded as full or closed automatically!
    payment_actually_granted = bool(
        (grant is not None and grant.status in ("active", "partially_refunded"))
        or (pmt is not None and pmt.status == "completed")
        or (tx is not None and tx.status == "success")
        or (matched_initial_intent is not None and matched_initial_intent.status == "paid")
    )

    paid_amount: float | None = None
    if grant is not None and grant.amount is not None:
        paid_amount = float(grant.amount)
    elif pmt is not None and pmt.amount is not None and (float(pmt.amount) > 0 or matched_initial_intent is None):
        paid_amount = float(pmt.amount)
    elif tx is not None and tx.amount is not None and tx.amount_unit in ("minor", "rub"):
        if tx.amount_unit == "minor":
            paid_amount = round(float(tx.amount) / 100.0, 2)
        elif tx.amount_unit == "rub":
            paid_amount = float(tx.amount)
    elif matched_initial_intent is not None and matched_initial_intent.final_amount is not None:
        paid_amount = float(matched_initial_intent.final_amount)

    is_partial_refund = bool(
        refund_amount is not None
        and paid_amount is not None
        and refund_amount > 0
        and refund_amount + 0.01 < paid_amount
    )

    if is_partial_refund:
        existing_partial_rec = await session.scalar(
            select(PaymentReconciliationEvent)
            .where(PaymentReconciliationEvent.event_dedup_key == partial_refund_dedup_key)
            .execution_options(populate_existing=True)
        )
        if (
            existing_partial_rec is None
            and existing_base_rec is not None
            and existing_base_rec.issue_type == "refund_partial_review"
            and existing_base_rec.amount is not None
            and abs(float(existing_base_rec.amount) - refund_amount) <= 0.01
        ):
            existing_partial_rec = existing_base_rec
        if existing_partial_rec is not None:
            return {
                "already_processed": True,
                "reconciliation_id": existing_partial_rec.id,
                "user_id": user_id,
                "access_revoked": False,
                "never_granted": not payment_actually_granted,
                "referral_reversed": False,
                "manual_review": False,
                "issue_type": "refund_partial_review",
                "new_end_date": user_sub.end_date if user_sub else None,
            }

        if grant is not None and payment_actually_granted:
            grant.status = "partially_refunded"

        if not payment_actually_granted:
            partial_details = (
                f"Частичный возврат по платежу без выданного доступа: возвращено {refund_amount:.2f} из "
                f"{paid_amount:.2f} {currency or 'RUB'} ({reason}). Платёж не закрыт как полностью возвращённый, "
                "действующий доступ клиента сохранён без изменений — требуется ручная сверка."
            )
        else:
            partial_details = (
                f"Частичный возврат: возвращено {refund_amount:.2f} из оплаченных {paid_amount:.2f} "
                f"{currency or 'RUB'} ({reason}). "
                "Доступ и реферальная награда не изменялись автоматически — требуется ручная сверка."
            )

        rec_event, created = await record_reconciliation_event(
            session,
            provider=provider,
            issue_type="refund_partial_review",
            event_dedup_key=partial_refund_dedup_key,
            user_id=user_id,
            plan_id=plan_id,
            intent_token=matched_initial_intent.token if matched_initial_intent else None,
            provider_payment_id=prodamus_order_id or raw_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            amount=refund_amount,
            currency=currency,
            details=partial_details,
            payload=payload,
        )
        await session.flush()
        if not created:
            return {
                "already_processed": True,
                "reconciliation_id": rec_event.id if rec_event else None,
                "user_id": user_id,
                "access_revoked": False,
                "never_granted": not payment_actually_granted,
                "referral_reversed": False,
                "manual_review": False,
                "issue_type": "refund_partial_review",
                "new_end_date": user_sub.end_date if user_sub else None,
            }
        return {
            "already_processed": False,
            "reconciliation_id": rec_event.id if rec_event else None,
            "user_id": user_id,
            "access_revoked": False,
            "never_granted": not payment_actually_granted,
            "referral_reversed": False,
            "manual_review": True,
            "issue_type": "refund_partial_review",
            "new_end_date": user_sub.end_date if user_sub else None,
        }

    # 4b. Full refund on a payment that exists ONLY as a review/pending/failed row and NEVER granted access!
    # Mark payment records as refunded (tombstone blocks late replay), and NEVER touch unrelated
    # trial/bonus/admin/paid access!
    if not payment_actually_granted:
        if pmt is not None:
            pmt.status = "refunded"
            pmt.review_reason = reason
            pmt.processed_at = now
        if tx is not None:
            tx.status = "refunded"
        if matched_initial_intent is not None:
            if matched_initial_intent.status in ("pending", "authorized", "cancelled", "expired", "failed"):
                matched_initial_intent.status = "refunded"
        rec_event, _ = await record_reconciliation_event(
            session,
            provider=provider,
            issue_type="refund_review",
            event_dedup_key=full_refund_dedup_key,
            user_id=user_id,
            plan_id=plan_id,
            intent_token=matched_initial_intent.token if matched_initial_intent else None,
            provider_payment_id=prodamus_order_id or raw_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            amount=refund_amount if refund_amount is not None else paid_amount,
            currency=currency,
            details=(
                f"Зафиксирован возврат платежа, по которому доступ ранее не выдавался ({reason}). "
                "Действующий доступ клиента (пробный, бонусный или оплаченный другим платежом) сохранён без изменений."
            ),
            payload=payload,
        )
        if rec_event is not None:
            rec_event.status = "resolved_refunded"
            rec_event.resolved_at = now
            rec_event.resolution_note = "Возврат учтён: доступ по этому платежу не выдавался, подписка не изменялась"
        await _supersede_open_partial_refund_events(
            "Замещено последующим полным возвратом (доступ по платежу не выдавался)"
        )
        await session.flush()
        return {
            "already_processed": False,
            "reconciliation_id": rec_event.id if rec_event else None,
            "user_id": user_id,
            "access_revoked": False,
            "never_granted": True,
            "other_paid_preserved": False,
            "referral_reversed": False,
            "manual_review": False,
            "new_end_date": user_sub.end_date if user_sub else None,
        }

    # 5. Ambiguous historical refund (no SubscriptionGrant ledger entry & multiple payments exist) -> manual review
    ambiguous_legacy = False
    if grant is None and user_id:
        other_pmts = int(
            await session.scalar(
                select(func.count(ProdamusPayment.id)).where(
                    ProdamusPayment.user_id == user_id,
                    ProdamusPayment.status == "completed",
                    ProdamusPayment.id != (pmt.id if pmt else -1),
                )
            )
            or 0
        )
        other_txs = int(
            await session.scalar(
                select(func.count(Transaction.id)).where(
                    Transaction.user_id == user_id,
                    Transaction.status == "success",
                    Transaction.id != (tx.id if tx else -1),
                )
            )
            or 0
        )
        other_grants = int(
            await session.scalar(
                select(func.count(SubscriptionGrant.id)).where(
                    SubscriptionGrant.user_id == user_id,
                    SubscriptionGrant.status.in_(["active", "partially_refunded"]),
                )
            )
            or 0
        )
        if (other_pmts > 0 or other_txs > 0 or other_grants > 0) or paid_amount is None:
            ambiguous_legacy = True

    if ambiguous_legacy:
        if pmt is not None:
            pmt.status = "refunded"
            pmt.review_reason = reason
            pmt.processed_at = now
        if tx is not None:
            tx.status = "refunded"
        if matched_initial_intent is not None and matched_initial_intent.status == "paid":
            matched_initial_intent.status = "refunded"
        rec_event, _ = await record_reconciliation_event(
            session,
            provider=provider,
            issue_type="refund_ambiguous_review",
            event_dedup_key=full_refund_dedup_key,
            user_id=user_id,
            plan_id=plan_id,
            intent_token=matched_initial_intent.token if matched_initial_intent else None,
            provider_payment_id=prodamus_order_id or raw_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            amount=refund_amount if refund_amount is not None else paid_amount,
            currency=currency,
            details=(
                f"Возврат исторической оплаты без точной привязки периода ({reason}); у клиента есть другие платежи. "
                "Платёж помечен возвращённым, но действующая подписка сохранена до ручной сверки."
            ),
            payload=payload,
        )
        await _supersede_open_partial_refund_events(
            "Замещено последующим полным возвратом (переведено на ручную сверку исторического платежа)"
        )
        await session.flush()
        return {
            "already_processed": False,
            "reconciliation_id": rec_event.id if rec_event else None,
            "user_id": user_id,
            "access_revoked": False,
            "referral_reversed": False,
            "manual_review": True,
            "issue_type": "refund_ambiguous_review",
        }

    # 6. Exact full refund under User -> UserSubscription lock:
    # First verify whether the refunded period can be safely isolated without cutting other paid/bonus periods!
    all_grants = []
    computed_new_end: datetime | None = None
    interval_ambiguity: str | None = None
    if revoke_access and user_id and user_sub is not None and grant is not None:
        cur_end = normalize_msk_naive(user_sub.end_date) if user_sub.end_date else now
        all_grants = (
            await session.scalars(
                select(SubscriptionGrant)
                .where(SubscriptionGrant.user_id == user_id)
                .execution_options(populate_existing=True)
            )
        ).all()
        computed_new_end, interval_ambiguity = _evaluate_refund_end_date(all_grants, grant, cur_end, now)

    if interval_ambiguity is not None:
        # Mark payment records refunded (tombstone blocks late success & replay) with refunded_at=None,
        # and route to manual reconciliation WITHOUT reducing active subscription access!
        if grant is not None:
            grant.status = "refunded"
            grant.refunded_at = None
        if pmt is not None:
            pmt.status = "refunded"
            pmt.review_reason = f"{reason}:{interval_ambiguity}"
            pmt.processed_at = now
        if tx is not None:
            tx.status = "refunded"
        if matched_initial_intent is not None and matched_initial_intent.status == "paid":
            matched_initial_intent.status = "refunded"
        rec_event, _ = await record_reconciliation_event(
            session,
            provider=provider,
            issue_type="refund_ambiguous_review",
            event_dedup_key=full_refund_dedup_key,
            user_id=user_id,
            plan_id=plan_id,
            intent_token=matched_initial_intent.token if matched_initial_intent else None,
            provider_payment_id=prodamus_order_id or raw_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            amount=refund_amount if refund_amount is not None else paid_amount,
            currency=currency,
            details=(
                f"Не удалось безопасно выделить возвращаемый период ({interval_ambiguity}; {reason}). "
                "Платёж помечен возвращённым, но текущий доступ клиента сохранён без сокращения до ручной сверки."
            ),
            payload=payload,
        )
        await _supersede_open_partial_refund_events(
            "Замещено последующим полным возвратом (переведено на ручную сверку периода)"
        )
        await session.flush()
        return {
            "already_processed": False,
            "reconciliation_id": rec_event.id if rec_event else None,
            "user_id": user_id,
            "access_revoked": False,
            "referral_reversed": False,
            "manual_review": True,
            "issue_type": "refund_ambiguous_review",
        }

    if grant is not None:
        grant.status = "refunded"
        grant.refunded_at = now
    if pmt is not None:
        pmt.status = "refunded"
        pmt.review_reason = reason
        pmt.processed_at = now
    if tx is not None:
        tx.status = "refunded"
    if matched_initial_intent is not None:
        if matched_initial_intent.status == "paid":
            matched_initial_intent.status = "refunded"
        elif matched_initial_intent.status in ("pending", "authorized"):
            matched_initial_intent.status = "cancelled"

    revoked_sub = False
    preserved_other_paid = False
    if revoke_access and user_id and user_sub is not None:
        cur_end = normalize_msk_naive(user_sub.end_date) if user_sub.end_date else now
        if grant is not None and computed_new_end is not None:
            has_other_active_grants = any(
                g.status in ("active", "partially_refunded")
                and g.id != grant.id
                and normalize_msk_naive(g.granted_end_at) > now
                for g in all_grants
            )
            preserved_other_paid = bool(computed_new_end > now)
            if computed_new_end < cur_end:
                user_sub.end_date = computed_new_end
                revoked_sub = True
            if not (has_other_active_grants and computed_new_end > now):
                user_sub.auto_renewal = False
            if user_obj is not None:
                user_obj.subscription_end = user_sub.end_date
        else:
            # Unambiguous sole legacy payment with zero other completed payments
            user_sub.auto_renewal = False
            if cur_end > now:
                user_sub.end_date = now
                revoked_sub = True
            if user_obj is not None and user_obj.subscription_end and normalize_msk_naive(user_obj.subscription_end) > now:
                user_obj.subscription_end = now

    # Reverse ONLY the referral reward strictly tied to THIS exact payment!
    candidate_ref_keys: list[str] = [raw_key, canon_key]
    if prodamus_order_id:
        candidate_ref_keys.append(str(prodamus_order_id))
    if matched_initial_intent is not None:
        if matched_initial_intent.provider_payment_id:
            candidate_ref_keys.append(f"pi_{matched_initial_intent.token}_{matched_initial_intent.provider_payment_id}")
        candidate_ref_keys.append(f"pi_{matched_initial_intent.token}_{prodamus_order_id or raw_key}")
        candidate_ref_keys.append(f"pi_{matched_initial_intent.token}_")
    referral_reversed = False
    for ref_key in dict.fromkeys(k for k in candidate_ref_keys if k):
        if await reverse_referral_reward_for_payment(session, payment_key=ref_key):
            referral_reversed = True

    rec_event, _ = await record_reconciliation_event(
        session,
        provider=provider,
        issue_type="refund_review",
        event_dedup_key=full_refund_dedup_key,
        user_id=user_id,
        plan_id=plan_id,
        intent_token=matched_initial_intent.token if matched_initial_intent else None,
        provider_payment_id=prodamus_order_id or raw_key,
        prodamus_order_id=prodamus_order_id,
        merchant_order_num=merchant_order_num,
        amount=refund_amount if refund_amount is not None else paid_amount,
        currency=currency,
        details=(
            f"{reason}; access_adjusted={revoked_sub}; other_paid_preserved={preserved_other_paid}; "
            f"referral_reversed={referral_reversed}"
        ),
        payload=payload,
    )
    if rec_event is not None:
        rec_event.status = "resolved_refunded"
        rec_event.resolved_at = now
        rec_event.resolution_note = "Автоматически учтён полный возврат конкретной операции"
    await _supersede_open_partial_refund_events("Замещено последующим полным возвратом")

    await session.flush()
    return {
        "already_processed": False,
        "reconciliation_id": rec_event.id if rec_event else None,
        "user_id": user_id,
        "access_revoked": revoked_sub,
        "never_granted": False,
        "other_paid_preserved": preserved_other_paid,
        "referral_reversed": referral_reversed,
        "manual_review": False,
        "new_end_date": user_sub.end_date if user_sub else None,
    }


async def claim_reconciliation_refund(session, *, event_id: int) -> bool:
    """Atomically claim an open reconciliation event for refund processing (prevents concurrent recover/refund races)."""
    from database import PaymentReconciliationEvent

    res = await session.execute(
        update(PaymentReconciliationEvent)
        .where(
            PaymentReconciliationEvent.id == event_id,
            PaymentReconciliationEvent.status == "open",
        )
        .values(status="refunding", claimed_at=msk_now())
    )
    return bool(res.rowcount)


async def classify_legacy_transaction_event(
    session,
    *,
    event_id: int,
    admin_id: int,
    unit: str,
) -> tuple[bool, str]:
    """Allow an admin to deterministically classify a truly ambiguous legacy transaction (rub vs minor)."""
    from database import PaymentReconciliationEvent, Transaction

    if unit not in ("rub", "minor"):
        return False, "Неверная единица измерения."

    ev = await session.get(PaymentReconciliationEvent, event_id)
    if not ev or ev.status != "open" or ev.issue_type != "legacy_transaction_review":
        return False, "Запись уже обработана или не относится к историческим транзакциям."

    tx_id = None
    if ev.event_dedup_key and ev.event_dedup_key.startswith("legacy:tx:"):
        tx_id = to_int(ev.event_dedup_key[len("legacy:tx:"):])
    if not tx_id:
        return False, "Не удалось определить номер исторической транзакции."

    tx = await session.get(Transaction, tx_id)
    if not tx:
        return False, "Историческая транзакция не найдена в базе."

    tx.amount_unit = unit
    if not tx.payment_source:
        tx.payment_source = "telegram_pay"

    rub_val = (float(tx.amount or 0) / 100.0) if unit == "minor" else float(tx.amount or 0)
    unit_label = "копейки" if unit == "minor" else "рубли"
    now = msk_now()
    res = await session.execute(
        update(PaymentReconciliationEvent)
        .where(PaymentReconciliationEvent.id == event_id, PaymentReconciliationEvent.status == "open")
        .values(
            status="resolved_recovered",
            resolved_at=now,
            resolved_by_admin_id=admin_id,
            resolution_note=f"Исторический платёж #{tx.id} классифицирован как {unit_label} ({rub_val:.2f} руб.)",
        )
    )
    if not res.rowcount:
        await session.rollback()
        return False, "Запись уже обработана другим администратором."
    await session.commit()
    return True, f"Платёж #{tx.id} учтён в статистике как {rub_val:.2f} руб. ({unit_label})."


async def recover_stale_reconciliation_claims(session, *, stale_seconds: int = 120) -> int:
    """Autonomously heal reconciliation events stuck in 'recovering' or 'refunding' after a crash/restart."""
    from database import PaymentIntent, PaymentReconciliationEvent

    now = msk_now()
    cutoff = now - timedelta(seconds=max(0, int(stale_seconds)))
    stuck = (
        await session.scalars(
            select(PaymentReconciliationEvent).where(
                PaymentReconciliationEvent.status.in_(["recovering", "refunding"]),
                or_(
                    PaymentReconciliationEvent.claimed_at.is_(None),
                    PaymentReconciliationEvent.claimed_at <= cutoff,
                ),
            )
        )
    ).all()
    if not stuck:
        return 0

    healed = 0
    for ev in stuck:
        raw_ext_id = strip_prodamus_prefix(ev.prodamus_order_id or ev.provider_payment_id)
        if await is_payment_refunded(
            session,
            provider=ev.provider,
            payment_key=raw_ext_id,
            prodamus_order_id=ev.prodamus_order_id,
            telegram_charge_id=ev.provider_payment_id if ev.provider == "telegram_pay" else None,
            provider_charge_id=ev.provider_payment_id,
            intent_token=ev.intent_token,
            is_initial_intent=bool(ev.intent_token),
        ):
            ev.status = "resolved_refunded"
            ev.resolved_at = now
            ev.claimed_at = None
            ev.resolution_note = "Автоматически завершено после перезапуска: возврат уже зафиксирован"
            healed += 1
            continue

        already_settled = False
        if ev.intent_token:
            intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == ev.intent_token))
            if intent is not None and (intent.status == "paid" or intent.paid_at is not None):
                already_settled = True

        if already_settled and ev.status == "recovering":
            ev.status = "resolved_recovered"
            ev.resolved_at = now
            ev.claimed_at = None
            ev.resolution_note = "Автоматически завершено после перезапуска: доступ уже был выдан"
        else:
            ev.status = "open"
            ev.claimed_at = None
        healed += 1

    await session.flush()
    return healed


async def resolve_reconciliation_event(
    session,
    *,
    event_id: int,
    admin_id: int,
    new_status: str,
    note: str = "",
    allowed_from_statuses: tuple[str, ...] = ("open",),
) -> bool:
    from database import PaymentReconciliationEvent

    res = await session.execute(
        update(PaymentReconciliationEvent)
        .where(
            PaymentReconciliationEvent.id == event_id,
            PaymentReconciliationEvent.status.in_(list(allowed_from_statuses)),
        )
        .values(
            status=new_status,
            claimed_at=None,
            resolved_at=msk_now(),
            resolved_by_admin_id=admin_id,
            resolution_note=note or new_status,
        )
    )
    return bool(res.rowcount)


async def recover_reconciliation_event(
    session,
    bot,
    *,
    event_id: int,
    admin_id: int,
    override_user_id: int | None = None,
    override_plan_id: int | None = None,
    allow_mismatch_override: bool = False,
) -> tuple[bool, str]:
    """Idempotently recover a confirmed payment sharing the EXACT canonical key with automatic webhooks."""
    from database import (
        PaymentIntent,
        PaymentReconciliationEvent,
        ProdamusPayment,
        SubscriptionPlan,
        Transaction,
        User,
        UserSubscription,
    )
    from handlers import (
        _extend_subscription_end_date,
        grant_referral_payment_reward,
        settle_payment_intent,
    )

    # Atomic CAS lock on the reconciliation event to guarantee single concurrent recovery
    now = msk_now()
    claim = await session.execute(
        update(PaymentReconciliationEvent)
        .where(
            PaymentReconciliationEvent.id == event_id,
            PaymentReconciliationEvent.status == "open",
        )
        .values(status="recovering", claimed_at=now)
    )
    if not claim.rowcount:
        return False, "Запись уже обработана или находится в обработке."

    event = await session.get(PaymentReconciliationEvent, event_id)
    if not event:
        return False, "Запись не найдена."

    # 1. Block non-recoverable events (demo, refunds, currency/provider/user mismatches, unconfirmed payloads)
    if event.issue_type in NON_RECOVERABLE_ISSUES:
        event.status = "open"
        event.claimed_at = None
        await session.commit()
        if event.issue_type in BLOCKED_MISMATCH_ISSUES:
            return (
                False,
                "Автоматическое проведение по исходному заказу запрещено из-за несовпадения валюты, провайдера "
                "или пользователя (это исказит выручку и принадлежность платежа). Оставьте запись в сверке.",
            )
        if event.issue_type == "demo_payment_ignored":
            return False, "Демо-платёж нельзя восстановить как боевую оплату."
        if event.issue_type.startswith("refund") or event.issue_type == "late_success_after_refund_review":
            return False, "Возвращённый платёж нельзя восстановить."
        return False, "Это событие не содержит подтверждённого платежа и не может быть восстановлено автоматически."

    # 2. Same-currency amount / points / trial mismatch requires explicit admin confirmation
    if event.issue_type in MISMATCH_ISSUES:
        if not allow_mismatch_override:
            event.status = "open"
            event.claimed_at = None
            await session.commit()
            return (
                False,
                "Обнаружено расхождение условий заказа. Требуется явное подтверждение администратора "
                "после проверки фактического поступления в кабинете провайдера.",
            )
        if event.issue_type == "amount_mismatch_review" and (event.amount is None or float(event.amount) <= 0):
            event.status = "open"
            event.claimed_at = None
            await session.commit()
            return False, "Нельзя провести расхождение суммы без корректной фактически полученной суммы."

    # 3. Refuse recovery if this payment was EVER refunded!
    raw_ext_id = strip_prodamus_prefix(event.prodamus_order_id or event.provider_payment_id)
    is_intent_recovery = bool(
        event.intent_token
        and event.issue_type not in ("duplicate_order_paid_review",)
    )
    if is_intent_recovery and event.intent_token:
        probe_intent = await session.scalar(
            select(PaymentIntent).where(PaymentIntent.token == event.intent_token)
        )
        if (
            probe_intent is not None
            and (probe_intent.status == "paid" or probe_intent.paid_at is not None)
            and event.prodamus_order_id
            and probe_intent.provider_payment_id
            and str(event.prodamus_order_id) != str(probe_intent.provider_payment_id)
            and event.prodamus_subscription_id
        ):
            # Distinct recurring renewal sharing merchant order_num with an already-paid initial intent
            is_intent_recovery = False
    if await is_payment_refunded(
        session,
        provider=event.provider,
        payment_key=raw_ext_id,
        prodamus_order_id=event.prodamus_order_id,
        telegram_charge_id=event.provider_payment_id if event.provider == "telegram_pay" else None,
        provider_charge_id=event.provider_payment_id,
        intent_token=event.intent_token,
        is_initial_intent=is_intent_recovery,
    ):
        event.status = "resolved_refunded"
        event.resolved_at = now
        event.resolved_by_admin_id = admin_id
        event.resolution_note = "Восстановление отклонено: платёж ранее был возвращён"
        await session.commit()
        return False, "Нельзя восстановить платёж: по нему уже зафиксирован возврат."

    target_user_id = override_user_id or event.user_id
    target_plan_id = override_plan_id or event.plan_id

    # 4. Path 1: Recover via PaymentIntent using unified canonical keys & verifying actual settlement
    if is_intent_recovery:
        intent = await session.scalar(
            select(PaymentIntent).where(PaymentIntent.token == event.intent_token)
        )
        if intent is not None:
            if intent.status == "refunded":
                event.status = "resolved_refunded"
                event.resolved_at = now
                event.resolved_by_admin_id = admin_id
                event.resolution_note = "Восстановление отклонено: заказ возвращён"
                await session.commit()
                return False, "Нельзя восстановить заказ: по нему уже оформлен возврат."

            if intent.status == "paid" or intent.paid_at is not None:
                event.status = "resolved_duplicate"
                event.resolved_at = now
                event.resolved_by_admin_id = admin_id
                event.resolution_note = "Заказ уже был оплачен и активирован ранее"
                await session.commit()
                return False, "Заказ уже был оплачен и активирован ранее."

            # Strict financial integrity check: NEVER settle onto an intent with mismatched currency, provider, or user!
            ev_currency = (event.currency or "").strip().upper()
            intent_currency = (getattr(intent, "currency", None) or "RUB").strip().upper()
            if ev_currency and ev_currency != intent_currency:
                event.status = "open"
                event.claimed_at = None
                await session.commit()
                return (
                    False,
                    f"Нельзя провести платёж в валюте {ev_currency} по заказу в {intent_currency}. "
                    "Оставьте событие в сверке для ручной проверки или возврата.",
                )
            if event.provider and intent.provider and event.provider != intent.provider:
                event.status = "open"
                event.claimed_at = None
                await session.commit()
                return (
                    False,
                    f"Нельзя провести платёж провайдера {event.provider} по заказу {intent.provider} "
                    "(это исказит учёт выручки). Оставьте событие в сверке.",
                )
            if (event.user_id and event.user_id != intent.user_id) or (
                override_user_id and override_user_id != intent.user_id
            ):
                event.status = "open"
                event.claimed_at = None
                await session.commit()
                return (
                    False,
                    "Нельзя провести платёж от другого пользователя по исходному заказу. "
                    "Оставьте событие в сверке.",
                )

            override_amt = (
                round(float(event.amount), 2)
                if (allow_mismatch_override and event.issue_type == "amount_mismatch_review" and event.amount is not None)
                else None
            )

            # Lock User row FIRST before inserting child ProdamusPayment (prevents PG FOR KEY SHARE -> FOR UPDATE deadlock)
            bind_p1 = session.get_bind()
            if bind_p1 and bind_p1.dialect.name != "sqlite":
                await session.execute(select(User.id).where(User.id == intent.user_id).with_for_update())

            # For Prodamus, atomically claim the exact same ProdamusPayment row as webhooks!
            charge_id = event.prodamus_order_id or raw_ext_id or f"pi_{intent.token}"
            if event.provider == "prodamus":
                existing_pmt = None
                if event.prodamus_order_id:
                    existing_pmt = await session.scalar(
                        select(ProdamusPayment).where(
                            or_(
                                ProdamusPayment.prodamus_order_id == event.prodamus_order_id,
                                ProdamusPayment.order_id == event.prodamus_order_id,
                            )
                        )
                    )
                if existing_pmt is None and raw_ext_id:
                    existing_pmt = await session.scalar(
                        select(ProdamusPayment).where(ProdamusPayment.order_id == raw_ext_id)
                    )
                if existing_pmt is None and event.merchant_order_num:
                    existing_pmt = await session.scalar(
                        select(ProdamusPayment).where(
                            ProdamusPayment.merchant_order_num == event.merchant_order_num,
                            ProdamusPayment.status == "pending",
                        )
                    )
                if existing_pmt is not None:
                    if existing_pmt.status == "refunded":
                        event.status = "resolved_refunded"
                        event.resolved_at = now
                        event.resolved_by_admin_id = admin_id
                        event.resolution_note = "Платёж Prodamus имеет статус refunded"
                        await session.commit()
                        return False, "Нельзя восстановить возвращённый платёж."
                    if existing_pmt.status == "completed":
                        event.status = "resolved_duplicate"
                        event.resolved_at = now
                        event.resolved_by_admin_id = admin_id
                        event.resolution_note = "Платёж Prodamus уже был проведён вебхуком"
                        await session.commit()
                        return False, "Платёж уже был обработан ранее."
                    pmt_update_vals = {
                        "status": "completed",
                        "prodamus_order_id": event.prodamus_order_id or existing_pmt.prodamus_order_id,
                        "resolved_at": now,
                        "resolved_by_admin_id": admin_id,
                        "processed_at": now,
                    }
                    if override_amt is not None:
                        pmt_update_vals["amount"] = override_amt
                    cas_pmt = await session.execute(
                        update(ProdamusPayment)
                        .where(ProdamusPayment.id == existing_pmt.id, ProdamusPayment.status != "completed")
                        .values(**pmt_update_vals)
                    )
                    if cas_pmt.rowcount == 0:
                        event.status = "resolved_duplicate"
                        event.resolved_at = now
                        event.resolved_by_admin_id = admin_id
                        await session.commit()
                        return False, "Платёж уже был обработан ранее."
                elif event.prodamus_order_id or raw_ext_id:
                    try:
                        async with session.begin_nested():
                            session.add(ProdamusPayment(
                                user_id=intent.user_id,
                                plan_id=intent.plan_id,
                                amount=float(override_amt if override_amt is not None else (event.amount if event.amount is not None else intent.final_amount)),
                                order_id=raw_ext_id or f"pi_{intent.token}",
                                prodamus_order_id=event.prodamus_order_id,
                                merchant_order_num=event.merchant_order_num or f"pi_{intent.token}",
                                prodamus_subscription_id=event.prodamus_subscription_id,
                                prodamus_profile_id=event.prodamus_profile_id,
                                currency=event.currency or "RUB",
                                event_type="manual_recovery",
                                status="completed",
                                processed_at=now,
                                resolved_at=now,
                                resolved_by_admin_id=admin_id,
                            ))
                            await session.flush()
                    except IntegrityError:
                        event.status = "resolved_duplicate"
                        event.resolved_at = now
                        event.resolved_by_admin_id = admin_id
                        event.resolution_note = "Платёж уже был проведён (конфликт уникального ключа Prodamus)"
                        await session.commit()
                        return False, "Платёж уже был обработан ранее."

            # Re-open cancelled/expired/pending intent strictly for this verified admin recovery
            reopen_res = await session.execute(
                update(PaymentIntent)
                .where(
                    PaymentIntent.id == intent.id,
                    PaymentIntent.paid_at.is_(None),
                    PaymentIntent.status.notin_(["paid", "settling", "refunded"]),
                )
                .values(status="authorized", pre_checkout_approved_at=now)
            )
            if reopen_res.rowcount == 0:
                await session.rollback()
                fresh_ev = await session.get(PaymentReconciliationEvent, event_id)
                if fresh_ev:
                    fresh_ev.status = "resolved_duplicate"
                    fresh_ev.resolved_at = now
                    fresh_ev.resolved_by_admin_id = admin_id
                    await session.commit()
                return False, "Заказ уже был оплачен или возвращён."

            await session.refresh(intent)
            settle_res = await settle_payment_intent(
                session,
                bot,
                intent,
                payment_charge_id=charge_id,
                prodamus_subscription_id=event.prodamus_subscription_id,
                prodamus_profile_id=event.prodamus_profile_id,
                notify_user=True,
                telegram_charge_id=event.provider_payment_id if event.provider == "telegram_pay" else "",
                allow_recovery=True,
                override_paid_amount=override_amt,
            )

            if not (settle_res and settle_res.get("settled")):
                reason_code = (settle_res or {}).get("reason", "not_settled")
                fresh_ev = await session.get(PaymentReconciliationEvent, event_id)
                if fresh_ev:
                    if reason_code == "refunded":
                        fresh_ev.status = "resolved_refunded"
                        fresh_ev.resolution_note = "Отклонено: заказ возвращён"
                    elif reason_code in ("duplicate_payment", "already_claimed", "already_paid"):
                        fresh_ev.status = "resolved_duplicate"
                        fresh_ev.resolution_note = "Платёж уже был проведён ранее"
                    else:
                        fresh_ev.status = "open"
                    fresh_ev.claimed_at = None
                    fresh_ev.resolved_at = now if fresh_ev.status != "open" else None
                    fresh_ev.resolved_by_admin_id = admin_id if fresh_ev.status != "open" else None
                    await session.commit()
                return False, f"Заказ не был повторно проведён ({reason_code})."

            fresh_ev = await session.get(PaymentReconciliationEvent, event_id)
            if fresh_ev:
                fresh_ev.status = "resolved_recovered"
                fresh_ev.claimed_at = None
                fresh_ev.resolved_at = now
                fresh_ev.resolved_by_admin_id = admin_id
                note = f"Восстановлен заказ {intent.token}"
                if override_amt is not None:
                    note += f" (с подтверждением расхождения суммы: {override_amt:.2f} {event.currency or 'RUB'})"
                elif allow_mismatch_override and event.issue_type in ("points_shortfall_review", "trial_ineligible_review"):
                    note += " (подтверждено администратором вручную)"
                fresh_ev.resolution_note = note
                await session.commit()
            return True, f"Заказ {intent.token} успешно восстановлен и доступ выдан."

    # 5. Path 2: Non-intent / recurring / unmatched payment using EXACT canonical key shared with webhooks
    if event.currency and event.currency.strip().upper() != "RUB":
        event.status = "open"
        event.claimed_at = None
        await session.commit()
        return (
            False,
            f"Нельзя автоматически провести платёж в валюте {event.currency.strip().upper()} для рублёвого тарифа. "
            "Оставьте событие в сверке.",
        )

    if not target_user_id or not target_plan_id:
        event.status = "open"
        event.claimed_at = None
        await session.commit()
        return False, "Не хватает данных о клиенте или тарифе для автоматического восстановления."

    canon_key = canonical_payment_key(
        event.provider,
        external_id=event.prodamus_order_id or raw_ext_id,
        telegram_charge_id=event.provider_payment_id if event.provider == "telegram_pay" else None,
        provider_charge_id=event.provider_payment_id,
    )
    if not canon_key:
        event.status = "open"
        event.claimed_at = None
        await session.commit()
        return False, "Отсутствует уникальный идентификатор фактического платежа для безопасного восстановления."

    user = await session.get(User, target_user_id)
    plan = await session.get(SubscriptionPlan, target_plan_id)
    if not user or not plan:
        event.status = "open"
        event.claimed_at = None
        await session.commit()
        return False, "Клиент или тариф не найден в базе."

    # If recovering a recurring payment pointing to a trial plan with upgrades_to_plan_id, use the paid target plan
    if plan.is_trial and plan.upgrades_to_plan_id and event.prodamus_subscription_id:
        upgraded = await session.get(SubscriptionPlan, plan.upgrades_to_plan_id)
        if upgraded is not None:
            plan = upgraded

    if event.amount is None or float(event.amount) <= 0:
        event.status = "open"
        event.claimed_at = None
        await session.commit()
        return False, "В событии отсутствует подтверждённая сумма оплаты — восстановление невозможно."

    amount_rub = round(float(event.amount), 2)
    plan_price_rub = round(float(plan.price or 0.0), 2)
    if abs(amount_rub - plan_price_rub) > 0.01 and not allow_mismatch_override:
        event.status = "open"
        event.claimed_at = None
        await session.commit()
        return (
            False,
            f"Полученная сумма ({amount_rub:.2f} руб.) отличается от стоимости тарифа ({plan_price_rub:.2f} руб.). "
            "Требуется явное подтверждение расхождения суммы.",
        )
    amount_minor = int(round(amount_rub * 100))

    # Lock User -> UserSubscription FIRST before inserting child FK rows (prevents PG FOR KEY SHARE -> FOR UPDATE deadlock)
    bind = session.get_bind()
    dialect_name = bind.dialect.name if bind else ""
    if dialect_name == "sqlite":
        await session.execute(update(User).where(User.id == user.id).values(subscription_end=User.subscription_end))
        user = await session.scalar(select(User).where(User.id == user.id).execution_options(populate_existing=True))
        user_sub = await session.scalar(
            select(UserSubscription).where(UserSubscription.user_id == user.id).execution_options(populate_existing=True)
        )
    else:
        user = await session.scalar(
            select(User).where(User.id == user.id).with_for_update().execution_options(populate_existing=True)
        )
        user_sub = await session.scalar(
            select(UserSubscription)
            .where(UserSubscription.user_id == user.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    # Atomically claim ProdamusPayment (if Prodamus) using the EXACT same unique key as prodamus_webhooks!
    if event.provider == "prodamus":
        pmt_conds = []
        if event.prodamus_order_id:
            pmt_conds.append(ProdamusPayment.prodamus_order_id == event.prodamus_order_id)
            pmt_conds.append(ProdamusPayment.order_id == event.prodamus_order_id)
        if raw_ext_id:
            pmt_conds.append(ProdamusPayment.order_id == raw_ext_id)
        existing_pmt = await session.scalar(select(ProdamusPayment).where(or_(*pmt_conds))) if pmt_conds else None
        if existing_pmt is not None:
            if existing_pmt.status == "refunded":
                event.status = "resolved_refunded"
                event.resolved_at = now
                event.resolved_by_admin_id = admin_id
                await session.commit()
                return False, "Нельзя восстановить возвращённый платёж."
            if existing_pmt.status == "completed":
                event.status = "resolved_duplicate"
                event.resolved_at = now
                event.resolved_by_admin_id = admin_id
                event.resolution_note = "Платёж уже был проведён вебхуком"
                await session.commit()
                return False, "Платёж уже был обработан ранее."
            cas_pmt = await session.execute(
                update(ProdamusPayment)
                .where(ProdamusPayment.id == existing_pmt.id, ProdamusPayment.status != "completed")
                .values(
                    status="completed",
                    user_id=user.id,
                    plan_id=plan.id,
                    amount=amount_rub,
                    prodamus_order_id=event.prodamus_order_id or existing_pmt.prodamus_order_id,
                    resolved_at=now,
                    resolved_by_admin_id=admin_id,
                    processed_at=now,
                )
            )
            if cas_pmt.rowcount == 0:
                event.status = "resolved_duplicate"
                event.resolved_at = now
                event.resolved_by_admin_id = admin_id
                await session.commit()
                return False, "Платёж уже был обработан ранее."
        else:
            try:
                async with session.begin_nested():
                    session.add(ProdamusPayment(
                        user_id=user.id,
                        plan_id=plan.id,
                        amount=amount_rub,
                        order_id=raw_ext_id or canon_key,
                        prodamus_order_id=event.prodamus_order_id,
                        merchant_order_num=event.merchant_order_num,
                        prodamus_subscription_id=event.prodamus_subscription_id,
                        prodamus_profile_id=event.prodamus_profile_id,
                        currency=event.currency or "RUB",
                        event_type="manual_recovery",
                        status="completed",
                        processed_at=now,
                        resolved_at=now,
                        resolved_by_admin_id=admin_id,
                    ))
                    await session.flush()
            except IntegrityError:
                event.status = "resolved_duplicate"
                event.resolved_at = now
                event.resolved_by_admin_id = admin_id
                event.resolution_note = "Платёж уже был проведён (конфликт уникального ключа Prodamus)"
                await session.commit()
                return False, "Платёж уже был обработан ранее."

    # Atomically claim canonical Transaction BEFORE mutating subscription/referrals!
    try:
        async with session.begin_nested():
            session.add(
                Transaction(
                    user_id=user.id,
                    amount=amount_minor,
                    amount_unit="minor",
                    currency=event.currency or "RUB",
                    provider=event.prodamus_order_id or event.provider_payment_id or event.provider,
                    payment_source=event.provider,
                    payment_key=canon_key,
                    telegram_payment_charge_id=event.provider_payment_id if event.provider == "telegram_pay" else None,
                    provider_payment_charge_id=event.prodamus_order_id or event.provider_payment_id,
                    status="success",
                )
            )
            await session.flush()
    except IntegrityError:
        await session.rollback()
        fresh_ev = await session.get(PaymentReconciliationEvent, event_id)
        if fresh_ev:
            fresh_ev.status = "resolved_duplicate"
            fresh_ev.resolved_at = now
            fresh_ev.resolved_by_admin_id = admin_id
            fresh_ev.resolution_note = "Транзакция с этим каноническим ключом уже существует"
            await session.commit()
        return False, "Платёж уже был проведён ранее."

    existing_end = normalize_msk_naive(user_sub.end_date) if (user_sub and user_sub.end_date) else None
    grant_start = existing_end if (existing_end and existing_end > now) else now
    end_date = _extend_subscription_end_date(
        existing_end,
        now,
        plan.duration_value,
        plan.duration_unit,
    )

    grant_ok = await record_subscription_grant(
        session,
        user_id=user.id,
        plan_id=plan.id,
        payment_key=canon_key,
        provider=event.provider,
        granted_start_at=grant_start,
        granted_end_at=end_date,
        amount=amount_rub,
        currency=event.currency or "RUB",
        prodamus_order_id=event.prodamus_order_id,
        merchant_order_num=event.merchant_order_num,
        intent_token=None,
        created_at=now,
    )
    if not grant_ok:
        await session.rollback()
        fresh_ev = await session.get(PaymentReconciliationEvent, event_id)
        if fresh_ev:
            fresh_ev.status = "resolved_duplicate"
            fresh_ev.resolved_at = now
            fresh_ev.resolved_by_admin_id = admin_id
            fresh_ev.resolution_note = "Период доступа по этому платежу уже был выдан ранее"
            await session.commit()
        return False, "Платёж уже был проведён ранее."

    provider_label = "Prodamus" if event.provider == "prodamus" else "TelegramPay"
    if user_sub is not None:
        user_sub.plan_id = plan.id
        user_sub.start_date = user_sub.start_date if (existing_end and existing_end > now) else now
        user_sub.end_date = end_date
        user_sub.payment_provider = provider_label
        user_sub.auto_renewal = bool(
            provider_label == "Prodamus" and event.prodamus_subscription_id and plan.allow_auto_renewal
        )
        user_sub.payment_attempt_count = 0
        user_sub.last_payment_attempt = None
        if event.prodamus_subscription_id:
            user_sub.prodamus_subscription_id = event.prodamus_subscription_id
        if event.prodamus_profile_id:
            user_sub.prodamus_profile_id = event.prodamus_profile_id
    else:
        session.add(
            UserSubscription(
                user_id=user.id,
                plan_id=plan.id,
                start_date=now,
                end_date=end_date,
                auto_renewal=bool(
                    provider_label == "Prodamus" and event.prodamus_subscription_id and plan.allow_auto_renewal
                ),
                payment_provider=provider_label,
                payment_attempt_count=0,
                discount_percent=0,
                prodamus_subscription_id=event.prodamus_subscription_id,
                prodamus_profile_id=event.prodamus_profile_id,
            )
        )

    user.subscription_end = end_date
    ref_key = raw_ext_id or canon_key
    ref_notif = await grant_referral_payment_reward(
        session,
        bot,
        paying_user_id=user.id,
        amount=amount_rub,
        source_payment_key=ref_key,
        send_notification=False,
    )
    event.user_id = user.id
    event.plan_id = plan.id
    event.status = "resolved_recovered"
    event.claimed_at = None
    event.resolved_at = now
    event.resolved_by_admin_id = admin_id
    event.resolution_note = f"Восстановлен платёж {canon_key} для клиента {user.id}, тариф «{plan.name}»"
    await session.commit()

    if bot is not None:
        try:
            await bot.send_message(
                user.id,
                f"✅ Доступ к образовательной программе по тарифу «{plan.name}» восстановлен и активен до "
                f"{end_date.strftime('%d.%m.%Y %H:%M')} МСК.",
            )
        except Exception:
            pass
        if ref_notif:
            try:
                await bot.send_message(ref_notif["referrer_id"], ref_notif["text"], parse_mode="HTML")
            except Exception:
                pass

    return True, f"Доступ для пользователя {user.id} по тарифу «{plan.name}» восстановлен."


# ---------------------------------------------------------------------------
# Safe Idempotent Legacy Migration & Accurate Mixed Revenue Statistics
# ---------------------------------------------------------------------------

async def migrate_legacy_payment_records(session) -> dict[str, int]:
    """Safely & idempotently backfill deterministically verifiable legacy payment rows.

    NEVER blindly converts ambiguous legacy transactions: any row whose unit or source
    cannot be proven is left untouched and registered for manual reconciliation.
    """
    from database import PaymentIntent, ProdamusPayment, Transaction

    stats = {
        "prodamus_backfilled": 0,
        "transactions_backfilled": 0,
        "transactions_flagged_review": 0,
    }

    # 1. Backfill ProdamusPayment separated IDs where unambiguously derivable
    legacy_pmts = (
        await session.scalars(
            select(ProdamusPayment).where(
                ProdamusPayment.prodamus_order_id.is_(None),
                ProdamusPayment.merchant_order_num.is_(None),
                ProdamusPayment.order_id.is_not(None),
            )
        )
    ).all()
    for pmt in legacy_pmts:
        oid = str(pmt.order_id or "").strip()
        if not oid:
            continue
        changed = False
        if oid.startswith("pi_"):
            pmt.merchant_order_num = oid
            changed = True
        elif oid.isdigit():
            dup = await session.scalar(
                select(ProdamusPayment.id).where(ProdamusPayment.prodamus_order_id == oid)
            )
            if dup is None:
                pmt.prodamus_order_id = oid
                changed = True
        if pmt.raw_payload:
            try:
                raw_dict = json.loads(pmt.raw_payload)
                if isinstance(raw_dict, dict):
                    onum = str(raw_dict.get("order_num") or "").strip()
                    if onum and not pmt.merchant_order_num:
                        pmt.merchant_order_num = onum
                        changed = True
            except Exception:
                pass
        if changed:
            stats["prodamus_backfilled"] += 1

    await session.flush()

    # 2. Backfill Transaction rows where payment_source or amount_unit is NULL
    legacy_txs = (
        await session.scalars(
            select(Transaction).where(
                or_(Transaction.payment_source.is_(None), Transaction.amount_unit.is_(None))
            )
        )
    ).all()

    for tx in legacy_txs:
        prov_raw = (tx.provider or "").strip()
        prov_low = prov_raw.lower()
        tx_amt = tx.amount

        # 2a. Explicit zero_cash / Points rows from old settle_payment_intent
        if prov_low == "points" or prov_low.startswith("zero_"):
            tx.payment_source = "zero_cash"
            tx.amount_unit = "rub"
            if prov_low.startswith("zero_") and not tx.payment_key:
                candidate_key = f"pi:{prov_raw[5:]}"
                if not await session.scalar(select(Transaction.id).where(Transaction.payment_key == candidate_key)):
                    tx.payment_key = candidate_key
            stats["transactions_backfilled"] += 1
            continue

        # 2b. Explicit generic "Prodamus" string from old settle_payment_intent
        if prov_low == "prodamus":
            tx.payment_source = "prodamus"
            tx.amount_unit = "rub"
            stats["transactions_backfilled"] += 1
            continue

        # 2c. Deterministic match against PaymentIntent by provider_payment_id
        matched_intent = None
        if prov_raw and prov_low not in GENERIC_LEGACY_PROVIDERS:
            intents = (
                await session.scalars(
                    select(PaymentIntent).where(
                        PaymentIntent.user_id == tx.user_id,
                        PaymentIntent.provider_payment_id == prov_raw,
                    )
                )
            ).all()
            if len(intents) == 1:
                matched_intent = intents[0]

        if matched_intent is not None:
            tx.payment_source = matched_intent.provider
            if tx_amt is not None:
                expected_rub = int(round(float(matched_intent.final_amount or 0.0)))
                expected_minor = int(round(float(matched_intent.final_amount or 0.0) * 100))
                if tx_amt == expected_minor and expected_minor != expected_rub:
                    tx.amount_unit = "minor"
                elif tx_amt == expected_rub:
                    tx.amount_unit = "rub"
            if not tx.provider_payment_charge_id:
                tx.provider_payment_charge_id = prov_raw
            if not tx.payment_key:
                candidate_key = f"pi:{matched_intent.token}"
                if not await session.scalar(select(Transaction.id).where(Transaction.payment_key == candidate_key)):
                    tx.payment_key = candidate_key
            stats["transactions_backfilled"] += 1
            continue

        # 2d. Deterministic match against ProdamusPayment by order_id / prodamus_order_id
        if prov_raw and prov_low not in GENERIC_LEGACY_PROVIDERS:
            pmts = (
                await session.scalars(
                    select(ProdamusPayment).where(
                        ProdamusPayment.user_id == tx.user_id,
                        or_(
                            ProdamusPayment.prodamus_order_id == prov_raw,
                            ProdamusPayment.order_id == prov_raw,
                        ),
                    )
                )
            ).all()
            if len(pmts) == 1:
                p = pmts[0]
                tx.payment_source = "prodamus"
                if tx_amt is not None:
                    p_rub = int(round(float(p.amount or 0.0)))
                    p_minor = int(round(float(p.amount or 0.0) * 100))
                    if tx_amt == p_minor and p_minor != p_rub:
                        tx.amount_unit = "minor"
                    elif tx_amt == p_rub:
                        tx.amount_unit = "rub"
                if not tx.provider_payment_charge_id:
                    tx.provider_payment_charge_id = prov_raw
                if not tx.payment_key:
                    candidate_key = f"prodamus:{p.prodamus_order_id or p.order_id}"
                    if not await session.scalar(select(Transaction.id).where(Transaction.payment_key == candidate_key)):
                        tx.payment_key = candidate_key
                stats["transactions_backfilled"] += 1
                continue

        # 2e. Deterministic match for generic "TelegramPay" with single matching PaymentIntent for same user & ruble amount
        if prov_low == "telegrampay" and tx.user_id and tx_amt is not None:
            intents = (
                await session.scalars(
                    select(PaymentIntent).where(
                        PaymentIntent.user_id == tx.user_id,
                        PaymentIntent.provider == "telegram_pay",
                        PaymentIntent.status.in_(["paid", "refunded"]),
                    )
                )
            ).all()
            exact_rub = [it for it in intents if int(round(float(it.final_amount or 0.0))) == tx_amt]
            if len(exact_rub) == 1:
                tx.payment_source = "telegram_pay"
                tx.amount_unit = "rub"
                candidate_key = f"pi:{exact_rub[0].token}"
                if not tx.payment_key and not await session.scalar(select(Transaction.id).where(Transaction.payment_key == candidate_key)):
                    tx.payment_key = candidate_key
                stats["transactions_backfilled"] += 1
                continue

        # 2f. Legacy Telegram charge ID without PaymentIntent/ProdamusPayment:
        # In pre-PR production code, the ONLY writer without a PaymentIntent was
        # process_successful_payment (token top-ups / legacy sub_), which ALWAYS stored
        # payment.total_amount (Telegram minor units / kopecks) and provider=provider_payment_charge_id.
        if prov_raw and prov_low not in GENERIC_LEGACY_PROVIDERS:
            if not tx.payment_source:
                tx.payment_source = "telegram_token"
            if tx.amount_unit is None:
                tx.amount_unit = "minor"
            if not tx.provider_payment_charge_id:
                tx.provider_payment_charge_id = prov_raw
            if not tx.payment_key:
                candidate_key = f"tg_prov:{prov_raw}"
                if not await session.scalar(select(Transaction.id).where(Transaction.payment_key == candidate_key)):
                    tx.payment_key = candidate_key
            stats["transactions_backfilled"] += 1
            continue

        # Truly ambiguous historical row (provider is NULL/generic and no matching order):
        # leave untouched and route to reconciliation so admin can classify explicitly.
        if tx.amount_unit is None and tx.status == "success":
            await record_reconciliation_event(
                session,
                provider="legacy_migration",
                issue_type="legacy_transaction_review",
                event_dedup_key=f"legacy:tx:{tx.id}",
                user_id=tx.user_id,
                provider_payment_id=prov_raw or None,
                amount=float(tx_amt) if tx_amt is not None else None,
                currency=(tx.currency or "RUB").upper(),
                details=(
                    f"Исторический платёж #{tx.id} (источник={prov_raw or 'не указан'}, сумма в базе={tx_amt}) "
                    "не удалось автоматически сопоставить с заказом. Укажите в сверке, это рубли или копейки."
                ),
            )
            stats["transactions_flagged_review"] += 1

    await session.flush()
    return stats


async def compute_payment_revenue_stats(session) -> dict[str, Any]:
    """Compute accurate revenue across mixed legacy & new rows without 100x errors or double-counting."""
    from database import FunnelLanding, PaymentReconciliationEvent, ProdamusPayment, Transaction

    prodamus_rub = float(
        await session.scalar(
            select(func.sum(ProdamusPayment.amount)).where(ProdamusPayment.status == "completed")
        )
        or 0.0
    )

    paid_landings = (
        await session.scalars(
            select(FunnelLanding).where(FunnelLanding.status == "paid")
        )
    ).all()
    landing_rub = 0.0
    landing_other_currencies: dict[str, float] = {}
    for land in paid_landings:
        amt = float(land.amount or 0.0)
        cur = (land.currency or "RUB").strip().upper() or "RUB"
        if cur == "RUB":
            landing_rub += amt
        else:
            landing_other_currencies[cur] = round(landing_other_currencies.get(cur, 0.0) + amt, 2)

    tx_rows = (
        await session.scalars(
            select(Transaction).where(Transaction.status == "success")
        )
    ).all()

    telegram_sub_rub = 0.0
    telegram_token_rub = 0.0
    unclassified_legacy_count = 0
    for tx in tx_rows:
        src = (tx.payment_source or "").strip().lower()
        prov_low = (tx.provider or "").strip().lower()
        # Exclude Prodamus & zero_cash from Telegram revenue (Prodamus counted strictly from ProdamusPayment)
        if src in ("prodamus", "zero_cash") or prov_low in ("prodamus", "points") or prov_low.startswith("zero_"):
            continue
        amt = int(tx.amount or 0)
        unit = (tx.amount_unit or "").strip().lower()
        if unit == "minor":
            rub_val = amt / 100.0
        elif unit == "rub":
            rub_val = float(amt)
        else:
            # Ambiguous legacy row (unit unknown): do NOT guess /100 or *1! Report separately for audit.
            unclassified_legacy_count += 1
            continue
        if src == "telegram_token":
            telegram_token_rub += rub_val
        else:
            telegram_sub_rub += rub_val

    partial_refund_rows = (
        await session.scalars(
            select(PaymentReconciliationEvent.amount).where(
                PaymentReconciliationEvent.issue_type == "refund_partial_review",
                PaymentReconciliationEvent.status == "open",
            )
        )
    ).all()
    partial_refunds_count = len(partial_refund_rows)
    partial_refunds_rub = round(sum(float(a or 0.0) for a in partial_refund_rows), 2)

    telegram_sub_rub = round(telegram_sub_rub, 2)
    telegram_token_rub = round(telegram_token_rub, 2)
    telegram_rub = round(telegram_sub_rub + telegram_token_rub, 2)
    prodamus_rub = round(prodamus_rub, 2)
    landing_rub = round(landing_rub, 2)
    subscription_rub = round(prodamus_rub + telegram_sub_rub, 2)
    total_rub = round(prodamus_rub + telegram_rub + landing_rub, 2)

    return {
        "prodamus_rub": prodamus_rub,
        "telegram_sub_rub": telegram_sub_rub,
        "telegram_token_rub": telegram_token_rub,
        "telegram_rub": telegram_rub,
        "landing_rub": landing_rub,
        "landing_other_currencies": landing_other_currencies,
        "subscription_rub": subscription_rub,
        "total_rub": total_rub,
        "unclassified_legacy_count": unclassified_legacy_count,
        "partial_refunds_count": partial_refunds_count,
        "partial_refunds_rub": partial_refunds_rub,
    }


# ---------------------------------------------------------------------------
# Durable Telegram successful_payment Inbox & Crash-Safe Recovery
# ---------------------------------------------------------------------------

def build_telegram_inbox_dedup_key(
    *,
    telegram_charge_id: str | None,
    provider_charge_id: str | None,
    update_id: int | None = None,
    payload: str = "",
    total_amount: int = 0,
) -> str:
    tg = (telegram_charge_id or "").strip()
    prov = (provider_charge_id or "").strip()
    if tg:
        return f"tg_charge:{tg}"
    if prov:
        return f"tg_prov:{prov}"
    if update_id is not None:
        return f"tg_update:{update_id}"
    digest = hashlib.sha256(f"{payload}:{total_amount}".encode("utf-8")).hexdigest()[:24]
    return f"tg_fallback:{digest}"


async def persist_telegram_payment_inbox(
    *,
    invoice_payload: str,
    currency: str,
    total_amount: int,
    telegram_payment_charge_id: str | None,
    provider_payment_charge_id: str | None,
    user_id: int | None,
    chat_id: int | None = None,
    update_id: int | None = None,
    session_maker=None,
) -> int:
    """Persist a Telegram successful_payment durably BEFORE acknowledging the polling offset."""
    from database import TelegramPaymentInbox, async_session_maker as default_maker

    maker = session_maker or default_maker
    dedup_key = build_telegram_inbox_dedup_key(
        telegram_charge_id=telegram_payment_charge_id,
        provider_charge_id=provider_payment_charge_id,
        update_id=update_id,
        payload=invoice_payload,
        total_amount=total_amount,
    )

    async with maker() as session:
        existing = await session.scalar(
            select(TelegramPaymentInbox).where(TelegramPaymentInbox.dedup_key == dedup_key)
        )
        if existing is not None:
            return existing.id

        row = TelegramPaymentInbox(
            dedup_key=dedup_key,
            update_id=update_id,
            user_id=user_id,
            chat_id=chat_id or user_id,
            invoice_payload=(invoice_payload or "").strip(),
            currency=(currency or "").upper(),
            total_amount=int(total_amount or 0),
            telegram_payment_charge_id=(telegram_payment_charge_id or "").strip() or None,
            provider_payment_charge_id=(provider_payment_charge_id or "").strip() or None,
            status="received",
            attempt_count=0,
            created_at=msk_now(),
        )
        try:
            async with session.begin_nested():
                session.add(row)
                await session.flush()
            await session.commit()
            return row.id
        except IntegrityError:
            await session.rollback()
            existing = await session.scalar(
                select(TelegramPaymentInbox).where(TelegramPaymentInbox.dedup_key == dedup_key)
            )
            if existing is not None:
                return existing.id
            raise


async def recover_pending_telegram_payments(bot, *, session_maker=None, stale_seconds: int = 60) -> int:
    """Replay any persisted Telegram successful_payment events interrupted by process crash or DB outage."""
    from database import TelegramPaymentInbox, async_session_maker as default_maker
    from handlers import process_telegram_payment_inbox_item

    maker = session_maker or default_maker
    now = msk_now()
    stale_cutoff = now - timedelta(seconds=stale_seconds)

    async with maker() as session:
        pending_ids = (
            await session.scalars(
                select(TelegramPaymentInbox.id)
                .where(
                    or_(
                        TelegramPaymentInbox.status.in_(["received", "failed"]),
                        (
                            (TelegramPaymentInbox.status == "processing")
                            & or_(
                                TelegramPaymentInbox.claimed_at.is_(None),
                                TelegramPaymentInbox.claimed_at <= stale_cutoff,
                            )
                        ),
                    )
                )
                .order_by(TelegramPaymentInbox.id.asc())
                .limit(50)
            )
        ).all()

    processed = 0
    for inbox_id in pending_ids:
        try:
            if await process_telegram_payment_inbox_item(inbox_id, bot, session_maker=maker):
                processed += 1
        except Exception:
            log.exception("Failed recovering TelegramPaymentInbox item #%s", inbox_id)
    return processed


async def telegram_payment_inbox_worker(bot, *, interval_seconds: int = 30):
    """Background worker recovering interrupted Telegram payments and stale reconciliation claims."""
    from database import async_session_maker as default_maker

    while True:
        try:
            await recover_pending_telegram_payments(bot)
        except Exception:
            log.exception("telegram_payment_inbox_worker: failed recovering pending Telegram payments")
        try:
            async with default_maker() as session:
                healed = await recover_stale_reconciliation_claims(session, stale_seconds=120)
                if healed:
                    await session.commit()
                    log.info("Recovered %s stale reconciliation claim(s)", healed)
        except Exception:
            log.exception("telegram_payment_inbox_worker: failed healing stale reconciliation claims")
        await asyncio.sleep(interval_seconds)


def create_payment_durable_dispatcher(*, session_maker=None, persist_retries: int = 3, **kwargs):
    """Create an aiogram Dispatcher that durably persists successful_payment BEFORE advancing offset.

    All other updates (normal dialogues, callbacks, AI sessions) continue running concurrently
    as background tasks without any blocking.
    """
    from aiogram import Dispatcher, loggers
    from aiogram.utils.backoff import BackoffConfig
    from aiogram.dispatcher.dispatcher import DEFAULT_BACKOFF_CONFIG

    class PaymentDurableDispatcher(Dispatcher):
        async def _persist_payment_update_with_retry(self, update) -> None:
            msg = getattr(update, "message", None)
            sp = getattr(msg, "successful_payment", None) if msg is not None else None
            if sp is None:
                return
            last_exc: Exception | None = None
            attempts = max(1, int(persist_retries))
            for attempt in range(attempts):
                try:
                    await persist_telegram_payment_inbox(
                        invoice_payload=getattr(sp, "invoice_payload", "") or "",
                        currency=getattr(sp, "currency", "") or "",
                        total_amount=int(getattr(sp, "total_amount", 0) or 0),
                        telegram_payment_charge_id=getattr(sp, "telegram_payment_charge_id", None),
                        provider_payment_charge_id=getattr(sp, "provider_payment_charge_id", None),
                        user_id=getattr(getattr(msg, "from_user", None), "id", None),
                        chat_id=getattr(getattr(msg, "chat", None), "id", None),
                        update_id=getattr(update, "update_id", None),
                        session_maker=session_maker,
                    )
                    return
                except Exception as exc:
                    last_exc = exc
                    log.critical(
                        "TG_PAYMENT_INBOX_PERSIST_FAILED | attempt=%s/%s | update_id=%s | err=%s",
                        attempt + 1,
                        attempts,
                        getattr(update, "update_id", None),
                        exc,
                    )
                    if attempt + 1 < attempts:
                        await asyncio.sleep(0.2 * (attempt + 1))
            # Re-raise WITHOUT advancing get_updates.offset so Telegram redelivers on reconnect/restart!
            assert last_exc is not None
            raise last_exc

        async def _polling(
            self,
            bot,
            polling_timeout: int = 30,
            handle_as_tasks: bool = True,
            backoff_config: BackoffConfig = DEFAULT_BACKOFF_CONFIG,
            allowed_updates: list[str] | None = None,
            tasks_concurrency_limit: int | None = None,
            **poll_kwargs: Any,
        ) -> None:
            bot_user = None
            if hasattr(bot, "me") and callable(bot.me):
                try:
                    bot_user = await bot.me()
                    loggers.dispatcher.info(
                        "Run polling for bot @%s id=%d - %r",
                        bot_user.username,
                        bot.id,
                        bot_user.full_name,
                    )
                except Exception:
                    bot_user = None

            semaphore = asyncio.Semaphore(tasks_concurrency_limit) if (tasks_concurrency_limit and handle_as_tasks) else None
            try:
                async for update in self._listen_updates(
                    bot,
                    polling_timeout=polling_timeout,
                    backoff_config=backoff_config,
                    allowed_updates=allowed_updates,
                ):
                    # Synchronously persist successful_payment to durable DB inbox BEFORE advancing polling offset!
                    await self._persist_payment_update_with_retry(update)

                    handle_update = self._process_update(bot=bot, update=update, **poll_kwargs)
                    if handle_as_tasks:
                        if semaphore:
                            await semaphore.acquire()
                            task = asyncio.create_task(self._process_with_semaphore(handle_update, semaphore))
                        else:
                            task = asyncio.create_task(handle_update)
                        self._handle_update_tasks.add(task)
                        task.add_done_callback(self._handle_update_tasks.discard)
                    else:
                        await handle_update
            finally:
                if bot_user is not None:
                    loggers.dispatcher.info(
                        "Polling stopped for bot @%s id=%d - %r",
                        bot_user.username,
                        bot.id,
                        bot_user.full_name,
                    )

    return PaymentDurableDispatcher(**kwargs)
