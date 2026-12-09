"""Core payment integrity, official Prodamus HMAC/parsing, redaction, and reconciliation helpers."""
from __future__ import annotations

import hashlib
import hmac
import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError

from time_utils import msk_now

MSK = timezone(timedelta(hours=3))
TOKEN_EPSILON = 1e-6

_KEY_PATTERN = re.compile(r"^([^\[]+)((?:\[[^\]]*\])+)$")
_SEGMENT_PATTERN = re.compile(r"\[([^\]]*)\]")

_SENSITIVE_LOG_KEYS = frozenset({
    "customer_phone",
    "customer_email",
    "phone",
    "email",
    "user_phone",
    "user_email",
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

RECONCILIATION_ISSUE_LABELS: dict[str, str] = {
    "unmatched_review": "Не найден пользователь или тариф (Prodamus)",
    "ambiguous_subscriber_review": "Неоднозначный подписчик (общий ID подписки Prodamus)",
    "amount_mismatch_review": "Несовпадение суммы оплаты (Prodamus)",
    "currency_mismatch_review": "Неверная валюта оплаты (Prodamus)",
    "wrong_provider_review": "Оплата через неверный провайдер (Prodamus)",
    "late_success_review": "Поздняя оплата отменённого/истёкшего заказа (Prodamus)",
    "missing_identity_review": "Отсутствует стабильный идентификатор платежа",
    "duplicate_order_paid_review": "Повторная оплата уже оплаченного разового заказа",
    "demo_payment_ignored": "Демо-платёж Prodamus (доступ не выдан)",
    "refund_review": "Возврат платежа — требуется проверка доступа и реферальных начислений",
    "telegram_unmatched_review": "Не найден заказ Telegram Pay",
    "telegram_wrong_provider_review": "Оплата Telegram Pay для заказа другого провайдера",
    "telegram_mismatch_review": "Несовпадение суммы/валюты/пользователя (Telegram Pay)",
    "telegram_unauthorized_review": "Telegram successful_payment без pre_checkout авторизации",
    "telegram_token_mismatch_review": "Несовпадение параметров пополнения токенов (Telegram)",
    "telegram_legacy_sub_mismatch_review": "Несовпадение параметров legacy-оплаты подписки (Telegram)",
    "telegram_unknown_payload_review": "Неизвестный payload подтверждённой оплаты Telegram",
    "landing_unmatched_user": "Оплата с лендинга без сопоставленного пользователя",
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


def redact_payment_payload(data: Any) -> Any:
    """Return a log-safe copy of a payment payload with PII and secrets masked."""
    if isinstance(data, dict):
        redacted: dict[str, Any] = {}
        for key, value in data.items():
            key_low = str(key).lower()
            if key_low in _SENSITIVE_LOG_KEYS or any(
                frag in key_low for frag in ("secret", "token", "password", "phone", "email")
            ):
                redacted[key] = "[REDACTED]" if value not in (None, "") else ""
            else:
                redacted[key] = redact_payment_payload(value)
        return redacted
    if isinstance(data, list):
        return [redact_payment_payload(item) for item in data]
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
    attempt = to_int(payload.get("attempt") or subscription_data.get("current_attempt"))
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
    if action_type == "notification" and notification_code == "auto_payment":
        return "auto_payment_failed"
    if (action_type == "action" and action_code == "deactivation") or (
        action_type == "notification" and notification_code == "deactivation"
    ):
        return "subscription_deactivation"
    if (action_type == "notification" and notification_code == "activation") or (
        action_type == "action" and action_code == "activation"
    ):
        return "subscription_activation"
    if action_type == "action" and action_code == "finish":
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
    return "payment_failed"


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
    """Record refund idempotently, revoke active access if requested, and reverse referral rewards."""
    from database import (
        PaymentIntent,
        ProdamusPayment,
        Transaction,
        User,
        UserSubscription,
    )
    from referral_service import reverse_referral_reward_for_payment

    now = msk_now()
    refund_dedup_key = f"refund:{provider}:{payment_key}"
    rec_event, created = await record_reconciliation_event(
        session,
        provider=provider,
        issue_type="refund_review",
        event_dedup_key=refund_dedup_key,
        user_id=user_id,
        intent_token=intent_token,
        provider_payment_id=payment_key,
        prodamus_order_id=prodamus_order_id,
        merchant_order_num=merchant_order_num,
        amount=amount,
        currency=currency,
        details=reason,
        payload=payload,
    )

    if not created and rec_event and rec_event.status != "open":
        return {"already_processed": True, "reconciliation_id": rec_event.id}

    # Update ProdamusPayment status if matched
    if prodamus_order_id:
        pmt = await session.scalar(
            select(ProdamusPayment).where(ProdamusPayment.prodamus_order_id == prodamus_order_id)
        )
    else:
        pmt = await session.scalar(
            select(ProdamusPayment).where(ProdamusPayment.order_id == payment_key)
        )
    if pmt is None and merchant_order_num:
        pmt = await session.scalar(
            select(ProdamusPayment).where(ProdamusPayment.merchant_order_num == merchant_order_num)
        )
    if pmt is not None:
        if user_id is None:
            user_id = pmt.user_id
        pmt.status = "refunded"
        pmt.review_reason = reason
        pmt.processed_at = now

    # Update PaymentIntent if matched
    intent = None
    if intent_token:
        intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == intent_token))
    if intent is not None:
        if user_id is None:
            user_id = intent.user_id
        if intent.status == "paid":
            intent.status = "refunded"
        elif intent.status in ("pending", "authorized"):
            intent.status = "cancelled"

    # Update Transaction if matched
    tx = await session.scalar(
        select(Transaction).where(
            (Transaction.payment_key == payment_key)
            | (Transaction.provider_payment_charge_id == payment_key)
            | (Transaction.telegram_payment_charge_id == payment_key)
        )
    )
    if tx is None and intent is not None:
        tx = await session.scalar(
            select(Transaction).where(Transaction.payment_key == f"pi:{intent.token}")
        )
    if tx is not None:
        tx.status = "refunded"

    revoked_sub = False
    if revoke_access and user_id:
        user_sub = await session.scalar(
            select(UserSubscription).where(UserSubscription.user_id == user_id)
        )
        if user_sub is not None:
            user_sub.auto_renewal = False
            if user_sub.end_date and user_sub.end_date > now:
                user_sub.end_date = now
                revoked_sub = True
        user = await session.get(User, user_id)
        if user is not None and user.subscription_end and user.subscription_end > now:
            user.subscription_end = now

    # Reverse referral rewards tied to this payment (idempotent)
    candidate_ref_keys = [payment_key]
    if intent is not None:
        if intent.provider_payment_id:
            candidate_ref_keys.append(f"pi_{intent.token}_{intent.provider_payment_id}")
        candidate_ref_keys.append(f"pi_{intent.token}_{payment_key}")
        candidate_ref_keys.append(f"pi_{intent.token}_")
    referral_reversed = False
    for ref_key in dict.fromkeys(k for k in candidate_ref_keys if k):
        if await reverse_referral_reward_for_payment(session, payment_key=ref_key):
            referral_reversed = True

    if rec_event is not None:
        rec_event.user_id = user_id or rec_event.user_id
        rec_event.details = (
            f"{reason}; access_revoked={revoked_sub}; referral_reversed={referral_reversed}"
        )

    await session.flush()
    return {
        "already_processed": False,
        "reconciliation_id": rec_event.id if rec_event else None,
        "user_id": user_id,
        "access_revoked": revoked_sub,
        "referral_reversed": referral_reversed,
    }


async def resolve_reconciliation_event(
    session,
    *,
    event_id: int,
    admin_id: int,
    new_status: str,
    note: str = "",
) -> bool:
    from database import PaymentReconciliationEvent

    res = await session.execute(
        update(PaymentReconciliationEvent)
        .where(
            PaymentReconciliationEvent.id == event_id,
            PaymentReconciliationEvent.status == "open",
        )
        .values(
            status=new_status,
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
) -> tuple[bool, str]:
    """Idempotently recover a confirmed payment that was held for manual reconciliation."""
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

    # Atomic CAS lock on the reconciliation event to guarantee exactly-once recovery
    claim = await session.execute(
        update(PaymentReconciliationEvent)
        .where(
            PaymentReconciliationEvent.id == event_id,
            PaymentReconciliationEvent.status == "open",
        )
        .values(status="recovering")
    )
    if not claim.rowcount:
        return False, "Запись уже обработана или не найдена."

    event = await session.get(PaymentReconciliationEvent, event_id)
    if not event:
        return False, "Запись не найдена."

    if event.issue_type == "demo_payment_ignored":
        event.status = "open"
        await session.commit()
        return False, "Демо-платёж нельзя восстановить как боевую оплату."

    target_user_id = override_user_id or event.user_id
    target_plan_id = override_plan_id or event.plan_id
    now = msk_now()

    # Path 1: Recover via PaymentIntent (e.g. late_success_review / wrong_provider_review / unauthorized)
    if event.intent_token:
        intent = await session.scalar(
            select(PaymentIntent).where(PaymentIntent.token == event.intent_token)
        )
        if intent is not None:
            if intent.status == "paid" or intent.paid_at is not None:
                event.status = "resolved_duplicate"
                event.resolved_at = now
                event.resolved_by_admin_id = admin_id
                event.resolution_note = "Intent was already settled"
                await session.commit()
                return False, "Заказ уже был оплачен и активирован ранее."

            # Re-open cancelled/expired/pending intent strictly for this verified admin recovery
            await session.execute(
                update(PaymentIntent)
                .where(PaymentIntent.id == intent.id, PaymentIntent.paid_at.is_(None))
                .values(status="authorized", pre_checkout_approved_at=now)
            )
            await session.refresh(intent)
            charge_id = event.prodamus_order_id or event.provider_payment_id or f"rec_{event.id}"
            await settle_payment_intent(
                session,
                bot,
                intent,
                payment_charge_id=charge_id,
                prodamus_subscription_id=event.prodamus_subscription_id,
                prodamus_profile_id=event.prodamus_profile_id,
                notify_user=True,
                allow_recovery=True,
            )
            pmt_conditions = []
            if event.prodamus_order_id:
                pmt_conditions.append(ProdamusPayment.prodamus_order_id == event.prodamus_order_id)
            if event.provider_payment_id:
                pmt_conditions.append(ProdamusPayment.order_id == event.provider_payment_id)
            if pmt_conditions:
                from sqlalchemy import or_ as sa_or
                pmt = await session.scalar(select(ProdamusPayment).where(sa_or(*pmt_conditions)))
                if pmt is not None:
                    pmt.status = "completed"
                    pmt.resolved_at = now
                    pmt.resolved_by_admin_id = admin_id
            event.status = "resolved_recovered"
            event.resolved_at = now
            event.resolved_by_admin_id = admin_id
            event.resolution_note = f"Recovered intent {intent.token}"
            await session.commit()
            return True, f"Заказ {intent.token} успешно восстановлен и доступ выдан."

    # Path 2: Recover unmatched/mismatched subscription payment with explicit user_id + plan_id
    if not target_user_id or not target_plan_id:
        event.status = "open"
        await session.commit()
        return False, "Для восстановления нужны user_id и plan_id."

    user = await session.get(User, target_user_id)
    plan = await session.get(SubscriptionPlan, target_plan_id)
    if not user or not plan:
        event.status = "open"
        await session.commit()
        return False, "Пользователь или тариф не найден в БД."

    dedup_key = f"recovery:{event.id}:{event.provider_payment_id or event.prodamus_order_id or event.event_dedup_key}"
    amount_rub = float(event.amount if event.amount is not None else plan.price)
    amount_minor = int(round(amount_rub * 100))

    try:
        async with session.begin_nested():
            session.add(
                Transaction(
                    user_id=user.id,
                    amount=amount_minor,
                    currency=event.currency or "RUB",
                    provider=event.provider_payment_id or event.provider,
                    payment_source=f"recovery_{event.provider}",
                    payment_key=dedup_key,
                    provider_payment_charge_id=event.provider_payment_id,
                    status="success",
                )
            )
            await session.flush()
    except IntegrityError:
        event.status = "resolved_duplicate"
        event.resolved_at = now
        event.resolved_by_admin_id = admin_id
        event.resolution_note = "Recovery transaction already existed"
        await session.commit()
        return False, "Платёж уже был восстановлен ранее."

    try:
        user_sub = await session.scalar(
            select(UserSubscription)
            .where(UserSubscription.user_id == user.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    except Exception:
        user_sub = await session.scalar(
            select(UserSubscription)
            .where(UserSubscription.user_id == user.id)
            .execution_options(populate_existing=True)
        )

    end_date = _extend_subscription_end_date(
        user_sub.end_date if user_sub else None,
        now,
        plan.duration_value,
        plan.duration_unit,
    )
    provider_label = "Prodamus" if event.provider == "prodamus" else "TelegramPay"
    if user_sub is not None:
        user_sub.plan_id = plan.id
        user_sub.start_date = user_sub.start_date if (user_sub.end_date and user_sub.end_date > now) else now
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
    ref_notif = await grant_referral_payment_reward(
        session,
        bot,
        paying_user_id=user.id,
        amount=amount_rub,
        source_payment_key=dedup_key,
        send_notification=False,
    )
    event.user_id = user.id
    event.plan_id = plan.id
    event.status = "resolved_recovered"
    event.resolved_at = now
    event.resolved_by_admin_id = admin_id
    event.resolution_note = f"Manually recovered for user={user.id}, plan={plan.id}"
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
