"""
Prodamus webhook handler.
Works with payment notifications, recurring subscription events, failures,
cancellations, resumptions, refunds, and financial reconciliation.
"""
from __future__ import annotations

import hashlib
import html
import json
import logging
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qsl

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from aiohttp import web
from dateutil.relativedelta import relativedelta
from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError

from database import (
    DEFAULT_NOTIF_SUB_RENEWAL,
    PaymentIntent,
    ProdamusPayment,
    SubscriptionConfig,
    SubscriptionGrant,
    SubscriptionPlan,
    Transaction,
    TrialUsageHistory,
    User,
    UserSubscription,
    async_session_maker,
    get_all_admin_ids,
)
from payment_integrity import (
    PRODAMUS_ERROR_DESCRIPTIONS,
    build_prodamus_payment_key,
    canonical_payment_key,
    classify_prodamus_event,
    create_prodamus_signature as _create_prodamus_signature,
    extract_prodamus_identities,
    format_payment_intent_status,
    is_payment_refunded,
    parse_prodamus_bracket_form,
    parse_prodamus_datetime_msk_naive,
    process_payment_refund,
    record_reconciliation_event,
    record_subscription_grant,
    redact_payment_payload,
    to_float as _to_float,
    to_int as _to_int,
    verify_prodamus_signature as _verify_prodamus_signature,
)
from subscription_notifications import (
    get_notification_text,
    normalize_msk_naive,
    send_deduplicated_notification,
    send_html_with_fallback,
)
from time_utils import format_msk, msk_now

log = logging.getLogger("payments")
MSK = timezone(timedelta(hours=3))


def _format_user_ref(user: User | None, user_id: int) -> str:
    if not user:
        return f"[id=<code>{user_id}</code>]"
    user_ref = html.escape(user.first_name or "")
    if user.username:
        user_ref += f" (@{html.escape(user.username)})"
    user_ref += f" [id=<code>{user_id}</code>]"
    return user_ref


def create_prodamus_signature(data: dict, secret_key: str) -> str:
    return _create_prodamus_signature(data, secret_key)


def verify_prodamus_signature(data: dict, secret_key: str, received_signature: str) -> bool:
    return _verify_prodamus_signature(data, secret_key, received_signature)


def _parse_customer_extra(raw_value) -> dict:
    if isinstance(raw_value, dict):
        return raw_value
    if not raw_value:
        return {}
    if isinstance(raw_value, str):
        raw_value = raw_value.strip()
        if not raw_value:
            return {}
        try:
            parsed = json.loads(raw_value)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass
        extra = {}
        if ":" in raw_value and len(raw_value.split(":")) == 2 and raw_value.replace(":", "").isdigit():
            parts = raw_value.split(":")
            extra["user_id"] = parts[0].strip()
            extra["plan_id"] = parts[1].strip()
        for item in raw_value.split(";"):
            if "=" in item:
                key, value = item.split("=", 1)
                extra[key.strip()] = value.strip()
        return extra
    return {}


def _parse_order_context(order_ref: str | None) -> dict:
    if not order_ref:
        return {}
    raw = str(order_ref).strip()
    parts = raw.split("_")
    if len(parts) < 4 or parts[0] != "prod":
        return {}
    plan_id = _to_int(parts[1])
    user_id = _to_int(parts[2])
    if not plan_id or not user_id:
        return {}
    return {
        "local_plan_id": plan_id,
        "target_plan_id": plan_id,
        "bot_user_id": user_id,
    }


def _parse_datetime(raw_value: str | None) -> datetime | None:
    """Parse Prodamus timestamp and normalize to naive MSK datetime (matching msk_now() and DB columns)."""
    return parse_prodamus_datetime_msk_naive(raw_value)


def _build_payment_key(
    order_id: str | None,
    subscription_id: int | None,
    event_code: str,
    payload: dict | None = None,
    subscription_data: dict | None = None,
) -> str | None:
    """Backward-compatible wrapper around build_prodamus_payment_key."""
    merged_payload = dict(payload or {})
    if order_id and not merged_payload.get("order_id") and not merged_payload.get("order_num"):
        merged_payload["order_id"] = order_id
    sub_dict = dict(subscription_data or {})
    if subscription_id is not None and not sub_dict.get("id"):
        sub_dict["id"] = subscription_id
    extra = _parse_customer_extra(merged_payload.get("customer_extra"))
    identities = extract_prodamus_identities(merged_payload, extra, sub_dict)
    return build_prodamus_payment_key(identities, event_code, payload=merged_payload, subscription_data=sub_dict)


async def _send_admin_alert(bot, text: str) -> None:
    if bot is None:
        return
    for admin_id in await get_all_admin_ids():
        try:
            await bot.send_message(admin_id, text, parse_mode="HTML")
        except Exception:
            pass


async def _notify_client_payment_hold(bot, user_id: int | None, text: str) -> None:
    """Best-effort customer notification after DB commit so the client is never left without a response."""
    if bot is None or not user_id:
        return
    try:
        await bot.send_message(user_id, text, parse_mode="HTML")
    except Exception:
        pass


async def _resolve_context(
    session,
    payload: dict,
    customer_extra: dict,
    subscription_data: dict,
    identities: dict,
):
    """Resolve (plan, user_id, user_sub, intent, ambiguous_subscriber) without cross-subscriber collisions."""
    merchant_order_num = identities.get("merchant_order_num")
    intent_token = identities.get("intent_token")
    subscription_id = identities.get("subscription_id")
    profile_id = identities.get("profile_id")

    order_context = _parse_order_context(merchant_order_num)
    combined_extra = {**order_context, **customer_extra}

    plan = None
    user_id = _to_int(combined_extra.get("bot_user_id") or combined_extra.get("user_id"))
    local_plan_id = _to_int(combined_extra.get("local_plan_id") or combined_extra.get("plan_id"))
    target_plan_id = _to_int(combined_extra.get("target_plan_id"))

    intent = None
    if intent_token:
        intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == intent_token))
        if intent is not None:
            if not user_id:
                user_id = intent.user_id
            if not local_plan_id:
                local_plan_id = intent.plan_id

    user_sub = None
    ambiguous_subscriber = False

    if user_id:
        user_sub = await session.scalar(
            select(UserSubscription).where(UserSubscription.user_id == user_id)
        )
    elif profile_id:
        if subscription_id:
            matches = (
                await session.scalars(
                    select(UserSubscription).where(
                        UserSubscription.prodamus_profile_id == profile_id,
                        UserSubscription.prodamus_subscription_id == subscription_id,
                    )
                )
            ).all()
        else:
            matches = []
        if not matches:
            matches = (
                await session.scalars(
                    select(UserSubscription).where(UserSubscription.prodamus_profile_id == profile_id)
                )
            ).all()
        if len(matches) == 1:
            user_sub = matches[0]
            user_id = user_sub.user_id
        elif len(matches) > 1:
            ambiguous_subscriber = True
    elif subscription_id:
        # subscription.id is shared across all subscribers of a Prodamus subscription tariff.
        # Only resolve directly when there is unambiguously a single matching subscriber.
        matches = (
            await session.scalars(
                select(UserSubscription).where(UserSubscription.prodamus_subscription_id == subscription_id)
            )
        ).all()
        if len(matches) == 1:
            user_sub = matches[0]
            user_id = user_sub.user_id
        elif len(matches) > 1:
            ambiguous_subscriber = True

    is_recurring_renewal = bool(
        identities.get("is_recurring_renewal")
        or (subscription_id and (identities.get("payment_num") or 0) > 1)
    )

    if is_recurring_renewal:
        # On recurring renewals, resolve the target paid plan (NEVER reuse initial trial terms!).
        if intent is not None and intent.target_plan_id_snapshot:
            plan = await session.get(SubscriptionPlan, intent.target_plan_id_snapshot)
        if not plan and target_plan_id:
            plan = await session.get(SubscriptionPlan, target_plan_id)
        if not plan and local_plan_id:
            plan = await session.get(SubscriptionPlan, local_plan_id)
        if not plan and user_sub and user_sub.plan_id:
            plan = await session.get(SubscriptionPlan, user_sub.plan_id)
        if not plan and subscription_id:
            plan = await session.scalar(
                select(SubscriptionPlan)
                .where(SubscriptionPlan.prodamus_subscription_id == subscription_id)
                .order_by(SubscriptionPlan.is_trial.asc(), SubscriptionPlan.id.asc())
            )
        # Upgrade off trial plan if customer_extra/intent still pointed to the initial trial plan
        if plan is not None and plan.is_trial:
            upgraded_plan = None
            if intent is not None and intent.target_plan_id_snapshot and intent.target_plan_id_snapshot != plan.id:
                upgraded_plan = await session.get(SubscriptionPlan, intent.target_plan_id_snapshot)
            if upgraded_plan is None and target_plan_id and target_plan_id != plan.id:
                upgraded_plan = await session.get(SubscriptionPlan, target_plan_id)
            if upgraded_plan is None and plan.upgrades_to_plan_id:
                upgraded_plan = await session.get(SubscriptionPlan, plan.upgrades_to_plan_id)
            if upgraded_plan is None and subscription_id:
                upgraded_plan = await session.scalar(
                    select(SubscriptionPlan).where(
                        SubscriptionPlan.prodamus_subscription_id == subscription_id,
                        SubscriptionPlan.is_trial == False,
                    )
                )
            if upgraded_plan is not None:
                plan = upgraded_plan
    else:
        if local_plan_id:
            plan = await session.get(SubscriptionPlan, local_plan_id)
        if not plan and target_plan_id:
            plan = await session.get(SubscriptionPlan, target_plan_id)
        if not plan and user_sub and user_sub.plan_id:
            plan = await session.get(SubscriptionPlan, user_sub.plan_id)
        if not plan and subscription_id:
            plan = await session.scalar(
                select(SubscriptionPlan).where(SubscriptionPlan.prodamus_subscription_id == subscription_id)
            )

    return plan, user_id, user_sub, intent, ambiguous_subscriber


async def _resolve_plan_and_user(session, payload: dict, customer_extra: dict, subscription_data: dict):
    """Backward-compatible wrapper returning (plan, user_id, user_sub, subscription_id)."""
    identities = extract_prodamus_identities(payload, customer_extra, subscription_data)
    plan, user_id, user_sub, _intent, _ambiguous = await _resolve_context(
        session, payload, customer_extra, subscription_data, identities
    )
    return plan, user_id, user_sub, identities.get("subscription_id")


async def _find_existing_prodamus_payment(
    session,
    *,
    prodamus_order_id: str | None,
    payment_key: str | None,
    merchant_order_num: str | None = None,
    include_merchant_pending: bool = False,
) -> ProdamusPayment | None:
    if prodamus_order_id:
        existing = await session.scalar(
            select(ProdamusPayment).where(
                or_(
                    ProdamusPayment.prodamus_order_id == prodamus_order_id,
                    ProdamusPayment.order_id == prodamus_order_id,
                )
            )
        )
        if existing is not None:
            return existing
    if payment_key:
        existing = await session.scalar(
            select(ProdamusPayment).where(ProdamusPayment.order_id == payment_key)
        )
        if existing is not None:
            return existing
    if include_merchant_pending and merchant_order_num:
        existing = await session.scalar(
            select(ProdamusPayment).where(
                ProdamusPayment.merchant_order_num == merchant_order_num,
                ProdamusPayment.status == "pending",
            )
        )
        if existing is not None:
            return existing
        existing = await session.scalar(
            select(ProdamusPayment).where(
                ProdamusPayment.order_id == merchant_order_num,
                ProdamusPayment.status == "pending",
            )
        )
        if existing is not None:
            return existing
    return None


async def _upsert_prodamus_payment_review(
    session,
    *,
    user_id: int,
    plan_id: int,
    amount: float,
    payment_key: str,
    prodamus_order_id: str | None,
    merchant_order_num: str | None,
    subscription_id: int | None,
    profile_id: int | None,
    currency: str | None,
    is_demo: bool,
    attempt: int | None,
    payment_num: int | None,
    error_code: str | None,
    event_code: str,
    status: str,
    review_reason: str,
    payload: dict,
    now: datetime,
) -> ProdamusPayment:
    redacted_json = json.dumps(redact_payment_payload(payload), ensure_ascii=False)
    payment = await _find_existing_prodamus_payment(
        session,
        prodamus_order_id=prodamus_order_id,
        payment_key=payment_key,
        merchant_order_num=merchant_order_num,
        include_merchant_pending=True,
    )
    if payment is not None:
        if payment.status != "completed":
            payment.status = status
        payment.amount = amount
        payment.plan_id = plan_id
        payment.user_id = user_id
        payment.prodamus_order_id = prodamus_order_id or payment.prodamus_order_id
        payment.merchant_order_num = merchant_order_num or payment.merchant_order_num
        payment.prodamus_subscription_id = subscription_id or payment.prodamus_subscription_id
        payment.prodamus_profile_id = profile_id or payment.prodamus_profile_id
        payment.currency = currency or payment.currency or "RUB"
        payment.is_demo = bool(is_demo)
        payment.attempt = attempt
        payment.payment_num = payment_num
        payment.error_code = error_code
        payment.review_reason = review_reason
        payment.event_type = event_code
        payment.raw_payload = redacted_json
        payment.processed_at = now
        return payment

    payment = ProdamusPayment(
        user_id=user_id,
        plan_id=plan_id,
        amount=amount,
        order_id=payment_key,
        prodamus_order_id=prodamus_order_id,
        merchant_order_num=merchant_order_num,
        prodamus_subscription_id=subscription_id,
        prodamus_profile_id=profile_id,
        currency=currency or "RUB",
        is_demo=bool(is_demo),
        attempt=attempt,
        payment_num=payment_num,
        error_code=error_code,
        review_reason=review_reason,
        event_type=event_code,
        raw_payload=redacted_json,
        status=status,
        processed_at=now,
    )
    try:
        async with session.begin_nested():
            session.add(payment)
            await session.flush()
    except IntegrityError:
        existing = await _find_existing_prodamus_payment(
            session,
            prodamus_order_id=prodamus_order_id,
            payment_key=payment_key,
        )
        if existing is not None:
            return existing
        raise
    return payment


async def _handle_reminder(bot, session, plan: SubscriptionPlan | None, user_id: int | None, subscription_data: dict):
    if not plan or not user_id or bot is None:
        return

    next_payment_at = _parse_datetime(
        subscription_data.get("date_next_payment")
        or subscription_data.get("next_payment_date")
    )
    amount = _to_float(
        subscription_data.get("cost")
        or subscription_data.get("sum")
        or subscription_data.get("amount")
    ) or plan.price
    date_str = format_msk(next_payment_at) if next_payment_at else "в ближайшее время"

    reminder_text = await get_notification_text(
        session,
        "notif_sub_renewal",
        DEFAULT_NOTIF_SUB_RENEWAL,
        date=date_str,
        plan_name=html.escape(plan.name or ""),
        price=f"{amount:.2f}",
    )
    dedup_marker = next_payment_at.strftime("%Y%m%d%H%M") if next_payment_at else msk_now().strftime("%Y%m%d")
    sub_id = _to_int(subscription_data.get("id")) or 0
    dedup_key = f"prodamus_renewal_reminder:{sub_id}:{dedup_marker}"
    await send_deduplicated_notification(
        bot,
        user_id,
        reminder_text,
        dedup_key,
        msk_now(),
        window=None,
        source="prodamus_subscription_reminder",
        check_allowed=True,
        session_maker=async_session_maker,
        logger_obj=log,
    )


async def _handle_auto_payment_failed(
    bot,
    session,
    config: SubscriptionConfig | None,
    plan: SubscriptionPlan | None,
    user_id: int | None,
    user_sub: UserSubscription | None,
    payload: dict,
    subscription_data: dict,
    identities: dict,
    event_code: str,
) -> None:
    now = msk_now()
    error_code = identities.get("error_code") or "system_error"
    error_text = identities.get("error_text") or ""
    last_attempt = identities.get("last_attempt") == "yes"
    attempt = identities.get("attempt")
    subscription_id = identities.get("subscription_id")
    profile_id = identities.get("profile_id")
    prodamus_order_id = identities.get("prodamus_order_id")
    merchant_order_num = identities.get("merchant_order_num")

    if user_sub is not None:
        charge_attempt = identities.get("charge_attempt")
        if charge_attempt is not None:
            user_sub.payment_attempt_count = max(user_sub.payment_attempt_count or 0, charge_attempt)
        else:
            user_sub.payment_attempt_count = (user_sub.payment_attempt_count or 0) + 1
        user_sub.last_payment_attempt = now
        if profile_id and not user_sub.prodamus_profile_id:
            user_sub.prodamus_profile_id = profile_id
        if last_attempt:
            user_sub.auto_renewal = False

    payment_key = build_prodamus_payment_key(
        identities,
        f"fail_{error_code}",
        payload=payload,
        subscription_data=subscription_data,
    )
    if user_id and plan and payment_key:
        amount = _to_float(payload.get("sum") or subscription_data.get("cost")) or plan.price
        await _upsert_prodamus_payment_review(
            session,
            user_id=user_id,
            plan_id=plan.id,
            amount=amount,
            payment_key=payment_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            subscription_id=subscription_id,
            profile_id=profile_id,
            currency=identities.get("currency") or "RUB",
            is_demo=bool(identities.get("is_demo_mode")),
            attempt=attempt,
            payment_num=identities.get("payment_num"),
            error_code=error_code,
            event_code=event_code,
            status="failed",
            review_reason=f"auto_payment_failed:{error_code}:last={last_attempt}",
            payload=payload,
            now=now,
        )

    user = await session.get(User, user_id) if user_id else None
    await session.commit()

    log.warning(
        "PRODAMUS_AUTO_PAYMENT_FAILED | user_id=%s | sub_id=%s | profile_id=%s | error_code=%s | last_attempt=%s | attempt=%s",
        user_id,
        subscription_id,
        profile_id,
        error_code,
        last_attempt,
        attempt,
    )

    if bot is None:
        return

    if user_id:
        guidance = PRODAMUS_ERROR_DESCRIPTIONS.get(
            error_code,
            "Не удалось выполнить автоматическое продление доступа. Проверь карту или оформи продление вручную.",
        )
        title = (
            "❌ <b>Автопродление остановлено после последней попытки списания</b>"
            if last_attempt
            else "⚠️ <b>Не удалось выполнить автосписание по подписке</b>"
        )
        user_msg = f"{title}\n\n{guidance}"
        if last_attempt:
            user_msg += "\n\nЧтобы сохранить доступ без перерыва, оформи продление вручную в меню подписки."
        kb_markup = InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="💳 Продлить доступ к программе", callback_data="show_subscription_info_from_chat")]
            ]
        )
        cycle_marker = (
            str(prodamus_order_id).strip()
            if prodamus_order_id
            else (
                str(
                    subscription_data.get("payment_date")
                    or subscription_data.get("date_last_payment")
                    or payload.get("date")
                    or ""
                ).strip()
                or now.strftime("%Y%m%d")
            )
        )
        charge_attempt_num = identities.get("charge_attempt") or 0
        dedup_key = f"prodamus_fail:{subscription_id or 0}:{profile_id or 0}:{cycle_marker}:{charge_attempt_num}:{error_code}:{int(last_attempt)}"
        await send_deduplicated_notification(
            bot,
            user_id,
            user_msg,
            dedup_key,
            now,
            reply_markup=kb_markup,
            window=None,
            source="prodamus_auto_payment_failed",
            check_allowed=True,
            session_maker=async_session_maker,
            logger_obj=log,
        )

    if config and config.notifications_enabled:
        user_ref = _format_user_ref(user, user_id) if user_id else "не определён"
        admin_text = (
            f"⚠️ <b>Неудачное автосписание Prodamus</b>\n\n"
            f"Пользователь: {user_ref}\n"
            f"Тариф: {html.escape(plan.name) if plan else 'не определён'}\n"
            f"Код ошибки: <code>{html.escape(error_code)}</code>\n"
            f"Последняя попытка: <b>{'да (автопродление выключено)' if last_attempt else 'нет'}</b>"
        )
        if error_text:
            admin_text += f"\nОписание: {html.escape(error_text[:200])}"
        await _send_admin_alert(bot, admin_text)


async def _process_successful_payment(
    bot,
    session,
    payload: dict,
    config: SubscriptionConfig | None,
    plan: SubscriptionPlan | None,
    user_id: int | None,
    customer_extra: dict,
    subscription_data: dict,
    subscription_id: int | None,
    *,
    identities: dict | None = None,
    intent: PaymentIntent | None = None,
    ambiguous_subscriber: bool = False,
):
    now = msk_now()
    if identities is None:
        identities = extract_prodamus_identities(payload, customer_extra, subscription_data)
    if subscription_id is None:
        subscription_id = identities.get("subscription_id")

    prodamus_order_id = identities.get("prodamus_order_id")
    merchant_order_num = identities.get("merchant_order_num")
    intent_token = identities.get("intent_token")
    profile_id = identities.get("profile_id")
    is_recurring_renewal = bool(identities.get("is_recurring_renewal"))
    is_demo_mode = bool(identities.get("is_demo_mode"))
    currency = identities.get("currency")
    attempt = identities.get("attempt")
    payment_num = identities.get("payment_num")

    event_code = (
        identities.get("action_code")
        or identities.get("notification_code")
        or identities.get("payment_status")
        or "payment"
    )
    raw_sum = _to_float(payload.get("sum") or payload.get("payment_amount") or payload.get("products_total"))

    # 1. Demo mode protection: never grant real paid access for demo_mode=1 test payments
    if is_demo_mode:
        dedup_hash = prodamus_order_id or merchant_order_num or hashlib.sha256(
            json.dumps(redact_payment_payload(payload), sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()[:24]
        rec_event, _ = await record_reconciliation_event(
            session,
            provider="prodamus",
            issue_type="demo_payment_ignored",
            event_dedup_key=f"prodamus:demo:{dedup_hash}",
            user_id=user_id,
            plan_id=plan.id if plan else None,
            intent_token=intent_token,
            provider_payment_id=prodamus_order_id or merchant_order_num,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            prodamus_subscription_id=subscription_id,
            prodamus_profile_id=profile_id,
            amount=raw_sum,
            currency=currency or "RUB",
            details="Webhook marked demo_mode=1; paid access intentionally not granted",
            payload=payload,
        )
        await session.commit()
        log.warning(
            "PRODAMUS_DEMO_PAYMENT_IGNORED | rec_id=%s | order_id=%s | order_num=%s | user_id=%s",
            rec_event.id if rec_event else None,
            prodamus_order_id,
            merchant_order_num,
            user_id,
        )
        await _send_admin_alert(
            bot,
            f"🧪 <b>Тестовый (демо) платёж Prodamus проигнорирован</b>\n\n"
            f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
            f"• Номер платежа Prodamus: <code>{html.escape(str(prodamus_order_id or '-'))}</code>\n"
            f"• Заказ: <code>{html.escape(str(merchant_order_num or '-'))}</code>\n"
            f"• Сумма: <b>{raw_sum if raw_sum is not None else '-'} {html.escape(currency or 'RUB')}</b>\n\n"
            f"Передан признак тестового режима (<code>demo_mode=1</code>) — реальные деньги не списывались, доступ не выдавался.",
        )
        return

    # 2. Stable provider payment identity check
    payment_key = build_prodamus_payment_key(
        identities,
        event_code,
        payload=payload,
        subscription_data=subscription_data,
    )
    if not payment_key:
        redacted = redact_payment_payload(payload)
        payload_hash = hashlib.sha256(
            json.dumps(redacted, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()[:24]
        rec_event, _ = await record_reconciliation_event(
            session,
            provider="prodamus",
            issue_type="missing_identity_review",
            event_dedup_key=f"prodamus:missing_identity:{payload_hash}",
            user_id=user_id,
            plan_id=plan.id if plan else None,
            intent_token=intent_token,
            prodamus_subscription_id=subscription_id,
            prodamus_profile_id=profile_id,
            amount=raw_sum,
            currency=currency or "RUB",
            details="Провайдер Prodamus не передал номер платежа — автоматическая выдача доступа остановлена.",
            payload=payload,
        )
        await session.commit()
        log.critical(
            "PRODAMUS_PAYMENT_KEY_ERROR: Payload lacks stable provider payment identity (rec_id=%s): %s",
            rec_event.id if rec_event else None,
            redacted,
        )
        await _send_admin_alert(
            bot,
            f"⚠️ <b>Сверка Prodamus: не получен номер платежа</b>\n\n"
            f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
            f"• Сумма: <b>{raw_sum if raw_sum is not None else '-'} {html.escape(currency or 'RUB')}</b>\n\n"
            f"Платёж сохранён в раздел «Подписки и оплата → Сверка платежей», доступ автоматически не выдавался.",
        )
        await _notify_client_payment_hold(
            bot,
            user_id,
            "⚠️ Мы получили уведомление о твоей оплате, но не смогли завершить активацию автоматически. "
            "Информация уже передана администратору — доступ проверят и подключат вручную.",
        )
        return

    # 3. Fast idempotency & refund-tombstone checks for THIS specific transaction
    if intent is None and intent_token:
        intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == intent_token))

    is_initial_intent_candidate = bool(
        intent is not None
        and not is_recurring_renewal
        and not (subscription_id and (payment_num or 0) > 1)
    )

    existing_completed = await _find_existing_prodamus_payment(
        session,
        prodamus_order_id=prodamus_order_id,
        payment_key=payment_key,
        include_merchant_pending=False,
    )
    if existing_completed is not None and existing_completed.status == "completed":
        return

    if (
        (existing_completed is not None and existing_completed.status == "refunded")
        or await is_payment_refunded(
            session,
            provider="prodamus",
            payment_key=payment_key,
            prodamus_order_id=prodamus_order_id,
            intent_token=intent.token if intent else intent_token,
            is_initial_intent=is_initial_intent_candidate,
        )
    ):
        rec_event, _ = await record_reconciliation_event(
            session,
            provider="prodamus",
            issue_type="late_success_after_refund_review",
            event_dedup_key=f"prodamus:late_after_refund:{prodamus_order_id or payment_key}",
            user_id=user_id or (intent.user_id if intent else None),
            plan_id=plan.id if plan else (intent.plan_id if intent else None),
            intent_token=intent.token if (intent and is_initial_intent_candidate) else None,
            provider_payment_id=prodamus_order_id or payment_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            prodamus_subscription_id=subscription_id,
            prodamus_profile_id=profile_id,
            amount=raw_sum,
            currency=currency or "RUB",
            details=(
                f"Запоздалый success-вебхук ({event_code}) по ранее возвращённому платежу "
                f"{prodamus_order_id or payment_key}. Повторная активация заблокирована."
            ),
            payload=payload,
        )
        await session.commit()
        log.warning(
            "PRODAMUS_LATE_SUCCESS_AFTER_REFUND_BLOCKED | rec_id=%s | order_id=%s | key=%s | user_id=%s",
            rec_event.id if rec_event else None,
            prodamus_order_id,
            payment_key,
            user_id,
        )
        await _send_admin_alert(
            bot,
            f"🚫 <b>Сверка Prodamus: повторное уведомление по возвращённому платежу</b>\n\n"
            f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
            f"• Номер платежа Prodamus: <code>{html.escape(str(prodamus_order_id or payment_key))}</code>\n"
            f"• Клиент ID: <code>{user_id or 'не определён'}</code>\n"
            f"• Сумма: <b>{raw_sum if raw_sum is not None else '-'} {html.escape(currency or 'RUB')}</b>\n\n"
            f"По этому платежу ранее был зафиксирован возврат, поэтому доступ повторно не выдавался.",
        )
        await _notify_client_payment_hold(
            bot,
            user_id or (intent.user_id if intent else None),
            "ℹ️ По этому платежу ранее был оформлен возврат, поэтому автоматическая активация доступа не выполнена. "
            "Если ты оплачивал(а) подписку заново, напиши администратору — мы всё проверим.",
        )
        return

    # 4. Ambiguous subscriber protection (shared subscription.id without profile_id/user_id)
    if ambiguous_subscriber:
        rec_event, _ = await record_reconciliation_event(
            session,
            provider="prodamus",
            issue_type="ambiguous_subscriber_review",
            event_dedup_key=f"prodamus:ambiguous:{payment_key}",
            plan_id=plan.id if plan else None,
            intent_token=intent_token,
            provider_payment_id=payment_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            prodamus_subscription_id=subscription_id,
            prodamus_profile_id=profile_id,
            amount=raw_sum,
            currency=currency or "RUB",
            details=f"Найдено несколько клиентов с общим кодом подписки Prodamus #{subscription_id} без уникального профиля.",
            payload=payload,
        )
        await session.commit()
        log.error(
            "PRODAMUS_AMBIGUOUS_SUBSCRIBER | rec_id=%s | sub_id=%s | profile_id=%s | key=%s",
            rec_event.id if rec_event else None,
            subscription_id,
            profile_id,
            payment_key,
        )
        await _send_admin_alert(
            bot,
            f"⚠️ <b>Сверка Prodamus: не удалось однозначно определить клиента</b>\n\n"
            f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
            f"• Код подписки Prodamus: <code>{subscription_id}</code>\n"
            f"• Номер платежа: <code>{html.escape(payment_key)}</code>\n"
            f"• Сумма: <b>{raw_sum if raw_sum is not None else '-'} {html.escape(currency or 'RUB')}</b>\n\n"
            f"У нескольких клиентов один и тот же код подписки Prodamus. Проверьте оплату в кабинете Prodamus и откройте «Подписки и оплата → Сверка платежей».",
        )
        return

    # 5. Unmatched user or plan -> ALWAYS persist reconciliation record (never silently drop paid money!)
    if not plan or not user_id:
        rec_event, _ = await record_reconciliation_event(
            session,
            provider="prodamus",
            issue_type="unmatched_review",
            event_dedup_key=f"prodamus:unmatched:{payment_key}",
            user_id=user_id,
            plan_id=plan.id if plan else None,
            intent_token=intent_token,
            provider_payment_id=payment_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            prodamus_subscription_id=subscription_id,
            prodamus_profile_id=profile_id,
            amount=raw_sum,
            currency=currency or "RUB",
            details=f"Не удалось автоматически определить клиента (ID={user_id or '—'}) или тариф (ID={plan.id if plan else '—'}).",
            payload=payload,
        )
        await session.commit()
        log.warning(
            "PRODAMUS_UNMATCHED_PAYMENT | rec_id=%s | key=%s | order_id=%s | order_num=%s | payload=%s",
            rec_event.id if rec_event else None,
            payment_key,
            prodamus_order_id,
            merchant_order_num,
            redact_payment_payload(payload),
        )
        await _send_admin_alert(
            bot,
            f"⚠️ <b>Сверка Prodamus: оплата без найденного клиента или тарифа</b>\n\n"
            f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
            f"• Номер платежа Prodamus: <code>{html.escape(str(prodamus_order_id or '-'))}</code>\n"
            f"• Заказ: <code>{html.escape(str(merchant_order_num or '-'))}</code>\n"
            f"• Сумма: <b>{raw_sum if raw_sum is not None else '-'} {html.escape(currency or 'RUB')}</b>\n"
            f"• Клиент ID: <code>{user_id or 'не определён'}</code>\n"
            f"• Тариф ID: <code>{plan.id if plan else 'не определён'}</code>\n\n"
            f"Платёж сохранён в раздел «Подписки и оплата → Сверка платежей», доступ автоматически не выдавался.",
        )
        await _notify_client_payment_hold(
            bot,
            user_id,
            "⚠️ Мы получили твою оплату, но не смогли автоматически определить тариф. "
            "Информация уже передана администратору — доступ проверят и подключат вручную.",
        )
        return

    amount = raw_sum if raw_sum is not None else plan.price

    # 6. Currency validation (when provider sends currency, only RUB is accepted for RUB plans)
    if currency and currency != "RUB":
        await _upsert_prodamus_payment_review(
            session,
            user_id=user_id,
            plan_id=plan.id,
            amount=amount,
            payment_key=payment_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            subscription_id=subscription_id,
            profile_id=profile_id,
            currency=currency,
            is_demo=False,
            attempt=attempt,
            payment_num=payment_num,
            error_code=None,
            event_code=event_code,
            status="currency_mismatch_review",
            review_reason=f"Ожидалась валюта RUB, получена {currency}",
            payload=payload,
            now=now,
        )
        rec_event, _ = await record_reconciliation_event(
            session,
            provider="prodamus",
            issue_type="currency_mismatch_review",
            event_dedup_key=f"prodamus:currency_mismatch:{payment_key}",
            user_id=user_id,
            plan_id=plan.id,
            intent_token=intent_token,
            provider_payment_id=payment_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            prodamus_subscription_id=subscription_id,
            prodamus_profile_id=profile_id,
            amount=amount,
            currency=currency,
            details=f"Ожидалась валюта RUB, получена {currency}",
            payload=payload,
        )
        await session.commit()
        log.error(
            "PRODAMUS_CURRENCY_MISMATCH | rec_id=%s | key=%s | currency=%s | expected=RUB",
            rec_event.id if rec_event else None,
            payment_key,
            currency,
        )
        await _send_admin_alert(
            bot,
            f"⚠️ <b>Сверка Prodamus: оплата пришла в другой валюте</b>\n\n"
            f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
            f"• Номер платежа: <code>{html.escape(payment_key)}</code>\n"
            f"• Клиент ID: <code>{user_id}</code>\n"
            f"• Ожидалось: <b>RUB</b>, получено: <b>{amount:.2f} {html.escape(currency)}</b>\n\n"
            f"Доступ автоматически не выдавался. Проверьте платёж в разделе «Подписки и оплата → Сверка платежей».",
        )
        await _notify_client_payment_hold(
            bot,
            user_id,
            "⚠️ Мы получили твою оплату, но валюта платежа отличается от валюты тарифа. "
            "Информация уже передана администратору — мы проверим оплату и поможем подключить доступ.",
        )
        return

    # 7. PaymentIntent-backed initial payment path
    if intent is None and intent_token:
        intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == intent_token))

    should_use_intent_path = intent is not None
    if intent is not None and (intent.status == "paid" or intent.paid_at is not None):
        # Determine whether this is:
        # (a) Duplicate retry of the initial payment -> idempotent no-op
        # (b) Distinct recurring renewal sharing the original order_num -> fall through to recurring path!
        # (c) Second distinct Prodamus transaction paying an already-paid one-time order -> anomaly review!
        same_as_initial = bool(
            (intent.provider_payment_id and payment_key == intent.provider_payment_id)
            or (prodamus_order_id and intent.provider_payment_id and prodamus_order_id == intent.provider_payment_id)
            or (merchant_order_num and payment_key == merchant_order_num and not prodamus_order_id)
        )
        if same_as_initial:
            return
        if is_recurring_renewal or (subscription_id and (payment_num or 0) > 1):
            # Legitimate recurring renewal for an already-settled initial intent:
            # process as recurring subscription renewal using its own transaction payment_key!
            should_use_intent_path = False
        else:
            rec_event, _ = await record_reconciliation_event(
                session,
                provider="prodamus",
                issue_type="duplicate_order_paid_review",
                event_dedup_key=f"prodamus:dup_order_paid:{payment_key}",
                user_id=intent.user_id,
                plan_id=intent.plan_id,
                intent_token=intent.token,
                provider_payment_id=payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num,
                prodamus_subscription_id=subscription_id,
                prodamus_profile_id=profile_id,
                amount=amount,
                currency=currency or "RUB",
                details=f"New Prodamus transaction {payment_key} arrived for already-paid non-recurring intent {intent.token} (original={intent.provider_payment_id})",
                payload=payload,
            )
            await session.commit()
            await _send_admin_alert(
                bot,
                f"⚠️ <b>Сверка Prodamus: повторная оплата уже оплаченного заказа</b>\n\n"
                f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
                f"• Заказ: <code>{intent.token}</code>\n"
                f"• Новый платёж Prodamus: <code>{html.escape(payment_key)}</code>\n"
                f"• Сумма: <b>{amount:.2f} руб.</b>\n\n"
                f"Этот заказ уже был оплачен ранее (<code>{html.escape(str(intent.provider_payment_id or '-'))}</code>). "
                f"Откройте «Подписки и оплата → Сверка платежей», чтобы проверить оплату и при необходимости оформить возврат.",
            )
            await _notify_client_payment_hold(
                bot,
                intent.user_id,
                "⚠️ Похоже, прошла повторная оплата по уже оплаченному заказу. "
                "Мы уже передали данные администратору — всё проверим и поможем с возвратом лишнего списания.",
            )
            return

    if should_use_intent_path and intent is not None:
        from handlers import settle_payment_intent

        async def _record_duplicate_order_paid(settled_intent: PaymentIntent):
            await _upsert_prodamus_payment_review(
                session,
                user_id=settled_intent.user_id,
                plan_id=settled_intent.plan_id,
                amount=amount,
                payment_key=payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num or f"pi_{settled_intent.token}",
                subscription_id=subscription_id,
                profile_id=profile_id,
                currency=currency or "RUB",
                is_demo=False,
                attempt=attempt,
                payment_num=payment_num,
                error_code=None,
                event_code=event_code,
                status="duplicate_order_paid_review",
                review_reason=(
                    f"Поступил повторный платёж Prodamus {payment_key} для уже оплаченного заказа "
                    f"{settled_intent.token} (исходный платёж: {settled_intent.provider_payment_id})"
                ),
                payload=payload,
                now=now,
            )
            rec_ev, _ = await record_reconciliation_event(
                session,
                provider="prodamus",
                issue_type="duplicate_order_paid_review",
                event_dedup_key=f"prodamus:dup_order_paid:{payment_key}",
                user_id=settled_intent.user_id,
                plan_id=settled_intent.plan_id,
                intent_token=settled_intent.token,
                provider_payment_id=payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num or f"pi_{settled_intent.token}",
                prodamus_subscription_id=subscription_id,
                prodamus_profile_id=profile_id,
                amount=amount,
                currency=currency or "RUB",
                details=(
                    f"Поступил повторный платёж Prodamus {payment_key} для уже оплаченного заказа "
                    f"{settled_intent.token} (исходный платёж: {settled_intent.provider_payment_id})"
                ),
                payload=payload,
            )
            await session.commit()
            await _send_admin_alert(
                bot,
                f"⚠️ <b>Сверка Prodamus: повторная оплата уже оплаченного заказа</b>\n\n"
                f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                f"• Заказ: <code>{settled_intent.token}</code>\n"
                f"• Новый платёж Prodamus: <code>{html.escape(payment_key)}</code>\n"
                f"• Сумма: <b>{amount:.2f} руб.</b>\n\n"
                f"Этот заказ уже был оплачен ранее (<code>{html.escape(str(settled_intent.provider_payment_id or '-'))}</code>). "
                f"Откройте «Подписки и оплата → Сверка платежей», чтобы проверить оплату и при необходимости оформить возврат.",
            )
            await _notify_client_payment_hold(
                bot,
                settled_intent.user_id,
                "⚠️ Похоже, прошла повторная оплата по уже оплаченному заказу. "
                "Мы уже передали данные администратору — всё проверим и поможем с возвратом лишнего списания.",
            )

        async def _record_late_after_refund(target_intent: PaymentIntent):
            rec_ev, _ = await record_reconciliation_event(
                session,
                provider="prodamus",
                issue_type="late_success_after_refund_review",
                event_dedup_key=f"prodamus:late_after_refund:{prodamus_order_id or payment_key}",
                user_id=target_intent.user_id,
                plan_id=target_intent.plan_id,
                intent_token=target_intent.token,
                provider_payment_id=prodamus_order_id or payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num or f"pi_{target_intent.token}",
                prodamus_subscription_id=subscription_id,
                prodamus_profile_id=profile_id,
                amount=raw_sum,
                currency=currency or "RUB",
                details=(
                    f"Запоздалый success-вебхук ({event_code}) по ранее возвращённому платежу "
                    f"{prodamus_order_id or payment_key}. Повторная активация заблокирована."
                ),
                payload=payload,
            )
            await session.commit()
            await _send_admin_alert(
                bot,
                f"🚫 <b>Сверка Prodamus: повторное уведомление по возвращённому платежу</b>\n\n"
                f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                f"• Номер платежа Prodamus: <code>{html.escape(str(prodamus_order_id or payment_key))}</code>\n"
                f"• Клиент ID: <code>{target_intent.user_id}</code>\n"
                f"• Сумма: <b>{raw_sum if raw_sum is not None else '-'} {html.escape(currency or 'RUB')}</b>\n\n"
                f"По этому платежу ранее был зафиксирован возврат, поэтому доступ повторно не выдавался.",
            )
            await _notify_client_payment_hold(
                bot,
                target_intent.user_id,
                "ℹ️ По этому платежу ранее был оформлен возврат, поэтому автоматическая активация доступа не выполнена. "
                "Если ты оплачивал(а) подписку заново, напиши администратору — мы всё проверим.",
            )

        # Wrong provider enforcement
        if intent.provider != "prodamus":
            log.critical(
                "WRONG_PROVIDER_ALERT: token=%s intent_provider=%s user_id=%s received_on=prodamus",
                intent.token,
                intent.provider,
                intent.user_id,
            )
            await _upsert_prodamus_payment_review(
                session,
                user_id=intent.user_id,
                plan_id=intent.plan_id,
                amount=amount or intent.final_amount,
                payment_key=payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num or f"pi_{intent.token}",
                subscription_id=subscription_id,
                profile_id=profile_id,
                currency=currency or "RUB",
                is_demo=False,
                attempt=attempt,
                payment_num=payment_num,
                error_code=None,
                event_code=event_code,
                status="wrong_provider_review",
                review_reason=f"Expected provider {intent.provider}, received on prodamus",
                payload=payload,
                now=now,
            )
            rec_event, _ = await record_reconciliation_event(
                session,
                provider="prodamus",
                issue_type="wrong_provider_review",
                event_dedup_key=f"prodamus:wrong_provider:{payment_key}",
                user_id=intent.user_id,
                plan_id=intent.plan_id,
                intent_token=intent.token,
                provider_payment_id=payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num or f"pi_{intent.token}",
                prodamus_subscription_id=subscription_id,
                prodamus_profile_id=profile_id,
                amount=amount or intent.final_amount,
                currency=currency or "RUB",
                details=f"Intent assigned to provider={intent.provider}, paid on prodamus",
                payload=payload,
            )
            await session.commit()

            await _send_admin_alert(
                bot,
                f"⚠️ <b>Сверка: Оплата через Prodamus для заказа другого провайдера</b>\n\n"
                f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
                f"• Заказ: <code>{intent.token}</code> (ожидался способ: <b>{html.escape(str(intent.provider))}</b>)\n"
                f"• Платёж Prodamus: <code>{html.escape(payment_key)}</code>\n"
                f"• Клиент ID: <code>{intent.user_id}</code>\n"
                f"• Ожидаемая сумма: <b>{intent.final_amount:.2f} руб.</b>\n\n"
                f"Автоматическая выдача доступа остановлена, чтобы не исказить учёт платежей. "
                f"Откройте «Подписки и оплата → Сверка платежей» для проверки.",
            )
            await _notify_client_payment_hold(
                bot,
                intent.user_id,
                "⚠️ Мы получили твою оплату, но заказ был оформлен через другой способ оплаты. "
                "Данные уже переданы администратору — мы проверим платёж и подключим доступ вручную.",
            )
            return

        # Amount mismatch enforcement (ALWAYS persisted for reconciliation!)
        if raw_sum is None or abs(round(raw_sum, 2) - round(intent.final_amount, 2)) > 0.01:
            log.error(
                "Prodamus: amount mismatch for intent %s: webhook amount=%s, intent.final_amount=%s",
                intent.token,
                raw_sum,
                intent.final_amount,
            )
            await _upsert_prodamus_payment_review(
                session,
                user_id=intent.user_id,
                plan_id=intent.plan_id,
                amount=raw_sum if raw_sum is not None else 0.0,
                payment_key=payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num or f"pi_{intent.token}",
                subscription_id=subscription_id,
                profile_id=profile_id,
                currency=currency or "RUB",
                is_demo=False,
                attempt=attempt,
                payment_num=payment_num,
                error_code=None,
                event_code=event_code,
                status="amount_mismatch_review",
                review_reason=f"Ожидалось {intent.final_amount:.2f} руб., получено {raw_sum} руб.",
                payload=payload,
                now=now,
            )
            rec_event, _ = await record_reconciliation_event(
                session,
                provider="prodamus",
                issue_type="amount_mismatch_review",
                event_dedup_key=f"prodamus:amount_mismatch:{payment_key}",
                user_id=intent.user_id,
                plan_id=intent.plan_id,
                intent_token=intent.token,
                provider_payment_id=payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num or f"pi_{intent.token}",
                prodamus_subscription_id=subscription_id,
                prodamus_profile_id=profile_id,
                amount=raw_sum,
                currency=currency or "RUB",
                details=f"Ожидалось {intent.final_amount:.2f} руб., получено {raw_sum} руб.",
                payload=payload,
            )
            await session.commit()
            await _send_admin_alert(
                bot,
                f"⚠️ <b>Сверка Prodamus: не совпадает сумма оплаты</b>\n\n"
                f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
                f"• Заказ: <code>{intent.token}</code>\n"
                f"• Клиент ID: <code>{intent.user_id}</code>\n"
                f"• Ожидалось по заказу: <b>{intent.final_amount:.2f} руб.</b>\n"
                f"• Получено от Prodamus: <b>{raw_sum} руб.</b>\n\n"
                f"Доступ автоматически не выдавался. Проверьте платёж в кабинете Prodamus и откройте «Подписки и оплата → Сверка платежей».",
            )
            await _notify_client_payment_hold(
                bot,
                intent.user_id,
                "⚠️ Мы получили твою оплату, но сумма отличается от суммы заказа. "
                "Информация уже передана администратору — мы всё проверим и поможем активировать доступ.",
            )
            return

        # Late success after cancelled / expired / failed
        if intent.status in ("cancelled", "expired", "failed"):
            received_status = payload.get("payment_status") or event_code
            intent_status_ru = format_payment_intent_status(intent.status)
            log.critical(
                "LATE_SUCCESS_ALERT: token=%s provider_order_id=%s user_id=%s expected_amount=%s received_status=%s",
                intent.token,
                payment_key,
                intent.user_id,
                intent.final_amount,
                received_status,
            )
            await _upsert_prodamus_payment_review(
                session,
                user_id=intent.user_id,
                plan_id=intent.plan_id,
                amount=amount or intent.final_amount,
                payment_key=payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num or f"pi_{intent.token}",
                subscription_id=subscription_id,
                profile_id=profile_id,
                currency=currency or "RUB",
                is_demo=False,
                attempt=attempt,
                payment_num=payment_num,
                error_code=None,
                event_code=event_code,
                status="late_success_review",
                review_reason=f"Заказ находился в статусе «{intent_status_ru}» при поступлении оплаты ({received_status})",
                payload=payload,
                now=now,
            )
            rec_event, _ = await record_reconciliation_event(
                session,
                provider="prodamus",
                issue_type="late_success_review",
                event_dedup_key=f"prodamus:late_success:{payment_key}",
                user_id=intent.user_id,
                plan_id=intent.plan_id,
                intent_token=intent.token,
                provider_payment_id=payment_key,
                prodamus_order_id=prodamus_order_id,
                merchant_order_num=merchant_order_num or f"pi_{intent.token}",
                prodamus_subscription_id=subscription_id,
                prodamus_profile_id=profile_id,
                amount=amount or intent.final_amount,
                currency=currency or "RUB",
                details=f"Поздняя оплата ({received_status}) по заказу {intent.token} в статусе «{intent_status_ru}».",
                payload=payload,
            )
            await session.commit()

            await _send_admin_alert(
                bot,
                f"⚠️ <b>Внимание: Поздняя успешная оплата отменённого/истёкшего заказа!</b>\n\n"
                f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
                f"• Номер заказа: <code>{intent.token}</code>\n"
                f"• Платёж в Prodamus: <code>{html.escape(payment_key)}</code>\n"
                f"• Клиент ID: <code>{intent.user_id}</code>\n"
                f"• Ожидаемая сумма: <b>{intent.final_amount:.2f} руб.</b>\n"
                f"• Полученный статус: <b>{html.escape(str(received_status))}</b>\n\n"
                f"Заказ ранее был закрыт («{html.escape(intent_status_ru)}»), поэтому доступ автоматически не выдавался. "
                f"Откройте «Подписки и оплата → Сверка платежей», чтобы восстановить доступ или зафиксировать возврат.",
            )
            await _notify_client_payment_hold(
                bot,
                intent.user_id,
                f"⚠️ Мы получили оплату по твоему заказу, но заказ ранее был закрыт ({intent_status_ru}).\n"
                f"Мы уже передали данные администратору — доступ проверят и активируют вручную.",
            )
            return

        # Valid initial PaymentIntent settlement:
        # Lock User FIRST before re-reading intent/refund tombstones or inserting child rows!
        # Serializes concurrent distinct order_id webhooks & concurrent success/refund cleanly.
        bind_init = session.get_bind()
        if bind_init and bind_init.dialect.name == "sqlite":
            await session.execute(
                update(User).where(User.id == intent.user_id).values(subscription_end=User.subscription_end)
            )
        elif bind_init:
            await session.execute(select(User.id).where(User.id == intent.user_id).with_for_update())

        intent = await session.scalar(
            select(PaymentIntent)
            .where(PaymentIntent.id == intent.id)
            .execution_options(populate_existing=True)
        )
        if intent is None:
            return

        # Re-check refund tombstone & intent status UNDER the User lock!
        if intent.status == "refunded" or await is_payment_refunded(
            session,
            provider="prodamus",
            payment_key=payment_key,
            prodamus_order_id=prodamus_order_id,
            intent_token=intent.token,
            is_initial_intent=True,
        ):
            await _record_late_after_refund(intent)
            return

        if intent.status == "paid" or intent.paid_at is not None:
            same_as_initial = bool(
                (intent.provider_payment_id and payment_key == intent.provider_payment_id)
                or (prodamus_order_id and intent.provider_payment_id and str(prodamus_order_id) == str(intent.provider_payment_id))
                or (merchant_order_num and payment_key == merchant_order_num and not prodamus_order_id)
            )
            if same_as_initial:
                return
            if is_recurring_renewal or (subscription_id and (payment_num or 0) > 1):
                should_use_intent_path = False
            else:
                await _record_duplicate_order_paid(intent)
                return

    if should_use_intent_path and intent is not None:
        # Claim/update ProdamusPayment atomically inside savepoint, then settle intent atomically.
        redacted_json = json.dumps(redact_payment_payload(payload), ensure_ascii=False)
        existing_pmt = await _find_existing_prodamus_payment(
            session,
            prodamus_order_id=prodamus_order_id,
            payment_key=payment_key,
            merchant_order_num=merchant_order_num or f"pi_{intent.token}",
            include_merchant_pending=True,
        )
        if existing_pmt is not None:
            cas_res = await session.execute(
                update(ProdamusPayment)
                .where(
                    ProdamusPayment.id == existing_pmt.id,
                    ProdamusPayment.status.notin_(["completed", "refunded"]),
                )
                .values(
                    status="completed",
                    amount=amount or intent.final_amount,
                    plan_id=intent.plan_id,
                    user_id=intent.user_id,
                    prodamus_order_id=prodamus_order_id or existing_pmt.prodamus_order_id,
                    merchant_order_num=merchant_order_num or existing_pmt.merchant_order_num or f"pi_{intent.token}",
                    prodamus_subscription_id=subscription_id,
                    prodamus_profile_id=profile_id,
                    currency=currency or "RUB",
                    attempt=attempt,
                    payment_num=payment_num,
                    event_type=event_code,
                    raw_payload=redacted_json,
                    processed_at=now,
                )
            )
            if cas_res.rowcount == 0:
                await session.rollback()
                fresh_pmt = await session.scalar(
                    select(ProdamusPayment)
                    .where(ProdamusPayment.id == existing_pmt.id)
                    .execution_options(populate_existing=True)
                )
                fresh_intent = await session.scalar(
                    select(PaymentIntent)
                    .where(PaymentIntent.id == intent.id)
                    .execution_options(populate_existing=True)
                )
                if fresh_pmt and fresh_pmt.status == "refunded":
                    await _record_late_after_refund(fresh_intent or intent)
                    return
                if fresh_intent and (fresh_intent.status == "paid" or fresh_intent.paid_at is not None):
                    same_as_initial = bool(
                        (fresh_intent.provider_payment_id and payment_key == fresh_intent.provider_payment_id)
                        or (prodamus_order_id and fresh_intent.provider_payment_id and str(prodamus_order_id) == str(fresh_intent.provider_payment_id))
                        or (merchant_order_num and payment_key == merchant_order_num and not prodamus_order_id)
                    )
                    if not same_as_initial:
                        await _record_duplicate_order_paid(fresh_intent)
                return
        else:
            try:
                async with session.begin_nested():
                    session.add(
                        ProdamusPayment(
                            user_id=intent.user_id,
                            plan_id=intent.plan_id,
                            amount=amount or intent.final_amount,
                            order_id=payment_key,
                            prodamus_order_id=prodamus_order_id,
                            merchant_order_num=merchant_order_num or f"pi_{intent.token}",
                            prodamus_subscription_id=subscription_id,
                            prodamus_profile_id=profile_id,
                            currency=currency or "RUB",
                            is_demo=False,
                            attempt=attempt,
                            payment_num=payment_num,
                            event_type=event_code,
                            raw_payload=redacted_json,
                            status="completed",
                            processed_at=now,
                        )
                    )
                    await session.flush()
            except IntegrityError:
                await session.rollback()
                dup_pmt = await _find_existing_prodamus_payment(
                    session,
                    prodamus_order_id=prodamus_order_id,
                    payment_key=payment_key,
                )
                if dup_pmt is not None:
                    return
                raise

        provider_payment_id = str(
            prodamus_order_id or payload.get("payment_id") or payload.get("id") or payment_key
        )
        next_payment_at = _parse_datetime(
            subscription_data.get("date_next_payment")
            or subscription_data.get("next_payment_date")
        )
        settle_res = await settle_payment_intent(
            session,
            bot,
            intent,
            payment_charge_id=provider_payment_id,
            prodamus_subscription_id=subscription_id,
            prodamus_profile_id=profile_id,
            provider_next_payment_at=next_payment_at,
        )
        if not (settle_res and settle_res.get("settled")):
            reason = (settle_res or {}).get("reason")
            await session.rollback()
            fresh_intent = await session.scalar(
                select(PaymentIntent)
                .where(PaymentIntent.id == intent.id)
                .execution_options(populate_existing=True)
            )
            if reason == "refunded" or (fresh_intent is not None and fresh_intent.status == "refunded"):
                await _record_late_after_refund(fresh_intent or intent)
                return
            if reason in ("insufficient_points", "trial_ineligible"):
                target_it = fresh_intent or intent
                issue_code = "points_shortfall_review" if reason == "insufficient_points" else "trial_ineligible_review"
                reason_ru = (
                    "баланс реферальных баллов изменился до завершения оплаты"
                    if reason == "insufficient_points"
                    else "пробный тариф уже был использован клиентом ранее"
                )
                await _upsert_prodamus_payment_review(
                    session,
                    user_id=target_it.user_id,
                    plan_id=target_it.plan_id,
                    amount=amount or target_it.final_amount,
                    payment_key=payment_key,
                    prodamus_order_id=prodamus_order_id,
                    merchant_order_num=merchant_order_num or f"pi_{target_it.token}",
                    subscription_id=subscription_id,
                    profile_id=profile_id,
                    currency=currency or "RUB",
                    is_demo=False,
                    attempt=attempt,
                    payment_num=payment_num,
                    error_code=None,
                    event_code=event_code,
                    status=issue_code,
                    review_reason=f"Оплата получена, но {reason_ru}.",
                    payload=payload,
                    now=now,
                )
                rec_ev, _ = await record_reconciliation_event(
                    session,
                    provider="prodamus",
                    issue_type=issue_code,
                    event_dedup_key=f"prodamus:{reason}:{payment_key}",
                    user_id=target_it.user_id,
                    plan_id=target_it.plan_id,
                    intent_token=target_it.token,
                    provider_payment_id=payment_key,
                    prodamus_order_id=prodamus_order_id,
                    merchant_order_num=merchant_order_num or f"pi_{target_it.token}",
                    prodamus_subscription_id=subscription_id,
                    prodamus_profile_id=profile_id,
                    amount=amount or target_it.final_amount,
                    currency=currency or "RUB",
                    details=f"Оплата получена по заказу {target_it.token}, но {reason_ru}.",
                    payload=payload,
                )
                await session.commit()
                await _send_admin_alert(
                    bot,
                    f"⚠️ <b>Сверка Prodamus: требуется решение администратора</b>\n\n"
                    f"• Запись в сверке: #<code>{rec_ev.id if rec_ev else '-'}</code>\n"
                    f"• Заказ: <code>{target_it.token}</code>\n"
                    f"• Клиент ID: <code>{target_it.user_id}</code>\n"
                    f"• Сумма: <b>{amount or target_it.final_amount:.2f} руб.</b>\n"
                    f"• Причина: {reason_ru}.\n\n"
                    f"Откройте «Подписки и оплата → Сверка платежей», чтобы выдать доступ или зафиксировать возврат.",
                )
                await _notify_client_payment_hold(
                    bot,
                    target_it.user_id,
                    f"⚠️ Мы получили твою оплату, но не смогли активировать доступ автоматически ({reason_ru}).\n"
                    f"Данные уже переданы администратору — мы проверим и поможем в ближайшее время.",
                )
                return
            if fresh_intent is not None and (fresh_intent.status == "paid" or fresh_intent.paid_at is not None):
                same_as_initial = bool(
                    (fresh_intent.provider_payment_id and payment_key == fresh_intent.provider_payment_id)
                    or (prodamus_order_id and fresh_intent.provider_payment_id and str(prodamus_order_id) == str(fresh_intent.provider_payment_id))
                    or (merchant_order_num and payment_key == merchant_order_num and not prodamus_order_id)
                )
                if not same_as_initial:
                    await _record_duplicate_order_paid(fresh_intent)
        return

    # 8. Recurring renewal / legacy direct Prodamus payment path
    if raw_sum is not None and raw_sum < 0:
        await _upsert_prodamus_payment_review(
            session,
            user_id=user_id,
            plan_id=plan.id,
            amount=raw_sum,
            payment_key=payment_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            subscription_id=subscription_id,
            profile_id=profile_id,
            currency=currency or "RUB",
            is_demo=False,
            attempt=attempt,
            payment_num=payment_num,
            error_code=None,
            event_code=event_code,
            status="amount_mismatch_review",
            review_reason=f"Negative amount received: {raw_sum}",
            payload=payload,
            now=now,
        )
        await record_reconciliation_event(
            session,
            provider="prodamus",
            issue_type="amount_mismatch_review",
            event_dedup_key=f"prodamus:neg_amount:{payment_key}",
            user_id=user_id,
            plan_id=plan.id,
            provider_payment_id=payment_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            prodamus_subscription_id=subscription_id,
            prodamus_profile_id=profile_id,
            amount=raw_sum,
            currency=currency or "RUB",
            details=f"Negative payment amount received: {raw_sum}",
            payload=payload,
        )
        await session.commit()
        return

    next_payment_at = _parse_datetime(
        subscription_data.get("date_next_payment")
        or subscription_data.get("next_payment_date")
    )
    saved_discount = _to_int(customer_extra.get("discount_percent")) or 0
    redacted_json = json.dumps(redact_payment_payload(payload), ensure_ascii=False)
    canon_key = canonical_payment_key("prodamus", external_id=prodamus_order_id or payment_key) or f"prodamus:{payment_key}"

    # Lock User -> UserSubscription FIRST BEFORE inserting ANY child FK rows (ProdamusPayment/Transaction/Grant)!
    # Prevents PostgreSQL FOR KEY SHARE -> FOR UPDATE lock-upgrade deadlocks under concurrent distinct renewals
    # and guarantees fresh post-commit UserSubscription.end_date via populate_existing=True.
    bind = session.get_bind()
    dialect_name = bind.dialect.name if bind else ""
    if dialect_name == "sqlite":
        await session.execute(
            update(User).where(User.id == user_id).values(subscription_end=User.subscription_end)
        )
        paying_user = await session.scalar(
            select(User).where(User.id == user_id).execution_options(populate_existing=True)
        )
        user_sub = await session.scalar(
            select(UserSubscription)
            .where(UserSubscription.user_id == user_id)
            .execution_options(populate_existing=True)
        )
    else:
        paying_user = await session.scalar(
            select(User)
            .where(User.id == user_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        user_sub = await session.scalar(
            select(UserSubscription)
            .where(UserSubscription.user_id == user_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    # Re-check refund tombstone UNDER the User lock (consistent with concurrent refund webhook!)
    if await is_payment_refunded(
        session,
        provider="prodamus",
        payment_key=payment_key,
        prodamus_order_id=prodamus_order_id,
        intent_token=None,
        is_initial_intent=False,
    ):
        rec_event, _ = await record_reconciliation_event(
            session,
            provider="prodamus",
            issue_type="late_success_after_refund_review",
            event_dedup_key=f"prodamus:late_after_refund:{prodamus_order_id or payment_key}",
            user_id=user_id,
            plan_id=plan.id,
            intent_token=None,
            provider_payment_id=prodamus_order_id or payment_key,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            prodamus_subscription_id=subscription_id,
            prodamus_profile_id=profile_id,
            amount=raw_sum,
            currency=currency or "RUB",
            details=(
                f"Запоздалый success-вебхук ({event_code}) по ранее возвращённому платежу "
                f"{prodamus_order_id or payment_key}. Повторная активация заблокирована."
            ),
            payload=payload,
        )
        await session.commit()
        await _send_admin_alert(
            bot,
            f"🚫 <b>Сверка Prodamus: повторное уведомление по возвращённому платежу</b>\n\n"
            f"• Запись в сверке: #<code>{rec_event.id if rec_event else '-'}</code>\n"
            f"• Номер платежа Prodamus: <code>{html.escape(str(prodamus_order_id or payment_key))}</code>\n"
            f"• Клиент ID: <code>{user_id}</code>\n"
            f"• Сумма: <b>{raw_sum if raw_sum is not None else '-'} {html.escape(currency or 'RUB')}</b>\n\n"
            f"По этому платежу ранее был зафиксирован возврат, поэтому доступ повторно не выдавался.",
        )
        await _notify_client_payment_hold(
            bot,
            user_id,
            "ℹ️ По этому платежу ранее был оформлен возврат, поэтому автоматическая активация доступа не выполнена. "
            "Если ты оплачивал(а) подписку заново, напиши администратору — мы всё проверим.",
        )
        return

    # Legacy + unified Transaction replay check BEFORE any mutation (now serialized under User lock)
    tx_dedup_conds = [Transaction.payment_key == canon_key]
    if prodamus_order_id:
        tx_dedup_conds.append(Transaction.provider_payment_charge_id == str(prodamus_order_id))
        tx_dedup_conds.append(Transaction.provider == str(prodamus_order_id))
    existing_tx = await session.scalar(select(Transaction).where(or_(*tx_dedup_conds)))
    if existing_tx is not None:
        return

    # Atomic claim of ProdamusPayment row BEFORE mutating subscription/referrals!
    # Prevents double extension under concurrent webhook retries or concurrent manual recovery.
    existing_pmt = await _find_existing_prodamus_payment(
        session,
        prodamus_order_id=prodamus_order_id,
        payment_key=payment_key,
        include_merchant_pending=False,
    )
    if existing_pmt is not None:
        cas_res = await session.execute(
            update(ProdamusPayment)
            .where(
                ProdamusPayment.id == existing_pmt.id,
                ProdamusPayment.status.notin_(["completed", "refunded"]),
            )
            .values(
                status="completed",
                amount=amount,
                plan_id=plan.id,
                user_id=user_id,
                prodamus_order_id=prodamus_order_id or existing_pmt.prodamus_order_id,
                merchant_order_num=merchant_order_num or existing_pmt.merchant_order_num,
                prodamus_subscription_id=subscription_id,
                prodamus_profile_id=profile_id,
                currency=currency or "RUB",
                attempt=attempt,
                payment_num=payment_num,
                event_type=event_code,
                raw_payload=redacted_json,
                processed_at=now,
            )
        )
        if cas_res.rowcount == 0:
            return
    else:
        try:
            async with session.begin_nested():
                session.add(
                    ProdamusPayment(
                        user_id=user_id,
                        plan_id=plan.id,
                        amount=amount,
                        order_id=payment_key,
                        prodamus_order_id=prodamus_order_id,
                        merchant_order_num=merchant_order_num,
                        prodamus_subscription_id=subscription_id,
                        prodamus_profile_id=profile_id,
                        currency=currency or "RUB",
                        is_demo=False,
                        attempt=attempt,
                        payment_num=payment_num,
                        event_type=event_code,
                        raw_payload=redacted_json,
                        status="completed",
                        processed_at=now,
                    )
                )
                await session.flush()
        except IntegrityError:
            await session.rollback()
            dup_pmt = await _find_existing_prodamus_payment(
                session,
                prodamus_order_id=prodamus_order_id,
                payment_key=payment_key,
            )
            if dup_pmt is not None:
                return
            raise

    # Atomically claim canonical Transaction BEFORE mutating subscription/referrals!
    try:
        async with session.begin_nested():
            session.add(
                Transaction(
                    user_id=user_id,
                    amount=int(round(float(amount) * 100)),
                    amount_unit="minor",
                    currency=currency or "RUB",
                    provider=str(prodamus_order_id or payment_key),
                    payment_source="prodamus",
                    payment_key=canon_key,
                    provider_payment_charge_id=str(prodamus_order_id or payment_key),
                    status="success",
                )
            )
            await session.flush()
    except IntegrityError:
        await session.rollback()
        dup_tx = await session.scalar(select(Transaction.id).where(Transaction.payment_key == canon_key))
        if dup_tx is not None:
            return
        raise

    # Preserve immutable target plan duration snapshot from the original order when present
    eff_duration_value = plan.duration_value
    eff_duration_unit = plan.duration_unit
    eff_plan_name = plan.name
    if (
        (is_recurring_renewal or (subscription_id and (payment_num or 0) > 1))
        and intent is not None
        and intent.target_duration_value_snapshot
        and intent.target_duration_unit_snapshot
    ):
        eff_duration_value = int(intent.target_duration_value_snapshot)
        eff_duration_unit = str(intent.target_duration_unit_snapshot)
        if intent.target_plan_name_snapshot:
            eff_plan_name = intent.target_plan_name_snapshot

    existing_end = normalize_msk_naive(user_sub.end_date) if (user_sub and user_sub.end_date) else None
    base_end = existing_end if (existing_end and existing_end > now) else now
    if eff_duration_unit == "months":
        calculated_end = base_end + relativedelta(months=eff_duration_value)
    else:
        calculated_end = base_end + timedelta(days=eff_duration_value)

    if next_payment_at and next_payment_at > now:
        # Never shorten an already-longer prepaid subscription period.
        end_date = next_payment_at if (existing_end is None or next_payment_at > existing_end) else calculated_end
    else:
        end_date = calculated_end

    # Atomically persist per-payment SubscriptionGrant BEFORE mutating UserSubscription!
    grant_ok = await record_subscription_grant(
        session,
        user_id=user_id,
        plan_id=plan.id,
        payment_key=canon_key,
        provider="prodamus",
        granted_start_at=base_end,
        granted_end_at=end_date,
        amount=amount,
        currency=currency or "RUB",
        prodamus_order_id=prodamus_order_id,
        merchant_order_num=merchant_order_num,
        intent_token=None,
        created_at=now,
    )
    if not grant_ok:
        await session.rollback()
        return

    start_date = user_sub.start_date if (user_sub and existing_end and existing_end > now) else now
    effective_profile_id = profile_id or (user_sub.prodamus_profile_id if user_sub else None)
    if user_sub is not None:
        user_sub.plan_id = plan.id
        user_sub.start_date = start_date
        user_sub.end_date = end_date
        user_sub.auto_renewal = bool(subscription_id and plan.allow_auto_renewal)
        user_sub.payment_provider = "Prodamus"
        user_sub.payment_attempt_count = 0
        user_sub.last_payment_attempt = None
        user_sub.discount_percent = user_sub.discount_percent or saved_discount
        user_sub.prodamus_subscription_id = subscription_id
        user_sub.prodamus_profile_id = effective_profile_id
    else:
        session.add(
            UserSubscription(
                user_id=user_id,
                plan_id=plan.id,
                start_date=start_date,
                end_date=end_date,
                auto_renewal=bool(subscription_id and plan.allow_auto_renewal),
                payment_provider="Prodamus",
                payment_attempt_count=0,
                discount_percent=saved_discount,
                prodamus_subscription_id=subscription_id,
                prodamus_profile_id=effective_profile_id,
            )
        )

    if plan.is_trial and not (is_recurring_renewal or (subscription_id and (payment_num or 0) > 1)):
        session.add(TrialUsageHistory(user_id=user_id, plan_id=plan.id, used_at=now))

    if paying_user is not None:
        paying_user.subscription_end = end_date

    from handlers import grant_referral_payment_reward

    ref_notif = await grant_referral_payment_reward(
        session,
        bot,
        paying_user_id=user_id,
        amount=amount,
        source_payment_key=str(prodamus_order_id or payment_key),
        send_notification=False,
    )

    # Commit ALL financial mutations BEFORE sending any Telegram notifications!
    await session.commit()

    user_ref = _format_user_ref(paying_user, user_id)
    end_date_str = format_msk(end_date, "%d.%m.%Y %H:%M")

    if bot is not None:
        try:
            await bot.send_message(
                user_id,
                f"✅ Доступ к образовательной программе по тарифу «{eff_plan_name}» успешно оформлен!\n"
                f"Действует до: {end_date_str} МСК.",
            )
        except Exception as exc:
            log.error("Prodamus: не удалось уведомить пользователя %s: %s", user_id, exc)

        if ref_notif:
            from subscription_notifications import automatic_send_allowed
            try:
                async with async_session_maker() as ref_session:
                    can_notify_ref = await automatic_send_allowed(
                        ref_session, ref_notif["referrer_id"], "referral_payment_reward"
                    )
                if can_notify_ref:
                    await bot.send_message(ref_notif["referrer_id"], ref_notif["text"], parse_mode="HTML")
                else:
                    log.info(
                        "Prodamus: подавлено реферальное уведомление для %s (automatic_send_allowed=False)",
                        ref_notif["referrer_id"],
                    )
            except Exception as exc:
                log.error("Prodamus: не удалось уведомить реферера %s: %s", ref_notif["referrer_id"], exc)

        if config and config.notifications_enabled:
            await _send_admin_alert(
                bot,
                f"🔔 Новый платеж (Prodamus)!\n\n"
                f"Пользователь: {user_ref}\n"
                f"Тариф программы: {html.escape(eff_plan_name or '')}\n"
                f"Сумма: {amount:.2f} руб.\n"
                f"OrderId: {html.escape(payment_key)}",
            )

    log.info("ОПЛАТА | Prodamus | %s | %s | %.2f руб | order=%s", user_ref, eff_plan_name, amount, payment_key)


async def _dispatch_prodamus_event(bot, session, data: dict, config: SubscriptionConfig | None) -> web.Response:
    customer_extra = _parse_customer_extra(data.get("customer_extra"))
    subscription_data = data.get("subscription") if isinstance(data.get("subscription"), dict) else {}
    identities = extract_prodamus_identities(data, customer_extra, subscription_data)
    event_kind = classify_prodamus_event(identities)
    event_code = (
        identities.get("action_code")
        or identities.get("notification_code")
        or identities.get("payment_status")
        or "unknown"
    )

    plan, user_id, user_sub, intent, ambiguous_subscriber = await _resolve_context(
        session, data, customer_extra, subscription_data, identities
    )
    subscription_id = identities.get("subscription_id")
    profile_id = identities.get("profile_id")
    prodamus_order_id = identities.get("prodamus_order_id")
    merchant_order_num = identities.get("merchant_order_num")
    now = msk_now()

    if event_kind == "auto_payment_reminder":
        await _handle_reminder(bot, session, plan, user_id, subscription_data)
        return web.Response(status=200, text="OK")

    if event_kind == "subscription_deactivation":
        if user_sub is not None:
            user_sub.auto_renewal = False
            if profile_id and not user_sub.prodamus_profile_id:
                user_sub.prodamus_profile_id = profile_id
            end_str = format_msk(user_sub.end_date, "%d.%m.%Y %H:%M") if user_sub.end_date else "окончания оплаченного периода"
            target_uid = user_sub.user_id
            await session.commit()
            initiator = identities.get("initiator") or "system"
            initiator_ru = {"user": "клиентом", "manager": "менеджером", "system": "системой"}.get(initiator, initiator)
            log.info(
                "PRODAMUS_DEACTIVATION | user_id=%s | sub_id=%s | initiator=%s",
                target_uid,
                subscription_id,
                initiator,
            )
            if bot is not None:
                cycle_marker = str(subscription_data.get("date") or data.get("date") or now.strftime("%Y%m%d%H")).strip()
                await send_deduplicated_notification(
                    bot,
                    target_uid,
                    f"🔕 <b>Автопродление отключено</b>\n\n"
                    f"Оплаченный доступ к образовательной программе сохраняется до <b>{end_str} МСК</b>.",
                    f"prodamus_deact:{subscription_id or 0}:{profile_id or 0}:{cycle_marker}",
                    now,
                    window=None,
                    source="prodamus_subscription_deactivation",
                    check_allowed=False,
                    session_maker=async_session_maker,
                    logger_obj=log,
                )
                if config and config.notifications_enabled:
                    user = await session.get(User, target_uid)
                    await _send_admin_alert(
                        bot,
                        f"🔕 <b>Автопродление Prodamus отключено ({html.escape(initiator_ru)})</b>\n"
                        f"Клиент: {_format_user_ref(user, target_uid)}\n"
                        f"Доступ сохраняется до: {end_str} МСК",
                    )
        return web.Response(status=200, text="OK")

    if event_kind == "subscription_activation":
        if user_sub is not None:
            user_sub.auto_renewal = True
            user_sub.payment_attempt_count = 0
            user_sub.last_payment_attempt = None
            if profile_id and not user_sub.prodamus_profile_id:
                user_sub.prodamus_profile_id = profile_id
            if subscription_id and not user_sub.prodamus_subscription_id:
                user_sub.prodamus_subscription_id = subscription_id
            target_uid = user_sub.user_id
            end_str = format_msk(user_sub.end_date, "%d.%m.%Y %H:%M") if user_sub.end_date else ""
            await session.commit()
            initiator = identities.get("initiator") or "system"
            initiator_ru = {"user": "клиентом", "manager": "менеджером", "system": "системой"}.get(initiator, initiator)
            log.info(
                "PRODAMUS_ACTIVATION | user_id=%s | sub_id=%s | initiator=%s",
                target_uid,
                subscription_id,
                initiator,
            )
            if bot is not None:
                cycle_marker = str(subscription_data.get("date") or data.get("date") or now.strftime("%Y%m%d%H")).strip()
                client_msg = "🔔 <b>Автопродление подписки снова включено</b>\n\nДоступ к образовательной программе будет продлеваться автоматически."
                if end_str:
                    client_msg += f"\nТекущий период действует до: <b>{end_str} МСК</b>."
                await send_deduplicated_notification(
                    bot,
                    target_uid,
                    client_msg,
                    f"prodamus_act:{subscription_id or 0}:{profile_id or 0}:{cycle_marker}",
                    now,
                    window=None,
                    source="prodamus_subscription_activation",
                    check_allowed=False,
                    session_maker=async_session_maker,
                    logger_obj=log,
                )
                if config and config.notifications_enabled:
                    user = await session.get(User, target_uid)
                    await _send_admin_alert(
                        bot,
                        f"🔔 <b>Автопродление Prodamus возобновлено ({html.escape(initiator_ru)})</b>\n"
                        f"Клиент: {_format_user_ref(user, target_uid)}",
                    )
        return web.Response(status=200, text="OK")

    if event_kind == "subscription_finish":
        if user_sub is not None:
            user_sub.auto_renewal = False
            target_uid = user_sub.user_id
            user = await session.get(User, target_uid)
            if user is not None and user_sub.end_date:
                user.subscription_end = user_sub.end_date
            end_str = format_msk(user_sub.end_date, "%d.%m.%Y %H:%M") if user_sub.end_date else "окончания текущего периода"
            await session.commit()
            reason = identities.get("action_reason") or "completed"
            log.info(
                "PRODAMUS_FINISH | user_id=%s | sub_id=%s | reason=%s",
                target_uid,
                subscription_id,
                reason,
            )
            if bot is not None:
                cycle_marker = str(subscription_data.get("date") or data.get("date") or now.strftime("%Y%m%d%H")).strip()
                kb_markup = InlineKeyboardMarkup(
                    inline_keyboard=[
                        [InlineKeyboardButton(text="💳 Продлить доступ к программе", callback_data="show_subscription_info_from_chat")]
                    ]
                )
                await send_deduplicated_notification(
                    bot,
                    target_uid,
                    f"ℹ️ <b>Автопродление подписки завершено</b>\n\n"
                    f"Текущий оплаченный доступ сохраняется до <b>{end_str} МСК</b>.\n"
                    f"Чтобы продолжить пользоваться программой после этой даты, продли доступ вручную в меню подписки.",
                    f"prodamus_finish:{subscription_id or 0}:{profile_id or 0}:{cycle_marker}",
                    now,
                    reply_markup=kb_markup,
                    window=None,
                    source="prodamus_subscription_finish",
                    check_allowed=False,
                    session_maker=async_session_maker,
                    logger_obj=log,
                )
                if config and config.notifications_enabled:
                    await _send_admin_alert(
                        bot,
                        f"ℹ️ <b>Подписка Prodamus завершена</b>\n"
                        f"Клиент: {_format_user_ref(user, target_uid)}\n"
                        f"Доступ сохраняется до: {end_str} МСК",
                    )
        return web.Response(status=200, text="OK")

    if event_kind == "auto_payment_failed":
        await _handle_auto_payment_failed(
            bot,
            session,
            config,
            plan,
            user_id,
            user_sub,
            data,
            subscription_data,
            identities,
            event_code,
        )
        return web.Response(status=200, text="OK")

    if event_kind == "refund":
        payment_key = build_prodamus_payment_key(
            identities,
            "refund",
            payload=data,
            subscription_data=subscription_data,
        ) or prodamus_order_id or merchant_order_num or hashlib.sha256(
            json.dumps(redact_payment_payload(data), sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()[:24]
        raw_sum = _to_float(data.get("sum") or data.get("payment_amount"))
        refund_result = await process_payment_refund(
            session,
            provider="prodamus",
            payment_key=payment_key,
            user_id=user_id,
            prodamus_order_id=prodamus_order_id,
            merchant_order_num=merchant_order_num,
            intent_token=identities.get("intent_token"),
            amount=raw_sum,
            currency=identities.get("currency") or "RUB",
            reason=f"prodamus_webhook_refund:{event_code}",
            revoke_access=True,
            payload=data,
        )
        await session.commit()
        if not refund_result.get("already_processed"):
            ref_uid = refund_result.get("user_id")
            if refund_result.get("manual_review"):
                outcome_line = (
                    "⚠️ Направлено на ручную сверку (действующая подписка сохранена без автоматического отзыва)."
                )
            elif refund_result.get("never_granted"):
                outcome_line = (
                    "• Доступ по этому платежу ранее не выдавался — действующая подписка клиента не изменена."
                )
            elif refund_result.get("other_paid_preserved"):
                outcome_line = (
                    "• Период этого платежа пересчитан: <b>да</b> (другие оплаченные периоды сохранены)\n"
                    f"• Реферальное начисление сторнировано: <b>{'да' if refund_result.get('referral_reversed') else 'нет'}</b>"
                )
            else:
                outcome_line = (
                    f"• Доступ пересчитан/отозван: <b>{'да' if refund_result.get('access_revoked') else 'нет'}</b>\n"
                    f"• Реферальное начисление сторнировано: <b>{'да' if refund_result.get('referral_reversed') else 'нет'}</b>"
                )
            await _send_admin_alert(
                bot,
                f"↩️ <b>Возврат платежа Prodamus</b>\n\n"
                f"• Запись в сверке: #<code>{refund_result.get('reconciliation_id') or '-'}</code>\n"
                f"• Номер платежа: <code>{html.escape(payment_key)}</code>\n"
                f"• Клиент ID: <code>{ref_uid or 'не определён'}</code>\n"
                f"• Сумма: <b>{raw_sum if raw_sum is not None else '-'} {html.escape(identities.get('currency') or 'RUB')}</b>\n"
                f"{outcome_line}",
            )
            if ref_uid and not refund_result.get("manual_review"):
                new_end = refund_result.get("new_end_date")
                if refund_result.get("never_granted"):
                    client_ref_msg = (
                        "↩️ Зафиксирован возврат по твоему платежу. "
                        "Если у тебя был другой активный доступ к программе, он сохранён без изменений."
                    )
                elif refund_result.get("access_revoked") and refund_result.get("other_paid_preserved") and new_end:
                    client_ref_msg = (
                        f"↩️ Зафиксирован возврат по одному из твоих платежей. "
                        f"Период этой оплаты пересчитан, остальные оплаченные периоды доступа сохранены до "
                        f"<b>{format_msk(new_end, '%d.%m.%Y %H:%M')} МСК</b>."
                    )
                elif refund_result.get("access_revoked"):
                    client_ref_msg = (
                        "↩️ Зафиксирован возврат по твоему платежу. "
                        "Доступ к образовательной программе по этой оплате завершён."
                    )
                else:
                    client_ref_msg = "↩️ Зафиксирован возврат по твоему платежу."
                await _notify_client_payment_hold(bot, ref_uid, client_ref_msg)
        return web.Response(status=200, text="OK")

    if event_kind == "installment_declined":
        # Per Prodamus docs, order_canceled / order_denied are installment application outcomes;
        # the order link remains payable by card/SBP — DO NOT cancel the pending PaymentIntent!
        user = await session.get(User, user_id) if user_id else None
        log.info(
            "PRODAMUS_INSTALLMENT_DECLINED | status=%s | order_id=%s | order_num=%s | user_id=%s",
            event_code,
            prodamus_order_id,
            merchant_order_num,
            user_id,
        )
        if bot is not None and user_id:
            plan_disp = html.escape(plan.name) if (plan and plan.name) else "выбранному тарифу"
            await _notify_client_payment_hold(
                bot,
                user_id,
                f"ℹ️ Заявка на рассрочку по тарифу «{plan_disp}» не была завершена.\n\n"
                f"Твой заказ остаётся открытым — ты можешь оплатить его картой или через СБП по той же ссылке "
                f"или выбрать другой способ оплаты в меню подписки.",
            )
        if config and config.notifications_enabled and user_id:
            await _send_admin_alert(
                bot,
                f"ℹ️ <b>Заявка на рассрочку не завершена (Prodamus)</b>\n"
                f"Клиент: {_format_user_ref(user, user_id)}\n"
                f"Тариф: {html.escape(plan.name) if plan else 'не определён'}\n"
                f"Статус: <code>{html.escape(str(event_code))}</code>\n"
                f"Заказ оставлен открытым — клиент может оплатить его картой по той же ссылке.",
            )
        return web.Response(status=200, text="OK")

    if event_kind == "unknown_event":
        log.warning(
            "PRODAMUS_UNKNOWN_EVENT | code=%s | order_id=%s | order_num=%s | user_id=%s | payload=%s",
            event_code,
            prodamus_order_id,
            merchant_order_num,
            user_id,
            redact_payment_payload(data),
        )
        return web.Response(status=200, text="OK")

    if event_kind == "payment_failed":
        released_pts = 0
        if intent is not None and intent.status == "pending":
            cas_cancel = await session.execute(
                update(PaymentIntent)
                .where(PaymentIntent.id == intent.id, PaymentIntent.status == "pending")
                .values(status="cancelled")
            )
            if cas_cancel.rowcount:
                intent.status = "cancelled"
                released_pts = int(intent.points_reserved or 0)

        payment_key = build_prodamus_payment_key(
            identities,
            event_code,
            payload=data,
            subscription_data=subscription_data,
        )
        pmt = await _find_existing_prodamus_payment(
            session,
            prodamus_order_id=prodamus_order_id,
            payment_key=payment_key,
            merchant_order_num=merchant_order_num,
            include_merchant_pending=True,
        )
        if pmt is not None and pmt.status != "completed":
            pmt.status = "failed"
            pmt.prodamus_order_id = prodamus_order_id or pmt.prodamus_order_id
            pmt.merchant_order_num = merchant_order_num or pmt.merchant_order_num
            pmt.event_type = event_code
            pmt.error_code = identities.get("error_code") or identities.get("payment_status")
            pmt.review_reason = identities.get("error_text")
            pmt.raw_payload = json.dumps(redact_payment_payload(data), ensure_ascii=False)
            pmt.processed_at = now

        user = await session.get(User, user_id) if user_id else None
        await session.commit()

        log.info(
            "PRODAMUS_PAYMENT_FAILED | status=%s | order_id=%s | order_num=%s | user_id=%s | desc=%s",
            event_code,
            prodamus_order_id,
            merchant_order_num,
            user_id,
            identities.get("error_text") or "-",
        )

        if bot is not None and user_id and (released_pts > 0 or (intent is not None and intent.status == "cancelled")):
            fail_client_msg = "⏹ Оплата не была завершена, заказ отменён."
            if released_pts > 0:
                fail_client_msg += f"\n⭐ Зарезервированные реферальные баллы ({released_pts}) возвращены на твой баланс."
            fail_client_msg += "\n\nТы можешь оформить оплату заново в меню подписки."
            await _notify_client_payment_hold(bot, user_id, fail_client_msg)

        if config and config.notifications_enabled and user_id:
            desc_line = f"\nПричина: {html.escape(identities['error_text'][:200])}" if identities.get("error_text") else ""
            await _send_admin_alert(
                bot,
                f"⏹ <b>Платёж прерван (Prodamus)</b>\n"
                f"Клиент: {_format_user_ref(user, user_id)}\n"
                f"Тариф программы: {html.escape(plan.name) if plan else 'не определён'}\n"
                f"Заказ: <code>{html.escape(str(payment_key or merchant_order_num or '-'))}</code>{desc_line}",
            )
        return web.Response(status=200, text="OK")

    # event_kind == "payment_success"
    await _process_successful_payment(
        bot,
        session,
        data,
        config,
        plan,
        user_id,
        customer_extra,
        subscription_data,
        subscription_id,
        identities=identities,
        intent=intent,
        ambiguous_subscriber=ambiguous_subscriber,
    )
    return web.Response(status=200, text="OK")


def _extract_form_field_str(value) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")
    if hasattr(value, "file") and hasattr(value.file, "read"):
        raw = value.file.read()
        return raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
    return str(value)


async def handle_prodamus_webhook(request: web.Request):
    bot = request.app["bot"]

    content_type = (request.content_type or "").lower()
    try:
        if "json" in content_type:
            raw_json = await request.json()
            data = raw_json if isinstance(raw_json, dict) else {}
        elif "multipart" in content_type or "x-www-form-urlencoded" in content_type:
            # Per official Prodamus docs, webhooks arrive as multipart/form-data (or form-urlencoded).
            # NEVER call request.json() before request.post() on multipart: json() drains request._payload!
            post_data = await request.post()
            flat_pairs = [(str(k), _extract_form_field_str(v)) for k, v in post_data.items()]
            data = parse_prodamus_bracket_form(flat_pairs)
        else:
            raw_bytes = await request.read()
            raw_text = raw_bytes.decode(request.charset or "utf-8", errors="replace").strip()
            if not raw_text:
                data = {}
            elif raw_text.startswith("{"):
                raw_json = json.loads(raw_text)
                data = raw_json if isinstance(raw_json, dict) else {}
            else:
                flat_pairs = parse_qsl(raw_text, keep_blank_values=True)
                data = parse_prodamus_bracket_form(flat_pairs)
    except Exception:
        log.exception("Prodamus webhook: не удалось прочитать тело запроса (content_type=%s)", content_type)
        return web.Response(status=400, text="Bad request")

    if not data:
        log.warning("Prodamus webhook: пустое тело запроса")
        return web.Response(status=400, text="Empty payload")

    body_signature = data.pop("signature", "")
    received_signature = request.headers.get("Sign", "") or body_signature
    if not received_signature:
        log.warning("Prodamus webhook: отсутствует подпись")
        return web.Response(status=400, text="Missing signature")

    try:
        async with async_session_maker() as session:
            config = await session.get(SubscriptionConfig, 1)
            if not config or not config.prodamus_secret_key:
                log.error("Prodamus webhook: секретный ключ не настроен")
                return web.Response(status=503, text="Not configured")

            if not verify_prodamus_signature(data, config.prodamus_secret_key, received_signature):
                log.warning("Prodamus webhook: неверная подпись")
                return web.Response(status=400, text="Invalid signature")

            return await _dispatch_prodamus_event(bot, session, data, config)
    except Exception:
        # Return HTTP 500 on unexpected DB/runtime failures so Prodamus retries delivery!
        log.exception("Prodamus webhook: внутренняя ошибка обработки")
        return web.Response(status=500, text="Internal error")


def setup_prodamus_webhooks(app: web.Application, bot):
    app["bot"] = bot
    app.router.add_post("/webhooks/prodamus", handle_prodamus_webhook)


async def process_prodamus_payment(payload: dict, bot=None) -> web.Response:
    """Direct programmatic entrypoint sharing the exact same processor as HTTP webhook."""
    data = dict(payload)
    async with async_session_maker() as session:
        config = await session.get(SubscriptionConfig, 1)
        return await _dispatch_prodamus_event(bot, session, data, config)
