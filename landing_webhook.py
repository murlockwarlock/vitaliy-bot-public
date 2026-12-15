import asyncio
import hmac
import html
import json

from aiohttp import web
from sqlalchemy import select, update, func
from sqlalchemy.exc import IntegrityError

from config import OWNER_IDS
from database import (
    BotConfig,
    FunnelLanding,
    LandingNotificationClaim,
    SubscriptionConfig,
    User,
    async_session_maker,
    get_all_admin_ids,
)
from funnel import register_event
from logging_config import get_logger
from payment_integrity import (
    record_reconciliation_event,
    redact_payment_payload,
    to_float,
    to_int,
)
from prodamus_webhooks import setup_prodamus_webhooks
from time_utils import msk_now

logger = get_logger("webhook")
payments_logger = get_logger("payments")

# Глобальная переменная для хранения текущего секрета (обновляется из БД)
_current_secret = ""


def _normalize_status(value: str | None) -> str:
    raw = (value or "").strip().lower()
    if raw in {"paid", "payed", "success", "succeeded", "completed"}:
        return "paid"
    if raw in {"form_filled", "anketa_submitted", "form_submitted", "anketa_filled"}:
        return "form_submitted"
    if raw in {"opened", "pending", "new", "payment_waiting", "in_work"}:
        return "opened"
    if raw in {"failed", "cancelled", "canceled", "false_order"}:
        return "failed"
    if raw in {"returned", "refunded", "refund"}:
        return "refunded"
    if raw in {"part_payed", "partial"}:
        return "partial"
    return "opened"


def _resolve_next_landing_status(current_status: str | None, incoming_status: str) -> str:
    """Protect finalized landing statuses against out-of-order regression."""
    cur = (current_status or "").strip().lower()
    if cur == "paid" and incoming_status in {"opened", "form_submitted", "failed", "partial"}:
        return "paid"
    if cur == "refunded" and incoming_status in {"opened", "form_submitted", "failed", "partial", "paid"}:
        return "refunded"
    if cur == "form_submitted" and incoming_status == "opened":
        return "form_submitted"
    return incoming_status


async def _handle_payment_update(request: web.Request):
    if not _current_secret:
        return web.json_response({"ok": False, "error": "webhook secret is not configured"}, status=503)

    secret = request.match_info.get("secret", "")
    if not hmac.compare_digest(str(secret), str(_current_secret)):
        return web.json_response({"ok": False, "error": "forbidden"}, status=403)

    # GetCourse может слать form-urlencoded или JSON
    content_type = request.content_type or ""
    try:
        if "json" in content_type:
            payload = await request.json()
            if not isinstance(payload, dict):
                return web.json_response({"ok": False, "error": "invalid payload"}, status=400)
        else:
            form = await request.post()
            payload = dict(form)
    except Exception:
        return web.json_response({"ok": False, "error": "invalid payload"}, status=400)

    result = await handle_incoming_webhook(payload, request.app["bot"])
    status_code = 200 if result.get("ok", True) else 500
    return web.json_response(result, status=status_code)


async def handle_incoming_webhook(payload: dict, bot) -> dict:
    token = str(
        payload.get("landing_token")
        or payload.get("token")
        or payload.get("deal_number")
        or payload.get("offer_code")
        or ""
    ).strip()

    status = _normalize_status(payload.get("status") or payload.get("deal_status") or payload.get("event"))
    logger.info(
        "Landing webhook received: token=%s status=%s payload=%s",
        token,
        status,
        redact_payment_payload(payload),
    )

    raw_user_id = payload.get("user_id") or payload.get("bot_uid") or payload.get("tg_user_id")
    parsed_user_id = to_int(raw_user_id)
    if parsed_user_id is not None and parsed_user_id <= 0:
        parsed_user_id = None

    ext_payment_id = str(
        payload.get("payment_id")
        or payload.get("deal_id")
        or payload.get("deal_number")
        or payload.get("order_id")
        or payload.get("id")
        or ""
    ).strip()

    raw_amount = payload.get("amount") or payload.get("deal_cost")
    parsed_amount_float = to_float(raw_amount)
    parsed_amount_int = int(round(parsed_amount_float)) if parsed_amount_float is not None else None
    currency_str = str(payload.get("currency") or payload.get("deal_currency") or "RUB").strip().upper() or "RUB"

    gc_name = payload.get("name") or payload.get("user_name")
    if not gc_name:
        first = payload.get("first_name") or ""
        last = payload.get("last_name") or ""
        gc_name = f"{first} {last}".strip() or None
    customer_email = payload.get("email") or payload.get("user_email")
    customer_phone = payload.get("phone") or payload.get("user_phone")

    landing_id = None
    unmatched_reason = None
    for _ in range(5):
        async with async_session_maker() as session:
            landing = None
            if token:
                landing = await session.scalar(select(FunnelLanding).where(FunnelLanding.token == token))
            elif parsed_user_id is not None:
                landing = await session.scalar(
                    select(FunnelLanding)
                    .where(FunnelLanding.user_id == parsed_user_id)
                    .order_by(FunnelLanding.id.desc())
                )

            if not landing:
                if parsed_user_id is None:
                    unmatched_reason = "missing_user_id"
                    break
                landing = FunnelLanding(
                    token=token or f"auto_{int(msk_now().timestamp() * 1000)}_{parsed_user_id}",
                    user_id=parsed_user_id,
                )
                session.add(landing)
                try:
                    await session.commit()
                    landing_id = landing.id
                    break
                except IntegrityError:
                    await session.rollback()
                    # Check whether failure was a token race or a missing user FK (e.g. PostgreSQL)
                    if token:
                        existing = await session.scalar(
                            select(FunnelLanding).where(FunnelLanding.token == token)
                        )
                        if existing:
                            landing_id = existing.id
                            break
                    existing_user = await session.get(User, parsed_user_id)
                    if not existing_user:
                        unmatched_reason = "unknown_user_fk"
                        break
                    continue
            else:
                landing_id = landing.id
                break

    if not landing_id:
        dedup_ident = ext_payment_id or token or f"{status}:{parsed_user_id or 'none'}:{parsed_amount_int or 0}"
        async with async_session_maker() as session:
            await record_reconciliation_event(
                session,
                provider="landing",
                issue_type="landing_unmatched_user",
                event_dedup_key=f"landing:unmatched:{status}:{dedup_ident}",
                user_id=parsed_user_id,
                provider_payment_id=ext_payment_id or None,
                merchant_order_num=token or None,
                amount=parsed_amount_float,
                currency=currency_str,
                details=f"reason={unmatched_reason or 'landing_resolve_failed'} status={status}",
                payload=payload,
            )
            await session.commit()

        status_labels = {
            "paid": "Оплата",
            "refunded": "Возврат",
            "form_submitted": "Заполнена анкета",
            "created": "Создана заявка",
        }
        reason_labels = {
            "missing_user_id": "в уведомлении с лендинга не передан клиент (нет Telegram ID и токена сделки)",
            "unknown_user_fk": "указанный клиент не найден в базе бота",
            "landing_resolve_failed": "не удалось найти или создать связанную сделку",
        }
        status_ru = status_labels.get(str(status or "").strip().lower(), "Событие")
        reason_ru = reason_labels.get(str(unmatched_reason or "").strip(), "не удалось автоматически сопоставить клиента")

        admin_ids = await get_all_admin_ids()
        for aid in admin_ids:
            try:
                await bot.send_message(
                    aid,
                    "⚠️ <b>Несопоставленное событие с лендинга</b>\n\n"
                    f"<b>Что произошло:</b> Получено событие «{html.escape(status_ru)}», но {html.escape(reason_ru)}.\n"
                    f"• Сумма: {parsed_amount_int or 0} {html.escape(currency_str)}\n"
                    f"• Клиент ID: <code>{html.escape(str(parsed_user_id or 'не указан'))}</code>\n"
                    f"• Номер платежа: <code>{html.escape(ext_payment_id or '—')}</code>\n\n"
                    "<b>Последствия:</b> Данные сохранены в очереди сверки, автоматически ничего не активировалось.\n"
                    "<b>Что делать:</b> Откройте «Подписки и оплата → Сверка платежей» и проверьте событие.",
                    parse_mode="HTML",
                )
            except Exception:
                logger.exception("Failed to notify admin %s about unmatched landing webhook", aid)

        payments_logger.warning(
            "Landing webhook unmatched: status=%s reason=%s user_id=%s token=%s payment_id=%s",
            status,
            unmatched_reason,
            parsed_user_id,
            token or "-",
            ext_payment_id or "-",
        )
        return {"ok": True, "status": status, "unmatched": True}

    async with async_session_maker() as session:
        landing = await session.get(FunnelLanding, landing_id)
        if not landing:
            return {"ok": False, "error": "landing_not_found"}

        prev_status = landing.status
        effective_status = _resolve_next_landing_status(prev_status, status)
        landing.status = effective_status
        landing.external_payment_id = ext_payment_id or landing.external_payment_id
        landing.customer_name = gc_name or landing.customer_name
        landing.customer_email = customer_email or landing.customer_email
        landing.customer_phone = customer_phone or landing.customer_phone

        if parsed_amount_int is not None:
            landing.amount = parsed_amount_int

        landing.currency = payload.get("currency") or payload.get("deal_currency") or landing.currency
        landing.last_payload = json.dumps(redact_payment_payload(payload), ensure_ascii=False)
        analytics_payload = json.dumps(
            {
                "landing_id": landing.id,
                "landing_token": landing.token,
                "status": effective_status,
                "incoming_status": status,
            },
            ensure_ascii=False,
        )

        from funnel import deactivate_funnel

        user = await session.get(User, landing.user_id) if landing.user_id else None

        claim_event = None
        late_paid_after_refund = False
        if status == "paid" and prev_status == "refunded":
            late_paid_after_refund = True
            await record_reconciliation_event(
                session,
                provider="landing",
                issue_type="late_success_after_refund_review",
                event_dedup_key=f"landing:late_paid_after_refund:{landing.token}:{ext_payment_id or landing.id}",
                user_id=landing.user_id or None,
                provider_payment_id=ext_payment_id or None,
                merchant_order_num=landing.token,
                amount=float(landing.amount or 0),
                currency=landing.currency or "RUB",
                details="Получено повторное уведомление об оплате с лендинга по уже возвращённой сделке. Статус «возврат» сохранён.",
                payload=payload,
            )
            await register_event(
                session,
                landing.user_id,
                "landing_payment",
                "landing_late_paid_after_refund",
                meditation_id=landing.meditation_id,
                payload=analytics_payload,
            )
        elif status == "paid":
            if not landing.paid_at:
                landing.paid_at = msk_now()
            if landing.user_id and user:
                await deactivate_funnel(session, landing.user_id, "paid", completed=True)
            if not user:
                await record_reconciliation_event(
                    session,
                    provider="landing",
                    issue_type="landing_unmatched_user",
                    event_dedup_key=f"landing:unmatched_paid:{landing.token}:{ext_payment_id or landing.id}",
                    user_id=landing.user_id or None,
                    provider_payment_id=ext_payment_id or None,
                    merchant_order_num=landing.token,
                    amount=float(landing.amount or 0),
                    currency=landing.currency or "RUB",
                    details="Оплата с лендинга получена для пользователя, отсутствующего в таблице users.",
                    payload=payload,
                )
            if not landing.paid_notified:
                claim_event = "paid"

            await register_event(
                session,
                landing.user_id,
                "landing_payment",
                "landing_paid",
                meditation_id=landing.meditation_id,
                payload=analytics_payload,
            )
        elif status == "form_submitted":
            if landing.user_id and user:
                await deactivate_funnel(session, landing.user_id, "form_submitted", completed=True)
            if not landing.form_notified and prev_status != "paid":
                claim_event = "form_submitted"

            await register_event(
                session,
                landing.user_id,
                "landing_payment",
                "landing_form_submitted",
                meditation_id=landing.meditation_id,
                payload=analytics_payload,
            )
        elif status == "refunded":
            await record_reconciliation_event(
                session,
                provider="landing",
                issue_type="landing_refund_notice",
                event_dedup_key=f"landing:refund:{landing.token}:{ext_payment_id or landing.id}",
                user_id=landing.user_id or None,
                provider_payment_id=ext_payment_id or None,
                merchant_order_num=landing.token,
                amount=float(landing.amount or 0),
                currency=landing.currency or "RUB",
                details="Получен webhook о возврате оплаты с лендинга.",
                payload=payload,
            )
            await register_event(
                session,
                landing.user_id,
                "landing_payment",
                "landing_refunded",
                meditation_id=landing.meditation_id,
                payload=analytics_payload,
            )
        else:
            await register_event(
                session,
                landing.user_id,
                "landing_payment",
                f"landing_{status}",
                meditation_id=landing.meditation_id,
                payload=analytics_payload,
            )

        username_str = f"@{user.username}" if (user and user.username) else "не указан"
        tg_id_str = str(landing.user_id) if landing.user_id else "не указан"
        user_name_str = landing.customer_name or (user.first_name if user else None) or "не указано"

        await session.commit()
        landing_id = landing.id
        landing_user_id = landing.user_id
        landing_amount = landing.amount
        landing_currency = landing.currency
        landing_customer_phone = landing.customer_phone
        landing_customer_email = landing.customer_email
        landing_token = landing.token
        landing_ext_payment_id = landing.external_payment_id

    admin_ids = await get_all_admin_ids()

    async def _deliver_to_recipient(
        recipient_type: str,
        recipient_id: int,
        send_coro_fn,
    ) -> bool:
        now = msk_now()
        claim_id = None
        async with async_session_maker() as session:
            claim = await session.scalar(
                select(LandingNotificationClaim).where(
                    LandingNotificationClaim.landing_id == landing_id,
                    LandingNotificationClaim.event_type == claim_event,
                    LandingNotificationClaim.recipient_type == recipient_type,
                    LandingNotificationClaim.recipient_id == recipient_id,
                )
            )
            if claim:
                if claim.status == "delivered":
                    return True
                # Check lease expiry (60 seconds)
                if claim.claimed_at and (now - claim.claimed_at).total_seconds() < 60:
                    for _ in range(4):
                        await asyncio.sleep(0.5)
                        async with async_session_maker() as check_session:
                            c = await check_session.get(LandingNotificationClaim, claim.id)
                            if c and c.status == "delivered":
                                return True
                    return False
                # Stale lease recovery: CAS takeover
                res = await session.execute(
                    update(LandingNotificationClaim)
                    .where(
                        LandingNotificationClaim.id == claim.id,
                        LandingNotificationClaim.claimed_at == claim.claimed_at,
                        LandingNotificationClaim.status != "delivered",
                    )
                    .values(claimed_at=now, status="claimed")
                )
                if res.rowcount == 0:
                    return False
                await session.commit()
                claim_id = claim.id
            else:
                new_claim = LandingNotificationClaim(
                    landing_id=landing_id,
                    event_type=claim_event,
                    recipient_type=recipient_type,
                    recipient_id=recipient_id,
                    status="claimed",
                    claimed_at=now,
                )
                session.add(new_claim)
                try:
                    await session.commit()
                    claim_id = new_claim.id
                except Exception:
                    await session.rollback()
                    return False

        # Attempt delivery
        delivery_ok = False
        try:
            await send_coro_fn()
            delivery_ok = True
        except Exception:
            logger.exception(
                "Failed delivery for landing_id=%s event=%s recipient_type=%s recipient_id=%s",
                landing_id, claim_event, recipient_type, recipient_id,
            )

        # Finalize or release claim
        async with async_session_maker() as session:
            if claim_id:
                c = await session.get(LandingNotificationClaim, claim_id)
                if c:
                    if delivery_ok:
                        c.status = "delivered"
                        c.delivered_at = msk_now()
                        await session.commit()
                        return True
                    else:
                        await session.delete(c)
                        await session.commit()
                        return False
            return delivery_ok

    safe_name = html.escape(str(user_name_str))
    safe_phone = html.escape(str(landing_customer_phone or "не указан"))
    safe_email = html.escape(str(landing_customer_email or "не указан"))
    safe_username = html.escape(str(username_str))
    safe_tg_id = html.escape(str(tg_id_str))
    safe_token = html.escape(str(landing_token or ""))
    safe_ext_id = html.escape(str(landing_ext_payment_id or "не указан"))
    safe_currency = html.escape(str(landing_currency or "RUB"))

    if late_paid_after_refund:
        for aid in admin_ids:
            try:
                await bot.send_message(
                    aid,
                    "⚠️ <b>Повторное уведомление об оплате с лендинга после возврата</b>\n\n"
                    f"Сделка: <code>{safe_token}</code>\n"
                    f"Клиент: {safe_name} (ID: <code>{safe_tg_id}</code>)\n"
                    f"Сумма: {landing_amount or 0} {safe_currency}\n\n"
                    "Статус сделки оставлен «возврат», повторный учёт в выручке заблокирован.",
                    parse_mode="HTML",
                )
            except Exception:
                logger.exception("Failed to notify admin %s about late paid after refund on landing", aid)

    if claim_event == "paid":
        recipients = []
        if landing_user_id:
            async def _send_customer():
                await bot.send_message(
                    landing_user_id,
                    "✅ Оплата за образовательную программу успешно получена! Спасибо.\n\nСкоро с тобой свяжутся или придёт подтверждение с деталями.",
                )
            recipients.append(("customer", landing_user_id, _send_customer))

        for admin_id in admin_ids:
            async def _send_admin(aid=admin_id):
                await bot.send_message(
                    aid,
                    f"💰 <b>Новая оплата с лендинга!</b>\n\n"
                    f"Событие: <code>paid</code>\n"
                    f"Сумма: {landing_amount or 0} {safe_currency}\n"
                    f"Имя: {safe_name}\n"
                    f"Телефон: {safe_phone}\n"
                    f"Email: {safe_email}\n"
                    f"@username: {safe_username}\n"
                    f"Telegram ID: <code>{safe_tg_id}</code>\n"
                    f"Токен лендинга: <code>{safe_token}</code>\n"
                    f"Payment ID: {safe_ext_id}",
                    parse_mode="HTML",
                )
            recipients.append(("admin", admin_id, _send_admin))

        for r_type, r_id, s_func in recipients:
            await _deliver_to_recipient(r_type, r_id, s_func)

        async with async_session_maker() as session:
            expected_recipients = len(recipients)
            delivered_count = await session.scalar(
                select(func.count(LandingNotificationClaim.id)).where(
                    LandingNotificationClaim.landing_id == landing_id,
                    LandingNotificationClaim.event_type == "paid",
                    LandingNotificationClaim.status == "delivered",
                )
            ) or 0
            if delivered_count >= expected_recipients:
                land = await session.get(FunnelLanding, landing_id)
                if land:
                    land.paid_notified = True
                    await session.commit()
                payments_logger.info(
                    "Landing payment success: user_id=%s token=%s payment_id=%s amount=%s currency=%s",
                    landing_user_id, landing_token, landing_ext_payment_id or "-", landing_amount, landing_currency
                )

    elif claim_event == "form_submitted":
        recipients = []
        if landing_user_id:
            async def _send_customer_form():
                await bot.send_message(
                    landing_user_id,
                    "📋 <b>Твоя анкета успешно принята!</b>\n\nСкоро мы свяжемся с тобой для уточнения деталей стратегической сессии.",
                    parse_mode="HTML",
                )
            recipients.append(("customer", landing_user_id, _send_customer_form))

        for admin_id in admin_ids:
            async def _send_admin_form(aid=admin_id):
                await bot.send_message(
                    aid,
                    f"📋 <b>Заполнена анкета на сессию!</b>\n\n"
                    f"Событие: <code>form_submitted</code>\n"
                    f"Имя: {safe_name}\n"
                    f"Телефон: {safe_phone}\n"
                    f"Email: {safe_email}\n"
                    f"@username: {safe_username}\n"
                    f"Telegram ID: <code>{safe_tg_id}</code>\n"
                    f"Токен лендинга: <code>{safe_token}</code>",
                    parse_mode="HTML",
                )
            recipients.append(("admin", admin_id, _send_admin_form))

        for r_type, r_id, s_func in recipients:
            await _deliver_to_recipient(r_type, r_id, s_func)

        async with async_session_maker() as session:
            expected_recipients = len(recipients)
            delivered_count = await session.scalar(
                select(func.count(LandingNotificationClaim.id)).where(
                    LandingNotificationClaim.landing_id == landing_id,
                    LandingNotificationClaim.event_type == "form_submitted",
                    LandingNotificationClaim.status == "delivered",
                )
            ) or 0
            if delivered_count >= expected_recipients:
                land = await session.get(FunnelLanding, landing_id)
                if land:
                    land.form_notified = True
                    await session.commit()

    return {"ok": True, "status": effective_status}


async def _should_start_webhook_server() -> tuple[bool, str, int]:
    async with async_session_maker() as session:
        conf = await session.get(BotConfig, 1)
        sub_conf = await session.get(SubscriptionConfig, 1)

    landing_active = bool(conf and conf.webhook_enabled and conf.webhook_secret)
    prodamus_active = bool(sub_conf and (sub_conf.prodamus_secret_key or sub_conf.prodamus_url))
    secret = (conf.webhook_secret or "") if landing_active else ""
    port = (conf.webhook_port if conf and conf.webhook_port else 8081)
    return (landing_active or prodamus_active), secret, port


async def _alert_admins_webhook_server_failure(bot, port: int, exc: Exception) -> bool:
    if bot is None:
        return False
    try:
        admin_ids = await get_all_admin_ids()
    except Exception:
        admin_ids = list(OWNER_IDS)
    from error_reporting import format_admin_alert_card
    is_port_busy = isinstance(exc, OSError) and getattr(exc, "errno", None) in {98, 48}
    if is_port_busy:
        what_happened = f"Не удалось запустить сервер приёма платежей — порт {port} уже занят другим процессом."
    else:
        what_happened = f"Не удалось запустить сервер приёма платежей (порт {port}). Подробности записаны в логи."
    msg = format_admin_alert_card(
        icon="🚨",
        title="Сбой запуска сервера приёма платежей",
        operation="Сервер приёма платежей (Prodamus / лендинг)",
        what_happened=what_happened,
        consequence="Пока сервер не запущен, уведомления об оплатах Prodamus и с лендинга не принимаются. Бот автоматически повторяет попытки запуска.",
        action="Если через несколько минут не придёт сообщение о восстановлении — проверьте настройки порта и передайте разработчику логи сервера.",
        tech_lines_html=[f"Порт: <code>{port}</code>"],
        tech_header="Для диагностики:",
    )
    delivered = 0
    for aid in set(admin_ids):
        try:
            await bot.send_message(aid, msg, parse_mode="HTML")
            delivered += 1
        except Exception:
            pass
    return delivered > 0


async def _alert_admins_webhook_server_recovered(bot, port: int, downtime_seconds: float) -> bool:
    if bot is None:
        return False
    try:
        admin_ids = await get_all_admin_ids()
    except Exception:
        admin_ids = list(OWNER_IDS)
    from error_reporting import format_admin_alert_card, format_age
    msg = format_admin_alert_card(
        icon="✅",
        title="Сервер приёма платежей восстановил работу",
        operation="Сервер приёма платежей (Prodamus / лендинг)",
        what_happened=f"Сервер приёма платежей успешно запущен на порту {port}.",
        consequence="Уведомления об оплатах Prodamus и с лендинга снова принимаются в штатном режиме.",
        action="Вмешательство администратора не требуется.",
        tech_lines_html=[f"Порт: <code>{port}</code> | Длительность сбоя: <code>{html.escape(format_age(downtime_seconds))}</code>"],
        tech_header="Для диагностики:",
    )
    delivered = 0
    for aid in set(admin_ids):
        try:
            await bot.send_message(aid, msg, parse_mode="HTML")
            delivered += 1
        except Exception:
            pass
    return delivered > 0


async def run_landing_webhook_server(bot):
    global _current_secret

    backoff_seconds = 5
    last_alert_at = None
    first_failure_at = None

    while True:
        runner = None
        try:
            should_start, secret, port = await _should_start_webhook_server()
            while not should_start:
                logger.info(
                    "Webhook HTTP server waiting for configuration "
                    "(включите Webhook лендинга или настройте Prodamus в админке)"
                )
                await asyncio.sleep(60)
                should_start, secret, port = await _should_start_webhook_server()

            _current_secret = secret

            app = web.Application()
            app["bot"] = bot
            app.router.add_post("/webhook/landing-payment/{secret}", _handle_payment_update)
            setup_prodamus_webhooks(app, bot)

            runner = web.AppRunner(app)
            await runner.setup()
            site = web.TCPSite(runner, "0.0.0.0", port)
            await site.start()

            backoff_seconds = 5
            if last_alert_at is not None:
                downtime_sec = (msk_now() - (first_failure_at or last_alert_at)).total_seconds()
                try:
                    await _alert_admins_webhook_server_recovered(bot, port, downtime_sec)
                except Exception:
                    pass
                last_alert_at = None
            first_failure_at = None
            logger.info(
                "Webhook HTTP server listening on http://0.0.0.0:%s "
                "(landing=/webhook/landing-payment/{secret}, prodamus=/webhooks/prodamus)",
                port,
            )

            while True:
                # Периодически обновляем секрет из БД (на случай смены через админку)
                await asyncio.sleep(60)
                try:
                    async with async_session_maker() as session:
                        conf = await session.get(BotConfig, 1)
                        if conf and conf.webhook_enabled and conf.webhook_secret:
                            _current_secret = conf.webhook_secret
                        else:
                            _current_secret = ""
                except Exception:
                    logger.exception("Error refreshing webhook secret from DB")
        except asyncio.CancelledError:
            if runner is not None:
                try:
                    await runner.cleanup()
                except Exception:
                    pass
            raise
        except Exception as exc:
            logger.exception("Webhook HTTP server error; retrying in %ss", backoff_seconds)
            if runner is not None:
                try:
                    await runner.cleanup()
                except Exception:
                    pass
            now = msk_now()
            if first_failure_at is None:
                first_failure_at = now
            if last_alert_at is None or (now - last_alert_at).total_seconds() >= 600:
                try:
                    failed_port = locals().get("port", 8081)
                    if await _alert_admins_webhook_server_failure(bot, failed_port, exc):
                        last_alert_at = now
                except Exception:
                    pass
            await asyncio.sleep(backoff_seconds)
            backoff_seconds = min(backoff_seconds * 2, 60)
