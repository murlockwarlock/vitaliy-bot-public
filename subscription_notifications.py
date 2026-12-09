from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from sqlalchemy import delete, select, update
from sqlalchemy.exc import IntegrityError

import database
from crisis_safety import automatic_send_allowed
from database import Content, SubscriptionNotificationLog, User
from time_utils import msk_now

MSK = timezone(timedelta(hours=3))
STALE_SENDING_LEASE = timedelta(minutes=5)
log = logging.getLogger("subscriptions")


def get_target_plan(plan):
    if not plan:
        return None
    if getattr(plan, "is_trial", False) and getattr(plan, "upgrades_to_plan", None):
        return plan.upgrades_to_plan
    return plan


def should_send_upcoming_charge_notification(auto_renewal_enabled, plan):
    target_plan = get_target_plan(plan)
    if not auto_renewal_enabled or not target_plan:
        return False
    return bool(getattr(target_plan, "allow_auto_renewal", True))


def normalize_msk_naive(dt: datetime | None) -> datetime:
    """Normalize datetimes to naive Moscow time without double-shifting naive MSK values."""
    if dt is None:
        return msk_now()
    if dt.tzinfo is not None:
        return dt.astimezone(MSK).replace(tzinfo=None)
    return dt


def render_notification_template(
    custom_template: str | None,
    default_template: str,
    **values: object,
) -> str:
    """Render an admin-editable notification template safely without str.format crashes."""
    text = (custom_template or "").strip() or default_template
    for placeholder, raw_value in values.items():
        token = "{" + placeholder + "}"
        if token in text:
            text = text.replace(token, str(raw_value))
    return text


async def get_notification_text(
    session,
    key: str,
    default_template: str,
    **values: object,
) -> str:
    """Fetch a notification template from Content and render placeholders."""
    item = await session.get(Content, key)
    custom = item.text_content if item and item.text_content else None
    return render_notification_template(custom, default_template, **values)


async def send_html_with_fallback(
    bot: Any,
    chat_id: int,
    text: str,
    *,
    reply_markup=None,
) -> None:
    """Send message with HTML parse_mode, falling back to plain text on malformed admin HTML."""
    try:
        await bot.send_message(chat_id, text, reply_markup=reply_markup, parse_mode="HTML")
    except TelegramBadRequest as exc:
        err = str(exc).lower()
        if "parse entities" in err or "entity" in err or "can't parse" in err:
            await bot.send_message(chat_id, text, reply_markup=reply_markup, parse_mode=None)
        else:
            raise


async def was_notification_sent(
    recipient_id: int,
    key: str,
    now: datetime | None = None,
    window: timedelta | None = None,
    *,
    session_maker=None,
    include_blocked: bool = False,
) -> bool:
    """Return True only when delivery is confirmed ('sent', or 'blocked' if requested).

    In-flight 'sending' claims are intentionally never treated as confirmed delivery.
    """
    maker = session_maker or database.async_session_maker
    now_msk = normalize_msk_naive(now)
    allowed_statuses = ("sent", "blocked") if include_blocked else ("sent",)
    async with maker() as session:
        existing = await session.scalar(
            select(SubscriptionNotificationLog).where(
                SubscriptionNotificationLog.recipient_id == recipient_id,
                SubscriptionNotificationLog.notification_key == key,
                SubscriptionNotificationLog.status.in_(allowed_statuses),
            )
        )
        if not existing:
            return False
        if window is None:
            return True
        sent_at = normalize_msk_naive(existing.sent_at)
        return (now_msk - sent_at) <= window


async def _finalize_notification_slot(
    recipient_id: int,
    key: str,
    claim_token: str,
    *,
    status: str,
    finished_at: datetime,
    session_maker=None,
) -> None:
    maker = session_maker or database.async_session_maker
    try:
        async with maker() as session:
            await session.execute(
                update(SubscriptionNotificationLog)
                .where(
                    SubscriptionNotificationLog.recipient_id == recipient_id,
                    SubscriptionNotificationLog.notification_key == key,
                    SubscriptionNotificationLog.claim_token == claim_token,
                )
                .values(status=status, sent_at=finished_at)
            )
            await session.commit()
    except Exception:
        log.exception(
            "Failed to finalize notification slot recipient_id=%s key=%s status=%s",
            recipient_id,
            key,
            status,
        )


async def _release_notification_slot(
    recipient_id: int,
    key: str,
    claim_token: str,
    *,
    session_maker=None,
) -> None:
    maker = session_maker or database.async_session_maker
    try:
        async with maker() as session:
            await session.execute(
                delete(SubscriptionNotificationLog).where(
                    SubscriptionNotificationLog.recipient_id == recipient_id,
                    SubscriptionNotificationLog.notification_key == key,
                    SubscriptionNotificationLog.claim_token == claim_token,
                    SubscriptionNotificationLog.status == "sending",
                )
            )
            await session.commit()
    except Exception:
        log.exception("Failed to release notification slot recipient_id=%s key=%s", recipient_id, key)


async def _mark_user_blocked(recipient_id: int, *, session_maker=None) -> None:
    maker = session_maker or database.async_session_maker
    try:
        async with maker() as session:
            user = await session.get(User, recipient_id)
            if user and not user.is_blocked:
                user.is_blocked = True
                await session.commit()
    except Exception:
        log.exception("Failed to mark user blocked recipient_id=%s", recipient_id)


async def send_deduplicated_notification(
    bot: Any,
    recipient_id: int,
    text: str,
    key: str,
    now: datetime | None = None,
    *,
    reply_markup=None,
    window: timedelta | None = None,
    stale_claim_after: timedelta = STALE_SENDING_LEASE,
    source: str = "subscription_scheduler",
    check_allowed: bool = True,
    session_maker=None,
    logger_obj=None,
) -> bool:
    """Atomically claim (recipient_id, key) as 'sending', deliver, then confirm as 'sent'.

    Stale 'sending' claims left behind by a crashed process are atomically reclaimed
    after ``stale_claim_after`` without allowing duplicate concurrent recovery.
    """
    maker = session_maker or database.async_session_maker
    now_msk = normalize_msk_naive(now)
    claim_token = uuid.uuid4().hex

    async with maker() as session:
        if check_allowed and not await automatic_send_allowed(session, recipient_id, source):
            return False

        existing = await session.scalar(
            select(SubscriptionNotificationLog).where(
                SubscriptionNotificationLog.recipient_id == recipient_id,
                SubscriptionNotificationLog.notification_key == key,
            )
        )
        if existing is not None:
            existing_ts = normalize_msk_naive(existing.sent_at)
            if existing.status == "sending":
                stale_cutoff = now_msk - stale_claim_after
                if existing_ts > stale_cutoff:
                    # Another worker is actively sending right now.
                    return False
                reclaimed = await session.execute(
                    update(SubscriptionNotificationLog)
                    .where(
                        SubscriptionNotificationLog.id == existing.id,
                        SubscriptionNotificationLog.status == "sending",
                        SubscriptionNotificationLog.sent_at <= stale_cutoff,
                    )
                    .values(
                        status="sending",
                        claim_token=claim_token,
                        sent_at=now_msk,
                    )
                )
                await session.commit()
                if not reclaimed.rowcount:
                    return False
            else:
                # Terminal 'sent' / 'blocked' record.
                if window is None or (now_msk - existing_ts) <= window:
                    return False
                renewed = await session.execute(
                    update(SubscriptionNotificationLog)
                    .where(
                        SubscriptionNotificationLog.id == existing.id,
                        SubscriptionNotificationLog.status.in_(("sent", "blocked")),
                        SubscriptionNotificationLog.sent_at < (now_msk - window),
                    )
                    .values(
                        status="sending",
                        claim_token=claim_token,
                        sent_at=now_msk,
                    )
                )
                await session.commit()
                if not renewed.rowcount:
                    return False
        else:
            session.add(
                SubscriptionNotificationLog(
                    recipient_id=recipient_id,
                    notification_key=key,
                    status="sending",
                    claim_token=claim_token,
                    sent_at=now_msk,
                )
            )
            try:
                await session.commit()
            except IntegrityError:
                await session.rollback()
                return False

    try:
        await send_html_with_fallback(bot, recipient_id, text, reply_markup=reply_markup)
    except TelegramRetryAfter as exc:
        if exc.retry_after <= 30:
            await asyncio.sleep(exc.retry_after)
            if check_allowed:
                async with maker() as session:
                    if not await automatic_send_allowed(session, recipient_id, source):
                        await _release_notification_slot(recipient_id, key, claim_token, session_maker=maker)
                        return False
            try:
                await send_html_with_fallback(bot, recipient_id, text, reply_markup=reply_markup)
            except TelegramForbiddenError:
                if check_allowed:
                    await _mark_user_blocked(recipient_id, session_maker=maker)
                await _finalize_notification_slot(
                    recipient_id,
                    key,
                    claim_token,
                    status="blocked",
                    finished_at=now_msk,
                    session_maker=maker,
                )
                return False
            except Exception:
                await _release_notification_slot(recipient_id, key, claim_token, session_maker=maker)
                return False
        else:
            await _release_notification_slot(recipient_id, key, claim_token, session_maker=maker)
            return False
    except TelegramForbiddenError:
        # Finalize as 'blocked' so we don't keep retrying a blocked user every 15 minutes.
        if check_allowed:
            await _mark_user_blocked(recipient_id, session_maker=maker)
        await _finalize_notification_slot(
            recipient_id,
            key,
            claim_token,
            status="blocked",
            finished_at=now_msk,
            session_maker=maker,
        )
        return False
    except Exception:
        # Transient delivery failure: release our 'sending' claim so the next run can retry.
        await _release_notification_slot(recipient_id, key, claim_token, session_maker=maker)
        return False

    await _finalize_notification_slot(
        recipient_id,
        key,
        claim_token,
        status="sent",
        finished_at=now_msk,
        session_maker=maker,
    )
    if logger_obj is not None:
        logger_obj.info(f"NOTIFY_SENT | recipient_id={recipient_id} | key={key}")
    return True
