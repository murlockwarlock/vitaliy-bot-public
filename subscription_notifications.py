from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from sqlalchemy import delete, select
from sqlalchemy.exc import IntegrityError

import database
from crisis_safety import automatic_send_allowed
from database import Content, SubscriptionNotificationLog, User
from time_utils import msk_now

MSK = timezone(timedelta(hours=3))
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
) -> bool:
    """Check whether a notification with (recipient_id, key) was already sent (within window, if given)."""
    maker = session_maker or database.async_session_maker
    now_msk = normalize_msk_naive(now)
    async with maker() as session:
        existing = await session.scalar(
            select(SubscriptionNotificationLog).where(
                SubscriptionNotificationLog.recipient_id == recipient_id,
                SubscriptionNotificationLog.notification_key == key,
            )
        )
        if not existing:
            return False
        if window is None:
            return True
        sent_at = normalize_msk_naive(existing.sent_at)
        return (now_msk - sent_at) <= window


async def _release_notification_slot(
    recipient_id: int,
    key: str,
    claimed_at: datetime,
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
                    SubscriptionNotificationLog.sent_at == claimed_at,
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
    source: str = "subscription_scheduler",
    check_allowed: bool = True,
    session_maker=None,
    logger_obj=None,
) -> bool:
    """Atomically claim (recipient_id, key) in DB and send the notification at most once."""
    maker = session_maker or database.async_session_maker
    now_msk = normalize_msk_naive(now)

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
            if window is None:
                return False
            if (now_msk - normalize_msk_naive(existing.sent_at)) <= window:
                return False
            await session.execute(
                delete(SubscriptionNotificationLog).where(
                    SubscriptionNotificationLog.recipient_id == recipient_id,
                    SubscriptionNotificationLog.notification_key == key,
                    SubscriptionNotificationLog.sent_at < (now_msk - window),
                )
            )

        session.add(
            SubscriptionNotificationLog(
                recipient_id=recipient_id,
                notification_key=key,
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
                        await _release_notification_slot(recipient_id, key, now_msk, session_maker=maker)
                        return False
            try:
                await send_html_with_fallback(bot, recipient_id, text, reply_markup=reply_markup)
            except TelegramForbiddenError:
                if check_allowed:
                    await _mark_user_blocked(recipient_id, session_maker=maker)
                return False
            except Exception:
                await _release_notification_slot(recipient_id, key, now_msk, session_maker=maker)
                return False
        else:
            await _release_notification_slot(recipient_id, key, now_msk, session_maker=maker)
            return False
    except TelegramForbiddenError:
        # Keep the dedup claim so we don't keep retrying a blocked user every 15 minutes.
        if check_allowed:
            await _mark_user_blocked(recipient_id, session_maker=maker)
        return False
    except Exception:
        # Transient delivery failure: release claim so the next scheduler run can retry.
        await _release_notification_slot(recipient_id, key, now_msk, session_maker=maker)
        return False

    if logger_obj is not None:
        logger_obj.info(f"NOTIFY_SENT | recipient_id={recipient_id} | key={key}")
    return True
