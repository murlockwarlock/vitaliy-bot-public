"""
Subscription scheduler - проверка подписок, уведомления об истечении,
напоминания о продлении.
Запускается каждые 15 минут.
"""
import asyncio
import html
import logging
from datetime import datetime, timedelta, timezone
from sqlalchemy import select
from sqlalchemy.orm import selectinload
from aiogram import Bot
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton

from database import (
    async_session_maker,
    UserSubscription,
    SubscriptionPlan,
    SubscriptionConfig,
    User,
    PromoCode,
    get_all_admin_ids,
    DEFAULT_NOTIF_TRIAL_EXPIRING,
    DEFAULT_NOTIF_TRIAL_DISCOUNT,
    DEFAULT_NOTIF_TRIAL_FINISHED,
    DEFAULT_NOTIF_SUB_RENEWAL,
    DEFAULT_NOTIF_SUB_EXPIRED,
)
from time_utils import msk_now, format_msk
from subscription_notifications import (
    get_notification_text,
    normalize_msk_naive,
    send_deduplicated_notification,
    should_send_upcoming_charge_notification,
    was_notification_sent,
)

log = logging.getLogger("subscriptions")
plog = logging.getLogger("payments")
EXPIRATION_DEDUP_WINDOW = timedelta(hours=2)
MSK = timezone(timedelta(hours=3))


def _to_msk(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=MSK)
    return dt.astimezone(MSK)


def _format_msk(dt: datetime, fmt: str = "%d.%m.%Y %H:%M МСК") -> str:
    return _to_msk(dt).strftime(fmt)


def _format_user_ref(user: User, user_id: int) -> str:
    user_ref = html.escape(user.first_name or "")
    if user.username:
        user_ref += f" (@{html.escape(user.username)})"
    user_ref += f" [id=<code>{user_id}</code>]"
    return user_ref


async def _was_recent_notification_logged(
        recipient_id: int,
        key: str,
        now: datetime,
        window: timedelta | None = None,
) -> bool:
    return await was_notification_sent(
        recipient_id,
        key,
        now,
        window,
        session_maker=async_session_maker,
    )


async def _send_deduplicated_notification(
        bot: Bot,
        recipient_id: int,
        text: str,
        key: str,
        now: datetime,
        *,
        reply_markup=None,
        window: timedelta | None = None,
        check_allowed: bool = True,
) -> bool:
    return await send_deduplicated_notification(
        bot,
        recipient_id,
        text,
        key,
        now,
        reply_markup=reply_markup,
        window=window,
        source="subscription_scheduler",
        check_allowed=check_allowed,
        session_maker=async_session_maker,
        logger_obj=plog,
    )


async def check_subscriptions(bot: Bot, now: datetime | None = None):
    """Основная функция проверки подписок."""
    log.info("Running subscription check...")
    now = normalize_msk_naive(now)
    two_hours_later = now + timedelta(hours=2)
    lookback_cutoff = now - timedelta(days=30)
    notification_threshold = now - timedelta(hours=1, minutes=15)

    subscribe_kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="💳 Продлить доступ к программе", callback_data="show_subscription_info_from_chat")]
    ])

    async with async_session_maker() as session:
        config = await session.get(SubscriptionConfig, 1)
        if not config:
            return

        all_admin_ids = await get_all_admin_ids()

        stmt = select(UserSubscription).where(
            UserSubscription.end_date > lookback_cutoff
        ).options(
            selectinload(UserSubscription.plan).selectinload(SubscriptionPlan.upgrades_to_plan)
        )

        result = await session.execute(stmt)
        subscriptions = result.scalars().all()

        for sub in subscriptions:
            try:
                user = await session.get(User, sub.user_id, options=[
                    selectinload(User.promo_codes).selectinload(PromoCode.applicable_plans)])
                if not user:
                    continue

                user_ref = _format_user_ref(user, sub.user_id)
                sub_end = normalize_msk_naive(sub.end_date)
                end_marker = sub_end.strftime("%Y%m%d%H%M")

                message_text = None
                is_trial_promo = sub.plan_id is None and sub.payment_provider in ['Trial Promo', 'Trial Welcome']
                time_left = sub_end - now

                two_day_window_start = timedelta(days=2)
                two_day_window_end = timedelta(days=2, hours=1)
                one_day_window_start = timedelta(days=1)
                one_day_window_end = timedelta(days=1, hours=1)
                two_hour_window_start = timedelta(hours=2)
                two_hour_window_end = timedelta(hours=3)

                should_send = False
                reminder_bucket = None
                if two_day_window_start <= time_left < two_day_window_end:
                    should_send = True
                    reminder_bucket = "2d"
                elif one_day_window_start <= time_left < one_day_window_end:
                    should_send = True
                    reminder_bucket = "1d"
                elif two_hour_window_start <= time_left < two_hour_window_end:
                    should_send = True
                    reminder_bucket = "2h"

                date_str = format_msk(sub_end)

                if should_send:
                    if is_trial_promo:
                        discount = sub.discount_percent
                        remaining_seconds = time_left.total_seconds()
                        if remaining_seconds > 86400:
                            d_val = int(remaining_seconds // 86400)
                            time_display = f"{d_val} дн."
                        elif remaining_seconds > 3600:
                            h_val = int(remaining_seconds // 3600)
                            time_display = f"{h_val} ч."
                        else:
                            time_display = "менее часа"

                        if discount > 0:
                            message_text = await get_notification_text(
                                session,
                                "notif_trial_discount",
                                DEFAULT_NOTIF_TRIAL_DISCOUNT,
                                date=date_str,
                                time_left=time_display,
                                discount=discount,
                            )
                        else:
                            message_text = await get_notification_text(
                                session,
                                "notif_trial_expiring",
                                DEFAULT_NOTIF_TRIAL_EXPIRING,
                                date=date_str,
                                time_left=time_display,
                            )

                    elif sub.auto_renewal and sub.plan:
                        if sub.payment_provider == "Prodamus" and sub.prodamus_subscription_id:
                            message_text = None
                            should_send = False
                        else:
                            plan_to_charge = sub.plan.upgrades_to_plan if (
                                    sub.plan.is_trial and sub.plan.upgrades_to_plan) else sub.plan
                            if should_send_upcoming_charge_notification(sub.auto_renewal, sub.plan):
                                user_promos = user.promo_codes if user else []
                                current_discount = sub.discount_percent

                                best_promo = next((p for p in user_promos if not p.applies_to_all_plans and any(
                                    ap.id == plan_to_charge.id for ap in p.applicable_plans)), None)
                                if best_promo and best_promo.discount_percent > current_discount:
                                    current_discount = best_promo.discount_percent
                                elif not best_promo:
                                    global_promo = next((p for p in user_promos if p.applies_to_all_plans), None)
                                    if global_promo and global_promo.discount_percent > current_discount:
                                        current_discount = global_promo.discount_percent

                                price = plan_to_charge.price * (1 - current_discount / 100)
                                message_text = await get_notification_text(
                                    session,
                                    "notif_sub_renewal",
                                    DEFAULT_NOTIF_SUB_RENEWAL,
                                    date=date_str,
                                    plan_name=html.escape(plan_to_charge.name or ""),
                                    price=f"{price:.2f}",
                                )

                if message_text and reminder_bucket:
                    try:
                        reply_markup = subscribe_kb if is_trial_promo else None
                        reminder_key = f"sub_expiry_warn:{end_marker}:{reminder_bucket}"
                        await _send_deduplicated_notification(
                            bot,
                            sub.user_id,
                            message_text,
                            reminder_key,
                            now,
                            reply_markup=reply_markup,
                            window=None,
                        )
                    except Exception:
                        pass

                if sub_end <= two_hours_later:
                    if is_trial_promo:
                        should_notify_trial_finished = False
                        if sub.discount_percent > 0:
                            sub.discount_percent = 0
                            await session.commit()
                            if sub_end > notification_threshold:
                                should_notify_trial_finished = True
                        elif sub_end <= now and sub_end > notification_threshold:
                            should_notify_trial_finished = True

                        if should_notify_trial_finished:
                            try:
                                finished_text = await get_notification_text(
                                    session,
                                    "notif_trial_finished",
                                    DEFAULT_NOTIF_TRIAL_FINISHED,
                                    date=date_str,
                                )
                                await _send_deduplicated_notification(
                                    bot,
                                    sub.user_id,
                                    finished_text,
                                    f"sub_expired:{end_marker}",
                                    now,
                                    reply_markup=subscribe_kb,
                                    window=None,
                                )
                            except Exception:
                                pass
                        continue

                    if not sub.auto_renewal:
                        if sub_end <= now and sub_end > notification_threshold:
                            plan_name_exp = sub.plan.name if sub.plan else (sub.payment_provider or "Trial")
                            expired_text = await get_notification_text(
                                session,
                                "notif_sub_expired",
                                DEFAULT_NOTIF_SUB_EXPIRED,
                                plan_name=html.escape(plan_name_exp),
                                date=date_str,
                            )
                            try:
                                sent_to_user = await _send_deduplicated_notification(
                                    bot,
                                    sub.user_id,
                                    expired_text,
                                    f"sub_expired:{end_marker}",
                                    now,
                                    reply_markup=subscribe_kb,
                                    window=None,
                                )
                                if sent_to_user:
                                    plog.info(f"ИСТЕЧЕНИЕ | {user_ref} | {plan_name_exp}")
                            except Exception:
                                pass
                            if config and config.notifications_enabled:
                                admin_text = (
                                    f"⏰ Доступ к образовательной программе истек\n"
                                    f"Пользователь: {user_ref}\n"
                                    f"Тариф программы: {html.escape(plan_name_exp)}"
                                )
                                for admin_id in all_admin_ids:
                                    try:
                                        await _send_deduplicated_notification(
                                            bot,
                                            admin_id,
                                            admin_text,
                                            f"sub_expired_admin:{sub.id}:{end_marker}",
                                            now,
                                            window=None,
                                            check_allowed=False,
                                        )
                                    except Exception:
                                        pass
                        continue

            except Exception as e:
                log.error(f"Error checking sub {sub.id}: {e}")


async def subscription_scheduler_worker(bot: Bot):
    """Воркер, запускающий проверку подписок каждые 15 минут."""
    while True:
        try:
            await check_subscriptions(bot)
        except Exception as e:
            log.error(f"Subscription scheduler error: {e}")
        await asyncio.sleep(900)  # 15 минут
