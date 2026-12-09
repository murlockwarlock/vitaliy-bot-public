from __future__ import annotations

import asyncio
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
    TelegramServerError,
)
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.methods import EditMessageText, SendMessage
from sqlalchemy import delete, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

import background_worker
import handlers
import keyboards as kb
import prodamus_webhooks
import subscription_scheduler
from admin_roles import AdminRole
from config import OWNER_IDS
from database import (
    Base,
    Content,
    DEFAULT_HABIT_BROKEN_STREAK_MESSAGE,
    DEFAULT_NOTIF_LOW_BALANCE,
    DEFAULT_NOTIF_SUB_EXPIRED,
    DEFAULT_NOTIF_SUB_EXPIRING,
    DEFAULT_NOTIF_SUB_RENEWAL,
    DEFAULT_NOTIF_TRIAL_DISCOUNT,
    DEFAULT_NOTIF_TRIAL_EXPIRING,
    DEFAULT_NOTIF_TRIAL_FINISHED,
    Habit,
    HabitConfig,
    PaymentConfig,
    SubscriptionConfig,
    SubscriptionNotificationLog,
    SubscriptionPlan,
    User,
    UserSubscription,
    _ensure_sqlite_compat_schema,
    async_session_maker,
    init_db,
    run_data_migrations,
)


def _extract_callbacks(markup) -> list[str]:
    return [
        btn.callback_data
        for row in markup.inline_keyboard
        for btn in row
        if btn.callback_data
    ]


class NotificationsAndBrokenStreakTests(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await init_db()
        self.storage = MemoryStorage()
        async with async_session_maker() as session:
            await session.execute(delete(SubscriptionNotificationLog))
            await session.execute(delete(UserSubscription))
            await session.execute(delete(SubscriptionPlan))
            await session.execute(delete(Habit).where(Habit.user_id.is_not(None)))
            await session.execute(delete(User))

            p_cfg = await session.get(PaymentConfig, 1)
            if p_cfg:
                p_cfg.mode = "subscription"
                p_cfg.low_balance_threshold = 15.0

            s_cfg = await session.get(SubscriptionConfig, 1)
            if s_cfg:
                s_cfg.notifications_enabled = True
                s_cfg.subscriptions_enabled = True

            h_cfg = await session.get(HabitConfig, 1)
            if h_cfg:
                h_cfg.streak_days = 7
                h_cfg.reward_sequence = "М,О,Л,О,Д,Е,Ц"
                h_cfg.time_window_minutes = 60
                h_cfg.broken_streak_message = DEFAULT_HABIT_BROKEN_STREAK_MESSAGE

            notif_defaults = {
                "notif_trial_expiring": DEFAULT_NOTIF_TRIAL_EXPIRING,
                "notif_trial_discount": DEFAULT_NOTIF_TRIAL_DISCOUNT,
                "notif_trial_finished": DEFAULT_NOTIF_TRIAL_FINISHED,
                "notif_sub_renewal": DEFAULT_NOTIF_SUB_RENEWAL,
                "notif_sub_expiring": DEFAULT_NOTIF_SUB_EXPIRING,
                "notif_sub_expired": DEFAULT_NOTIF_SUB_EXPIRED,
                "notif_low_balance": DEFAULT_NOTIF_LOW_BALANCE,
            }
            for key, default_text in notif_defaults.items():
                row = await session.get(Content, key)
                if row:
                    row.text_content = default_text

            await session.commit()

    def _fsm(self, user_id: int) -> FSMContext:
        return FSMContext(
            storage=self.storage,
            key=StorageKey(bot_id=1, chat_id=user_id, user_id=user_id),
        )

    def _callback(self, user_id: int, data: str):
        return SimpleNamespace(
            from_user=SimpleNamespace(id=user_id, first_name="Admin", username="adm"),
            data=data,
            bot=AsyncMock(),
            message=SimpleNamespace(
                chat=SimpleNamespace(id=user_id),
                message_id=42,
                html_text="🔔 <b>Напоминание о привычке</b>",
                edit_text=AsyncMock(),
                answer=AsyncMock(),
                delete=AsyncMock(),
            ),
            answer=AsyncMock(),
        )

    async def test_trial_reminder_sent_once_across_four_15min_scheduler_runs(self):
        """4 consecutive 15-min polls inside each 1h window send strictly once; renewed cycle sends again."""
        end_dt = datetime(2026, 11, 23, 19, 54)
        async with async_session_maker() as session:
            session.add(User(id=501001, first_name="Ivan", username="ivan_test"))
            session.add(
                UserSubscription(
                    user_id=501001,
                    plan_id=None,
                    start_date=datetime(2026, 11, 16, 19, 54),
                    end_date=end_dt,
                    auto_renewal=False,
                    payment_provider="Trial Welcome",
                    discount_percent=0,
                )
            )
            await session.commit()

        bot = AsyncMock()
        # Four consecutive 15-minute scheduler runs inside [2d, 2d+1h)
        for minute_offset in (0, 15, 30, 45):
            run_time = datetime(2026, 11, 21, 18, 55) + timedelta(minutes=minute_offset)
            await subscription_scheduler.check_subscriptions(bot, now=run_time)

        self.assertEqual(bot.send_message.await_count, 1)
        sent_text = bot.send_message.await_args.args[1]
        self.assertIn("Твой пробный период истекает 23.11.2026 19:54 (через 2 дн.).", sent_text)
        self.assertIn("Оформи доступ к образовательной программе для продолжения работы.", sent_text)

        # Next day [1d, 1d+1h): 4 runs -> +1 (total 2)
        for minute_offset in (0, 15, 30, 45):
            run_time = datetime(2026, 11, 22, 18, 55) + timedelta(minutes=minute_offset)
            await subscription_scheduler.check_subscriptions(bot, now=run_time)
        self.assertEqual(bot.send_message.await_count, 2)

        # [2h, 3h): 4 runs -> +1 (total 3)
        for minute_offset in (0, 15, 30, 45):
            run_time = datetime(2026, 11, 23, 16, 55) + timedelta(minutes=minute_offset)
            await subscription_scheduler.check_subscriptions(bot, now=run_time)
        self.assertEqual(bot.send_message.await_count, 3)

        # Renewed end_date -> new cycle sends once again (total 4)
        new_end = datetime(2026, 12, 23, 19, 54)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == 501001))
            sub.end_date = new_end
            await session.commit()

        for minute_offset in (0, 15):
            run_time = datetime(2026, 12, 21, 18, 55) + timedelta(minutes=minute_offset)
            await subscription_scheduler.check_subscriptions(bot, now=run_time)
        self.assertEqual(bot.send_message.await_count, 4)

    async def test_concurrent_two_workers_and_restart_dedup(self):
        """Concurrent scheduler + payment_monitor runs and full DB engine restart send strictly once."""
        end_dt = datetime(2026, 11, 23, 19, 54)
        with tempfile.TemporaryDirectory() as tmpdir:
            db_url = f"sqlite+aiosqlite:///{Path(tmpdir) / 'restart_dedup.db'}"
            engine1 = create_async_engine(db_url)
            try:
                async with engine1.begin() as conn:
                    await conn.run_sync(Base.metadata.create_all)
                sessions1 = async_sessionmaker(engine1, class_=AsyncSession, expire_on_commit=False)

                async with sessions1() as session:
                    session.add(PaymentConfig(id=1, mode="subscription"))
                    session.add(SubscriptionConfig(id=1, notifications_enabled=False, subscriptions_enabled=True))
                    session.add(User(id=501002, first_name="RaceUser", subscription_end=end_dt))
                    session.add(
                        UserSubscription(
                            user_id=501002,
                            plan_id=None,
                            start_date=datetime(2026, 11, 16, 19, 54),
                            end_date=end_dt,
                            auto_renewal=False,
                            payment_provider="Trial Welcome",
                            discount_percent=0,
                        )
                    )
                    await session.commit()

                bot = AsyncMock()
                warn_time = datetime(2026, 11, 21, 19, 0)
                exp_time = end_dt + timedelta(minutes=10)
                with patch.object(subscription_scheduler, "async_session_maker", sessions1), \
                     patch.object(background_worker, "async_session_maker", sessions1), \
                     patch.object(subscription_scheduler, "get_all_admin_ids", new=AsyncMock(return_value=set())):
                    # 1. Three concurrent scheduler runs on 2d warning -> 1 send
                    await asyncio.gather(
                        *(subscription_scheduler.check_subscriptions(bot, now=warn_time) for _ in range(3))
                    )
                    self.assertEqual(bot.send_message.await_count, 1)

                    # 2. Two DIFFERENT workers racing concurrently on expiry -> 1 send
                    bot.send_message.reset_mock()
                    await asyncio.gather(
                        subscription_scheduler.check_subscriptions(bot, now=exp_time),
                        background_worker.process_payment_monitor(bot, now=exp_time),
                    )
                    self.assertEqual(bot.send_message.await_count, 1)
            finally:
                await engine1.dispose()

            # 3. Simulate full bot restart with a brand-new engine & session maker on the same SQLite file
            engine2 = create_async_engine(db_url)
            try:
                sessions2 = async_sessionmaker(engine2, class_=AsyncSession, expire_on_commit=False)
                # Re-set subscription_end to verify payment_monitor also honors DB dedup after restart
                async with sessions2() as session:
                    user = await session.get(User, 501002)
                    user.subscription_end = end_dt
                    await session.commit()

                bot_after_restart = AsyncMock()
                with patch.object(subscription_scheduler, "async_session_maker", sessions2), \
                     patch.object(background_worker, "async_session_maker", sessions2), \
                     patch.object(subscription_scheduler, "get_all_admin_ids", new=AsyncMock(return_value=set())):
                    await subscription_scheduler.check_subscriptions(bot_after_restart, now=warn_time + timedelta(minutes=15))
                    await subscription_scheduler.check_subscriptions(bot_after_restart, now=exp_time + timedelta(minutes=15))
                    await background_worker.process_payment_monitor(bot_after_restart, now=exp_time + timedelta(minutes=20))
                bot_after_restart.send_message.assert_not_awaited()
            finally:
                await engine2.dispose()

    async def test_telegram_error_retries_no_loss_and_no_duplicates(self):
        """Telegram ServerError, short/long RetryAfter, BadRequest HTML fallback, and ForbiddenError behave safely."""
        end_dt = datetime(2026, 11, 23, 19, 54)
        async with async_session_maker() as session:
            session.add_all([
                User(id=501003, first_name="ServerErr"),
                User(id=501004, first_name="Blocked"),
                User(id=501005, first_name="ShortRetry"),
                User(id=501006, first_name="LongRetry"),
                User(id=501007, first_name="BadHtml"),
                User(id=501008, first_name="MonitorExp", subscription_end=end_dt),
                User(id=501009, first_name="MonitorLow", balance=5.0, low_balance_notified=False),
            ])
            for uid in (501003, 501004, 501005, 501006, 501007):
                session.add(
                    UserSubscription(
                        user_id=uid,
                        plan_id=None,
                        end_date=end_dt,
                        auto_renewal=False,
                        payment_provider="Trial Welcome",
                        discount_percent=0,
                    )
                )
            await session.commit()

        run_time = datetime(2026, 11, 21, 19, 0)
        bot = AsyncMock()
        attempts: dict[int, int] = {}
        delivered: dict[int, list[dict]] = {}

        async def simulated_telegram(chat_id, text_val, **kwargs):
            attempts[chat_id] = attempts.get(chat_id, 0) + 1
            n = attempts[chat_id]
            method = SendMessage(chat_id=chat_id, text=text_val)
            if chat_id == 501003 and n == 1:
                raise TelegramServerError(method=method, message="Internal Server Error")
            if chat_id == 501004:
                raise TelegramForbiddenError(method=method, message="Forbidden: bot was blocked by the user")
            if chat_id == 501005 and n == 1:
                raise TelegramRetryAfter(method=method, message="Flood control", retry_after=0.01)
            if chat_id == 501006 and n == 1:
                raise TelegramRetryAfter(method=method, message="Flood control", retry_after=60)
            if chat_id == 501007 and kwargs.get("parse_mode") == "HTML":
                raise TelegramBadRequest(method=method, message="Bad Request: can't parse entities: unsupported tag")
            if chat_id in (501008, 501009) and n == 1:
                raise TelegramServerError(method=method, message="Temporary gateway error")
            delivered.setdefault(chat_id, []).append({"text": text_val, "parse_mode": kwargs.get("parse_mode")})

        bot.send_message.side_effect = simulated_telegram

        # Run 1:
        # - 501003: ServerError -> slot released
        # - 501004: Forbidden -> blocked & slot kept
        # - 501005: short RetryAfter(0.01s) -> retried inline & delivered once
        # - 501006: long RetryAfter(60s) -> slot released immediately without sleeping 60s
        # - 501007: BadRequest parse entities -> fallback parse_mode=None & delivered once
        await subscription_scheduler.check_subscriptions(bot, now=run_time)
        self.assertEqual(len(delivered.get(501005, [])), 1)
        self.assertEqual(len(delivered.get(501007, [])), 1)
        self.assertIsNone(delivered[501007][0]["parse_mode"])
        self.assertNotIn(501003, delivered)
        self.assertNotIn(501006, delivered)

        # Run 2: 501003 and 501006 retry and succeed once; already-delivered/blocked users are skipped
        await subscription_scheduler.check_subscriptions(bot, now=run_time + timedelta(minutes=15))
        # Run 3: nobody receives a duplicate
        await subscription_scheduler.check_subscriptions(bot, now=run_time + timedelta(minutes=30))

        self.assertEqual(len(delivered.get(501003, [])), 1)
        self.assertEqual(len(delivered.get(501005, [])), 1)
        self.assertEqual(len(delivered.get(501006, [])), 1)
        self.assertEqual(len(delivered.get(501007, [])), 1)
        self.assertEqual(attempts.get(501004), 1)
        self.assertNotIn(501004, delivered)
        async with async_session_maker() as session:
            self.assertTrue((await session.get(User, 501004)).is_blocked)

        # Payment monitor transient failure MUST NOT lose expiry or low-balance notifications
        exp_now = end_dt + timedelta(minutes=10)
        await background_worker.process_payment_monitor(bot, now=exp_now)
        self.assertNotIn(501008, delivered)
        async with async_session_maker() as session:
            # subscription_end preserved until notification is actually delivered
            self.assertIsNotNone((await session.get(User, 501008)).subscription_end)

        await background_worker.process_payment_monitor(bot, now=exp_now + timedelta(minutes=15))
        await background_worker.process_payment_monitor(bot, now=exp_now + timedelta(minutes=30))
        self.assertEqual(len(delivered.get(501008, [])), 1)
        async with async_session_maker() as session:
            self.assertIsNone((await session.get(User, 501008)).subscription_end)
            p_cfg = await session.get(PaymentConfig, 1)
            p_cfg.mode = "token"
            await session.commit()

        await background_worker.process_payment_monitor(bot, now=exp_now)
        self.assertNotIn(501009, delivered)
        async with async_session_maker() as session:
            self.assertFalse((await session.get(User, 501009)).low_balance_notified)

        await background_worker.process_payment_monitor(bot, now=exp_now + timedelta(minutes=15))
        await background_worker.process_payment_monitor(bot, now=exp_now + timedelta(minutes=30))
        self.assertEqual(len(delivered.get(501009, [])), 1)
        async with async_session_maker() as session:
            self.assertTrue((await session.get(User, 501009)).low_balance_notified)

    async def test_cross_worker_dedup_and_admin_expiry_dedup(self):
        """Scheduler + payment_monitor share dedup keys; admin expiry alerts also fire strictly once."""
        end_dt = datetime(2026, 11, 23, 19, 54)
        admin_id = OWNER_IDS[0]
        async with async_session_maker() as session:
            plan = SubscriptionPlan(
                id=77,
                name="Базовый <PRO>",
                price=1500.0,
                duration_value=30,
                duration_unit="days",
                allow_auto_renewal=False,
                is_active=True,
            )
            session.add(plan)
            session.add(User(id=admin_id, first_name="Owner", is_admin=True))
            session.add(User(id=501010, first_name="TrialUser", subscription_end=end_dt))
            session.add(
                UserSubscription(
                    user_id=501010,
                    plan_id=None,
                    end_date=end_dt,
                    auto_renewal=False,
                    payment_provider="Trial Welcome",
                    discount_percent=0,
                )
            )
            session.add(User(id=501011, first_name="PaidUser", subscription_end=end_dt))
            session.add(
                UserSubscription(
                    user_id=501011,
                    plan_id=77,
                    end_date=end_dt,
                    auto_renewal=False,
                    payment_provider="Telegram",
                    discount_percent=0,
                )
            )
            await session.commit()

        bot = AsyncMock()
        await subscription_scheduler.check_subscriptions(bot, now=end_dt - timedelta(hours=48, minutes=30))
        await background_worker.process_payment_monitor(bot, now=end_dt - timedelta(hours=47, minutes=30))
        await background_worker.process_payment_monitor(bot, now=end_dt - timedelta(hours=47, minutes=20))

        recipients_warn = [call.args[0] for call in bot.send_message.await_args_list]
        self.assertEqual(recipients_warn.count(501010), 1)
        self.assertEqual(recipients_warn.count(501011), 1)

        bot.send_message.reset_mock()
        for mins in (5, 20, 35, 50):
            await subscription_scheduler.check_subscriptions(bot, now=end_dt + timedelta(minutes=mins))
        await background_worker.process_payment_monitor(bot, now=end_dt + timedelta(minutes=55))
        await background_worker.process_payment_monitor(bot, now=end_dt + timedelta(minutes=65))

        recipients_exp = [call.args[0] for call in bot.send_message.await_args_list]
        self.assertEqual(recipients_exp.count(501010), 1)
        self.assertEqual(recipients_exp.count(501011), 1)
        self.assertEqual(recipients_exp.count(admin_id), 1)

        async with async_session_maker() as session:
            self.assertIsNone((await session.get(User, 501010)).subscription_end)
            self.assertIsNone((await session.get(User, 501011)).subscription_end)

    async def test_inflight_race_server_error_preserves_subscription_end_and_recovers(self):
        """While worker 1 holds an in-flight 'sending' claim, worker 2 must not double-send or wipe subscription_end."""
        end_dt = datetime(2026, 11, 23, 19, 54)
        exp_time = end_dt + timedelta(minutes=10)
        end_marker = end_dt.strftime("%Y%m%d%H%M")
        uid = 501020

        async with async_session_maker() as session:
            plan = SubscriptionPlan(
                id=79,
                name="Стандарт",
                price=1000.0,
                duration_value=30,
                duration_unit="days",
                allow_auto_renewal=False,
                is_active=True,
            )
            session.add(plan)
            session.add(User(id=uid, first_name="RaceFail", subscription_end=end_dt))
            session.add(
                UserSubscription(
                    user_id=uid,
                    plan_id=79,
                    end_date=end_dt,
                    auto_renewal=False,
                    payment_provider="Telegram",
                    discount_percent=0,
                )
            )
            s_cfg = await session.get(SubscriptionConfig, 1)
            s_cfg.notifications_enabled = False
            await session.commit()

        in_flight_started = asyncio.Event()
        allow_worker1_fail = asyncio.Event()
        bot_worker1 = AsyncMock()
        bot_worker2 = AsyncMock()

        async def slow_failing_send(chat_id, text_val, **kwargs):
            in_flight_started.set()
            await allow_worker1_fail.wait()
            raise TelegramServerError(
                method=SendMessage(chat_id=chat_id, text=text_val),
                message="Telegram 502 Bad Gateway",
            )

        bot_worker1.send_message.side_effect = slow_failing_send

        # 1. Start worker 1 (scheduler) and pause it mid-send while holding 'sending' claim
        worker1_task = asyncio.create_task(
            subscription_scheduler.check_subscriptions(bot_worker1, now=exp_time)
        )
        await in_flight_started.wait()

        # Verify DB row is explicitly in 'sending' state (not 'sent')
        async with async_session_maker() as session:
            inflight_row = await session.scalar(
                select(SubscriptionNotificationLog).where(
                    SubscriptionNotificationLog.recipient_id == uid,
                    SubscriptionNotificationLog.notification_key == f"sub_expired:{end_marker}",
                )
            )
            self.assertIsNotNone(inflight_row)
            self.assertEqual(inflight_row.status, "sending")
            self.assertTrue(bool(inflight_row.claim_token))

        # 2. Worker 2 (payment_monitor) runs while worker 1 is still sending
        await background_worker.process_payment_monitor(bot_worker2, now=exp_time + timedelta(minutes=1))
        bot_worker2.send_message.assert_not_awaited()
        async with async_session_maker() as session:
            # Must NOT wipe subscription_end before confirmed delivery
            self.assertEqual((await session.get(User, uid)).subscription_end, end_dt)

        # 3. Worker 1 fails with TelegramServerError and releases its 'sending' claim
        allow_worker1_fail.set()
        await worker1_task
        async with async_session_maker() as session:
            released_row = await session.scalar(
                select(SubscriptionNotificationLog).where(
                    SubscriptionNotificationLog.recipient_id == uid,
                    SubscriptionNotificationLog.notification_key == f"sub_expired:{end_marker}",
                )
            )
            self.assertIsNone(released_row)
            self.assertEqual((await session.get(User, uid)).subscription_end, end_dt)

        # 4. Retry succeeds: delivered once, marked 'sent', subscription_end cleared, and deduplicated afterwards
        bot_retry = AsyncMock()
        await background_worker.process_payment_monitor(bot_retry, now=exp_time + timedelta(minutes=2))
        self.assertEqual(bot_retry.send_message.await_count, 1)
        async with async_session_maker() as session:
            confirmed_row = await session.scalar(
                select(SubscriptionNotificationLog).where(
                    SubscriptionNotificationLog.recipient_id == uid,
                    SubscriptionNotificationLog.notification_key == f"sub_expired:{end_marker}",
                )
            )
            self.assertIsNotNone(confirmed_row)
            self.assertEqual(confirmed_row.status, "sent")
            self.assertIsNone((await session.get(User, uid)).subscription_end)

        await subscription_scheduler.check_subscriptions(bot_retry, now=exp_time + timedelta(minutes=15))
        await background_worker.process_payment_monitor(bot_retry, now=exp_time + timedelta(minutes=20))
        self.assertEqual(bot_retry.send_message.await_count, 1)

    async def test_stale_sending_claim_crash_recovery_and_dedup(self):
        """An orphaned 'sending' claim left by a crashed process is recovered after lease expiry and sent strictly once."""
        end_dt = datetime(2026, 11, 23, 19, 54)
        crash_time = end_dt + timedelta(minutes=5)
        end_marker = end_dt.strftime("%Y%m%d%H%M")
        uid = 501021

        async with async_session_maker() as session:
            session.add(User(id=uid, first_name="CrashRecovery", subscription_end=end_dt))
            session.add(
                UserSubscription(
                    user_id=uid,
                    plan_id=None,
                    end_date=end_dt,
                    auto_renewal=False,
                    payment_provider="Trial Welcome",
                    discount_percent=0,
                )
            )
            session.add(
                SubscriptionNotificationLog(
                    recipient_id=uid,
                    notification_key=f"sub_expired:{end_marker}",
                    status="sending",
                    claim_token="crashed-worker-token",
                    sent_at=crash_time,
                )
            )
            await session.commit()

        bot = AsyncMock()
        # Before stale lease expires (+2m < 5m): must NOT send and must NOT clear subscription_end
        await background_worker.process_payment_monitor(bot, now=crash_time + timedelta(minutes=2))
        bot.send_message.assert_not_awaited()
        async with async_session_maker() as session:
            self.assertEqual((await session.get(User, uid)).subscription_end, end_dt)

        # After stale lease expires (+6m >= 5m): two concurrent workers recover atomically -> strictly 1 delivery
        recovery_time = crash_time + timedelta(minutes=6)
        await asyncio.gather(
            subscription_scheduler.check_subscriptions(bot, now=recovery_time),
            background_worker.process_payment_monitor(bot, now=recovery_time),
        )
        self.assertEqual(bot.send_message.await_count, 1)

        # Follow-up monitor pass clears subscription_end if scheduler won the race, without any duplicate send
        await background_worker.process_payment_monitor(bot, now=recovery_time + timedelta(minutes=1))
        await subscription_scheduler.check_subscriptions(bot, now=recovery_time + timedelta(minutes=15))
        self.assertEqual(bot.send_message.await_count, 1)

        async with async_session_maker() as session:
            row = await session.scalar(
                select(SubscriptionNotificationLog).where(
                    SubscriptionNotificationLog.recipient_id == uid,
                    SubscriptionNotificationLog.notification_key == f"sub_expired:{end_marker}",
                )
            )
            self.assertEqual(row.status, "sent")
            self.assertNotEqual(row.claim_token, "crashed-worker-token")
            self.assertIsNone((await session.get(User, uid)).subscription_end)

    async def test_trial_with_discount_does_not_end_two_hours_early(self):
        """Trial with discount keeps its discount until actual end_date; finishes only at/after end_date."""
        end_dt = datetime(2026, 11, 23, 19, 54)
        end_marker = end_dt.strftime("%Y%m%d%H%M")
        uid = 501022

        async with async_session_maker() as session:
            session.add(User(id=uid, first_name="TrialDiscount"))
            session.add(
                UserSubscription(
                    user_id=uid,
                    plan_id=None,
                    start_date=datetime(2026, 11, 16, 19, 54),
                    end_date=end_dt,
                    auto_renewal=False,
                    payment_provider="Trial Promo",
                    discount_percent=25,
                )
            )
            await session.commit()

        bot = AsyncMock()
        # 1. Exactly 2 hours before end_date: 2h discount reminder is sent once; trial is NOT finished & discount stays 25%
        await subscription_scheduler.check_subscriptions(bot, now=end_dt - timedelta(hours=2))
        await subscription_scheduler.check_subscriptions(bot, now=end_dt - timedelta(hours=1, minutes=45))
        await subscription_scheduler.check_subscriptions(bot, now=end_dt - timedelta(hours=1))
        await subscription_scheduler.check_subscriptions(bot, now=end_dt - timedelta(minutes=5))

        self.assertEqual(bot.send_message.await_count, 1)
        warn_text = bot.send_message.await_args.args[1]
        self.assertIn("25%", warn_text)
        self.assertNotIn("Пробный период завершен", warn_text)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == uid))
            self.assertEqual(sub.discount_percent, 25)

        # 2. At exact end_date: discount is cleared to 0 and trial-finished message is sent once
        bot.send_message.reset_mock()
        await subscription_scheduler.check_subscriptions(bot, now=end_dt)
        self.assertEqual(bot.send_message.await_count, 1)
        self.assertIn("Пробный период завершен", bot.send_message.await_args.args[1])
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == uid))
            self.assertEqual(sub.discount_percent, 0)
            row = await session.scalar(
                select(SubscriptionNotificationLog).where(
                    SubscriptionNotificationLog.recipient_id == uid,
                    SubscriptionNotificationLog.notification_key == f"sub_expired:{end_marker}",
                )
            )
            self.assertIsNotNone(row)
            self.assertEqual(row.status, "sent")

        # 3. After end_date: discount remains 0 and no duplicate trial-finished notification is sent
        bot.send_message.reset_mock()
        await subscription_scheduler.check_subscriptions(bot, now=end_dt + timedelta(minutes=15))
        await subscription_scheduler.check_subscriptions(bot, now=end_dt + timedelta(minutes=30))
        bot.send_message.assert_not_awaited()
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == uid))
            self.assertEqual(sub.discount_percent, 0)

    async def test_all_seven_templates_edited_via_real_admin_buttons_and_delivered(self):
        """All 7 notification templates are edited via real admin buttons, saved in DB, and rendered at runtime."""
        owner_id = OWNER_IDS[0]
        async with async_session_maker() as session:
            session.add(User(id=owner_id, first_name="Owner", is_admin=True, admin_role=AdminRole.OWNER.value))
            await session.commit()

        custom_templates = {
            "notif_trial_expiring": (
                "✨ Привет! Пробник до {date} ({time_left}). {stray_brace}",
                ("{date}", "{time_left}"),
            ),
            "notif_trial_discount": (
                "🔥 Скидка {discount}% сгорит {date} (осталось {time_left})!",
                ("{date}", "{time_left}", "{discount}"),
            ),
            "notif_trial_finished": (
                "⏳ Пробный доступ закончился ({date}). Выбирай тариф!",
                ("{date}",),
            ),
            "notif_sub_renewal": (
                "🔄 Списание {price} ₽ по тарифу «{plan_name}» запланировано на {date}.",
                ("{date}", "{plan_name}", "{price}"),
            ),
            "notif_sub_expiring": (
                "⏰ Подписка закончится через {time_left} ({date}).",
                ("{time_left}", "{date}"),
            ),
            "notif_sub_expired": (
                "🚫 Доступ завершён ({date}). Продли в меню!",
                ("{plan_name}", "{date}"),
            ),
            "notif_low_balance": (
                "🪙 Осталось меньше {threshold} токенов — пора пополнить!",
                ("{threshold}",),
            ),
        }

        state = self._fsm(owner_id)
        cb_menu = self._callback(owner_id, "admin_sub_notifs")
        with patch("handlers.send_smart_content", new_callable=AsyncMock) as menu_render:
            await handlers.admin_sub_notifs(cb_menu, state)
        menu_callbacks = _extract_callbacks(menu_render.call_args.args[3])
        edit_callbacks = [c for c in menu_callbacks if c.startswith("edit_cont_sub:")]
        self.assertEqual(len(edit_callbacks), 7)

        edited_keys: list[str] = []
        for cdata in edit_callbacks:
            self.assertLessEqual(len(cdata.encode("utf-8")), 64)
            key = cdata.split(":", 2)[1]
            edited_keys.append(key)
            new_text, expected_hints = custom_templates[key]

            self.assertIn(key, handlers.CATEGORIES["subscription"])
            self.assertIn(key, handlers.HUMAN_NAMES)

            edit_cb = self._callback(owner_id, cdata)
            await handlers.edit_content_start(edit_cb, state)
            prompt_text = edit_cb.message.answer.call_args.args[0]
            prompt_markup = edit_cb.message.answer.call_args.kwargs["reply_markup"]
            for hint_token in expected_hints:
                self.assertIn(hint_token, prompt_text)
            self.assertIn("admin_sub_notifs", _extract_callbacks(prompt_markup))

            save_msg = SimpleNamespace(
                from_user=SimpleNamespace(id=owner_id),
                chat=SimpleNamespace(id=owner_id),
                text=new_text,
                html_text=new_text,
                caption=None,
                photo=None,
                video=None,
                bot=AsyncMock(),
                delete=AsyncMock(),
                answer=AsyncMock(),
            )
            with patch("handlers.send_smart_content", new_callable=AsyncMock) as after_save, \
                 patch("handlers.send_temp_notification", new_callable=AsyncMock):
                await handlers.save_content(save_msg, state, save_msg.bot)
            self.assertIsNone(await state.get_state())
            self.assertEqual(_extract_callbacks(after_save.call_args.args[3])[-1], "admin_prodamus_settings")

            async with async_session_maker() as session:
                persisted = await session.get(Content, key)
                self.assertEqual(persisted.text_content, new_text)

        self.assertEqual(set(edited_keys), set(custom_templates.keys()))

        # Now run every worker and verify all 7 saved templates are actually used with substituted placeholders
        end_dt = datetime(2026, 11, 23, 19, 54)
        async with async_session_maker() as session:
            plan = SubscriptionPlan(
                id=88,
                name="Премиум <A&B>",
                price=2000.0,
                duration_value=30,
                duration_unit="days",
                allow_auto_renewal=True,
                is_active=True,
            )
            session.add(plan)
            session.add_all([
                User(id=502001, first_name="U1"),
                User(id=502002, first_name="U2"),
                User(id=502003, first_name="U3"),
                User(id=502004, first_name="U4", subscription_end=end_dt),
                User(id=502005, first_name="U5", balance=5.0, low_balance_notified=False),
            ])
            session.add_all([
                UserSubscription(user_id=502001, plan_id=None, end_date=end_dt, auto_renewal=False, payment_provider="Trial Welcome", discount_percent=0),
                UserSubscription(user_id=502002, plan_id=None, end_date=end_dt, auto_renewal=False, payment_provider="Trial Promo", discount_percent=25),
                UserSubscription(user_id=502003, plan_id=88, end_date=end_dt, auto_renewal=True, payment_provider="Telegram", discount_percent=0),
            ])
            await session.commit()

        bot = AsyncMock()
        # 1-3: notif_trial_expiring, notif_trial_discount, notif_sub_renewal (scheduler)
        await subscription_scheduler.check_subscriptions(bot, now=end_dt - timedelta(hours=48, minutes=30))
        by_uid = {call.args[0]: call.args[1] for call in bot.send_message.await_args_list}
        self.assertEqual(by_uid[502001], "✨ Привет! Пробник до 23.11.2026 19:54 (2 дн.). {stray_brace}")
        self.assertEqual(by_uid[502002], "🔥 Скидка 25% сгорит 23.11.2026 19:54 (осталось 2 дн.)!")
        self.assertEqual(by_uid[502003], "🔄 Списание 2000.00 ₽ по тарифу «Премиум &lt;A&amp;B&gt;» запланировано на 23.11.2026 19:54.")

        # 3b: notif_sub_renewal via Prodamus webhook _handle_reminder
        bot.send_message.reset_mock()
        async with async_session_maker() as session:
            plan = await session.get(SubscriptionPlan, 88)
            await prodamus_webhooks._handle_reminder(
                bot,
                session,
                plan,
                502003,
                {"date_next_payment": "2026-11-23 19:54:00", "sum": "1990"},
            )
        self.assertEqual(
            bot.send_message.await_args.args[1],
            "🔄 Списание 1990.00 ₽ по тарифу «Премиум &lt;A&amp;B&gt;» запланировано на 23.11.2026 19:54.",
        )

        # 4: notif_trial_finished (scheduler)
        bot.send_message.reset_mock()
        await subscription_scheduler.check_subscriptions(bot, now=end_dt + timedelta(minutes=10))
        by_uid_fin = {call.args[0]: call.args[1] for call in bot.send_message.await_args_list}
        self.assertEqual(by_uid_fin[502001], "⏳ Пробный доступ закончился (23.11.2026 19:54). Выбирай тариф!")

        # 5-6: notif_sub_expiring & notif_sub_expired (payment_monitor)
        bot.send_message.reset_mock()
        await background_worker.process_payment_monitor(bot, now=end_dt - timedelta(hours=47, minutes=30))
        self.assertEqual(bot.send_message.await_args.args[0], 502004)
        self.assertEqual(bot.send_message.await_args.args[1], "⏰ Подписка закончится через 48 часов (23.11.2026 19:54).")

        bot.send_message.reset_mock()
        await background_worker.process_payment_monitor(bot, now=end_dt + timedelta(minutes=15))
        self.assertEqual(bot.send_message.await_args.args[0], 502004)
        self.assertEqual(bot.send_message.await_args.args[1], "🚫 Доступ завершён (23.11.2026 19:54). Продли в меню!")

        # 7: notif_low_balance (payment_monitor token mode)
        async with async_session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            p_cfg.mode = "token"
            await session.commit()
        bot.send_message.reset_mock()
        await background_worker.process_payment_monitor(bot, now=end_dt)
        self.assertEqual(bot.send_message.await_args.args[0], 502005)
        self.assertEqual(bot.send_message.await_args.args[1], "🪙 Осталось меньше 15.0 токенов — пора пополнить!")

    async def test_admin_notification_editor_navigation_and_roles(self):
        """All three admin entry points preserve parent back-routes and enforce role permissions."""
        owner_id = OWNER_IDS[0]
        content_editor_id = 503002
        support_id = 503003
        async with async_session_maker() as session:
            session.add_all([
                User(id=owner_id, first_name="Owner", is_admin=True, admin_role=AdminRole.OWNER.value),
                User(id=content_editor_id, first_name="Editor", is_admin=True, admin_role=AdminRole.CONTENT_EDITOR.value),
                User(id=support_id, first_name="Support", is_admin=True, admin_role=AdminRole.SUPPORT.value),
            ])
            await session.commit()

        async with async_session_maker() as session:
            sub_cfg = await session.get(SubscriptionConfig, 1)
        prodamus_cbs = _extract_callbacks(kb.admin_prodamus_settings_keyboard(sub_cfg))
        self.assertIn("admin_sub_notifs", prodamus_cbs)
        self.assertEqual(prodamus_cbs[-1], "admin_payment_settings")

        # Inactivity reminders no longer hide subscription/habit/journal notifications;
        # Automations exposes admin_sub_notifs_auto directly and legacy admin_sub_notifs_rem remains compatible.
        rem_state = self._fsm(owner_id)
        rem_cb = self._callback(owner_id, "admin_reminders_settings")
        with patch("handlers.send_smart_content", new_callable=AsyncMock) as rem_render:
            await handlers.admin_reminders_settings(rem_cb, rem_state)
        rem_cbs = _extract_callbacks(rem_render.call_args.args[3])
        self.assertNotIn("admin_sub_notifs_rem", rem_cbs)
        self.assertNotIn("edit_cont_habits:habit_reminder_text", rem_cbs)
        self.assertNotIn("edit_cont_journal:journal_reminder_text", rem_cbs)

        auto_cbs = _extract_callbacks(kb.admin_automation_section_keyboard(AdminRole.OWNER))
        self.assertIn("admin_sub_notifs_auto", auto_cbs)

        sub_auto_cb = self._callback(owner_id, "admin_sub_notifs_auto")
        with patch("handlers.send_smart_content", new_callable=AsyncMock) as sub_auto_render:
            await handlers.admin_sub_notifs(sub_auto_cb, rem_state)
        sub_auto_cbs = _extract_callbacks(sub_auto_render.call_args.args[3])
        self.assertEqual(sub_auto_cbs[-1], "admin_section_automation")
        for cdata in sub_auto_cbs:
            self.assertLessEqual(len(cdata.encode("utf-8")), 64, f"Callback too long: {cdata}")

        # Legacy admin_sub_notifs_rem remains functional and returns cleanly to Automations
        sub_rem_cb = self._callback(owner_id, "admin_sub_notifs_rem")
        with patch("handlers.send_smart_content", new_callable=AsyncMock) as sub_rem_render:
            await handlers.admin_sub_notifs(sub_rem_cb, rem_state)
        sub_rem_cbs = _extract_callbacks(sub_rem_render.call_args.args[3])
        self.assertEqual(sub_rem_cbs[-1], "admin_section_automation")
        for cdata in sub_rem_cbs:
            self.assertLessEqual(len(cdata.encode("utf-8")), 64, f"Callback too long: {cdata}")

        # Role enforcement: SUPPORT denied; CONTENT_EDITOR allowed on admin_cat_subscription, denied on admin_sub_notifs
        support_cb = self._callback(support_id, "admin_sub_notifs")
        with patch("handlers.send_smart_content", new_callable=AsyncMock) as denied_render:
            await handlers.admin_sub_notifs(support_cb, self._fsm(support_id))
        denied_render.assert_not_awaited()
        support_cb.answer.assert_awaited()

        editor_pay_cb = self._callback(content_editor_id, "admin_sub_notifs")
        with patch("handlers.send_smart_content", new_callable=AsyncMock) as editor_denied:
            await handlers.admin_sub_notifs(editor_pay_cb, self._fsm(content_editor_id))
        editor_denied.assert_not_awaited()

        editor_cat_cb = self._callback(content_editor_id, "admin_cat_subscription")
        with patch("handlers.send_smart_content", new_callable=AsyncMock) as editor_allowed:
            await handlers.admin_content_category(editor_cat_cb, self._fsm(content_editor_id))
        editor_allowed.assert_awaited_once()
        self.assertIn("edit_cont_subscription:notif_trial_expiring", _extract_callbacks(editor_allowed.call_args.args[3]))

    async def test_broken_streak_template_admin_ui_and_habit_checkin(self):
        """Broken streak template is edited in admin_habit_game and used on missed-day & late check-ins."""
        owner_id = OWNER_IDS[0]
        user_id = 504001
        async with async_session_maker() as session:
            session.add_all([
                User(id=owner_id, first_name="Owner", is_admin=True, admin_role=AdminRole.OWNER.value),
                User(id=user_id, first_name="HabitUser", habit_timezone="Europe/Moscow"),
            ])
            habit_missed = Habit(
                user_id=user_id,
                name="Медитация",
                time_target="09:00",
                is_active=True,
                current_streak=4,
                last_completed_date=date(2026, 11, 17),  # missed 2 days
            )
            habit_late = Habit(
                user_id=user_id,
                name="Чтение",
                time_target="09:00",
                is_active=True,
                current_streak=3,
                last_completed_date=date(2026, 11, 19),  # consecutive day, but late > 60 min
            )
            session.add_all([habit_missed, habit_late])
            await session.commit()
            missed_id, late_id = habit_missed.id, habit_late.id

        state = self._fsm(owner_id)
        cb_game = self._callback(owner_id, "admin_habit_game")
        with patch("handlers.send_smart_content", new_callable=AsyncMock) as game_render:
            await handlers.admin_habit_game(cb_game, state)
        self.assertIn("Сообщение прерванной серии", game_render.call_args.args[1])
        self.assertIn("set_game_broken_msg", _extract_callbacks(game_render.call_args.args[3]))

        cb_start = self._callback(owner_id, "set_game_broken_msg")
        await handlers.set_game_broken_msg_start(cb_start, state)
        self.assertEqual(await state.get_state(), handlers.AdminStates.set_game_broken_msg.state)
        self.assertIn("{reward}", cb_start.message.answer.call_args.args[0])

        new_tpl = "🌱 Ничего страшного! Начинаем новый ритм. Первая буква: <b>{reward}</b>"
        save_msg = SimpleNamespace(
            from_user=SimpleNamespace(id=owner_id),
            chat=SimpleNamespace(id=owner_id),
            text=new_tpl,
            html_text=new_tpl,
            delete=AsyncMock(),
            answer=AsyncMock(),
        )
        with patch("handlers.send_smart_content", new_callable=AsyncMock) as after_game:
            await handlers.set_game_broken_msg_save(save_msg, state, AsyncMock())
        self.assertIsNone(await state.get_state())
        self.assertIn("Ничего страшного!", after_game.call_args.args[1])

        # 1. Missed-day check-in sends the edited broken streak template
        cb_missed = self._callback(user_id, f"habit_done_track_{missed_id}")
        fake_now_on_time = datetime(2026, 11, 20, 9, 15, tzinfo=timezone(timedelta(hours=3)))
        with patch("handlers.habit_local_now", return_value=fake_now_on_time):
            await handlers.habit_track_done(cb_missed)
        self.assertIn("🌱 Ничего страшного! Начинаем новый ритм. Первая буква: <b>М</b>", cb_missed.message.edit_text.call_args.args[0])

        # 2. Late check-in (> time_window_minutes) also uses the template and falls back cleanly on HTML parse error
        cb_late = self._callback(user_id, f"habit_done_track_{late_id}")
        edit_calls = []

        async def flaky_edit(text_val, **kwargs):
            edit_calls.append(kwargs.get("parse_mode"))
            if kwargs.get("parse_mode") == "HTML":
                raise TelegramBadRequest(
                    method=EditMessageText(text=text_val),
                    message="Bad Request: can't parse entities: unclosed tag",
                )

        cb_late.message.edit_text.side_effect = flaky_edit
        fake_now_late = datetime(2026, 11, 20, 11, 30, tzinfo=timezone(timedelta(hours=3)))
        with patch("handlers.habit_local_now", return_value=fake_now_late):
            await handlers.habit_track_done(cb_late)
        self.assertEqual(edit_calls, ["HTML", None])

        async with async_session_maker() as session:
            self.assertEqual((await session.get(Habit, missed_id)).current_streak, 1)
            self.assertEqual((await session.get(Habit, late_id)).current_streak, 1)

        # 3. Template without {reward} appends reward line with escaped HTML
        rendered_no_ph = handlers.build_habit_broken_streak_text("<М>", "Серия сброшена, но ты справишься!")
        self.assertEqual(rendered_no_ph, "Серия сброшена, но ты справишься!\n\nНаграда: <b>&lt;М&gt;</b>")

    async def test_sqlite_migration_preserves_existing_data(self):
        """Legacy SQLite DB without broken_streak_message or subscription_notification_logs migrates losslessly."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_url = f"sqlite+aiosqlite:///{Path(tmpdir) / 'legacy.db'}"
            tmp_engine = create_async_engine(db_url)
            try:
                # 1. Create legacy schema BEFORE our changes (no broken_streak_message, no subscription_notification_logs)
                async with tmp_engine.begin() as conn:
                    await conn.execute(text(
                        "CREATE TABLE habit_config ("
                        "  id INTEGER PRIMARY KEY,"
                        "  mode VARCHAR DEFAULT 'hybrid',"
                        "  is_paid BOOLEAN DEFAULT 1,"
                        "  streak_days INTEGER DEFAULT 7,"
                        "  reward_sequence VARCHAR DEFAULT 'М,О,Л,О,Д,Е,Ц',"
                        "  time_window_minutes INTEGER DEFAULT 60,"
                        "  final_message TEXT"
                        ")"
                    ))
                    await conn.execute(text(
                        "INSERT INTO habit_config (id, mode, is_paid, streak_days, reward_sequence, time_window_minutes, final_message) "
                        "VALUES (1, 'custom', 0, 10, 'П,О,Б,Е,Д,А,!,!,!,!', 45, 'Кастомная победа!')"
                    ))
                    await conn.execute(text(
                        "CREATE TABLE content ("
                        "  key VARCHAR PRIMARY KEY,"
                        "  text_content TEXT,"
                        "  button_text VARCHAR,"
                        "  link_url VARCHAR,"
                        "  content_order VARCHAR DEFAULT 'media_top'"
                        ")"
                    ))
                    await conn.execute(text(
                        "INSERT INTO content (key, text_content) VALUES "
                        "('subscription_info', 'Мой кастомный экран подписки'),"
                        "('notif_trial_expiring', 'Уже настроенный текст до {date}')"
                    ))

                # 2. Run schema + data migrations
                async with tmp_engine.begin() as conn:
                    await conn.run_sync(Base.metadata.create_all)
                    await _ensure_sqlite_compat_schema(conn)

                tmp_sessions = async_sessionmaker(tmp_engine, class_=AsyncSession, expire_on_commit=False)
                async with tmp_sessions() as session:
                    await run_data_migrations(session)

                # 3. Verify lossless migration: old rows intact, new column backfilled, missing notif_* seeded, unique table active
                async with tmp_sessions() as session:
                    h_cfg = await session.get(HabitConfig, 1)
                    self.assertEqual(h_cfg.mode, "custom")
                    self.assertFalse(h_cfg.is_paid)
                    self.assertEqual(h_cfg.streak_days, 10)
                    self.assertEqual(h_cfg.reward_sequence, "П,О,Б,Е,Д,А,!,!,!,!")
                    self.assertEqual(h_cfg.time_window_minutes, 45)
                    self.assertEqual(h_cfg.final_message, "Кастомная победа!")
                    self.assertEqual(h_cfg.broken_streak_message, DEFAULT_HABIT_BROKEN_STREAK_MESSAGE)

                    self.assertEqual((await session.get(Content, "subscription_info")).text_content, "Мой кастомный экран подписки")
                    self.assertEqual((await session.get(Content, "notif_trial_expiring")).text_content, "Уже настроенный текст до {date}")
                    self.assertEqual((await session.get(Content, "notif_trial_discount")).text_content, DEFAULT_NOTIF_TRIAL_DISCOUNT)
                    self.assertEqual((await session.get(Content, "notif_sub_expired")).text_content, DEFAULT_NOTIF_SUB_EXPIRED)

                    # Unique constraint works on subscription_notification_logs
                    session.add(SubscriptionNotificationLog(recipient_id=777, notification_key="sub_expired:202611231954"))
                    await session.commit()
                    session.add(SubscriptionNotificationLog(recipient_id=777, notification_key="sub_expired:202611231954"))
                    with self.assertRaises(IntegrityError):
                        await session.commit()
                    await session.rollback()

                    # Customize broken_streak_message and confirm re-running migrations is idempotent
                    h_cfg = await session.get(HabitConfig, 1)
                    h_cfg.broken_streak_message = "Мой текст срыва {reward}"
                    await session.commit()

                async with tmp_engine.begin() as conn:
                    await _ensure_sqlite_compat_schema(conn)
                async with tmp_sessions() as session:
                    await run_data_migrations(session)
                    self.assertEqual((await session.get(HabitConfig, 1)).broken_streak_message, "Мой текст срыва {reward}")
            finally:
                await tmp_engine.dispose()
