"""PostgreSQL Concurrency & Idempotency Integration Suite.

Validates concurrency primitives under real PostgreSQL MVCC, row-level locking (SELECT FOR UPDATE),
and database unique constraints without mocks.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import sys
import unittest
import uuid
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import pytest
from aiogram import Bot
from aiogram.exceptions import TelegramRetryAfter
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from database import Base, Mailing, Topic, User, _ensure_postgresql_compat_schema
from automation_engine import (
    AutomationActionExecution,
    AutomationConversationState,
    AutomationHandler,
)
from automation_events import dispatch_automation_events
from followups import (
    FollowupCampaign,
    FollowupDelivery,
    FollowupRun,
    FollowupStep,
    is_in_quiet_hours,
    process_generic_followups,
)
from mailing_service import (
    MailingDeliveryLog,
    claim_mailing_recipient,
    record_delivery_attempt,
    send_mailing_to_recipient,
    update_delivery_status,
)
from referral_service import (
    ReferralRewardGrant,
    grant_payment_points_reward,
    grant_registration_reward,
)


pytestmark = pytest.mark.postgres_integration

POSTGRES_URL = os.getenv(
    "TEST_POSTGRES_DATABASE_URL",
    "postgresql+asyncpg://ivankorakin@localhost:5432/vitaliy_test_db",
)


class PostgreSQLConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    """Concurrency verification under real PostgreSQL 18 MVCC."""

    async def asyncSetUp(self):
        if "followup" in self._testMethodName:
            noon = (datetime.utcnow() - timedelta(days=1)).replace(hour=12)
            for clock in ("time_utils.msk_now", "followups.msk_now"):
                patcher = patch(clock, return_value=noon)
                patcher.start()
                self.addCleanup(patcher.stop)
        self.engine = None
        try:
            self.engine = create_async_engine(
                POSTGRES_URL,
                connect_args={"timeout": 5},
                pool_size=30,
                max_overflow=20,
            )
            async with self.engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
                # Ensure added columns and partial indexes exist in case tables were pre-created in test DB
                await conn.execute(text("ALTER TABLE users ADD COLUMN IF NOT EXISTS journal_points INTEGER NOT NULL DEFAULT 0;"))
                await conn.execute(text("ALTER TABLE automation_action_executions ADD COLUMN IF NOT EXISTS error_message TEXT;"))
                await conn.execute(text("ALTER TABLE automation_action_executions ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP WITHOUT TIME ZONE;"))
                await conn.execute(text("ALTER TABLE automation_action_executions ADD COLUMN IF NOT EXISTS claim_token VARCHAR(64);"))
                await conn.execute(text("ALTER TABLE followup_deliveries ADD COLUMN IF NOT EXISTS claim_token VARCHAR(64);"))
                await conn.execute(text("ALTER TABLE followup_deliveries ADD COLUMN IF NOT EXISTS retry_count INTEGER NOT NULL DEFAULT 0;"))
                await conn.execute(text("ALTER TABLE followup_deliveries ADD COLUMN IF NOT EXISTS next_retry_at TIMESTAMP WITHOUT TIME ZONE;"))
                await conn.execute(text("ALTER TABLE followup_deliveries ADD COLUMN IF NOT EXISTS cached_text TEXT;"))
                await conn.execute(text("ALTER TABLE bot_config ADD COLUMN IF NOT EXISTS content_em_dash_normalized BOOLEAN NOT NULL DEFAULT FALSE;"))
                await conn.execute(text("ALTER TABLE funnel_meditations ADD COLUMN IF NOT EXISTS audio_title_synced_for VARCHAR;"))
                await conn.execute(text("ALTER TABLE habit_config ADD COLUMN IF NOT EXISTS broken_streak_message TEXT;"))
                await conn.execute(text("ALTER TABLE subscription_notification_logs ADD COLUMN IF NOT EXISTS status VARCHAR(16) NOT NULL DEFAULT 'sent';"))
                await conn.execute(text("ALTER TABLE subscription_notification_logs ADD COLUMN IF NOT EXISTS claim_token VARCHAR(64);"))
                await conn.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS uq_active_followup_run ON followup_runs (campaign_id, user_id, dialogue_id) WHERE status = 'active';"))
            self.session_maker = async_sessionmaker(
                bind=self.engine, class_=AsyncSession, expire_on_commit=False
            )
        except Exception as exc:
            self.skipTest(
                f"PostgreSQL is NOT reachable at {POSTGRES_URL} ({exc}). "
                "Marked as UNVERIFIED PRODUCTION RISK: real PostgreSQL is required."
            )

    async def asyncTearDown(self):
        if self.engine:
            await self.engine.dispose()

    def _unique_id(self, base: int = 100000) -> int:
        return base + (int(uuid.uuid4().hex[:7], 16) % 800000)

    async def test_00_v3_postgresql_compat_schema_has_crisis_and_recipient_columns(self):
        async with self.engine.begin() as conn:
            await _ensure_postgresql_compat_schema(conn)
            result = await conn.execute(text(
                "SELECT table_name, column_name "
                "FROM information_schema.columns "
                "WHERE (table_name = 'users' AND column_name = 'crisis_detected_at') "
                "   OR (table_name = 'automation_handlers' AND column_name = 'recipient_ids_json')"
                "   OR (table_name = 'test_questions' AND column_name IN ('question_type', 'is_active'))"
                "   OR (table_name = 'test_sets' AND column_name = 'expected_question_count')"
                "   OR (table_name = 'journal_questions' AND column_name IN ('question_type', 'allow_custom_answer', 'answer_options_json'))"
                "   OR (table_name = 'journal_answers' AND column_name = 'is_skipped')"
            ))
            columns = {(row[0], row[1]) for row in result.fetchall()}

        self.assertIn(("users", "crisis_detected_at"), columns)
        self.assertIn(("automation_handlers", "recipient_ids_json"), columns)
        self.assertIn(("test_questions", "question_type"), columns)
        self.assertIn(("test_questions", "is_active"), columns)
        self.assertIn(("test_sets", "expected_question_count"), columns)
        self.assertIn(("journal_questions", "question_type"), columns)
        self.assertIn(("journal_questions", "allow_custom_answer"), columns)
        self.assertIn(("journal_questions", "answer_options_json"), columns)
        self.assertIn(("journal_answers", "is_skipped"), columns)

    async def _create_test_user(self, user_id: int, username: str) -> None:
        async with self.session_maker() as session:
            existing = await session.get(User, user_id)
            if not existing:
                u = User(
                    id=user_id,
                    username=username,
                    name=username,
                    referral_balance=0,
                    created_at=datetime.utcnow(),
                )
                session.add(u)
                await session.commit()

    async def test_01_concurrent_registration_grants_20_workers(self):
        """Scenario 1: 20 concurrent workers try to grant referral registration reward simultaneously.
        Guarantees that exactly 1 grant is committed and balance is credited only once.
        """
        ref_id = self._unique_id(1000000)
        new_user_id = self._unique_id(2000000)
        await self._create_test_user(ref_id, f"pg_ref_{ref_id}")
        await self._create_test_user(new_user_id, f"pg_new_{new_user_id}")

        async def worker():
            async with self.session_maker() as session:
                res = await grant_registration_reward(
                    session,
                    referrer_id=ref_id,
                    referred_user_id=new_user_id,
                    points=50,
                )
                if res:
                    await session.commit()
                else:
                    await session.rollback()
                return res

        results = await asyncio.gather(*[worker() for _ in range(20)])
        successful_grants = sum(1 for r in results if r is True)
        self.assertEqual(
            successful_grants,
            1,
            f"Expected exactly 1 grant out of 20 concurrent attempts, got {successful_grants}",
        )

        async with self.session_maker() as session:
            referrer = await session.get(User, ref_id)
            self.assertEqual(referrer.referral_balance, 50)
            grants_count = await session.scalar(
                select(func.count(ReferralRewardGrant.id)).where(
                    ReferralRewardGrant.referrer_id == ref_id,
                    ReferralRewardGrant.referred_user_id == new_user_id,
                )
            )
            self.assertEqual(grants_count, 1)

    async def test_02_concurrent_payment_settlement_20_workers(self):
        """Scenario 2: 20 concurrent tasks attempt to settle the same payment reward.
        Guarantees idempotency and exactly-once crediting.
        """
        ref_id = self._unique_id(3000000)
        buyer_id = self._unique_id(4000000)
        pay_key = f"pay_{uuid.uuid4().hex[:12]}"
        await self._create_test_user(ref_id, f"pg_ref_{ref_id}")
        await self._create_test_user(buyer_id, f"pg_buyer_{buyer_id}")

        async def worker():
            async with self.session_maker() as session:
                res = await grant_payment_points_reward(
                    session,
                    referrer_id=ref_id,
                    referred_user_id=buyer_id,
                    payment_key=pay_key,
                    points=150,
                )
                if res:
                    await session.commit()
                else:
                    await session.rollback()
                return res

        results = await asyncio.gather(*[worker() for _ in range(20)])
        successful_settlements = sum(1 for r in results if r is True)
        self.assertEqual(
            successful_settlements,
            1,
            f"Expected exactly 1 settlement out of 20 concurrent attempts, got {successful_settlements}",
        )

        async with self.session_maker() as session:
            referrer = await session.get(User, ref_id)
            self.assertEqual(referrer.referral_balance, 150)

    async def test_03_concurrent_mailing_recipient_claim_20_workers(self):
        """Scenario 3: 20 concurrent workers try to deliver/record the same mailing recipient.
        Guarantees that MailingDeliveryLog unique constraint deduplicates concurrent attempts.
        """
        user_id = self._unique_id(5000000)
        await self._create_test_user(user_id, f"pg_mail_{user_id}")

        async with self.session_maker() as session:
            m = Mailing(
                text="PostgreSQL Test Mailing",
                target_audience="all",
                status="in_progress",
                created_at=datetime.utcnow(),
            )
            session.add(m)
            await session.commit()
            mailing_id = m.id

        async def worker():
            async with self.session_maker() as session:
                res = await record_delivery_attempt(
                    session,
                    mailing_id=mailing_id,
                    user_id=user_id,
                    status="delivered",
                )
                if res:
                    await session.commit()
                else:
                    await session.rollback()
                return res

        results = await asyncio.gather(*[worker() for _ in range(20)])
        successful_records = sum(1 for r in results if r is True)
        self.assertEqual(
            successful_records,
            1,
            f"Expected exactly 1 delivery record out of 20 concurrent attempts, got {successful_records}",
        )

        async with self.session_maker() as session:
            count = await session.scalar(
                select(func.count(MailingDeliveryLog.id)).where(
                    MailingDeliveryLog.mailing_id == mailing_id,
                    MailingDeliveryLog.user_id == user_id,
                )
            )
            self.assertEqual(count, 1)

    async def test_04_concurrent_followup_run_delivery_claim_20_workers(self):
        """Scenario 4: 20 concurrent scheduler runs try to record follow-up step delivery.
        Guarantees that FollowupDelivery unique constraint (run_id, step_id) prevents duplicate sends.
        """
        user_id = self._unique_id(6000000)
        await self._create_test_user(user_id, f"pg_fu_{user_id}")

        async with self.session_maker() as session:
            c = FollowupCampaign(
                name="PostgreSQL Followup Campaign",
                scope="global",
                is_active=1,
            )
            session.add(c)
            await session.flush()

            s = FollowupStep(
                campaign_id=c.id,
                step_number=1,
                delay_minutes=30,
                message_text="Hello from followup!",
            )
            session.add(s)
            await session.flush()

            r = FollowupRun(
                campaign_id=c.id,
                user_id=user_id,
                run_number=1,
                status="active",
            )
            session.add(r)
            await session.commit()
            campaign_id, step_id, run_id = c.id, s.id, r.id

        async def worker():
            async with self.session_maker() as session:
                try:
                    delivery = FollowupDelivery(
                        run_id=run_id,
                        campaign_id=campaign_id,
                        step_id=step_id,
                        user_id=user_id,
                        status="delivered",
                    )
                    session.add(delivery)
                    await session.commit()
                    return True
                except IntegrityError:
                    await session.rollback()
                    return False

        results = await asyncio.gather(*[worker() for _ in range(20)])
        successful_claims = sum(1 for r in results if r is True)
        self.assertEqual(
            successful_claims,
            1,
            f"Expected exactly 1 followup delivery claim out of 20 concurrent attempts, got {successful_claims}",
        )

        async with self.session_maker() as session:
            count = await session.scalar(
                select(func.count(FollowupDelivery.id)).where(
                    FollowupDelivery.run_id == run_id,
                    FollowupDelivery.step_id == step_id,
                )
            )
            self.assertEqual(count, 1)

    async def test_05_concurrent_automation_execution_deduplication_20_workers(self):
        """Scenario 5: 20 concurrent event triggers try to execute the same automation action.
        Guarantees that AutomationActionExecution unique execution_key enforces deduplication.
        """
        user_id = self._unique_id(7000000)
        await self._create_test_user(user_id, f"pg_auto_{user_id}")

        async with self.session_maker() as session:
            h = AutomationHandler(
                name="Auto Handler PG",
                scope="global",
                action_type="send_user_message",
            )
            session.add(h)
            await session.commit()
            handler_id = h.id

        exec_key = f"exec_auto_{uuid.uuid4().hex[:12]}"

        async def worker():
            async with self.session_maker() as session:
                try:
                    execution = AutomationActionExecution(
                        execution_key=exec_key,
                        user_id=user_id,
                        handler_id=handler_id,
                        event_name="send_user_message",
                        status="executed",
                    )
                    session.add(execution)
                    await session.commit()
                    return True
                except IntegrityError:
                    await session.rollback()
                    return False

        results = await asyncio.gather(*[worker() for _ in range(20)])
        successful_executions = sum(1 for r in results if r is True)
        self.assertEqual(
            successful_executions,
            1,
            f"Expected exactly 1 automation execution out of 20 attempts, got {successful_executions}",
        )

        async with self.session_maker() as session:
            count = await session.scalar(
                select(func.count(AutomationActionExecution.id)).where(
                    AutomationActionExecution.execution_key == exec_key
                )
            )
            self.assertEqual(count, 1)

    async def test_06_concurrent_conversation_state_parallel_writes_20_workers(self):
        """Scenario 6: 20 concurrent tasks updating conversation state under PostgreSQL MVCC.
        Guarantees that concurrent writes across distinct topic/user partitions execute cleanly
        without deadlocks or data corruption.
        """
        base_user_id = self._unique_id(8000000)

        async def worker(idx: int):
            user_id = base_user_id + idx
            await self._create_test_user(user_id, f"pg_user_state_{idx}")
            async with self.session_maker() as session:
                state = AutomationConversationState(
                    user_id=user_id,
                    dialogue_id=1,
                    scope="topic",
                    topic_slug=f"topic_{idx}",
                    current_step=f"step_{idx}",
                    metadata_json=f'{{"worker": {idx}, "status": "active"}}',
                )
                session.add(state)
                await session.commit()

                # Verify read immediately
                saved = await session.scalar(
                    select(AutomationConversationState).where(
                        AutomationConversationState.user_id == user_id,
                        AutomationConversationState.topic_slug == f"topic_{idx}",
                    )
                )
                return saved.current_step == f"step_{idx}"

        results = await asyncio.gather(*[worker(i) for i in range(20)])
        self.assertTrue(all(results), "All 20 parallel state writes must succeed without deadlocks")

    async def test_07_concurrent_referral_balance_sum_20_different_referrals(self):
        """Scenario 7: 20 DIFFERENT referrals register under 1 referrer simultaneously.
        Guarantees that atomic SQL increment prevents lost updates and final balance == 200.
        """
        ref_id = self._unique_id(11000000)
        await self._create_test_user(ref_id, f"pg_ref_sum_{ref_id}")

        async def worker(idx: int):
            referred_id = self._unique_id(12000000 + idx * 50000)
            await self._create_test_user(referred_id, f"pg_new_sum_{referred_id}")
            async with self.session_maker() as session:
                res = await grant_registration_reward(
                    session,
                    referrer_id=ref_id,
                    referred_user_id=referred_id,
                    points=10,
                )
                if res:
                    await session.commit()
                else:
                    await session.rollback()
                return res

        results = await asyncio.gather(*[worker(i) for i in range(20)])
        self.assertEqual(sum(1 for r in results if r is True), 20)

        async with self.session_maker() as session:
            referrer = await session.get(User, ref_id)
            self.assertEqual(
                referrer.referral_balance,
                200,
                f"Expected exactly 200 balance from 20 referrals (10 points each), got {referrer.referral_balance}",
            )

    async def test_08_concurrent_generic_followups_fake_telegram_count_20_workers(self):
        """Scenario 8: 20 concurrent workers process generic followups.
        Guarantees that Fake Telegram mock counts total messages sent == 1.
        """
        user_id = self._unique_id(13000000)
        from time_utils import msk_now
        async with self.session_maker() as session:
            user = User(
                id=user_id,
                username=f"pg_fu_mock_{user_id}",
                name=f"pg_fu_mock_{user_id}",
                referral_balance=0,
                last_activity_at=msk_now() - timedelta(minutes=30),
                created_at=datetime.utcnow(),
            )
            session.add(user)
            await session.commit()

        scope = f"scope_{uuid.uuid4().hex[:8]}"
        async with self.session_maker() as session:
            campaign = FollowupCampaign(
                name="PG Concurrency Campaign",
                scope=scope,
                is_active=1,
                # This concurrency test must not depend on the wall clock.
                # Quiet-hour boundary behavior is covered separately below.
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()

            step = FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Hello from followup!",
            )
            session.add(step)
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()

        async def worker():
            await process_generic_followups(fake_bot, session_maker=self.session_maker, scope=scope, user_id=user_id)

        await asyncio.gather(*[worker() for _ in range(20)])

        self.assertEqual(
            fake_bot.send_message.call_count,
            1,
            f"Expected Fake Telegram to receive exactly 1 send_message call, got {fake_bot.send_message.call_count}",
        )

    async def test_followup_scope_global_sends_to_main_and_topic_users(self):
        """Global campaigns include inactive users in both main and topic dialogs."""
        from time_utils import msk_now

        main_user_id = self._unique_id(18100000)
        topic_user_id = self._unique_id(18200000)
        topic_slug = f"scope_global_{uuid.uuid4().hex[:8]}"
        now = msk_now()

        async with self.session_maker() as session:
            session.add(Topic(slug=topic_slug, name="Global scope test topic"))
            session.add_all([
                User(
                    id=main_user_id,
                    username=f"scope_global_main_{main_user_id}",
                    name="Global main user",
                    current_dialogue_id=1,
                    current_topic_slug=None,
                    last_activity_at=now - timedelta(minutes=1),
                    created_at=now,
                ),
                User(
                    id=topic_user_id,
                    username=f"scope_global_topic_{topic_user_id}",
                    name="Global topic user",
                    current_dialogue_id=1,
                    current_topic_slug=topic_slug,
                    last_activity_at=now - timedelta(minutes=1),
                    created_at=now,
                ),
            ])
            campaign = FollowupCampaign(
                name="Global scope regression",
                scope="global",
                is_active=1,
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()
            session.add(FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Global scope message",
            ))
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()
        await process_generic_followups(
            fake_bot,
            session_maker=self.session_maker,
            scope="global",
            user_id=main_user_id,
        )
        await process_generic_followups(
            fake_bot,
            session_maker=self.session_maker,
            scope="global",
            user_id=topic_user_id,
        )

        sent_ids = [call.args[0] for call in fake_bot.send_message.call_args_list]
        self.assertCountEqual(sent_ids, [main_user_id, topic_user_id])

    async def test_followup_scope_main_excludes_topic_users(self):
        """Main campaigns send only to users whose current topic is empty."""
        from time_utils import msk_now

        main_user_id = self._unique_id(18300000)
        topic_user_id = self._unique_id(18400000)
        topic_slug = f"scope_main_{uuid.uuid4().hex[:8]}"
        now = msk_now()

        async with self.session_maker() as session:
            session.add(Topic(slug=topic_slug, name="Main scope test topic"))
            session.add_all([
                User(
                    id=main_user_id,
                    username=f"scope_main_main_{main_user_id}",
                    name="Main dialog user",
                    current_dialogue_id=1,
                    current_topic_slug=None,
                    last_activity_at=now - timedelta(hours=1),
                    created_at=now,
                ),
                User(
                    id=topic_user_id,
                    username=f"scope_main_topic_{topic_user_id}",
                    name="Topic dialog user",
                    current_dialogue_id=1,
                    current_topic_slug=topic_slug,
                    last_activity_at=now - timedelta(hours=1),
                    created_at=now,
                ),
            ])
            campaign = FollowupCampaign(
                name="Main scope regression",
                scope="main",
                is_active=1,
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()
            session.add(FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Main scope message",
            ))
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()
        await process_generic_followups(
            fake_bot,
            session_maker=self.session_maker,
            scope="main",
            user_id=main_user_id,
        )
        await process_generic_followups(
            fake_bot,
            session_maker=self.session_maker,
            scope="main",
            user_id=topic_user_id,
        )

        sent_ids = [call.args[0] for call in fake_bot.send_message.call_args_list]
        self.assertEqual(sent_ids, [main_user_id])

    async def test_followup_scope_topic_sends_only_to_selected_topic(self):
        """Topic campaigns send only to users currently in the configured topic."""
        from time_utils import msk_now

        selected_user_id = self._unique_id(18500000)
        other_user_id = self._unique_id(18600000)
        selected_slug = f"scope_topic_selected_{uuid.uuid4().hex[:8]}"
        other_slug = f"scope_topic_other_{uuid.uuid4().hex[:8]}"
        now = msk_now()

        async with self.session_maker() as session:
            session.add_all([
                Topic(slug=selected_slug, name="Selected topic"),
                Topic(slug=other_slug, name="Other topic"),
                User(
                    id=selected_user_id,
                    username=f"scope_topic_selected_{selected_user_id}",
                    name="Selected topic user",
                    current_dialogue_id=1,
                    current_topic_slug=selected_slug,
                    last_activity_at=now - timedelta(hours=1),
                    created_at=now,
                ),
                User(
                    id=other_user_id,
                    username=f"scope_topic_other_{other_user_id}",
                    name="Other topic user",
                    current_dialogue_id=1,
                    current_topic_slug=other_slug,
                    last_activity_at=now - timedelta(hours=1),
                    created_at=now,
                ),
            ])
            campaign = FollowupCampaign(
                name="Topic scope regression",
                scope="topic",
                topic_slug=selected_slug,
                is_active=1,
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()
            session.add(FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Topic scope message",
            ))
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()
        await process_generic_followups(
            fake_bot,
            session_maker=self.session_maker,
            scope="topic",
            user_id=selected_user_id,
        )
        await process_generic_followups(
            fake_bot,
            session_maker=self.session_maker,
            scope="topic",
            user_id=other_user_id,
        )

        sent_ids = [call.args[0] for call in fake_bot.send_message.call_args_list]
        self.assertEqual(sent_ids, [selected_user_id])

    async def test_followup_scope_rechecks_topic_before_send_after_switch(self):
        """A user switching topics after selection is skipped before Telegram send."""
        from time_utils import msk_now
        import followups as followups_module

        user_id = self._unique_id(18700000)
        selected_slug = f"scope_switch_selected_{uuid.uuid4().hex[:8]}"
        switched_slug = f"scope_switch_other_{uuid.uuid4().hex[:8]}"
        now = msk_now()

        async with self.session_maker() as session:
            session.add_all([
                Topic(slug=selected_slug, name="Switch selected topic"),
                Topic(slug=switched_slug, name="Switch other topic"),
                User(
                    id=user_id,
                    username=f"scope_switch_{user_id}",
                    name="Switching topic user",
                    current_dialogue_id=1,
                    current_topic_slug=selected_slug,
                    last_activity_at=now - timedelta(hours=1),
                    created_at=now,
                ),
            ])
            campaign = FollowupCampaign(
                name="Topic switch regression",
                scope="topic",
                topic_slug=selected_slug,
                is_active=1,
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()
            session.add(FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Must not send after topic switch",
            ))
            await session.commit()

        original_get_or_create = followups_module.get_or_create_active_followup_run
        switched = False

        async def switch_topic_then_create_run(session, **kwargs):
            nonlocal switched
            if not switched:
                async with self.session_maker() as switch_session:
                    switched_user = await switch_session.get(User, user_id)
                    switched_user.current_topic_slug = switched_slug
                    await switch_session.commit()
                switched = True
            return await original_get_or_create(session, **kwargs)

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()
        with patch.object(
            followups_module,
            "get_or_create_active_followup_run",
            side_effect=switch_topic_then_create_run,
        ):
            delivered = await process_generic_followups(
                fake_bot,
                session_maker=self.session_maker,
                scope="topic",
                user_id=user_id,
            )

        self.assertEqual(delivered, 0)
        fake_bot.send_message.assert_not_awaited()

    async def test_followup_scope_rechecks_topic_after_ai_generation(self):
        """A topic switch while an AI step is generating prevents the send."""
        from time_utils import msk_now

        user_id = self._unique_id(18800000)
        selected_slug = f"scope_ai_selected_{uuid.uuid4().hex[:8]}"
        switched_slug = f"scope_ai_switched_{uuid.uuid4().hex[:8]}"
        now = msk_now()

        async with self.session_maker() as session:
            session.add_all([
                Topic(slug=selected_slug, name="AI selected topic"),
                Topic(slug=switched_slug, name="AI switched topic"),
                User(
                    id=user_id,
                    username=f"scope_ai_{user_id}",
                    name="AI topic user",
                    current_dialogue_id=1,
                    current_topic_slug=selected_slug,
                    last_activity_at=now - timedelta(minutes=1),
                    created_at=now,
                ),
            ])
            campaign = FollowupCampaign(
                name="AI generation scope regression",
                scope="topic",
                topic_slug=selected_slug,
                is_active=1,
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()
            session.add(FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                step_type="ai",
                ai_instruction="Напомни о практике",
                message_text="Fallback message",
            ))
            await session.commit()

        async def generate_after_switch(*args, **kwargs):
            async with self.session_maker() as switch_session:
                switched_user = await switch_session.get(User, user_id)
                switched_user.current_topic_slug = switched_slug
                await switch_session.commit()
            return "AI response generated after topic switch"

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()
        with patch(
            "ai_integration.get_standalone_ai_response",
            new=AsyncMock(side_effect=generate_after_switch),
        ):
            delivered = await process_generic_followups(
                fake_bot,
                session_maker=self.session_maker,
                scope="topic",
                user_id=user_id,
            )

        self.assertEqual(delivered, 0)
        fake_bot.send_message.assert_not_awaited()

    async def test_followup_scope_rechecks_topic_after_retry_wait(self):
        """A topic switch during TelegramRetryAfter wait prevents the retry send."""
        from time_utils import msk_now
        import followups as followups_module

        user_id = self._unique_id(18900000)
        selected_slug = f"scope_retry_selected_{uuid.uuid4().hex[:8]}"
        switched_slug = f"scope_retry_switched_{uuid.uuid4().hex[:8]}"
        now = msk_now()

        async with self.session_maker() as session:
            session.add_all([
                Topic(slug=selected_slug, name="Retry selected topic"),
                Topic(slug=switched_slug, name="Retry switched topic"),
                User(
                    id=user_id,
                    username=f"scope_retry_{user_id}",
                    name="Retry topic user",
                    current_dialogue_id=1,
                    current_topic_slug=selected_slug,
                    last_activity_at=now - timedelta(minutes=1),
                    created_at=now,
                ),
            ])
            campaign = FollowupCampaign(
                name="Retry scope regression",
                scope="topic",
                topic_slug=selected_slug,
                is_active=1,
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()
            session.add(FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Retry scope message",
            ))
            await session.commit()

        attempts = 0

        async def send_with_retry(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise TelegramRetryAfter(method="sendMessage", message="Flood", retry_after=0.01)

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock(side_effect=send_with_retry)
        original_sleep = followups_module.asyncio.sleep
        switched = False

        async def switch_during_retry(delay):
            nonlocal switched
            if not switched and delay <= 0.02:
                async with self.session_maker() as switch_session:
                    switched_user = await switch_session.get(User, user_id)
                    switched_user.current_topic_slug = switched_slug
                    await switch_session.commit()
                switched = True
                return
            await original_sleep(delay)

        with patch.object(followups_module.asyncio, "sleep", new=switch_during_retry):
            delivered = await process_generic_followups(
                fake_bot,
                session_maker=self.session_maker,
                scope="topic",
                user_id=user_id,
            )

        self.assertTrue(switched)
        self.assertEqual(delivered, 0)
        self.assertEqual(attempts, 1)

    async def test_followup_rechecks_crisis_flag_after_retry_wait(self):
        """A crisis flag raised during TelegramRetryAfter wait prevents the retry send."""
        from time_utils import msk_now
        import followups as followups_module

        user_id = self._unique_id(19000000)
        topic_slug = f"scope_crisis_retry_{uuid.uuid4().hex[:8]}"
        now = msk_now()

        async with self.session_maker() as session:
            session.add_all([
                Topic(slug=topic_slug, name="Crisis retry topic"),
                User(
                    id=user_id,
                    username=f"scope_crisis_retry_{user_id}",
                    name="Crisis retry user",
                    current_dialogue_id=1,
                    current_topic_slug=topic_slug,
                    crisis_detected_at=None,
                    last_activity_at=now - timedelta(minutes=1),
                    created_at=now,
                ),
            ])
            campaign = FollowupCampaign(
                name="Crisis retry regression",
                scope="topic",
                topic_slug=topic_slug,
                is_active=1,
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()
            session.add(FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Crisis retry message",
            ))
            await session.commit()

        attempts = 0

        async def send_with_retry(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise TelegramRetryAfter(method="sendMessage", message="Flood", retry_after=0.01)

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock(side_effect=send_with_retry)
        original_sleep = followups_module.asyncio.sleep
        crisis_set = False

        async def set_crisis_during_retry(delay):
            nonlocal crisis_set
            if not crisis_set and delay <= 0.02:
                async with self.session_maker() as crisis_session:
                    crisis_user = await crisis_session.get(User, user_id)
                    crisis_user.crisis_detected_at = msk_now()
                    await crisis_session.commit()
                crisis_set = True
                return
            await original_sleep(delay)

        with patch.object(followups_module.asyncio, "sleep", new=set_crisis_during_retry):
            delivered = await process_generic_followups(
                fake_bot,
                session_maker=self.session_maker,
                scope="topic",
                user_id=user_id,
            )

        self.assertTrue(crisis_set)
        self.assertEqual(delivered, 0)
        self.assertEqual(attempts, 1)

    async def test_09_concurrent_automation_event_dispatch_fake_telegram_count_20_workers(self):
        """Scenario 9: 20 concurrent event dispatches execute simultaneously.
        Guarantees that Fake Telegram mock counts total messages sent == 1.
        """
        user_id = self._unique_id(14000000)
        await self._create_test_user(user_id, f"pg_auto_mock_{user_id}")

        event_name = f"auto_event_{uuid.uuid4().hex[:8]}"
        async with self.session_maker() as session:
            handler = AutomationHandler(
                name="PG Concurrency Handler",
                scope="global",
                event_name=event_name,
                action_type="send_user_message",
                action_payload_json=json.dumps({"text": "Automation triggered!"}),
                is_active=1,
            )
            session.add(handler)
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()

        async def worker():
            async with self.session_maker() as session:
                await dispatch_automation_events(
                    fake_bot,
                    session,
                    user_id=user_id,
                    dialogue_id=1,
                    scope="global",
                    events=[event_name],
                )
                await session.commit()

        await asyncio.gather(*[worker() for _ in range(20)])

        self.assertEqual(
            fake_bot.send_message.call_count,
            1,
            f"Expected Fake Telegram to receive exactly 1 send_message call, got {fake_bot.send_message.call_count}",
        )

    async def test_10_concurrent_mailing_delivery_fake_telegram_count_20_workers(self):
        """Scenario 10: 20 concurrent workers try to deliver a mailing to the same recipient.
        Guarantees that Fake Telegram mock counts total messages sent == 1.
        """
        user_id = self._unique_id(15000000)
        await self._create_test_user(user_id, f"pg_mail_mock_{user_id}")

        async with self.session_maker() as session:
            mailing = Mailing(
                text="PG Concurrency Mailing",
                target_audience="all",
                status="sending",
                created_at=datetime.utcnow(),
            )
            session.add(mailing)
            await session.commit()
            mailing_id = mailing.id

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()

        async def worker():
            async with self.session_maker() as session:
                claimed = await claim_mailing_recipient(session, mailing_id, user_id)
                if not claimed:
                    return False
                await session.commit()

                ok, status_code, err_msg = await send_mailing_to_recipient(
                    fake_bot, user_id, mailing, session=session
                )
                await update_delivery_status(session, mailing_id, user_id, status_code, error=err_msg)
                await session.commit()
                return True

        results = await asyncio.gather(*[worker() for _ in range(20)])
        self.assertEqual(sum(1 for r in results if r is True), 1)
        self.assertEqual(
            fake_bot.send_message.call_count,
            1,
            f"Expected Fake Telegram to receive exactly 1 send_message call, got {fake_bot.send_message.call_count}",
        )

    async def test_11_concurrent_failed_followup_retry_fake_telegram_count_20_workers(self):
        """Scenario 11: 20 concurrent workers try to retry a failed delivery.
        Guarantees that CAS transitions status from 'failed' to 'delivering' with a unique claim_token,
        and Fake Telegram mock receives exactly 1 send_message call.
        """
        from time_utils import msk_now
        user_id = self._unique_id(16000000)
        async with self.session_maker() as session:
            user = User(
                id=user_id,
                username=f"pg_fu_failed_{user_id}",
                name=f"pg_fu_failed_{user_id}",
                referral_balance=0,
                last_activity_at=msk_now() - timedelta(minutes=30),
                created_at=datetime.utcnow(),
            )
            session.add(user)
            await session.commit()

        scope = f"scope_{uuid.uuid4().hex[:8]}"
        async with self.session_maker() as session:
            campaign = FollowupCampaign(
                name="PG Failed Retry Campaign",
                scope=scope,
                is_active=1,
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()

            step = FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Retry message!",
            )
            session.add(step)
            await session.flush()

            run = FollowupRun(
                campaign_id=campaign.id,
                user_id=user_id,
                dialogue_id=1,
                run_number=1,
                status="active",
            )
            session.add(run)
            await session.flush()

            # Pre-insert delivery in 'failed' status
            delivery = FollowupDelivery(
                campaign_id=campaign.id,
                step_id=step.id,
                user_id=user_id,
                dialogue_id=1,
                run_id=run.id,
                status="failed",
                delivered_at=msk_now() - timedelta(minutes=10),
            )
            session.add(delivery)
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()

        async def worker():
            await process_generic_followups(fake_bot, session_maker=self.session_maker, scope=scope, user_id=user_id)

        await asyncio.gather(*[worker() for _ in range(20)])

        self.assertEqual(
            fake_bot.send_message.call_count,
            1,
            f"Expected Fake Telegram to receive exactly 1 send_message call on failed retry, got {fake_bot.send_message.call_count}",
        )

        async with self.session_maker() as session:
            final_deliv = await session.scalar(
                select(FollowupDelivery).where(
                    FollowupDelivery.step_id == step.id,
                    FollowupDelivery.user_id == user_id,
                    FollowupDelivery.run_id == run.id,
                )
            )
            self.assertEqual(final_deliv.status, "delivered")

    async def test_12_concurrent_stale_delivering_followup_retry_20_workers(self):
        """Scenario 12: 20 concurrent workers encounter a delivery stuck in 'delivering' status for > 300s.
        Guarantees that CAS reclaims the stale lease and Fake Telegram receives exactly 1 send_message call.
        """
        from time_utils import msk_now
        user_id = self._unique_id(17000000)
        async with self.session_maker() as session:
            user = User(
                id=user_id,
                username=f"pg_fu_stale_{user_id}",
                name=f"pg_fu_stale_{user_id}",
                referral_balance=0,
                last_activity_at=msk_now() - timedelta(minutes=30),
                created_at=datetime.utcnow(),
            )
            session.add(user)
            await session.commit()

        scope = f"scope_{uuid.uuid4().hex[:8]}"
        async with self.session_maker() as session:
            campaign = FollowupCampaign(
                name="PG Stale Delivering Campaign",
                scope=scope,
                is_active=1,
                quiet_hours_start=0,
                quiet_hours_end=0,
            )
            session.add(campaign)
            await session.flush()

            step = FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Stale recovery message!",
            )
            session.add(step)
            await session.flush()

            run = FollowupRun(
                campaign_id=campaign.id,
                user_id=user_id,
                dialogue_id=1,
                run_number=1,
                status="active",
            )
            session.add(run)
            await session.flush()

            # Pre-insert delivery in 'delivering' status from 10 minutes ago with old token
            delivery = FollowupDelivery(
                campaign_id=campaign.id,
                step_id=step.id,
                user_id=user_id,
                dialogue_id=1,
                run_id=run.id,
                status="delivering",
                claim_token="old_crashed_token_123",
                delivered_at=msk_now() - timedelta(minutes=10),
            )
            session.add(delivery)
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()

        async def worker():
            await process_generic_followups(fake_bot, session_maker=self.session_maker, scope=scope, user_id=user_id)

        await asyncio.gather(*[worker() for _ in range(20)])

        self.assertEqual(
            fake_bot.send_message.call_count,
            1,
            f"Expected Fake Telegram to receive exactly 1 send_message call on stale delivering recovery, got {fake_bot.send_message.call_count}",
        )

        async with self.session_maker() as session:
            final_deliv = await session.scalar(
                select(FollowupDelivery).where(
                    FollowupDelivery.step_id == step.id,
                    FollowupDelivery.user_id == user_id,
                    FollowupDelivery.run_id == run.id,
                )
            )
            self.assertEqual(final_deliv.status, "delivered")
            self.assertNotEqual(final_deliv.claim_token, "old_crashed_token_123")

    async def test_13_quiet_hours_boundaries_block_and_release_followups(self):
        """Quiet hours block at 23:00 and release exactly at 09:00 MSK."""
        user_id = self._unique_id(17500000)
        at_0859 = datetime(2026, 10, 5, 8, 59, 0)
        at_0900 = datetime(2026, 10, 5, 9, 0, 0)
        at_2300 = datetime(2026, 10, 5, 23, 0, 0)

        self.assertTrue(is_in_quiet_hours(at_2300, 23, 9))
        self.assertTrue(is_in_quiet_hours(at_0859, 23, 9))
        self.assertFalse(is_in_quiet_hours(at_0900, 23, 9))

        async with self.session_maker() as session:
            session.add(User(
                id=user_id,
                username=f"pg_quiet_boundary_{user_id}",
                name=f"pg_quiet_boundary_{user_id}",
                referral_balance=0,
                last_activity_at=at_0900 - timedelta(minutes=30),
                created_at=datetime.utcnow(),
            ))
            await session.commit()

        scope = f"scope_{uuid.uuid4().hex[:8]}"
        async with self.session_maker() as session:
            campaign = FollowupCampaign(
                name="PG Quiet Boundary Campaign",
                scope=scope,
                is_active=1,
                quiet_hours_start=23,
                quiet_hours_end=9,
            )
            session.add(campaign)
            await session.flush()
            session.add(FollowupStep(
                campaign_id=campaign.id,
                step_number=1,
                delay_minutes=0,
                message_text="Quiet boundary message!",
            ))
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()

        with patch("followups.msk_now", return_value=at_0859):
            await process_generic_followups(
                fake_bot,
                session_maker=self.session_maker,
                scope=scope,
                user_id=user_id,
            )
        self.assertEqual(fake_bot.send_message.call_count, 0)

        with patch("followups.msk_now", return_value=at_2300):
            await process_generic_followups(
                fake_bot,
                session_maker=self.session_maker,
                scope=scope,
                user_id=user_id,
            )
        self.assertEqual(fake_bot.send_message.call_count, 0)

        with patch("followups.msk_now", return_value=at_0900):
            delivered = await process_generic_followups(
                fake_bot,
                session_maker=self.session_maker,
                scope=scope,
                user_id=user_id,
            )
        self.assertEqual(delivered, 1)
        self.assertEqual(fake_bot.send_message.call_count, 1)

    async def test_13_mailing_stale_delivering_recovery(self):
        """Scenario 13: A mailing recipient stuck in 'delivering' status for > 300s is reclaimed and delivered."""
        user_id = self._unique_id(18000000)
        await self._create_test_user(user_id, f"pg_mail_stale_{user_id}")

        async with self.session_maker() as session:
            mailing = Mailing(
                text="Stale Mailing Recovery",
                target_audience="all",
                status="sending",
                created_at=datetime.utcnow(),
            )
            session.add(mailing)
            await session.flush()
            mailing_id = mailing.id

            # Pre-insert recipient in 'delivering' status from 10 minutes ago
            stale_log = MailingDeliveryLog(
                mailing_id=mailing_id,
                user_id=user_id,
                status="delivering",
                sent_at=datetime.utcnow() - timedelta(seconds=600),
            )
            session.add(stale_log)
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()

        # Reclaim stale recipient
        async with self.session_maker() as session:
            claimed = await claim_mailing_recipient(session, mailing_id, user_id)
            self.assertTrue(claimed, "Stale delivering recipient should be reclaimed after lease expiry")
            await session.commit()

            ok, status_code, err_msg = await send_mailing_to_recipient(
                fake_bot, user_id, mailing, session=session
            )
            await update_delivery_status(session, mailing_id, user_id, status_code, error=err_msg)
            await session.commit()

        self.assertEqual(fake_bot.send_message.call_count, 1)

        async with self.session_maker() as session:
            final_log = await session.scalar(
                select(MailingDeliveryLog).where(
                    MailingDeliveryLog.mailing_id == mailing_id,
                    MailingDeliveryLog.user_id == user_id,
                )
            )
            self.assertEqual(final_log.status, "delivered")

    async def test_14_automation_crash_window_and_stale_recovery(self):
        """Scenario 14: An automation event action stuck in 'delivering' status for > 300s is recovered and delivered."""
        user_id = self._unique_id(19000000)
        await self._create_test_user(user_id, f"pg_auto_stale_{user_id}")

        event_name = f"stale_event_{uuid.uuid4().hex[:6]}"
        async with self.session_maker() as session:
            handler = AutomationHandler(
                name="Stale Recovery Handler",
                scope="global",
                event_name=event_name,
                action_type="send_user_message",
                action_payload_json=json.dumps({"text": "Recovered action message"}),
                is_active=1,
            )
            session.add(handler)
            await session.flush()
            handler_id = handler.id

            # Pre-insert execution in 'delivering' status from 10 minutes ago
            exec_key = f"auto-exec:{handler_id}:{user_id}:1:{event_name}"
            stale_exec = AutomationActionExecution(
                handler_id=handler_id,
                user_id=user_id,
                event_name=event_name,
                execution_key=exec_key,
                status="delivering",
                created_at=datetime.utcnow() - timedelta(seconds=600),
                updated_at=datetime.utcnow() - timedelta(seconds=600),
            )
            session.add(stale_exec)
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()

        async with self.session_maker() as session:
            await dispatch_automation_events(
                fake_bot,
                session,
                user_id=user_id,
                dialogue_id=1,
                scope="global",
                events=[event_name],
            )
            await session.commit()

        self.assertEqual(fake_bot.send_message.call_count, 1)

        async with self.session_maker() as session:
            final_exec = await session.scalar(
                select(AutomationActionExecution).where(
                    AutomationActionExecution.handler_id == handler_id,
                    AutomationActionExecution.user_id == user_id,
                )
            )
            self.assertEqual(final_exec.status, "delivered")

    async def test_15_concurrent_stale_automation_recovery(self):
        """Pre-inserts a stale 'delivering' execution (> 300s) and runs 20 concurrent workers.

        Verifies:
        - Exactly one worker wins the CAS lease recovery.
        - Telegram send_message is invoked exactly once (call_count == 1).
        - Status ends in 'delivered'.
        """
        user_id = 888000000 + random.randint(100000, 999999)
        event_name = f"concurrent_stale_{user_id}"
        async with self.session_maker() as session:
            user = User(
                id=user_id,
                username="stale_concurrent_user",
                first_name="Stale",
            )
            session.add(user)
            handler = AutomationHandler(
                name="Stale Concurrent Recovery Handler",
                event_name=event_name,
                scope="global",
                action_type="send_admin_message",
                action_payload_json=json.dumps({"text": "Alert: {user_id}"}),
                is_active=True,
            )
            session.add(handler)
            await session.flush()
            handler_id = handler.id

            exec_key = f"auto-exec:{handler_id}:{user_id}:1:{event_name}"
            stale_exec = AutomationActionExecution(
                handler_id=handler_id,
                user_id=user_id,
                event_name=event_name,
                execution_key=exec_key,
                status="delivering",
                created_at=datetime.utcnow() - timedelta(seconds=600),
                updated_at=datetime.utcnow() - timedelta(seconds=600),
            )
            session.add(stale_exec)
            await session.commit()

        fake_bot = AsyncMock(spec=Bot)
        fake_bot.send_message = AsyncMock()

        from unittest.mock import patch
        with patch("automation_events.get_all_admin_ids", new=AsyncMock(return_value=[999999999])):
            async def worker():
                async with self.session_maker() as session:
                    await dispatch_automation_events(
                        fake_bot,
                        session,
                        user_id=user_id,
                        dialogue_id=1,
                        scope="global",
                        events=[event_name],
                    )
                    await session.commit()

            await asyncio.gather(*(worker() for _ in range(20)))

        # Assert exactly one worker sent the message
        self.assertEqual(fake_bot.send_message.call_count, 1)

        async with self.session_maker() as session:
            final_exec = await session.scalar(
                select(AutomationActionExecution).where(
                    AutomationActionExecution.handler_id == handler_id,
                    AutomationActionExecution.user_id == user_id,
                )
            )
            self.assertEqual(final_exec.status, "delivered")


class PostgreSQLJournalConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    """PostgreSQL 18 MVCC Concurrency & Constraint Verification for Journal Feature."""

    async def asyncSetUp(self):
        self.engine = None
        try:
            self.engine = create_async_engine(
                POSTGRES_URL,
                connect_args={"timeout": 5},
                pool_size=30,
                max_overflow=20,
            )
            async with self.engine.begin() as conn:
                from database import (
                    JournalConfig,
                    JournalSettings,
                    JournalQuestion,
                    JournalEntry,
                    JournalAnswer,
                    JournalReward,
                    JournalAiOperation,
                    User,
                )
                await conn.run_sync(Base.metadata.create_all)
                await conn.execute(text("ALTER TABLE users ADD COLUMN IF NOT EXISTS journal_points INTEGER NOT NULL DEFAULT 0;"))
            self.session_maker = async_sessionmaker(
                bind=self.engine, class_=AsyncSession, expire_on_commit=False
            )
        except Exception as exc:
            self.skipTest(f"PostgreSQL is NOT reachable at {POSTGRES_URL} ({exc}).")

    async def asyncTearDown(self):
        if self.engine:
            await self.engine.dispose()

    def _unique_id(self, base: int) -> int:
        return base + random.randint(1, 900000000)

    async def _create_test_user(self, user_id: int, username: str = "pg_j_user") -> User:
        async with self.session_maker() as session:
            existing = await session.get(User, user_id)
            if existing:
                return existing
            u = User(
                id=user_id,
                username=username,
                journal_points=0,
                balance=100.0,
                created_at=datetime.utcnow(),
            )
            session.add(u)
            await session.commit()
            return u

    async def test_journal_01_schema_creation_and_unique_entry_date_20_workers(self):
        """20 workers concurrently attempt to create JournalEntry for same user and date."""
        from database import JournalEntry
        user_id = self._unique_id(3000000)
        await self._create_test_user(user_id)
        today = datetime.utcnow().date()

        inserted_count = 0

        async def worker():
            nonlocal inserted_count
            async with self.session_maker() as session:
                try:
                    async with session.begin_nested():
                        entry = JournalEntry(
                            user_id=user_id,
                            reflection_date=today,
                            status="in_progress",
                            questions_snapshot_json="[]",
                            started_at=datetime.utcnow(),
                        )
                        session.add(entry)
                        await session.flush()
                    await session.commit()
                    inserted_count += 1
                except IntegrityError:
                    await session.rollback()

        await asyncio.gather(*(worker() for _ in range(20)))

        # Exactly 1 winner
        self.assertEqual(inserted_count, 1)

        # Database contains exactly 1 row
        async with self.session_maker() as session:
            rows = (await session.scalars(
                select(JournalEntry).where(
                    JournalEntry.user_id == user_id,
                    JournalEntry.reflection_date == today,
                )
            )).all()
            self.assertEqual(len(rows), 1)

    async def test_journal_02_answer_fk_behavior_after_question_deletion(self):
        """JournalAnswer FK integrity when JournalQuestion is deleted in PostgreSQL."""
        from database import JournalEntry, JournalQuestion, JournalAnswer
        user_id = self._unique_id(3100000)
        await self._create_test_user(user_id)
        today = datetime.utcnow().date()

        async with self.session_maker() as session:
            q = JournalQuestion(text="Test question for FK", order_num=1, is_active=True)
            session.add(q)
            entry = JournalEntry(
                user_id=user_id,
                reflection_date=today,
                status="completed",
                questions_snapshot_json="[]",
                started_at=datetime.utcnow(),
            )
            session.add(entry)
            await session.flush()

            ans = JournalAnswer(
                entry_id=entry.id,
                question_id=q.id,
                position=1,
                question_text_snapshot="Test question for FK",
                answer_text="Answer text",
            )
            session.add(ans)
            await session.commit()

            q_id = q.id
            ans_id = ans.id

        # Delete question via approved pattern: UPDATE answers SET question_id=NULL then DELETE
        async with self.session_maker() as session:
            await session.execute(
                update(JournalAnswer).where(JournalAnswer.question_id == q_id).values(question_id=None)
            )
            await session.execute(
                delete(JournalQuestion).where(JournalQuestion.id == q_id)
            )
            await session.commit()

        # Verify answer remains with question_id = NULL and snapshot preserved
        async with self.session_maker() as session:
            ans_refreshed = await session.get(JournalAnswer, ans_id)
            self.assertIsNotNone(ans_refreshed)
            self.assertIsNone(ans_refreshed.question_id)
            self.assertEqual(ans_refreshed.question_text_snapshot, "Test question for FK")
            self.assertEqual(ans_refreshed.answer_text, "Answer text")

    async def test_journal_03_point_claim_concurrency_20_workers(self):
        """20 workers attempt atomic points claim via CAS RETURNING points_awarded."""
        from database import JournalEntry, User
        user_id = self._unique_id(3200000)
        await self._create_test_user(user_id)
        today = datetime.utcnow().date()

        async with self.session_maker() as session:
            entry = JournalEntry(
                user_id=user_id,
                reflection_date=today,
                status="completed",
                questions_snapshot_json="[]",
                started_at=datetime.utcnow(),
            )
            session.add(entry)
            await session.commit()
            entry_id = entry.id

        claim_wins = 0

        async def worker():
            nonlocal claim_wins
            now = datetime.utcnow()
            async with self.session_maker() as session:
                claim_stmt = (
                    update(JournalEntry)
                    .where(
                        JournalEntry.id == entry_id,
                        JournalEntry.user_id == user_id,
                        JournalEntry.points_awarded_at == None,
                    )
                    .values(
                        points_awarded=10,
                        points_awarded_at=now,
                    )
                    .returning(JournalEntry.points_awarded)
                )
                awarded = (await session.execute(claim_stmt)).scalar()
                if awarded is not None and awarded > 0:
                    claim_wins += 1
                    await session.execute(
                        update(User)
                        .where(User.id == user_id)
                        .values(journal_points=User.journal_points + awarded)
                    )
                await session.commit()

        await asyncio.gather(*(worker() for _ in range(20)))

        # Exactly 1 worker claimed points
        self.assertEqual(claim_wins, 1)

        async with self.session_maker() as session:
            u = await session.get(User, user_id)
            self.assertEqual(u.journal_points, 10)
            e = await session.get(JournalEntry, entry_id)
            self.assertEqual(e.points_awarded, 10)
            self.assertIsNotNone(e.points_awarded_at)

    async def test_journal_04_reward_unique_concurrent_claim_20_workers(self):
        """20 workers attempt to claim JournalReward cycle 1 concurrently."""
        from database import JournalReward
        user_id = self._unique_id(3300000)
        await self._create_test_user(user_id)

        reward_wins = 0

        async def worker():
            nonlocal reward_wins
            async with self.session_maker() as session:
                try:
                    async with session.begin_nested():
                        reward = JournalReward(
                            user_id=user_id,
                            cycle_number=1,
                            target_days=21,
                            days_granted=7,
                            granted_at=datetime.utcnow(),
                        )
                        session.add(reward)
                        await session.flush()
                    await session.commit()
                    reward_wins += 1
                except IntegrityError:
                    await session.rollback()

        await asyncio.gather(*(worker() for _ in range(20)))

        # Exactly 1 winner
        self.assertEqual(reward_wins, 1)

        # In DB, exactly 1 row with cycle_number=1
        async with self.session_maker() as session:
            rewards = (await session.scalars(
                select(JournalReward).where(JournalReward.user_id == user_id)
            )).all()
            self.assertEqual(len(rewards), 1)
            self.assertEqual(rewards[0].cycle_number, 1)

    async def test_journal_05_ai_operation_key_uniqueness_and_concurrency_20_workers(self):
        """20 workers concurrently attempt initiate_journal_ai_operation with same key."""
        from journal_service import initiate_journal_ai_operation
        user_id = self._unique_id(3400000)
        await self._create_test_user(user_id)
        op_key = f"pg_test_op:{user_id}:{uuid.uuid4().hex[:8]}"

        wins = 0
        loses = 0

        async def worker():
            nonlocal wins, loses
            async with self.session_maker() as session:
                op, won = await initiate_journal_ai_operation(
                    session=session,
                    operation_key=op_key,
                    user_id=user_id,
                    operation_type="daily_summary",
                )
                if won:
                    wins += 1
                else:
                    loses += 1

        await asyncio.gather(*(worker() for _ in range(20)))

        # Exactly 1 winner and 19 losers
        self.assertEqual(wins, 1)
        self.assertEqual(loses, 19)

    async def test_v6_clients_sort_crisis_first_and_last_action_postgres(self):
        """Verify admin_clients_list UNION ALL + crisis_first + null_action_last query on PostgreSQL 18."""
        from types import SimpleNamespace
        from unittest.mock import AsyncMock, patch
        from aiogram.fsm.context import FSMContext
        from aiogram.fsm.storage.base import StorageKey
        from aiogram.fsm.storage.memory import MemoryStorage
        import handlers
        from config import OWNER_IDS
        from database import Content, normalize_content_em_dashes

        prefix = f"pgv6sort_{uuid.uuid4().hex[:6]}"
        u_crisis = self._unique_id(4100000)
        u_recent = self._unique_id(4200000)
        u_older = self._unique_id(4300000)
        now = datetime(2026, 11, 19, 12, 0)

        async with self.session_maker() as session:
            session.add_all([
                User(
                    id=u_crisis,
                    username=f"{prefix}_crisis",
                    created_at=now - timedelta(days=90),
                    last_activity_at=now - timedelta(days=30),
                    crisis_detected_at=now - timedelta(days=30),
                ),
                User(
                    id=u_recent,
                    username=f"{prefix}_recent",
                    created_at=now - timedelta(days=60),
                    last_activity_at=now - timedelta(hours=1),
                ),
                User(
                    id=u_older,
                    username=f"{prefix}_older",
                    created_at=now - timedelta(days=10),
                    last_activity_at=now - timedelta(days=10),
                ),
            ])
            c_key = f"{prefix}_dash"
            session.add(Content(key=c_key, text_content="Проверка — тире"))
            await session.flush()
            await normalize_content_em_dashes(session)
            await session.commit()
            self.assertEqual((await session.get(Content, c_key)).text_content, "Проверка – тире")

        admin_id = OWNER_IDS[0]
        storage = MemoryStorage()
        state = FSMContext(storage=storage, key=StorageKey(bot_id=1, chat_id=admin_id, user_id=admin_id))
        await state.update_data(client_search_query=prefix)
        cb = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id),
            data="admin_clients_list_0",
            message=SimpleNamespace(chat=SimpleNamespace(id=admin_id), message_id=955),
            answer=AsyncMock(),
        )
        with patch.object(handlers, "async_session_maker", self.session_maker), \
             patch("handlers.send_smart_content", new_callable=AsyncMock) as mock_render:
            mock_render.return_value = SimpleNamespace(chat=SimpleNamespace(id=admin_id), message_id=955)
            await handlers.admin_clients_list(cb, state)

        markup = mock_render.call_args.args[3]
        labels = [
            btn.text
            for row in markup.inline_keyboard
            for btn in row
            if btn.callback_data and btn.callback_data.startswith("admin_user_profile_")
        ]
        self.assertEqual(
            labels,
            [
                f"🚨 @{prefix}_crisis",
                f"@{prefix}_recent",
                f"@{prefix}_older",
            ],
        )

    async def test_notification_dedup_two_workers_concurrent_and_restart_postgres(self):
        """PostgreSQL 18 MVCC: concurrent scheduler + payment_monitor and post-restart dedup send strictly once."""
        from unittest.mock import AsyncMock, patch
        import background_worker
        import database as db_mod
        import subscription_scheduler
        from database import (
            PaymentConfig,
            SubscriptionConfig,
            SubscriptionNotificationLog,
            UserSubscription,
        )

        uid = self._unique_id(4400000)
        end_dt = datetime(2026, 11, 23, 19, 54)
        warn_time = datetime(2026, 11, 21, 19, 0)
        exp_time = end_dt + timedelta(minutes=10)
        end_marker = end_dt.strftime("%Y%m%d%H%M")

        orig_pay_mode = None
        orig_sub_notifs = None
        restart_engine = None

        async with self.session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            if p_cfg:
                orig_pay_mode = p_cfg.mode
                p_cfg.mode = "subscription"
            else:
                session.add(PaymentConfig(id=1, mode="subscription"))

            s_cfg = await session.get(SubscriptionConfig, 1)
            if s_cfg:
                orig_sub_notifs = s_cfg.notifications_enabled
                s_cfg.notifications_enabled = False
            else:
                session.add(SubscriptionConfig(id=1, notifications_enabled=False, subscriptions_enabled=True))

            session.add(User(id=uid, first_name="PgRaceUser", username=f"pg_race_{uid}", subscription_end=end_dt))
            session.add(
                UserSubscription(
                    user_id=uid,
                    plan_id=None,
                    start_date=datetime(2026, 11, 16, 19, 54),
                    end_date=end_dt,
                    auto_renewal=False,
                    payment_provider="Trial Welcome",
                    discount_percent=0,
                )
            )
            await session.commit()

        try:
            bot = AsyncMock()
            with patch.object(subscription_scheduler, "async_session_maker", self.session_maker), \
                 patch.object(background_worker, "async_session_maker", self.session_maker), \
                 patch.object(db_mod, "async_session_maker", self.session_maker), \
                 patch.object(subscription_scheduler, "get_all_admin_ids", new=AsyncMock(return_value=set())):
                # 1. Repeated concurrent scheduler runs on 2d warning + payment_monitor -> strictly 1 send for uid
                await asyncio.gather(
                    *(subscription_scheduler.check_subscriptions(bot, now=warn_time) for _ in range(4))
                )
                await background_worker.process_payment_monitor(bot, now=end_dt - timedelta(hours=47, minutes=30))
                warn_sends = [c for c in bot.send_message.await_args_list if c.args and c.args[0] == uid]
                self.assertEqual(len(warn_sends), 1)

                # 2. Two distinct workers racing concurrently on expiry under real PostgreSQL 18 MVCC -> strictly 1 send
                bot.send_message.reset_mock()
                await asyncio.gather(
                    subscription_scheduler.check_subscriptions(bot, now=exp_time),
                    background_worker.process_payment_monitor(bot, now=exp_time),
                )
                exp_sends = [c for c in bot.send_message.await_args_list if c.args and c.args[0] == uid]
                self.assertEqual(len(exp_sends), 1)

            # 3. Simulated process restart with a fresh PostgreSQL engine/pool -> 0 duplicate sends
            async with self.session_maker() as session:
                user = await session.get(User, uid)
                user.subscription_end = end_dt
                await session.commit()

            restart_engine = create_async_engine(POSTGRES_URL, connect_args={"timeout": 5})
            restart_sessions = async_sessionmaker(bind=restart_engine, class_=AsyncSession, expire_on_commit=False)
            bot_restarted = AsyncMock()
            with patch.object(subscription_scheduler, "async_session_maker", restart_sessions), \
                 patch.object(background_worker, "async_session_maker", restart_sessions), \
                 patch.object(db_mod, "async_session_maker", restart_sessions), \
                 patch.object(subscription_scheduler, "get_all_admin_ids", new=AsyncMock(return_value=set())):
                await subscription_scheduler.check_subscriptions(bot_restarted, now=warn_time + timedelta(minutes=15))
                await subscription_scheduler.check_subscriptions(bot_restarted, now=exp_time + timedelta(minutes=15))
                await background_worker.process_payment_monitor(bot_restarted, now=exp_time + timedelta(minutes=20))
            restarted_sends = [c for c in bot_restarted.send_message.await_args_list if c.args and c.args[0] == uid]
            self.assertEqual(len(restarted_sends), 0)

            async with self.session_maker() as session:
                logs = (
                    await session.execute(
                        select(SubscriptionNotificationLog).where(
                            SubscriptionNotificationLog.recipient_id == uid,
                            SubscriptionNotificationLog.notification_key == f"sub_expired:{end_marker}",
                        )
                    )
                ).scalars().all()
                self.assertEqual(len(logs), 1)
                self.assertEqual(logs[0].status, "sent")
        finally:
            if restart_engine is not None:
                await restart_engine.dispose()
            async with self.session_maker() as session:
                await session.execute(
                    delete(SubscriptionNotificationLog).where(SubscriptionNotificationLog.recipient_id == uid)
                )
                await session.execute(delete(UserSubscription).where(UserSubscription.user_id == uid))
                await session.execute(delete(User).where(User.id == uid))
                if orig_pay_mode is not None:
                    p_cfg = await session.get(PaymentConfig, 1)
                    if p_cfg:
                        p_cfg.mode = orig_pay_mode
                if orig_sub_notifs is not None:
                    s_cfg = await session.get(SubscriptionConfig, 1)
                    if s_cfg:
                        s_cfg.notifications_enabled = orig_sub_notifs
                await session.commit()

    async def test_postgresql_compat_migration_preserves_existing_data(self):
        """PostgreSQL 18 schema + data migration restores broken_streak_message and seeds notif_* without losing data."""
        from database import (
            Content,
            DEFAULT_HABIT_BROKEN_STREAK_MESSAGE,
            DEFAULT_NOTIF_TRIAL_DISCOUNT,
            HabitConfig,
            run_data_migrations,
        )

        orig_habit_snapshot = None
        orig_trial_expiring = None
        orig_trial_discount = None

        async with self.session_maker() as session:
            h_cfg = await session.get(HabitConfig, 1)
            if h_cfg:
                orig_habit_snapshot = (
                    h_cfg.mode,
                    h_cfg.is_paid,
                    h_cfg.streak_days,
                    h_cfg.reward_sequence,
                    h_cfg.time_window_minutes,
                    h_cfg.final_message,
                    h_cfg.broken_streak_message,
                )
            else:
                h_cfg = HabitConfig(id=1)
                session.add(h_cfg)
            h_cfg.mode = "custom"
            h_cfg.is_paid = False
            h_cfg.streak_days = 10
            h_cfg.reward_sequence = "П,О,Б,Е,Д,А,!,!,!,!"
            h_cfg.time_window_minutes = 45
            h_cfg.final_message = "Победа PG!"

            c_exp = await session.get(Content, "notif_trial_expiring")
            if c_exp:
                orig_trial_expiring = c_exp.text_content
                c_exp.text_content = "PG кастомный текст до {date}"
            else:
                session.add(Content(key="notif_trial_expiring", text_content="PG кастомный текст до {date}"))

            c_disc = await session.get(Content, "notif_trial_discount")
            if c_disc:
                orig_trial_discount = c_disc.text_content
                await session.delete(c_disc)

            await session.commit()

        try:
            # Drop broken_streak_message to simulate a pre-migration PostgreSQL table, then migrate
            async with self.engine.begin() as conn:
                await conn.execute(text('ALTER TABLE "habit_config" DROP COLUMN IF EXISTS "broken_streak_message"'))
                await _ensure_postgresql_compat_schema(conn)
                col_check = await conn.execute(text(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_name = 'habit_config' AND column_name = 'broken_streak_message'"
                ))
                self.assertEqual(col_check.scalar(), "broken_streak_message")

                constraint_check = await conn.execute(text(
                    "SELECT constraint_name FROM information_schema.table_constraints "
                    "WHERE table_name = 'subscription_notification_logs' "
                    "  AND constraint_name = 'uq_sub_notif_recipient_key'"
                ))
                self.assertEqual(constraint_check.scalar(), "uq_sub_notif_recipient_key")

                notif_cols = await conn.execute(text(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_name = 'subscription_notification_logs' "
                    "  AND column_name IN ('status', 'claim_token')"
                ))
                self.assertEqual({row[0] for row in notif_cols.fetchall()}, {"status", "claim_token"})

            async with self.session_maker() as session:
                await run_data_migrations(session)

            async with self.session_maker() as session:
                migrated = await session.get(HabitConfig, 1)
                self.assertEqual(migrated.mode, "custom")
                self.assertFalse(migrated.is_paid)
                self.assertEqual(migrated.streak_days, 10)
                self.assertEqual(migrated.reward_sequence, "П,О,Б,Е,Д,А,!,!,!,!")
                self.assertEqual(migrated.time_window_minutes, 45)
                self.assertEqual(migrated.final_message, "Победа PG!")
                self.assertEqual(migrated.broken_streak_message, DEFAULT_HABIT_BROKEN_STREAK_MESSAGE)

                self.assertEqual((await session.get(Content, "notif_trial_expiring")).text_content, "PG кастомный текст до {date}")
                self.assertEqual((await session.get(Content, "notif_trial_discount")).text_content, DEFAULT_NOTIF_TRIAL_DISCOUNT)

                # Idempotency check: custom broken_streak_message survives a repeated migration run
                migrated.broken_streak_message = "PG кастомный срыв {reward}"
                await session.commit()

            async with self.engine.begin() as conn:
                await _ensure_postgresql_compat_schema(conn)
            async with self.session_maker() as session:
                await run_data_migrations(session)
                self.assertEqual((await session.get(HabitConfig, 1)).broken_streak_message, "PG кастомный срыв {reward}")
        finally:
            async with self.session_maker() as session:
                h_cfg = await session.get(HabitConfig, 1)
                if h_cfg and orig_habit_snapshot is not None:
                    (
                        h_cfg.mode,
                        h_cfg.is_paid,
                        h_cfg.streak_days,
                        h_cfg.reward_sequence,
                        h_cfg.time_window_minutes,
                        h_cfg.final_message,
                        h_cfg.broken_streak_message,
                    ) = orig_habit_snapshot
                c_exp = await session.get(Content, "notif_trial_expiring")
                if c_exp and orig_trial_expiring is not None:
                    c_exp.text_content = orig_trial_expiring
                if orig_trial_discount is not None:
                    c_disc = await session.get(Content, "notif_trial_discount")
                    if c_disc:
                        c_disc.text_content = orig_trial_discount
                await session.commit()

    async def test_inflight_race_and_stale_claim_recovery_postgres(self):
        """PostgreSQL 18 MVCC: in-flight 'sending' prevents premature subscription_end clear; stale claim recovers once."""
        from aiogram.exceptions import TelegramServerError
        from aiogram.methods import SendMessage
        import background_worker
        import database as db_mod
        import subscription_scheduler
        from database import (
            PaymentConfig,
            SubscriptionConfig,
            SubscriptionNotificationLog,
            UserSubscription,
        )

        uid_race = self._unique_id(4500000)
        uid_stale = self._unique_id(4600000)
        end_dt = datetime(2026, 11, 23, 19, 54)
        exp_time = end_dt + timedelta(minutes=10)
        end_marker = end_dt.strftime("%Y%m%d%H%M")
        orig_pay_mode = None
        orig_sub_notifs = None

        async with self.session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            if p_cfg:
                orig_pay_mode = p_cfg.mode
                p_cfg.mode = "subscription"
            else:
                session.add(PaymentConfig(id=1, mode="subscription"))

            s_cfg = await session.get(SubscriptionConfig, 1)
            if s_cfg:
                orig_sub_notifs = s_cfg.notifications_enabled
                s_cfg.notifications_enabled = False
            else:
                session.add(SubscriptionConfig(id=1, notifications_enabled=False, subscriptions_enabled=True))

            session.add_all([
                User(id=uid_race, first_name="PgRaceFail", username=f"pg_rf_{uid_race}", subscription_end=end_dt),
                User(id=uid_stale, first_name="PgStale", username=f"pg_st_{uid_stale}", subscription_end=end_dt),
            ])
            session.add_all([
                UserSubscription(
                    user_id=uid_race,
                    plan_id=None,
                    end_date=end_dt,
                    auto_renewal=False,
                    payment_provider="Trial Welcome",
                    discount_percent=0,
                ),
                UserSubscription(
                    user_id=uid_stale,
                    plan_id=None,
                    end_date=end_dt,
                    auto_renewal=False,
                    payment_provider="Trial Welcome",
                    discount_percent=0,
                ),
            ])
            session.add(
                SubscriptionNotificationLog(
                    recipient_id=uid_stale,
                    notification_key=f"sub_expired:{end_marker}",
                    status="sending",
                    claim_token="pg-crashed-worker",
                    sent_at=exp_time - timedelta(minutes=6),
                )
            )
            await session.commit()

        try:
            in_flight_started = asyncio.Event()
            allow_worker1_fail = asyncio.Event()
            bot_w1 = AsyncMock()
            bot_w2 = AsyncMock()

            async def failing_send(chat_id, text_val, **kwargs):
                if chat_id == uid_race:
                    in_flight_started.set()
                    await allow_worker1_fail.wait()
                    raise TelegramServerError(
                        method=SendMessage(chat_id=chat_id, text=text_val),
                        message="Telegram 503",
                    )

            bot_w1.send_message.side_effect = failing_send

            with patch.object(subscription_scheduler, "async_session_maker", self.session_maker), \
                 patch.object(background_worker, "async_session_maker", self.session_maker), \
                 patch.object(db_mod, "async_session_maker", self.session_maker), \
                 patch.object(subscription_scheduler, "get_all_admin_ids", new=AsyncMock(return_value=set())):
                # 1. Worker 1 holds 'sending' for uid_race while worker 2 checks it
                w1_task = asyncio.create_task(
                    subscription_scheduler.check_subscriptions(bot_w1, now=exp_time)
                )
                await in_flight_started.wait()

                await background_worker.process_payment_monitor(bot_w2, now=exp_time)
                w2_race_sends = [c for c in bot_w2.send_message.await_args_list if c.args and c.args[0] == uid_race]
                self.assertEqual(len(w2_race_sends), 0)
                async with self.session_maker() as session:
                    self.assertEqual((await session.get(User, uid_race)).subscription_end, end_dt)

                # Release worker 1 to fail with TelegramServerError -> slot released, subscription_end preserved
                allow_worker1_fail.set()
                await w1_task

                async with self.session_maker() as session:
                    self.assertEqual((await session.get(User, uid_race)).subscription_end, end_dt)
                    # Meanwhile uid_stale's stale 'sending' claim (>5m) was recovered once (by w1 or w2) and finalized 'sent'
                    stale_row = await session.scalar(
                        select(SubscriptionNotificationLog).where(
                            SubscriptionNotificationLog.recipient_id == uid_stale,
                            SubscriptionNotificationLog.notification_key == f"sub_expired:{end_marker}",
                        )
                    )
                    self.assertIsNotNone(stale_row)
                    self.assertEqual(stale_row.status, "sent")
                    self.assertNotEqual(stale_row.claim_token, "pg-crashed-worker")

                stale_total_sends = [
                    c
                    for b in (bot_w1, bot_w2)
                    for c in b.send_message.await_args_list
                    if c.args and c.args[0] == uid_stale
                ]
                self.assertEqual(len(stale_total_sends), 1)

                # 2. Retry delivers uid_race strictly once, transitions to 'sent', and clears subscription_end
                bot_retry = AsyncMock()
                await asyncio.gather(
                    subscription_scheduler.check_subscriptions(bot_retry, now=exp_time + timedelta(minutes=2)),
                    background_worker.process_payment_monitor(bot_retry, now=exp_time + timedelta(minutes=2)),
                )
                await background_worker.process_payment_monitor(bot_retry, now=exp_time + timedelta(minutes=3))
                retry_race_sends = [c for c in bot_retry.send_message.await_args_list if c.args and c.args[0] == uid_race]
                retry_stale_sends = [c for c in bot_retry.send_message.await_args_list if c.args and c.args[0] == uid_stale]
                self.assertEqual(len(retry_race_sends), 1)
                self.assertEqual(len(retry_stale_sends), 0)

                async with self.session_maker() as session:
                    self.assertIsNone((await session.get(User, uid_race)).subscription_end)
                    self.assertIsNone((await session.get(User, uid_stale)).subscription_end)
                    race_row = await session.scalar(
                        select(SubscriptionNotificationLog).where(
                            SubscriptionNotificationLog.recipient_id == uid_race,
                            SubscriptionNotificationLog.notification_key == f"sub_expired:{end_marker}",
                        )
                    )
                    self.assertEqual(race_row.status, "sent")
        finally:
            async with self.session_maker() as session:
                await session.execute(
                    delete(SubscriptionNotificationLog).where(
                        SubscriptionNotificationLog.recipient_id.in_((uid_race, uid_stale))
                    )
                )
                await session.execute(
                    delete(UserSubscription).where(UserSubscription.user_id.in_((uid_race, uid_stale)))
                )
                await session.execute(delete(User).where(User.id.in_((uid_race, uid_stale))))
                if orig_pay_mode is not None:
                    p_cfg = await session.get(PaymentConfig, 1)
                    if p_cfg:
                        p_cfg.mode = orig_pay_mode
                if orig_sub_notifs is not None:
                    s_cfg = await session.get(SubscriptionConfig, 1)
                    if s_cfg:
                        s_cfg.notifications_enabled = orig_sub_notifs
                await session.commit()

    async def test_ai007_ai022_postgresql_upserts_schema_and_persistent_fsm(self):
        """AI-007 & AI-022: Verify dialect_upsert, CASE monotonic guard, float timeout, schema compat & SQLAlchemyFSMStorage on PostgreSQL 18."""
        from aiogram.fsm.storage.base import StorageKey
        from time_utils import msk_now
        import ai_dialogue_service
        import database as db_mod
        import fsm_storage
        from database import (
            AIConfig,
            AILog,
            AiDisclaimerClaim,
            FSMStateRecord,
            FunnelConfig,
            PendingAiFlow,
            Topic,
            User,
            UserTopicSession,
            dialect_upsert,
        )

        uid = self._unique_id(5500000)
        key = StorageKey(bot_id=8811, chat_id=uid, user_id=uid)
        orig_timeout = None

        async with self.engine.begin() as conn:
            await _ensure_postgresql_compat_schema(conn)
            cols_ai_cfg = {
                row[0]
                for row in (
                    await conn.execute(
                        text(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_name = 'ai_config'"
                        )
                    )
                ).fetchall()
            }
            self.assertTrue({"max_tokens", "openrouter_api_key", "allow_fallback", "max_voice_duration_sec"}.issubset(cols_ai_cfg))

            cols_ai_logs = {
                row[0]
                for row in (
                    await conn.execute(
                        text(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_name = 'ai_logs'"
                        )
                    )
                ).fetchall()
            }
            self.assertTrue({"prompt_tokens", "completion_tokens", "total_tokens", "cost_usd"}.issubset(cols_ai_logs))

        try:
            async with self.session_maker() as session:
                session.add(User(id=uid, first_name="PgAiUser", username=f"pg_ai_{uid}"))
                if (await session.scalar(select(Topic).where(Topic.slug == "stress"))) is None:
                    session.add(Topic(slug="stress", name="Стресс", system_prompt="Ты помощник"))
                f_cfg = await session.get(FunnelConfig, 1)
                if f_cfg:
                    orig_timeout = f_cfg.meditation_timeout_hours
                    f_cfg.meditation_timeout_hours = 0.5
                else:
                    session.add(FunnelConfig(id=1, meditation_timeout_hours=0.5))
                await session.commit()

            # 1. Float meditation_timeout_hours persisted accurately on PostgreSQL
            async with self.session_maker() as session:
                f_cfg_reloaded = await session.get(FunnelConfig, 1)
                self.assertAlmostEqual(float(f_cfg_reloaded.meditation_timeout_hours), 0.5, places=3)

            # 2. dialect_upsert + SQL CASE monotonic guard on UserTopicSession & PendingAiFlow & AiDisclaimerClaim
            async with self.session_maker() as session:
                d5 = await ai_dialogue_service.set_active_topic_dialogue_id(session, uid, "stress", 5, monotonic=True)
                self.assertEqual(d5, 5)
                d3 = await ai_dialogue_service.set_active_topic_dialogue_id(session, uid, "stress", 3, monotonic=True)
                self.assertEqual(d3, 5, "Monotonic CASE guard must not downgrade active_dialogue_id on PostgreSQL")
                d7 = await ai_dialogue_service.set_active_topic_dialogue_id(session, uid, "stress", 7, monotonic=True)
                self.assertEqual(d7, 7)

                await ai_dialogue_service.store_pending_ai_flow(session, uid, "topic", {"topic_slug": "stress"})
                await ai_dialogue_service.store_pending_ai_flow(session, uid, "topic", {"topic_slug": "relationships"})
                flow = await session.get(PendingAiFlow, uid)
                self.assertIn("relationships", flow.payload_json)

                claim_stmt = dialect_upsert(session, AiDisclaimerClaim).values(
                    user_id=uid,
                    status="claimed",
                    claimed_at=msk_now(),
                ).on_conflict_do_nothing(index_elements=["user_id"])
                await session.execute(claim_stmt)
                await session.execute(claim_stmt)
                await session.commit()

            # 3. Persistent SQLAlchemyFSMStorage across a fresh storage instance on PostgreSQL 18
            with patch.object(fsm_storage, "async_session_maker", self.session_maker), \
                 patch.object(db_mod, "async_session_maker", self.session_maker):
                st1 = fsm_storage.SQLAlchemyFSMStorage()
                await st1.set_state(key, "UniversalTestStates:answering")
                await st1.set_data(key, {"question_idx": 3, "topic": "stress"})

                st2 = fsm_storage.SQLAlchemyFSMStorage()
                self.assertEqual(await st2.get_state(key), "UniversalTestStates:answering")
                self.assertEqual(await st2.get_data(key), {"question_idx": 3, "topic": "stress"})

                await st2.set_state(key, None)
                await st2.set_data(key, {})
                self.assertIsNone(await st2.get_state(key))
        finally:
            async with self.session_maker() as session:
                await session.execute(delete(FSMStateRecord).where(FSMStateRecord.key.like(f"%:{uid}:{uid}")))
                await session.execute(delete(AiDisclaimerClaim).where(AiDisclaimerClaim.user_id == uid))
                await session.execute(delete(PendingAiFlow).where(PendingAiFlow.user_id == uid))
                await session.execute(delete(UserTopicSession).where(UserTopicSession.user_id == uid))
                await session.execute(delete(User).where(User.id == uid))
                if orig_timeout is not None:
                    f_cfg = await session.get(FunnelConfig, 1)
                    if f_cfg:
                        f_cfg.meditation_timeout_hours = orig_timeout
                await session.commit()

    async def test_journal_06_logical_key_concurrent_dedup_stale_recovery_and_regen_postgres(self):
        """PostgreSQL 18 MVCC: partial unique index uq_journal_ai_ops_active_logical_key prevents
        concurrent duplicate daily_summary/summary_retry & dynamics operations across different token8s
        in truly concurrent independent DB sessions, recovers expired leases after restart,
        and allows intentional re-generation after completion."""
        from database import JournalAiOperation, JournalEntry, PaymentConfig, Topic
        from journal_service import (
            finalize_journal_ai_operation_success,
            initiate_journal_ai_operation,
        )
        from time_utils import msk_now

        uid = self._unique_id(4950000)
        today = msk_now().date()
        today_iso = today.isoformat()
        orig_pay_mode = None
        orig_pay_cost = None
        orig_topic_paid = None

        # Verify partial unique index exists in PostgreSQL catalog
        async with self.session_maker() as session:
            idx_row = (
                await session.execute(
                    text(
                        "SELECT indexdef FROM pg_indexes "
                        "WHERE tablename = 'journal_ai_operations' "
                        "AND indexname = 'uq_journal_ai_ops_active_logical_key'"
                    )
                )
            ).scalar()
            self.assertIsNotNone(idx_row, "Partial unique index uq_journal_ai_ops_active_logical_key must exist on PostgreSQL")
            self.assertIn("UNIQUE INDEX", idx_row.upper())

        try:
            async with self.session_maker() as session:
                session.add(User(id=uid, first_name="PgJournalRace", balance=20.0))
                p_cfg = await session.get(PaymentConfig, 1)
                if p_cfg is None:
                    p_cfg = PaymentConfig(id=1, mode="token", cost_per_message=3.0)
                    session.add(p_cfg)
                else:
                    orig_pay_mode = p_cfg.mode
                    orig_pay_cost = p_cfg.cost_per_message
                    p_cfg.mode = "token"
                    p_cfg.cost_per_message = 3.0
                top = await session.scalar(select(Topic).where(Topic.slug == "journal"))
                if top is None:
                    session.add(Topic(slug="journal", name="Дневник", system_prompt="sys", is_paid=True))
                else:
                    orig_topic_paid = top.is_paid
                    top.is_paid = True
                entry = JournalEntry(
                    user_id=uid,
                    reflection_date=today,
                    status="completed",
                    questions_snapshot_json="[]",
                )
                session.add(entry)
                await session.commit()
                entry_id = entry.id

            # 1. 10 truly concurrent independent PG sessions racing daily_summary + summary_retry with distinct token8s
            barrier_sum = asyncio.Barrier(10)

            async def _pg_summary_worker(idx: int):
                op_key = (
                    f"daily_summary:{entry_id}"
                    if idx == 0
                    else f"summary_retry:{entry_id}:{uuid.uuid4().hex[:8]}"
                )
                op_type = "daily_summary" if idx == 0 else "summary_retry"
                await barrier_sum.wait()
                async with self.session_maker() as s:
                    return await initiate_journal_ai_operation(
                        session=s,
                        operation_key=op_key,
                        user_id=uid,
                        operation_type=op_type,
                        entry_id=entry_id,
                    )

            sum_results = await asyncio.gather(*(_pg_summary_worker(i) for i in range(10)))
            sum_winners = [op for op, won in sum_results if won]
            sum_losers = [op for op, won in sum_results if not won]
            self.assertEqual(len(sum_winners), 1, "Strictly 1 concurrent summary/retry session may win on PG18")
            self.assertEqual(len(sum_losers), 9)
            for loser in sum_losers:
                self.assertEqual(loser.id, sum_winners[0].id)

            async with self.session_maker() as session:
                running_sum = (
                    await session.scalars(
                        select(JournalAiOperation).where(
                            JournalAiOperation.logical_key == f"summary:{uid}:{entry_id}",
                            JournalAiOperation.status == "running",
                        )
                    )
                ).all()
                self.assertEqual(len(running_sum), 1)
                self.assertEqual((await session.get(User, uid)).balance, 17.0)

            # 2. 10 truly concurrent independent PG sessions racing dynamics_7 with distinct token8s
            barrier_dyn = asyncio.Barrier(10)

            async def _pg_dynamics_worker(_idx: int):
                op_key = f"dynamics_7:{uid}:{today_iso}:{uuid.uuid4().hex[:8]}"
                await barrier_dyn.wait()
                async with self.session_maker() as s:
                    return await initiate_journal_ai_operation(
                        session=s,
                        operation_key=op_key,
                        user_id=uid,
                        operation_type="dynamics_7",
                        entry_id=None,
                    )

            dyn_results = await asyncio.gather(*(_pg_dynamics_worker(i) for i in range(10)))
            dyn_winners = [op for op, won in dyn_results if won]
            dyn_losers = [op for op, won in dyn_results if not won]
            self.assertEqual(len(dyn_winners), 1, "Strictly 1 concurrent dynamics_7 session may win on PG18")
            self.assertEqual(len(dyn_losers), 9)
            active_dyn_op = dyn_winners[0]
            async with self.session_maker() as session:
                self.assertEqual((await session.get(User, uid)).balance, 14.0)

            # 3. Crash / restart recovery under 6-way concurrent contention on PG18
            async with self.session_maker() as session:
                stale_row = await session.get(JournalAiOperation, active_dyn_op.id)
                stale_row.lease_until = msk_now() - timedelta(minutes=5)
                await session.commit()

            barrier_rec = asyncio.Barrier(6)

            async def _pg_recover_worker(_idx: int):
                op_key = f"dynamics_7:{uid}:{today_iso}:rec_{uuid.uuid4().hex[:8]}"
                await barrier_rec.wait()
                async with self.session_maker() as s:
                    return await initiate_journal_ai_operation(
                        session=s,
                        operation_key=op_key,
                        user_id=uid,
                        operation_type="dynamics_7",
                        entry_id=None,
                    )

            rec_results = await asyncio.gather(*(_pg_recover_worker(i) for i in range(6)))
            rec_winners = [op for op, won in rec_results if won]
            self.assertEqual(len(rec_winners), 1, "Strictly 1 session must win after concurrent stale-lease recovery on PG18")
            recovered_winner = rec_winners[0]
            self.assertNotEqual(recovered_winner.id, active_dyn_op.id)
            async with self.session_maker() as session:
                old_stale = await session.get(JournalAiOperation, active_dyn_op.id)
                self.assertEqual(old_stale.status, "failed")
                self.assertIsNotNone(old_stale.refunded_at)
                # Balance: 14.0 + 3.0 refund (exactly once) - 3.0 new debit = 14.0
                self.assertEqual((await session.get(User, uid)).balance, 14.0)

            # 4. Intentional re-generation after completion succeeds cleanly
            async with self.session_maker() as session:
                fin_ok = await finalize_journal_ai_operation_success(
                    session, recovered_winner.id, recovered_winner.owner_token, "Готовый PG анализ"
                )
            self.assertTrue(fin_ok)

            async with self.session_maker() as session:
                regen_op, won_regen = await initiate_journal_ai_operation(
                    session=session,
                    operation_key=f"dynamics_7:{uid}:{today_iso}:regen_{uuid.uuid4().hex[:8]}",
                    user_id=uid,
                    operation_type="dynamics_7",
                    entry_id=None,
                )
            self.assertTrue(won_regen, "Intentional re-generation after completion must succeed on PG18")
            self.assertNotEqual(regen_op.id, recovered_winner.id)
            async with self.session_maker() as session:
                self.assertEqual((await session.get(User, uid)).balance, 11.0)
        finally:
            async with self.session_maker() as session:
                await session.execute(delete(JournalAiOperation).where(JournalAiOperation.user_id == uid))
                await session.execute(delete(JournalEntry).where(JournalEntry.user_id == uid))
                await session.execute(delete(User).where(User.id == uid))
                if orig_pay_mode is not None:
                    p_cfg = await session.get(PaymentConfig, 1)
                    if p_cfg:
                        p_cfg.mode = orig_pay_mode
                        p_cfg.cost_per_message = orig_pay_cost
                if orig_topic_paid is not None:
                    top = await session.scalar(select(Topic).where(Topic.slug == "journal"))
                    if top:
                        top.is_paid = orig_topic_paid
                await session.commit()

    async def test_17_kb_delete_fk_order_and_concurrent_test_cas_postgresql(self):
        """PostgreSQL 18 MVCC + FK enforcement test for AI-033 (KB delete FK order) and AI-029 (TestSession CAS)."""
        from unittest.mock import AsyncMock, MagicMock, patch
        import handlers
        import test_system_handlers
        from database import KnowledgeBase, TestAttempt, TestQuestion, TestSession, TestSet, Topic

        uid = self._unique_id(5100000)
        await self._create_test_user(uid)
        fid = None
        ts_id = None
        topic_slug = f"pg_kb_topic_{uuid.uuid4().hex[:8]}"

        try:
            # 1. AI-033: Real PostgreSQL FK constraint between topic_kb_association and knowledge_base
            async with self.session_maker() as session:
                topic = Topic(slug=topic_slug, name="PG KB Test", system_prompt="prompt")
                kb_file = KnowledgeBase(filename="pg_kb.txt", file_id=f"pg_{uuid.uuid4().hex[:8]}")
                session.add_all([topic, kb_file])
                await session.flush()
                await session.execute(
                    text("INSERT INTO topic_kb_association (topic_id, knowledge_base_id) VALUES (:tid, :fid)"),
                    {"tid": topic.id, "fid": kb_file.id},
                )
                await session.commit()
                fid = kb_file.id

            del_col = MagicMock()
            cb = MagicMock()
            cb.answer = AsyncMock()
            with patch("handlers.async_session_maker", self.session_maker), \
                 patch("vector_store.get_collection", return_value=del_col), \
                 patch("handlers.admin_kb_list", new=AsyncMock()):
                await handlers._execute_kb_file_delete(cb, None, fid, 0)

            del_col.delete.assert_called_once_with(where={"file_id": fid})
            async with self.session_maker() as session:
                self.assertIsNone(await session.get(KnowledgeBase, fid))
                assoc_count = (
                    await session.execute(
                        text("SELECT COUNT(*) FROM topic_kb_association WHERE knowledge_base_id = :fid"),
                        {"fid": fid},
                    )
                ).scalar()
                self.assertEqual(assoc_count, 0)

            # 2. AI-029: Truly concurrent TestSession._save_answer CAS across 6 independent PG18 sessions
            async with self.session_maker() as session:
                ts = TestSet(title="PG Race Test", slug=f"pg_race_{uuid.uuid4().hex[:8]}", is_active=True)
                session.add(ts)
                await session.flush()
                q1 = TestQuestion(test_set_id=ts.id, text="Q1", order_num=1, question_type="scale", variable_name="q1", is_active=True)
                q2 = TestQuestion(test_set_id=ts.id, text="Q2", order_num=2, question_type="scale", variable_name="q2", is_active=True)
                session.add_all([q1, q2])
                await session.flush()
                attempt = TestAttempt(
                    user_id=uid,
                    test_set_id=ts.id,
                    status="in_progress",
                    dialogue_id=1,
                    answers_json="[]",
                )
                session.add(attempt)
                await session.flush()
                tsess = TestSession(
                    user_id=uid,
                    test_set_id=ts.id,
                    attempt_id=attempt.id,
                    dialogue_id=1,
                    current_question_index=0,
                    answers_json="[]",
                    is_finished=False,
                )
                session.add(tsess)
                await session.commit()
                ts_id = ts.id
                attempt_id = attempt.id

            barrier = asyncio.Barrier(6)

            async def _cas_worker(opt_idx: int):
                await barrier.wait()
                with patch("test_system_handlers.async_session_maker", self.session_maker):
                    try:
                        await test_system_handlers._save_answer(uid, f"test_opt_0_{opt_idx}", is_text=False)
                        return "won"
                    except ValueError:
                        return "rejected"

            outcomes = await asyncio.gather(*(_cas_worker(i % 5) for i in range(6)))
            self.assertEqual(outcomes.count("won"), 1, "Strictly 1 concurrent PG18 session may win _save_answer CAS")
            self.assertEqual(outcomes.count("rejected"), 5)

            async with self.session_maker() as session:
                sess_after = await session.scalar(select(TestSession).where(TestSession.user_id == uid))
                self.assertEqual(sess_after.current_question_index, 1)
                self.assertEqual(len(json.loads(sess_after.answers_json)), 1)

            # 3. AI-029: Concurrent atomic TestAttempt completion claim ('in_progress' -> 'completing')
            barrier_fin = asyncio.Barrier(6)

            async def _finish_claim_worker():
                await barrier_fin.wait()
                async with self.session_maker() as s:
                    res = await s.execute(
                        update(TestAttempt)
                        .where(TestAttempt.id == attempt_id, TestAttempt.status == "in_progress")
                        .values(status="completing")
                    )
                    await s.commit()
                    return res.rowcount

            claim_counts = await asyncio.gather(*(_finish_claim_worker() for _ in range(6)))
            self.assertEqual(sum(claim_counts), 1, "Strictly 1 concurrent PG18 session may claim TestAttempt completion")
        finally:
            async with self.session_maker() as session:
                await session.execute(delete(TestSession).where(TestSession.user_id == uid))
                await session.execute(delete(TestAttempt).where(TestAttempt.user_id == uid))
                if ts_id is not None:
                    await session.execute(delete(TestQuestion).where(TestQuestion.test_set_id == ts_id))
                    await session.execute(delete(TestSet).where(TestSet.id == ts_id))
                await session.execute(delete(Topic).where(Topic.slug == topic_slug))
                await session.execute(delete(User).where(User.id == uid))
                await session.commit()
