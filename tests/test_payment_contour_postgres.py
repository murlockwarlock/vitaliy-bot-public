"""PostgreSQL 18 MVCC Concurrency & Integrity Regression Suite for Payment Contour.

Validates real PostgreSQL row-level locking, partial unique indexes, naive-MSK
timestamp handling, strict foreign-key safety, and financial invariants under
concurrent load.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import sys
import unittest
import uuid
from contextlib import ExitStack
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

import database
import handlers
import landing_webhook
import payment_integrity
import prodamus_webhooks
import referral_service
import subscription_notifications
from database import (
    Base,
    PaymentConfig,
    PaymentIntent,
    PaymentReconciliationEvent,
    ProdamusPayment,
    PromoCode,
    ReferralPaymentLog,
    SubscriptionConfig,
    SubscriptionPlan,
    Transaction,
    User,
    UserSubscription,
    _ensure_postgresql_compat_schema,
)
from time_utils import msk_now


pytestmark = pytest.mark.postgres_integration

POSTGRES_URL = os.getenv(
    "TEST_POSTGRES_DATABASE_URL",
    "postgresql+asyncpg://ivankorakin@localhost:5432/vitaliy_test_db",
)


class MockBot:
    def __init__(self):
        self.sent_messages = []

    async def send_message(self, chat_id, text, **kwargs):
        self.sent_messages.append(SimpleNamespace(chat=SimpleNamespace(id=chat_id), text=text))
        return self.sent_messages[-1]


class PaymentContourPostgresTests(unittest.IsolatedAsyncioTestCase):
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
                await conn.run_sync(Base.metadata.create_all)
                await _ensure_postgresql_compat_schema(conn)
            self.session_maker = async_sessionmaker(
                bind=self.engine, class_=AsyncSession, expire_on_commit=False
            )
        except Exception as exc:
            self.skipTest(f"PostgreSQL is NOT reachable at {POSTGRES_URL} ({exc})")

        # Bind all payment modules to this PostgreSQL session_maker for the duration of the test
        self._stack = ExitStack()
        for mod_name in (
            "database",
            "handlers",
            "prodamus_webhooks",
            "landing_webhook",
        ):
            self._stack.enter_context(patch(f"{mod_name}.async_session_maker", self.session_maker))
        self.addCleanup(self._stack.close)

        async with self.session_maker() as session:
            sub_cfg = await session.get(SubscriptionConfig, 1)
            if sub_cfg is None:
                sub_cfg = SubscriptionConfig(id=1)
                session.add(sub_cfg)
                await session.flush()
            self._orig_sub_cfg = {
                "subscriptions_enabled": sub_cfg.subscriptions_enabled,
                "notifications_enabled": sub_cfg.notifications_enabled,
                "referral_enabled": sub_cfg.referral_enabled,
                "referral_reward_mode": sub_cfg.referral_reward_mode,
                "referral_first_pay_percent": sub_cfg.referral_first_pay_percent,
                "referral_recurring_pay_percent": sub_cfg.referral_recurring_pay_percent,
                "prodamus_url": sub_cfg.prodamus_url,
                "prodamus_secret_key": sub_cfg.prodamus_secret_key,
            }
            sub_cfg.subscriptions_enabled = True
            sub_cfg.notifications_enabled = False
            sub_cfg.referral_enabled = True
            sub_cfg.referral_reward_mode = "points"
            sub_cfg.referral_first_pay_percent = 50
            sub_cfg.referral_recurring_pay_percent = 15
            sub_cfg.prodamus_url = "https://demo.payform.ru/"
            sub_cfg.prodamus_secret_key = "pg_test_secret_key"

            pay_cfg = await session.get(PaymentConfig, 1)
            if pay_cfg is None:
                pay_cfg = PaymentConfig(id=1)
                session.add(pay_cfg)
                await session.flush()
            self._orig_pay_cfg = {
                "mode": pay_cfg.mode,
                "currency_ratio": pay_cfg.currency_ratio,
                "cost_per_message": pay_cfg.cost_per_message,
            }
            pay_cfg.mode = "subscription"
            pay_cfg.currency_ratio = 2.0
            pay_cfg.cost_per_message = 0.1
            await session.commit()

    async def asyncTearDown(self):
        if self.engine and hasattr(self, "session_maker"):
            try:
                async with self.session_maker() as session:
                    sub_cfg = await session.get(SubscriptionConfig, 1)
                    if sub_cfg and hasattr(self, "_orig_sub_cfg"):
                        for k, v in self._orig_sub_cfg.items():
                            setattr(sub_cfg, k, v)
                    pay_cfg = await session.get(PaymentConfig, 1)
                    if pay_cfg and hasattr(self, "_orig_pay_cfg"):
                        for k, v in self._orig_pay_cfg.items():
                            setattr(pay_cfg, k, v)
                    await session.commit()
            except Exception:
                pass
        if self.engine:
            await self.engine.dispose()

    def _uid(self) -> int:
        return 700000000 + (int(uuid.uuid4().hex[:7], 16) % 90000000)

    async def test_pg_schema_and_partial_unique_indexes_exist(self):
        async with self.engine.begin() as conn:
            idx_rows = await conn.execute(text(
                "SELECT indexname FROM pg_indexes WHERE indexname IN ("
                "'uq_transactions_payment_key', "
                "'uq_transactions_tg_charge_id', "
                "'uq_prodamus_payments_prodamus_order_id', "
                "'uq_payment_intents_tg_charge_id'"
                ")"
            ))
            found = {row[0] for row in idx_rows.fetchall()}

            tbl_rows = await conn.execute(text(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_name = 'payment_reconciliation_events'"
            ))
            tables = {row[0] for row in tbl_rows.fetchall()}

        self.assertEqual(
            found,
            {
                "uq_transactions_payment_key",
                "uq_transactions_tg_charge_id",
                "uq_prodamus_payments_prodamus_order_id",
                "uq_payment_intents_tg_charge_id",
            },
        )
        self.assertIn("payment_reconciliation_events", tables)

    async def test_pg_prodamus_naive_msk_datetime_and_10x_concurrent_identical_webhooks(self):
        bot = MockBot()
        user_id = self._uid()
        referrer_id = self._uid()
        plan_id = self._uid() % 100000 + 20000
        sub_id = self._uid() % 1000000 + 100000

        async with self.session_maker() as session:
            session.add(User(id=referrer_id, first_name="PgRef", referral_balance=0))
            session.add(User(id=user_id, first_name="PgBuyer", referrer_id=referrer_id, referral_balance=200))
            session.add(SubscriptionPlan(
                id=plan_id, name="PG Plan", price=1000.0, duration_value=1, duration_unit="months",
                allow_auto_renewal=True, prodamus_subscription_id=sub_id, is_active=True,
            ))
            await session.commit()

        async with self.session_maker() as session:
            intent = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            token = intent.token

        prodamus_order_id = str(self._uid())
        payload = {
            "order_id": prodamus_order_id,
            "order_num": f"pi_{token}",
            "sum": "800.00",
            "currency": "rub",
            "payment_status": "success",
            "subscription": {
                "id": str(sub_id),
                "profile_id": str(self._uid()),
                "type": "action",
                "action_code": "payment",
                "payment_num": "1",
                "date_next_payment": "2027-03-15 18:45:00+03:00",
            },
        }

        barrier = asyncio.Barrier(10)

        async def worker():
            await barrier.wait()
            return await prodamus_webhooks.process_prodamus_payment(dict(payload), bot=bot)

        responses = await asyncio.gather(*[worker() for _ in range(10)])
        self.assertTrue(all(r.status == 200 for r in responses))

        async with self.session_maker() as session:
            intent_after = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token))
            self.assertEqual(intent_after.status, "paid")
            pmts = (await session.execute(select(ProdamusPayment).where(ProdamusPayment.user_id == user_id))).scalars().all()
            self.assertEqual(len(pmts), 1)
            txs = (await session.execute(select(Transaction).where(Transaction.user_id == user_id))).scalars().all()
            self.assertEqual(len(txs), 1)
            self.assertEqual(txs[0].amount, 80000)
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertIsNone(sub.end_date.tzinfo)
            self.assertEqual(sub.end_date, datetime(2027, 3, 15, 18, 45, 0))
            self.assertEqual((await session.get(User, user_id)).referral_balance, 0)
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 400)

    async def test_pg_concurrent_distinct_recurring_renewals_stack_without_lost_update(self):
        bot = MockBot()
        user_id = self._uid()
        referrer_id = self._uid()
        plan_id = self._uid() % 100000 + 30000
        sub_id = self._uid() % 1000000 + 200000
        prof_id = self._uid() % 1000000 + 300000
        base_end = msk_now() + timedelta(days=5)

        async with self.session_maker() as session:
            session.add(User(id=referrer_id, first_name="PgStackRef", referral_balance=0))
            session.add(User(id=user_id, first_name="PgStackUser", referrer_id=referrer_id, subscription_end=base_end))
            session.add(SubscriptionPlan(
                id=plan_id, name="Stack 30d", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, prodamus_subscription_id=sub_id, is_active=True,
            ))
            session.add(UserSubscription(
                user_id=user_id, plan_id=plan_id, start_date=msk_now(), end_date=base_end,
                auto_renewal=True, payment_provider="Prodamus",
                prodamus_subscription_id=sub_id, prodamus_profile_id=prof_id,
            ))
            await session.commit()

        p1 = {
            "order_id": f"pg_rec1_{secrets.token_hex(5)}",
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "success",
            "subscription": {"id": str(sub_id), "profile_id": str(prof_id), "type": "action", "action_code": "auto_payment", "payment_num": "2"},
        }
        p2 = {
            "order_id": f"pg_rec2_{secrets.token_hex(5)}",
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "success",
            "subscription": {"id": str(sub_id), "profile_id": str(prof_id), "type": "action", "action_code": "auto_payment", "payment_num": "3"},
        }

        barrier = asyncio.Barrier(2)

        async def run_wh(payload):
            await barrier.wait()
            return await prodamus_webhooks.process_prodamus_payment(payload, bot=bot)

        r1, r2 = await asyncio.gather(run_wh(p1), run_wh(p2))
        self.assertEqual(r1.status, 200)
        self.assertEqual(r2.status, 200)

        async with self.session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            # Both 30-day renewals MUST stack: base_end + 60 days!
            self.assertGreaterEqual(sub.end_date, base_end + timedelta(days=59))
            pmts = (await session.execute(
                select(ProdamusPayment).where(ProdamusPayment.user_id == user_id, ProdamusPayment.status == "completed")
            )).scalars().all()
            self.assertEqual(len(pmts), 2)
            # First cash (50% = 500) + second cash (15% = 150) = 650 (serialized via User lock!)
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 650)

    async def test_pg_10x_concurrent_telegram_token_duplicate_charge(self):
        bot = MockBot()
        user_id = self._uid()
        async with self.session_maker() as session:
            session.add(User(id=user_id, first_name="PgTokUser", balance=0.0))
            await session.commit()

        chg_id = f"pg_tg_chg_{secrets.token_hex(6)}"
        barrier = asyncio.Barrier(10)

        async def worker():
            msg = SimpleNamespace(
                from_user=SimpleNamespace(id=user_id),
                successful_payment=SimpleNamespace(
                    invoice_payload=f"token_{user_id}_150_abc",
                    currency="RUB",
                    total_amount=15000,
                    telegram_payment_charge_id=chg_id,
                    provider_payment_charge_id=f"prov_{chg_id}",
                ),
                answer=AsyncMock(),
            )
            await barrier.wait()
            await handlers.process_successful_payment(msg, bot)

        await asyncio.gather(*[worker() for _ in range(10)])

        async with self.session_maker() as session:
            user = await session.get(User, user_id)
            self.assertAlmostEqual(user.balance, 300.0, places=4)  # 150 RUB * 2.0 ratio ONCE
            txs = (await session.execute(select(Transaction).where(Transaction.user_id == user_id))).scalars().all()
            self.assertEqual(len(txs), 1)

    async def test_pg_10x_concurrent_promo_last_use_race(self):
        bot = MockBot()
        user_ids = [self._uid() for _ in range(10)]
        code = f"PGRACE{secrets.token_hex(4).upper()}"

        async with self.session_maker() as session:
            for uid in user_ids:
                session.add(User(id=uid, first_name=f"PgP{uid}"))
            session.add(PromoCode(code=code, discount_percent=0, free_days=7, max_uses=1, times_used=0, is_active=True))
            await session.commit()

        barrier = asyncio.Barrier(10)

        async def worker(uid: int):
            msg = SimpleNamespace(
                text=code,
                from_user=SimpleNamespace(id=uid, first_name=f"PgP{uid}", username=f"pgp{uid}"),
                chat=SimpleNamespace(id=uid),
                answer=AsyncMock(),
            )
            await barrier.wait()
            with patch("handlers._send_subscription_info", new=AsyncMock()):
                await handlers.process_user_promo_code(msg, AsyncMock(), bot)

        await asyncio.gather(*[worker(uid) for uid in user_ids])

        async with self.session_maker() as session:
            promo = await session.scalar(select(PromoCode).where(PromoCode.code == code))
            self.assertEqual(promo.times_used, 1)
            subs = (await session.execute(
                select(UserSubscription).where(UserSubscription.user_id.in_(user_ids))
            )).scalars().all()
            active = [s for s in subs if s.end_date and s.end_date > msk_now()]
            self.assertEqual(len(active), 1)

    async def test_pg_10x_concurrent_fractional_token_debits(self):
        bot = MockBot()
        user_id = self._uid()
        async with self.session_maker() as session:
            session.add(User(id=user_id, first_name="PgFrac", balance=0.3))
            await session.commit()

        barrier = asyncio.Barrier(10)

        async def worker():
            fake_msg = SimpleNamespace(answer=AsyncMock())
            await barrier.wait()
            async with self.session_maker() as session:
                u = await session.get(User, user_id)
                return await handlers._debit_user_tokens_atomic(
                    session, bot, user_id, u, 0.1, 0.05, fake_msg, notify_low_balance=False
                )

        outcomes = await asyncio.gather(*[worker() for _ in range(10)])
        self.assertEqual(sum(1 for ok in outcomes if ok), 3)
        async with self.session_maker() as session:
            self.assertEqual((await session.get(User, user_id)).balance, 0.0)

    async def test_pg_5x_concurrent_reconciliation_recovery_and_landing_fk_safety(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        plan_id = self._uid() % 100000 + 40000
        ghost_uid = self._uid()

        async with self.session_maker() as session:
            session.add(User(id=user_id, first_name="PgRecUser"))
            session.add(SubscriptionPlan(
                id=plan_id, name="PG Rec Plan", price=500.0, duration_value=30, duration_unit="days", is_active=True,
            ))
            await session.commit()

        async with self.session_maker() as session:
            rec_ev, _ = await payment_integrity.record_reconciliation_event(
                session,
                provider="prodamus",
                issue_type="unmatched_review",
                event_dedup_key=f"pg_rec_{secrets.token_hex(6)}",
                user_id=user_id,
                plan_id=plan_id,
                provider_payment_id=f"pg_ext_{secrets.token_hex(4)}",
                amount=500.0,
                currency="RUB",
                details="test pg recovery",
            )
            await session.commit()
            rec_id = rec_ev.id

        barrier = asyncio.Barrier(5)

        async def recover_worker():
            await barrier.wait()
            async with self.session_maker() as session:
                ok, _ = await payment_integrity.recover_reconciliation_event(
                    session, bot, event_id=rec_id, admin_id=admin_id
                )
                return ok

        results = await asyncio.gather(*[recover_worker() for _ in range(5)])
        self.assertEqual(sum(1 for ok in results if ok), 1)

        # Landing webhook with nonexistent user_id must NOT raise PG ForeignKeyViolation
        unm_tok = f"pg_land_{secrets.token_hex(5)}"
        with patch("landing_webhook.get_all_admin_ids", new=AsyncMock(return_value=[])):
            res = await landing_webhook.handle_incoming_webhook({
                "landing_token": unm_tok,
                "user_id": ghost_uid,
                "deal_status": "payed",
                "deal_cost": "15000",
            }, bot)
        self.assertTrue(res.get("ok"))
        self.assertTrue(res.get("unmatched"))
        async with self.session_maker() as session:
            rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.provider == "landing",
                    PaymentReconciliationEvent.merchant_order_num == unm_tok,
                )
            )
            self.assertIsNotNone(rec)
