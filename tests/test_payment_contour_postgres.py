"""PostgreSQL 18 MVCC Concurrency & Integrity Regression Suite for Payment Contour.

Validates real PostgreSQL row-level locking, partial unique indexes, naive-MSK
timestamp handling, strict foreign-key safety, and financial invariants under
concurrent load.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import secrets
import sys
import unittest
import uuid
from contextlib import ExitStack
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlparse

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
from admin_roles import AdminRole
from database import (
    Base,
    PaymentConfig,
    PaymentIntent,
    PaymentReconciliationEvent,
    ProdamusPayment,
    PromoCode,
    ReferralPaymentLog,
    ReferralRewardGrant,
    SubscriptionConfig,
    SubscriptionGrant,
    SubscriptionPlan,
    TelegramPaymentInbox,
    Transaction,
    TrialUsageHistory,
    User,
    UserSubscription,
    _ensure_postgresql_compat_schema,
)
from time_utils import msk_now


def _pg_independent_prodamus_stringify(value):
    if isinstance(value, dict):
        return {str(k): _pg_independent_prodamus_stringify(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_pg_independent_prodamus_stringify(v) for v in value]
    if isinstance(value, bool):
        return "1" if value else "0"
    if value is None:
        return ""
    return str(value)


def _pg_independent_prodamus_ksort(value):
    if isinstance(value, dict):
        return {k: _pg_independent_prodamus_ksort(value[k]) for k in sorted(value.keys())}
    if isinstance(value, list):
        return [_pg_independent_prodamus_ksort(v) for v in value]
    return value


def _pg_independent_prodamus_hmac(data: dict, secret: str) -> str:
    clean = {k: v for k, v in data.items() if k != "signature"}
    normalized = _pg_independent_prodamus_ksort(_pg_independent_prodamus_stringify(clean))
    serialized = json.dumps(normalized, ensure_ascii=False, separators=(",", ":")).replace("/", r"\/")
    return hmac.new(secret.encode("utf-8"), serialized.encode("utf-8"), hashlib.sha256).hexdigest()


def _pg_parse_url_query_nested(url: str) -> dict:
    parsed = urlparse(url)
    raw_pairs = parse_qs(parsed.query, keep_blank_values=True)
    flat = [(k, v[0]) for k, v in raw_pairs.items()]
    return payment_integrity.parse_prodamus_bracket_form(flat)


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
            "keyboards",
            "menu_service",
            "content_service",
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
                "WHERE table_name IN ('payment_reconciliation_events', 'subscription_grants', 'telegram_payment_inbox')"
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
        self.assertEqual(
            tables,
            {"payment_reconciliation_events", "subscription_grants", "telegram_payment_inbox"},
        )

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
            await handlers.process_user_promo_code(msg, AsyncMock(), bot)

        with patch("handlers._send_subscription_info", new=AsyncMock()):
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

    # =========================================================================
    # Review-Blocking Regression Suite on Real PostgreSQL 18 MVCC (All 9 Cases)
    # =========================================================================

    async def test_pg_refund_old_payment_preserves_new_renewal_and_isolates_intent(self):
        bot = MockBot()
        user_id = self._uid()
        referrer_id = self._uid()
        plan_id = self._uid() % 100000 + 50000
        sub_id = self._uid() % 100000 + 650000
        prof_id = self._uid() % 100000 + 750000

        async with self.session_maker() as session:
            session.add(User(id=referrer_id, first_name="PgRefIso", referral_balance=0))
            session.add(User(id=user_id, first_name="PgPayIso", referrer_id=referrer_id))
            session.add(SubscriptionPlan(
                id=plan_id, name="PG Iso Month", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, prodamus_subscription_id=sub_id, is_active=True,
            ))
            await session.commit()

        async with self.session_maker() as session:
            it = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok = it.token

        oid1 = f"pg_iso_1_{secrets.token_hex(4)}"
        oid2 = f"pg_iso_2_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "subscription": {"id": str(sub_id), "profile_id": str(prof_id), "payment_num": "1"},
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid2, "order_num": f"pi_{tok}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "subscription": {
                "id": str(sub_id), "profile_id": str(prof_id),
                "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2",
            },
        }, bot=bot)

        # Partial refund -> manual review without destroying subscription
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid2, "order_num": f"pi_{tok}", "sum": "250.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)
        async with self.session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertGreater(sub.end_date, msk_now() + timedelta(days=58))

        # Refund OLD Payment #1 -> Payment #2's 30d period & 150 referral points PRESERVED!
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok}", "sum": "1000.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)
        async with self.session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertGreater(sub.end_date, msk_now() + timedelta(days=27))
            self.assertLess(sub.end_date, msk_now() + timedelta(days=33))
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 150)

        # Separate user: refunding recurring renewal sharing merchant_order_num MUST NOT mark initial intent refunded!
        u2 = self._uid()
        async with self.session_maker() as session:
            session.add(User(id=u2, first_name="PgRecIso"))
            await session.commit()
            it2 = await handlers.create_payment_intent(session, user_id=u2, plan_id=plan_id, provider="prodamus")
            tok2 = it2.token
        p1 = f"pg_u2_1_{secrets.token_hex(4)}"
        p2 = f"pg_u2_2_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": p1, "order_num": f"pi_{tok2}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "subscription": {"id": str(sub_id), "profile_id": str(prof_id + 1), "payment_num": "1"},
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": p2, "order_num": f"pi_{tok2}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "subscription": {
                "id": str(sub_id), "profile_id": str(prof_id + 1),
                "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2",
            },
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": p2, "order_num": f"pi_{tok2}", "sum": "1000.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)
        async with self.session_maker() as session:
            init_it = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok2))
            self.assertEqual(init_it.status, "paid")
            sub2 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u2))
            self.assertGreater(sub2.end_date, msk_now() + timedelta(days=27))

    async def test_pg_repeated_refund_after_next_payment_and_late_success_after_refund(self):
        bot = MockBot()
        user_id = self._uid()
        plan_id = self._uid() % 100000 + 51000

        async with self.session_maker() as session:
            session.add(User(id=user_id, first_name="PgRepRef"))
            session.add(SubscriptionPlan(
                id=plan_id, name="PG RepRef", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.commit()
            it1 = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok1 = it1.token

        oid1 = f"pg_rep1_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok1}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok1}", "sum": "1000.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)

        async with self.session_maker() as session:
            it2 = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok2 = it2.token
        oid2 = f"pg_rep2_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid2, "order_num": f"pi_{tok2}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with self.session_maker() as session:
            p2_end = (await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))).end_date
            self.assertGreater(p2_end, msk_now() + timedelta(days=28))

        # Repeated refund #1 after payment #2 -> NO-OP
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok1}", "sum": "1000.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)
        # Late success #1 after refund #1 -> BLOCKED
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok1}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with self.session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertEqual(sub.end_date, p2_end)
            late_rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.prodamus_order_id == oid1,
                    PaymentReconciliationEvent.issue_type == "late_success_after_refund_review",
                )
            )
            self.assertIsNotNone(late_rec)

    async def test_pg_unified_recovery_before_after_concurrent_with_webhook(self):
        bot = MockBot()
        admin_id = self._uid()
        plan_id = self._uid() % 100000 + 52000
        sub_id = self._uid() % 100000 + 660000

        async with self.session_maker() as session:
            session.add(SubscriptionPlan(
                id=plan_id, name="PG Unified", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, prodamus_subscription_id=sub_id, is_active=True,
            ))
            await session.commit()

        # 1. recovery -> webhook
        u1 = self._uid()
        oid1 = f"pg_uni1_{secrets.token_hex(4)}"
        async with self.session_maker() as session:
            session.add(User(id=u1, first_name="PgUni1"))
            await session.commit()
            ev1, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="unmatched_review",
                event_dedup_key=f"pg_uni1_rec:{oid1}", user_id=u1, plan_id=plan_id,
                provider_payment_id=oid1, prodamus_order_id=oid1, prodamus_subscription_id=sub_id,
                amount=1000.0, currency="RUB",
            )
            await session.commit()
            ok1, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev1.id, admin_id=admin_id)
            self.assertTrue(ok1)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "customer_extra": f"user_id={u1};plan_id={plan_id}",
            "subscription": {"id": str(sub_id), "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2"},
        }, bot=bot)
        async with self.session_maker() as session:
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u1)), 1)

        # 2. webhook -> recovery
        u2 = self._uid()
        oid2 = f"pg_uni2_{secrets.token_hex(4)}"
        async with self.session_maker() as session:
            session.add(User(id=u2, first_name="PgUni2"))
            await session.commit()
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid2, "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "customer_extra": f"user_id={u2};plan_id={plan_id}",
            "subscription": {"id": str(sub_id), "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2"},
        }, bot=bot)
        async with self.session_maker() as session:
            ev2, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="unmatched_review",
                event_dedup_key=f"pg_uni2_rec:{oid2}", user_id=u2, plan_id=plan_id,
                provider_payment_id=oid2, prodamus_order_id=oid2, prodamus_subscription_id=sub_id,
                amount=1000.0, currency="RUB",
            )
            await session.commit()
            ok2, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev2.id, admin_id=admin_id)
            self.assertFalse(ok2)
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev2.id)).status, "resolved_duplicate")
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u2)), 1)

        # 3. Concurrent webhook + recovery on real PostgreSQL MVCC with Barrier(2)!
        u3 = self._uid()
        oid3 = f"pg_uni3_{secrets.token_hex(4)}"
        async with self.session_maker() as session:
            session.add(User(id=u3, first_name="PgUni3"))
            await session.commit()
            ev3, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="unmatched_review",
                event_dedup_key=f"pg_uni3_rec:{oid3}", user_id=u3, plan_id=plan_id,
                provider_payment_id=oid3, prodamus_order_id=oid3, prodamus_subscription_id=sub_id,
                amount=1000.0, currency="RUB",
            )
            await session.commit()
            ev3_id = ev3.id

        barrier = asyncio.Barrier(2)

        async def pg_wh():
            await barrier.wait()
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid3, "sum": "1000.00", "currency": "rub", "payment_status": "success",
                "customer_extra": f"user_id={u3};plan_id={plan_id}",
                "subscription": {"id": str(sub_id), "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2"},
            }, bot=bot)

        async def pg_rec():
            await barrier.wait()
            async with self.session_maker() as s:
                await payment_integrity.recover_reconciliation_event(s, bot, event_id=ev3_id, admin_id=admin_id)

        await asyncio.gather(pg_wh(), pg_rec())
        async with self.session_maker() as session:
            sub3 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u3))
            self.assertIsNotNone(sub3)
            self.assertLess(sub3.end_date, msk_now() + timedelta(days=33))
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u3)), 1)
            self.assertEqual(await session.scalar(select(func.count(ProdamusPayment.id)).where(ProdamusPayment.prodamus_order_id == oid3)), 1)

        # 4. settle_payment_intent atomic rollback on IntegrityError
        u_rb = self._uid()
        async with self.session_maker() as session:
            session.add(User(id=u_rb, first_name="PgRb", referral_balance=300))
            await session.commit()
            it_rb = await handlers.create_payment_intent(session, user_id=u_rb, plan_id=plan_id, provider="prodamus")
            session.add(Transaction(
                user_id=u_rb, amount=70000, amount_unit="minor", currency="RUB",
                provider="pre", payment_source="prodamus", payment_key=f"pi:{it_rb.token}", status="success",
            ))
            await session.commit()
            res_rb = await handlers.settle_payment_intent(session, bot, it_rb, payment_charge_id="pg_dup_rb")
            self.assertFalse(res_rb["settled"])
        async with self.session_maker() as session:
            self.assertEqual((await session.get(User, u_rb)).referral_balance, 300)
            self.assertIsNone(await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_rb)))

    async def test_pg_cannot_recover_refunded_payment(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        plan_id = self._uid() % 100000 + 53000

        async with self.session_maker() as session:
            session.add(User(id=user_id, first_name="PgNoRecRef"))
            session.add(SubscriptionPlan(
                id=plan_id, name="PG NoRecRef", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.commit()
            it = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok = it.token

        oid = f"pg_nr_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid, "order_num": f"pi_{tok}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid, "order_num": f"pi_{tok}", "sum": "1000.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)

        async with self.session_maker() as session:
            ev, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="late_success_review",
                event_dedup_key=f"pg_try_rec_ref:{oid}", user_id=user_id, plan_id=plan_id,
                intent_token=tok, provider_payment_id=oid, prodamus_order_id=oid,
                amount=1000.0, currency="RUB",
            )
            await session.commit()
            ok, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev.id, admin_id=admin_id)
            self.assertFalse(ok)
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertLessEqual(sub.end_date, msk_now() + timedelta(seconds=2))

    async def test_pg_legacy_payment_replay_and_mixed_revenue_statistics(self):
        bot = MockBot()
        user_id = self._uid()
        plan_id = self._uid() % 100000 + 54000
        legacy_tg_chg = f"pg_leg_tg_{secrets.token_hex(5)}"
        legacy_prod_oid = str(91000000 + (self._uid() % 800000))

        async with self.session_maker() as session:
            # Steady state before measuring revenue delta
            await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
            before = await payment_integrity.compute_payment_revenue_stats(session)

            session.add(User(id=user_id, first_name="PgLegacy", balance=5.0))
            session.add(SubscriptionPlan(
                id=plan_id, name="PG Legacy", price=500.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.flush()
            # 1. Legacy ruble Telegram payment matched via PaymentIntent -> 500 RUB (NOT 5 RUB!)
            session.add(PaymentIntent(
                token=f"pg_mix_{secrets.token_hex(6)}", user_id=user_id, plan_id=plan_id,
                gross_amount=500.0, final_amount=500.0, provider="telegram_pay",
                provider_payment_id=legacy_tg_chg, status="paid", paid_at=msk_now(),
            ))
            session.add(Transaction(
                user_id=user_id, amount=500, currency="RUB", provider=legacy_tg_chg,
                payment_source=None, payment_key=None, amount_unit=None, status="success",
            ))
            # 2. Legacy Prodamus (800 RUB) in BOTH ProdamusPayment and Transaction -> count ONCE!
            session.add(ProdamusPayment(
                user_id=user_id, plan_id=plan_id, amount=800.0, order_id=legacy_prod_oid,
                prodamus_order_id=None, merchant_order_num=None, status="completed",
            ))
            session.add(Transaction(
                user_id=user_id, amount=800, currency="RUB", provider=legacy_prod_oid,
                payment_source=None, payment_key=None, amount_unit=None, status="success",
            ))
            # 3. New minor-unit Telegram token payment (10000 = 100 RUB)
            session.add(Transaction(
                user_id=user_id, amount=10000, amount_unit="minor", currency="RUB",
                provider="pg_new_tok", payment_source="telegram_token",
                payment_key=f"tg_charge:pg_{secrets.token_hex(5)}", status="success",
            ))
            # 4. New Prodamus (1200 RUB) in both tables -> count ONCE!
            new_p_oid = f"pg_newp_{secrets.token_hex(4)}"
            session.add(ProdamusPayment(
                user_id=user_id, plan_id=plan_id, amount=1200.0, order_id=new_p_oid,
                prodamus_order_id=new_p_oid, status="completed",
            ))
            session.add(Transaction(
                user_id=user_id, amount=120000, amount_unit="minor", currency="RUB",
                provider=new_p_oid, payment_source="prodamus",
                payment_key=f"prodamus:{new_p_oid}", status="success",
            ))
            # 5. Ambiguous unlinked legacy Transaction -> left untouched, routed to reconciliation!
            ambig_tx = Transaction(
                user_id=user_id, amount=333, currency="RUB", provider=None,
                payment_source=None, amount_unit=None, status="success",
            )
            session.add(ambig_tx)
            await session.commit()
            ambig_id = ambig_tx.id

        # Idempotent migration run twice
        async with self.session_maker() as session:
            await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
        async with self.session_maker() as session:
            m2 = await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
            self.assertEqual(m2["prodamus_backfilled"], 0)
            after = await payment_integrity.compute_payment_revenue_stats(session)
            self.assertAlmostEqual(after["prodamus_rub"] - before["prodamus_rub"], 2000.0, places=2)
            self.assertAlmostEqual(after["telegram_sub_rub"] - before["telegram_sub_rub"], 500.0, places=2)
            self.assertAlmostEqual(after["telegram_token_rub"] - before["telegram_token_rub"], 100.0, places=2)
            self.assertAlmostEqual(after["telegram_rub"] - before["telegram_rub"], 600.0, places=2)
            self.assertAlmostEqual(after["subscription_rub"] - before["subscription_rub"], 2500.0, places=2)
            self.assertAlmostEqual(after["total_rub"] - before["total_rub"], 2600.0, places=2)
            self.assertEqual(after["unclassified_legacy_count"] - before["unclassified_legacy_count"], 1)
            self.assertIsNone((await session.get(Transaction, ambig_id)).amount_unit)

        # Replay historical Telegram & Prodamus payments -> BLOCKED!
        msg = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id),
            chat=SimpleNamespace(id=user_id),
            successful_payment=SimpleNamespace(
                invoice_payload=f"token_{user_id}_500",
                currency="RUB",
                total_amount=50000,
                telegram_payment_charge_id="",
                provider_payment_charge_id=legacy_tg_chg,
            ),
            answer=AsyncMock(),
        )
        await handlers.process_successful_payment(msg, bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": legacy_prod_oid, "sum": "800.00", "currency": "rub", "payment_status": "success",
            "customer_extra": f"user_id={user_id};plan_id={plan_id}",
        }, bot=bot)
        async with self.session_maker() as session:
            self.assertEqual((await session.get(User, user_id)).balance, 5.0)
            self.assertIsNone(await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id)))

    async def test_pg_disabled_auto_renewal_and_trial_to_paid_transition(self):
        bot = MockBot()
        user_ot = self._uid()
        user_tr = self._uid()
        ot_plan_id = self._uid() % 100000 + 55000
        paid_plan_id = ot_plan_id + 1
        trial_plan_id = ot_plan_id + 2
        orig_sub_id = self._uid() % 100000 + 670000
        secret = "pg_test_secret_key"

        async with self.session_maker() as session:
            session.add(User(id=user_ot, first_name="PgOneTime"))
            session.add(User(id=user_tr, first_name="PgTrial"))
            session.add(SubscriptionPlan(
                id=ot_plan_id, name="PG OneTime", price=900.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, prodamus_subscription_id=777999, prodamus_autopayments_limit=12, is_active=True,
            ))
            session.add(SubscriptionPlan(
                id=paid_plan_id, name="PG Paid 30d", price=1500.0, duration_value=30, duration_unit="days",
                is_trial=False, allow_auto_renewal=True, prodamus_subscription_id=orig_sub_id, is_active=True,
            ))
            session.add(SubscriptionPlan(
                id=trial_plan_id, name="PG Trial 7d", price=100.0, duration_value=7, duration_unit="days",
                is_trial=True, upgrades_to_plan_id=paid_plan_id, allow_auto_renewal=True, is_active=True,
            ))
            await session.commit()

        # 1. Disabled auto-renewal with filled prodamus_subscription_id -> NO subscription param!
        async with self.session_maker() as session:
            it_ot = await handlers.create_payment_intent(session, user_id=user_ot, plan_id=ot_plan_id, provider="pending_choice")
            tok_ot = it_ot.token
        cb_ot = SimpleNamespace(
            from_user=SimpleNamespace(id=user_ot, first_name="PgOneTime", username="pgot"),
            data=f"pay_prodamus_{tok_ot}", bot=bot,
            message=SimpleNamespace(chat=SimpleNamespace(id=user_ot), message_id=1, edit_text=AsyncMock(), delete=AsyncMock()),
            answer=AsyncMock(),
        )
        await handlers.pay_prodamus(cb_ot)
        parsed_ot = _pg_parse_url_query_nested(cb_ot.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard[0][0].url)
        self.assertNotIn("subscription", parsed_ot)
        self.assertEqual(parsed_ot["order_sum"], "900.00")
        self.assertEqual(parsed_ot["payments_limit"], "1")
        self.assertEqual(parsed_ot["signature"], _pg_independent_prodamus_hmac(parsed_ot, secret))

        # 2. Trial-to-paid transition + snapshot immutability on PostgreSQL
        async with self.session_maker() as session:
            it_tr = await handlers.create_payment_intent(session, user_id=user_tr, plan_id=trial_plan_id, provider="pending_choice")
            tok_tr = it_tr.token
            # Mutate paid plan & trial upgrade link AFTER intent creation
            pp = await session.get(SubscriptionPlan, paid_plan_id)
            pp.price = 2500.0
            pp.duration_value = 90
            pp.prodamus_subscription_id = orig_sub_id + 1
            tp = await session.get(SubscriptionPlan, trial_plan_id)
            tp.upgrades_to_plan_id = None
            await session.commit()

        # Claim Prodamus & verify link still uses snapshotted target price (1500 -> discount 1400), orig_sub_id, demo 7d!
        cb_tr = SimpleNamespace(
            from_user=SimpleNamespace(id=user_tr, first_name="PgTrial", username="pgtr"),
            data=f"pay_prodamus_{tok_tr}", bot=bot,
            message=SimpleNamespace(chat=SimpleNamespace(id=user_tr), message_id=2, edit_text=AsyncMock(), delete=AsyncMock()),
            answer=AsyncMock(),
        )
        await handlers.pay_prodamus(cb_tr)
        parsed_tr = _pg_parse_url_query_nested(cb_tr.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard[0][0].url)
        self.assertEqual(parsed_tr["subscription"], str(orig_sub_id))
        self.assertEqual(parsed_tr["discount_value"], "1400.00")
        self.assertEqual(parsed_tr["subscription_demo_period"], "7")
        self.assertIn(f"target_plan_id={paid_plan_id}", parsed_tr["customer_extra"])

        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"pg_tr1_{secrets.token_hex(4)}", "order_num": f"pi_{tok_tr}",
            "sum": "100.00", "currency": "rub", "payment_status": "success",
            "customer_extra": f"pi_token={tok_tr};user_id={user_tr};plan_id={trial_plan_id}",
            "subscription": {"id": str(orig_sub_id), "profile_id": "884411", "payment_num": "1"},
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"pg_tr2_{secrets.token_hex(4)}", "order_num": f"pi_{tok_tr}",
            "sum": "1500.00", "currency": "rub", "payment_status": "success",
            "customer_extra": f"user_id={user_tr};plan_id={trial_plan_id}",
            "subscription": {
                "id": str(orig_sub_id), "profile_id": "884411",
                "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2",
            },
        }, bot=bot)
        async with self.session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_tr))
            self.assertEqual(sub.plan_id, paid_plan_id)
            self.assertGreater(sub.end_date, msk_now() + timedelta(days=34))
            self.assertLess(sub.end_date, msk_now() + timedelta(days=40))
            self.assertEqual(await session.scalar(select(func.count(TrialUsageHistory.id)).where(TrialUsageHistory.user_id == user_tr)), 1)

    async def test_pg_telegram_durable_inbox_crash_and_concurrent_recovery(self):
        bot = MockBot()
        user_id = self._uid()
        tg_chg = f"pg_crash_tg_{secrets.token_hex(5)}"

        async with self.session_maker() as session:
            session.add(User(id=user_id, first_name="PgCrash", balance=0.0))
            await session.commit()

        # 0. PaymentDurableDispatcher must NOT advance offset if DB persist fails
        dp = payment_integrity.create_payment_durable_dispatcher(session_maker=self.session_maker, persist_retries=1)
        offset_advanced = False

        async def fake_listen(*_a, **_kw):
            nonlocal offset_advanced
            yield SimpleNamespace(
                update_id=9000,
                message=SimpleNamespace(
                    from_user=SimpleNamespace(id=user_id),
                    chat=SimpleNamespace(id=user_id),
                    successful_payment=SimpleNamespace(
                        invoice_payload=f"token_{user_id}_150",
                        currency="RUB",
                        total_amount=15000,
                        telegram_payment_charge_id=f"pg_off_{secrets.token_hex(4)}",
                        provider_payment_charge_id="pg_prov_off",
                    ),
                ),
            )
            offset_advanced = True

        with patch.object(dp, "_listen_updates", side_effect=fake_listen), \
             patch.object(payment_integrity, "persist_telegram_payment_inbox", side_effect=RuntimeError("PG down")):
            with self.assertRaises(RuntimeError):
                await dp._polling(bot, handle_as_tasks=True)
        self.assertFalse(offset_advanced)

        # 1. Persist inbox durably, simulate mid-flight crash during processing -> failed, balance 0
        inbox_id = await payment_integrity.persist_telegram_payment_inbox(
            invoice_payload=f"token_{user_id}_150",
            currency="RUB",
            total_amount=15000,
            telegram_payment_charge_id=tg_chg,
            provider_payment_charge_id=f"prov_{tg_chg}",
            user_id=user_id,
            chat_id=user_id,
            update_id=9001,
            session_maker=self.session_maker,
        )
        with patch.object(handlers, "_execute_telegram_payment_event", side_effect=RuntimeError("PG mid-flight crash")):
            with self.assertRaises(RuntimeError):
                await handlers.process_telegram_payment_inbox_item(inbox_id, bot, session_maker=self.session_maker)

        async with self.session_maker() as session:
            self.assertEqual((await session.get(TelegramPaymentInbox, inbox_id)).status, "failed")
            self.assertEqual((await session.get(User, user_id)).balance, 0.0)

        # 2. 4x concurrent recovery workers race to recover the crashed inbox item -> EXACTLY 1 credits!
        barrier = asyncio.Barrier(4)

        async def rec_worker():
            await barrier.wait()
            return await handlers.process_telegram_payment_inbox_item(
                inbox_id, bot, session_maker=self.session_maker, stale_seconds=60
            )

        results = await asyncio.gather(*[rec_worker() for _ in range(4)])
        self.assertEqual(sum(1 for r in results if r), 1)
        async with self.session_maker() as session:
            self.assertEqual((await session.get(TelegramPaymentInbox, inbox_id)).status, "processed")
            self.assertEqual((await session.get(User, user_id)).balance, 300.0)  # 150 RUB * ratio 2.0

    # =========================================================================
    # Targeted Regressions for Final Review on Real PostgreSQL 18 MVCC (3 Defects)
    # =========================================================================

    async def test_pg_refund_after_40_days_bonus_ambiguous_and_concurrent_success_refund_race(self):
        bot = MockBot()
        now = msk_now()
        plan_id = self._uid() % 100000 + 61000

        async with self.session_maker() as session:
            session.add(SubscriptionPlan(
                id=plan_id, name="PG Refund 40d", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, is_active=True,
            ))
            await session.commit()

        # (a) Two 30d purchases on Jan 1 (now - 40d); refund #1 after 40d -> #2's remaining 20d preserved!
        u_40 = self._uid()
        g1 = f"pg_jan1_1_{secrets.token_hex(4)}"
        g2 = f"pg_jan1_2_{secrets.token_hex(4)}"
        jan1 = now - timedelta(days=40)
        async with self.session_maker() as session:
            session.add(User(id=u_40, first_name="PgJan40", subscription_end=jan1 + timedelta(days=60)))
            await session.flush()
            session.add(UserSubscription(
                user_id=u_40, plan_id=plan_id, start_date=jan1, end_date=jan1 + timedelta(days=60),
                auto_renewal=True, payment_provider="Prodamus",
            ))
            session.add(SubscriptionGrant(
                user_id=u_40, plan_id=plan_id, payment_key=f"prodamus:{g1}", provider="prodamus",
                prodamus_order_id=g1, amount=1000.0, currency="RUB",
                granted_start_at=jan1, granted_end_at=jan1 + timedelta(days=30),
                granted_seconds=30 * 86400, status="active", created_at=jan1,
            ))
            session.add(SubscriptionGrant(
                user_id=u_40, plan_id=plan_id, payment_key=f"prodamus:{g2}", provider="prodamus",
                prodamus_order_id=g2, amount=1000.0, currency="RUB",
                granted_start_at=jan1 + timedelta(days=30), granted_end_at=jan1 + timedelta(days=60),
                granted_seconds=30 * 86400, status="active", created_at=jan1,
            ))
            await session.commit()

        async with self.session_maker() as session:
            res = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=g1, user_id=u_40, prodamus_order_id=g1, amount=1000.0,
            )
            await session.commit()
            self.assertFalse(res["manual_review"])
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_40))
            self.assertGreater(sub.end_date, now + timedelta(days=19))
            self.assertLess(sub.end_date, now + timedelta(days=21))

        # (b) Bonus/admin +15d extension after payment #1 -> preserved upon refund #1!
        u_bon = self._uid()
        bon_oid = f"pg_bon_{secrets.token_hex(4)}"
        p1_start = now - timedelta(days=10)
        async with self.session_maker() as session:
            session.add(User(id=u_bon, first_name="PgBon", subscription_end=p1_start + timedelta(days=45)))
            await session.flush()
            session.add(UserSubscription(
                user_id=u_bon, plan_id=plan_id, start_date=p1_start, end_date=p1_start + timedelta(days=45),
                auto_renewal=False, payment_provider="Prodamus",
            ))
            session.add(SubscriptionGrant(
                user_id=u_bon, plan_id=plan_id, payment_key=f"prodamus:{bon_oid}", provider="prodamus",
                prodamus_order_id=bon_oid, amount=1000.0, currency="RUB",
                granted_start_at=p1_start, granted_end_at=p1_start + timedelta(days=30),
                granted_seconds=30 * 86400, status="active", created_at=p1_start,
            ))
            await session.commit()

        async with self.session_maker() as session:
            res_b = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=bon_oid, user_id=u_bon, prodamus_order_id=bon_oid, amount=1000.0,
            )
            await session.commit()
            self.assertFalse(res_b["manual_review"])
            sub_b = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_bon))
            self.assertGreater(sub_b.end_date, now + timedelta(days=14))
            self.assertLess(sub_b.end_date, now + timedelta(days=16))

        # (c) Ambiguous timeline -> manual review without reducing access
        u_amb = self._uid()
        a1 = f"pg_amb1_{secrets.token_hex(4)}"
        a2 = f"pg_amb2_{secrets.token_hex(4)}"
        manual_end = now + timedelta(days=40)
        async with self.session_maker() as session:
            session.add(User(id=u_amb, first_name="PgAmb", subscription_end=manual_end))
            await session.flush()
            session.add(UserSubscription(
                user_id=u_amb, plan_id=plan_id, start_date=now, end_date=manual_end,
                auto_renewal=False, payment_provider="Prodamus",
            ))
            session.add(SubscriptionGrant(
                user_id=u_amb, plan_id=plan_id, payment_key=f"prodamus:{a1}", provider="prodamus",
                prodamus_order_id=a1, amount=1000.0, currency="RUB",
                granted_start_at=now, granted_end_at=now + timedelta(days=30),
                granted_seconds=30 * 86400, status="active", created_at=now,
            ))
            session.add(SubscriptionGrant(
                user_id=u_amb, plan_id=plan_id, payment_key=f"prodamus:{a2}", provider="prodamus",
                prodamus_order_id=a2, amount=1000.0, currency="RUB",
                granted_start_at=now + timedelta(days=30), granted_end_at=now + timedelta(days=60),
                granted_seconds=30 * 86400, status="active", created_at=now,
            ))
            await session.commit()

        async with self.session_maker() as session:
            res_amb = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=a1, user_id=u_amb, prodamus_order_id=a1, amount=1000.0,
            )
            await session.commit()
            self.assertTrue(res_amb["manual_review"])
            self.assertEqual((await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_amb))).end_date, manual_end)

        # (d) Real PG MVCC concurrent success + refund race across Barrier(2)!
        u_race = self._uid()
        ref_race = self._uid()
        race_oid = f"pg_sr_{secrets.token_hex(4)}"
        async with self.session_maker() as session:
            session.add(User(id=ref_race, first_name="PgRefSR", referral_balance=0))
            await session.flush()
            session.add(User(id=u_race, first_name="PgSR", referrer_id=ref_race))
            await session.commit()
            it_r = await handlers.create_payment_intent(session, user_id=u_race, plan_id=plan_id, provider="prodamus")
            tok_r = it_r.token

        barrier = asyncio.Barrier(2)

        async def pg_succ():
            await barrier.wait()
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": race_oid, "order_num": f"pi_{tok_r}", "sum": "1000.00",
                "currency": "rub", "payment_status": "success",
            }, bot=bot)

        async def pg_ref():
            await barrier.wait()
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": race_oid, "order_num": f"pi_{tok_r}", "sum": "1000.00",
                "currency": "rub", "payment_status": "refunded",
            }, bot=bot)

        await asyncio.gather(pg_succ(), pg_ref())
        async with self.session_maker() as session:
            sub_r = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_race))
            if sub_r is not None:
                self.assertLessEqual(sub_r.end_date, msk_now() + timedelta(seconds=3))
            self.assertEqual((await session.get(User, ref_race)).referral_balance, 0)
            self.assertTrue(await payment_integrity.is_payment_refunded(
                session, provider="prodamus", prodamus_order_id=race_oid, intent_token=tok_r, is_initial_intent=True,
            ))

    async def test_pg_concurrent_distinct_payments_same_order_recorded_in_reconciliation(self):
        bot = MockBot()
        plan_id = self._uid() % 100000 + 62000

        async with self.session_maker() as session:
            session.add(SubscriptionPlan(
                id=plan_id, name="PG Distinct Order", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.commit()

        # (a) Concurrent Telegram Pay distinct charges on one PaymentIntent
        u_tg = self._uid()
        async with self.session_maker() as session:
            session.add(User(id=u_tg, first_name="PgTwoTg"))
            await session.commit()
            it_tg = await handlers.create_payment_intent(session, user_id=u_tg, plan_id=plan_id, provider="telegram_pay")
            it_tg.status = "authorized"
            it_tg.pre_checkout_approved_at = msk_now()
            await session.commit()
            tok_tg = it_tg.token

        chg_a = f"pg_tga_{secrets.token_hex(4)}"
        chg_b = f"pg_tgb_{secrets.token_hex(4)}"
        b_tg = asyncio.Barrier(2)

        async def pg_tg_pay(cid, pid):
            msg = SimpleNamespace(
                from_user=SimpleNamespace(id=u_tg), chat=SimpleNamespace(id=u_tg),
                successful_payment=SimpleNamespace(
                    invoice_payload=f"pi_{tok_tg}", currency="RUB", total_amount=100000,
                    telegram_payment_charge_id=cid, provider_payment_charge_id=pid,
                ),
                answer=AsyncMock(),
            )
            await b_tg.wait()
            await handlers.process_successful_payment(msg, bot)

        await asyncio.gather(pg_tg_pay(chg_a, f"p_{chg_a}"), pg_tg_pay(chg_b, f"p_{chg_b}"))

        async with self.session_maker() as session:
            it_done = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_tg))
            self.assertEqual(it_done.status, "paid")
            win_c = it_done.telegram_payment_charge_id
            lose_c = chg_b if win_c == chg_a else chg_a
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u_tg)), 1)
            dup_rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_tg,
                    PaymentReconciliationEvent.issue_type == "duplicate_order_paid_review",
                    PaymentReconciliationEvent.provider_payment_id == lose_c,
                )
            )
            self.assertIsNotNone(dup_rec)
            self.assertEqual(
                (await session.scalar(select(TelegramPaymentInbox).where(TelegramPaymentInbox.telegram_payment_charge_id == lose_c))).status,
                "reconciliation",
            )

        # (b) Concurrent Prodamus distinct order_ids with same merchant_order_num
        u_pr = self._uid()
        async with self.session_maker() as session:
            session.add(User(id=u_pr, first_name="PgTwoProd"))
            await session.commit()
            it_pr = await handlers.create_payment_intent(session, user_id=u_pr, plan_id=plan_id, provider="prodamus")
            tok_pr = it_pr.token
            session.add(ProdamusPayment(
                user_id=u_pr, plan_id=plan_id, amount=1000.0,
                order_id=f"pi_{tok_pr}", merchant_order_num=f"pi_{tok_pr}",
                currency="RUB", status="pending",
            ))
            await session.commit()

        ord_a = f"pg_pra_{secrets.token_hex(4)}"
        ord_b = f"pg_prb_{secrets.token_hex(4)}"
        b_pr = asyncio.Barrier(2)

        async def pg_pr_pay(oid):
            await b_pr.wait()
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid, "order_num": f"pi_{tok_pr}", "sum": "1000.00",
                "currency": "rub", "payment_status": "success",
            }, bot=bot)

        await asyncio.gather(pg_pr_pay(ord_a), pg_pr_pay(ord_b))

        async with self.session_maker() as session:
            it_pr_done = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_pr))
            self.assertEqual(it_pr_done.status, "paid")
            win_o = it_pr_done.provider_payment_id
            lose_o = ord_b if win_o == ord_a else ord_a
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u_pr)), 1)
            pr_dup_rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_pr,
                    PaymentReconciliationEvent.issue_type == "duplicate_order_paid_review",
                    PaymentReconciliationEvent.prodamus_order_id == lose_o,
                )
            )
            self.assertIsNotNone(pr_dup_rec)

    async def test_pg_mismatch_recovery_blocks_currency_provider_user_and_keeps_actual_amount(self):
        bot = MockBot()
        admin_id = self._uid()
        owner_uid = self._uid()
        stranger_uid = self._uid()
        referrer_id = self._uid()
        plan_id = self._uid() % 100000 + 63000

        async with self.session_maker() as session:
            session.add(User(id=referrer_id, first_name="PgMisRef", referral_balance=0))
            await session.flush()
            session.add(User(id=owner_uid, first_name="PgMisOwner", referrer_id=referrer_id))
            session.add(User(id=stranger_uid, first_name="PgMisStr"))
            session.add(SubscriptionPlan(
                id=plan_id, name="PG Mismatch", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.commit()

        # 1. Currency mismatch blocked even with override
        async with self.session_maker() as session:
            it_c = await handlers.create_payment_intent(session, user_id=owner_uid, plan_id=plan_id, provider="prodamus")
            tok_c = it_c.token
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"pg_cur_{secrets.token_hex(4)}", "order_num": f"pi_{tok_c}",
            "sum": "1000.00", "currency": "usd", "payment_status": "success",
        }, bot=bot)
        async with self.session_maker() as session:
            ev_c = await session.scalar(select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.intent_token == tok_c))
            ok_c, _ = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_c.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertFalse(ok_c)
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_c.id)).status, "open")

        # 2. Provider mismatch blocked even with override
        async with self.session_maker() as session:
            it_p = await handlers.create_payment_intent(session, user_id=owner_uid, plan_id=plan_id, provider="telegram_pay")
            tok_p = it_p.token
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"pg_prv_{secrets.token_hex(4)}", "order_num": f"pi_{tok_p}",
            "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with self.session_maker() as session:
            ev_p = await session.scalar(select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.intent_token == tok_p))
            ok_p, _ = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_p.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertFalse(ok_p)
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_p.id)).status, "open")

        # 3. User mismatch blocked even with override
        async with self.session_maker() as session:
            it_u = await handlers.create_payment_intent(session, user_id=owner_uid, plan_id=plan_id, provider="telegram_pay")
            it_u.status = "authorized"
            it_u.pre_checkout_approved_at = msk_now()
            await session.commit()
            tok_u = it_u.token
        msg_str = SimpleNamespace(
            from_user=SimpleNamespace(id=stranger_uid), chat=SimpleNamespace(id=stranger_uid),
            successful_payment=SimpleNamespace(
                invoice_payload=f"pi_{tok_u}", currency="RUB", total_amount=100000,
                telegram_payment_charge_id=f"pg_str_{secrets.token_hex(4)}",
                provider_payment_charge_id=f"pg_pstr_{secrets.token_hex(4)}",
            ),
            answer=AsyncMock(),
        )
        await handlers.process_successful_payment(msg_str, bot)
        async with self.session_maker() as session:
            ev_u = await session.scalar(select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.intent_token == tok_u))
            self.assertEqual(ev_u.issue_type, "wrong_user_review")
            ok_u, _ = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_u.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertFalse(ok_u)
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_u.id)).status, "open")

        # 4. Same-currency amount mismatch override records actual 850.00 RUB across ALL tables!
        async with self.session_maker() as session:
            it_a = await handlers.create_payment_intent(session, user_id=owner_uid, plan_id=plan_id, provider="prodamus")
            tok_a = it_a.token
        oid_a = f"pg_amt_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_a, "order_num": f"pi_{tok_a}",
            "sum": "850.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with self.session_maker() as session:
            ev_a = await session.scalar(select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.intent_token == tok_a))
            ok_a, _ = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_a.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertTrue(ok_a)
            pmt_a = await session.scalar(select(ProdamusPayment).where(ProdamusPayment.prodamus_order_id == oid_a))
            tx_a = await session.scalar(select(Transaction).where(Transaction.payment_key == f"pi:{tok_a}"))
            gr_a = await session.scalar(select(SubscriptionGrant).where(SubscriptionGrant.intent_token == tok_a))
            self.assertAlmostEqual(pmt_a.amount, 850.0, places=2)
            self.assertEqual(tx_a.amount, 85000)
            self.assertAlmostEqual(gr_a.amount, 850.0, places=2)
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 425)

    async def test_pg_m1_concurrent_recover_vs_admin_refund_and_10x_duplicate_refund_webhooks(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        ref_buyer = self._uid()
        referrer_id = self._uid()
        plan_id = self._uid() % 100000 + 58000

        async with self.session_maker() as session:
            session.add_all([
                User(id=user_id, first_name="PgRaceUser"),
                User(id=admin_id, first_name="PgAdmin", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
                User(id=referrer_id, first_name="PgRefOwner", referral_balance=0),
                User(id=ref_buyer, first_name="PgRefBuyer", referrer_id=referrer_id),
                SubscriptionPlan(
                    id=plan_id, name="PG Race Plan", price=1000.0, duration_value=30, duration_unit="days",
                    allow_auto_renewal=False, is_active=True,
                ),
            ])
            await session.commit()

            # Create cancelled intent + late success reconciliation event (eligible for BOTH recover & refund!)
            it = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            it.status = "cancelled"
            await session.commit()
            tok = it.token

        oid = f"pg_race_{secrets.token_hex(5)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid, "order_num": f"pi_{tok}",
            "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)

        async with self.session_maker() as session:
            ev = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok,
                    PaymentReconciliationEvent.issue_type == "late_success_review",
                )
            )
            self.assertIsNotNone(ev)
            ev_id = ev.id

        # 1. M1: Race recover_reconciliation_event vs confirmed_admin_preconcile_refund concurrently!
        async def _run_recover():
            async with self.session_maker() as s:
                return await payment_integrity.recover_reconciliation_event(s, bot, event_id=ev_id, admin_id=admin_id)

        async def _run_admin_refund():
            cb = SimpleNamespace(
                from_user=SimpleNamespace(id=admin_id),
                data=f"confirmed_admin_preconcile_refund_{ev_id}_0",
                bot=bot,
                message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=91),
                answer=AsyncMock(),
            )
            await handlers.confirmed_admin_reconciliation_action(cb)
            return cb

        rec_res, ref_cb = await asyncio.gather(_run_recover(), _run_admin_refund())
        rec_ok, _ = rec_res

        async with self.session_maker() as session:
            ev_final = await session.get(PaymentReconciliationEvent, ev_id)
            it_final = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok))
            grants = (await session.scalars(select(SubscriptionGrant).where(SubscriptionGrant.user_id == user_id))).all()
            self.assertIn(ev_final.status, ("resolved_recovered", "resolved_refunded"))
            if ev_final.status == "resolved_recovered":
                self.assertTrue(rec_ok)
                self.assertEqual(it_final.status, "paid")
                self.assertEqual(len([g for g in grants if g.status == "active"]), 1)
            else:
                self.assertFalse(rec_ok)
                self.assertEqual(it_final.status, "refunded")
                self.assertEqual(len([g for g in grants if g.status == "active"]), 0)

        # 2. 10x concurrent duplicate Prodamus refund webhooks -> single revocation & single referral reversal!
        async with self.session_maker() as session:
            it_r = await handlers.create_payment_intent(session, user_id=ref_buyer, plan_id=plan_id, provider="prodamus")
            tok_r = it_r.token
        oid_r = f"pg_ref10_{secrets.token_hex(5)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_r, "order_num": f"pi_{tok_r}",
            "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with self.session_maker() as session:
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 500)

        refund_payload = {
            "order_id": oid_r, "order_num": f"pi_{tok_r}",
            "sum": "1000.00", "currency": "rub", "payment_status": "refund",
        }
        await asyncio.gather(*[
            prodamus_webhooks.process_prodamus_payment(dict(refund_payload), bot=bot)
            for _ in range(10)
        ])
        async with self.session_maker() as session:
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 0)
            ref_logs = (await session.scalars(
                select(ReferralPaymentLog).where(ReferralPaymentLog.referred_user_id == ref_buyer)
            )).all()
            self.assertEqual(len(ref_logs), 1)
            ref_grants = (await session.scalars(
                select(ReferralRewardGrant).where(ReferralRewardGrant.referred_user_id == ref_buyer)
            )).all()
            self.assertEqual(len(ref_grants), 2)
            self.assertEqual(sum(int(g.points_amount or 0) for g in ref_grants), 0)
            sub_r = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == ref_buyer))
            self.assertLessEqual(sub_r.end_date, msk_now() + timedelta(seconds=5))

    async def test_pg_m5_h3_h4_concurrent_trial_100pct_promo_and_points_double_spend(self):
        bot = MockBot()
        u_trial = self._uid()
        u_promo = self._uid()
        u_pts = self._uid()
        trial_plan_id = self._uid() % 100000 + 58200
        paid_plan_id = trial_plan_id + 1
        code100 = f"PG100_{secrets.token_hex(4).upper()}"
        now = msk_now()

        async with self.session_maker() as session:
            session.add_all([
                User(id=u_trial, first_name="PgTrialRace"),
                User(id=u_promo, first_name="PgPromo100"),
                User(id=u_pts, first_name="PgPtsAuth", referral_balance=500),
                SubscriptionPlan(
                    id=trial_plan_id, name="PG Free Trial", price=0.0, duration_value=7, duration_unit="days",
                    is_trial=True, allow_auto_renewal=False, is_active=True,
                ),
                SubscriptionPlan(
                    id=paid_plan_id, name="PG Paid Plan", price=1000.0, duration_value=30, duration_unit="days",
                    allow_auto_renewal=False, is_active=True,
                ),
                PromoCode(
                    code=code100, discount_percent=100, free_days=0, max_uses=5,
                    is_active=True, applies_to_all_plans=True,
                ),
            ])
            await session.commit()

        # 1. M5: 5 concurrent free trial checkouts -> strictly ONE TrialUsageHistory and ONE grant!
        def _mk_cb(uid, pid):
            return SimpleNamespace(
                from_user=SimpleNamespace(id=uid), data=f"select_plan_{pid}", bot=bot,
                message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=uid), message_id=1),
                answer=AsyncMock(),
            )

        await asyncio.gather(*[
            handlers.process_plan_selection(_mk_cb(u_trial, trial_plan_id))
            for _ in range(5)
        ])
        async with self.session_maker() as session:
            self.assertEqual(len((await session.scalars(select(TrialUsageHistory).where(TrialUsageHistory.user_id == u_trial))).all()), 1)
            self.assertEqual(len((await session.scalars(select(SubscriptionGrant).where(SubscriptionGrant.user_id == u_trial))).all()), 1)

        # 2. H3: 5 concurrent 100%-promo checkouts -> strictly ONE free period!
        msg_p = SimpleNamespace(
            from_user=SimpleNamespace(id=u_promo, first_name="PgPromo100", username=None),
            chat=SimpleNamespace(id=u_promo), text=code100, answer=AsyncMock(),
        )
        await handlers.process_user_promo_code(msg_p, AsyncMock(), bot)
        await asyncio.gather(*[
            handlers.process_plan_selection(_mk_cb(u_promo, paid_plan_id))
            for _ in range(5)
        ])
        async with self.session_maker() as session:
            self.assertEqual(len((await session.scalars(select(SubscriptionGrant).where(SubscriptionGrant.user_id == u_promo))).all()), 1)

        # 3. H4: Expired 'authorized' TG intent keeps 500 pts reserved under PG MVCC -> second intent reserves 0!
        async with self.session_maker() as session:
            it_a = await handlers.create_payment_intent(session, user_id=u_pts, plan_id=paid_plan_id, provider="telegram_pay")
            it_a.status = "authorized"
            it_a.pre_checkout_approved_at = now - timedelta(hours=2)
            it_a.expires_at = now - timedelta(hours=1)
            await session.commit()
            self.assertEqual(await handlers.get_active_reserved_points(session, u_pts), 500)
            it_b = await handlers.create_payment_intent(session, user_id=u_pts, plan_id=paid_plan_id, provider="prodamus")
            self.assertEqual(it_b.points_reserved, 0)
            self.assertAlmostEqual(it_b.final_amount, 1000.0, places=2)

    async def test_pg_b3_b4_compat_schema_legacy_tokens_and_never_granted_refund(self):
        bot = MockBot()
        user_id = self._uid()
        plan_id = self._uid() % 100000 + 58500
        now = msk_now()
        trial_end = now + timedelta(days=7)

        # 1. Verify _ensure_postgresql_compat_schema idempotently provides discount_promo_code_id & claimed_at
        async with self.engine.begin() as conn:
            await _ensure_postgresql_compat_schema(conn)
            cols_sub = (await conn.execute(text(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'user_subscriptions'"
            ))).scalars().all()
            cols_rec = (await conn.execute(text(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'payment_reconciliation_events'"
            ))).scalars().all()
            self.assertIn("discount_promo_code_id", cols_sub)
            self.assertIn("claimed_at", cols_rec)

        async with self.session_maker() as session:
            await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
            before = await payment_integrity.compute_payment_revenue_stats(session)

            session.add(User(id=user_id, first_name="PgB3B4", subscription_end=trial_end))
            session.add(SubscriptionPlan(
                id=plan_id, name="PG B3 Plan", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.flush()
            session.add(UserSubscription(
                user_id=user_id, plan_id=None, start_date=now, end_date=trial_end,
                auto_renewal=False, payment_provider="Trial Welcome", discount_percent=0,
            ))
            # 2. B4: Legacy Telegram token Transaction without PaymentIntent
            tok_tx = Transaction(
                user_id=user_id, amount=25000, currency="RUB", provider=f"pg_tok_{secrets.token_hex(5)}",
                payment_source=None, amount_unit=None, payment_key=None, status="success",
            )
            session.add(tok_tx)
            await session.commit()
            tok_tx_id = tok_tx.id
            it_mm = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok_mm = it_mm.token

        async with self.session_maker() as session:
            await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
            after = await payment_integrity.compute_payment_revenue_stats(session)
            refreshed = await session.get(Transaction, tok_tx_id)
            self.assertEqual(refreshed.payment_source, "telegram_token")
            self.assertEqual(refreshed.amount_unit, "minor")
            self.assertAlmostEqual(after["telegram_token_rub"] - before["telegram_token_rub"], 250.0, places=2)
            self.assertAlmostEqual(after["subscription_rub"] - before["subscription_rub"], 0.0, places=2)
            self.assertIsNone(await session.scalar(
                select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.event_dedup_key == f"legacy:tx:{tok_tx_id}")
            ))

        # 3. B3: Refund on never-granted amount_mismatch_review preserves Trial Welcome in PostgreSQL!
        oid_mm = f"pg_mm_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_mm, "order_num": f"pi_{tok_mm}",
            "sum": "700.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_mm, "order_num": f"pi_{tok_mm}",
            "sum": "700.00", "currency": "rub", "payment_status": "refund",
        }, bot=bot)
        async with self.session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            usr = await session.get(User, user_id)
            self.assertAlmostEqual((sub.end_date - trial_end).total_seconds(), 0.0, delta=2.0)
            self.assertAlmostEqual((usr.subscription_end - trial_end).total_seconds(), 0.0, delta=2.0)
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_mm))).status, "refunded")

    async def test_pg_partial_refund_never_granted_amount_changes_and_concurrent_mvcc(self):
        bot = MockBot()
        admin_id = self._uid()
        now = msk_now()

        # 1. Partial refund on never-granted amount_mismatch_review under PostgreSQL 18 MVCC
        u_ng = self._uid()
        plan_ng = self._uid() % 100000 + 59100
        trial_end = now + timedelta(days=7)
        async with self.session_maker() as session:
            session.add(User(id=admin_id, first_name="PgRefAdmin", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value))
            session.add(User(id=u_ng, first_name="PgNeverGranted", subscription_end=trial_end))
            session.add(SubscriptionPlan(
                id=plan_ng, name="PG Partial Plan", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.flush()
            session.add(UserSubscription(
                user_id=u_ng, plan_id=None, start_date=now, end_date=trial_end,
                auto_renewal=False, payment_provider="Trial Welcome", discount_percent=0,
            ))
            await session.commit()
            it_ng = await handlers.create_payment_intent(session, user_id=u_ng, plan_id=plan_ng, provider="prodamus")
            tok_ng = it_ng.token

        oid_ng = f"pg_ng_part_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
            "sum": "700.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)

        async def _call_refund(amt: float):
            async with self.session_maker() as s:
                res = await payment_integrity.process_payment_refund(
                    s, provider="prodamus", payment_key=oid_ng, user_id=u_ng,
                    prodamus_order_id=oid_ng, merchant_order_num=f"pi_{tok_ng}",
                    intent_token=tok_ng, amount=amt, currency="RUB",
                )
                await s.commit()
                return res

        # Concurrent duplicate partial refund (300 of 700) -> exactly 1 OPEN refund_partial_review, 1 already_processed
        r_p1, r_p2 = await asyncio.gather(_call_refund(300.0), _call_refund(300.0))
        self.assertEqual(sorted([r_p1["already_processed"], r_p2["already_processed"]]), [False, True])
        fresh_partial = r_p1 if not r_p1["already_processed"] else r_p2
        self.assertTrue(fresh_partial["manual_review"])
        self.assertTrue(fresh_partial["never_granted"])
        self.assertEqual(fresh_partial["issue_type"], "refund_partial_review")
        ev_p300_id = fresh_partial["reconciliation_id"]

        async with self.session_maker() as session:
            self.assertEqual((await session.scalar(select(ProdamusPayment).where(ProdamusPayment.prodamus_order_id == oid_ng))).status, "amount_mismatch_review")
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_ng))).status, "pending")
            self.assertAlmostEqual(((await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_ng))).end_date - trial_end).total_seconds(), 0.0, delta=2.0)
            self.assertTrue(await payment_integrity.is_payment_refunded(
                session, provider="prodamus", payment_key=oid_ng,
                prodamus_order_id=oid_ng, intent_token=tok_ng, is_initial_intent=True,
            ))
            await payment_integrity.resolve_reconciliation_event(
                session, event_id=ev_p300_id, admin_id=admin_id, new_status="resolved_ignored", note="PG closed 300"
            )
            await session.commit()

        # Duplicate after close -> idempotent; changed 500 -> new OPEN review; concurrent full 700 -> exactly 1 succeeds!
        r_dup_closed = await _call_refund(300.0)
        self.assertTrue(r_dup_closed["already_processed"])

        r_chg = await _call_refund(500.0)
        self.assertFalse(r_chg["already_processed"])
        self.assertTrue(r_chg["manual_review"])
        self.assertEqual(r_chg["issue_type"], "refund_partial_review")
        ev_p500_id = r_chg["reconciliation_id"]

        r_f1, r_f2 = await asyncio.gather(_call_refund(700.0), _call_refund(700.0))
        self.assertEqual(sorted([r_f1["already_processed"], r_f2["already_processed"]]), [False, True])
        fresh_full = r_f1 if not r_f1["already_processed"] else r_f2
        self.assertFalse(fresh_full["manual_review"])
        self.assertTrue(fresh_full["never_granted"])

        async with self.session_maker() as session:
            self.assertEqual((await session.scalar(select(ProdamusPayment).where(ProdamusPayment.prodamus_order_id == oid_ng))).status, "refunded")
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_ng))).status, "refunded")
            self.assertAlmostEqual(((await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_ng))).end_date - trial_end).total_seconds(), 0.0, delta=2.0)
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_p500_id)).status, "resolved_refunded")
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_p300_id)).status, "resolved_ignored")

        # 2. Granted multi-period payment + referral: closed partial -> subsequent full refund preserves 2nd period!
        u_gr = self._uid()
        ref_gr = self._uid()
        plan_gr = self._uid() % 100000 + 59200
        sub_id_gr = self._uid() % 1000000 + 592000
        prof_id_gr = self._uid() % 1000000 + 592500
        async with self.session_maker() as session:
            session.add(User(id=ref_gr, first_name="PgRefGr", referral_balance=0))
            await session.flush()
            session.add(User(id=u_gr, first_name="PgGranted", referrer_id=ref_gr))
            session.add(SubscriptionPlan(
                id=plan_gr, name="PG Renew Plan", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, prodamus_subscription_id=sub_id_gr, is_active=True,
            ))
            await session.commit()
            it_gr = await handlers.create_payment_intent(session, user_id=u_gr, plan_id=plan_gr, provider="prodamus")
            tok_gr = it_gr.token

        oid_g1 = f"pg_g1_{secrets.token_hex(4)}"
        oid_g2 = f"pg_g2_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_g1, "order_num": f"pi_{tok_gr}", "sum": "1000.00", "currency": "rub",
            "payment_status": "success",
            "subscription": {"id": str(sub_id_gr), "profile_id": str(prof_id_gr), "payment_num": "1"},
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_g2, "order_num": f"pi_{tok_gr}", "sum": "1000.00", "currency": "rub",
            "payment_status": "success",
            "subscription": {
                "id": str(sub_id_gr), "profile_id": str(prof_id_gr),
                "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2",
            },
        }, bot=bot)

        async with self.session_maker() as session:
            rp = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=oid_g1, user_id=u_gr,
                prodamus_order_id=oid_g1, merchant_order_num=f"pi_{tok_gr}", intent_token=tok_gr, amount=300.0,
            )
            self.assertFalse(rp["already_processed"])
            self.assertTrue(rp["manual_review"])
            await payment_integrity.resolve_reconciliation_event(
                session, event_id=rp["reconciliation_id"], admin_id=admin_id, new_status="resolved_ignored", note="Closed"
            )
            await session.commit()

        async with self.session_maker() as session:
            rf = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=oid_g1, user_id=u_gr,
                prodamus_order_id=oid_g1, merchant_order_num=f"pi_{tok_gr}", intent_token=tok_gr, amount=1000.0,
            )
            await session.commit()
            self.assertFalse(rf["already_processed"])
            self.assertFalse(rf["manual_review"])
            self.assertTrue(rf["access_revoked"])
            self.assertTrue(rf["other_paid_preserved"])
            self.assertTrue(rf["referral_reversed"])
            sub_gr = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_gr))
            self.assertGreater(sub_gr.end_date, msk_now() + timedelta(days=27))
            self.assertLess(sub_gr.end_date, msk_now() + timedelta(days=33))
            self.assertEqual((await session.get(User, ref_gr)).referral_balance, 150)
            # Stale partial after full refund MUST be ignored!
            rs = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=oid_g1, user_id=u_gr,
                prodamus_order_id=oid_g1, merchant_order_num=f"pi_{tok_gr}", intent_token=tok_gr, amount=400.0,
            )
            self.assertTrue(rs["already_processed"])
            self.assertEqual((await session.scalar(select(SubscriptionGrant).where(SubscriptionGrant.prodamus_order_id == oid_g1))).status, "refunded")
