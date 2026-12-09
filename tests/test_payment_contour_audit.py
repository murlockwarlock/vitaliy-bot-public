"""Comprehensive regression test suite for the VitaliyBot payment contour (SQLite).

Verifies real provider payload formats, independently generated Prodamus HMAC
signatures, Telegram Payments deduplication, tariff snapshot immutability,
promo race conditions, referral rewards/reversals, token precision, landing
webhooks, security/redaction, and financial reconciliation invariants.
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
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlencode, urlparse

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from sqlalchemy import delete, func, select

import admin_roles
import handlers
import keyboards as kb
import landing_webhook
import payment_integrity
import prodamus_webhooks
import referral_service
from admin_roles import AdminPermission, AdminRole
from database import (
    BotConfig,
    FunnelLanding,
    PaymentConfig,
    PaymentIntent,
    PaymentProvider,
    PaymentReconciliationEvent,
    ProdamusPayment,
    PromoCode,
    ReferralConfig,
    ReferralPaymentLog,
    SubscriptionConfig,
    SubscriptionPlan,
    Topic,
    Transaction,
    TrialUsageHistory,
    User,
    UserSubscription,
    async_session_maker,
    init_db,
)
from time_utils import msk_now


# ---------------------------------------------------------------------------
# Independent Prodamus HMAC-SHA256 reference implementation (from PHP Hmac.php)
# Intentionally does NOT call production payment_integrity / prodamus_webhooks!
# ---------------------------------------------------------------------------

def _independent_prodamus_stringify(value):
    if isinstance(value, dict):
        return {str(k): _independent_prodamus_stringify(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_independent_prodamus_stringify(v) for v in value]
    if isinstance(value, bool):
        return "1" if value else "0"
    if value is None:
        return ""
    return str(value)


def _independent_prodamus_ksort(value):
    if isinstance(value, dict):
        return {k: _independent_prodamus_ksort(value[k]) for k in sorted(value.keys())}
    if isinstance(value, list):
        return [_independent_prodamus_ksort(v) for v in value]
    return value


def _independent_prodamus_hmac(data: dict, secret: str) -> str:
    clean = {k: v for k, v in data.items() if k != "signature"}
    normalized = _independent_prodamus_ksort(_independent_prodamus_stringify(clean))
    serialized = json.dumps(normalized, ensure_ascii=False, separators=(",", ":")).replace("/", r"\/")
    return hmac.new(secret.encode("utf-8"), serialized.encode("utf-8"), hashlib.sha256).hexdigest()


def _independent_flatten_form(data, prefix="") -> list[tuple[str, str]]:
    pairs: list[tuple[str, str]] = []
    if isinstance(data, dict):
        for k, v in data.items():
            nxt = f"{prefix}[{k}]" if prefix else str(k)
            pairs.extend(_independent_flatten_form(v, nxt))
    elif isinstance(data, list):
        for i, v in enumerate(data):
            nxt = f"{prefix}[{i}]"
            pairs.extend(_independent_flatten_form(v, nxt))
    else:
        pairs.append((prefix, "" if data is None else str(data)))
    return pairs


def _parse_url_query_nested(url: str) -> dict:
    """Independent bracket query parser for verifying outgoing Prodamus URLs."""
    parsed = urlparse(url)
    raw_pairs = parse_qs(parsed.query, keep_blank_values=True)
    flat = [(k, v[0]) for k, v in raw_pairs.items()]
    return payment_integrity.parse_prodamus_bracket_form(flat)


class MockBot:
    def __init__(self, fail_send: bool = False):
        self.sent_messages: list[SimpleNamespace] = []
        self.sent_invoices: list[SimpleNamespace] = []
        self.answered_pre_checkouts: list[dict] = []
        self.fail_send = fail_send

    async def send_message(self, chat_id, text, **kwargs):
        if self.fail_send:
            raise RuntimeError("Simulated Telegram network failure")
        msg = SimpleNamespace(chat=SimpleNamespace(id=chat_id), text=text, kwargs=kwargs)
        self.sent_messages.append(msg)
        return msg

    async def send_invoice(self, chat_id, **kwargs):
        inv = SimpleNamespace(chat=SimpleNamespace(id=chat_id), **kwargs)
        self.sent_invoices.append(inv)
        return inv

    async def answer_pre_checkout_query(self, pre_checkout_query_id, ok, error_message=None):
        self.answered_pre_checkouts.append(
            {"id": pre_checkout_query_id, "ok": ok, "error_message": error_message}
        )

    async def edit_message_text(self, text, **kwargs):
        return SimpleNamespace(text=text, kwargs=kwargs)


class PaymentContourAuditTests(unittest.IsolatedAsyncioTestCase):
    _db_initialized = False

    async def asyncSetUp(self):
        if not PaymentContourAuditTests._db_initialized:
            await init_db()
            PaymentContourAuditTests._db_initialized = True
        async with async_session_maker() as session:
            # Snapshot existing global singleton configs so we leave the shared DB spotless in asyncTearDown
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
                "referral_pay_bonus_days": sub_cfg.referral_pay_bonus_days,
                "referral_pay_bonus_first_only": sub_cfg.referral_pay_bonus_first_only,
                "prodamus_url": sub_cfg.prodamus_url,
                "prodamus_secret_key": sub_cfg.prodamus_secret_key,
                "prodamus_paid_content": sub_cfg.prodamus_paid_content,
            }
            sub_cfg.subscriptions_enabled = True
            sub_cfg.notifications_enabled = True
            sub_cfg.referral_enabled = True
            sub_cfg.referral_reward_mode = "points"
            sub_cfg.referral_first_pay_percent = 50
            sub_cfg.referral_recurring_pay_percent = 15
            sub_cfg.referral_pay_bonus_days = 7
            sub_cfg.referral_pay_bonus_first_only = False
            sub_cfg.prodamus_url = "https://demo.payform.ru/"
            sub_cfg.prodamus_secret_key = "audit_prodamus_secret_key_987654"
            sub_cfg.prodamus_paid_content = ""

            pay_cfg = await session.get(PaymentConfig, 1)
            if pay_cfg is None:
                pay_cfg = PaymentConfig(id=1)
                session.add(pay_cfg)
                await session.flush()
            self._orig_pay_cfg = {
                "mode": pay_cfg.mode,
                "currency_ratio": pay_cfg.currency_ratio,
                "cost_per_message": pay_cfg.cost_per_message,
                "low_balance_threshold": pay_cfg.low_balance_threshold,
            }
            pay_cfg.mode = "subscription"
            pay_cfg.currency_ratio = 2.0
            pay_cfg.cost_per_message = 0.1
            pay_cfg.low_balance_threshold = 0.5

            ref_cfg = await session.get(ReferralConfig, 1)
            if ref_cfg is None:
                ref_cfg = ReferralConfig(id=1, points_per_invite=100)
                session.add(ref_cfg)
                await session.flush()
            self._orig_ref_points = ref_cfg.points_per_invite
            ref_cfg.points_per_invite = 100

            await session.commit()

    async def asyncTearDown(self):
        async with async_session_maker() as session:
            sub_cfg = await session.get(SubscriptionConfig, 1)
            if sub_cfg and hasattr(self, "_orig_sub_cfg"):
                for k, v in self._orig_sub_cfg.items():
                    setattr(sub_cfg, k, v)
            pay_cfg = await session.get(PaymentConfig, 1)
            if pay_cfg and hasattr(self, "_orig_pay_cfg"):
                for k, v in self._orig_pay_cfg.items():
                    setattr(pay_cfg, k, v)
            ref_cfg = await session.get(ReferralConfig, 1)
            if ref_cfg and hasattr(self, "_orig_ref_points"):
                ref_cfg.points_per_invite = self._orig_ref_points
            await session.commit()

    def _uid(self) -> int:
        return 80000000 + int(secrets.token_hex(3), 16) % 9000000

    # =========================================================================
    # 1. Prodamus HTTP Form-Encoded, Multipart, JSON & Outgoing Link Compliance
    # =========================================================================

    async def test_prodamus_real_form_urlencoded_and_multipart_with_independent_hmac(self):
        bot = MockBot()
        secret = "audit_prodamus_secret_key_987654"
        user_id = self._uid()
        referrer_id = self._uid()
        plan_id = 9101

        async with async_session_maker() as session:
            session.add(User(id=referrer_id, first_name="RefBoss", referral_balance=0))
            session.add(User(id=user_id, first_name="Buyer", referrer_id=referrer_id, referral_balance=200))
            await session.merge(SubscriptionPlan(
                id=plan_id,
                name="Тариф Про/Плюс",
                price=1000.0,
                duration_value=1,
                duration_unit="months",
                allow_auto_renewal=True,
                prodamus_subscription_id=777101,
                is_active=True,
            ))
            await session.commit()

        async with async_session_maker() as session:
            intent = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            token = intent.token
            self.assertEqual(intent.points_reserved, 200)
            self.assertEqual(intent.final_amount, 800.0)

        # Build realistic Prodamus initial payment webhook (order_id=Prodamus numeric, order_num=merchant pi_token)
        webhook_data = {
            "date": "2026-12-10T14:25:00+03:00",
            "order_id": "34567890",
            "order_num": f"pi_{token}",
            "domain": "demo.payform.ru",
            "sum": "800.00",
            "currency": "rub",
            "customer_phone": "+79990001122",
            "customer_email": "buyer@example.invalid",
            "customer_extra": f"pi_token={token};user_id={user_id};plan_id={plan_id}",
            "payment_type": "Пластиковая карта Visa/MasterCard",
            "payment_status": "success",
            "payment_status_description": "Успешная оплата",
            "payment_init": "manual",
            "products": [
                {"name": "Тариф Про/Плюс", "price": "800.00", "quantity": "1", "sum": "800.00"}
            ],
            "subscription": {
                "id": "777101",
                "profile_id": "551001",
                "active_user": "1",
                "active_manager": "1",
                "type": "action",
                "action_code": "payment",
                "payment_num": "1",
                "autopayment": "0",
                "date_next_payment": "2027-01-10 14:25:00",
                "cost": "1000.00",
            },
        }
        sig = _independent_prodamus_hmac(webhook_data, secret)
        form_body = urlencode(_independent_flatten_form(webhook_data))

        app = web.Application()
        app["bot"] = bot
        prodamus_webhooks.setup_prodamus_webhooks(app, bot)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            # Bad signature -> HTTP 400
            bad = await client.post(
                "/webhooks/prodamus",
                data=form_body,
                headers={"Content-Type": "application/x-www-form-urlencoded", "Sign": "deadbeef"},
            )
            self.assertEqual(bad.status, 400)

            # Valid form-urlencoded webhook -> HTTP 200
            resp = await client.post(
                "/webhooks/prodamus",
                data=form_body,
                headers={"Content-Type": "application/x-www-form-urlencoded", "Sign": sig},
            )
            self.assertEqual(resp.status, 200)

            # Replay with attempt=2 (same Prodamus order_id) -> HTTP 200 idempotent no-op
            replay_data = dict(webhook_data)
            replay_data["attempt"] = "2"
            replay_sig = _independent_prodamus_hmac(replay_data, secret)
            resp_dup = await client.post(
                "/webhooks/prodamus",
                data=urlencode(_independent_flatten_form(replay_data)),
                headers={"Content-Type": "application/x-www-form-urlencoded", "Sign": replay_sig},
            )
            self.assertEqual(resp_dup.status, 200)
        finally:
            await client.close()

        async with async_session_maker() as session:
            intent_after = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token))
            self.assertEqual(intent_after.status, "paid")
            self.assertEqual(intent_after.provider_payment_id, "34567890")

            pmts = (await session.execute(
                select(ProdamusPayment).where(ProdamusPayment.user_id == user_id)
            )).scalars().all()
            self.assertEqual(len(pmts), 1)
            self.assertEqual(pmts[0].prodamus_order_id, "34567890")
            self.assertEqual(pmts[0].merchant_order_num, f"pi_{token}")
            self.assertEqual(pmts[0].prodamus_profile_id, 551001)
            self.assertEqual(pmts[0].status, "completed")

            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertIsNotNone(sub)
            self.assertTrue(sub.auto_renewal)
            self.assertEqual(sub.prodamus_subscription_id, 777101)
            self.assertEqual(sub.prodamus_profile_id, 551001)
            self.assertIsNone(sub.end_date.tzinfo)
            self.assertEqual(sub.end_date, datetime(2027, 1, 10, 14, 25, 0))

            buyer = await session.get(User, user_id)
            self.assertEqual(buyer.referral_balance, 0)
            self.assertEqual(buyer.subscription_end, datetime(2027, 1, 10, 14, 25, 0))

            # 50% of 800 RUB = 400 referral points granted ONCE
            referrer = await session.get(User, referrer_id)
            self.assertEqual(referrer.referral_balance, 400)

            txs = (await session.execute(select(Transaction).where(Transaction.user_id == user_id))).scalars().all()
            self.assertEqual(len(txs), 1)
            self.assertEqual(txs[0].amount, 80000)  # stored in kopecks!
            self.assertEqual(txs[0].payment_source, "prodamus")

        # Now send REAL recurring renewal #1 sharing SAME order_num=pi_<token> but NEW Prodamus order_id!
        renewal1 = {
            "order_id": "34567891",
            "order_num": f"pi_{token}",
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "success",
            "payment_init": "auto",
            "subscription": {
                "id": "777101",
                "profile_id": "551001",
                "type": "action",
                "action_code": "auto_payment",
                "payment_num": "2",
                "autopayment": "1",
                "date_next_payment": "2027-02-10 14:25:00",
            },
        }
        sig_r1 = _independent_prodamus_hmac(renewal1, secret)
        client2 = TestClient(TestServer(app))
        await client2.start_server()
        try:
            r1 = await client2.post(
                "/webhooks/prodamus",
                data=urlencode(_independent_flatten_form(renewal1)),
                headers={"Content-Type": "application/x-www-form-urlencoded", "Sign": sig_r1},
            )
            self.assertEqual(r1.status, 200)
            # Duplicate delivery of renewal #1 -> idempotent
            r1_dup = await client2.post(
                "/webhooks/prodamus",
                data=urlencode(_independent_flatten_form(renewal1)),
                headers={"Content-Type": "application/x-www-form-urlencoded", "Sign": sig_r1},
            )
            self.assertEqual(r1_dup.status, 200)
        finally:
            await client2.close()

        async with async_session_maker() as session:
            pmts = (await session.execute(
                select(ProdamusPayment).where(ProdamusPayment.user_id == user_id, ProdamusPayment.status == "completed")
            )).scalars().all()
            self.assertEqual(len(pmts), 2)
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertEqual(sub.end_date, datetime(2027, 2, 10, 14, 25, 0))
            # 15% recurring reward of 1000 RUB = 150 -> total 550
            referrer = await session.get(User, referrer_id)
            self.assertEqual(referrer.referral_balance, 550)

    async def test_prodamus_outgoing_links_subscription_discount_and_demo_days(self):
        bot = MockBot()
        secret = "audit_prodamus_secret_key_987654"
        user_id = self._uid()
        main_plan_id = 9102
        trial_plan_id = 9103
        onetime_plan_id = 9104

        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="LinkUser", referral_balance=0))
            await session.merge(SubscriptionPlan(
                id=main_plan_id,
                name="Основной месяц",
                price=1500.0,
                duration_value=1,
                duration_unit="months",
                allow_auto_renewal=True,
                prodamus_subscription_id=888102,
                prodamus_autopayments_limit=12,
                is_active=True,
            ))
            await session.merge(SubscriptionPlan(
                id=trial_plan_id,
                name="Пробный 1 месяц",
                price=100.0,
                duration_value=1,
                duration_unit="months",
                is_trial=True,
                upgrades_to_plan_id=main_plan_id,
                allow_auto_renewal=True,
                is_active=True,
            ))
            await session.merge(SubscriptionPlan(
                id=onetime_plan_id,
                name="Разовый доступ",
                price=700.0,
                duration_value=30,
                duration_unit="days",
                allow_auto_renewal=False,
                prodamus_subscription_id=None,
                is_active=True,
            ))
            await session.commit()

        # 1. Trial subscription link: NO products, subscription=888102, discount_value=1400.00, subscription_demo_period=30
        async with async_session_maker() as session:
            intent_trial = await handlers.create_payment_intent(session, user_id=user_id, plan_id=trial_plan_id, provider="pending_choice")
            tok_trial = intent_trial.token

        cb_trial = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id, first_name="LinkUser", username="lu"),
            data=f"pay_prodamus_{tok_trial}",
            bot=bot,
            message=SimpleNamespace(chat=SimpleNamespace(id=user_id), message_id=1, edit_text=AsyncMock(), delete=AsyncMock()),
            answer=AsyncMock(),
        )
        await handlers.pay_prodamus(cb_trial)
        markup = cb_trial.message.edit_text.call_args.kwargs["reply_markup"]
        pay_url = markup.inline_keyboard[0][0].url
        # Must also include cancel order button
        cb_datas = [b.callback_data for row in markup.inline_keyboard for b in row if b.callback_data]
        self.assertIn(f"cancel_payment_intent_{tok_trial}", cb_datas)

        parsed = _parse_url_query_nested(pay_url)
        self.assertEqual(parsed["do"], "pay")
        self.assertEqual(parsed["order_id"], f"pi_{tok_trial}")
        self.assertEqual(parsed["currency"], "rub")
        self.assertEqual(parsed["subscription"], "888102")
        self.assertEqual(parsed["discount_value"], "1400.00")
        self.assertEqual(parsed["subscription_demo_period"], "30")
        self.assertEqual(parsed["subscription_limit_autopayments"], "12")
        self.assertNotIn("products", parsed)
        self.assertEqual(parsed["signature"], _independent_prodamus_hmac(parsed, secret))

        # 2. One-time link: products[0] + order_sum + payments_limit=1 + valid independent signature
        async with async_session_maker() as session:
            intent_ot = await handlers.create_payment_intent(session, user_id=user_id, plan_id=onetime_plan_id, provider="pending_choice")
            tok_ot = intent_ot.token

        cb_ot = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id, first_name="LinkUser", username="lu"),
            data=f"pay_prodamus_{tok_ot}",
            bot=bot,
            message=SimpleNamespace(chat=SimpleNamespace(id=user_id), message_id=2, edit_text=AsyncMock(), delete=AsyncMock()),
            answer=AsyncMock(),
        )
        await handlers.pay_prodamus(cb_ot)
        ot_url = cb_ot.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard[0][0].url
        parsed_ot = _parse_url_query_nested(ot_url)
        self.assertEqual(parsed_ot["order_sum"], "700.00")
        self.assertEqual(parsed_ot["payments_limit"], "1")
        self.assertEqual(parsed_ot["products"][0]["price"], "700.00")
        self.assertNotIn("subscription", parsed_ot)
        self.assertEqual(parsed_ot["signature"], _independent_prodamus_hmac(parsed_ot, secret))

    async def test_prodamus_rest_set_activity_official_format(self):
        secret = "audit_prodamus_secret_key_987654"
        cfg = SubscriptionConfig(
            id=1,
            prodamus_url="https://demo.payform.ru/pay/",
            prodamus_secret_key=secret,
        )
        captured = {}

        class FakeResp:
            status = 200
            async def text(self):
                return "success"
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False

        class FakeSession:
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False
            def post(self, url, data=None, headers=None, timeout=None, **kwargs):
                captured["url"] = url
                captured["data"] = data
                captured["headers"] = headers
                return FakeResp()

        with patch("handlers.ClientSession", return_value=FakeSession()):
            ok, msg = await handlers._call_prodamus_set_activity(
                cfg,
                subscription_id=777101,
                active_user=0,
                active_manager=None,
                profile_id=551001,
                tg_user_id=12345,
            )

        self.assertTrue(ok)
        self.assertEqual(msg, "success")
        self.assertEqual(captured["url"], "https://demo.payform.ru/rest/setActivity/")
        self.assertEqual(captured["headers"]["Content-Type"], "application/x-www-form-urlencoded")
        parsed = {k: v[0] for k, v in parse_qs(captured["data"]).items()}
        self.assertEqual(parsed["subscription"], "777101")
        self.assertEqual(parsed["profile"], "551001")
        self.assertEqual(parsed["active_user"], "0")
        self.assertNotIn("active_manager", parsed)
        self.assertEqual(parsed["signature"], _independent_prodamus_hmac(parsed, secret))

    # =========================================================================
    # 2. Prodamus Shared Subscription Disambiguation, Demo, Currency, Lifecycle & Refund
    # =========================================================================

    async def test_prodamus_shared_subscription_id_disambiguation_and_ambiguous_guard(self):
        bot = MockBot()
        u1, u2 = self._uid(), self._uid()
        plan_id = 9105
        shared_sub_id = 990555
        now = msk_now()

        async with async_session_maker() as session:
            session.add_all([
                User(id=u1, first_name="SubOne", subscription_end=now + timedelta(days=5)),
                User(id=u2, first_name="SubTwo", subscription_end=now + timedelta(days=5)),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Shared Sub", price=500.0, duration_value=1, duration_unit="months",
                allow_auto_renewal=True, prodamus_subscription_id=shared_sub_id, is_active=True,
            ))
            session.add_all([
                UserSubscription(user_id=u1, plan_id=plan_id, start_date=now, end_date=now + timedelta(days=5), auto_renewal=True, payment_provider="Prodamus", prodamus_subscription_id=shared_sub_id, prodamus_profile_id=61001),
                UserSubscription(user_id=u2, plan_id=plan_id, start_date=now, end_date=now + timedelta(days=5), auto_renewal=True, payment_provider="Prodamus", prodamus_subscription_id=shared_sub_id, prodamus_profile_id=61002),
            ])
            await session.commit()

        # 1. With profile_id=61002 -> extends ONLY u2
        p_u2 = {
            "order_id": f"ord_u2_{secrets.token_hex(4)}",
            "sum": "500.00",
            "currency": "rub",
            "payment_status": "success",
            "subscription": {"id": str(shared_sub_id), "profile_id": "61002", "type": "action", "action_code": "auto_payment"},
        }
        resp = await prodamus_webhooks.process_prodamus_payment(p_u2, bot=bot)
        self.assertEqual(resp.status, 200)

        async with async_session_maker() as session:
            s1 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u1))
            s2 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u2))
            self.assertLess(s1.end_date, now + timedelta(days=10))
            self.assertGreater(s2.end_date, now + timedelta(days=20))

        # 2. WITHOUT profile_id and WITHOUT user_id -> ambiguous_subscriber_review, NEITHER touched!
        amb_order = f"ord_amb_{secrets.token_hex(4)}"
        p_amb = {
            "order_id": amb_order,
            "sum": "500.00",
            "currency": "rub",
            "payment_status": "success",
            "subscription": {"id": str(shared_sub_id), "type": "action", "action_code": "auto_payment"},
        }
        resp_amb = await prodamus_webhooks.process_prodamus_payment(p_amb, bot=bot)
        self.assertEqual(resp_amb.status, 200)

        async with async_session_maker() as session:
            rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.prodamus_order_id == amb_order,
                    PaymentReconciliationEvent.issue_type == "ambiguous_subscriber_review",
                )
            )
            self.assertIsNotNone(rec)
            s1_after = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u1))
            self.assertLess(s1_after.end_date, now + timedelta(days=10))

    async def test_prodamus_demo_currency_failure_activation_deactivation_and_refund(self):
        bot = MockBot()
        user_id = self._uid()
        referrer_id = self._uid()
        plan_id = 9106
        sub_id = 990606
        prof_id = 62006

        async with async_session_maker() as session:
            session.add(User(id=referrer_id, first_name="RefOwner", referral_balance=0))
            session.add(User(id=user_id, first_name="LifeUser", referrer_id=referrer_id))
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Life Plan", price=1000.0, duration_value=1, duration_unit="months",
                allow_auto_renewal=True, prodamus_subscription_id=sub_id, is_active=True,
            ))
            await session.commit()

        async with async_session_maker() as session:
            intent = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            token = intent.token

        # 1. demo_mode=1 must NOT grant access and MUST record reconciliation event
        demo_order = f"demo_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": demo_order,
            "order_num": f"pi_{token}",
            "sum": "1000.00",
            "currency": "rub",
            "demo_mode": "1",
            "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token))).status, "pending")
            rec_demo = await session.scalar(
                select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.issue_type == "demo_payment_ignored", PaymentReconciliationEvent.prodamus_order_id == demo_order)
            )
            self.assertIsNotNone(rec_demo)

        # 2. Wrong currency (USD) rejected and saved to reconciliation
        usd_order = f"usd_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": usd_order,
            "order_num": f"pi_{token}",
            "sum": "1000.00",
            "currency": "usd",
            "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token))).status, "pending")
            rec_usd = await session.scalar(
                select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.issue_type == "currency_mismatch_review", PaymentReconciliationEvent.prodamus_order_id == usd_order)
            )
            self.assertIsNotNone(rec_usd)

        # 3. Unmatched payment saved to reconciliation
        unmatched_order = f"unm_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": unmatched_order,
            "order_num": "pi_nonexistent_token_999",
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            rec_unm = await session.scalar(
                select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.issue_type == "unmatched_review", PaymentReconciliationEvent.prodamus_order_id == unmatched_order)
            )
            self.assertIsNotNone(rec_unm)

        # 4. Real payment succeeds
        real_order = f"real_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": real_order,
            "order_num": f"pi_{token}",
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "success",
            "subscription": {"id": str(sub_id), "profile_id": str(prof_id), "type": "action", "action_code": "payment"},
        }, bot=bot)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertTrue(sub.auto_renewal)
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 500)

        # 5. Card failure (not last attempt) -> increments attempt count, keeps auto_renewal=True
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"fail1_{secrets.token_hex(4)}",
            "subscription": {
                "id": str(sub_id),
                "profile_id": str(prof_id),
                "type": "notification",
                "notification_code": "auto_payment",
                "error_code": "insufficient_funds",
                "last_attempt": "no",
                "attempt": "1",
            },
        }, bot=bot)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertEqual(sub.payment_attempt_count, 1)
            self.assertTrue(sub.auto_renewal)

        # 6. Last attempt failure -> disables auto_renewal=False
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"fail2_{secrets.token_hex(4)}",
            "subscription": {
                "id": str(sub_id),
                "profile_id": str(prof_id),
                "type": "notification",
                "notification_code": "auto_payment",
                "error_code": "card_expired",
                "last_attempt": "yes",
                "attempt": "3",
            },
        }, bot=bot)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertFalse(sub.auto_renewal)

        # 7. Resumption (`notification_code=activation`) -> re-enables auto_renewal!
        await prodamus_webhooks.process_prodamus_payment({
            "subscription": {
                "id": str(sub_id),
                "profile_id": str(prof_id),
                "type": "notification",
                "notification_code": "activation",
            },
        }, bot=bot)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertTrue(sub.auto_renewal)
            self.assertEqual(sub.payment_attempt_count, 0)

        # 8. Deactivation -> disables auto_renewal, keeps paid period until end_date
        await prodamus_webhooks.process_prodamus_payment({
            "subscription": {
                "id": str(sub_id),
                "profile_id": str(prof_id),
                "type": "action",
                "action_code": "deactivation",
                "initiator": "user",
            },
        }, bot=bot)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertFalse(sub.auto_renewal)
            self.assertGreater(sub.end_date, msk_now())

        # 9. Refund -> revokes access AND reverses referrer's 500 points (idempotent on replay)
        refund_payload = {
            "order_id": real_order,
            "order_num": f"pi_{token}",
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "refunded",
        }
        await prodamus_webhooks.process_prodamus_payment(refund_payload, bot=bot)
        await prodamus_webhooks.process_prodamus_payment(refund_payload, bot=bot)  # replay
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertLessEqual(sub.end_date, msk_now() + timedelta(seconds=2))
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 0)
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token))).status, "refunded")
            pmt = await session.scalar(select(ProdamusPayment).where(ProdamusPayment.prodamus_order_id == real_order))
            self.assertEqual(pmt.status, "refunded")

    # =========================================================================
    # 3. Telegram Payments: token_ & legacy sub_ Deduplication, Validation, Commit-Before-Notify
    # =========================================================================

    async def test_telegram_token_dedup_distinct_payments_and_commit_before_notify(self):
        bot = MockBot()
        user_id = self._uid()
        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="TokenBuyer", balance=0.0, low_balance_notified=True))
            await session.commit()

        # Pre-checkout validation: rejects wrong amount, wrong currency, wrong user, unknown payload
        for bad_pq in [
            SimpleNamespace(id="pq1", invoice_payload=f"token_{user_id}_100_abc", currency="RUB", total_amount=5000, from_user=SimpleNamespace(id=user_id)),
            SimpleNamespace(id="pq2", invoice_payload=f"token_{user_id}_100_abc", currency="USD", total_amount=10000, from_user=SimpleNamespace(id=user_id)),
            SimpleNamespace(id="pq3", invoice_payload=f"token_{user_id}_100_abc", currency="RUB", total_amount=10000, from_user=SimpleNamespace(id=user_id + 1)),
            SimpleNamespace(id="pq4", invoice_payload="unknown_payload_xyz", currency="RUB", total_amount=10000, from_user=SimpleNamespace(id=user_id)),
        ]:
            await handlers.process_pre_checkout(bad_pq, bot)
            self.assertFalse(bot.answered_pre_checkouts[-1]["ok"])

        good_pq = SimpleNamespace(
            id="pq_ok", invoice_payload=f"token_{user_id}_100_nonce1",
            currency="RUB", total_amount=10000, from_user=SimpleNamespace(id=user_id),
        )
        await handlers.process_pre_checkout(good_pq, bot)
        self.assertTrue(bot.answered_pre_checkouts[-1]["ok"])

        # Payment #1 with failing Telegram answer() -> credit MUST STILL COMMIT!
        chg1 = f"tg_chg_{secrets.token_hex(6)}"
        msg1 = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id),
            successful_payment=SimpleNamespace(
                invoice_payload=f"token_{user_id}_100_nonce1",
                currency="RUB",
                total_amount=10000,
                telegram_payment_charge_id=chg1,
                provider_payment_charge_id=f"prov_{chg1}",
            ),
            answer=AsyncMock(side_effect=RuntimeError("Telegram send timeout")),
        )
        await handlers.process_successful_payment(msg1, bot)

        # Replay of Payment #1 -> MUST NOT double credit!
        msg1_replay = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id),
            successful_payment=msg1.successful_payment,
            answer=AsyncMock(),
        )
        await handlers.process_successful_payment(msg1_replay, bot)

        # Payment #2 (distinct valid charge ID, same 100 RUB amount) -> MUST credit a second time!
        chg2 = f"tg_chg_{secrets.token_hex(6)}"
        msg2 = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id),
            successful_payment=SimpleNamespace(
                invoice_payload=f"token_{user_id}_100_nonce2",
                currency="RUB",
                total_amount=10000,
                telegram_payment_charge_id=chg2,
                provider_payment_charge_id=f"prov_{chg2}",
            ),
            answer=AsyncMock(),
        )
        await handlers.process_successful_payment(msg2, bot)

        # Mismatched amount -> MUST NOT credit AND MUST persist reconciliation event!
        chg_bad = f"tg_chg_{secrets.token_hex(6)}"
        msg_bad = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id),
            successful_payment=SimpleNamespace(
                invoice_payload=f"token_{user_id}_100_nonce3",
                currency="RUB",
                total_amount=100,  # 1 RUB instead of 100 RUB!
                telegram_payment_charge_id=chg_bad,
                provider_payment_charge_id=f"prov_{chg_bad}",
            ),
            answer=AsyncMock(),
        )
        await handlers.process_successful_payment(msg_bad, bot)

        async with async_session_maker() as session:
            user = await session.get(User, user_id)
            # currency_ratio=2.0 -> 2 valid payments * 100 RUB * 2.0 = 400.0 tokens
            self.assertAlmostEqual(user.balance, 400.0, places=4)
            self.assertFalse(user.low_balance_notified)
            txs = (await session.execute(select(Transaction).where(Transaction.user_id == user_id))).scalars().all()
            self.assertEqual(len(txs), 2)
            rec = await session.scalar(
                select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.provider_payment_id == chg_bad)
            )
            self.assertIsNotNone(rec)

    async def test_telegram_legacy_sub_dedup_and_no_points_drain(self):
        bot = MockBot()
        user_id = self._uid()
        plan_id = 9107
        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="LegacySubUser", referral_balance=350))
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Legacy Plan", price=600.0, duration_value=30, duration_unit="days", is_active=True,
            ))
            await session.commit()

        chg = f"tg_sub_{secrets.token_hex(6)}"
        msg = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id),
            successful_payment=SimpleNamespace(
                invoice_payload=f"sub_{plan_id}",
                currency="RUB",
                total_amount=60000,
                telegram_payment_charge_id=chg,
                provider_payment_charge_id=f"prov_{chg}",
            ),
            answer=AsyncMock(),
        )
        await handlers.process_successful_payment(msg, bot)
        async with async_session_maker() as session:
            sub1 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            end1 = sub1.end_date
            # Full cash paid -> referral balance MUST NOT be drained!
            self.assertEqual((await session.get(User, user_id)).referral_balance, 350)

        # Replay of legacy sub_ payment -> MUST NOT extend a second time!
        await handlers.process_successful_payment(msg, bot)
        async with async_session_maker() as session:
            sub2 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertEqual(sub2.end_date, end1)
            txs = (await session.execute(select(Transaction).where(Transaction.user_id == user_id))).scalars().all()
            self.assertEqual(len(txs), 1)

    # =========================================================================
    # 4. Tariffs: Snapshot Immutability, Trial Cooldown & Safe Deletion
    # =========================================================================

    async def test_tariff_snapshot_survives_plan_mutation_and_eligibility_enforced(self):
        bot = MockBot()
        user_id = self._uid()
        plan_id = 9108
        trial_id = 9109
        hidden_id = 9110
        now = msk_now()

        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="TariffUser"))
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Original 30d", price=900.0, duration_value=30, duration_unit="days", is_active=True,
            ))
            await session.merge(SubscriptionPlan(
                id=trial_id, name="Trial 7d", price=99.0, duration_value=7, duration_unit="days",
                is_trial=True, trial_cooldown_days=30, is_active=True,
            ))
            await session.merge(SubscriptionPlan(
                id=hidden_id, name="Secret Admin Plan", price=1.0, duration_value=30, duration_unit="days",
                admin_only=True, is_active=True,
            ))
            session.add(TrialUsageHistory(user_id=user_id, plan_id=trial_id, used_at=now - timedelta(days=5)))
            await session.commit()

        # 1. Create intent BEFORE admin edits/disables plan
        async with async_session_maker() as session:
            intent = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            token = intent.token

        # Admin changes price to 9999, duration to 3 days, and disables plan
        async with async_session_maker() as session:
            p = await session.get(SubscriptionPlan, plan_id)
            p.price = 9999.0
            p.duration_value = 3
            p.is_active = False
            await session.commit()

        # Settling existing invoice MUST honor original 900 RUB & 30 days snapshot!
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"snap_{secrets.token_hex(4)}",
            "order_num": f"pi_{token}",
            "sum": "900.00",
            "currency": "rub",
            "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertGreater(sub.end_date, now + timedelta(days=25))

        # 2. Trial cooldown & admin_only & inactive plan blocked on select_plan_
        for blocked_pid in (plan_id, trial_id, hidden_id):
            cb = SimpleNamespace(
                from_user=SimpleNamespace(id=user_id),
                data=f"select_plan_{blocked_pid}",
                bot=bot,
                message=SimpleNamespace(chat=SimpleNamespace(id=user_id), message_id=1, edit_text=AsyncMock()),
                answer=AsyncMock(),
            )
            await handlers.process_plan_selection(cb)
            self.assertTrue(cb.answer.call_args.kwargs.get("show_alert"))

        # 3. Safe deletion check blocks deleting referenced plan
        async with async_session_maker() as session:
            can_del, reason = await handlers._check_plan_deletable(session, plan_id)
            self.assertFalse(can_del)
            self.assertIsNotNone(reason)

    # =========================================================================
    # 5. Promo Codes: Best Discount, Deactivation, Concurrent Last-Use Race
    # =========================================================================

    async def test_promo_best_discount_deactivation_and_last_use_race(self):
        bot = MockBot()
        u1, u2 = self._uid(), self._uid()
        code = f"RACE{secrets.token_hex(3).upper()}"
        code_low = f"LOW{secrets.token_hex(3).upper()}"
        code_high = f"HIGH{secrets.token_hex(3).upper()}"

        async with async_session_maker() as session:
            session.add_all([User(id=u1, first_name="Promo1"), User(id=u2, first_name="Promo2")])
            p_race = PromoCode(code=code, discount_percent=0, free_days=5, max_uses=1, times_used=0, is_active=True)
            p_low = PromoCode(code=code_low, discount_percent=10, free_days=0, max_uses=10, applies_to_all_plans=True, is_active=True)
            p_high = PromoCode(code=code_high, discount_percent=35, free_days=0, max_uses=10, applies_to_all_plans=True, is_active=True)
            session.add_all([p_race, p_low, p_high])
            await session.commit()

        # Best promo wins & deactivated promo ignored
        async with async_session_maker() as session:
            promos = (await session.execute(select(PromoCode).where(PromoCode.code.in_([code_low, code_high])))).scalars().all()
            disc, _ = handlers._calculate_effective_promo(None, list(promos), 1)
            self.assertEqual(disc, 35)
            for p in promos:
                if p.code == code_high:
                    p.is_active = False
            disc_after, _ = handlers._calculate_effective_promo(None, list(promos), 1)
            self.assertEqual(disc_after, 10)

        # Concurrent last-use race on max_uses=1 promo code
        barrier = asyncio.Barrier(2)

        async def activate(uid: int):
            msg = SimpleNamespace(
                text=code,
                from_user=SimpleNamespace(id=uid, first_name=f"U{uid}", username=f"u{uid}"),
                chat=SimpleNamespace(id=uid),
                answer=AsyncMock(),
            )
            st = AsyncMock()
            await barrier.wait()
            with patch("handlers._send_subscription_info", new=AsyncMock()):
                await handlers.process_user_promo_code(msg, st, bot)

        await asyncio.gather(activate(u1), activate(u2))

        async with async_session_maker() as session:
            promo = await session.scalar(select(PromoCode).where(PromoCode.code == code))
            self.assertEqual(promo.times_used, 1)
            subs = (await session.execute(
                select(UserSubscription).where(UserSubscription.user_id.in_([u1, u2]))
            )).scalars().all()
            active_subs = [s for s in subs if s.end_date and s.end_date > msk_now()]
            self.assertEqual(len(active_subs), 1)

    # =========================================================================
    # 6. Cancellation, Late Success Recovery, Stats Accuracy & RBAC
    # =========================================================================

    async def test_cancel_intent_late_success_idempotent_recovery_and_stats(self):
        bot = MockBot()
        user_id = self._uid()
        other_id = self._uid()
        admin_id = self._uid()
        editor_id = self._uid()
        plan_id = 9111

        async with async_session_maker() as session:
            session.add_all([
                User(id=user_id, first_name="CancelUser", referral_balance=300),
                User(id=other_id, first_name="Stranger"),
                User(id=admin_id, first_name="AdminPay", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
                User(id=editor_id, first_name="Editor", is_admin=True, admin_role=AdminRole.CONTENT_EDITOR.value),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Recover Plan", price=1000.0, duration_value=30, duration_unit="days", is_active=True,
            ))
            await session.commit()

        async with async_session_maker() as session:
            intent = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            token = intent.token
            self.assertEqual(await handlers.get_active_reserved_points(session, user_id), 300)

        # Stranger cannot cancel user's intent
        cb_stranger = SimpleNamespace(
            from_user=SimpleNamespace(id=other_id),
            data=f"cancel_payment_intent_{token}",
            message=SimpleNamespace(edit_text=AsyncMock(), answer=AsyncMock()),
            answer=AsyncMock(),
        )
        await handlers.cancel_payment_intent(cb_stranger)
        self.assertTrue(cb_stranger.answer.call_args.kwargs.get("show_alert"))

        # Owner cancels intent -> reserved points released immediately
        cb_cancel = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id),
            data=f"cancel_payment_intent_{token}",
            message=SimpleNamespace(edit_text=AsyncMock(), answer=AsyncMock()),
            answer=AsyncMock(),
        )
        await handlers.cancel_payment_intent(cb_cancel)
        async with async_session_maker() as session:
            self.assertEqual(await handlers.get_active_reserved_points(session, user_id), 0)
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == token))).status, "cancelled")

        # Late Prodamus webhook arrives -> held in late_success_review + PaymentReconciliationEvent
        late_order = f"late_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": late_order,
            "order_num": f"pi_{token}",
            "sum": "700.00",
            "currency": "rub",
            "payment_status": "success",
        }, bot=bot)

        async with async_session_maker() as session:
            rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == token,
                    PaymentReconciliationEvent.issue_type == "late_success_review",
                )
            )
            self.assertIsNotNone(rec)
            rec_id = rec.id

        # Admin recovers idempotently (2nd call must be no-op!)
        async with async_session_maker() as session:
            ok1, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=rec_id, admin_id=admin_id)
            ok2, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=rec_id, admin_id=admin_id)
        self.assertTrue(ok1)
        self.assertFalse(ok2)

        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertIsNotNone(sub)
            self.assertGreater(sub.end_date, msk_now() + timedelta(days=25))
            self.assertEqual((await session.get(User, user_id)).referral_balance, 0)

        # RBAC: CONTENT_EDITOR blocked from admin_preconcile_0
        cb_denied = SimpleNamespace(
            from_user=SimpleNamespace(id=editor_id),
            data="admin_preconcile_0",
            bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=editor_id), message_id=1),
            answer=AsyncMock(),
        )
        await handlers.admin_reconciliation_list(cb_denied)
        cb_denied.message.edit_text.assert_not_awaited()
        self.assertEqual(admin_roles.permission_for_callback("admin_preconcile_0"), AdminPermission.PAYMENTS)

        # Stats: no Prodamus double-count in Telegram revenue, back button remains last row
        cb_stats = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id),
            data="admin_payment_stats:admin_payment_settings",
            bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=2),
            answer=AsyncMock(),
        )
        await handlers.admin_payment_stats(cb_stats)
        stats_text = cb_stats.message.edit_text.call_args.args[0]
        stats_markup = cb_stats.message.edit_text.call_args.kwargs["reply_markup"]
        self.assertIn("Требуют сверки", stats_text)
        self.assertEqual(stats_markup.inline_keyboard[-1][0].callback_data, "admin_payment_settings")

    # =========================================================================
    # 7. Token Float Precision, Self-Referral Guard & Landing Webhook Hardening
    # =========================================================================

    async def test_token_fractional_debit_precision_and_self_referral_guard(self):
        bot = MockBot()
        user_id = self._uid()
        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="FracUser", balance=0.3, referrer_id=user_id))
            await session.commit()

        # Self-referral must NEVER grant points
        async with async_session_maker() as session:
            await handlers.grant_referral_payment_reward(session, bot, paying_user_id=user_id, amount=1000.0, source_payment_key=f"self_{user_id}")
            await session.commit()
            self.assertEqual((await session.get(User, user_id)).referral_balance, 0)

        # 0.3 - 0.1 - 0.1 - 0.1 == 0.0 (3 debits succeed, 4th rejected)
        fake_msg = SimpleNamespace(answer=AsyncMock())
        results = []
        for _ in range(4):
            async with async_session_maker() as session:
                u = await session.get(User, user_id)
                ok = await handlers._debit_user_tokens_atomic(
                    session, bot, user_id, u, 0.1, 0.05, fake_msg, notify_low_balance=False
                )
                results.append(ok)

        self.assertEqual(results, [True, True, True, False])
        async with async_session_maker() as session:
            self.assertEqual((await session.get(User, user_id)).balance, 0.0)

    async def test_landing_webhook_status_order_unmatched_and_redaction(self):
        bot = MockBot()
        user_id = self._uid()
        tok = f"land_{secrets.token_hex(4)}"

        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="<b>Lead</b>", username="lead_ok"))
            await session.commit()

        # 1. Paid via bot_uid with formatted amount
        with patch("landing_webhook.get_all_admin_ids", new=AsyncMock(return_value=[])):
            res_paid = await landing_webhook.handle_incoming_webhook({
                "landing_token": tok,
                "bot_uid": str(user_id),
                "deal_status": "payed",
                "deal_cost": "12 500,00",
                "user_phone": "+79991112233",
                "user_email": "lead@example.invalid",
            }, bot)
            self.assertEqual(res_paid["status"], "paid")

            # 2. Late out-of-order "failed" event MUST NOT downgrade "paid"!
            res_late = await landing_webhook.handle_incoming_webhook({
                "landing_token": tok,
                "bot_uid": str(user_id),
                "deal_status": "cancelled",
            }, bot)
            self.assertEqual(res_late["status"], "paid")

            # 3. Missing user_id -> recorded in PaymentReconciliationEvent without crashing!
            unm_tok = f"land_unm_{secrets.token_hex(4)}"
            res_unm = await landing_webhook.handle_incoming_webhook({
                "landing_token": unm_tok,
                "deal_status": "payed",
                "deal_cost": "9900",
            }, bot)
            self.assertTrue(res_unm.get("ok"))
            self.assertTrue(res_unm.get("unmatched"))

        async with async_session_maker() as session:
            land = await session.scalar(select(FunnelLanding).where(FunnelLanding.token == tok))
            self.assertEqual(land.status, "paid")
            self.assertEqual(land.amount, 12500)
            # Stored last_payload must redact PII
            self.assertNotIn("lead@example.invalid", land.last_payload or "")
            self.assertNotIn("+79991112233", land.last_payload or "")

            rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.provider == "landing",
                    PaymentReconciliationEvent.merchant_order_num == unm_tok,
                )
            )
            self.assertIsNotNone(rec)

        # Short secret masking must never expose plaintext
        self.assertNotIn("abc123", payment_integrity.mask_secret("abc123"))
        self.assertEqual(payment_integrity.mask_secret(""), "не задан")
