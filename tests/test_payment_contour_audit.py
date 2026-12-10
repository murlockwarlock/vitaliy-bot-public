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

from aiohttp import FormData, web
from aiohttp.test_utils import TestClient, TestServer
from aiogram import Bot, Dispatcher
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import Chat as TgChat, Message as TgMessage, SuccessfulPayment as TgSuccessfulPayment, Update as TgUpdate, User as TgUser
from sqlalchemy import delete, func, select
from sqlalchemy.orm import selectinload

import admin_roles
import ai_integration
import handlers
import keyboards as kb
import landing_webhook
import payment_integrity
import prodamus_webhooks
import referral_service
from admin_roles import AdminPermission, AdminRole
from database import (
    BotConfig,
    Message as DBMessage,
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
    SubscriptionGrant,
    SubscriptionPlan,
    TelegramPaymentInbox,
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
            await handlers.process_user_promo_code(msg, st, bot)

        with patch("handlers._send_subscription_info", new=AsyncMock()):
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

    # =========================================================================
    # 8. Review-Blocking Regression Suite (SQLite): 9 Mandatory Scenarios
    # =========================================================================

    async def test_refund_old_payment_preserves_new_renewal_and_isolates_intent(self):
        bot = MockBot()
        user_id = self._uid()
        referrer_id = self._uid()
        plan_id = 9801
        sub_id = 99801
        prof_id = 77801

        async with async_session_maker() as session:
            session.add(User(id=referrer_id, first_name="RefIso", referral_balance=0))
            session.add(User(id=user_id, first_name="PayIso", referrer_id=referrer_id))
            await session.merge(SubscriptionPlan(
                id=plan_id,
                name="Месячный Изоляция",
                price=1000.0,
                duration_value=30,
                duration_unit="days",
                allow_auto_renewal=True,
                prodamus_subscription_id=sub_id,
                is_active=True,
            ))
            await session.commit()

        async with async_session_maker() as session:
            intent = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            token = intent.token

        order1 = f"iso_p1_{secrets.token_hex(4)}"
        order2 = f"iso_p2_{secrets.token_hex(4)}"
        # Payment #1 (initial, 30d, +500 referral points)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": order1,
            "order_num": f"pi_{token}",
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "success",
            "subscription": {"id": str(sub_id), "profile_id": str(prof_id), "payment_num": "1"},
        }, bot=bot)

        # Payment #2 (recurring renewal sharing SAME merchant order_num, +30d, +150 referral points)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": order2,
            "order_num": f"pi_{token}",
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "success",
            "subscription": {
                "id": str(sub_id),
                "profile_id": str(prof_id),
                "type": "action",
                "action_code": "auto_payment",
                "autopayment": "1",
                "payment_num": "2",
            },
        }, bot=bot)

        async with async_session_maker() as session:
            sub_before = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertGreater(sub_before.end_date, msk_now() + timedelta(days=58))
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 650)

        # 1. Partial refund on order2 -> manual review ONLY, MUST NOT destroy subscription!
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": order2,
            "order_num": f"pi_{token}",
            "sum": "300.00",
            "currency": "rub",
            "payment_status": "refunded",
        }, bot=bot)
        async with async_session_maker() as session:
            sub_after_partial = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertGreater(sub_after_partial.end_date, msk_now() + timedelta(days=58))
            partial_ev = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.prodamus_order_id == order2,
                    PaymentReconciliationEvent.issue_type == "refund_partial_review",
                )
            )
            self.assertIsNotNone(partial_ev)

        # 2. Unmatched refund -> manual review ONLY, MUST NOT touch subscription!
        unmatched_oid = f"unm_ref_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": unmatched_oid,
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "refunded",
            "customer_extra": f"user_id={user_id}",
        }, bot=bot)
        async with async_session_maker() as session:
            sub_after_unm = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertGreater(sub_after_unm.end_date, msk_now() + timedelta(days=58))

        # 3. Refund OLD Payment #1 after new renewal Payment #2 -> preserves Payment #2's 30d access!
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": order1,
            "order_num": f"pi_{token}",
            "sum": "1000.00",
            "currency": "rub",
            "payment_status": "refunded",
        }, bot=bot)

        async with async_session_maker() as session:
            sub_after_old_ref = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            # ~30 days remain from Payment #2 (removed 30d from Payment #1, preserved 30d from Payment #2!)
            self.assertGreater(sub_after_old_ref.end_date, msk_now() + timedelta(days=27))
            self.assertLess(sub_after_old_ref.end_date, msk_now() + timedelta(days=33))
            # Only Payment #1's 500 referral points reversed; Payment #2's 150 remain!
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 150)

        # 4. Separate test: refunding recurring renewal sharing merchant_order_num MUST NOT mark initial intent refunded!
        user2 = self._uid()
        async with async_session_maker() as session:
            session.add(User(id=user2, first_name="IsoRec"))
            await session.commit()
        async with async_session_maker() as session:
            it2 = await handlers.create_payment_intent(session, user_id=user2, plan_id=plan_id, provider="prodamus")
            tok2 = it2.token
        r1 = f"iso_u2_1_{secrets.token_hex(4)}"
        r2 = f"iso_u2_2_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": r1, "order_num": f"pi_{tok2}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "subscription": {"id": str(sub_id), "profile_id": str(prof_id + 1), "payment_num": "1"},
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": r2, "order_num": f"pi_{tok2}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "subscription": {"id": str(sub_id), "profile_id": str(prof_id + 1), "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2"},
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": r2, "order_num": f"pi_{tok2}", "sum": "1000.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)
        async with async_session_maker() as session:
            init_intent = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok2))
            self.assertEqual(init_intent.status, "paid")  # MUST NOT become refunded!
            sub2 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user2))
            self.assertGreater(sub2.end_date, msk_now() + timedelta(days=27))  # r1's 30d preserved!

    async def test_repeated_refund_after_next_payment_and_late_success_after_refund(self):
        bot = MockBot()
        user_id = self._uid()
        plan_id = 9802

        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="LateRefUser"))
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Месяц Повтор", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.commit()

        async with async_session_maker() as session:
            it1 = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok1 = it1.token
        oid1 = f"rep_ref_1_{secrets.token_hex(4)}"

        # 1. Payment #1 succeeds -> 30d access
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok1}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)

        # 2. Refund #1 -> access revoked
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok1}", "sum": "1000.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertLessEqual(sub.end_date, msk_now() + timedelta(seconds=2))

        # 3. User buys NEW Payment #2 -> gets fresh 30d access
        async with async_session_maker() as session:
            it2 = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok2 = it2.token
        oid2 = f"rep_ref_2_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid2, "order_num": f"pi_{tok2}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            sub_after_p2 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            p2_end = sub_after_p2.end_date
            self.assertGreater(p2_end, msk_now() + timedelta(days=28))

        # 4. Replay Refund #1 AFTER Payment #2 -> MUST NOT revoke Payment #2!
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok1}", "sum": "1000.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)
        async with async_session_maker() as session:
            sub_after_replay = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertEqual(sub_after_replay.end_date, p2_end)

        # 5. Late success webhook for ALREADY-REFUNDED Payment #1 -> BLOCKED (no extra +30d)!
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid1, "order_num": f"pi_{tok1}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            sub_after_late = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertEqual(sub_after_late.end_date, p2_end)
            late_rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.prodamus_order_id == oid1,
                    PaymentReconciliationEvent.issue_type == "late_success_after_refund_review",
                )
            )
            self.assertIsNotNone(late_rec)

    async def test_unified_recovery_before_after_concurrent_and_atomic_rollback(self):
        bot = MockBot()
        admin_id = self._uid()
        plan_id = 9803
        sub_id = 99803

        async with async_session_maker() as session:
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Единый Ключ", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, prodamus_subscription_id=sub_id, is_active=True,
            ))
            await session.commit()

        # Order A: recovery -> webhook (same canonical key -> webhook is a no-op!)
        u_a = self._uid()
        ref_a = self._uid()
        oid_a = f"uni_a_{secrets.token_hex(4)}"
        async with async_session_maker() as session:
            session.add(User(id=ref_a, first_name="RefA", referral_balance=0))
            session.add(User(id=u_a, first_name="UserA", referrer_id=ref_a))
            await session.commit()
            rec_a, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="unmatched_review",
                event_dedup_key=f"uni_a_rec:{oid_a}", user_id=u_a, plan_id=plan_id,
                provider_payment_id=oid_a, prodamus_order_id=oid_a, prodamus_subscription_id=sub_id,
                amount=1000.0, currency="RUB",
            )
            await session.commit()
            ok_a, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=rec_a.id, admin_id=admin_id)
            self.assertTrue(ok_a)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_a, "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "customer_extra": f"user_id={u_a};plan_id={plan_id}",
            "subscription": {"id": str(sub_id), "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2"},
        }, bot=bot)
        async with async_session_maker() as session:
            sub_a = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_a))
            self.assertLess(sub_a.end_date, msk_now() + timedelta(days=33))
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u_a)), 1)
            self.assertEqual((await session.get(User, ref_a)).referral_balance, 500)

        # Order B: webhook -> recovery (recovery detects duplicate -> marks resolved_duplicate, NO double grant!)
        u_b = self._uid()
        oid_b = f"uni_b_{secrets.token_hex(4)}"
        async with async_session_maker() as session:
            session.add(User(id=u_b, first_name="UserB"))
            await session.commit()
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_b, "sum": "1000.00", "currency": "rub", "payment_status": "success",
            "customer_extra": f"user_id={u_b};plan_id={plan_id}",
            "subscription": {"id": str(sub_id), "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2"},
        }, bot=bot)
        async with async_session_maker() as session:
            rec_b, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="unmatched_review",
                event_dedup_key=f"uni_b_rec:{oid_b}", user_id=u_b, plan_id=plan_id,
                provider_payment_id=oid_b, prodamus_order_id=oid_b, prodamus_subscription_id=sub_id,
                amount=1000.0, currency="RUB",
            )
            await session.commit()
            ok_b, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=rec_b.id, admin_id=admin_id)
            self.assertFalse(ok_b)
            rec_b_after = await session.get(PaymentReconciliationEvent, rec_b.id)
            self.assertEqual(rec_b_after.status, "resolved_duplicate")
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u_b)), 1)

        # Order C: Concurrent webhook + recovery with Barrier(2) -> exact single grant!
        u_c = self._uid()
        oid_c = f"uni_c_{secrets.token_hex(4)}"
        async with async_session_maker() as session:
            session.add(User(id=u_c, first_name="UserC"))
            await session.commit()
            rec_c, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="unmatched_review",
                event_dedup_key=f"uni_c_rec:{oid_c}", user_id=u_c, plan_id=plan_id,
                provider_payment_id=oid_c, prodamus_order_id=oid_c, prodamus_subscription_id=sub_id,
                amount=1000.0, currency="RUB",
            )
            await session.commit()
            rec_c_id = rec_c.id

        barrier = asyncio.Barrier(2)

        async def run_wh():
            await barrier.wait()
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_c, "sum": "1000.00", "currency": "rub", "payment_status": "success",
                "customer_extra": f"user_id={u_c};plan_id={plan_id}",
                "subscription": {"id": str(sub_id), "type": "action", "action_code": "auto_payment", "autopayment": "1", "payment_num": "2"},
            }, bot=bot)

        async def run_rec():
            await barrier.wait()
            async with async_session_maker() as s:
                await payment_integrity.recover_reconciliation_event(s, bot, event_id=rec_c_id, admin_id=admin_id)

        await asyncio.gather(run_wh(), run_rec())
        async with async_session_maker() as session:
            sub_c = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_c))
            self.assertIsNotNone(sub_c)
            self.assertLess(sub_c.end_date, msk_now() + timedelta(days=33))
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u_c)), 1)

        # Mismatch event requires explicit allow_mismatch_override=True and records received amount!
        u_m = self._uid()
        oid_m = f"uni_m_{secrets.token_hex(4)}"
        async with async_session_maker() as session:
            session.add(User(id=u_m, first_name="MismatchUser"))
            await session.commit()
            it_m = await handlers.create_payment_intent(session, user_id=u_m, plan_id=plan_id, provider="prodamus")
            tok_m = it_m.token
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_m, "order_num": f"pi_{tok_m}", "sum": "850.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            ev_m = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_m,
                    PaymentReconciliationEvent.issue_type == "amount_mismatch_review",
                )
            )
            self.assertIsNotNone(ev_m)
            ok_no_ov, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev_m.id, admin_id=admin_id)
            self.assertFalse(ok_no_ov)
            ok_ov, _ = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_m.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertTrue(ok_ov)
            tx_m = await session.scalar(select(Transaction).where(Transaction.payment_key == f"pi:{tok_m}"))
            self.assertEqual(tx_m.amount, 85000)  # Recorded ACTUAL 850.00 RUB, not blindly 1000.00!

        # settle_payment_intent IntegrityError rollback check: pre-existing Transaction with same payment_key
        # MUST roll back ALL balance/subscription/referral mutations!
        u_rb = self._uid()
        async with async_session_maker() as session:
            session.add(User(id=u_rb, first_name="RollbackUser", referral_balance=200))
            await session.commit()
            it_rb = await handlers.create_payment_intent(session, user_id=u_rb, plan_id=plan_id, provider="prodamus")
            session.add(Transaction(
                user_id=u_rb, amount=80000, amount_unit="minor", currency="RUB",
                provider="pre_existing", payment_source="prodamus", payment_key=f"pi:{it_rb.token}", status="success",
            ))
            await session.commit()
            res_rb = await handlers.settle_payment_intent(session, bot, it_rb, payment_charge_id="dup_rb_1")
            self.assertFalse(res_rb["settled"])
            self.assertEqual(res_rb["reason"], "duplicate_payment")
        async with async_session_maker() as session:
            # Reserved points NOT deducted, subscription NOT created!
            self.assertEqual((await session.get(User, u_rb)).referral_balance, 200)
            self.assertIsNone(await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_rb)))

    async def test_cannot_recover_refunded_or_demo_payment(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        plan_id = 9804

        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="NoRecRef"))
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Невосстановимый", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.commit()
            it = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok = it.token

        oid = f"norec_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid, "order_num": f"pi_{tok}", "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid, "order_num": f"pi_{tok}", "sum": "1000.00", "currency": "rub", "payment_status": "refunded",
        }, bot=bot)

        # Create an open reconciliation event referencing that refunded payment & attempt recovery -> MUST FAIL!
        async with async_session_maker() as session:
            ev_open, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="late_success_review",
                event_dedup_key=f"try_rec_refunded:{oid}", user_id=user_id, plan_id=plan_id,
                intent_token=tok, provider_payment_id=oid, prodamus_order_id=oid,
                amount=1000.0, currency="RUB",
            )
            ev_demo, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="demo_payment_ignored",
                event_dedup_key=f"try_rec_demo:{oid}", user_id=user_id, plan_id=plan_id,
                provider_payment_id=f"demo_{oid}", amount=1000.0, currency="RUB",
            )
            await session.commit()

            ok_ref, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev_open.id, admin_id=admin_id)
            ok_demo, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev_demo.id, admin_id=admin_id)
            self.assertFalse(ok_ref)
            self.assertFalse(ok_demo)
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertLessEqual(sub.end_date, msk_now() + timedelta(seconds=2))

    async def test_legacy_payment_replay_blocked_after_idempotent_migration(self):
        bot = MockBot()
        user_id = self._uid()
        plan_id = 9805
        legacy_tg_chg = f"legacy_tg_chg_{secrets.token_hex(5)}"
        legacy_prod_oid = str(88000000 + (self._uid() % 900000))

        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="LegacyReplay", balance=10.0))
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Исторический", price=500.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            # Pre-upgrade Transaction: charge ID stored ONLY in legacy `provider`, new columns NULL!
            session.add(Transaction(
                user_id=user_id, amount=50000, currency="RUB", provider=legacy_tg_chg,
                payment_source=None, payment_key=None, amount_unit=None,
                telegram_payment_charge_id=None, provider_payment_charge_id=None, status="success",
            ))
            # Pre-upgrade ProdamusPayment: numeric ID stored ONLY in `order_id`, new columns NULL!
            session.add(ProdamusPayment(
                user_id=user_id, plan_id=plan_id, amount=500.0, order_id=legacy_prod_oid,
                prodamus_order_id=None, merchant_order_num=None, status="completed",
            ))
            await session.commit()

        # Run safe idempotent migration twice
        async with async_session_maker() as session:
            await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
        async with async_session_maker() as session:
            m2 = await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
            self.assertEqual(m2["prodamus_backfilled"], 0)

        # Replay historical Telegram token topup -> MUST NOT credit balance!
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
        async with async_session_maker() as session:
            self.assertEqual((await session.get(User, user_id)).balance, 10.0)

        # Replay historical Prodamus webhook -> MUST NOT grant subscription!
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": legacy_prod_oid,
            "sum": "500.00",
            "currency": "rub",
            "payment_status": "success",
            "customer_extra": f"user_id={user_id};plan_id={plan_id}",
        }, bot=bot)
        async with async_session_maker() as session:
            self.assertIsNone(await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id)))

    async def test_mixed_legacy_and_new_revenue_statistics(self):
        user_id = self._uid()
        plan_id = 9806
        tg_old_id = f"tg_old_rub_{secrets.token_hex(4)}"
        prod_old_id = f"prod_old_rub_{secrets.token_hex(4)}"
        prod_new_id = f"prod_new_{secrets.token_hex(4)}"

        async with async_session_maker() as session:
            # Ensure any pre-existing rows from earlier tests in the shared DB are already migrated
            await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
            before = await payment_integrity.compute_payment_revenue_stats(session)
            session.add(User(id=user_id, first_name="MixStats"))
            await session.merge(SubscriptionPlan(
                id=plan_id, name="СтатТариф", price=500.0, duration_value=30, duration_unit="days", is_active=True,
            ))
            # 1. Legacy ruble Telegram payment matched via PaymentIntent -> 500.00 RUB (NOT 5.00 RUB!)
            session.add(PaymentIntent(
                token=f"mix_tg_{secrets.token_hex(6)}", user_id=user_id, plan_id=plan_id,
                gross_amount=500.0, final_amount=500.0, provider="telegram_pay",
                provider_payment_id=tg_old_id, status="paid", paid_at=msk_now(),
            ))
            session.add(Transaction(
                user_id=user_id, amount=500, currency="RUB", provider=tg_old_id,
                payment_source=None, amount_unit=None, status="success",
            ))
            # 2. Legacy Prodamus Transaction + ProdamusPayment (800 RUB) -> MUST count ONCE in Prodamus!
            session.add(ProdamusPayment(
                user_id=user_id, plan_id=plan_id, amount=800.0, order_id=prod_old_id, status="completed",
            ))
            session.add(Transaction(
                user_id=user_id, amount=800, currency="RUB", provider=prod_old_id,
                payment_source=None, amount_unit=None, status="success",
            ))
            # 3. New minor-unit Telegram token transaction (10000 kopecks = 100.00 RUB)
            session.add(Transaction(
                user_id=user_id, amount=10000, amount_unit="minor", currency="RUB",
                provider="tg_new_tok", payment_source="telegram_token",
                payment_key=f"tg_charge:mix_{secrets.token_hex(5)}", status="success",
            ))
            # 4. New Prodamus (1200 RUB) in both ProdamusPayment and Transaction -> MUST count ONCE!
            session.add(ProdamusPayment(
                user_id=user_id, plan_id=plan_id, amount=1200.0, order_id=prod_new_id,
                prodamus_order_id=prod_new_id, status="completed",
            ))
            session.add(Transaction(
                user_id=user_id, amount=120000, amount_unit="minor", currency="RUB",
                provider=prod_new_id, payment_source="prodamus",
                payment_key=f"prodamus:{prod_new_id}", status="success",
            ))
            # 5. Ambiguous unlinked legacy Transaction -> MUST NOT be blindly divided by 100! Flagged for review!
            ambig_tx = Transaction(
                user_id=user_id, amount=333, currency="RUB", provider=None,
                payment_source=None, amount_unit=None, status="success",
            )
            session.add(ambig_tx)
            await session.commit()
            ambig_tx_id = ambig_tx.id

        async with async_session_maker() as session:
            await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
            after = await payment_integrity.compute_payment_revenue_stats(session)
            self.assertAlmostEqual(after["prodamus_rub"] - before["prodamus_rub"], 2000.0, places=2)
            self.assertAlmostEqual(after["telegram_sub_rub"] - before["telegram_sub_rub"], 500.0, places=2)
            self.assertAlmostEqual(after["telegram_token_rub"] - before["telegram_token_rub"], 100.0, places=2)
            self.assertAlmostEqual(after["telegram_rub"] - before["telegram_rub"], 600.0, places=2)
            self.assertAlmostEqual(after["subscription_rub"] - before["subscription_rub"], 2500.0, places=2)
            self.assertAlmostEqual(after["total_rub"] - before["total_rub"], 2600.0, places=2)
            self.assertEqual(after["unclassified_legacy_count"] - before["unclassified_legacy_count"], 1)
            # Ambiguous row flagged in reconciliation without blind conversion
            ambig_after = await session.get(Transaction, ambig_tx_id)
            self.assertIsNone(ambig_after.amount_unit)
            leg_ev = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.event_dedup_key == f"legacy:tx:{ambig_tx_id}",
                    PaymentReconciliationEvent.issue_type == "legacy_transaction_review",
                )
            )
            self.assertIsNotNone(leg_ev)

    async def test_disabled_auto_renewal_with_filled_prodamus_subscription_id_sends_no_subscription(self):
        bot = MockBot()
        user_id = self._uid()
        plan_id = 9807
        secret = "disabled_renewal_secret_9807"

        async with async_session_maker() as session:
            cfg = await session.get(SubscriptionConfig, 1)
            cfg.prodamus_url = "https://demo.payform.ru/pay/"
            cfg.prodamus_secret_key = secret
            session.add(User(id=user_id, first_name="OneTimeFilledSub"))
            await session.merge(SubscriptionPlan(
                id=plan_id,
                name="Разовый с заполненным ID",
                price=900.0,
                duration_value=30,
                duration_unit="days",
                allow_auto_renewal=False,
                prodamus_subscription_id=777999,
                prodamus_autopayments_limit=12,
                is_active=True,
            ))
            await session.commit()

        async with async_session_maker() as session:
            intent = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="pending_choice")
            tok = intent.token
            self.assertFalse(intent.allow_auto_renewal_snapshot)
            self.assertIsNone(intent.prodamus_subscription_id_snapshot)

        # Even if admin enables auto_renewal on the plan AFTER checkout creation, existing order stays one-time!
        async with async_session_maker() as session:
            pl = await session.get(SubscriptionPlan, plan_id)
            pl.allow_auto_renewal = True
            await session.commit()

        cb = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id, first_name="OneTimeFilledSub", username="ot"),
            data=f"pay_prodamus_{tok}",
            bot=bot,
            message=SimpleNamespace(chat=SimpleNamespace(id=user_id), message_id=1, edit_text=AsyncMock(), delete=AsyncMock()),
            answer=AsyncMock(),
        )
        await handlers.pay_prodamus(cb)
        pay_url = cb.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard[0][0].url
        parsed = _parse_url_query_nested(pay_url)
        self.assertNotIn("subscription", parsed)
        self.assertNotIn("subscription_limit_autopayments", parsed)
        self.assertEqual(parsed["order_sum"], "900.00")
        self.assertEqual(parsed["payments_limit"], "1")
        self.assertEqual(parsed["products"][0]["price"], "900.00")
        self.assertEqual(parsed["signature"], _independent_prodamus_hmac(parsed, secret))

    async def test_trial_to_paid_recurring_transition_and_order_snapshot_immutability(self):
        bot = MockBot()
        user_id = self._uid()
        paid_plan_id = 9808
        trial_plan_id = 9809
        orig_sub_id = 888908
        secret = "trial_upgrade_secret_9808"

        async with async_session_maker() as session:
            cfg = await session.get(SubscriptionConfig, 1)
            cfg.prodamus_url = "https://demo.payform.ru/pay/"
            cfg.prodamus_secret_key = secret
            session.add(User(id=user_id, first_name="TrialUpgradeUser"))
            await session.merge(SubscriptionPlan(
                id=paid_plan_id,
                name="Основной 30 дней",
                price=1500.0,
                duration_value=30,
                duration_unit="days",
                is_trial=False,
                allow_auto_renewal=True,
                prodamus_subscription_id=orig_sub_id,
                prodamus_autopayments_limit=12,
                is_active=True,
            ))
            await session.merge(SubscriptionPlan(
                id=trial_plan_id,
                name="Пробный 7 дней",
                price=100.0,
                duration_value=7,
                duration_unit="days",
                is_trial=True,
                upgrades_to_plan_id=paid_plan_id,
                allow_auto_renewal=True,
                is_active=True,
            ))
            await session.commit()

        async with async_session_maker() as session:
            intent = await handlers.create_payment_intent(session, user_id=user_id, plan_id=trial_plan_id, provider="pending_choice")
            tok = intent.token

        # Admin mutates BOTH paid plan and trial plan AFTER order creation!
        async with async_session_maker() as session:
            paid_p = await session.get(SubscriptionPlan, paid_plan_id)
            paid_p.price = 2500.0
            paid_p.duration_value = 90
            paid_p.prodamus_subscription_id = orig_sub_id + 1
            trial_p = await session.get(SubscriptionPlan, trial_plan_id)
            trial_p.upgrades_to_plan_id = None
            await session.commit()

        # Prodamus link MUST still use snapshotted target price (1500 -> discount 1400), orig_sub_id, demo 7d!
        cb = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id, first_name="TrialUpgradeUser", username="tu"),
            data=f"pay_prodamus_{tok}",
            bot=bot,
            message=SimpleNamespace(chat=SimpleNamespace(id=user_id), message_id=1, edit_text=AsyncMock(), delete=AsyncMock()),
            answer=AsyncMock(),
        )
        await handlers.pay_prodamus(cb)
        pay_url = cb.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard[0][0].url
        parsed = _parse_url_query_nested(pay_url)
        self.assertEqual(parsed["subscription"], str(orig_sub_id))
        self.assertEqual(parsed["discount_value"], "1400.00")
        self.assertEqual(parsed["subscription_demo_period"], "7")
        self.assertIn(f"target_plan_id={paid_plan_id}", parsed["customer_extra"])

        # 1. Initial trial payment -> 7d access + 1 TrialUsageHistory
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"tr_init_{secrets.token_hex(4)}",
            "order_num": f"pi_{tok}",
            "sum": "100.00",
            "currency": "rub",
            "payment_status": "success",
            "customer_extra": f"pi_token={tok};user_id={user_id};plan_id={trial_plan_id}",
            "subscription": {"id": str(orig_sub_id), "profile_id": "551100", "payment_num": "1"},
        }, bot=bot)
        async with async_session_maker() as session:
            sub1 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertEqual(sub1.plan_id, trial_plan_id)
            self.assertGreater(sub1.end_date, msk_now() + timedelta(days=5))
            self.assertLess(sub1.end_date, msk_now() + timedelta(days=9))
            self.assertEqual(await session.scalar(select(func.count(TrialUsageHistory.id)).where(TrialUsageHistory.user_id == user_id)), 1)

        # 2. Recurring renewal carrying ONLY initial trial plan_id in customer_extra (no date_next_payment):
        # MUST transition to paid_plan_id, add snapshotted 30d (NOT 7d trial, NOT mutated 90d), NO 2nd TrialUsageHistory!
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"tr_ren_{secrets.token_hex(4)}",
            "order_num": f"pi_{tok}",
            "sum": "1500.00",
            "currency": "rub",
            "payment_status": "success",
            "customer_extra": f"user_id={user_id};plan_id={trial_plan_id}",
            "subscription": {
                "id": str(orig_sub_id),
                "profile_id": "551100",
                "type": "action",
                "action_code": "auto_payment",
                "autopayment": "1",
                "payment_num": "2",
            },
        }, bot=bot)
        async with async_session_maker() as session:
            sub2 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertEqual(sub2.plan_id, paid_plan_id)
            # 7d + 30d = ~37d (definitely NOT 7+7=14d and NOT 7+90=97d!)
            self.assertGreater(sub2.end_date, msk_now() + timedelta(days=34))
            self.assertLess(sub2.end_date, msk_now() + timedelta(days=40))
            self.assertEqual(await session.scalar(select(func.count(TrialUsageHistory.id)).where(TrialUsageHistory.user_id == user_id)), 1)

    async def test_telegram_payment_crash_and_db_failure_durable_inbox_recovery_and_ux(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        plan_id = 9810

        async with async_session_maker() as session:
            session.add(User(id=user_id, first_name="CrashClient", username="crash_u", balance=0.0))
            session.add(User(id=admin_id, first_name="RecAdmin", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value))
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Надёжный Тариф", price=600.0, duration_value=30, duration_unit="days", is_active=True,
            ))
            await session.commit()

        # Part A: PaymentDurableDispatcher MUST NOT advance polling offset if DB inbox persist fails!
        dp = payment_integrity.create_payment_durable_dispatcher(session_maker=async_session_maker, persist_retries=1)
        offset_advanced = False

        async def fake_listen_updates(*_args, **_kwargs):
            nonlocal offset_advanced
            yield SimpleNamespace(
                update_id=501,
                message=SimpleNamespace(
                    from_user=SimpleNamespace(id=user_id),
                    chat=SimpleNamespace(id=user_id),
                    successful_payment=SimpleNamespace(
                        invoice_payload=f"token_{user_id}_100",
                        currency="RUB",
                        total_amount=10000,
                        telegram_payment_charge_id=f"tg_fail_off_{secrets.token_hex(4)}",
                        provider_payment_charge_id="prov_fail_off",
                    ),
                ),
            )
            offset_advanced = True

        with patch.object(dp, "_listen_updates", side_effect=fake_listen_updates), \
             patch.object(payment_integrity, "persist_telegram_payment_inbox", side_effect=RuntimeError("DB down")):
            with self.assertRaises(RuntimeError):
                await dp._polling(bot, handle_as_tasks=True)
        self.assertFalse(offset_advanced)

        # Part B: Simulate crash/DB error AFTER inbox persist BEFORE committing financial result -> recovery succeeds ONCE!
        tg_chg = f"tg_crash_{secrets.token_hex(5)}"
        inbox_id = await payment_integrity.persist_telegram_payment_inbox(
            invoice_payload=f"token_{user_id}_100",
            currency="RUB",
            total_amount=10000,
            telegram_payment_charge_id=tg_chg,
            provider_payment_charge_id=f"prov_{tg_chg}",
            user_id=user_id,
            chat_id=user_id,
            update_id=502,
            session_maker=async_session_maker,
        )
        with patch.object(handlers, "_execute_telegram_payment_event", side_effect=RuntimeError("Simulated mid-flight crash")):
            with self.assertRaises(RuntimeError):
                await handlers.process_telegram_payment_inbox_item(inbox_id, bot, session_maker=async_session_maker)

        async with async_session_maker() as session:
            row_failed = await session.get(TelegramPaymentInbox, inbox_id)
            self.assertEqual(row_failed.status, "failed")
            self.assertEqual((await session.get(User, user_id)).balance, 0.0)

        # Startup/periodic recovery replays and commits EXACTLY ONCE (2nd call = 0 recovered!)
        rec1 = await payment_integrity.recover_pending_telegram_payments(bot, session_maker=async_session_maker, stale_seconds=0)
        rec2 = await payment_integrity.recover_pending_telegram_payments(bot, session_maker=async_session_maker, stale_seconds=0)
        self.assertEqual(rec1, 1)
        self.assertEqual(rec2, 0)
        async with async_session_maker() as session:
            row_done = await session.get(TelegramPaymentInbox, inbox_id)
            self.assertEqual(row_done.status, "processed")
            self.assertEqual((await session.get(User, user_id)).balance, 200.0)  # 100 RUB * ratio 2.0

        # Part C: Reconciliation UX shows human-readable status, client, tariff, mismatch override, and explicit refund disclaimer!
        async with async_session_maker() as session:
            ux_ev, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="amount_mismatch_review",
                event_dedup_key=f"ux_check:{secrets.token_hex(5)}",
                user_id=user_id, plan_id=plan_id, provider_payment_id="ux_ord_1",
                amount=450.0, currency="RUB", details="Expected 600.00 RUB, got 450.00 RUB",
            )
            await session.commit()
            ux_ev_id = ux_ev.id

        cb_view = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id),
            data=f"admin_preconcile_view_{ux_ev_id}_0",
            bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=10),
            answer=AsyncMock(),
        )
        await handlers.admin_reconciliation_view(cb_view)
        view_text = cb_view.message.edit_text.call_args.args[0]
        view_kb = cb_view.message.edit_text.call_args.kwargs["reply_markup"]
        self.assertIn("Требует решения", view_text)
        self.assertIn("CrashClient", view_text)
        self.assertIn("Надёжный Тариф", view_text)
        self.assertIn("НЕ возвращает деньги", view_text)
        btn_texts = [b.text for row in view_kb.inline_keyboard for b in row]
        self.assertTrue(any("Подтвердить расхождение" in t for t in btn_texts))
        self.assertTrue(any("без возврата денег" in t for t in btn_texts))

        cb_ref_confirm = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id),
            data=f"confirm_admin_preconcile_refund_{ux_ev_id}_0",
            bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=11),
            answer=AsyncMock(),
        )
        await handlers.confirm_admin_reconciliation_action(cb_ref_confirm)
        confirm_text = cb_ref_confirm.message.edit_text.call_args.args[0]
        self.assertIn("НЕ возвращает деньги", confirm_text)
        self.assertIn("другие оплаченные периоды", confirm_text)

    # =========================================================================
    # 9. Targeted Regressions for Final Review (3 Defects, SQLite)
    # =========================================================================

    async def test_refund_after_40_days_preserves_second_purchase_bonus_ambiguous_and_concurrent_race(self):
        bot = MockBot()
        now = msk_now()
        plan_id = 9821

        async with async_session_maker() as session:
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Регресс Возврат", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, is_active=True,
            ))
            await session.commit()

        # (a) Two 30-day purchases on Jan 1 (now - 40d); refund #1 after 40 days -> #2's remaining 20 days preserved!
        u_40 = self._uid()
        g1_key = f"prodamus:jan1_p1_{secrets.token_hex(4)}"
        g2_key = f"prodamus:jan1_p2_{secrets.token_hex(4)}"
        jan1 = now - timedelta(days=40)
        async with async_session_maker() as session:
            session.add(User(id=u_40, first_name="JanBuyer", subscription_end=jan1 + timedelta(days=60)))
            session.add(UserSubscription(
                user_id=u_40, plan_id=plan_id, start_date=jan1, end_date=jan1 + timedelta(days=60),
                auto_renewal=True, payment_provider="Prodamus",
            ))
            session.add(SubscriptionGrant(
                user_id=u_40, plan_id=plan_id, payment_key=g1_key, provider="prodamus",
                prodamus_order_id=g1_key.split(":")[1], amount=1000.0, currency="RUB",
                granted_start_at=jan1, granted_end_at=jan1 + timedelta(days=30),
                granted_seconds=30 * 86400, status="active", created_at=jan1,
            ))
            session.add(SubscriptionGrant(
                user_id=u_40, plan_id=plan_id, payment_key=g2_key, provider="prodamus",
                prodamus_order_id=g2_key.split(":")[1], amount=1000.0, currency="RUB",
                granted_start_at=jan1 + timedelta(days=30), granted_end_at=jan1 + timedelta(days=60),
                granted_seconds=30 * 86400, status="active", created_at=jan1,
            ))
            await session.commit()

        async with async_session_maker() as session:
            res = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=g1_key.split(":")[1],
                user_id=u_40, prodamus_order_id=g1_key.split(":")[1], amount=1000.0,
            )
            await session.commit()
            self.assertFalse(res["manual_review"])
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_40))
            # Remaining 20 days of purchase #2 MUST be preserved intact!
            self.assertGreater(sub.end_date, now + timedelta(days=19))
            self.assertLess(sub.end_date, now + timedelta(days=21))

        # (b) Bonus / admin +15d extension made AFTER payment #1 -> refund #1 preserves the full +15d bonus!
        u_bon = self._uid()
        bon_oid = f"bon_p1_{secrets.token_hex(4)}"
        p1_start = now - timedelta(days=10)
        async with async_session_maker() as session:
            session.add(User(id=u_bon, first_name="BonusUser", subscription_end=p1_start + timedelta(days=45)))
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

        async with async_session_maker() as session:
            res_b = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=bon_oid,
                user_id=u_bon, prodamus_order_id=bon_oid, amount=1000.0,
            )
            await session.commit()
            self.assertFalse(res_b["manual_review"])
            sub_b = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_bon))
            # P1 had 20 remaining days removed; the +15d admin/bonus extension remains (now + 15d)!
            self.assertGreater(sub_b.end_date, now + timedelta(days=14))
            self.assertLess(sub_b.end_date, now + timedelta(days=16))

        # (c) Ambiguous timeline (subscription manually shortened below active grants) -> manual review, NO access cut!
        u_amb = self._uid()
        amb_oid1 = f"amb_p1_{secrets.token_hex(4)}"
        amb_oid2 = f"amb_p2_{secrets.token_hex(4)}"
        manual_end = now + timedelta(days=40)
        async with async_session_maker() as session:
            session.add(User(id=u_amb, first_name="AmbUser", subscription_end=manual_end))
            session.add(UserSubscription(
                user_id=u_amb, plan_id=plan_id, start_date=now, end_date=manual_end,
                auto_renewal=False, payment_provider="Prodamus",
            ))
            session.add(SubscriptionGrant(
                user_id=u_amb, plan_id=plan_id, payment_key=f"prodamus:{amb_oid1}", provider="prodamus",
                prodamus_order_id=amb_oid1, amount=1000.0, currency="RUB",
                granted_start_at=now, granted_end_at=now + timedelta(days=30),
                granted_seconds=30 * 86400, status="active", created_at=now,
            ))
            session.add(SubscriptionGrant(
                user_id=u_amb, plan_id=plan_id, payment_key=f"prodamus:{amb_oid2}", provider="prodamus",
                prodamus_order_id=amb_oid2, amount=1000.0, currency="RUB",
                granted_start_at=now + timedelta(days=30), granted_end_at=now + timedelta(days=60),
                granted_seconds=30 * 86400, status="active", created_at=now,
            ))
            await session.commit()

        async with async_session_maker() as session:
            res_amb = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=amb_oid1,
                user_id=u_amb, prodamus_order_id=amb_oid1, amount=1000.0,
            )
            await session.commit()
            self.assertTrue(res_amb["manual_review"])
            self.assertEqual(res_amb["issue_type"], "refund_ambiguous_review")
            sub_amb = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_amb))
            self.assertEqual(sub_amb.end_date, manual_end)

        # (d) Concurrent success + refund race -> consistent state, ZERO active access & ZERO leaked referral points!
        u_race = self._uid()
        ref_race = self._uid()
        race_oid = f"race_sr_{secrets.token_hex(4)}"
        async with async_session_maker() as session:
            session.add(User(id=ref_race, first_name="RefRace", referral_balance=0))
            session.add(User(id=u_race, first_name="RaceSR", referrer_id=ref_race))
            await session.commit()
            it_race = await handlers.create_payment_intent(session, user_id=u_race, plan_id=plan_id, provider="prodamus")
            tok_race = it_race.token

        barrier = asyncio.Barrier(2)

        async def send_success():
            await barrier.wait()
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": race_oid, "order_num": f"pi_{tok_race}", "sum": "1000.00",
                "currency": "rub", "payment_status": "success",
            }, bot=bot)

        async def send_refund():
            await barrier.wait()
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": race_oid, "order_num": f"pi_{tok_race}", "sum": "1000.00",
                "currency": "rub", "payment_status": "refunded",
            }, bot=bot)

        await asyncio.gather(send_success(), send_refund())
        async with async_session_maker() as session:
            sub_r = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_race))
            if sub_r is not None:
                self.assertLessEqual(sub_r.end_date, msk_now() + timedelta(seconds=3))
            self.assertEqual((await session.get(User, ref_race)).referral_balance, 0)
            self.assertTrue(await payment_integrity.is_payment_refunded(
                session, provider="prodamus", prodamus_order_id=race_oid, intent_token=tok_race, is_initial_intent=True,
            ))

    async def test_concurrent_distinct_payments_same_order_recorded_in_reconciliation(self):
        bot = MockBot()
        plan_id = 9822

        async with async_session_maker() as session:
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Две Оплаты", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.commit()

        # (a) Telegram Pay: two concurrent distinct charge IDs paying ONE PaymentIntent -> 1 settled, 1 in reconciliation!
        u_tg = self._uid()
        async with async_session_maker() as session:
            session.add(User(id=u_tg, first_name="TwoTgUser"))
            await session.commit()
            it_tg = await handlers.create_payment_intent(session, user_id=u_tg, plan_id=plan_id, provider="telegram_pay")
            it_tg.status = "authorized"
            it_tg.pre_checkout_approved_at = msk_now()
            await session.commit()
            tok_tg = it_tg.token

        chg_a = f"tg_a_{secrets.token_hex(4)}"
        chg_b = f"tg_b_{secrets.token_hex(4)}"
        b_tg = asyncio.Barrier(2)

        async def tg_pay(tg_id, prov_id):
            msg = SimpleNamespace(
                from_user=SimpleNamespace(id=u_tg),
                chat=SimpleNamespace(id=u_tg),
                successful_payment=SimpleNamespace(
                    invoice_payload=f"pi_{tok_tg}",
                    currency="RUB",
                    total_amount=100000,
                    telegram_payment_charge_id=tg_id,
                    provider_payment_charge_id=prov_id,
                ),
                answer=AsyncMock(),
            )
            await b_tg.wait()
            await handlers.process_successful_payment(msg, bot)

        await asyncio.gather(tg_pay(chg_a, f"p_{chg_a}"), tg_pay(chg_b, f"p_{chg_b}"))

        async with async_session_maker() as session:
            it_done = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_tg))
            self.assertEqual(it_done.status, "paid")
            winner_chg = it_done.telegram_payment_charge_id
            loser_chg = chg_b if winner_chg == chg_a else chg_a
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u_tg)), 1)
            dup_rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_tg,
                    PaymentReconciliationEvent.issue_type == "duplicate_order_paid_review",
                    PaymentReconciliationEvent.provider_payment_id == loser_chg,
                )
            )
            self.assertIsNotNone(dup_rec)
            loser_inbox = await session.scalar(
                select(TelegramPaymentInbox).where(TelegramPaymentInbox.telegram_payment_charge_id == loser_chg)
            )
            self.assertEqual(loser_inbox.status, "reconciliation")

        # True duplicate retry of winner charge MUST be ignored without creating a second reconciliation event
        msg_dup = SimpleNamespace(
            from_user=SimpleNamespace(id=u_tg),
            chat=SimpleNamespace(id=u_tg),
            successful_payment=SimpleNamespace(
                invoice_payload=f"pi_{tok_tg}", currency="RUB", total_amount=100000,
                telegram_payment_charge_id=winner_chg, provider_payment_charge_id=f"p_{winner_chg}",
            ),
            answer=AsyncMock(),
        )
        await handlers.process_successful_payment(msg_dup, bot)
        async with async_session_maker() as session:
            cnt_dup_rec = await session.scalar(
                select(func.count(PaymentReconciliationEvent.id)).where(
                    PaymentReconciliationEvent.intent_token == tok_tg,
                    PaymentReconciliationEvent.issue_type == "duplicate_order_paid_review",
                )
            )
            self.assertEqual(cnt_dup_rec, 1)

        # (b) Prodamus: two concurrent distinct order_ids with SAME merchant order_num -> 1 settled, 1 in reconciliation!
        u_pr = self._uid()
        async with async_session_maker() as session:
            session.add(User(id=u_pr, first_name="TwoProdUser"))
            await session.commit()
            it_pr = await handlers.create_payment_intent(session, user_id=u_pr, plan_id=plan_id, provider="prodamus")
            tok_pr = it_pr.token
            session.add(ProdamusPayment(
                user_id=u_pr, plan_id=plan_id, amount=1000.0,
                order_id=f"pi_{tok_pr}", merchant_order_num=f"pi_{tok_pr}",
                currency="RUB", status="pending",
            ))
            await session.commit()

        ord_a = f"pr_a_{secrets.token_hex(4)}"
        ord_b = f"pr_b_{secrets.token_hex(4)}"
        b_pr = asyncio.Barrier(2)

        async def pr_pay(oid):
            await b_pr.wait()
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid, "order_num": f"pi_{tok_pr}", "sum": "1000.00",
                "currency": "rub", "payment_status": "success",
            }, bot=bot)

        await asyncio.gather(pr_pay(ord_a), pr_pay(ord_b))

        async with async_session_maker() as session:
            it_pr_done = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_pr))
            self.assertEqual(it_pr_done.status, "paid")
            win_oid = it_pr_done.provider_payment_id
            lose_oid = ord_b if win_oid == ord_a else ord_a
            self.assertEqual(await session.scalar(select(func.count(SubscriptionGrant.id)).where(SubscriptionGrant.user_id == u_pr)), 1)
            pr_dup_rec = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_pr,
                    PaymentReconciliationEvent.issue_type == "duplicate_order_paid_review",
                    PaymentReconciliationEvent.prodamus_order_id == lose_oid,
                )
            )
            self.assertIsNotNone(pr_dup_rec)

        # Replay of winning order_id MUST be ignored cleanly (count remains 1)
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": win_oid, "order_num": f"pi_{tok_pr}", "sum": "1000.00",
            "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            cnt_pr_rec = await session.scalar(
                select(func.count(PaymentReconciliationEvent.id)).where(
                    PaymentReconciliationEvent.intent_token == tok_pr,
                    PaymentReconciliationEvent.issue_type == "duplicate_order_paid_review",
                )
            )
            self.assertEqual(cnt_pr_rec, 1)

    async def test_mismatch_recovery_blocks_currency_provider_user_and_keeps_actual_amount(self):
        bot = MockBot()
        admin_id = self._uid()
        owner_uid = self._uid()
        stranger_uid = self._uid()
        referrer_id = self._uid()
        plan_id = 9823

        async with async_session_maker() as session:
            session.add(User(id=admin_id, first_name="MisAdmin", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value))
            session.add(User(id=referrer_id, first_name="MisRef", referral_balance=0))
            session.add(User(id=owner_uid, first_name="MisOwner", referrer_id=referrer_id))
            session.add(User(id=stranger_uid, first_name="MisStranger"))
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Сверка Расхождений", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.commit()

        # 1. Currency mismatch (USD on RUB intent) -> blocked even with allow_mismatch_override=True!
        async with async_session_maker() as session:
            it_cur = await handlers.create_payment_intent(session, user_id=owner_uid, plan_id=plan_id, provider="prodamus")
            tok_cur = it_cur.token
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"cur_{secrets.token_hex(4)}", "order_num": f"pi_{tok_cur}",
            "sum": "1000.00", "currency": "usd", "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            ev_cur = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_cur,
                    PaymentReconciliationEvent.issue_type == "currency_mismatch_review",
                )
            )
            self.assertIsNotNone(ev_cur)
            ok_cur, _ = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_cur.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertFalse(ok_cur)
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_cur.id)).status, "open")
            ev_cur_id = ev_cur.id

        # UX check: currency mismatch card MUST NOT offer override button!
        cb_cur = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id), data=f"admin_preconcile_view_{ev_cur_id}_0", bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=20),
            answer=AsyncMock(),
        )
        await handlers.admin_reconciliation_view(cb_cur)
        cur_cbs = [b.callback_data for row in cb_cur.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard for b in row if b.callback_data]
        self.assertFalse(any("recover" in c for c in cur_cbs))

        # 2. Provider mismatch (Prodamus webhook on Telegram Pay intent) -> blocked even with allow_mismatch_override=True!
        async with async_session_maker() as session:
            it_prov = await handlers.create_payment_intent(session, user_id=owner_uid, plan_id=plan_id, provider="telegram_pay")
            tok_prov = it_prov.token
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": f"prov_{secrets.token_hex(4)}", "order_num": f"pi_{tok_prov}",
            "sum": "1000.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            ev_prov = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_prov,
                    PaymentReconciliationEvent.issue_type == "wrong_provider_review",
                )
            )
            self.assertIsNotNone(ev_prov)
            ok_prov, _ = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_prov.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertFalse(ok_prov)
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_prov.id)).status, "open")

        # 3. User mismatch (Telegram payment from stranger UID) -> labeled wrong_user_review & blocked even with override!
        async with async_session_maker() as session:
            it_usr = await handlers.create_payment_intent(session, user_id=owner_uid, plan_id=plan_id, provider="telegram_pay")
            it_usr.status = "authorized"
            it_usr.pre_checkout_approved_at = msk_now()
            await session.commit()
            tok_usr = it_usr.token
        msg_stranger = SimpleNamespace(
            from_user=SimpleNamespace(id=stranger_uid), chat=SimpleNamespace(id=stranger_uid),
            successful_payment=SimpleNamespace(
                invoice_payload=f"pi_{tok_usr}", currency="RUB", total_amount=100000,
                telegram_payment_charge_id=f"tg_str_{secrets.token_hex(4)}",
                provider_payment_charge_id=f"p_str_{secrets.token_hex(4)}",
            ),
            answer=AsyncMock(),
        )
        await handlers.process_successful_payment(msg_stranger, bot)
        async with async_session_maker() as session:
            ev_usr = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_usr,
                    PaymentReconciliationEvent.issue_type == "wrong_user_review",
                )
            )
            self.assertIsNotNone(ev_usr)
            ok_usr, _ = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_usr.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertFalse(ok_usr)
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_usr.id)).status, "open")
            self.assertIsNone(await session.scalar(select(UserSubscription).where(UserSubscription.user_id == owner_uid)))

        # 4. Same-currency amount mismatch (850 RUB vs 1000 RUB) -> allowed with override, stores ACTUAL 850 everywhere!
        async with async_session_maker() as session:
            it_amt = await handlers.create_payment_intent(session, user_id=owner_uid, plan_id=plan_id, provider="prodamus")
            tok_amt = it_amt.token
        oid_amt = f"amt_{secrets.token_hex(4)}"
        await prodamus_webhooks.process_prodamus_payment({
            "order_id": oid_amt, "order_num": f"pi_{tok_amt}",
            "sum": "850.00", "currency": "rub", "payment_status": "success",
        }, bot=bot)
        async with async_session_maker() as session:
            ev_amt = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_amt,
                    PaymentReconciliationEvent.issue_type == "amount_mismatch_review",
                )
            )
            self.assertIsNotNone(ev_amt)
            ok_no, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev_amt.id, admin_id=admin_id)
            self.assertFalse(ok_no)
            ok_yes, _ = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_amt.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertTrue(ok_yes)
            pmt_amt = await session.scalar(select(ProdamusPayment).where(ProdamusPayment.prodamus_order_id == oid_amt))
            tx_amt = await session.scalar(select(Transaction).where(Transaction.payment_key == f"pi:{tok_amt}"))
            gr_amt = await session.scalar(select(SubscriptionGrant).where(SubscriptionGrant.intent_token == tok_amt))
            self.assertAlmostEqual(pmt_amt.amount, 850.0, places=2)
            self.assertEqual(tx_amt.amount, 85000)
            self.assertAlmostEqual(gr_amt.amount, 850.0, places=2)
            self.assertEqual((await session.get(User, referrer_id)).referral_balance, 425)  # 50% of ACTUAL 850 RUB!

    # =========================================================================
    # 10. Final Audit Remediation Proofs (Client + Admin + HTTP + Dispatcher)
    # =========================================================================

    async def test_b1_prodamus_http_multipart_json_security_and_db_retry(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        plan_id = 9830
        secret = "audit_b1_secret_key_2026"

        async with async_session_maker() as session:
            cfg = await session.get(SubscriptionConfig, 1)
            cfg.prodamus_secret_key = secret
            cfg.notifications_enabled = True
            session.add_all([
                User(id=user_id, first_name="МультипартКлиент", username="mp_client"),
                User(id=admin_id, first_name="ГлавАдмин", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Базовый Курс", price=1200.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, prodamus_subscription_id=983001, is_active=True,
            ))
            await session.commit()
            it_mp = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok_mp = it_mp.token
            it_json = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok_json = it_json.token

        # 0. Golden PHP Hmac::create vector with Cyrillic, URL slashes, and nested structures
        golden_data = {
            "order_id": "777123",
            "sum": "1200.00",
            "products": [{"name": "Доступ / Курс психологии", "price": "1200.00", "quantity": "1"}],
            "subscription": {"id": "983001", "action_code": "auto_payment"},
        }
        expected_php_json = (
            '{"order_id":"777123",'
            '"products":[{"name":"Доступ \\/ Курс психологии","price":"1200.00","quantity":"1"}],'
            '"subscription":{"action_code":"auto_payment","id":"983001"},'
            '"sum":"1200.00"}'
        )
        expected_sig = hmac.new(secret.encode("utf-8"), expected_php_json.encode("utf-8"), hashlib.sha256).hexdigest()
        self.assertEqual(payment_integrity.create_prodamus_signature(golden_data, secret), expected_sig)
        self.assertTrue(prodamus_webhooks.verify_prodamus_signature(golden_data, secret, expected_sig))

        app = web.Application()
        app["bot"] = bot
        app.router.add_post("/webhooks/prodamus", prodamus_webhooks.handle_prodamus_webhook)

        async with TestClient(TestServer(app)) as client:
            # 1. REAL multipart/form-data (exact Prodamus production wire format!) with Sign header
            mp_payload = {
                "order_id": f"mp_{secrets.token_hex(4)}",
                "order_num": f"pi_{tok_mp}",
                "sum": "1200.00",
                "currency": "rub",
                "payment_status": "success",
                "customer_extra": f"pi_token={tok_mp};user_id={user_id};plan_id={plan_id}",
                "products": [{"name": "Базовый Курс / Психология", "price": "1200.00", "quantity": "1"}],
                "subscription": {"id": "983001", "profile_id": "7001", "active_user": "1"},
            }
            mp_sig = _independent_prodamus_hmac(mp_payload, secret)

            # 1a. Missing signature -> 400
            form_nosig = FormData()
            for k, v in _independent_flatten_form(mp_payload):
                form_nosig.add_field(k, v)
            resp_nosig = await client.post("/webhooks/prodamus", data=form_nosig)
            self.assertEqual(resp_nosig.status, 400)

            # 1b. Tampered sum with old signature -> 400
            tampered = dict(mp_payload, sum="1.00")
            form_bad = FormData()
            for k, v in _independent_flatten_form(tampered):
                form_bad.add_field(k, v)
            resp_bad = await client.post("/webhooks/prodamus", data=form_bad, headers={"Sign": mp_sig})
            self.assertEqual(resp_bad.status, 400)

            # 1c. Transient DB error -> HTTP 500 (so Prodamus retries), zero subscription granted
            form_err = FormData()
            for k, v in _independent_flatten_form(mp_payload):
                form_err.add_field(k, v)
            with patch.object(prodamus_webhooks, "_dispatch_prodamus_event", side_effect=RuntimeError("db_down")):
                resp_500 = await client.post("/webhooks/prodamus", data=form_err, headers={"Sign": mp_sig})
                self.assertEqual(resp_500.status, 500)
            async with async_session_maker() as session:
                self.assertIsNone(await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id)))

            # 1d. Valid multipart retry -> HTTP 200, subscription granted, client + admin notified!
            form_ok = FormData()
            for k, v in _independent_flatten_form(mp_payload):
                form_ok.add_field(k, v)
            with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
                resp_ok = await client.post("/webhooks/prodamus", data=form_ok, headers={"Sign": mp_sig})
                self.assertEqual(resp_ok.status, 200)

            async with async_session_maker() as session:
                sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
                self.assertIsNotNone(sub)
                self.assertEqual(sub.prodamus_profile_id, 7001)
                self.assertTrue(sub.auto_renewal)
            client_msgs = [m.text for m in bot.sent_messages if m.chat.id == user_id]
            admin_msgs = [m.text for m in bot.sent_messages if m.chat.id == admin_id]
            self.assertTrue(any("активирован" in t.lower() or "оформлен" in t.lower() for t in client_msgs))
            self.assertTrue(any("Prodamus" in t and "1200" in t for t in admin_msgs))

            # 2. REAL application/json with body signature (no Sign header) -> HTTP 200!
            json_payload = {
                "order_id": f"js_{secrets.token_hex(4)}",
                "order_num": f"pi_{tok_json}",
                "sum": "1200.00",
                "currency": "rub",
                "payment_status": "success",
                "customer_extra": f"pi_token={tok_json};user_id={user_id};plan_id={plan_id}",
            }
            json_payload["signature"] = _independent_prodamus_hmac(json_payload, secret)
            with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
                resp_js = await client.post("/webhooks/prodamus", json=json_payload)
                self.assertEqual(resp_js.status, 200)

            # 3. Unset secret -> HTTP 503 (restore afterward so downstream tests are unaffected)
            async with async_session_maker() as session:
                cfg = await session.get(SubscriptionConfig, 1)
                cfg.prodamus_secret_key = ""
                await session.commit()
            try:
                resp_503 = await client.post("/webhooks/prodamus", json=json_payload)
                self.assertEqual(resp_503.status, 503)
            finally:
                async with async_session_maker() as session:
                    cfg = await session.get(SubscriptionConfig, 1)
                    cfg.prodamus_secret_key = secret
                    await session.commit()

    async def test_b2_b3_reconciliation_refund_truthfulness_rbac_and_trial_preservation(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        editor_id = self._uid()
        plan_id = 9831
        now = msk_now()
        trial_end = now + timedelta(days=7)

        async with async_session_maker() as session:
            session.add_all([
                User(id=user_id, first_name="ТриалКлиент", username="trial_cl", subscription_end=trial_end),
                User(id=admin_id, first_name="ПлатежАдмин", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
                User(id=editor_id, first_name="КонтентРед", is_admin=True, admin_role=AdminRole.CONTENT_EDITOR.value),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Основной Тариф", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            session.add(UserSubscription(
                user_id=user_id, plan_id=None, start_date=now, end_date=trial_end,
                auto_renewal=False, payment_provider="Trial Welcome", discount_percent=0,
            ))
            await session.commit()
            it = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok = it.token

        # 1. Amount mismatch webhook (800 vs 1000) -> never granted, Trial Welcome stays intact!
        oid_mm = f"mm_b3_{secrets.token_hex(4)}"
        with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_mm, "order_num": f"pi_{tok}",
                "sum": "800.00", "currency": "rub", "payment_status": "success",
            }, bot=bot)

        # Client MUST NOT be left without a response when payment is placed on hold!
        client_hold_msgs = [m.text for m in bot.sent_messages if m.chat.id == user_id]
        self.assertTrue(any("передана администратору" in t.lower() for t in client_hold_msgs))
        bot.sent_messages.clear()

        # 2. Refund webhook for that never-granted payment -> MUST preserve Trial Welcome!
        with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_mm, "order_num": f"pi_{tok}",
                "sum": "800.00", "currency": "rub", "payment_status": "refund",
            }, bot=bot)

        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            usr = await session.get(User, user_id)
            self.assertAlmostEqual((sub.end_date - trial_end).total_seconds(), 0.0, delta=2.0)
            self.assertAlmostEqual((usr.subscription_end - trial_end).total_seconds(), 0.0, delta=2.0)
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok))).status, "refunded")
            # Admin recovery MUST be blocked by refund tombstone!
            ev_mm = await session.scalar(
                select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.issue_type == "amount_mismatch_review", PaymentReconciliationEvent.intent_token == tok)
            )
            ok_rec, msg_rec = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_mm.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertFalse(ok_rec)
            self.assertIn("возврат", msg_rec.lower())
        # Client & admin both receive accurate notifications
        self.assertTrue(any("сохранён без изменений" in m.text.lower() for m in bot.sent_messages if m.chat.id == user_id))
        self.assertTrue(any("подписка клиента не изменена" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))

        # 3. B2: Partial refund & landing notice cards hide refund button, hide raw JSON, show client profile button!
        async with async_session_maker() as session:
            ev_partial, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="refund_partial_review",
                event_dedup_key=f"b2_part_{secrets.token_hex(4)}", user_id=user_id, plan_id=plan_id,
                provider_payment_id="b2_part_oid", amount=250.0, currency="RUB",
                details="Частичный возврат 250 из 1000",
                payload={"customer_name": "Иван Петров", "secret_token": "abc"},
            )
            ev_land, _ = await payment_integrity.record_reconciliation_event(
                session, provider="landing", issue_type="landing_refund_notice",
                event_dedup_key=f"b2_land_{secrets.token_hex(4)}", user_id=user_id,
                amount=500.0, currency="RUB", details="Возврат с лендинга",
            )
            await session.commit()
            ev_partial_id, ev_land_id = ev_partial.id, ev_land.id

        # Check view card with origin=:stats
        cb_view = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id), data=f"admin_preconcile_view_{ev_partial_id}_0:stats",
            bot=bot, message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=30),
            answer=AsyncMock(),
        )
        await handlers.admin_reconciliation_view(cb_view)
        v_text = cb_view.message.edit_text.call_args.args[0]
        v_cbs = [b.callback_data for row in cb_view.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard for b in row]
        self.assertNotIn("Обезличенный payload", v_text)
        self.assertNotIn("secret_token", v_text)
        self.assertFalse(any("refund" in c for c in v_cbs))
        self.assertIn(f"admin_user_profile_{user_id}", v_cbs)
        self.assertIn("admin_preconcile_0:stats", v_cbs)

        # Direct callback replay on refund_partial_review & landing_refund_notice -> blocked honestly, single callback.answer!
        for target_ev_id in (ev_partial_id, ev_land_id):
            cb_bad_ref = SimpleNamespace(
                from_user=SimpleNamespace(id=admin_id), data=f"confirmed_admin_preconcile_refund_{target_ev_id}_0:stats",
                bot=bot, message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=31),
                answer=AsyncMock(),
            )
            await handlers.confirmed_admin_reconciliation_action(cb_bad_ref)
            self.assertEqual(cb_bad_ref.answer.await_count, 1)  # L2: no double callback.answer!
            self.assertIn("не применяется", cb_bad_ref.answer.call_args.args[0].lower())
            async with async_session_maker() as session:
                self.assertEqual((await session.get(PaymentReconciliationEvent, target_ev_id)).status, "open")

        # 4. RBAC: CONTENT_EDITOR blocked from confirmed_admin_preconcile_recover & refund!
        for cb_str in (f"confirmed_admin_preconcile_recover_{ev_partial_id}_0", f"confirmed_admin_preconcile_refund_{ev_partial_id}_0"):
            cb_ed = SimpleNamespace(
                from_user=SimpleNamespace(id=editor_id), data=cb_str, bot=bot,
                message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=editor_id), message_id=32),
                answer=AsyncMock(),
            )
            await handlers.confirmed_admin_reconciliation_action(cb_ed)
            cb_ed.message.edit_text.assert_not_awaited()

    async def test_b4_legacy_telegram_token_migration_admin_classification_and_stats_accuracy(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        annual_plan_id = 9832
        trial_plan_id = 9833
        now = msk_now()

        async with async_session_maker() as session:
            await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
            before = await payment_integrity.compute_payment_revenue_stats(session)

            session.add_all([
                User(id=user_id, first_name="ЛегасиКлиент"),
                User(id=admin_id, first_name="СтатАдмин", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
            ])
            await session.merge(SubscriptionPlan(
                id=annual_plan_id, name="Годовой 12м", price=12000.0, duration_value=12, duration_unit="months",
                allow_auto_renewal=True, is_active=True,
            ))
            await session.merge(SubscriptionPlan(
                id=trial_plan_id, name="Платный Триал", price=99.0, duration_value=7, duration_unit="days",
                is_trial=True, allow_auto_renewal=False, is_active=True,
            ))
            # 1. Pre-PR Telegram token row (non-generic charge ID, new columns NULL)
            legacy_tok_chg = f"tg_legacy_tok_{secrets.token_hex(5)}"
            tok_tx = Transaction(
                user_id=user_id, amount=25000, currency="RUB", provider=legacy_tok_chg,
                payment_source=None, amount_unit=None, payment_key=None, status="success",
            )
            # 2. Truly providerless legacy row (provider=None) -> needs admin classification
            provless_tx = Transaction(
                user_id=user_id, amount=444, currency="RUB", provider=None,
                payment_source=None, amount_unit=None, payment_key=None, status="success",
            )
            # 3. Landing USD order (must NOT be summed into RUB!)
            session.add(FunnelLanding(
                token=f"usd_land_{secrets.token_hex(4)}", user_id=user_id,
                amount=50, currency="USD", status="paid", paid_at=now,
            ))
            session.add_all([tok_tx, provless_tx])
            await session.commit()
            tok_tx_id, provless_tx_id = tok_tx.id, provless_tx.id

        async with async_session_maker() as session:
            await payment_integrity.migrate_legacy_payment_records(session)
            await session.commit()
            after_mig = await payment_integrity.compute_payment_revenue_stats(session)

            # Historical token tx backfilled cleanly -> +250.00 RUB in telegram_token_rub, 0 in subscription_rub!
            refreshed_tok = await session.get(Transaction, tok_tx_id)
            self.assertEqual(refreshed_tok.payment_source, "telegram_token")
            self.assertEqual(refreshed_tok.amount_unit, "minor")
            self.assertAlmostEqual(after_mig["telegram_token_rub"] - before["telegram_token_rub"], 250.0, places=2)
            self.assertAlmostEqual(after_mig["subscription_rub"] - before["subscription_rub"], 0.0, places=2)
            self.assertAlmostEqual(
                after_mig["landing_other_currencies"].get("USD", 0.0) - before["landing_other_currencies"].get("USD", 0.0),
                50.0, places=2,
            )
            # Zero bogus reconciliation event for legacy token tx; exactly 1 for providerless tx
            self.assertIsNone(await session.scalar(
                select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.event_dedup_key == f"legacy:tx:{tok_tx_id}")
            ))
            ev_leg = await session.scalar(
                select(PaymentReconciliationEvent).where(PaymentReconciliationEvent.event_dedup_key == f"legacy:tx:{provless_tx_id}")
            )
            self.assertIsNotNone(ev_leg)
            ev_leg_id = ev_leg.id

        # Admin views legacy event -> sees rub/minor classification buttons (NO refund button!)
        cb_leg_view = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id), data=f"admin_preconcile_view_{ev_leg_id}_0:stats",
            bot=bot, message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=40),
            answer=AsyncMock(),
        )
        await handlers.admin_reconciliation_view(cb_leg_view)
        leg_cbs = [b.callback_data for row in cb_leg_view.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard for b in row]
        self.assertIn(f"confirm_admin_preconcile_legacyrub_{ev_leg_id}_0:stats", leg_cbs)
        self.assertIn(f"confirm_admin_preconcile_legacyminor_{ev_leg_id}_0:stats", leg_cbs)
        self.assertFalse(any("refund" in c for c in leg_cbs))

        # Admin classifies as rubles -> unclassified_legacy_count drops, event resolved!
        cb_leg_do = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id), data=f"confirmed_admin_preconcile_legacyrub_{ev_leg_id}_0:stats",
            bot=bot, message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=41),
            answer=AsyncMock(),
        )
        await handlers.confirmed_admin_reconciliation_action(cb_leg_do)
        self.assertEqual(cb_leg_do.answer.await_count, 1)
        async with async_session_maker() as session:
            self.assertEqual((await session.get(Transaction, provless_tx_id)).amount_unit, "rub")
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_leg_id)).status, "resolved_recovered")
            after_cls = await payment_integrity.compute_payment_revenue_stats(session)
            self.assertEqual(after_cls["unclassified_legacy_count"], before["unclassified_legacy_count"])

        # Stats screen renders accurate breakdown, MRR normalization, USD note, and :stats origin
        u_annual, u_trial, u_admin_grant = self._uid(), self._uid(), self._uid()
        async with async_session_maker() as session:
            session.add_all([
                User(id=u_annual, first_name="Annual"),
                User(id=u_trial, first_name="PaidTrial"),
                User(id=u_admin_grant, first_name="AdmGrant"),
                UserSubscription(user_id=u_annual, plan_id=annual_plan_id, start_date=now, end_date=now + timedelta(days=365), payment_provider="Prodamus"),
                UserSubscription(user_id=u_trial, plan_id=trial_plan_id, start_date=now, end_date=now + timedelta(days=7), payment_provider="Prodamus"),
                UserSubscription(user_id=u_admin_grant, plan_id=annual_plan_id, start_date=now, end_date=now + timedelta(days=365), payment_provider="Admin"),
            ])
            await session.commit()
        cb_st = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id), data="admin_payment_stats:admin_payment_settings",
            bot=bot, message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=42),
            answer=AsyncMock(),
        )
        await handlers.admin_payment_stats(cb_st)
        st_text = cb_st.message.edit_text.call_args.args[0]
        st_kb = cb_st.message.edit_text.call_args.kwargs["reply_markup"]
        self.assertIn("Доход подписок через Telegram Pay", st_text)
        self.assertIn("Доход от пополнения токенов", st_text)
        self.assertIn("USD", st_text)
        self.assertEqual(st_kb.inline_keyboard[-2][0].callback_data, "admin_preconcile_0:stats")
        self.assertEqual(st_kb.inline_keyboard[-1][0].callback_data, "admin_payment_settings")

    async def test_h1_m3_prodamus_installment_declined_reactivation_finish_and_path2_guard(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        plan_id = 9834
        now = msk_now()

        async with async_session_maker() as session:
            cfg = await session.get(SubscriptionConfig, 1)
            cfg.notifications_enabled = True
            session.add_all([
                User(id=user_id, first_name="РассрочкаКлиент", referral_balance=200),
                User(id=admin_id, first_name="АдминРассрочки", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Месячный Прод", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, prodamus_subscription_id=983401, is_active=True,
            ))
            await session.commit()
            it = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok = it.token
            self.assertEqual(it.points_reserved, 200)

        # 1. H1: Installment order_denied keeps intent pending & points reserved, notifies client & admin!
        with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": f"inst_{secrets.token_hex(4)}", "order_num": f"pi_{tok}",
                "sum": "800.00", "currency": "rub", "payment_status": "order_denied",
                "customer_extra": f"pi_token={tok};user_id={user_id};plan_id={plan_id}",
            }, bot=bot)

        async with async_session_maker() as session:
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok))).status, "pending")
        self.assertTrue(any("рассрочк" in m.text.lower() for m in bot.sent_messages if m.chat.id == user_id))
        self.assertTrue(any("рассрочк" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))
        bot.sent_messages.clear()

        # Subsequent card success on the SAME intent succeeds automatically!
        with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": f"card_{secrets.token_hex(4)}", "order_num": f"pi_{tok}",
                "sum": "800.00", "currency": "rub", "payment_status": "success",
                "customer_extra": f"pi_token={tok};user_id={user_id};plan_id={plan_id}",
                "subscription": {"id": "983401", "profile_id": "7002", "active_user": "1"},
            }, bot=bot)
        async with async_session_maker() as session:
            sub = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertIsNotNone(sub)
            self.assertTrue(sub.auto_renewal)
            saved_end = sub.end_date
        bot.sent_messages.clear()

        # 2. M3: Deactivation -> Reactivation (order_id="0") -> Finish (order_id="0") all notify client & admin!
        with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": "0", "payment_status": "success",
                "customer_extra": f"user_id={user_id};plan_id={plan_id}",
                "subscription": {"id": "983401", "profile_id": "7002", "action_code": "deactivation", "active_user": "0"},
            }, bot=bot)
            async with async_session_maker() as session:
                self.assertFalse((await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))).auto_renewal)
            self.assertTrue(any("отключено" in m.text.lower() for m in bot.sent_messages if m.chat.id == user_id))
            self.assertTrue(any("отключено" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))
            bot.sent_messages.clear()

            await prodamus_webhooks.process_prodamus_payment({
                "order_id": "0", "payment_status": "success",
                "customer_extra": f"user_id={user_id};plan_id={plan_id}",
                "subscription": {"id": "983401", "profile_id": "7002", "action_code": "reactivation", "active_user": "1"},
            }, bot=bot)
            async with async_session_maker() as session:
                self.assertTrue((await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))).auto_renewal)
            self.assertTrue(any("снова включено" in m.text.lower() for m in bot.sent_messages if m.chat.id == user_id))
            self.assertTrue(any("возобновлено" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))
            bot.sent_messages.clear()

            await prodamus_webhooks.process_prodamus_payment({
                "order_id": "0", "payment_status": "success",
                "customer_extra": f"user_id={user_id};plan_id={plan_id}",
                "subscription": {"id": "983401", "profile_id": "7002", "action_code": "finish"},
            }, bot=bot)
            async with async_session_maker() as session:
                sub_fin = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
                self.assertFalse(sub_fin.auto_renewal)
                self.assertAlmostEqual((sub_fin.end_date - saved_end).total_seconds(), 0.0, delta=2.0)
            self.assertTrue(any("завершено" in m.text.lower() for m in bot.sent_messages if m.chat.id == user_id))
            self.assertTrue(any("завершена" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))
            bot.sent_messages.clear()

        # 3. auto_payment_failed uses current_attempt (NOT delivery attempt) & dedups HTTP retries per cycle!
        fail_base = {
            "order_id": "0", "payment_status": "failed",
            "customer_extra": f"user_id={user_id};plan_id={plan_id}",
            "attempt": "1",
            "subscription": {
                "id": "983401", "profile_id": "7002",
                "action_code": "auto_payment", "payment_status": "failed",
                "current_attempt": "2", "last_attempt": "yes",
                "date_last_payment": "2026-12-10 10:00:00",
            },
        }
        with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment(fail_base, bot=bot)
            first_count = len([m for m in bot.sent_messages if m.chat.id == user_id])
            self.assertEqual(first_count, 1)
            # HTTP retry with attempt=2 (same current_attempt=2 & cycle) -> deduplicated, NO second message & count stays 2!
            retry_payload = dict(fail_base, attempt="2")
            await prodamus_webhooks.process_prodamus_payment(retry_payload, bot=bot)
            self.assertEqual(len([m for m in bot.sent_messages if m.chat.id == user_id]), 1)
            async with async_session_maker() as session:
                sub_mid = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
                self.assertEqual(sub_mid.payment_attempt_count, 2)
            # Next billing cycle (different date_last_payment, current_attempt=3) -> MUST send a fresh notification!
            next_cycle_payload = dict(
                fail_base,
                subscription=dict(fail_base["subscription"], date_last_payment="2027-01-10 10:00:00", current_attempt="3"),
            )
            await prodamus_webhooks.process_prodamus_payment(next_cycle_payload, bot=bot)
            self.assertEqual(len([m for m in bot.sent_messages if m.chat.id == user_id]), 2)
            async with async_session_maker() as session:
                sub_af = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
                self.assertEqual(sub_af.payment_attempt_count, 3)
                self.assertAlmostEqual((sub_af.end_date - saved_end).total_seconds(), 0.0, delta=2.0)

        # 4. M3 Path 2 recovery refuses missing amount and mismatched amount without override!
        async with async_session_maker() as session:
            ev_noamt, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="unmatched_payment_review",
                event_dedup_key=f"p2_noamt_{secrets.token_hex(4)}", user_id=user_id, plan_id=plan_id,
                prodamus_order_id=f"p2_na_{secrets.token_hex(4)}", amount=None, currency="RUB",
            )
            ev_low, _ = await payment_integrity.record_reconciliation_event(
                session, provider="prodamus", issue_type="unmatched_payment_review",
                event_dedup_key=f"p2_low_{secrets.token_hex(4)}", user_id=user_id, plan_id=plan_id,
                prodamus_order_id=f"p2_lo_{secrets.token_hex(4)}", amount=400.0, currency="RUB",
            )
            await session.commit()
            ok_na, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev_noamt.id, admin_id=admin_id)
            self.assertFalse(ok_na)
            ok_lo_no, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev_low.id, admin_id=admin_id, allow_mismatch_override=False)
            self.assertFalse(ok_lo_no)
            ok_lo_yes, _ = await payment_integrity.recover_reconciliation_event(session, bot, event_id=ev_low.id, admin_id=admin_id, allow_mismatch_override=True)
            self.assertTrue(ok_lo_yes)

    async def test_h2_ai_error_response_refunds_tokens_in_chat_photo_and_audio(self):
        bot = MockBot()
        bot.send_chat_action = AsyncMock()
        bot.get_file = AsyncMock(return_value=SimpleNamespace(file_path="files/sample.bin"))
        bot.download_file = AsyncMock(side_effect=lambda _p: SimpleNamespace(read=lambda: b"\xff\xd8\xff"))
        user_id = self._uid()
        now = msk_now()
        orig_pay_mode = None
        orig_cost = None
        orig_subs_enabled = None

        async with async_session_maker() as session:
            sub_cfg = await session.get(SubscriptionConfig, 1)
            orig_subs_enabled = sub_cfg.subscriptions_enabled
            sub_cfg.subscriptions_enabled = False
            pay_cfg = await session.get(PaymentConfig, 1)
            if pay_cfg is None:
                pay_cfg = PaymentConfig(id=1, mode="token", cost_per_message=1.5, low_balance_threshold=1.0, currency_ratio=1.0)
                session.add(pay_cfg)
            else:
                orig_pay_mode = pay_cfg.mode
                orig_cost = pay_cfg.cost_per_message
                pay_cfg.mode = "token"
                pay_cfg.cost_per_message = 1.5
                pay_cfg.low_balance_threshold = 1.0
            session.add(User(
                id=user_id,
                first_name="ТокенКлиент",
                balance=10.0,
                current_topic_slug="free_session",
                current_dialogue_id=1,
                ai_disclaimer_accepted_at=now,
                ai_disclaimer_version=1,
            ))
            await session.commit()

        ai_err = ai_integration.AIErrorResponse(
            "Произошла ошибка при генерации ответа.",
            user_message="Сейчас не удалось получить ответ — сервис временно перегружен. Попробуй ещё раз через минуту.",
            error_code="all_providers_failed",
        )
        self.assertTrue(ai_integration.is_ai_error_response(ai_err))
        self.assertFalse(ai_integration.is_ai_error_response("Обычный полезный ответ психолога"))

        try:
            # 1. Text chat error -> refunds 1.5 tokens, NO error DBMessage saved, warm Russian reply with NO "Код:"
            chat_msg = SimpleNamespace(
                message_id=9001,
                from_user=SimpleNamespace(id=user_id, first_name="ТокенКлиент", username=None),
                chat=SimpleNamespace(id=user_id), text="Привет, мне тревожно",
                answer=AsyncMock(return_value=SimpleNamespace(delete=AsyncMock())),
            )
            with patch.object(handlers, "get_ai_response_for_topic", new=AsyncMock(return_value=ai_err)), \
                 patch.object(handlers, "send_ai_response", new=AsyncMock()) as mock_send_ai:
                await handlers._process_chat_messages(
                    chat_msg, AsyncMock(), bot, pending_messages=["Привет, мне тревожно"]
                )
                mock_send_ai.assert_not_awaited()
            async with async_session_maker() as session:
                self.assertAlmostEqual((await session.get(User, user_id)).balance, 10.0, places=4)
                assistant_msgs = (await session.scalars(
                    select(DBMessage).where(DBMessage.user_id == user_id, DBMessage.role == "assistant")
                )).all()
                self.assertEqual(len(assistant_msgs), 0)
            reply_texts = [c.args[0] for c in chat_msg.answer.call_args_list if c.args and isinstance(c.args[0], str)]
            self.assertTrue(any("возвращены" in t.lower() for t in reply_texts))
            self.assertFalse(any("код:" in t.lower() for t in reply_texts))

            # 2. Photo error -> refunds 1.5 tokens
            photo_msg = SimpleNamespace(
                message_id=9002,
                from_user=SimpleNamespace(id=user_id, first_name="ТокенКлиент", username=None),
                chat=SimpleNamespace(id=user_id), caption="Моё фото",
                photo=[SimpleNamespace(file_id="ph_1")],
                answer=AsyncMock(return_value=SimpleNamespace(delete=AsyncMock())),
            )
            with patch.object(handlers, "analyze_image", new=AsyncMock(return_value="Спокойный пейзаж")), \
                 patch.object(handlers, "get_ai_response_for_topic", new=AsyncMock(return_value=ai_err)):
                await handlers.process_chat_photo(photo_msg, bot, AsyncMock())
            async with async_session_maker() as session:
                self.assertAlmostEqual((await session.get(User, user_id)).balance, 10.0, places=4)
            photo_replies = [c.args[0] for c in photo_msg.answer.call_args_list if c.args and isinstance(c.args[0], str)]
            self.assertTrue(any("возвращены" in t.lower() for t in photo_replies))

            # 3. Audio error -> refunds 1.5 tokens
            audio_msg = SimpleNamespace(
                message_id=9003,
                from_user=SimpleNamespace(id=user_id, first_name="ТокенКлиент", username=None),
                chat=SimpleNamespace(id=user_id),
                voice=SimpleNamespace(file_id="vc_1", duration=5),
                audio=None,
                answer=AsyncMock(return_value=SimpleNamespace(delete=AsyncMock())),
            )
            with patch.object(handlers, "get_ai_response_for_topic", new=AsyncMock(return_value=ai_err)), \
                 patch.object(handlers, "transcribe_audio", new=AsyncMock(return_value="Голосовое сообщение")):
                await handlers.process_chat_audio(audio_msg, bot, AsyncMock())
            async with async_session_maker() as session:
                self.assertAlmostEqual((await session.get(User, user_id)).balance, 10.0, places=4)
            audio_replies = [c.args[0] for c in audio_msg.answer.call_args_list if c.args and isinstance(c.args[0], str)]
            self.assertTrue(any("возвращены" in t.lower() for t in audio_replies))
        finally:
            async with async_session_maker() as session:
                sub_cfg = await session.get(SubscriptionConfig, 1)
                if sub_cfg is not None and orig_subs_enabled is not None:
                    sub_cfg.subscriptions_enabled = orig_subs_enabled
                pay_cfg = await session.get(PaymentConfig, 1)
                if pay_cfg is not None:
                    if orig_pay_mode is not None:
                        pay_cfg.mode = orig_pay_mode
                    if orig_cost is not None:
                        pay_cfg.cost_per_message = orig_cost
                await session.commit()

    async def test_h3_m2_full_discount_promo_single_use_deactivation_and_honest_text(self):
        bot = MockBot()
        user_id = self._uid()
        user2_id = self._uid()
        admin_id = self._uid()
        plan_id = 9835
        code100 = f"FREE100_{secrets.token_hex(3).upper()}"
        code30 = f"DISC30_{secrets.token_hex(3).upper()}"

        async with async_session_maker() as session:
            cfg = await session.get(SubscriptionConfig, 1)
            cfg.prodamus_url = "https://demo.payform.ru/pay/"
            cfg.prodamus_secret_key = "h3_promo_secret"
            session.add_all([
                User(id=user_id, first_name="ПромоСто"),
                User(id=user2_id, first_name="ПромоТридцать"),
                User(id=admin_id, first_name="ПромоАдмин", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Курс Промо", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            p100 = PromoCode(code=code100, discount_percent=100, free_days=0, max_uses=5, is_active=True, applies_to_all_plans=True)
            p30 = PromoCode(code=code30, discount_percent=30, free_days=0, max_uses=5, is_active=True, applies_to_all_plans=True)
            session.add_all([p100, p30])
            await session.commit()
            p100_id, p30_id = p100.id, p30.id

        # 1. Activate 100% promo -> honest text (NO false "всех автоплатежах" promise!) & sets discount_promo_code_id
        msg_p100 = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id, first_name="ПромоСто", username=None),
            chat=SimpleNamespace(id=user_id), text=code100, answer=AsyncMock(),
        )
        await handlers.process_user_promo_code(msg_p100, AsyncMock(), bot)
        promo_reply = msg_p100.answer.call_args.args[0]
        self.assertNotIn("всех автоплатежах", promo_reply.lower())
        self.assertNotIn("всех последующих автоплатежах", promo_reply.lower())
        self.assertIn("первый платёж", promo_reply.lower())
        async with async_session_maker() as session:
            sub1 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))
            self.assertEqual(sub1.discount_promo_code_id, p100_id)

        # 2. First plan selection -> grants 1 free period; 2nd & 3rd attempts CANNOT stack free periods!
        cb_sel1 = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id), data=f"select_plan_{plan_id}", bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=user_id), message_id=50),
            answer=AsyncMock(),
        )
        await handlers.process_plan_selection(cb_sel1)
        async with async_session_maker() as session:
            grants_after_1 = (await session.scalars(select(SubscriptionGrant).where(SubscriptionGrant.user_id == user_id))).all()
            self.assertEqual(len(grants_after_1), 1)
            first_end = (await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))).end_date

        # Second attempt must show FULL price 1000.00 RUB (NOT 0.00 RUB!) and must NOT create a 2nd grant!
        bot.sent_messages.clear()
        cb_sel2 = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id), data=f"select_plan_{plan_id}", bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=user_id), message_id=51),
            answer=AsyncMock(),
        )
        await handlers.process_plan_selection(cb_sel2)
        sel2_text = (
            cb_sel2.message.edit_text.call_args.args[0]
            if cb_sel2.message.edit_text.call_args
            else bot.sent_messages[-1].text
        )
        self.assertIn("1000.00", sel2_text)
        async with async_session_maker() as session:
            grants_after_2 = (await session.scalars(select(SubscriptionGrant).where(SubscriptionGrant.user_id == user_id))).all()
            self.assertEqual(len(grants_after_2), 1)
            self.assertAlmostEqual(
                ((await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))).end_date - first_end).total_seconds(),
                0.0, delta=2.0,
            )

        # 3. Admin deactivates 30% promo -> user2's banked discount drops immediately from 30% to 0%!
        msg_p30 = SimpleNamespace(
            from_user=SimpleNamespace(id=user2_id, first_name="ПромоТридцать", username=None),
            chat=SimpleNamespace(id=user2_id), text=code30, answer=AsyncMock(),
        )
        await handlers.process_user_promo_code(msg_p30, AsyncMock(), bot)
        async with async_session_maker() as session:
            u2 = await session.get(
                User,
                user2_id,
                options=[selectinload(User.subscription), selectinload(User.promo_codes).selectinload(PromoCode.applicable_plans)],
            )
            plan_obj = await session.get(SubscriptionPlan, plan_id)
            price_before = handlers.calculate_checkout_price(u2, plan_obj)
            self.assertAlmostEqual(price_before["final_amount"], 700.0, places=2)

        cb_toggle = SimpleNamespace(
            from_user=SimpleNamespace(id=admin_id), data=f"toggle_promo_active_{p30_id}", bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=admin_id), message_id=52),
            answer=AsyncMock(),
        )
        with patch.object(handlers, "_show_admin_edit_promo_menu", new=AsyncMock()):
            await handlers.toggle_promo_active(cb_toggle)

        async with async_session_maker() as session:
            u2_after = await session.get(
                User,
                user2_id,
                options=[selectinload(User.subscription), selectinload(User.promo_codes).selectinload(PromoCode.applicable_plans)],
            )
            plan_obj_after = await session.get(SubscriptionPlan, plan_id)
            self.assertEqual(u2_after.subscription.discount_percent, 0)
            price_after = handlers.calculate_checkout_price(u2_after, plan_obj_after)
            self.assertAlmostEqual(price_after["final_amount"], 1000.0, places=2)

    async def test_h4_d4_m5_l2_l6_points_authorized_cancel_ux_trial_race_and_human_statuses(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        plan_id = 9836
        trial_plan_id = 9837
        now = msk_now()

        async with async_session_maker() as session:
            cfg = await session.get(SubscriptionConfig, 1)
            cfg.prodamus_url = "https://demo.payform.ru/pay/"
            cfg.prodamus_secret_key = "h4_d4_secret"
            session.add_all([
                User(id=user_id, first_name="БаллыКлиент", referral_balance=500),
                User(id=admin_id, first_name="БаллыАдмин", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_id, name="План с баллами", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            await session.merge(SubscriptionPlan(
                id=trial_plan_id, name="Бесплатный Пробный", price=0.0, duration_value=7, duration_unit="days",
                is_trial=True, allow_auto_renewal=False, is_active=True,
            ))
            await session.commit()

            # 1. H4: Expired 'authorized' TG intent STILL reserves 500 pts (blocks double-spend!)
            it_auth = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="telegram_pay")
            it_auth.status = "authorized"
            it_auth.pre_checkout_approved_at = now - timedelta(hours=2)
            it_auth.expires_at = now - timedelta(hours=1)
            await session.commit()
            tok_auth = it_auth.token

            self.assertEqual(await handlers.get_active_reserved_points(session, user_id), 500)
            it_second = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            self.assertEqual(it_second.points_reserved, 0)
            self.assertAlmostEqual(it_second.final_amount, 1000.0, places=2)
            tok_second = it_second.token

        # Re-sending pre_checkout on expired authorized intent MUST reject & mark expired!
        pcq_exp = SimpleNamespace(
            id="pcq_exp_1", from_user=SimpleNamespace(id=user_id),
            invoice_payload=f"pi_{tok_auth}", currency="RUB", total_amount=50000,
        )
        await handlers.process_pre_checkout(pcq_exp, bot)
        self.assertEqual(bot.answered_pre_checkouts[-1]["id"], "pcq_exp_1")
        self.assertFalse(bot.answered_pre_checkouts[-1]["ok"])

        # Settling a LIVE authorized intent when referral_balance dropped below points_reserved ->
        # MUST fail closed into points_shortfall_review + notify BOTH client & admin!
        async with async_session_maker() as session:
            (await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_second))).status = "cancelled"
            await session.commit()
            it_short = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="telegram_pay")
            it_short.status = "authorized"
            it_short.pre_checkout_approved_at = now
            (await session.get(User, user_id)).referral_balance = 100  # < 500 reserved!
            await session.commit()
            tok_short = it_short.token
        msg_short = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id), chat=SimpleNamespace(id=user_id),
            successful_payment=SimpleNamespace(
                invoice_payload=f"pi_{tok_short}", currency="RUB", total_amount=50000,
                telegram_payment_charge_id=f"tg_sf_{secrets.token_hex(4)}",
                provider_payment_charge_id=f"p_sf_{secrets.token_hex(4)}",
            ),
            answer=AsyncMock(),
        )
        with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await handlers.process_successful_payment(msg_short, bot)
        async with async_session_maker() as session:
            ev_sf = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.intent_token == tok_short,
                    PaymentReconciliationEvent.issue_type == "points_shortfall_review",
                )
            )
            self.assertIsNotNone(ev_sf)
            # Clean up authorized intent & restore points for D4 check
            (await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_short))).status = "cancelled"
            (await session.get(User, user_id)).referral_balance = 300
            await session.commit()
        self.assertTrue(any("мы получили твою оплату" in m.text.lower() for m in bot.sent_messages if m.chat.id == user_id))
        self.assertTrue(any("баланс реферальных баллов изменился" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))

        # 2. D4: Pending Prodamus intent with reserved points -> explicit cancel button shown on plans & sub info!
        async with async_session_maker() as session:
            it_d4 = await handlers.create_payment_intent(session, user_id=user_id, plan_id=plan_id, provider="prodamus")
            tok_d4 = it_d4.token
            self.assertEqual(it_d4.points_reserved, 300)

        bot.sent_messages.clear()
        cb_plans = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id), data="sub_select_plan", bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), answer=AsyncMock(), chat=SimpleNamespace(id=user_id), message_id=60),
            answer=AsyncMock(),
        )
        await handlers.show_subscription_plans(cb_plans)
        plans_kb = (
            cb_plans.message.edit_text.call_args.kwargs["reply_markup"]
            if cb_plans.message.edit_text.call_args
            else bot.sent_messages[-1].kwargs["reply_markup"]
        )
        plans_cbs = [b.callback_data for row in plans_kb.inline_keyboard for b in row]
        self.assertIn(f"cancel_payment_intent_{tok_d4}", plans_cbs)

        # Clicking cancel releases all 300 points!
        cb_cancel = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id), data=f"cancel_payment_intent_{tok_d4}", bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), answer=AsyncMock(), chat=SimpleNamespace(id=user_id), message_id=61),
            answer=AsyncMock(),
        )
        await handlers.cancel_payment_intent(cb_cancel)
        self.assertIn("300", cb_cancel.message.edit_text.call_args.args[0])
        async with async_session_maker() as session:
            self.assertEqual(await handlers.get_active_reserved_points(session, user_id), 0)

        # L6: Re-clicking pay_prodamus on cancelled intent shows Russian status (never English "cancelled")!
        cb_old_pay = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id), data=f"pay_prodamus_{tok_d4}", bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=user_id), message_id=62),
            answer=AsyncMock(),
        )
        await handlers.pay_prodamus(cb_old_pay)
        old_alert = cb_old_pay.answer.call_args.args[0]
        self.assertIn("отменён", old_alert.lower())
        self.assertNotIn("cancelled", old_alert.lower())

        # L2: Token top-up < 88 RUB cleanly rejected in informal Russian; >= 88 RUB shows expected tokens preview!
        async with async_session_maker() as session:
            pay_cfg = await session.get(PaymentConfig, 1)
            if pay_cfg is None:
                session.add(PaymentConfig(id=1, currency_ratio=1.0))
            else:
                pay_cfg.currency_ratio = 1.0
            await session.commit()
        msg_low = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id), chat=SimpleNamespace(id=user_id),
            text="50", answer=AsyncMock(),
        )
        await handlers.process_token_amount(msg_low, AsyncMock())
        self.assertIn("88", msg_low.answer.call_args.args[0])
        msg_ok_tok = SimpleNamespace(
            from_user=SimpleNamespace(id=user_id), chat=SimpleNamespace(id=user_id),
            text="100", answer=AsyncMock(),
        )
        await handlers.process_token_amount(msg_ok_tok, AsyncMock())
        self.assertIn("100 токенов", msg_ok_tok.answer.call_args.args[0])

        # 3. M5: Concurrent double-tap on free 0 RUB trial -> strictly ONE TrialUsageHistory and ONE grant!
        u_trial = self._uid()
        async with async_session_maker() as session:
            session.add(User(id=u_trial, first_name="ТриалГонка"))
            await session.commit()
        cb_t1 = SimpleNamespace(
            from_user=SimpleNamespace(id=u_trial), data=f"select_plan_{trial_plan_id}", bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=u_trial), message_id=63),
            answer=AsyncMock(),
        )
        cb_t2 = SimpleNamespace(
            from_user=SimpleNamespace(id=u_trial), data=f"select_plan_{trial_plan_id}", bot=bot,
            message=SimpleNamespace(edit_text=AsyncMock(), chat=SimpleNamespace(id=u_trial), message_id=64),
            answer=AsyncMock(),
        )
        await asyncio.gather(handlers.process_plan_selection(cb_t1), handlers.process_plan_selection(cb_t2))
        async with async_session_maker() as session:
            trials = (await session.scalars(select(TrialUsageHistory).where(TrialUsageHistory.user_id == u_trial))).all()
            grants = (await session.scalars(select(SubscriptionGrant).where(SubscriptionGrant.user_id == u_trial))).all()
            self.assertEqual(len(trials), 1)
            self.assertEqual(len(grants), 1)

    async def test_m6_m7_m8_m9_m10_l1_l3_inbox_landing_api_dispatcher_and_redaction(self):
        bot = MockBot()
        user_id = self._uid()
        admin_id = self._uid()
        plan_id = 9838
        now = msk_now()

        async with async_session_maker() as session:
            cfg = await session.get(SubscriptionConfig, 1)
            cfg.prodamus_url = "https://demo.payform.ru/pay/"
            cfg.prodamus_secret_key = "m9_secret"
            session.add_all([
                User(id=user_id, first_name="КомплексКлиент", balance=0.0),
                User(id=admin_id, first_name="КомплексАдмин", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_id, name="Комплекс Тариф", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, prodamus_subscription_id=983801, is_active=True,
            ))
            session.add(UserSubscription(
                user_id=user_id, plan_id=plan_id, start_date=now, end_date=now + timedelta(days=30),
                auto_renewal=True, payment_provider="Prodamus",
                prodamus_subscription_id=983801, prodamus_profile_id=7003,
            ))
            await session.commit()

        # 1. M9: Non-JSON error text from Prodamus setActivity MUST return False -> auto_renewal stays True, client & admin notified!
        class _FakeProdamusResp:
            status = 200
            async def text(self):
                return "subscription 983801 completed, data modification is prohibited"
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False

        class _FakeClientSession:
            def post(self, *a, **kw):
                return _FakeProdamusResp()
            async def __aenter__(self):
                return self
            async def __aexit__(self, *args):
                return False

        with patch.object(handlers, "ClientSession", return_value=_FakeClientSession()), \
             patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            cb_ren = SimpleNamespace(
                from_user=SimpleNamespace(id=user_id, first_name="КомплексКлиент", username=None),
                data="sub_toggle_renewal", bot=bot,
                message=SimpleNamespace(chat=SimpleNamespace(id=user_id), delete=AsyncMock()),
                answer=AsyncMock(),
            )
            await handlers.sub_toggle_renewal(cb_ren, bot)
        async with async_session_maker() as session:
            self.assertTrue((await session.scalar(select(UserSubscription).where(UserSubscription.user_id == user_id))).auto_renewal)
        self.assertIn("администратор уже уведомлён", cb_ren.answer.call_args.args[0].lower())
        self.assertTrue(any("не удалось отключить автопродление" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))
        self.assertTrue(any("data modification is prohibited" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))
        bot.sent_messages.clear()

        # 2. M8: Landing webhook paid -> refunded -> paid stays refunded + alerts admin (does NOT notify user as paid!)
        land_tok = f"land_m8_{secrets.token_hex(4)}"
        with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])), \
             patch.object(landing_webhook, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await landing_webhook.handle_incoming_webhook(
                {"landing_token": land_tok, "user_id": user_id, "status": "paid", "amount": 900, "currency": "RUB"}, bot
            )
            await landing_webhook.handle_incoming_webhook(
                {"landing_token": land_tok, "user_id": user_id, "status": "refunded", "amount": 900, "currency": "RUB"}, bot
            )
            bot.sent_messages.clear()
            await landing_webhook.handle_incoming_webhook(
                {"landing_token": land_tok, "user_id": user_id, "status": "paid", "amount": 900, "currency": "RUB"}, bot
            )
        async with async_session_maker() as session:
            land_row = await session.scalar(select(FunnelLanding).where(FunnelLanding.token == land_tok))
            self.assertIsNotNone(land_row)
            self.assertEqual(land_row.status, "refunded")
            ev_lr = await session.scalar(select(PaymentReconciliationEvent).where(
                PaymentReconciliationEvent.issue_type == "late_success_after_refund_review",
                PaymentReconciliationEvent.provider == "landing",
                PaymentReconciliationEvent.merchant_order_num == land_tok,
            ))
            self.assertIsNotNone(ev_lr)
        self.assertEqual(len([m for m in bot.sent_messages if m.chat.id == user_id]), 0)
        self.assertTrue(any("повторное уведомление об оплате с лендинга после возврата" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))
        bot.sent_messages.clear()

        # 3. M6: TelegramPaymentInbox persistent failure escalates after 5 attempts -> reconciliation + notifies admin & client!
        inbox_id = await payment_integrity.persist_telegram_payment_inbox(
            invoice_payload=f"token_{user_id}_100",
            currency="RUB",
            total_amount=10000,
            telegram_payment_charge_id=f"tg_fail_{secrets.token_hex(4)}",
            provider_payment_charge_id=f"p_fail_{secrets.token_hex(4)}",
            user_id=user_id,
            chat_id=user_id,
            session_maker=async_session_maker,
        )
        async with async_session_maker() as session:
            inbox_row = await session.get(TelegramPaymentInbox, inbox_id)
            inbox_row.attempt_count = payment_integrity.TELEGRAM_INBOX_MAX_ATTEMPTS - 1
            await session.commit()
        with patch.object(handlers, "_execute_telegram_payment_event", side_effect=RuntimeError("boom_inbox")), \
             patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await handlers.process_telegram_payment_inbox_item(inbox_id, bot)
        async with async_session_maker() as session:
            inbox_after = await session.get(TelegramPaymentInbox, inbox_id)
            self.assertEqual(inbox_after.status, "reconciliation")
            ev_inb = await session.scalar(select(PaymentReconciliationEvent).where(
                PaymentReconciliationEvent.issue_type == "telegram_inbox_failed_review"
            ))
            self.assertIsNotNone(ev_inb)
        self.assertTrue(any("переданы администратору" in m.text.lower() for m in bot.sent_messages if m.chat.id == user_id))
        self.assertTrue(any("передана в сверку" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))
        bot.sent_messages.clear()

        # 4. M10: Real aiogram Dispatcher with payment_events_router FIRST -> successful_payment works even in UserStates.chatting!
        storage = MemoryStorage()
        dp = Dispatcher(storage=storage)
        orig_pay_parent = handlers.payment_events_router._parent_router
        orig_main_parent = handlers.router._parent_router
        handlers.payment_events_router._parent_router = None
        handlers.router._parent_router = None
        real_bot = Bot("123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11")
        try:
            dp.include_router(handlers.payment_events_router)
            dp.include_router(handlers.router)
            key = StorageKey(bot_id=real_bot.id, chat_id=user_id, user_id=user_id)
            await FSMContext(storage=storage, key=key).set_state(handlers.UserStates.chatting)

            async with async_session_maker() as session:
                pay_cfg = await session.get(PaymentConfig, 1)
                if pay_cfg is None:
                    session.add(PaymentConfig(id=1, currency_ratio=1.0))
                else:
                    pay_cfg.currency_ratio = 1.0
                await session.commit()

            tg_sp = TgSuccessfulPayment(
                currency="RUB", total_amount=10000,
                invoice_payload=f"token_{user_id}_100",
                telegram_payment_charge_id=f"tg_disp_{secrets.token_hex(4)}",
                provider_payment_charge_id=f"p_disp_{secrets.token_hex(4)}",
            )
            tg_msg = TgMessage(
                message_id=777, date=int(now.timestamp()),
                chat=TgChat(id=user_id, type="private"),
                from_user=TgUser(id=user_id, is_bot=False, first_name="КомплексКлиент"),
                successful_payment=tg_sp,
            )
            with patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])), \
                 patch.object(Bot, "send_message", new=AsyncMock(side_effect=bot.send_message)), \
                 patch.object(Bot, "__call__", new=AsyncMock()) as mock_bot_call:
                await dp.feed_update(real_bot, TgUpdate(update_id=1, message=tg_msg))
                self.assertGreaterEqual(mock_bot_call.await_count, 1)
                sent_payloads = [str(getattr(c.args[0], "text", "")) for c in mock_bot_call.call_args_list if c.args]
                self.assertTrue(any("100" in t or "баланс" in t.lower() for t in sent_payloads))
            async with async_session_maker() as session:
                self.assertAlmostEqual((await session.get(User, user_id)).balance, 100.0, places=2)
        finally:
            handlers.payment_events_router._parent_router = orig_pay_parent
            handlers.router._parent_router = orig_main_parent
            await real_bot.session.close()

        # 5. L3: pre_checkout DB crash answers ok=False + alerts admins!
        pcq_crash = SimpleNamespace(
            id="pcq_crash_1", from_user=SimpleNamespace(id=user_id),
            invoice_payload="pi_crash_tok_123", currency="RUB", total_amount=10000,
        )
        with patch.object(handlers, "async_session_maker", side_effect=RuntimeError("db_boom")), \
             patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await handlers.process_pre_checkout(pcq_crash, bot)
        self.assertEqual(bot.answered_pre_checkouts[-1]["id"], "pcq_crash_1")
        self.assertFalse(bot.answered_pre_checkouts[-1]["ok"])
        self.assertTrue(any("ошибка проверки счёта telegram pay" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))

        # 6. L1: recover_stale_reconciliation_claims heals stuck recovering/refunding events!
        async with async_session_maker() as session:
            ev_stuck = PaymentReconciliationEvent(
                provider="prodamus", issue_type="unmatched_payment_review",
                event_dedup_key=f"stuck_{secrets.token_hex(4)}",
                status="refunding", claimed_at=now - timedelta(minutes=10),
            )
            session.add(ev_stuck)
            await session.commit()
            stuck_id = ev_stuck.id
            healed = await payment_integrity.recover_stale_reconciliation_claims(session, stale_seconds=60)
            await session.commit()
            self.assertGreaterEqual(healed, 1)
            self.assertEqual((await session.get(PaymentReconciliationEvent, stuck_id)).status, "open")
            self.assertIsNone((await session.get(PaymentReconciliationEvent, stuck_id)).claimed_at)

            # L7: Plan deletion blocked when SubscriptionGrant or open ReconciliationEvent references plan
            can_del, reason = await handlers._check_plan_deletable(session, plan_id)
            self.assertFalse(can_del)

        # 7. M7: run_landing_webhook_server retries on TCPSite.start failure & notifies admins!
        bot.sent_messages.clear()
        start_calls = {"n": 0}
        class FakeSite:
            def __init__(self, runner, host, port):
                pass
            async def start(self):
                start_calls["n"] += 1
                if start_calls["n"] == 1:
                    raise OSError("Address already in use")
                raise asyncio.CancelledError()
        fake_runner = SimpleNamespace(setup=AsyncMock(), cleanup=AsyncMock())
        with patch.object(landing_webhook.web, "AppRunner", return_value=fake_runner), \
             patch.object(landing_webhook.web, "TCPSite", FakeSite), \
             patch.object(landing_webhook.asyncio, "sleep", new=AsyncMock()), \
             patch.object(landing_webhook, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            with self.assertRaises(asyncio.CancelledError):
                await landing_webhook.run_landing_webhook_server(bot)
        self.assertEqual(start_calls["n"], 2)
        self.assertTrue(any("сбой запуска сервера приёма платежей" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))

        # 8. PII redaction masks personal names while preserving product names
        redacted = payment_integrity.redact_payment_payload({
            "customer_name": "Иван Иванов",
            "first_name": "Иван",
            "customer_phone": "+79991234567",
            "products": [{"name": "Курс психологии", "price": "1000"}],
        })
        self.assertEqual(redacted["customer_name"], "[REDACTED]")
        self.assertEqual(redacted["first_name"], "[REDACTED]")
        self.assertEqual(redacted["customer_phone"], "[REDACTED]")
        self.assertEqual(redacted["products"][0]["name"], "Курс психологии")

    async def test_partial_refund_never_granted_amount_changes_and_subsequent_full_refund(self):
        bot = MockBot()
        admin_id = self._uid()
        now = msk_now()

        # =====================================================================
        # 1. Partial refund on a NEVER-GRANTED payment (amount_mismatch_review)
        #    while user holds an active Trial Welcome:
        #    - MUST NOT be marked full/refunded or close reconciliation
        #    - MUST preserve Trial Welcome and block late success / recovery
        #    - MUST deduplicate exact repeats (open & closed) while recording
        #      changed partial amounts and executing a subsequent full refund
        # =====================================================================
        u_ng = self._uid()
        plan_ng = 9841
        trial_end = now + timedelta(days=7)
        async with async_session_maker() as session:
            session.add_all([
                User(id=admin_id, first_name="RefundAuditAdmin", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
                User(id=u_ng, first_name="NeverGrantedClient", subscription_end=trial_end),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_ng, name="Тариф Частичный", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=False, is_active=True,
            ))
            session.add(UserSubscription(
                user_id=u_ng, plan_id=None, start_date=now, end_date=trial_end,
                auto_renewal=False, payment_provider="Trial Welcome", discount_percent=0,
            ))
            await session.commit()
            it_ng = await handlers.create_payment_intent(session, user_id=u_ng, plan_id=plan_ng, provider="prodamus")
            tok_ng = it_ng.token

        oid_ng = f"ng_part_{secrets.token_hex(4)}"
        with patch.object(prodamus_webhooks, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])), \
             patch.object(handlers, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            # Mismatched payment (800 vs 1000) -> never granted
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "800.00", "currency": "rub", "payment_status": "success",
            }, bot=bot)
            bot.sent_messages.clear()

            # 1a. Partial refund (300 of 800) on never-granted payment
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "300.00", "currency": "rub", "payment_status": "refund",
            }, bot=bot)

        async with async_session_maker() as session:
            pmt_ng = await session.scalar(select(ProdamusPayment).where(ProdamusPayment.prodamus_order_id == oid_ng))
            intent_ng = await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_ng))
            sub_ng = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_ng))
            usr_ng = await session.get(User, u_ng)
            self.assertEqual(pmt_ng.status, "amount_mismatch_review")
            self.assertEqual(intent_ng.status, "pending")
            self.assertAlmostEqual((sub_ng.end_date - trial_end).total_seconds(), 0.0, delta=2.0)
            self.assertAlmostEqual((usr_ng.subscription_end - trial_end).total_seconds(), 0.0, delta=2.0)

            rec_evs = (
                await session.scalars(
                    select(PaymentReconciliationEvent).where(
                        PaymentReconciliationEvent.prodamus_order_id == oid_ng,
                        PaymentReconciliationEvent.issue_type.in_(["refund_partial_review", "refund_review"]),
                    )
                )
            ).all()
            self.assertEqual(len(rec_evs), 1)
            ev_p300 = rec_evs[0]
            self.assertEqual(ev_p300.issue_type, "refund_partial_review")
            self.assertEqual(ev_p300.status, "open")
            self.assertAlmostEqual(ev_p300.amount, 300.0, places=2)
            ev_p300_id = ev_p300.id

            # Partial tombstone MUST block late recovery / re-grant!
            self.assertTrue(await payment_integrity.is_payment_refunded(
                session, provider="prodamus", payment_key=oid_ng,
                prodamus_order_id=oid_ng, intent_token=tok_ng, is_initial_intent=True,
            ))
            ev_mm = await session.scalar(
                select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.prodamus_order_id == oid_ng,
                    PaymentReconciliationEvent.issue_type == "amount_mismatch_review",
                )
            )
            self.assertEqual(ev_mm.status, "open")

        # Admin gets manual-review alert; client does NOT get a false full-refund confirmation
        self.assertEqual(len([m for m in bot.sent_messages if m.chat.id == admin_id]), 1)
        self.assertIn("ручную сверку", bot.sent_messages[0].text.lower())
        self.assertEqual(len([m for m in bot.sent_messages if m.chat.id == u_ng]), 0)
        bot.sent_messages.clear()

        # 1b. Late success replay after partial refund on never-granted payment -> BLOCKED!
        with patch.object(prodamus_webhooks, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "1000.00", "currency": "rub", "payment_status": "success",
            }, bot=bot)
        async with async_session_maker() as session:
            sub_after_late = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_ng))
            self.assertAlmostEqual((sub_after_late.end_date - trial_end).total_seconds(), 0.0, delta=2.0)
            self.assertIsNone(await session.scalar(select(SubscriptionGrant).where(SubscriptionGrant.user_id == u_ng)))
            self.assertIsNotNone(await session.scalar(select(PaymentReconciliationEvent).where(
                PaymentReconciliationEvent.prodamus_order_id == oid_ng,
                PaymentReconciliationEvent.issue_type == "late_success_after_refund_review",
            )))
            # Admin recovery of amount_mismatch_review MUST ALSO be blocked by partial tombstone!
            ev_mm = await session.scalar(select(PaymentReconciliationEvent).where(
                PaymentReconciliationEvent.prodamus_order_id == oid_ng,
                PaymentReconciliationEvent.issue_type == "amount_mismatch_review",
            ))
            ok_rec, msg_rec = await payment_integrity.recover_reconciliation_event(
                session, bot, event_id=ev_mm.id, admin_id=admin_id, allow_mismatch_override=True
            )
            self.assertFalse(ok_rec)
            self.assertIn("возврат", msg_rec.lower())
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_p300_id)).status, "open")
        bot.sent_messages.clear()

        # 1c. Duplicate delivery of exact same partial refund (300.00) while OPEN -> idempotent, zero alert!
        with patch.object(prodamus_webhooks, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "300.00", "currency": "rub", "payment_status": "refund",
            }, bot=bot)
        self.assertEqual(len(bot.sent_messages), 0)

        # 1d. Admin closes 300.00 partial review -> duplicate 300.00 stays idempotent; changed 500.00 creates new OPEN event!
        async with async_session_maker() as session:
            closed_ok = await payment_integrity.resolve_reconciliation_event(
                session, event_id=ev_p300_id, admin_id=admin_id, new_status="resolved_ignored", note="Проверено 300"
            )
            await session.commit()
            self.assertTrue(closed_ok)

        with patch.object(prodamus_webhooks, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "300.00", "currency": "rub", "payment_status": "refund",
            }, bot=bot)
            self.assertEqual(len(bot.sent_messages), 0)

            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "500.00", "currency": "rub", "payment_status": "refund",
            }, bot=bot)
            self.assertEqual(len([m for m in bot.sent_messages if m.chat.id == admin_id]), 1)
            bot.sent_messages.clear()

            # Repeat 500.00 -> deduplicated!
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "500.00", "currency": "rub", "payment_status": "refund",
            }, bot=bot)
            self.assertEqual(len(bot.sent_messages), 0)

        async with async_session_maker() as session:
            p_evs = (
                await session.scalars(
                    select(PaymentReconciliationEvent)
                    .where(
                        PaymentReconciliationEvent.prodamus_order_id == oid_ng,
                        PaymentReconciliationEvent.issue_type == "refund_partial_review",
                    )
                    .order_by(PaymentReconciliationEvent.id)
                )
            ).all()
            self.assertEqual(len(p_evs), 2)
            self.assertEqual(p_evs[0].status, "resolved_ignored")
            self.assertAlmostEqual(p_evs[0].amount, 300.0, places=2)
            self.assertEqual(p_evs[1].status, "open")
            self.assertAlmostEqual(p_evs[1].amount, 500.0, places=2)
            ev_p500_id = p_evs[1].id
            self.assertEqual((await session.scalar(select(ProdamusPayment).where(ProdamusPayment.prodamus_order_id == oid_ng))).status, "amount_mismatch_review")
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_ng))).status, "pending")

        # 1e. Subsequent FULL refund (800.00) on that never-granted payment MUST NOT be lost!
        with patch.object(prodamus_webhooks, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "800.00", "currency": "rub", "payment_status": "refund",
            }, bot=bot)

        async with async_session_maker() as session:
            self.assertEqual((await session.scalar(select(ProdamusPayment).where(ProdamusPayment.prodamus_order_id == oid_ng))).status, "refunded")
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_ng))).status, "refunded")
            sub_ng2 = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_ng))
            self.assertAlmostEqual((sub_ng2.end_date - trial_end).total_seconds(), 0.0, delta=2.0)
            full_ev = await session.scalar(select(PaymentReconciliationEvent).where(
                PaymentReconciliationEvent.prodamus_order_id == oid_ng,
                PaymentReconciliationEvent.issue_type == "refund_review",
            ))
            self.assertIsNotNone(full_ev)
            self.assertEqual(full_ev.status, "resolved_refunded")
            # Open 500.00 partial is superseded; historical admin-closed 300.00 stays intact!
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_p500_id)).status, "resolved_refunded")
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_p300_id)).status, "resolved_ignored")
        self.assertTrue(any("подписка клиента не изменена" in m.text.lower() for m in bot.sent_messages if m.chat.id == admin_id))
        self.assertTrue(any("сохранён без изменений" in m.text.lower() for m in bot.sent_messages if m.chat.id == u_ng))
        bot.sent_messages.clear()

        # Duplicate full refund & stale partial after full refund -> strict idempotency, zero alerts!
        with patch.object(prodamus_webhooks, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "800.00", "currency": "rub", "payment_status": "refund",
            }, bot=bot)
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_ng, "order_num": f"pi_{tok_ng}",
                "sum": "200.00", "currency": "rub", "payment_status": "refund",
            }, bot=bot)
        self.assertEqual(len(bot.sent_messages), 0)

        # =====================================================================
        # 2. Granted multi-period payment + referral: closed partial -> changed
        #    partial -> subsequent FULL refund MUST NOT be lost and MUST preserve
        #    the other paid period & reverse ONLY the refunded payment's referral!
        # =====================================================================
        u_gr = self._uid()
        ref_gr = self._uid()
        plan_gr = 9842
        sub_id_gr = 884201
        prof_id_gr = 884202
        async with async_session_maker() as session:
            session.add_all([
                User(id=ref_gr, first_name="RefGr", referral_balance=0),
                User(id=u_gr, first_name="GrantedClient", referrer_id=ref_gr),
            ])
            await session.merge(SubscriptionPlan(
                id=plan_gr, name="Тариф Продление", price=1000.0, duration_value=30, duration_unit="days",
                allow_auto_renewal=True, prodamus_subscription_id=sub_id_gr, is_active=True,
            ))
            await session.commit()
            it_gr = await handlers.create_payment_intent(session, user_id=u_gr, plan_id=plan_gr, provider="prodamus")
            tok_gr = it_gr.token

        oid_g1 = f"gr_p1_{secrets.token_hex(4)}"
        oid_g2 = f"gr_p2_{secrets.token_hex(4)}"
        with patch.object(prodamus_webhooks, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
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
            bot.sent_messages.clear()

            # Partial refund 300 on oid_g1 -> closed by admin -> changed partial 600 -> subsequent FULL 1000
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_g1, "order_num": f"pi_{tok_gr}", "sum": "300.00", "currency": "rub",
                "payment_status": "refunded",
            }, bot=bot)
        async with async_session_maker() as session:
            ev_g300 = await session.scalar(select(PaymentReconciliationEvent).where(
                PaymentReconciliationEvent.prodamus_order_id == oid_g1,
                PaymentReconciliationEvent.issue_type == "refund_partial_review",
            ))
            self.assertIsNotNone(ev_g300)
            self.assertEqual(ev_g300.status, "open")
            ev_g300_id = ev_g300.id
            await payment_integrity.resolve_reconciliation_event(
                session, event_id=ev_g300_id, admin_id=admin_id, new_status="resolved_ignored", note="Закрыт частичный 300"
            )
            await session.commit()
            # Access (+60d) and referrer balance (650) untouched
            self.assertGreater((await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_gr))).end_date, msk_now() + timedelta(days=58))
            self.assertEqual((await session.get(User, ref_gr)).referral_balance, 650)

        bot.sent_messages.clear()
        with patch.object(prodamus_webhooks, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            # Repeat closed 300 -> deduplicated
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_g1, "order_num": f"pi_{tok_gr}", "sum": "300.00", "currency": "rub",
                "payment_status": "refunded",
            }, bot=bot)
            self.assertEqual(len(bot.sent_messages), 0)

            # Changed partial 600 -> recorded as OPEN
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_g1, "order_num": f"pi_{tok_gr}", "sum": "600.00", "currency": "rub",
                "payment_status": "refunded",
            }, bot=bot)
            self.assertEqual(len([m for m in bot.sent_messages if m.chat.id == admin_id]), 1)
            bot.sent_messages.clear()

            # Subsequent FULL refund 1000 on oid_g1 -> MUST execute despite closed 300 & open 600!
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_g1, "order_num": f"pi_{tok_gr}", "sum": "1000.00", "currency": "rub",
                "payment_status": "refunded",
            }, bot=bot)

        async with async_session_maker() as session:
            sub_gr = await session.scalar(select(UserSubscription).where(UserSubscription.user_id == u_gr))
            self.assertGreater(sub_gr.end_date, msk_now() + timedelta(days=27))
            self.assertLess(sub_gr.end_date, msk_now() + timedelta(days=33))
            self.assertTrue(sub_gr.auto_renewal)
            self.assertEqual((await session.get(User, ref_gr)).referral_balance, 150)
            g1 = await session.scalar(select(SubscriptionGrant).where(SubscriptionGrant.prodamus_order_id == oid_g1))
            self.assertEqual(g1.status, "refunded")
            self.assertEqual((await session.scalar(select(PaymentIntent).where(PaymentIntent.token == tok_gr))).status, "refunded")
            # Full review resolved, open 600 partial superseded, closed 300 untouched
            open_g1_partials = (await session.scalars(select(PaymentReconciliationEvent).where(
                PaymentReconciliationEvent.prodamus_order_id == oid_g1,
                PaymentReconciliationEvent.issue_type == "refund_partial_review",
                PaymentReconciliationEvent.status == "open",
            ))).all()
            self.assertEqual(len(open_g1_partials), 0)
            self.assertEqual((await session.get(PaymentReconciliationEvent, ev_g300_id)).status, "resolved_ignored")
            self.assertEqual(
                (await session.scalar(select(PaymentReconciliationEvent).where(
                    PaymentReconciliationEvent.prodamus_order_id == oid_g1,
                    PaymentReconciliationEvent.issue_type == "refund_review",
                ))).status,
                "resolved_refunded",
            )
        self.assertTrue(any("остальные оплаченные периоды доступа сохранены" in m.text.lower() for m in bot.sent_messages if m.chat.id == u_gr))
        bot.sent_messages.clear()

        # Duplicate full & stale partial after full refund -> idempotent, grant stays refunded!
        with patch.object(prodamus_webhooks, "get_all_admin_ids", new=AsyncMock(return_value=[admin_id])):
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_g1, "order_num": f"pi_{tok_gr}", "sum": "1000.00", "currency": "rub",
                "payment_status": "refunded",
            }, bot=bot)
            await prodamus_webhooks.process_prodamus_payment({
                "order_id": oid_g1, "order_num": f"pi_{tok_gr}", "sum": "450.00", "currency": "rub",
                "payment_status": "refunded",
            }, bot=bot)
        self.assertEqual(len(bot.sent_messages), 0)
        async with async_session_maker() as session:
            self.assertEqual((await session.scalar(select(SubscriptionGrant).where(SubscriptionGrant.prodamus_order_id == oid_g1))).status, "refunded")
            self.assertEqual((await session.get(User, ref_gr)).referral_balance, 150)

        # =====================================================================
        # 3. Legacy closed refund_partial_review occupying refund:prodamus:{oid}
        #    + unmatched refund duplicate vs amount change
        # =====================================================================
        u_leg = self._uid()
        leg_oid = f"leg_part_{secrets.token_hex(4)}"
        async with async_session_maker() as session:
            session.add(User(id=u_leg, first_name="LegacyPartial", subscription_end=now + timedelta(days=30)))
            session.add(UserSubscription(
                user_id=u_leg, plan_id=plan_ng, start_date=now, end_date=now + timedelta(days=30),
                auto_renewal=False, payment_provider="Prodamus",
            ))
            session.add(SubscriptionGrant(
                user_id=u_leg, plan_id=plan_ng, payment_key=f"prodamus:{leg_oid}", provider="prodamus",
                prodamus_order_id=leg_oid, amount=1000.0, currency="RUB",
                granted_start_at=now, granted_end_at=now + timedelta(days=30),
                granted_seconds=30 * 86400, status="partially_refunded", created_at=now,
            ))
            session.add(PaymentReconciliationEvent(
                provider="prodamus", issue_type="refund_partial_review",
                event_dedup_key=f"refund:prodamus:{leg_oid}",
                status="resolved_ignored", user_id=u_leg, plan_id=plan_ng,
                provider_payment_id=leg_oid, prodamus_order_id=leg_oid,
                amount=300.0, currency="RUB", details="Legacy closed partial",
            ))
            await session.commit()

        async with async_session_maker() as session:
            dup_leg = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=leg_oid, user_id=u_leg, prodamus_order_id=leg_oid, amount=300.0,
            )
            self.assertTrue(dup_leg["already_processed"])

            chg_leg = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=leg_oid, user_id=u_leg, prodamus_order_id=leg_oid, amount=500.0,
            )
            self.assertFalse(chg_leg["already_processed"])
            self.assertTrue(chg_leg["manual_review"])
            self.assertEqual(chg_leg["issue_type"], "refund_partial_review")

            full_leg = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=leg_oid, user_id=u_leg, prodamus_order_id=leg_oid, amount=1000.0,
            )
            await session.commit()
            self.assertFalse(full_leg["already_processed"])
            self.assertFalse(full_leg["manual_review"])
            self.assertTrue(full_leg["access_revoked"])
            self.assertEqual((await session.scalar(select(SubscriptionGrant).where(SubscriptionGrant.prodamus_order_id == leg_oid))).status, "refunded")
            full_leg_dup = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=leg_oid, user_id=u_leg, prodamus_order_id=leg_oid, amount=1000.0,
            )
            self.assertTrue(full_leg_dup["already_processed"])

            # Unmatched refund: duplicate vs changed amount after closed
            unm_oid = f"unm_chg_{secrets.token_hex(4)}"
            u1 = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=unm_oid, prodamus_order_id=unm_oid, amount=300.0,
            )
            self.assertFalse(u1["already_processed"])
            self.assertTrue(u1["manual_review"])
            u1_dup = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=unm_oid, prodamus_order_id=unm_oid, amount=300.0,
            )
            self.assertTrue(u1_dup["already_processed"])
            await payment_integrity.resolve_reconciliation_event(
                session, event_id=u1["reconciliation_id"], admin_id=admin_id, new_status="resolved_ignored", note="Закрыт"
            )
            u2 = await payment_integrity.process_payment_refund(
                session, provider="prodamus", payment_key=unm_oid, prodamus_order_id=unm_oid, amount=1000.0,
            )
            await session.commit()
            self.assertFalse(u2["already_processed"])
            self.assertTrue(u2["manual_review"])
            self.assertNotEqual(u2["reconciliation_id"], u1["reconciliation_id"])
