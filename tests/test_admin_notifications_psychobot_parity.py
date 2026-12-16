import asyncio
import errno
import ssl
import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
    TelegramUnauthorizedError,
)
from aiogram.methods import AnswerCallbackQuery, AnswerPreCheckoutQuery, SendMessage
from aiogram.types import (
    CallbackQuery,
    Chat as TgChat,
    ErrorEvent,
    Message as TgMessage,
    PreCheckoutQuery,
    SuccessfulPayment,
    Update as TgUpdate,
    User as TgUser,
)

import error_reporting
import handlers
import landing_webhook
import main as main_module
import worker_supervisor
from time_utils import msk_now


def _assert_no_raw_jargon_or_leaks(tc: unittest.TestCase, text: str, *forbidden_extra: str) -> None:
    forbidden = (
        "Неперехваченное исключение диспетчера",
        "application_internal",
        "Traceback",
        "detail_redacted=true",
        '"error_type"',
        '"trace_id"',
        '"chat_id"',
        "Корневая причина:",
        "Primary:",
        "Fallback:",
        "tgpsychobot",
        "PsychoBot",
        "MaxBot",
        *forbidden_extra,
    )
    for token in forbidden:
        tc.assertNotIn(token, text, f"Forbidden jargon/leak {token!r} found in alert:\n{text}")


class TestAdminNotificationsPsychoBotParity(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        error_reporting.clear_captured_test_alerts()
        worker_supervisor.reset_worker_registry_for_tests()

    async def asyncTearDown(self):
        error_reporting.clear_captured_test_alerts()
        worker_supervisor.reset_worker_registry_for_tests()

    def test_classification_matches_psychobot_taxonomy_and_never_mislabels_telegram_network(self):
        # TelegramNetworkError variants (must NEVER be application_internal)
        cb_method = AnswerCallbackQuery(callback_query_id="cb-1")
        e_timeout = TelegramNetworkError(method=cb_method, message="Request timeout error")
        self.assertEqual(error_reporting.classify_external_error(e_timeout)[0], "timeout")
        self.assertIn("Telegram", error_reporting.classify_external_error(e_timeout)[1])

        e_proxy = TelegramNetworkError(method=cb_method, message="ClientOSError: Couldn't connect to proxy 10.0.0.1:3128")
        self.assertEqual(error_reporting.classify_external_error(e_proxy)[0], "proxy_error")

        e_disc = TelegramNetworkError(method=cb_method, message="ServerDisconnectedError: Server disconnected")
        self.assertEqual(error_reporting.classify_external_error(e_disc)[0], "network_connection")

        e_ssl = TelegramNetworkError(method=cb_method, message="SSL certificate verify failed")
        self.assertEqual(error_reporting.classify_external_error(e_ssl)[0], "network_ssl")

        e_502 = TelegramServerError(method=cb_method, message="Bad Gateway")
        self.assertEqual(error_reporting.classify_external_error(e_502)[0], "provider_5xx")

        e_rl = TelegramRetryAfter(method=cb_method, message="Flood control", retry_after=5)
        self.assertEqual(error_reporting.classify_external_error(e_rl)[0], "rate_limit")

        e_unauth = TelegramUnauthorizedError(method=cb_method, message="Unauthorized")
        self.assertEqual(error_reporting.classify_external_error(e_unauth)[0], "auth")
        self.assertFalse(error_reporting.is_transient_telegram_network_error(e_unauth))

        # PsychoBot invariant: ReadTimeout wrapping SSLWantReadError -> timeout (not network_ssl)
        class ReadTimeout(Exception):
            pass

        outer = ReadTimeout("read timed out")
        outer.__cause__ = ssl.SSLWantReadError("want read")
        self.assertEqual(error_reporting.classify_external_error(outer, provider="OpenAI")[0], "timeout")

        # PsychoBot invariant: non-200 transport HTTP 503 beats body code 402
        e_conflict = RuntimeError("provider error")
        e_conflict.status_code = 503
        e_conflict.provider_code = 402
        self.assertEqual(error_reporting.classify_external_error(e_conflict, provider="KIE")[0], "provider_5xx")

        # HTTP 402 & 429 quota -> insufficient_balance_quota + legacy alias
        e_402 = RuntimeError("payment required")
        e_402.status_code = 402
        self.assertEqual(error_reporting.classify_external_error(e_402, provider="OpenRouter")[0], "insufficient_balance_quota")
        self.assertEqual(error_reporting.canonical_classification("insufficient_balance"), "insufficient_balance_quota")

        # Unknown external provider RuntimeError stays 'unknown' (does NOT invent application_internal)
        self.assertEqual(
            error_reporting.classify_external_error(RuntimeError("mysterious edge glitch"), provider="DeepSeek")[0],
            "unknown",
        )
        # Internal handler ValueError/KeyError -> application_internal
        self.assertEqual(error_reporting.classify_external_error(KeyError("missing"))[0], "application_internal")

    def test_bot_display_name_rejects_foreign_placeholders(self):
        self.assertEqual(error_reporting.resolve_bot_display_name(), "Vitaliy Bot")
        self.assertEqual(error_reporting.resolve_bot_display_name("PsychoBot"), "Vitaliy Bot")
        self.assertEqual(error_reporting.resolve_bot_display_name("@tgpsychobot"), "Vitaliy Bot")
        self.assertEqual(error_reporting.resolve_bot_display_name("MaxBot"), "Vitaliy Bot")
        error_reporting.set_bot_display_name("@psy_naumov_bot")
        self.assertEqual(error_reporting.resolve_bot_display_name(), "@psy_naumov_bot")

    async def test_single_telegram_network_and_benign_errors_are_suppressed_with_logs(self):
        uid = 9301001
        cb = CallbackQuery(
            id="cb-99",
            from_user=TgUser(id=uid, is_bot=False, first_name="Client"),
            chat_instance="ci-99",
            data="mode_free_session",
            message=TgMessage(
                message_id=10,
                date=msk_now(),
                chat=TgChat(id=uid, type="private"),
                from_user=TgUser(id=uid, is_bot=False, first_name="Client"),
                text="menu",
            ),
        )
        upd = TgUpdate(update_id=99000, callback_query=cb)

        bot = AsyncMock()
        mock_cb_answer = AsyncMock()
        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})), \
             patch.object(CallbackQuery, "answer", new=mock_cb_answer):
            # 1. Exact production incident: TelegramNetworkError on AnswerCallbackQuery
            exc_cb = TelegramNetworkError(
                method=AnswerCallbackQuery(callback_query_id="cb-99"),
                message="Request timeout error",
            )
            with self.assertLogs("bot", level="WARNING") as logs:
                handled = await main_module.handle_dispatcher_error(ErrorEvent(update=upd, exception=exc_cb), bot)
            self.assertTrue(handled)
            self.assertEqual(bot.send_message.await_count, 0)
            self.assertEqual(mock_cb_answer.await_count, 0, "Must NOT send misleading toast when AnswerCallbackQuery itself failed")
            self.assertIn("Transient Telegram network error", "\n".join(logs.output))

            # 2. Benign Telegram errors: never alert, never toast
            for benign_exc in (
                TelegramBadRequest(method=AnswerCallbackQuery(callback_query_id="cb-99"), message="Bad Request: query is too old"),
                TelegramBadRequest(method=SendMessage(chat_id=uid, text="x"), message="Bad Request: message is not modified"),
                TelegramForbiddenError(method=SendMessage(chat_id=uid, text="x"), message="Forbidden: bot was blocked by the user"),
            ):
                handled = await main_module.handle_dispatcher_error(ErrorEvent(update=upd, exception=benign_exc), bot)
                self.assertTrue(handled)
            self.assertEqual(bot.send_message.await_count, 0)
            self.assertEqual(mock_cb_answer.await_count, 0)

    async def test_prolonged_telegram_outage_requires_verified_recovery_and_ignores_handler_return(self):
        t0 = datetime(2026, 12, 15, 21, 0, 0)
        method = SendMessage(chat_id=123, text="hi")
        exc_proxy = TelegramNetworkError(method=method, message="Couldn't connect to proxy 10.99.88.77:3128")
        bot = AsyncMock()
        bot.get_me = AsyncMock(return_value=SimpleNamespace(id=8767075671, username="psy_naumov_bot"))

        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            # 1st & 2nd occurrences stay silent
            self.assertFalse(await error_reporting.record_telegram_network_error(bot, exc_proxy, now=t0))
            self.assertFalse(await error_reporting.record_telegram_network_error(bot, exc_proxy, now=t0 + timedelta(seconds=30)))
            self.assertEqual(bot.send_message.await_count, 0)

            # 3rd occurrence within window opens incident and delivers ONE alert
            self.assertTrue(await error_reporting.record_telegram_network_error(bot, exc_proxy, now=t0 + timedelta(seconds=90)))
            self.assertEqual(bot.send_message.await_count, 1)
            outage_text = bot.send_message.await_args_list[0].args[1]
            self.assertIn("Временный сбой связи с Telegram API / прокси", outage_text)
            self.assertIn("<b>Что произошло:</b>", outage_text)
            self.assertIn("<b>Последствия:</b>", outage_text)
            self.assertIn("<b>Что делать:</b>", outage_text)
            _assert_no_raw_jargon_or_leaks(self, outage_text, "10.99.88.77")

            # 4th occurrence within repeat cooldown is suppressed
            self.assertFalse(await error_reporting.record_telegram_network_error(bot, exc_proxy, now=t0 + timedelta(minutes=2)))
            self.assertEqual(bot.send_message.await_count, 1)

            # Repeat reminder allowed after 6h if still failing
            t_last_err = t0 + timedelta(hours=7)
            self.assertTrue(await error_reporting.record_telegram_network_error(bot, exc_proxy, now=t_last_err))
            self.assertEqual(bot.send_message.await_count, 2)
            self.assertIn("Напоминание", bot.send_message.await_args_list[1].args[1])

            # 1. Handler completing cleanly via TraceContextMiddleware is NOT proof of Telegram recovery
            mw = handlers.TraceContextMiddleware()
            event = SimpleNamespace(from_user=TgUser(id=555, is_bot=False, first_name="U"))

            async def ok_handler(ev, data):
                return "ok"

            await mw(ok_handler, event, {"bot": bot})
            self.assertEqual(bot.send_message.await_count, 2)
            self.assertEqual(bot.get_me.await_count, 0)
            self.assertTrue(error_reporting.has_active_telegram_network_incident())

            # 2. Within quiet window (< 60s since last error), recovery does NOT probe or alert
            self.assertFalse(
                await error_reporting.record_telegram_network_success(bot, now=t_last_err + timedelta(seconds=30))
            )
            self.assertEqual(bot.get_me.await_count, 0)
            self.assertEqual(bot.send_message.await_count, 2)

            # 3. Failed getMe probe keeps incident open and resets quiet window
            t_fail_probe = t_last_err + timedelta(seconds=70)
            bot.get_me = AsyncMock(side_effect=exc_proxy)
            self.assertFalse(await error_reporting.record_telegram_network_success(bot, now=t_fail_probe))
            self.assertEqual(bot.get_me.await_count, 1)
            self.assertEqual(bot.send_message.await_count, 2)
            self.assertTrue(error_reporting.has_active_telegram_network_incident())

            # 40s after failed probe is still inside quiet window -> must NOT probe again yet
            bot.get_me = AsyncMock(return_value=SimpleNamespace(id=8767075671, username="psy_naumov_bot"))
            self.assertFalse(
                await error_reporting.record_telegram_network_success(bot, now=t_fail_probe + timedelta(seconds=40))
            )
            self.assertEqual(bot.get_me.await_count, 0)

            # 4. New network error arriving WHILE getMe probe is in flight MUST abort recovery
            probe_started = asyncio.Event()
            release_probe = asyncio.Event()

            async def slow_get_me():
                probe_started.set()
                await release_probe.wait()
                return SimpleNamespace(id=8767075671, username="psy_naumov_bot")

            bot.get_me = AsyncMock(side_effect=slow_get_me)
            t_race_probe = t_fail_probe + timedelta(seconds=70)
            probe_task = asyncio.create_task(error_reporting.record_telegram_network_success(bot, now=t_race_probe))
            await probe_started.wait()
            await error_reporting.record_telegram_network_error(bot, exc_proxy, now=t_race_probe + timedelta(seconds=1))
            release_probe.set()
            self.assertFalse(await probe_task)
            self.assertEqual(bot.send_message.await_count, 2)
            self.assertTrue(error_reporting.has_active_telegram_network_incident())

            # 5. Cancelled getMe probe does not wedge probe_in_flight
            async def cancelled_get_me():
                raise asyncio.CancelledError()

            t_cancel_probe = t_race_probe + timedelta(seconds=70)
            bot.get_me = AsyncMock(side_effect=cancelled_get_me)
            with self.assertRaises(asyncio.CancelledError):
                await error_reporting.record_telegram_network_success(bot, now=t_cancel_probe)
            self.assertFalse(error_reporting._active_telegram_network_incident["probe_in_flight"])

            # 6. After clean quiet window and confirmed getMe, sends strictly ONE recovery notice
            bot.get_me = AsyncMock(return_value=SimpleNamespace(id=8767075671, username="psy_naumov_bot"))
            t_ok = t_cancel_probe + timedelta(seconds=70)
            self.assertTrue(await error_reporting.record_telegram_network_success(bot, now=t_ok))
            self.assertEqual(bot.get_me.await_count, 1)
            self.assertEqual(bot.send_message.await_count, 3)
            rec_text = bot.send_message.await_args_list[2].args[1]
            self.assertIn("Восстановление: связь с Telegram API / прокси в норме", rec_text)
            self.assertIn("Вмешательство администратора не требуется", rec_text)
            _assert_no_raw_jargon_or_leaks(self, rec_text, "getMe")
            self.assertFalse(error_reporting.has_active_telegram_network_incident())

            # Subsequent probes emit NO duplicate recovery and skip getMe
            self.assertFalse(
                await error_reporting.record_telegram_network_success(bot, now=t_ok + timedelta(minutes=5))
            )
            self.assertEqual(bot.get_me.await_count, 1)
            self.assertEqual(bot.send_message.await_count, 3)

    async def test_swallowed_send_safe_response_errors_prevent_false_recovery(self):
        now = error_reporting._utc_now()
        old_t = now - timedelta(minutes=5)
        net_exc = TelegramNetworkError(method=SendMessage(chat_id=123, text="hi"), message="Request timeout error")
        alert_bot = AsyncMock()
        alert_bot.get_me = AsyncMock(return_value=SimpleNamespace(id=1, username="psy_naumov_bot"))

        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            for i in range(3):
                await error_reporting.record_telegram_network_error(
                    alert_bot, net_exc, now=old_t + timedelta(seconds=i * 10)
                )
            self.assertEqual(alert_bot.send_message.await_count, 1)

            # Handler calls send_safe_response which swallows TelegramNetworkError and returns normally
            broken_bot = AsyncMock()
            broken_bot.send_message = AsyncMock(side_effect=net_exc)
            broken_bot.get_me = AsyncMock(return_value=SimpleNamespace(id=1, username="psy_naumov_bot"))
            mw = handlers.TraceContextMiddleware()
            event = SimpleNamespace(from_user=TgUser(id=123, is_bot=False, first_name="U"))

            async def swallowed_handler(ev, data):
                await handlers.send_safe_response(123, "Привет", broken_bot)

            await mw(swallowed_handler, event, {"bot": broken_bot})
            self.assertFalse(handlers._last_send_delivered.get())
            self.assertEqual(broken_bot.get_me.await_count, 0)
            self.assertTrue(error_reporting.has_active_telegram_network_incident())
            # Immediate probe right after swallowed error MUST be blocked by refreshed quiet window
            self.assertFalse(await error_reporting.record_telegram_network_success(alert_bot))
            self.assertEqual(alert_bot.get_me.await_count, 0)
            self.assertEqual(alert_bot.send_message.await_count, 1)

            # TelegramRetryAfter retry-failure branch also refreshes last_seen / seq and blocks recovery
            error_reporting._active_telegram_network_incident["last_seen"] = old_t
            rl_exc = TelegramRetryAfter(method=SendMessage(chat_id=123, text="hi"), message="flood", retry_after=0)
            retry_fail_bot = AsyncMock()
            retry_fail_bot.send_message = AsyncMock(side_effect=[rl_exc, net_exc])
            with patch("handlers.asyncio.sleep", new=AsyncMock()):
                await handlers.send_safe_response(123, "Привет", retry_fail_bot)
            self.assertFalse(handlers._last_send_delivered.get())
            self.assertFalse(await error_reporting.record_telegram_network_success(alert_bot))
            self.assertEqual(alert_bot.get_me.await_count, 0)

    async def test_concurrent_telegram_outage_recovery_and_alerts_emit_strictly_once(self):
        t0 = datetime(2026, 12, 15, 21, 0, 0)
        net_exc = TelegramNetworkError(method=SendMessage(chat_id=1, text="x"), message="Request timeout error")

        async def slow_send(*args, **kwargs):
            await asyncio.sleep(0.02)
            return SimpleNamespace(message_id=1)

        async def slow_get_me():
            await asyncio.sleep(0.02)
            return SimpleNamespace(id=8767075671, username="psy_naumov_bot")

        bot = AsyncMock()
        bot.send_message = AsyncMock(side_effect=slow_send)
        bot.get_me = AsyncMock(side_effect=slow_get_me)

        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            # 1. 8 concurrent network errors -> strictly 1 outage alert
            barrier_err = asyncio.Barrier(8)

            async def fire_err(idx: int):
                await barrier_err.wait()
                return await error_reporting.record_telegram_network_error(
                    bot, net_exc, now=t0 + timedelta(seconds=idx)
                )

            err_results = await asyncio.gather(*(fire_err(i) for i in range(8)))
            self.assertEqual(sum(1 for r in err_results if r), 1)
            self.assertEqual(bot.send_message.await_count, 1)

            # 2. 8 concurrent recovery probes after quiet window -> strictly 1 getMe and 1 recovery alert
            barrier_rec = asyncio.Barrier(8)
            t_rec = t0 + timedelta(minutes=5)

            async def fire_rec():
                await barrier_rec.wait()
                return await error_reporting.record_telegram_network_success(bot, now=t_rec)

            rec_results = await asyncio.gather(*(fire_rec() for _ in range(8)))
            self.assertEqual(sum(1 for r in rec_results if r), 1)
            self.assertEqual(bot.get_me.await_count, 1)
            self.assertEqual(bot.send_message.await_count, 2)

            # 3. 6 concurrent terminal AI failure alerts & 6 concurrent recovery alerts -> strictly 1 each
            bot.send_message.reset_mock()
            barrier_ai = asyncio.Barrier(6)

            async def fire_ai_fail():
                await barrier_ai.wait()
                return await error_reporting.send_terminal_ai_failure_alert(
                    bot=bot,
                    primary_provider="OpenAI",
                    primary_model="gpt-4o",
                    classification="timeout",
                )

            ai_fail_res = await asyncio.gather(*(fire_ai_fail() for _ in range(6)))
            self.assertEqual(sum(1 for r in ai_fail_res if r), 1)
            self.assertEqual(bot.send_message.await_count, 1)

            barrier_ai_rec = asyncio.Barrier(6)

            async def fire_ai_rec():
                await barrier_ai_rec.wait()
                return await error_reporting.send_ai_service_recovered_alert(
                    bot=bot, provider="OpenAI", model="gpt-4o", request_type="chat"
                )

            ai_rec_res = await asyncio.gather(*(fire_ai_rec() for _ in range(6)))
            self.assertEqual(sum(1 for r in ai_rec_res if r), 1)
            self.assertEqual(bot.send_message.await_count, 2)

    async def test_unalerted_telegram_outage_does_not_send_confusing_recovery(self):
        t0 = datetime(2026, 12, 15, 22, 0, 0)
        exc = TelegramNetworkError(method=SendMessage(chat_id=1, text="x"), message="Request timeout error")
        failing_bot = AsyncMock()
        failing_bot.send_message = AsyncMock(side_effect=RuntimeError("tg totally unreachable"))
        ok_bot = AsyncMock()
        ok_bot.get_me = AsyncMock(return_value=SimpleNamespace(id=8767075671, username="psy_naumov_bot"))

        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            for i in range(3):
                await error_reporting.record_telegram_network_error(failing_bot, exc, now=t0 + timedelta(seconds=i * 10))
            self.assertTrue(error_reporting.has_active_telegram_network_incident())
            # Recovery stays silent because the outage alert was never delivered (still verifies getMe first)
            self.assertFalse(await error_reporting.record_telegram_network_success(ok_bot, now=t0 + timedelta(minutes=5)))
            self.assertEqual(ok_bot.get_me.await_count, 1)
            self.assertEqual(ok_bot.send_message.await_count, 0)
            self.assertFalse(error_reporting.has_active_telegram_network_incident())

    async def test_critical_payment_and_auth_and_refund_alerts_are_never_suppressed(self):
        uid = 9301002
        bot = AsyncMock()
        net_exc = TelegramNetworkError(
            method=AnswerPreCheckoutQuery(pre_checkout_query_id="pcq-1", ok=True),
            message="Request timeout error",
        )
        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            # 1. pre_checkout_query with TelegramNetworkError -> MUST alert immediately
            pcq_upd = TgUpdate(
                update_id=101,
                pre_checkout_query=PreCheckoutQuery(
                    id="pcq-1",
                    from_user=TgUser(id=uid, is_bot=False, first_name="Buyer"),
                    currency="RUB",
                    total_amount=99000,
                    invoice_payload="pi_secret_tok",
                ),
            )
            await main_module.handle_dispatcher_error(ErrorEvent(update=pcq_upd, exception=net_exc), bot)
            self.assertEqual(bot.send_message.await_count, 1)
            pay_text = bot.send_message.await_args_list[0].args[1]
            self.assertIn("🚨", pay_text)
            self.assertIn("Сбой при обработке платежа", pay_text)
            self.assertIn("Сверка платежей", pay_text)
            _assert_no_raw_jargon_or_leaks(self, pay_text)

            # 2. successful_payment with TelegramNetworkError -> MUST alert immediately
            error_reporting.reset_alert_cooldowns_for_tests()
            sp_msg = TgMessage(
                message_id=202,
                date=msk_now(),
                chat=TgChat(id=uid, type="private"),
                from_user=TgUser(id=uid, is_bot=False, first_name="Buyer"),
                successful_payment=SuccessfulPayment(
                    currency="RUB",
                    total_amount=99000,
                    invoice_payload="pi_secret_tok",
                    telegram_payment_charge_id="tg_chg_1",
                    provider_payment_charge_id="prov_chg_1",
                ),
            )
            sp_upd = TgUpdate(update_id=102, message=sp_msg)
            await main_module.handle_dispatcher_error(ErrorEvent(update=sp_upd, exception=net_exc), bot)
            self.assertEqual(bot.send_message.await_count, 2)

            # 3. TelegramUnauthorizedError -> MUST alert immediately
            error_reporting.reset_alert_cooldowns_for_tests()
            unauth = TelegramUnauthorizedError(method=SendMessage(chat_id=uid, text="x"), message="Unauthorized")
            msg_upd = TgUpdate(
                update_id=103,
                message=TgMessage(
                    message_id=203,
                    date=msk_now(),
                    chat=TgChat(id=uid, type="private"),
                    from_user=TgUser(id=uid, is_bot=False, first_name="User"),
                    text="hi",
                ),
            )
            await main_module.handle_dispatcher_error(ErrorEvent(update=msg_upd, exception=unauth), bot)
            self.assertEqual(bot.send_message.await_count, 3)
            auth_text = bot.send_message.await_args_list[2].args[1]
            self.assertIn("Ошибка авторизации бота в Telegram", auth_text)
            _assert_no_raw_jargon_or_leaks(self, auth_text)

            # 4. Token refund failure -> MUST alert immediately, even on TelegramNetworkError
            error_reporting.reset_alert_cooldowns_for_tests()
            with patch("handlers.async_session_maker", side_effect=net_exc):
                ok = await handlers._refund_user_tokens_atomic(uid, 5.0, bot=bot, event_id="msg:9301002:1")
            self.assertFalse(ok)
            self.assertEqual(bot.send_message.await_count, 4)
            ref_text = bot.send_message.await_args_list[3].args[1]
            self.assertIn("Сбой автоматического возврата токенов", ref_text)
            self.assertIn("5 токенов", ref_text)
            _assert_no_raw_jargon_or_leaks(self, ref_text)

    async def test_critical_payment_per_event_dedup_and_undelivered_paid_answer_alerts(self):
        from database import User, async_session_maker, init_db
        from sqlalchemy import delete

        await init_db()
        uid = 9301099
        async with async_session_maker() as session:
            await session.execute(delete(User).where(User.id == uid))
            session.add(User(id=uid, first_name="Buyer", balance=10.0))
            await session.commit()

        bot = AsyncMock()

        async def slow_send(*args, **kwargs):
            await asyncio.sleep(0.01)
            return SimpleNamespace(message_id=1)

        bot.send_message = AsyncMock(side_effect=slow_send)
        net_exc = TelegramNetworkError(
            method=AnswerPreCheckoutQuery(pre_checkout_query_id="pcq-A", ok=True),
            message="Request timeout error",
        )

        def _make_pcq(upd_id: int, pcq_id: str) -> TgUpdate:
            return TgUpdate(
                update_id=upd_id,
                pre_checkout_query=PreCheckoutQuery(
                    id=pcq_id,
                    from_user=TgUser(id=uid, is_bot=False, first_name="Buyer"),
                    currency="RUB",
                    total_amount=99000,
                    invoice_payload=f"pi_{pcq_id}",
                ),
            )

        def _make_sp(upd_id: int, chg_id: str) -> TgUpdate:
            return TgUpdate(
                update_id=upd_id,
                message=TgMessage(
                    message_id=upd_id,
                    date=msk_now(),
                    chat=TgChat(id=uid, type="private"),
                    from_user=TgUser(id=uid, is_bot=False, first_name="Buyer"),
                    successful_payment=SuccessfulPayment(
                        currency="RUB",
                        total_amount=99000,
                        invoice_payload=f"pi_{chg_id}",
                        telegram_payment_charge_id=chg_id,
                        provider_payment_charge_id=f"prov_{chg_id}",
                    ),
                ),
            )

        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            # 1. Two independent pre_checkout_query payments with SAME exception & SAME user -> BOTH alerted
            await main_module.handle_dispatcher_error(ErrorEvent(update=_make_pcq(1, "pcq-A"), exception=net_exc), bot)
            await main_module.handle_dispatcher_error(ErrorEvent(update=_make_pcq(2, "pcq-B"), exception=net_exc), bot)
            self.assertEqual(bot.send_message.await_count, 2)

            # Retry of pcq-A (even with a new update_id) -> deduplicated
            await main_module.handle_dispatcher_error(ErrorEvent(update=_make_pcq(3, "pcq-A"), exception=net_exc), bot)
            self.assertEqual(bot.send_message.await_count, 2)

            # 5 concurrent retries of the exact same pcq-C -> strictly 1 alert
            barrier = asyncio.Barrier(5)

            async def retry_pcq_c(idx: int):
                await barrier.wait()
                await main_module.handle_dispatcher_error(
                    ErrorEvent(update=_make_pcq(10 + idx, "pcq-C"), exception=net_exc), bot
                )

            await asyncio.gather(*(retry_pcq_c(i) for i in range(5)))
            self.assertEqual(bot.send_message.await_count, 3)

            # 2. Two independent successful_payment charges -> BOTH alerted; retry deduplicated
            await main_module.handle_dispatcher_error(ErrorEvent(update=_make_sp(20, "chg-A"), exception=net_exc), bot)
            await main_module.handle_dispatcher_error(ErrorEvent(update=_make_sp(21, "chg-B"), exception=net_exc), bot)
            await main_module.handle_dispatcher_error(ErrorEvent(update=_make_sp(22, "chg-A"), exception=net_exc), bot)
            self.assertEqual(bot.send_message.await_count, 5)

            # 3. Direct critical notify_admins_about_error without event_id never collapses independent payments
            s1 = await error_reporting.notify_admins_about_error(
                bot=bot, title="Сбой оплаты", stage="payment_custom", exception=RuntimeError("x"), critical=True
            )
            s2 = await error_reporting.notify_admins_about_error(
                bot=bot, title="Сбой оплаты", stage="payment_custom", exception=RuntimeError("x"), critical=True
            )
            self.assertTrue(s1)
            self.assertTrue(s2)
            self.assertEqual(bot.send_message.await_count, 7)

            # With same event_id -> deduplicated; with different event_id -> delivered
            self.assertTrue(
                await error_reporting.notify_admins_about_error(
                    bot=bot, title="Сбой оплаты", stage="payment_custom", exception=RuntimeError("x"), critical=True, event_id="ord-1"
                )
            )
            self.assertFalse(
                await error_reporting.notify_admins_about_error(
                    bot=bot, title="Сбой оплаты", stage="payment_custom", exception=RuntimeError("x"), critical=True, event_id="ord-1"
                )
            )
            self.assertTrue(
                await error_reporting.notify_admins_about_error(
                    bot=bot, title="Сбой оплаты", stage="payment_custom", exception=RuntimeError("x"), critical=True, event_id="ord-2"
                )
            )
            self.assertEqual(bot.send_message.await_count, 9)

            # Substring-like event_id ("1" inside cooldown_key "payment:10") must NOT collide with "10"
            self.assertTrue(
                await error_reporting.notify_admins_about_error(
                    bot=bot, title="Сбой оплаты", stage="payment_custom", exception=RuntimeError("x"),
                    cooldown_key="payment:10", critical=True, event_id="10",
                )
            )
            self.assertTrue(
                await error_reporting.notify_admins_about_error(
                    bot=bot, title="Сбой оплаты", stage="payment_custom", exception=RuntimeError("x"),
                    cooldown_key="payment:10", critical=True, event_id="1",
                )
            )
            self.assertEqual(bot.send_message.await_count, 11)

            # 4. Two independent failed refunds for the SAME user -> BOTH alerted; retry deduplicated
            with patch("handlers.async_session_maker", side_effect=RuntimeError("db down")):
                self.assertFalse(await handlers._refund_user_tokens_atomic(uid, 2.0, bot=bot, event_id="msg:9301099:10"))
                self.assertFalse(await handlers._refund_user_tokens_atomic(uid, 3.0, bot=bot, event_id="msg:9301099:11"))
                self.assertFalse(await handlers._refund_user_tokens_atomic(uid, 2.0, bot=bot, event_id="msg:9301099:10"))
            self.assertEqual(bot.send_message.await_count, 13)

            # 5. Undelivered paid response: send_safe_response fails with TelegramNetworkError ->
            #    tokens refunded in DB AND critical paid_delivery alert sent per independent message
            bot.send_message.reset_mock()
            fail_send_bot = AsyncMock()
            fail_send_bot.send_message = AsyncMock(
                side_effect=TelegramNetworkError(method=SendMessage(chat_id=uid, text="ans"), message="Request timeout error")
            )
            await handlers.send_safe_response(uid, "Оплаченный ответ", fail_send_bot)
            self.assertFalse(handlers._last_send_delivered.get())
            self.assertFalse(handlers._last_send_blocked.get())

            msg1 = SimpleNamespace(chat=SimpleNamespace(id=uid), message_id=201)
            msg2 = SimpleNamespace(chat=SimpleNamespace(id=uid), message_id=202)
            self.assertTrue(
                await handlers._handle_undelivered_paid_response(bot, user_id=uid, debited_tokens=2.5, message=msg1)
            )
            self.assertTrue(
                await handlers._handle_undelivered_paid_response(bot, user_id=uid, debited_tokens=1.5, message=msg2)
            )
            # Duplicate retry of msg1 is deduplicated (alert count stays 2)
            self.assertTrue(
                await handlers._handle_undelivered_paid_response(bot, user_id=uid, debited_tokens=0.0, message=msg1)
            )
            self.assertEqual(bot.send_message.await_count, 2)
            pd_text = bot.send_message.await_args_list[0].args[1]
            self.assertIn("Не удалось доставить оплаченный ответ", pd_text)
            self.assertIn("возвращены на баланс автоматически", pd_text)
            _assert_no_raw_jargon_or_leaks(self, pd_text)

            # Verify actual DB balance in a fresh session (10.0 + 2.5 + 1.5 = 14.0)
            async with async_session_maker() as verify_sess:
                refreshed = await verify_sess.get(User, uid)
                self.assertAlmostEqual(refreshed.balance, 14.0, places=4)

            # 6. Undelivered paid response because user blocked bot -> refunded, NO spam alert
            bot.send_message.reset_mock()
            blocked_bot = AsyncMock()
            blocked_bot.send_message = AsyncMock(
                side_effect=TelegramForbiddenError(
                    method=SendMessage(chat_id=uid, text="ans"), message="Forbidden: bot was blocked by the user"
                )
            )
            await handlers.send_safe_response(uid, "Ответ", blocked_bot)
            self.assertFalse(handlers._last_send_delivered.get())
            self.assertTrue(handlers._last_send_blocked.get())
            msg3 = SimpleNamespace(chat=SimpleNamespace(id=uid), message_id=203)
            self.assertTrue(
                await handlers._handle_undelivered_paid_response(bot, user_id=uid, debited_tokens=1.0, message=msg3)
            )
            self.assertEqual(bot.send_message.await_count, 0)
            async with async_session_maker() as verify_sess:
                self.assertAlmostEqual((await verify_sess.get(User, uid)).balance, 15.0, places=4)

            # 6b. Undelivered paid response when refund itself fails -> ONLY token_refund alert (no misleading "refunded" alert)
            bot.send_message.reset_mock()
            handlers._last_send_blocked.set(False)
            handlers._last_send_error.set(net_exc)
            msg4 = SimpleNamespace(chat=SimpleNamespace(id=uid), message_id=204)
            with patch("handlers.async_session_maker", side_effect=RuntimeError("db down")):
                self.assertFalse(
                    await handlers._handle_undelivered_paid_response(bot, user_id=uid, debited_tokens=4.0, message=msg4)
                )
            self.assertEqual(bot.send_message.await_count, 1)
            self.assertNotIn("возвращены на баланс автоматически", bot.send_message.await_args_list[0].args[1])

            # 7. Payment TelegramNetworkError refreshes active Telegram outage quiet window
            error_reporting.reset_alert_cooldowns_for_tests()
            old_t = error_reporting._utc_now() - timedelta(minutes=5)
            probe_bot = AsyncMock()
            probe_bot.get_me = AsyncMock(return_value=SimpleNamespace(id=1, username="bot"))
            for i in range(3):
                await error_reporting.record_telegram_network_error(
                    probe_bot, net_exc, now=old_t + timedelta(seconds=i * 10)
                )
            await main_module.handle_dispatcher_error(ErrorEvent(update=_make_pcq(99, "pcq-Z"), exception=net_exc), probe_bot)
            self.assertFalse(await error_reporting.record_telegram_network_success(probe_bot))
            self.assertEqual(probe_bot.get_me.await_count, 0)

    async def test_paid_quick_note_undelivered_sends_critical_alert_per_note(self):
        import ai_integration
        import journal_handlers
        from database import JournalAiOperation, PaymentConfig, QuickNote, User, async_session_maker, init_db
        from sqlalchemy import delete

        await init_db()
        uid = 9301101
        admin_id = 999999999
        now = msk_now()
        prev_pay_mode = None
        async with async_session_maker() as session:
            pay_cfg = await session.get(PaymentConfig, 1)
            if pay_cfg is not None:
                prev_pay_mode = pay_cfg.mode
                pay_cfg.mode = "token"
            await session.execute(delete(JournalAiOperation).where(JournalAiOperation.user_id == uid))
            await session.execute(delete(QuickNote).where(QuickNote.user_id == uid))
            await session.execute(delete(User).where(User.id == uid))
            session.add(User(id=uid, first_name="QNBuyer", balance=20.0, ai_disclaimer_accepted_at=now))
            await session.flush()
            n1 = QuickNote(user_id=uid, text="Обычная спокойная мысль о планах на неделю.", operation_key=f"qn-adm-{uid}-1")
            n2 = QuickNote(user_id=uid, text="Вторая спокойная мысль о прогулке.", operation_key=f"qn-adm-{uid}-2")
            n3 = QuickNote(user_id=uid, text="Третья мысль, повтор из кэша.", operation_key=f"qn-adm-{uid}-3")
            session.add_all([n1, n2, n3])
            await session.flush()
            n1_id, n2_id, n3_id = n1.id, n2.id, n3.id
            for nid in (n1_id, n2_id, n3_id):
                session.add(
                    JournalAiOperation(
                        operation_key=f"quick_note_ai:{nid}:1",
                        user_id=uid,
                        operation_type="quick_note_ai",
                        status="succeeded",
                        token_cost=2.0,
                        charged_at=now,
                    )
                )
            await session.commit()

        admin_texts: list[str] = []
        net_exc = TelegramNetworkError(method=SendMessage(chat_id=uid, text="x"), message="Request timeout error")

        async def route_send(*args, **kwargs):
            target = kwargs.get("chat_id", args[0] if args else None)
            text = kwargs.get("text", args[1] if len(args) > 1 else "")
            if target == uid:
                raise net_exc
            if target == admin_id:
                admin_texts.append(str(text))
            return SimpleNamespace(message_id=1)

        bot = AsyncMock()
        bot.send_message = AsyncMock(side_effect=route_send)
        cb = SimpleNamespace(
            from_user=TgUser(id=uid, is_bot=False, first_name="QNBuyer"),
            message=SimpleNamespace(chat=TgChat(id=uid, type="private")),
            answer=AsyncMock(),
        )
        fresh_res = ai_integration.QuickNoteAiResult(status="succeeded", text="Короткий разбор заметки.", cached=False)
        cached_res = ai_integration.QuickNoteAiResult(status="succeeded", text="Кэшированный разбор.", cached=True)

        try:
            with (
                patch("database.get_all_admin_ids", new=AsyncMock(return_value={admin_id})),
                patch("journal_handlers.check_paid_access", autospec=True, return_value=True),
                patch("journal_handlers.check_and_request_ai_disclaimer", autospec=True, return_value=True),
                patch(
                    "ai_integration.generate_journal_quick_note_analysis",
                    autospec=True,
                    side_effect=[fresh_res, fresh_res, fresh_res, cached_res],
                ),
            ):
                await journal_handlers.run_quick_note_ai_analysis(cb, bot, n1_id)
                await journal_handlers.run_quick_note_ai_analysis(cb, bot, n1_id)  # same note -> deduped
                await journal_handlers.run_quick_note_ai_analysis(cb, bot, n2_id)  # distinct note -> alerted
                await journal_handlers.run_quick_note_ai_analysis(cb, bot, n3_id)  # cached -> no new alert

            paid_alerts = [t for t in admin_texts if "Не удалось доставить оплаченный ответ" in t]
            self.assertEqual(len(paid_alerts), 2)
            self.assertIn("автоматический возврат токенов для этого шага не выполнялся", paid_alerts[0])
            _assert_no_raw_jargon_or_leaks(self, paid_alerts[0], "Обычная спокойная мысль")
        finally:
            async with async_session_maker() as session:
                if prev_pay_mode is not None:
                    pay_cfg = await session.get(PaymentConfig, 1)
                    if pay_cfg is not None:
                        pay_cfg.mode = prev_pay_mode
                await session.execute(delete(JournalAiOperation).where(JournalAiOperation.user_id == uid))
                await session.execute(delete(QuickNote).where(QuickNote.user_id == uid))
                await session.execute(delete(User).where(User.id == uid))
                await session.commit()

    async def test_worker_supervisor_filters_transient_tg_alerts_payment_and_sends_recovery(self):
        bot = AsyncMock()
        net_exc = TelegramNetworkError(method=SendMessage(chat_id=1, text="x"), message="Request timeout error")

        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            # 1. Non-payment worker single TelegramNetworkError -> NO alert
            runs = 0

            async def mailing_blip():
                nonlocal runs
                runs += 1
                if runs == 1:
                    raise net_exc

            await worker_supervisor.supervise_worker(mailing_blip, name="process_mailings", bot=bot, backoff_base=0.005)
            self.assertEqual(runs, 2)
            self.assertEqual(bot.send_message.await_count, 0)

            # 2. Payment-critical worker single TelegramNetworkError -> MUST alert immediately
            p_runs = 0

            async def payment_blip():
                nonlocal p_runs
                p_runs += 1
                if p_runs == 1:
                    raise net_exc

            await worker_supervisor.supervise_worker(
                payment_blip,
                name="telegram_payment_inbox_worker",
                bot=bot,
                backoff_base=0.005,
            )
            self.assertEqual(bot.send_message.await_count, 1)
            p_text = bot.send_message.await_args_list[0].args[1]
            self.assertIn("🚨", p_text)
            self.assertIn("Обработка входящих платежей Telegram Pay", p_text)
            _assert_no_raw_jargon_or_leaks(self, p_text)

            # 3. Non-payment worker RuntimeError -> crash alert + ONE recovery on heartbeat
            error_reporting.reset_alert_cooldowns_for_tests()
            worker_supervisor.reset_worker_registry_for_tests()
            bot.send_message.reset_mock()
            f_runs = 0

            async def real_crash_then_heal():
                nonlocal f_runs
                f_runs += 1
                if f_runs == 1:
                    raise RuntimeError("SECRET_WORKER_DATA_999")
                worker_supervisor.worker_heartbeat("process_mailings")
                await asyncio.sleep(0.02)
                worker_supervisor.worker_heartbeat("process_mailings")

            await worker_supervisor.supervise_worker(real_crash_then_heal, name="process_mailings", bot=bot, backoff_base=0.005)
            await asyncio.sleep(0.02)
            self.assertEqual(bot.send_message.await_count, 2)
            crash_text = bot.send_message.await_args_list[0].args[1]
            rec_text = bot.send_message.await_args_list[1].args[1]
            self.assertIn("Сбой фоновой задачи", crash_text)
            self.assertIn("Отправка массовых рассылок", crash_text)
            _assert_no_raw_jargon_or_leaks(self, crash_text, "SECRET_WORKER_DATA_999", "process_mailings")
            self.assertIn("Фоновая задача восстановила работу", rec_text)
            self.assertIn("Отправка массовых рассылок", rec_text)
            _assert_no_raw_jargon_or_leaks(self, rec_text)

            # 4. Worker stops after max_restarts
            error_reporting.reset_alert_cooldowns_for_tests()
            worker_supervisor.reset_worker_registry_for_tests()
            bot.send_message.reset_mock()

            async def always_dead():
                raise KeyError("bad")

            await worker_supervisor.supervise_worker(
                always_dead,
                name="journal_reminder_worker",
                bot=bot,
                backoff_base=0.001,
                max_restarts=1,
            )
            self.assertEqual(bot.send_message.await_count, 1)
            stop_text = bot.send_message.await_args_list[0].args[1]
            self.assertIn("Фоновая задача остановлена", stop_text)
            self.assertIn("Напоминания Дневника", stop_text)
            _assert_no_raw_jargon_or_leaks(self, stop_text)

    async def test_ai_alerts_not_called_fallback_many_attempts_and_recovery_retry(self):
        bot = AsyncMock()
        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            # Fallback configured without API key (NOT_CALLED mode)
            await error_reporting.send_terminal_ai_failure_alert(
                bot=bot,
                primary_provider="DeepSeek",
                primary_model="deepseek-chat",
                fallback_provider="OpenAI",
                fallback_model="gpt-4o-mini",
                request_type="journal_summary",
                classification="provider_5xx",
                error_message="PRIVATE_JOURNAL_TEXT_12345",
                ai_log_ids=[77],
                provider_attempts=[
                    {"provider": "DeepSeek", "model": "deepseek-chat", "status": "error", "classification": "provider_5xx"},
                    {"provider": "OpenAI", "model": "gpt-4o-mini", "status": "NOT_CALLED", "detail_code": "fallback_api_key_missing"},
                ],
            )
            txt = bot.send_message.await_args.args[1]
            self.assertIn("Сбой ИИ в дневном итоге Дневника", txt)
            self.assertIn("не был вызван", txt)
            self.assertIn("⚙️", txt)
            self.assertIn("не указан API-ключ резервного провайдера", txt)
            _assert_no_raw_jargon_or_leaks(self, txt, "PRIVATE_JOURNAL_TEXT_12345")

            # Recovery scoped by request_type; retries if first send fails
            fail_bot = AsyncMock()
            fail_bot.send_message = AsyncMock(side_effect=RuntimeError("tg down"))
            self.assertFalse(
                await error_reporting.send_ai_service_recovered_alert(
                    bot=fail_bot, provider="DeepSeek", model="deepseek-chat", request_type="chat"
                )
            )
            self.assertFalse(
                await error_reporting.send_ai_service_recovered_alert(
                    bot=fail_bot, provider="DeepSeek", model="deepseek-chat", request_type="journal_summary"
                )
            )
            # Retry succeeds strictly once
            self.assertTrue(
                await error_reporting.send_ai_service_recovered_alert(
                    bot=bot, provider="DeepSeek", model="deepseek-chat", request_type="journal_summary"
                )
            )
            self.assertFalse(
                await error_reporting.send_ai_service_recovered_alert(
                    bot=bot, provider="DeepSeek", model="deepseek-chat", request_type="journal_summary"
                )
            )
            rec_txt = bot.send_message.await_args.args[1]
            self.assertIn("AI-провайдер восстановил работу", rec_txt)
            self.assertIn("Дневной итог Дневника", rec_txt)
            _assert_no_raw_jargon_or_leaks(self, rec_txt)

            # Operator-class primary failure with successful fallback marks primary degraded for recovery alert;
            # transient rate_limit fallback does NOT mark primary degraded.
            bot.send_message.reset_mock()
            await error_reporting.send_ai_fallback_used_alert(
                bot=bot,
                primary_provider="OpenRouter",
                primary_model="gpt-5",
                fallback_provider="OpenAI",
                fallback_model="gpt-4o-mini",
                request_type="chat",
                primary_error="rate_limit",
            )
            self.assertFalse(
                await error_reporting.send_ai_service_recovered_alert(
                    bot=bot, provider="OpenRouter", model="gpt-5", request_type="chat"
                )
            )
            error_reporting.reset_alert_cooldowns_for_tests()
            auth_exc = RuntimeError("invalid api key")
            auth_exc.status_code = 401
            await error_reporting.send_ai_fallback_used_alert(
                bot=bot,
                primary_provider="OpenRouter",
                primary_model="gpt-5",
                fallback_provider="OpenAI",
                fallback_model="gpt-4o-mini",
                request_type="chat",
                primary_error=auth_exc,
            )
            self.assertTrue(
                await error_reporting.send_ai_service_recovered_alert(
                    bot=bot, provider="OpenRouter", model="gpt-5", request_type="chat"
                )
            )

    async def test_kb_quota_and_webhook_server_alerts_plain_russian_and_safe(self):
        bot = AsyncMock()
        # KB quota alert preserves OWNER_IDS routing and deduplicates
        self.assertTrue(await error_reporting.send_kb_quota_alert(bot, filename="guide.pdf", recipient_ids=[111, 222]))
        self.assertFalse(await error_reporting.send_kb_quota_alert(bot, filename="guide2.pdf", recipient_ids=[111, 222]))
        self.assertEqual(bot.send_message.await_count, 2)
        sent_to = {c.args[0] for c in bot.send_message.await_args_list}
        self.assertEqual(sent_to, {111, 222})
        kb_txt = bot.send_message.await_args_list[0].args[1]
        self.assertIn("Недостаточно средств для индексации базы знаний", kb_txt)
        self.assertIn("guide.pdf", kb_txt)
        _assert_no_raw_jargon_or_leaks(self, kb_txt, "insufficient_quota")

        # Webhook server failure (port busy) + recovery, never leaks raw secret in exception
        bot.send_message.reset_mock()
        with patch("landing_webhook.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            busy_exc = OSError(errno.EADDRINUSE, "Address already in use secret=SUPERSECRET99")
            ok = await landing_webhook._alert_admins_webhook_server_failure(bot, 8096, busy_exc)
            self.assertTrue(ok)
            fail_txt = bot.send_message.await_args.args[1]
            self.assertIn("Сбой запуска сервера приёма платежей", fail_txt)
            self.assertIn("уже занят", fail_txt)
            _assert_no_raw_jargon_or_leaks(self, fail_txt, "SUPERSECRET99")

            ok_rec = await landing_webhook._alert_admins_webhook_server_recovered(bot, 8096, 185)
            self.assertTrue(ok_rec)
            rec_txt = bot.send_message.await_args.args[1]
            self.assertIn("Сервер приёма платежей восстановил работу", rec_txt)
            self.assertIn("3м", rec_txt)
            _assert_no_raw_jargon_or_leaks(self, rec_txt)
