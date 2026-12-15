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

    async def test_prolonged_telegram_outage_sends_one_alert_then_one_recovery_via_middleware(self):
        t0 = datetime(2026, 12, 15, 21, 0, 0)
        method = SendMessage(chat_id=123, text="hi")
        exc_proxy = TelegramNetworkError(method=method, message="Couldn't connect to proxy 10.99.88.77:3128")
        bot = AsyncMock()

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
            self.assertTrue(await error_reporting.record_telegram_network_error(bot, exc_proxy, now=t0 + timedelta(hours=7)))
            self.assertEqual(bot.send_message.await_count, 2)
            self.assertIn("Напоминание", bot.send_message.await_args_list[1].args[1])

            # Clean update via real TraceContextMiddleware triggers ONE recovery notice
            mw = handlers.TraceContextMiddleware()
            event = SimpleNamespace(from_user=TgUser(id=555, is_bot=False, first_name="U"))

            async def ok_handler(ev, data):
                return "ok"

            await mw(ok_handler, event, {"bot": bot})
            self.assertEqual(bot.send_message.await_count, 3)
            rec_text = bot.send_message.await_args_list[2].args[1]
            self.assertIn("Восстановление: связь с Telegram API / прокси в норме", rec_text)
            self.assertIn("Вмешательство администратора не требуется", rec_text)
            _assert_no_raw_jargon_or_leaks(self, rec_text)

            # Subsequent healthy updates produce NO duplicate recovery
            await mw(ok_handler, event, {"bot": bot})
            self.assertEqual(bot.send_message.await_count, 3)

    async def test_unalerted_telegram_outage_does_not_send_confusing_recovery(self):
        t0 = datetime(2026, 12, 15, 22, 0, 0)
        exc = TelegramNetworkError(method=SendMessage(chat_id=1, text="x"), message="Request timeout error")
        failing_bot = AsyncMock()
        failing_bot.send_message = AsyncMock(side_effect=RuntimeError("tg totally unreachable"))
        ok_bot = AsyncMock()

        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            for i in range(3):
                await error_reporting.record_telegram_network_error(failing_bot, exc, now=t0 + timedelta(seconds=i * 10))
            self.assertTrue(error_reporting.has_active_telegram_network_incident())
            # Recovery stays silent because the outage alert was never delivered
            self.assertFalse(await error_reporting.record_telegram_network_success(ok_bot, now=t0 + timedelta(minutes=5)))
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
                ok = await handlers._refund_user_tokens_atomic(uid, 5.0, bot=bot)
            self.assertFalse(ok)
            self.assertEqual(bot.send_message.await_count, 4)
            ref_text = bot.send_message.await_args_list[3].args[1]
            self.assertIn("Сбой автоматического возврата токенов", ref_text)
            self.assertIn("5 токенов", ref_text)
            _assert_no_raw_jargon_or_leaks(self, ref_text)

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
