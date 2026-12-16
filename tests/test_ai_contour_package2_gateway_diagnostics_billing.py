"""Package 2 regression tests for VitaliyBot AI Contour Audit:
AI-012, AI-015, AI-016, AI-017, AI-018, AI-019, AI-020, AI-021, AI-022, AI-023,
AI-024, AI-025, AI-026, AI-041, AI-042, AI-043, AI-044, AI-045, AI-046, AI-047, AI-048.
"""

from __future__ import annotations

import asyncio
import gc
import io
import json
import os
import unittest
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from aiogram.exceptions import TelegramForbiddenError, TelegramRetryAfter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.methods import SendMessage
from sqlalchemy import delete, select

import ai_dialogue_service
import ai_integration
import ai_logs
import ai_logs_admin
import background_worker
import error_reporting
import funnel
import handlers
import journal_handlers
import journal_service
import keyboards as kb
import kie_client
import main as main_module
import openrouter_models
import test_system_handlers
import worker_supervisor
from aiogram.types import Chat as TgChat, ErrorEvent, Message as TgMessage, Update as TgUpdate, User as TgUser
from admin_roles import AdminRole
from database import (
    AIConfig,
    AILog,
    FSMStateRecord,
    FunnelConfig,
    FunnelState,
    JournalAiOperation,
    JournalAnswer,
    JournalEntry,
    Message as DBMessage,
    PaymentConfig,
    PendingAiFlow,
    SessionSummary,
    SummaryClaim,
    TestAttempt,
    TestQuestion,
    TestSession,
    TestSet,
    Topic,
    TopicDialogueConfig,
    User,
    UserTopicSession,
    async_session_maker,
    init_db,
    resolve_content_media_id,
)
from fsm_storage import SQLAlchemyFSMStorage
from time_utils import msk_now


class Package2AiContourTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await init_db()
        error_reporting.reset_alert_cooldowns_for_tests()
        worker_supervisor.reset_worker_registry_for_tests()
        ai_dialogue_service.reset_ai_chat_runtime_state()
        async with async_session_maker() as session:
            cfg = await session.get(AIConfig, 1)
            if cfg is None:
                cfg = AIConfig(id=1)
                session.add(cfg)
            cfg.provider = "OpenAI"
            cfg.openai_api_key = "sk-test-primary-key"
            cfg.openai_model = "gpt-4o"
            cfg.deepseek_api_key = "sk-test-ds-key"
            cfg.deepseek_model = "deepseek-chat"
            cfg.kie_api_key = "sk-test-kie-key"
            cfg.kie_model = "gemini-3-flash"
            cfg.openrouter_api_key = "sk-test-or-key"
            cfg.openrouter_model = openrouter_models.OPENROUTER_DEFAULT_MODEL
            cfg.allow_fallback = False
            cfg.fallback_provider = None
            cfg.fallback_model = None
            cfg.temperature = 0.7
            cfg.max_tokens = 4096
            cfg.transcription_provider = "OpenAI"
            cfg.max_voice_duration_sec = 180

            p_cfg = await session.get(PaymentConfig, 1)
            if p_cfg is None:
                p_cfg = PaymentConfig(id=1, mode="free", cost_per_message=1.0, low_balance_threshold=5.0)
                session.add(p_cfg)
            else:
                p_cfg.mode = "free"
                p_cfg.cost_per_message = 1.0
                p_cfg.low_balance_threshold = 5.0
            await session.commit()

    async def asyncTearDown(self):
        error_reporting.reset_alert_cooldowns_for_tests()
        worker_supervisor.reset_worker_registry_for_tests()
        async with async_session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            if p_cfg is not None:
                p_cfg.mode = "free"
            top_j = await session.scalar(select(Topic).where(Topic.slug == "journal"))
            if top_j is not None:
                top_j.is_paid = False
            await session.commit()

    async def _create_user(
        self,
        user_id: int,
        *,
        balance: float = 10.0,
        is_admin: bool = False,
        admin_role: str | None = None,
        is_blocked: bool = False,
        accepted_disclaimer: bool = True,
        topic_slug: str = "free_session",
        sub_end: datetime | None = None,
    ) -> User:
        now = msk_now()
        async with async_session_maker() as session:
            await session.execute(delete(DBMessage).where(DBMessage.user_id == user_id))
            await session.execute(delete(JournalAiOperation).where(JournalAiOperation.user_id == user_id))
            await session.execute(delete(JournalAnswer).where(JournalAnswer.entry_id.in_(
                select(JournalEntry.id).where(JournalEntry.user_id == user_id)
            )))
            await session.execute(delete(JournalEntry).where(JournalEntry.user_id == user_id))
            await session.execute(delete(FunnelState).where(FunnelState.user_id == user_id))
            await session.execute(delete(SummaryClaim).where(SummaryClaim.user_id == user_id))
            await session.execute(delete(SessionSummary).where(SessionSummary.user_id == user_id))
            await session.execute(delete(PendingAiFlow).where(PendingAiFlow.user_id == user_id))
            await session.execute(delete(UserTopicSession).where(UserTopicSession.user_id == user_id))
            await session.execute(delete(FSMStateRecord).where(FSMStateRecord.key.like(f"%:{user_id}:{user_id}")))
            await session.execute(delete(User).where(User.id == user_id))
            user = User(
                id=user_id,
                first_name=f"User{user_id}",
                username=f"user_{user_id}",
                balance=balance,
                is_admin=is_admin,
                admin_role=admin_role,
                is_blocked=is_blocked,
                current_topic_slug=topic_slug,
                current_dialogue_id=1,
                subscription_end=sub_end,
                ai_disclaimer_accepted_at=now if accepted_disclaimer else None,
                ai_disclaimer_version=1 if accepted_disclaimer else 0,
            )
            session.add(user)
            await session.commit()
            return user

    # ------------------------------------------------------------------
    # AI-015 / AI-016 / AI-041: Gateway timeouts, empty/error payloads,
    # narrow fallback try/except, temperature=0.0, reasoning models, KIE HTML 502
    # ------------------------------------------------------------------
    async def test_ai015_ai016_gateway_timeouts_proxy_and_empty_response_fallback(self):
        # 1. Proxy parser handles quotes & lowercase env
        with patch.dict(os.environ, {"openrouter_proxy": ' "socks5://127.0.0.1:1080" '}, clear=False):
            os.environ.pop("OPENROUTER_PROXY", None)
            self.assertEqual(ai_integration.resolve_openrouter_proxy(), "socks5://127.0.0.1:1080")

        # 2. Explicit timeouts on clients (compatible with both httpx and httpx2 in openai v2)
        async with async_session_maker() as session:
            _, emb_client, chat_client, _, err = await ai_integration._prepare_clients(session)
            self.assertIsNone(err)
            self.assertEqual(chat_client.timeout.connect, 10.0)
            self.assertEqual(chat_client.timeout.read, 45.0)
            self.assertEqual(chat_client.max_retries, 1)
            await ai_integration._close_ai_client(chat_client)
            if emb_client is not chat_client:
                await ai_integration._close_ai_client(emb_client)

        bg_client = await background_worker.get_openai_client()
        self.assertIsNotNone(bg_client)
        self.assertEqual(bg_client.timeout.connect, 10.0)
        self.assertEqual(bg_client.timeout.read, 45.0)
        await bg_client.close()

        # 3. Temperature=0.0 preserved; reasoning model omits temperature
        cfg_zero = AIConfig(provider="OpenAI", temperature=0.0, max_tokens=1024)
        self.assertEqual(ai_integration._resolve_effective_temperature(cfg_zero, "gpt-4o"), 0.0)
        self.assertIsNone(ai_integration._resolve_effective_temperature(cfg_zero, "openai/o3-mini"))

        # 4. HTTP 200 error envelope & empty content raise typed errors
        fake_client = MagicMock()
        fake_client.chat.completions.create = AsyncMock(
            return_value=SimpleNamespace(
                choices=[],
                model_dump=lambda: {"error": {"code": 502, "message": "upstream gateway"}},
            )
        )
        with self.assertRaises(ai_integration.InvalidAIResponseError):
            await ai_integration._generate_chat_response(cfg_zero, fake_client, "gpt-4o", [{"role": "user", "content": "hi"}])

        fake_client.chat.completions.create = AsyncMock(
            return_value=SimpleNamespace(
                choices=[SimpleNamespace(message=SimpleNamespace(content="   "), finish_reason="stop")],
                model_dump=lambda: {"choices": [{"message": {"content": "   "}}]},
            )
        )
        with self.assertRaises(ai_integration.EmptyAIResponseError):
            await ai_integration._generate_chat_response(cfg_zero, fake_client, "gpt-4o", [{"role": "user", "content": "hi"}])

        # 5. KIE _safe_json handles HTML 502 cleanly
        html_resp = httpx.Response(502, text="<html>Bad Gateway</html>")
        with self.assertRaises(kie_client.KIEError) as ctx:
            kie_client._safe_json(html_resp, "chat")
        self.assertEqual(ctx.exception.status_code, 502)

    async def test_ai017_ai041_fallback_rules_and_narrow_try_except(self):
        uid = 9200101
        await self._create_user(uid)

        # Empty fallback_provider must NOT default to OpenAI
        cfg_empty_fb = AIConfig(
            provider="DeepSeek",
            openai_api_key="sk-oa",
            deepseek_api_key="sk-ds",
            allow_fallback=True,
            fallback_provider="",
        )
        self.assertEqual(ai_integration._prepare_fallback_client(cfg_empty_fb), (None, None, None))

        # Identical (provider, model) fallback must be skipped
        cfg_same_fb = AIConfig(
            provider="OpenAI",
            openai_api_key="sk-oa",
            openai_model="gpt-4o",
            allow_fallback=True,
            fallback_provider="OpenAI",
            fallback_model="gpt-4o",
        )
        self.assertEqual(
            ai_integration._prepare_fallback_client(cfg_same_fb, primary_provider="OpenAI", primary_model="gpt-4o"),
            (None, None, None),
        )

        # Narrow fallback try/except: post-LLM error must NOT trigger a second paid fallback LLM call
        async with async_session_maker() as session:
            cfg = await session.get(AIConfig, 1)
            cfg.allow_fallback = True
            cfg.fallback_provider = "DeepSeek"
            cfg.fallback_model = "deepseek-chat"
            await session.commit()

        llm_calls = []

        async def ok_llm(cfg_arg, client_arg, model_arg, messages_arg):
            llm_calls.append((cfg_arg.provider, model_arg))
            return ai_integration.StructuredAIResponse(
                text="Нормальный ответ",
                raw_payload={"usage": {"prompt_tokens": 10, "completion_tokens": 5}},
                http_status=200,
                finish_reason="stop",
            )

        with patch("ai_integration._generate_chat_response", side_effect=ok_llm), \
             patch("ai_integration._process_ai_automation_and_clean_text", side_effect=RuntimeError("post-processing DB boom")):
            with self.assertRaises(RuntimeError):
                await ai_integration.get_ai_response_for_topic(uid, "Привет", "Тест")
        self.assertEqual(len(llm_calls), 1, "Post-LLM failure must NOT invoke paid fallback LLM!")

        # get_standalone_ai_response executes fallback and logs both attempts under one group
        standalone_calls = []

        async def flaky_standalone(cfg_arg, client_arg, model_arg, messages_arg):
            standalone_calls.append(cfg_arg.provider)
            if len(standalone_calls) == 1:
                raise httpx.ReadTimeout("primary timeout")
            return ai_integration.StructuredAIResponse(
                text="Резервный ответ standalone",
                raw_payload={"usage": {"prompt_tokens": 12, "completion_tokens": 8, "cost": 0.0012}},
                http_status=200,
                finish_reason="stop",
                diagnostics={"usage": {"prompt_tokens": 12, "completion_tokens": 8}, "cost_usd": 0.0012},
            )

        with patch("ai_integration._generate_chat_response", side_effect=flaky_standalone), \
             patch("ai_integration.send_ai_fallback_used_alert", new=AsyncMock()):
            res = await ai_integration.get_standalone_ai_response(
                "sys", "usr", user_id=uid, request_type="session_summary", request_group_id="grp_pkg2_st"
            )
        self.assertEqual(res, "Резервный ответ standalone")
        self.assertEqual(standalone_calls, ["OpenAI", "DeepSeek"])

        async with async_session_maker() as session:
            logs = (
                await session.scalars(
                    select(AILog).where(AILog.request_group_id == "grp_pkg2_st").order_by(AILog.attempt_no.asc())
                )
            ).all()
            self.assertEqual(len(logs), 2)
            self.assertEqual(logs[0].status, "error")
            self.assertEqual(logs[1].status, "success")
            self.assertEqual(logs[1].attempt_role, "fallback")
            self.assertEqual(logs[1].prompt_tokens, 12)
            self.assertEqual(logs[1].completion_tokens, 8)
            self.assertAlmostEqual(logs[1].cost_usd, 0.0012, places=6)

    # ------------------------------------------------------------------
    # AI-012: Typed error responses never persisted in funnel or tests
    # ------------------------------------------------------------------
    async def test_ai012_funnel_and_test_do_not_persist_ai_errors(self):
        uid = 9200102
        await self._create_user(uid)
        bot = AsyncMock()
        wait_msg = MagicMock()
        wait_msg.delete = AsyncMock()
        bot.send_message = AsyncMock(return_value=wait_msg)

        err_resp = ai_integration.AIErrorResponse(
            "Internal failure detail",
            user_message="⚠️ Сервис временно недоступен.",
            error_code="timeout",
        )
        with patch("funnel.get_ai_response_for_topic", new=AsyncMock(return_value=err_resp)):
            await funnel.deliver_analysis_core(bot, uid, uid, "Мой опыт после практики")

        async with async_session_maker() as session:
            msgs = (await session.scalars(select(DBMessage).where(DBMessage.user_id == uid))).all()
            f_state = await session.get(FunnelState, uid)
            self.assertEqual(len(msgs), 0, "Orphan user & error assistant messages must NOT remain in DBMessage")
            self.assertNotEqual(f_state.stage, "post_analysis", "Funnel stage must NOT advance on AI error")

        # Valid JSON funnel analysis stores clean parsed reply in DBMessage (not raw JSON)
        valid_json = json.dumps(
            {
                "mode": "normal",
                "has_experience": True,
                "has_question": False,
                "is_skeptic": False,
                "is_empty": False,
                "show_offer": True,
                "reply": "Чистый разбор без JSON",
                "bridge": "Хочешь глубже?",
            },
            ensure_ascii=False,
        )
        with patch("funnel.get_ai_response_for_topic", new=AsyncMock(return_value=valid_json)), \
             patch("funnel.render_funnel_analysis", new=AsyncMock()):
            await funnel.deliver_analysis_core(bot, uid, uid, "Повторный опыт")

        async with async_session_maker() as session:
            asst_msgs = (
                await session.scalars(
                    select(DBMessage).where(DBMessage.user_id == uid, DBMessage.role == "assistant")
                )
            ).all()
            self.assertEqual(len(asst_msgs), 1)
            self.assertEqual(asst_msgs[0].content, "Чистый разбор без JSON")

        # Universal test _finish_test on AIErrorResponse does NOT persist error in DBMessage
        uid_t = 9200103
        await self._create_user(uid_t)
        async with async_session_maker() as session:
            ts = TestSet(slug="pkg2_test_set", title="Pkg2 Test", is_enabled=True)
            session.add(ts)
            await session.flush()
            session.add(TestQuestion(test_set_id=ts.id, text="Как дела?", order_num=1, is_active=True))
            att = TestAttempt(user_id=uid_t, test_set_id=ts.id, purpose="standalone", status="in_progress", answers="[]")
            session.add(att)
            await session.flush()
            session.add(TestSession(user_id=uid_t, test_set_id=ts.id, attempt_id=att.id, answers="[]", current_question_index=1))
            await session.commit()

        state = FSMContext(storage=MemoryStorage(), key=StorageKey(bot_id=1, chat_id=uid_t, user_id=uid_t))
        with patch("test_system_handlers.get_ai_response_for_topic", new=AsyncMock(return_value=err_resp)):
            await test_system_handlers._finish_test(bot, uid_t, state, [{"question": "Как дела?", "answer": "Хорошо"}])

        async with async_session_maker() as session:
            t_msgs = (await session.scalars(select(DBMessage).where(DBMessage.user_id == uid_t))).all()
            self.assertEqual(len(t_msgs), 0, "AIErrorResponse must NOT be stored as test_handoff assistant message")

    # ------------------------------------------------------------------
    # AI-018 / AI-043: Admin UI runtime settings & OpenRouter catalog extension
    # ------------------------------------------------------------------
    async def test_ai018_ai043_admin_runtime_settings_and_openrouter_extra_models(self):
        storage = MemoryStorage()
        state = FSMContext(storage=storage, key=StorageKey(bot_id=1, chat_id=999999999, user_id=999999999))
        bot = AsyncMock()
        cb = SimpleNamespace(
            data="admin_ai_toggle_fallback",
            from_user=SimpleNamespace(id=999999999),
            message=SimpleNamespace(chat=SimpleNamespace(id=999999999), message_id=10, edit_text=AsyncMock()),
            answer=AsyncMock(),
        )
        with patch("handlers.send_smart_content", new=AsyncMock()):
            await handlers.admin_ai_toggle_fallback(cb, state=state)
            cb.data = "admin_ai_fb_prov_DeepSeek"
            await handlers.admin_ai_fb_prov_select(cb, state=state)
            cb.data = "admin_ai_toggle_transcription_provider"
            await handlers.admin_ai_toggle_transcription_provider(cb, state=state)

            await state.set_state(handlers.AdminStates.set_ai_temperature)
            await state.update_data(message_id_to_edit=10)
            msg_temp_denied = SimpleNamespace(
                text="0.9",
                from_user=SimpleNamespace(id=555555),
                chat=SimpleNamespace(id=555555),
                answer=AsyncMock(),
                delete=AsyncMock(),
            )
            await handlers.save_ai_temperature(msg_temp_denied, state, bot)

            await state.set_state(handlers.AdminStates.set_ai_temperature)
            await state.update_data(message_id_to_edit=10)
            msg_temp = SimpleNamespace(
                text="0.3",
                from_user=SimpleNamespace(id=999999999),
                chat=SimpleNamespace(id=999999999),
                answer=AsyncMock(),
                delete=AsyncMock(),
            )
            await handlers.save_ai_temperature(msg_temp, state, bot)

            await state.set_state(handlers.AdminStates.set_ai_max_tokens)
            await state.update_data(message_id_to_edit=10)
            msg_tok = SimpleNamespace(
                text="2048",
                from_user=SimpleNamespace(id=999999999),
                chat=SimpleNamespace(id=999999999),
                answer=AsyncMock(),
                delete=AsyncMock(),
            )
            await handlers.save_ai_max_tokens(msg_tok, state, bot)

            await state.set_state(handlers.AdminStates.set_max_voice_duration)
            await state.update_data(message_id_to_edit=10)
            msg_voice = SimpleNamespace(
                text="90",
                from_user=SimpleNamespace(id=999999999),
                chat=SimpleNamespace(id=999999999),
                answer=AsyncMock(),
                delete=AsyncMock(),
            )
            await handlers.save_max_voice_duration(msg_voice, state, bot)

        async with async_session_maker() as session:
            cfg = await session.get(AIConfig, 1)
            self.assertTrue(cfg.allow_fallback)
            self.assertEqual(cfg.fallback_provider, "DeepSeek")
            self.assertEqual(cfg.transcription_provider, "KIE")
            self.assertAlmostEqual(cfg.temperature, 0.3, places=2)
            self.assertEqual(cfg.max_tokens, 2048)
            self.assertEqual(cfg.max_voice_duration_sec, 90)

        # Case-insensitive provider highlight in keyboard
        markup = kb.ai_settings_keyboard("openrouter")
        labels = [b.text for row in markup.inline_keyboard for b in row]
        self.assertIn("✅ OpenRouter", labels)
        self.assertIn("📊 Диагностика ИИ", labels)
        self.assertIn("🛡 Параметры и Fallback ИИ", labels)

        # OPENROUTER_EXTRA_MODELS env opt-in while default strict validation stays enforced
        with self.assertRaises(openrouter_models.OpenRouterModelError):
            openrouter_models.resolve_openrouter_model("custom/unlisted-model")
        with patch.dict(os.environ, {"OPENROUTER_EXTRA_MODELS": "custom/approved-extra"}, clear=False):
            self.assertEqual(
                openrouter_models.resolve_openrouter_model("custom/approved-extra"),
                "custom/approved-extra",
            )

    # ------------------------------------------------------------------
    # AI-019: transcribe_audio (OpenAI direct + KIE->Whisper on timeout) & vision AILog
    # ------------------------------------------------------------------
    async def test_ai019_transcribe_audio_openai_and_kie_timeout_fallback(self):
        # A. OpenAI direct transcription
        fake_whisper = MagicMock()
        fake_whisper.audio.transcriptions.create = AsyncMock(return_value=SimpleNamespace(text="Привет мир"))
        fake_whisper.close = AsyncMock()
        with patch("ai_integration.AsyncOpenAI", return_value=fake_whisper):
            txt = await ai_integration.transcribe_audio(b"oggbytes", "voice.ogg")
        self.assertEqual(txt, "Привет мир")
        fake_whisper.close.assert_awaited_once()

        # B. KIE timeout falls back to OpenAI Whisper (not just KIEError!)
        async with async_session_maker() as session:
            cfg = await session.get(AIConfig, 1)
            cfg.transcription_provider = "KIE"
            await session.commit()

        fake_whisper_fb = MagicMock()
        fake_whisper_fb.audio.transcriptions.create = AsyncMock(return_value=SimpleNamespace(text="Резервная расшифровка"))
        fake_whisper_fb.close = AsyncMock()
        with patch("ai_integration.kie_transcribe", side_effect=httpx.ReadTimeout("KIE timed out")), \
             patch("ai_integration.AsyncOpenAI", return_value=fake_whisper_fb):
            txt_fb = await ai_integration.transcribe_audio(b"oggbytes", "voice.ogg")
        self.assertEqual(txt_fb, "Резервная расшифровка")

        async with async_session_maker() as session:
            asr_logs = (
                await session.scalars(select(AILog).where(AILog.request_type == "transcription"))
            ).all()
            self.assertGreaterEqual(len(asr_logs), 3)

    # ------------------------------------------------------------------
    # AI-020 / AI-021: Heartbeat resilience & worker supervisor restart
    # ------------------------------------------------------------------
    async def test_ai020_ai021_heartbeat_resilience_and_worker_supervisor(self):
        # 1. _stop_journal_heartbeat absorbs crashed heartbeat task without propagating
        async def exploding_hb():
            raise RuntimeError("transient db error")

        t = asyncio.create_task(exploding_hb())
        await asyncio.sleep(0.02)
        await ai_integration._stop_journal_heartbeat(t)

        # 2. supervise_worker restarts crashing worker, uses real notify_admins_about_error
        # signature, delivers alert to Telegram admins, and never leaks private text/secrets
        attempts = 0
        private_worker_secret = "PRIVATE_WORKER_TEXT_9911 sk-proj-WorkerSecret1234567890"

        async def flaky_worker():
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise RuntimeError(f"worker crash: {private_worker_secret}")
            worker_supervisor.worker_heartbeat("test_flaky_worker")

        worker_bot = AsyncMock()
        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            await worker_supervisor.supervise_worker(
                flaky_worker,
                name="test_flaky_worker",
                bot=worker_bot,
                backoff_base=0.01,
                backoff_max=0.05,
            )
        self.assertEqual(attempts, 2)
        self.assertGreaterEqual(worker_bot.send_message.await_count, 1)
        alert_text = worker_bot.send_message.await_args_list[0].args[1]
        self.assertIn("Сбой фоновой задачи", alert_text)
        self.assertIn("test_flaky_worker", alert_text)
        self.assertIn("<b>Что произошло:</b>", alert_text)
        self.assertIn("<b>Последствия:</b>", alert_text)
        self.assertIn("<b>Что делать:</b>", alert_text)
        self.assertNotIn("application_internal", alert_text)
        self.assertNotIn("PRIVATE_WORKER_TEXT_9911", alert_text)
        self.assertNotIn("sk-proj-WorkerSecret", alert_text)
        snap = {w["name"]: w for w in worker_supervisor.get_workers_status_snapshot()}
        self.assertIn("test_flaky_worker", snap)
        self.assertEqual(snap["test_flaky_worker"]["restart_count"], 1)
        self.assertEqual(snap["test_flaky_worker"]["last_error_type"], "RuntimeError")
        self.assertNotIn("PRIVATE_WORKER_TEXT_9911", snap["test_flaky_worker"]["last_error_summary"])
        self.assertNotIn("sk-proj-WorkerSecret", snap["test_flaky_worker"]["last_error_summary"])

        # 3. run_journal_summary_and_update handles unexpected crash safely with retry button
        bot = AsyncMock()
        with patch("ai_integration.generate_journal_daily_summary", side_effect=RuntimeError("unexpected boom")):
            await journal_handlers.run_journal_summary_and_update(123, 9200104, 9200104, bot)
        bot.send_message.assert_awaited_once()
        self.assertIn("повторить", bot.send_message.call_args.kwargs["text"].lower())

    # ------------------------------------------------------------------
    # AI-022: SQLAlchemyFSMStorage persistence across restart
    # ------------------------------------------------------------------
    async def test_ai022_sqlalchemy_fsm_storage_persists_across_restart(self):
        key = StorageKey(bot_id=777, chat_id=9200105, user_id=9200105)
        storage1 = SQLAlchemyFSMStorage()
        await storage1.set_state(key, "UserStates:chatting")
        await storage1.set_data(key, {"current_topic_slug": "stress", "dialogue_id": 4})

        # Simulate process restart with brand-new storage instance
        storage2 = SQLAlchemyFSMStorage()
        self.assertEqual(await storage2.get_state(key), "UserStates:chatting")
        self.assertEqual(await storage2.get_data(key), {"current_topic_slug": "stress", "dialogue_id": 4})

        # Clear removes row
        await storage2.set_state(key, None)
        await storage2.set_data(key, {})
        self.assertIsNone(await storage2.get_state(key))
        self.assertEqual(await storage2.get_data(key), {})

    # ------------------------------------------------------------------
    # AI-023 / AI-024: Summary access guard, voice duration guard,
    # subscription check & concurrent dynamics/summary_retry dedup
    # ------------------------------------------------------------------
    async def test_ai023_summary_access_guards_and_blocked_user(self):
        uid = 9200106
        await self._create_user(uid, is_blocked=True)
        bot = AsyncMock()
        cb = SimpleNamespace(
            data="ai_gen_summary:stress:1",
            from_user=SimpleNamespace(id=uid),
            answer=AsyncMock(),
            message=SimpleNamespace(chat=SimpleNamespace(id=uid), answer=AsyncMock()),
        )
        with patch("handlers.generate_session_summary", new=AsyncMock()) as mock_gen:
            await handlers.cb_ai_gen_summary(cb, AsyncMock(), bot)
        mock_gen.assert_not_awaited()
        self.assertIn("заблокирован", cb.answer.call_args[0][0].lower())

        # Unblocked user, but topic disabled summary_generation_enabled=False
        await self._create_user(uid, is_blocked=False)
        async with async_session_maker() as session:
            existing_cfg = await session.scalar(
                select(TopicDialogueConfig).where(TopicDialogueConfig.topic_slug == "stress")
            )
            if existing_cfg:
                existing_cfg.summary_generation_enabled = False
            else:
                session.add(TopicDialogueConfig(topic_slug="stress", summary_generation_enabled=False))
            await session.commit()

        cb.answer.reset_mock()
        with patch("handlers.generate_session_summary", new=AsyncMock()) as mock_gen:
            await handlers.cb_ai_gen_summary(cb, AsyncMock(), bot)
        mock_gen.assert_not_awaited()
        self.assertIn("отключена", cb.answer.call_args[0][0].lower())

        # Restore summary_generation_enabled=True
        async with async_session_maker() as session:
            existing_cfg = await session.scalar(
                select(TopicDialogueConfig).where(TopicDialogueConfig.topic_slug == "stress")
            )
            if existing_cfg:
                existing_cfg.summary_generation_enabled = True
                await session.commit()

    async def test_ai024_voice_duration_limit_and_journal_billing_dedup(self):
        uid = 9200107
        await self._create_user(uid, balance=10.0)
        async with async_session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            p_cfg.mode = "token"
            p_cfg.cost_per_message = 2.0
            a_cfg = await session.get(AIConfig, 1)
            a_cfg.max_voice_duration_sec = 60
            await session.commit()

        bot = AsyncMock()
        voice_msg = SimpleNamespace(
            from_user=SimpleNamespace(id=uid, first_name="VoiceUser"),
            chat=SimpleNamespace(id=uid),
            voice=SimpleNamespace(file_id="fid_long", duration=300, file_name="long.ogg"),
            audio=None,
            caption=None,
            message_id=555,
            answer=AsyncMock(),
        )
        with patch("handlers.transcribe_audio", new=AsyncMock()) as mock_asr:
            await handlers.process_chat_audio(voice_msg, bot, state=None)
        mock_asr.assert_not_awaited()
        self.assertIn("слишком длинное", voice_msg.answer.call_args[0][0].lower())
        async with async_session_maker() as session:
            u = await session.get(User, uid)
            self.assertEqual(u.balance, 10.0, "Oversized audio must NOT debit tokens!")

        # Journal subscription mode enforcement + summary_retry concurrent dedup
        async with async_session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            p_cfg.mode = "subscription"
            top = await session.scalar(select(Topic).where(Topic.slug == "journal"))
            if top:
                top.is_paid = True
            await session.commit()

        async with async_session_maker() as session:
            with self.assertRaises(PermissionError):
                await journal_service.initiate_journal_ai_operation(
                    session, "sub_check_op_1", uid, "daily_summary", entry_id=999
                )

        # Token mode: concurrent summary_retry with DIFFERENT random token8 must NOT double-bill
        async with async_session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            p_cfg.mode = "token"
            p_cfg.cost_per_message = 3.0
            await session.commit()

        async with async_session_maker() as s1:
            op1, won1 = await journal_service.initiate_journal_ai_operation(
                s1, "summary_retry:777:tok_aaa", uid, "summary_retry", entry_id=777
            )
        async with async_session_maker() as s2:
            op2, won2 = await journal_service.initiate_journal_ai_operation(
                s2, "summary_retry:777:tok_bbb", uid, "summary_retry", entry_id=777
            )
        self.assertTrue(won1)
        self.assertFalse(won2, "Second summary_retry for same live entry_id must NOT win or double-bill!")
        self.assertEqual(op1.id, op2.id)
        async with async_session_maker() as session:
            u = await session.get(User, uid)
            self.assertEqual(u.balance, 7.0, "Balance must be debited strictly ONCE (10 - 3 = 7)")

    # ------------------------------------------------------------------
    # AI-025 / AI-026: «Диагностика ИИ» dashboard, unknown cost semantics,
    # RBAC, safe bounded export, and opt-in ai_logs retention cleanup
    # ------------------------------------------------------------------
    async def test_ai025_ai026_diagnostics_screen_unknown_cost_export_and_retention(self):
        admin_uid = 999999999
        support_uid = 9200108
        await self._create_user(support_uid, is_admin=True, admin_role=AdminRole.SUPPORT.value)

        async with async_session_maker() as session:
            await session.execute(delete(AILog))
            await session.commit()

        # Record 3 logs: 1 with explicit cost, 1 with UNKNOWN cost (None), 1 fallback error
        await ai_logs.record_ai_attempt_log(
            user_id=9200101,
            request_type="chat",
            provider="OpenRouter",
            model="openai/gpt-5.6-terra",
            status="success",
            latency_ms=400,
            prompt_tokens=100,
            completion_tokens=50,
            cost_usd=0.0025,
            attempt_no=1,
            attempt_role="primary",
        )
        await ai_logs.record_ai_attempt_log(
            user_id=9200101,
            request_type="journal_summary",
            provider="KIE",
            model="gemini-3-flash",
            status="success",
            latency_ms=1200,
            attempt_no=1,
            attempt_role="primary",
        )
        await ai_logs.record_ai_attempt_log(
            user_id=9200101,
            request_type="chat",
            provider="DeepSeek",
            model="deepseek-chat",
            status="error",
            latency_ms=800,
            error_type="ReadTimeout",
            error_classification="timeout",
            error_message="secret_client_diary_text sk-secret12345678901234567890",
            http_status=504,
            attempt_no=2,
            attempt_role="fallback",
        )

        async with async_session_maker() as session:
            snap = await ai_logs_admin.build_ai_diagnostics_snapshot(session, period="24h")

        s = snap["summary"]
        self.assertEqual(s["total_requests"], 3)
        self.assertEqual(s["error_count"], 1)
        self.assertAlmostEqual(s["error_rate_pct"], 33.3, places=1)
        self.assertEqual(s["fallback_total"], 1)
        self.assertEqual(s["known_cost_count"], 1)
        self.assertEqual(s["unknown_cost_count"], 2, "Unknown cost must NOT be substituted with 0")
        self.assertAlmostEqual(s["known_cost_usd"], 0.0025, places=6)
        self.assertEqual(s["max_latency_ms"], 1200)

        html_text = ai_logs_admin.format_ai_diagnostics_html(snap)
        self.assertIn("Диагностика ИИ", html_text)
        self.assertIn("$0.0025", html_text)
        self.assertIn("без цены", html_text)
        self.assertNotIn("secret_client_diary_text", html_text)
        self.assertNotIn("sk-secret", html_text)

        # RBAC: SUPPORT cannot open diagnostics or export
        cb_support = SimpleNamespace(
            data="admin_ai_diagnostics",
            from_user=SimpleNamespace(id=support_uid),
            message=SimpleNamespace(edit_text=AsyncMock(), answer_document=AsyncMock()),
            answer=AsyncMock(),
        )
        await ai_logs_admin.callback_admin_ai_diagnostics_default(cb_support)
        self.assertIn("запрещён", cb_support.answer.call_args[0][0].lower())
        cb_support.message.edit_text.assert_not_awaited()

        # SYSTEM admin can export bounded JSON diagnostics
        cb_admin = SimpleNamespace(
            data="export_ai_diagnostics_24h",
            from_user=SimpleNamespace(id=admin_uid),
            message=SimpleNamespace(answer_document=AsyncMock()),
            answer=AsyncMock(),
        )
        await ai_logs_admin.callback_export_ai_diagnostics(cb_admin)
        cb_admin.message.answer_document.assert_awaited_once()
        doc = cb_admin.message.answer_document.call_args.kwargs["document"]
        exported_json = doc.data.decode("utf-8")
        self.assertNotIn("secret_client_diary_text", exported_json)
        self.assertNotIn("sk-secret", exported_json)

        # AI-026 retention cleanup: dry_run leaves data intact; explicit run trims old payloads & deletes expired rows
        old_dt = datetime.utcnow() - timedelta(days=45)
        mid_dt = datetime.utcnow() - timedelta(days=12)
        async with async_session_maker() as session:
            session.add(
                AILog(
                    provider="OpenAI",
                    model="gpt-4o",
                    status="success",
                    created_at=old_dt,
                    raw_response="old",
                    request_payload='{"messages":[]}',
                )
            )
            session.add(
                AILog(
                    provider="OpenAI",
                    model="gpt-4o",
                    status="success",
                    created_at=mid_dt,
                    raw_response="mid",
                    request_payload='{"messages":[]}',
                )
            )
            await session.commit()

            dry = await background_worker.cleanup_old_ai_logs(session, retention_days=30, payload_retention_days=7, dry_run=True)
            self.assertEqual(dry["deleted_rows"], 1)
            self.assertEqual(dry["trimmed_payload_rows"], 1)

            real = await background_worker.cleanup_old_ai_logs(session, retention_days=30, payload_retention_days=7, dry_run=False)
            self.assertEqual(real["deleted_rows"], 1)
            self.assertEqual(real["trimmed_payload_rows"], 1)

            remaining_mid = await session.scalar(select(AILog).where(AILog.created_at == mid_dt))
            self.assertIsNotNone(remaining_mid)
            self.assertIsNone(remaining_mid.raw_response)
            self.assertIsNone(remaining_mid.request_payload)
            self.assertEqual(remaining_mid.provider, "OpenAI")

    # ------------------------------------------------------------------
    # AI-042: Error classification, cooldown only on delivery & recovery alert
    # ------------------------------------------------------------------
    async def test_ai042_error_classification_cooldown_and_recovery_alert(self):
        e402 = RuntimeError("payment needed")
        e402.status_code = 402
        self.assertEqual(error_reporting.classify_external_error(e402)[0], "insufficient_balance_quota")

        e429_quota = RuntimeError("Error 429: insufficient_quota exceeded")
        e429_quota.status_code = 429
        self.assertEqual(error_reporting.classify_external_error(e429_quota)[0], "insufficient_balance_quota")
        self.assertEqual(error_reporting.canonical_classification("insufficient_balance"), "insufficient_balance_quota")

        self.assertEqual(error_reporting.classify_external_error(asyncio.TimeoutError())[0], "timeout")

        # Cooldown NOT consumed when admin dispatch fails, then consumed on success + recovery alert sent once
        error_reporting.reset_alert_cooldowns_for_tests()
        fail_bot = AsyncMock()
        fail_bot.send_message = AsyncMock(side_effect=RuntimeError("tg down"))
        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            await error_reporting.send_terminal_ai_failure_alert(
                bot=fail_bot,
                primary_provider="OpenAI",
                primary_model="gpt-4o",
                classification="timeout",
                error_message="timeout",
            )
            ok_bot = AsyncMock()
            await error_reporting.send_terminal_ai_failure_alert(
                bot=ok_bot,
                primary_provider="OpenAI",
                primary_model="gpt-4o",
                classification="timeout",
                error_message="timeout",
            )
            self.assertEqual(ok_bot.send_message.await_count, 1, "Alert must deliver once Telegram recovers")

            # Recovery alert fires strictly once
            await error_reporting.send_ai_service_recovered_alert(
                bot=ok_bot, provider="OpenAI", model="gpt-4o", request_type="chat"
            )
            await error_reporting.send_ai_service_recovered_alert(
                bot=ok_bot, provider="OpenAI", model="gpt-4o", request_type="chat"
            )
            self.assertEqual(ok_bot.send_message.await_count, 2)
            self.assertIn("восстановил работу", ok_bot.send_message.await_args_list[-1].args[1].lower())

    # ------------------------------------------------------------------
    # AI-044 / AI-045 / AI-046 / AI-047 / AI-048
    # ------------------------------------------------------------------
    async def test_ai044_send_safe_response_forbidden_and_retry_after(self):
        bot = AsyncMock()
        bot.send_message = AsyncMock(
            side_effect=TelegramForbiddenError(method=SendMessage(chat_id=1, text="x"), message="blocked")
        )
        await handlers.send_safe_response(1, "Ответ", bot)
        self.assertFalse(handlers._last_send_delivered.get())

        bot_retry = AsyncMock()
        bot_retry.send_message = AsyncMock(
            side_effect=[
                TelegramRetryAfter(method=SendMessage(chat_id=1, text="x"), message="flood", retry_after=0),
                SimpleNamespace(message_id=42),
            ]
        )
        with patch("handlers.asyncio.sleep", new=AsyncMock()):
            sent = await handlers.send_safe_response(1, "Ответ", bot_retry)
        self.assertTrue(handlers._last_send_delivered.get())
        self.assertEqual(sent.message_id, 42)

    async def test_ai045_ai046_context_ceilings_and_summary_claim_guard(self):
        uid = 9200109
        await self._create_user(uid)
        async with async_session_maker() as session:
            for idx in range(6):
                session.add(DBMessage(user_id=uid, dialogue_id=1, topic_slug="stress", role="user", content=f"U{idx} " + ("x" * 600)))
                session.add(DBMessage(user_id=uid, dialogue_id=1, topic_slug="stress", role="assistant", content=f"A{idx} " + ("y" * 600)))
            await session.commit()

            bounded = await ai_dialogue_service.get_turn_aware_history(
                session, uid, "stress", 1, limit_first=3, limit_recent=3, max_context_chars=2500
            )
            total_chars = sum(len(m.content) for m in bounded)
            self.assertLessEqual(total_chars, 2600)
            self.assertTrue(any("U5" in m.content for m in bounded), "Most recent turn must be preserved")

        # SQL filter on non-empty summary_text BEFORE LIMIT 7
        today = msk_now().date()
        async with async_session_maker() as session:
            curr = JournalEntry(user_id=uid, reflection_date=today, status="completed", questions_snapshot_json="[]")
            session.add(curr)
            await session.flush()
            # 7 recent entries WITHOUT summaries + 1 older entry WITH a real summary
            for d in range(1, 8):
                session.add(JournalEntry(user_id=uid, reflection_date=today - timedelta(days=d), status="completed", summary_text="", questions_snapshot_json="[]"))
            session.add(JournalEntry(user_id=uid, reflection_date=today - timedelta(days=9), status="completed", summary_text="Старый полезный итог", questions_snapshot_json="[]"))
            await session.commit()

            prompt, _ = await journal_service.build_journal_daily_summary_context(session, curr.id, uid)
            self.assertIn("Старый полезный итог", prompt)

        # AI-046: Completed SummaryClaim with past lease_until must NOT be overwritten
        async with async_session_maker() as session:
            expired_completed = SummaryClaim(
                user_id=uid,
                topic_slug="stress",
                dialogue_id=1,
                version=1,
                status="completed",
                owner_token="orig-tok",
                claimed_at=msk_now() - timedelta(hours=2),
                lease_until=msk_now() - timedelta(hours=1),
            )
            session.add(expired_completed)
            await session.commit()

            ok, _, _ = await ai_dialogue_service.claim_summary_generation(session, uid, "stress", 1, version=1)
            self.assertFalse(ok)

        # AI-046: generate_session_summary with whitespace-only messages does not raise UnboundLocalError
        uid_ws = 9200110
        await self._create_user(uid_ws)
        async with async_session_maker() as session:
            session.add(DBMessage(user_id=uid_ws, dialogue_id=1, topic_slug="stress", role="user", content="   "))
            await session.commit()
        res_ws = await ai_dialogue_service.generate_session_summary(uid_ws, "stress", 1)
        self.assertIsNone(res_ws)

    async def test_ai047_ai048_refund_failure_nan_price_balance_placeholder_and_fsm_reset(self):
        uid = 9200111
        await self._create_user(uid, balance=3.0)

        # 1. Refund DB failure returns False, calls REAL notify_admins_about_error,
        # never leaks private error detail, and formats client notice honestly based on alert delivery
        refund_ok_bot = AsyncMock()
        with patch("handlers.async_session_maker", side_effect=RuntimeError("db down: PRIVATE_REFUND_LEAK_3311")), \
             patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            ok = await handlers._refund_user_tokens_atomic(uid, 2.0, bot=refund_ok_bot)
        self.assertFalse(ok)
        self.assertEqual(refund_ok_bot.send_message.await_count, 1)
        refund_alert_html = refund_ok_bot.send_message.await_args.args[1]
        self.assertIn("Сбой автоматического возврата токенов", refund_alert_html)
        self.assertNotIn("PRIVATE_REFUND_LEAK_3311", refund_alert_html)
        self.assertIn("администратор уже уведомлён", handlers._format_refund_notice(2.0, False))

        # When Telegram admin alert delivery fails, client MUST NOT be told "администратор уже уведомлён"
        error_reporting.reset_alert_cooldowns_for_tests()
        refund_fail_bot = AsyncMock()
        refund_fail_bot.send_message = AsyncMock(side_effect=RuntimeError("Telegram 502"))
        with patch("handlers.async_session_maker", side_effect=RuntimeError("db down 2")), \
             patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            ok_fail = await handlers._refund_user_tokens_atomic(uid, 2.0, bot=refund_fail_bot)
        self.assertFalse(ok_fail)
        notice_undelivered = handlers._format_refund_notice(2.0, False)
        self.assertNotIn("администратор уже уведомлён", notice_undelivered)
        self.assertIn("поддержку", notice_undelivered.lower())

        # 2. save_token_price rejects NaN / inf / <= 0
        state = FSMContext(storage=MemoryStorage(), key=StorageKey(bot_id=1, chat_id=1, user_id=1))
        for bad_val in ("NaN", "inf", "-5", "0"):
            m = SimpleNamespace(text=bad_val, answer=AsyncMock())
            await handlers.save_token_price(m, state)
            self.assertIn("положительное конечное число", m.answer.call_args[0][0].lower())

        # 3. process_payment_monitor populates {balance} placeholder
        from database import Content
        orig_low_bal_text = None
        async with async_session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            p_cfg.mode = "token"
            p_cfg.low_balance_threshold = 5.0
            low_content = await session.get(Content, "notif_low_balance")
            if low_content is None:
                session.add(
                    Content(
                        key="notif_low_balance",
                        text_content="⚠️ Осталось {balance} токенов (порог {threshold}).",
                    )
                )
            else:
                orig_low_bal_text = low_content.text_content
                low_content.text_content = "⚠️ Осталось {balance} токенов (порог {threshold})."
            await session.commit()

        try:
            bot_pm = AsyncMock()
            await background_worker.process_payment_monitor(bot_pm)
            pm_texts = [c.args[1] for c in bot_pm.send_message.await_args_list if c.args and c.args[0] == uid]
            self.assertEqual(len(pm_texts), 1)
            self.assertNotIn("{balance}", pm_texts[0])
            self.assertIn("3", pm_texts[0])
            self.assertIn("5.0", pm_texts[0])
        finally:
            async with async_session_maker() as session:
                low_content = await session.get(Content, "notif_low_balance")
                if low_content is not None and orig_low_bal_text is not None:
                    low_content.text_content = orig_low_bal_text
                    await session.commit()

        # 4. ureset_dialog clears persisted FSMStateRecord and live storage
        fsm_storage = SQLAlchemyFSMStorage()
        target_key = StorageKey(bot_id=99, chat_id=uid, user_id=uid)
        await fsm_storage.set_state(target_key, "UserStates:chatting")
        await fsm_storage.set_data(target_key, {"dialogue_id": 5})

        admin_state = FSMContext(storage=fsm_storage, key=StorageKey(bot_id=99, chat_id=999999999, user_id=999999999))
        reset_cb = SimpleNamespace(
            data=f"ureset_dialog_{uid}",
            from_user=SimpleNamespace(id=999999999),
            bot=SimpleNamespace(id=99),
            answer=AsyncMock(),
            model_copy=lambda update: SimpleNamespace(**update),
        )
        with patch("handlers._ensure_user_reset_confirmed", new=AsyncMock(return_value=True)), \
             patch("handlers.admin_user_resets", new=AsyncMock()):
            await handlers.ureset_dialog(reset_cb, state=admin_state)
        self.assertIsNone(await fsm_storage.get_state(target_key))
        self.assertEqual(await fsm_storage.get_data(target_key), {})

        # 5. resolve_content_media_id coerces cleanly
        self.assertEqual(resolve_content_media_id("42"), 42)
        self.assertEqual(resolve_content_media_id(42), 42)
        self.assertIsNone(resolve_content_media_id("not-an-int"))
        self.assertIsNone(resolve_content_media_id(None))

        # 6. WeakValueDictionary lock GC check
        lock_ref = ai_dialogue_service.get_user_chat_lock(99887766)
        del lock_ref
        gc.collect()
        loop_locks = ai_dialogue_service._USER_CHAT_LOCKS.get(asyncio.get_running_loop())
        self.assertNotIn(99887766, loop_locks)

    # ------------------------------------------------------------------
    # Review Item 1: Real notify_admins_about_error signatures (main,
    # worker_supervisor, handlers), privacy-safe tracebacks/alerts,
    # and cooldown recorded ONLY after confirmed delivery
    # ------------------------------------------------------------------
    async def test_review_1_alert_signatures_privacy_and_cooldown_after_delivery(self):
        # 1. Real main.handle_dispatcher_error delivers Telegram alert via real notify_admins_about_error
        #    and never leaks private user content or API secrets via logs or alert body
        uid = 9200201
        private_payload = "PRIVATE_DIARY_CONFESSION_7744 sk-live-DispatcherSecret99887766"
        try:
            raise ValueError(f"Handler failure with user content: {private_payload}")
        except ValueError as caught:
            captured_exc = caught

        real_update = TgUpdate(
            update_id=99001,
            message=TgMessage(
                message_id=101,
                date=msk_now(),
                chat=TgChat(id=uid, type="private"),
                from_user=TgUser(id=uid, is_bot=False, first_name="TestClient"),
                text="private message",
            ),
        )
        err_event = ErrorEvent(update=real_update, exception=captured_exc)
        disp_bot = AsyncMock()
        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})), \
             self.assertLogs("bot", level="ERROR") as captured_logs:
            handled = await main_module.handle_dispatcher_error(err_event, disp_bot)
        self.assertTrue(handled)
        self.assertEqual(disp_bot.send_message.await_count, 1)
        sent_text = disp_bot.send_message.await_args.args[1]
        self.assertIn("Сбой при обработке сообщения", sent_text)
        self.assertNotIn("Неперехваченное исключение диспетчера", sent_text)
        self.assertNotIn("application_internal", sent_text)
        self.assertNotIn("Traceback", sent_text)
        self.assertNotIn('"error_type"', sent_text)
        self.assertIn(str(uid), sent_text)
        self.assertNotIn("PRIVATE_DIARY_CONFESSION_7744", sent_text)
        self.assertNotIn("sk-live-DispatcherSecret", sent_text)
        joined_logs = "\n".join(captured_logs.output)
        self.assertIn("error_type=ValueError", joined_logs)
        self.assertNotIn("PRIVATE_DIARY_CONFESSION_7744", joined_logs)
        self.assertNotIn("sk-live-DispatcherSecret", joined_logs)

        # 2. notify_admins_about_error with exception + include_traceback=True still redacts private str(exc)
        tb_bot = AsyncMock()
        tb_cd = error_reporting.KeyedAlertCooldown(timedelta(minutes=5))
        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            sent_tb = await error_reporting.notify_admins_about_error(
                bot=tb_bot,
                title="Internal traceback privacy test",
                stage="unit_test",
                exception=captured_exc,
                include_traceback=True,
                cooldown=tb_cd,
                cooldown_key="privacy_tb_test",
            )
        self.assertTrue(sent_tb)
        tb_html = tb_bot.send_message.await_args.args[1]
        self.assertNotIn("detail_redacted=true", tb_html)
        self.assertNotIn("Traceback", tb_html)
        self.assertNotIn("PRIVATE_DIARY_CONFESSION_7744", tb_html)
        self.assertNotIn("sk-live-DispatcherSecret", tb_html)

        # 3. Cooldown MUST NOT be consumed when delivery fails; MUST throttle after confirmed delivery
        cd = error_reporting.KeyedAlertCooldown(timedelta(minutes=10))
        failing_bot = AsyncMock()
        failing_bot.send_message = AsyncMock(side_effect=RuntimeError("Telegram unreachable"))
        ok_bot = AsyncMock()
        with patch("database.get_all_admin_ids", new=AsyncMock(return_value={999999999})):
            res_fail = await error_reporting.notify_admins_about_error(
                bot=failing_bot,
                title="Cooldown delivery test",
                stage="test_cd",
                details="Transient failure",
                cooldown=cd,
                cooldown_key="cd_after_delivery_key",
            )
            self.assertFalse(res_fail)
            self.assertTrue(cd.can_send("cd_after_delivery_key"), "Failed delivery must NOT consume cooldown")

            res_ok = await error_reporting.notify_admins_about_error(
                bot=ok_bot,
                title="Cooldown delivery test",
                stage="test_cd",
                details="Retry succeeds",
                cooldown=cd,
                cooldown_key="cd_after_delivery_key",
            )
            self.assertTrue(res_ok)
            self.assertEqual(ok_bot.send_message.await_count, 1)

            res_throttled = await error_reporting.notify_admins_about_error(
                bot=ok_bot,
                title="Cooldown delivery test",
                stage="test_cd",
                details="Duplicate within cooldown",
                cooldown=cd,
                cooldown_key="cd_after_delivery_key",
            )
            self.assertFalse(res_throttled)
            self.assertEqual(ok_bot.send_message.await_count, 1)

        # 4. autospec signature lock on all 3 production callers (prevents kwarg drift like source=/chat_id=)
        with patch(
            "error_reporting.notify_admins_about_error",
            autospec=True,
            return_value=True,
        ) as spec_alert:
            await main_module.handle_dispatcher_error(err_event, AsyncMock())
            self.assertEqual(spec_alert.await_count, 1)

        with patch(
            "handlers.notify_admins_about_error",
            autospec=error_reporting.notify_admins_about_error,
            return_value=False,
        ) as spec_h_alert, patch("handlers.async_session_maker", side_effect=RuntimeError("boom")):
            ok_spec = await handlers._refund_user_tokens_atomic(uid, 1.0, bot=AsyncMock())
            self.assertFalse(ok_spec)
            self.assertEqual(spec_h_alert.await_count, 1)

    # ------------------------------------------------------------------
    # Review Item 2: DB-level atomic logical_key deduplication across
    # independent sessions, stale crash recovery, and post-completion regen
    # ------------------------------------------------------------------
    async def test_review_2_journal_logical_key_dedup_stale_recovery_and_regen(self):
        uid = 9200202
        await self._create_user(uid, balance=20.0)
        today = msk_now().date()
        async with async_session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            p_cfg.mode = "token"
            p_cfg.cost_per_message = 3.0
            top = await session.scalar(select(Topic).where(Topic.slug == "journal"))
            if top:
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

        # 1. 4 concurrent sessions with DIFFERENT operation_key/token8 on same entry_id
        barrier_sum = asyncio.Barrier(4)

        async def _race_summary(idx: int):
            op_key = f"daily_summary:{entry_id}" if idx == 0 else f"summary_retry:{entry_id}:tok_{idx:04d}"
            op_type = "daily_summary" if idx == 0 else "summary_retry"
            await barrier_sum.wait()
            async with async_session_maker() as s:
                return await journal_service.initiate_journal_ai_operation(
                    s, op_key, uid, op_type, entry_id=entry_id
                )

        sum_results = await asyncio.gather(*(_race_summary(i) for i in range(4)))
        sum_winners = [(op, w) for op, w in sum_results if w]
        sum_losers = [(op, w) for op, w in sum_results if not w]
        self.assertEqual(len(sum_winners), 1)
        self.assertEqual(len(sum_losers), 3)
        winner_sum_op = sum_winners[0][0]
        self.assertEqual(winner_sum_op.logical_key, f"summary:{uid}:{entry_id}")
        for loser_op, _ in sum_losers:
            self.assertEqual(loser_op.id, winner_sum_op.id)
        async with async_session_maker() as session:
            self.assertEqual((await session.get(User, uid)).balance, 17.0)

        # 2. 4 concurrent sessions on dynamics_7 with DIFFERENT token8s
        barrier_dyn = asyncio.Barrier(4)
        today_iso = today.isoformat()

        async def _race_dynamics(idx: int):
            op_key = f"dynamics_7:{uid}:{today_iso}:d_{idx:04d}"
            await barrier_dyn.wait()
            async with async_session_maker() as s:
                return await journal_service.initiate_journal_ai_operation(
                    s, op_key, uid, "dynamics_7", entry_id=None
                )

        dyn_results = await asyncio.gather(*(_race_dynamics(i) for i in range(4)))
        dyn_winners = [(op, w) for op, w in dyn_results if w]
        self.assertEqual(len(dyn_winners), 1)
        winner_dyn_op = dyn_winners[0][0]
        self.assertEqual(winner_dyn_op.logical_key, f"dynamics:{uid}:dynamics_7")
        async with async_session_maker() as session:
            self.assertEqual((await session.get(User, uid)).balance, 14.0)

        # 3. Crash / restart recovery: expire lease_until on running op -> fresh operation_key recovers & wins
        async with async_session_maker() as session:
            db_op = await session.get(JournalAiOperation, winner_dyn_op.id)
            db_op.lease_until = msk_now() - timedelta(minutes=5)
            await session.commit()

        async with async_session_maker() as session:
            recovered_op, won_after_crash = await journal_service.initiate_journal_ai_operation(
                session, f"dynamics_7:{uid}:{today_iso}:after_crash", uid, "dynamics_7", entry_id=None
            )
        self.assertTrue(won_after_crash)
        self.assertNotEqual(recovered_op.id, winner_dyn_op.id)
        async with async_session_maker() as session:
            old_op = await session.get(JournalAiOperation, winner_dyn_op.id)
            self.assertEqual(old_op.status, "failed")
            self.assertIsNotNone(old_op.refunded_at)
            # Net balance: 14.0 + 3.0 refund - 3.0 new debit = 14.0
            self.assertEqual((await session.get(User, uid)).balance, 14.0)

        # 4. Intentional re-generation after completion MUST succeed
        async with async_session_maker() as session:
            ok_fin = await journal_service.finalize_journal_ai_operation_success(
                session, recovered_op.id, recovered_op.owner_token, "Готовый анализ динамики"
            )
        self.assertTrue(ok_fin)
        async with async_session_maker() as session:
            regen_op, won_regen = await journal_service.initiate_journal_ai_operation(
                session, f"dynamics_7:{uid}:{today_iso}:regen_ok", uid, "dynamics_7", entry_id=None
            )
        self.assertTrue(won_regen)
        self.assertNotEqual(regen_op.id, recovered_op.id)
        async with async_session_maker() as session:
            self.assertEqual((await session.get(User, uid)).balance, 11.0)

    # ------------------------------------------------------------------
    # Review Item 3: finish_reason=length rejection, KIE finish_reason=error,
    # structured validation (journal_summary & funnel_demo), crisis <DATA>
    # preservation before failure, bounded fallback, token refund, & empty ASR
    # ------------------------------------------------------------------
    async def test_review_3_truncated_length_kie_error_crisis_and_empty_transcription(self):
        # Part A: _generate_chat_response rejects finish_reason="length" (OpenAI) & KIE error/length
        fake_oai_truncated = SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(content='{"partial": "cut off'),
                    finish_reason="length",
                )
            ],
            model_dump=lambda: {"choices": [{"finish_reason": "length"}]},
        )
        fake_oai_client = SimpleNamespace(
            chat=SimpleNamespace(
                completions=SimpleNamespace(create=AsyncMock(return_value=fake_oai_truncated))
            )
        )
        with self.assertRaises(ai_integration.TruncatedAIResponseError) as trunc_cm:
            await ai_integration._generate_chat_response(
                AIConfig(provider="OpenAI", temperature=0.7, max_tokens=2048),
                fake_oai_client,
                "gpt-4o",
                [{"role": "user", "content": "test"}],
            )
        self.assertEqual(trunc_cm.exception.finish_reason, "length")
        self.assertIn("cut off", trunc_cm.exception.raw_text)

        with patch(
            "ai_integration.kie_chat_structured",
            new=AsyncMock(return_value={"text": "partial", "finish_reason": "error", "raw_payload": {}}),
        ):
            with self.assertRaises(ai_integration.InvalidAIResponseError):
                await ai_integration._generate_chat_response(
                    AIConfig(provider="KIE", kie_api_key="k", kie_base_url="https://api.kie.ai"),
                    None,
                    "gemini-3-flash",
                    [{"role": "user", "content": "test"}],
                )

        with patch(
            "ai_integration.kie_chat_structured",
            new=AsyncMock(return_value={"text": "cut", "finish_reason": "length", "raw_payload": {}}),
        ):
            with self.assertRaises(ai_integration.TruncatedAIResponseError):
                await ai_integration._generate_chat_response(
                    AIConfig(provider="KIE", kie_api_key="k", kie_base_url="https://api.kie.ai"),
                    None,
                    "gemini-3-flash",
                    [{"role": "user", "content": "test"}],
                )

        # Part B: Structured journal_summary with finish_reason="length" + embedded crisis <DATA>
        # -> crisis_detected_at preserved, truncated summary NOT saved, tokens refunded, AILog records finish_reason="length"
        uid_j = 9200203
        await self._create_user(uid_j, balance=10.0)
        today = msk_now().date()
        async with async_session_maker() as session:
            p_cfg = await session.get(PaymentConfig, 1)
            p_cfg.mode = "token"
            p_cfg.cost_per_message = 2.0
            a_cfg = await session.get(AIConfig, 1)
            a_cfg.provider = "OpenAI"
            a_cfg.allow_fallback = False
            top = await session.scalar(select(Topic).where(Topic.slug == "journal"))
            if top:
                top.is_paid = True
            entry = JournalEntry(
                user_id=uid_j,
                reflection_date=today,
                status="completed",
                questions_snapshot_json="[]",
            )
            session.add(entry)
            await session.flush()
            session.add(
                JournalAnswer(
                    entry_id=entry.id,
                    position=1,
                    question_text_snapshot="Как прошёл день?",
                    answer_text="Мне тяжело сегодня",
                )
            )
            await session.commit()
            entry_id = entry.id

        trunc_with_crisis = SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(
                        content=(
                            '[[SUMMARY]] Обрыв текста <DATA>{"events": ["crisis_detected"]}</DATA>\n'
                            '[[METADATA_JSON]] {"dominant_emotions": ["трево'
                        )
                    ),
                    finish_reason="length",
                )
            ],
            model_dump=lambda: {"choices": [{"finish_reason": "length"}]},
        )
        mock_chat_client = SimpleNamespace(
            chat=SimpleNamespace(completions=SimpleNamespace(create=AsyncMock(return_value=trunc_with_crisis))),
            close=AsyncMock(),
        )
        async with async_session_maker() as session:
            await session.execute(delete(AILog).where(AILog.user_id == uid_j))
            await session.commit()

        with patch(
            "ai_integration._prepare_clients",
            new=AsyncMock(return_value=(AIConfig(id=1, provider="OpenAI", openai_api_key="sk-1", openai_model="gpt-4o", allow_fallback=False), None, mock_chat_client, "gpt-4o", None)),
        ):
            res_j = await ai_integration.generate_journal_daily_summary(
                entry_id=entry_id,
                user_id=uid_j,
                bot=AsyncMock(),
                chat_id=uid_j,
                operation_key=f"summary_retry:{entry_id}:trunc01",
            )
        self.assertEqual(res_j, ai_integration.JournalAiResult.FAILED)
        async with async_session_maker() as session:
            u_j = await session.get(User, uid_j)
            e_j = await session.get(JournalEntry, entry_id)
            op_j = await session.scalar(
                select(JournalAiOperation).where(JournalAiOperation.operation_key == f"summary_retry:{entry_id}:trunc01")
            )
            log_j = await session.scalar(
                select(AILog).where(AILog.user_id == uid_j, AILog.request_type == "journal_summary")
            )
            self.assertIsNotNone(u_j.crisis_detected_at, "Crisis <DATA> must be persisted even when response is truncated!")
            self.assertIsNone(e_j.summary_text, "Truncated summary must NOT be saved as completed!")
            self.assertEqual(op_j.status, "failed")
            self.assertIsNotNone(op_j.refunded_at)
            self.assertEqual(u_j.balance, 10.0, "Tokens must be atomically refunded after truncated AI response!")
            self.assertIsNotNone(log_j)
            self.assertEqual(log_j.status, "error")
            self.assertEqual(log_j.finish_reason, "length")

        # Part B2: Bounded fallback succeeds when primary returns malformed [[METADATA_JSON]]
        bad_meta_resp = SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(content='[[SUMMARY]] Ок [[METADATA_JSON]] {"broken": '),
                    finish_reason="stop",
                )
            ],
            model_dump=lambda: {"choices": [{"finish_reason": "stop"}]},
        )
        good_fb_resp = SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(
                        content='[[SUMMARY]] Полный валидный итог дня\n[[METADATA_JSON]] {"dominant_emotions": ["спокойствие"]}'
                    ),
                    finish_reason="stop",
                )
            ],
            model_dump=lambda: {"choices": [{"finish_reason": "stop"}]},
        )
        primary_cl = SimpleNamespace(
            chat=SimpleNamespace(completions=SimpleNamespace(create=AsyncMock(return_value=bad_meta_resp))),
            close=AsyncMock(),
        )
        fb_cl = SimpleNamespace(
            chat=SimpleNamespace(completions=SimpleNamespace(create=AsyncMock(return_value=good_fb_resp))),
            close=AsyncMock(),
        )
        cfg_with_fb = AIConfig(
            id=1,
            provider="OpenAI",
            openai_api_key="sk-1",
            openai_model="gpt-4o",
            allow_fallback=True,
            fallback_provider="DeepSeek",
            fallback_model="deepseek-chat",
            deepseek_api_key="sk-ds",
            deepseek_model="deepseek-chat",
        )
        with patch("ai_integration._prepare_clients", new=AsyncMock(return_value=(cfg_with_fb, None, primary_cl, "gpt-4o", None))), \
             patch("ai_integration._prepare_fallback_client", return_value=("DeepSeek", "deepseek-chat", fb_cl)):
            res_fb = await ai_integration.generate_journal_daily_summary(
                entry_id=entry_id,
                user_id=uid_j,
                bot=AsyncMock(),
                chat_id=uid_j,
                operation_key=f"summary_retry:{entry_id}:fbok01",
            )
        self.assertEqual(res_fb, ai_integration.JournalAiResult.SUCCEEDED)
        self.assertEqual(primary_cl.chat.completions.create.await_count, 1)
        self.assertEqual(fb_cl.chat.completions.create.await_count, 1)
        async with async_session_maker() as session:
            e_j2 = await session.get(JournalEntry, entry_id)
            self.assertEqual(e_j2.summary_text, "Полный валидный итог дня")
            self.assertEqual(json.loads(e_j2.metadata_json)["dominant_emotions"], ["спокойствие"])
            self.assertEqual((await session.get(User, uid_j)).balance, 8.0)

        # Part C: Structured funnel_demo truncated JSON with "mode": "crisis" -> crisis persisted,
        # orphan DBMessage deleted, FunnelState does NOT advance to post_analysis
        uid_f = 9200204
        await self._create_user(uid_f, balance=5.0)
        async with async_session_maker() as session:
            session.add(FunnelState(user_id=uid_f, stage="waiting_reflection", is_active=True))
            await session.commit()

        funnel_bot = AsyncMock()
        funnel_bot.send_message = AsyncMock(return_value=SimpleNamespace(delete=AsyncMock()))
        funnel_trunc = SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(content='{"mode": "crisis", "reply": "Обрыв ответа'),
                    finish_reason="length",
                )
            ],
            model_dump=lambda: {"choices": [{"finish_reason": "length"}]},
        )
        funnel_cl = SimpleNamespace(
            chat=SimpleNamespace(completions=SimpleNamespace(create=AsyncMock(return_value=funnel_trunc))),
            close=AsyncMock(),
        )
        with patch(
            "ai_integration._prepare_clients",
            new=AsyncMock(return_value=(AIConfig(id=1, provider="OpenAI", openai_api_key="sk-1", openai_model="gpt-4o", allow_fallback=False), None, funnel_cl, "gpt-4o", None)),
        ):
            await funnel.deliver_analysis_core(
                bot=funnel_bot,
                user_id=uid_f,
                chat_id=uid_f,
                reflection_text="После практики чувствую пустоту",
            )
        async with async_session_maker() as session:
            u_f = await session.get(User, uid_f)
            fs_f = await session.scalar(select(FunnelState).where(FunnelState.user_id == uid_f))
            msgs_f = (await session.scalars(select(DBMessage).where(DBMessage.user_id == uid_f, DBMessage.topic_slug == "funnel_demo"))).all()
            self.assertIsNotNone(u_f.crisis_detected_at, "Funnel crisis mode must persist crisis_detected_at on truncated JSON!")
            self.assertEqual(fs_f.stage, "waiting_reflection", "Truncated funnel JSON must NOT advance stage to post_analysis!")
            self.assertEqual(len(msgs_f), 0, "Orphan funnel user message must be deleted on truncated AI failure!")

        # Part D: Empty audio transcription -> KIE empty falls back to Whisper; both empty -> EmptyAIResponseError
        # + atomic token refund & zero persisted [Аудио] DBMessage in handlers.process_chat_audio
        uid_a = 9200205
        await self._create_user(uid_a, balance=10.0, topic_slug="stress")
        async with async_session_maker() as session:
            top_stress = await session.scalar(select(Topic).where(Topic.slug == "stress"))
            if top_stress is None:
                session.add(Topic(slug="stress", name="Стресс", system_prompt="sys", is_paid=True))
            else:
                top_stress.is_paid = True
            a_cfg = await session.get(AIConfig, 1)
            a_cfg.transcription_provider = "KIE"
            a_cfg.kie_api_key = "sk-kie-asr"
            a_cfg.openai_api_key = "sk-oai-asr"
            a_cfg.max_voice_duration_sec = 180
            p_cfg = await session.get(PaymentConfig, 1)
            p_cfg.mode = "token"
            p_cfg.cost_per_message = 2.0
            await session.commit()

        # D1: KIE returns whitespace -> falls back to Whisper and succeeds
        whisper_ok_client = SimpleNamespace(
            audio=SimpleNamespace(
                transcriptions=SimpleNamespace(create=AsyncMock(return_value=SimpleNamespace(text="Голосовой текст")))
            ),
            close=AsyncMock(),
        )
        with patch("ai_integration.kie_transcribe", new=AsyncMock(return_value="   ")), \
             patch("ai_integration.AsyncOpenAI", return_value=whisper_ok_client):
            transcript_ok = await ai_integration.transcribe_audio(b"oggbytes", "voice.ogg")
        self.assertEqual(transcript_ok, "Голосовой текст")

        # D2: Both KIE & Whisper return empty -> process_chat_audio refunds tokens & writes no [Аудио] message
        whisper_empty_client = SimpleNamespace(
            audio=SimpleNamespace(
                transcriptions=SimpleNamespace(create=AsyncMock(return_value=SimpleNamespace(text="   ")))
            ),
            close=AsyncMock(),
        )
        audio_bot = AsyncMock()
        audio_bot.get_file = AsyncMock(return_value=SimpleNamespace(file_path="voice/empty.ogg"))
        audio_bot.download_file = AsyncMock(return_value=io.BytesIO(b"oggbytes"))
        waiting_mock = SimpleNamespace(delete=AsyncMock())
        voice_msg = SimpleNamespace(
            from_user=SimpleNamespace(id=uid_a, first_name="AudioUser"),
            chat=SimpleNamespace(id=uid_a),
            voice=SimpleNamespace(file_id="fid_empty", duration=10, file_name="voice.ogg"),
            audio=None,
            caption=None,
            message_id=777,
            answer=AsyncMock(return_value=waiting_mock),
        )
        with patch("ai_integration.kie_transcribe", new=AsyncMock(return_value="")), \
             patch("ai_integration.AsyncOpenAI", return_value=whisper_empty_client):
            await handlers.process_chat_audio(voice_msg, audio_bot, state=None)
        async with async_session_maker() as session:
            u_a = await session.get(User, uid_a)
            audio_msgs = (await session.scalars(select(DBMessage).where(DBMessage.user_id == uid_a))).all()
            self.assertEqual(u_a.balance, 10.0, "Empty transcription must atomically refund debited tokens!")
            self.assertEqual(len(audio_msgs), 0, "Empty transcription must NOT persist [Аудио] message!")
        final_user_reply = voice_msg.answer.await_args_list[-1].args[0]
        self.assertIn("Не удалось распознать аудио", final_user_reply)
        self.assertIn("возвращены", final_user_reply.lower())
