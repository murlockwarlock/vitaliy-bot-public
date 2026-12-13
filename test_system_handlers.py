from __future__ import annotations

import html
import io
import logging
import re
from datetime import datetime
from typing import Any, Optional

from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import BufferedInputFile, CallbackQuery, Message
from sqlalchemy import delete, func, select, update

import keyboards as kb
from admin_roles import AdminPermission, role_has_permission, user_has_permission
from config import OWNER_IDS
from ai_dialogue_service import (
    acquire_pre_test_claim,
    build_ai_user_profile_context,
    complete_pre_test_claim,
    get_user_chat_lock,
    renew_pre_test_claim_lease,
)
from ai_integration import ai_typing_action, get_ai_response_for_topic, get_standalone_ai_response
from database import (
    Message as DBMessage,
    PreTestClaim,
    TestAttempt,
    TestConfig,
    TestQuestion,
    TestSession,
    TestSet,
    User,
    ContentMedia,
    async_session_maker,
    resolve_content_media_id,
)
from file_parser import parse_formulas_file, parse_questions_file
from time_utils import msk_now
from universal_tests import (
    build_prompt_payload,
    build_test_attempt_snapshot,
    build_question_text,
    build_result_handoff_prompt,
    calculate_formulas,
    get_answer_options,
    json_dumps,
    json_loads,
    make_option_answer_record,
    make_text_answer_record,
    parse_answers,
    question_buttons_are_horizontal,
    serialize_answers,
    expected_test_set_question_count,
    is_esoteric_question,
    is_test_set_ready,
    load_test_attempt_snapshot,
    snapshot_questions,
    snapshot_test_set,
    validate_test_definition,
)


router = Router(name="universal_tests")
logger = logging.getLogger(__name__)
TEST_START_DIRECTIVE_RE = re.compile(
    r"\[(?:START_TEST|RUN_TEST|ЗАПУСТИТЬ_ТЕСТ)\]",
    re.IGNORECASE,
)


async def _send_topic_welcome(bot, user_id: int, cfg, reply_markup=None):
    welcome_prompt = (cfg.welcome_text if cfg and cfg.welcome_text else None) or (
        "Добро пожаловать в сессию. Напиши, что хочешь обсудить."
    )
    media_row = None
    welcome_mid = resolve_content_media_id(cfg.welcome_media_id if cfg else None)
    if welcome_mid is not None:
        async with async_session_maker() as session:
            media_row = await session.get(ContentMedia, welcome_mid)
    media_senders = {
        "photo": bot.send_photo,
        "video": bot.send_video,
        "animation": bot.send_animation,
        "document": bot.send_document,
    }
    if media_row and media_row.file_type in media_senders:
        sender = media_senders[media_row.file_type]
        if len(welcome_prompt) <= 1024:
            try:
                return await sender(
                    user_id,
                    media_row.file_id,
                    caption=welcome_prompt,
                    parse_mode="HTML",
                    reply_markup=reply_markup,
                )
            except TelegramBadRequest:
                pass
        try:
            await sender(user_id, media_row.file_id)
        except Exception as exc:
            logger.warning("Failed to send welcome media user_id=%s err=%s", user_id, type(exc).__name__)
        return await _send_long(
            bot,
            user_id,
            welcome_prompt,
            parse_mode="HTML",
            include_finish_markup=True,
            reply_markup_override=reply_markup,
        )
    if len(welcome_prompt) > 4000:
        return await _send_long(
            bot,
            user_id,
            welcome_prompt,
            parse_mode="HTML",
            include_finish_markup=True,
            reply_markup_override=reply_markup,
        )
    try:
        return await bot.send_message(
            user_id,
            welcome_prompt,
            reply_markup=reply_markup,
            parse_mode="HTML",
        )
    except TelegramBadRequest:
        from md_utils import strip_telegram_html
        return await bot.send_message(
            user_id,
            strip_telegram_html(welcome_prompt),
            reply_markup=reply_markup,
            parse_mode=None,
        )


class UniversalTestStates(StatesGroup):
    answering = State()


class TestAdminStates(StatesGroup):
    upload_questions = State()
    upload_formulas = State()
    set_result_prompt = State()
    set_selected_variables = State()


def extract_test_start_directive(text: str | None) -> tuple[bool, str]:
    raw = text or ""
    should_start = bool(TEST_START_DIRECTIVE_RE.search(raw))
    clean = TEST_START_DIRECTIVE_RE.sub("", raw)
    clean = re.sub(r"\n{3,}", "\n\n", clean).strip(" \t\r\n-:;—–")
    return should_start, clean


async def _is_admin(user_id: int) -> bool:
    return await user_has_permission(user_id, AdminPermission.CONTENT)


async def _config(session) -> TestSet | None:
    """Delegates legacy config access to canonical TestSet(id=1) / diagnostics."""
    ts = (await session.execute(select(TestSet).where(TestSet.slug == "diagnostics"))).scalar_one_or_none()
    if not ts:
        ts = await session.get(TestSet, 1)
    return ts


async def _get_test_set(session, test_set_id: int | None = None) -> TestSet | None:
    if test_set_id is not None and test_set_id != 1:
        return await session.get(TestSet, test_set_id)
    return await _config(session)


async def _questions(
    session,
    test_set_id: int | None = None,
    topic_slug: str | None = None,
) -> list[TestQuestion]:
    effective_set_id = test_set_id if test_set_id is not None else 1
    stmt = (
        select(TestQuestion)
        .where(TestQuestion.test_set_id == effective_set_id, TestQuestion.is_active == True)
        .order_by(TestQuestion.sort_order, TestQuestion.id)
    )
    result = await session.execute(stmt)
    questions = list(result.scalars().all())
    test_set = await _get_test_set(session, effective_set_id)
    target_scenario = str(topic_slug or "").strip().casefold() in {"diagnostics", "express"}
    if target_scenario:
        questions = [question for question in questions if not is_esoteric_question(question)]
    return questions


async def get_test_set_readiness(session, test_set_id: int, topic_slug: str | None = None):
    test_set = await _get_test_set(session, test_set_id)
    if not test_set:
        return None, 0, False
    active_count = len(await _questions(session, test_set.id, topic_slug=topic_slug))
    return test_set, active_count, is_test_set_ready(test_set, active_count, topic_slug)


async def send_test_setup_unavailable(
    bot: Bot,
    user_id: int,
    state: FSMContext | None = None,
    *,
    active_count: int | None = None,
    expected_count: int | None = None,
    clear_state: bool = True,
) -> None:
    if clear_state and state is not None:
        await state.clear()
    if expected_count:
        details = f"Сейчас подготовлено {active_count or 0} из {expected_count} утверждённых вопросов."
    else:
        details = "Утверждённые вопросы ещё не загружены."
    await bot.send_message(
        user_id,
        "🛠 <b>Анкета настраивается</b>\n\n"
        f"{details}\n"
        "Вернись позже, когда настройка будет завершена.",
        reply_markup=kb.universal_test_setup_keyboard(),
        parse_mode="HTML",
    )


def _answer_keyboard(question: TestQuestion, index: int):
    options = get_answer_options(question)
    return kb.universal_test_question_keyboard(
        options,
        horizontal=question_buttons_are_horizontal(question),
        question_index=index,
    )


async def _send_question(
    bot: Bot,
    chat_id: int,
    index: int,
    test_set_id: int | None = None,
    state: FSMContext | None = None,
) -> None:
    async with async_session_maker() as session:
        tsess = await session.get(TestSession, chat_id)
        if test_set_id is None and tsess and tsess.test_set_id:
            test_set_id = tsess.test_set_id
        attempt = None
        topic_slug = None
        if tsess and tsess.attempt_id:
            attempt = await session.get(TestAttempt, tsess.attempt_id)
            topic_slug = attempt.topic_slug if attempt else None

        live_test_set = await _get_test_set(session, test_set_id)
        snapshot = load_test_attempt_snapshot(
            attempt.configuration_snapshot_json if attempt else None
        )
        if snapshot:
            test_set = snapshot_test_set(snapshot, live_test_set)
            questions = snapshot_questions(snapshot)
            show_progress = bool(snapshot["test_set"].get("show_progress", True))
        else:
            test_set = live_test_set
            if not test_set:
                logger.warning("TestSet not found in _send_question for chat_id=%s test_set_id=%s", chat_id, test_set_id)
                await send_test_setup_unavailable(bot, chat_id, state)
                return
            questions = await _questions(session, test_set.id, topic_slug=topic_slug)
            if not is_test_set_ready(test_set, len(questions), topic_slug):
                await send_test_setup_unavailable(
                    bot,
                    chat_id,
                    state,
                    active_count=len(questions),
                    expected_count=expected_test_set_question_count(test_set, topic_slug),
                )
                return
            show_progress = test_set.show_progress

        if attempt:
            if attempt and attempt.purpose == "pre_dialogue" and attempt.status == "in_progress":
                await renew_pre_test_claim_lease(
                    session,
                    user_id=chat_id,
                    topic_slug=attempt.topic_slug,
                    dialogue_id=attempt.dialogue_id,
                    test_set_id=test_set.id,
                )
                await session.commit()

    if index >= len(questions):
        can_resume = False
        resume_answers: list[dict] = []
        async with async_session_maker() as resume_session:
            can_resume, resume_answers = await _get_pending_completion_answers(resume_session, chat_id)
            if can_resume:
                await resume_session.commit()
        if can_resume:
            await _finish_test(bot, chat_id, state, resume_answers)
            return
        await bot.send_message(chat_id, "Вопросы теста закончились.")
        return
    question = questions[index]
    await bot.send_message(
        chat_id,
        build_question_text(question, index, len(questions), show_progress),
        reply_markup=_answer_keyboard(question, index),
        parse_mode="HTML",
    )


async def start_universal_test(
    bot: Bot,
    user_id: int,
    state: FSMContext,
    *,
    test_set_id: int | None = None,
    topic_slug: str | None = None,
    dialogue_id: int | None = None,
    purpose: str = "general",
    admin_preview: bool = False,
    clear_state_on_unavailable: bool = True,
) -> bool:
    pending_finish_answers: list[dict] | None = None
    async with async_session_maker() as session:
        effective_test_set_id = test_set_id
        if effective_test_set_id is None and topic_slug:
            from database import TopicDialogueConfig
            topic_cfg = (await session.execute(
                select(TopicDialogueConfig).where(TopicDialogueConfig.topic_slug == topic_slug)
            )).scalar_one_or_none()
            if topic_cfg and topic_cfg.test_set_id:
                effective_test_set_id = topic_cfg.test_set_id
        test_set = await _get_test_set(session, effective_test_set_id)
        if not test_set:
            logger.warning("TestSet not found for test_set_id=%s, failing safely", effective_test_set_id)
            await bot.send_message(user_id, "Тестирование временно недоступно: тест не настроен администратором.")
            return False

        is_enabled = test_set.is_enabled and not test_set.is_archived
        test_set_name = test_set.name
        test_set_slug = test_set.slug
        actual_set_id = test_set.id

        questions = await _questions(session, actual_set_id, topic_slug=topic_slug)
        if not is_test_set_ready(test_set, len(questions), topic_slug):
            await send_test_setup_unavailable(
                bot,
                user_id,
                state,
                active_count=len(questions),
                expected_count=expected_test_set_question_count(test_set, topic_slug),
                clear_state=clear_state_on_unavailable,
            )
            return False
        user = await session.get(User, user_id)
        can_preview = user_id in OWNER_IDS or bool(
            user and user.is_admin and role_has_permission(
                getattr(user, "admin_role", None), AdminPermission.CONTENT
            )
        )
        if admin_preview and not can_preview:
            await bot.send_message(user_id, "⛔️ Доступ запрещён.")
            return False
        if not is_enabled and not can_preview:
            await bot.send_message(user_id, "Тестирование сейчас отключено.")
            return False
        if not questions:
            await bot.send_message(user_id, "Тест пока недоступен: администратор ещё не загрузил вопросы.")
            return False

        # Materialize the snapshot before acquiring the pre-test claim.  A
        # failed claim insert rolls back this session and expires ORM objects;
        # the retry path must still use the exact configuration selected here.
        configuration_snapshot_json = build_test_attempt_snapshot(test_set, questions)

        effective_topic_slug = topic_slug or (user.current_topic_slug if user else None)
        effective_dialogue_id = dialogue_id or (user.current_dialogue_id if user else 1)

        # Guard 3: DB-backed ownership for pre-dialogue test once-per-dialogue
        pre_claim = None
        if purpose == "pre_dialogue" and effective_topic_slug:
            acquired, pre_claim = await acquire_pre_test_claim(
                session,
                user_id=user_id,
                topic_slug=effective_topic_slug,
                dialogue_id=effective_dialogue_id,
                test_set_id=actual_set_id,
            )
            if not acquired:
                logger.info("Pre-test claim already owned or completed for user=%s topic=%s dialogue=%s", user_id, effective_topic_slug, effective_dialogue_id)
                # P0-1: Check if matching live TestSession exists for this user
                tsess = (await session.execute(
                    select(TestSession).where(
                        TestSession.user_id == user_id,
                        TestSession.is_finished == False,
                        TestSession.test_set_id == actual_set_id,
                        TestSession.invocation_topic_slug == effective_topic_slug,
                        TestSession.invocation_dialogue_id == effective_dialogue_id,
                    )
                )).scalar_one_or_none()
                if tsess and pre_claim and pre_claim.status == "in_progress" and (pre_claim.lease_until is None or pre_claim.lease_until > msk_now()):
                    await renew_pre_test_claim_lease(session, user_id, effective_topic_slug, effective_dialogue_id, actual_set_id)
                    can_resume, resume_answers = await _get_pending_completion_answers(
                        session,
                        user_id,
                        expected_test_set_id=actual_set_id,
                        expected_topic_slug=effective_topic_slug,
                        expected_dialogue_id=effective_dialogue_id,
                    )
                    await session.commit()
                    if can_resume:
                        pending_finish_answers = resume_answers
                    else:
                        await state.set_state(UniversalTestStates.answering)
                        await _send_question(bot, user_id, tsess.current_question_index, actual_set_id, state)
                        return True
                else:
                    return False

        # Recover an interrupted completion for this exact TestSet from saved answers without retaking (AI-029)
        if pending_finish_answers is None and not admin_preview and purpose != "preview":
            can_resume_same, resume_answers_same = await _get_pending_completion_answers(
                session,
                user_id,
                expected_test_set_id=actual_set_id,
            )
            if can_resume_same:
                await session.commit()
                pending_finish_answers = resume_answers_same

        if pending_finish_answers is None:
            attempt = TestAttempt(
                user_id=user_id,
                test_set_id=actual_set_id,
                test_set_name=test_set_name,
                test_set_slug=test_set_slug,
                topic_slug=effective_topic_slug,
                dialogue_id=effective_dialogue_id,
                purpose=purpose,
                answers="[]",
                status="in_progress",
                started_at=msk_now(),
                configuration_snapshot_json=configuration_snapshot_json,
            )
            session.add(attempt)
            await session.flush()

            if pre_claim:
                pre_claim.attempt_id = attempt.id

            await session.execute(delete(TestSession).where(TestSession.user_id == user_id))
            session.add(TestSession(
                user_id=user_id,
                answers="[]",
                current_question_index=0,
                is_finished=False,
                invocation_topic_slug=effective_topic_slug,
                invocation_dialogue_id=effective_dialogue_id,
                test_set_id=actual_set_id,
                topic_slug=effective_topic_slug,
                attempt_id=attempt.id,
                created_at=msk_now(),
            ))
            await session.commit()

    if pending_finish_answers is not None:
        await _finish_test(bot, user_id, state, pending_finish_answers)
        return True

    try:
        await state.set_state(UniversalTestStates.answering)
        await _send_question(bot, user_id, 0, test_set_id=actual_set_id, state=state)
    except Exception:
        logger.exception("Failed to send first test question to user=%s, marking claim/attempt failed", user_id)
        async with async_session_maker() as fail_session:
            if pre_claim:
                await fail_session.execute(
                    update(PreTestClaim)
                    .where(PreTestClaim.id == pre_claim.id)
                    .values(status='failed')
                )
            await fail_session.execute(
                update(TestAttempt)
                .where(TestAttempt.id == attempt.id)
                .values(status='failed')
            )
            await fail_session.commit()
        raise
    return True


async def process_ai_test_directive(
    response_text: str,
    bot: Bot,
    user_id: int,
    state: FSMContext,
    topic_slug: str | None = None,
    dialogue_id: int | None = None,
    **kwargs,
) -> tuple[bool, str]:
    topic_slug = topic_slug or kwargs.get("topic_slug")
    dialogue_id = dialogue_id or kwargs.get("dialogue_id")
    should_start, clean_text = extract_test_start_directive(response_text)
    if not should_start:
        return False, clean_text
    await start_universal_test(
        bot,
        user_id,
        state,
        topic_slug=topic_slug,
        dialogue_id=dialogue_id,
        clear_state_on_unavailable=False,
    )
    return True, clean_text


async def _save_answer(user_id: int, payload: str, *, is_text: bool) -> tuple[int, int, list[dict]]:
    async with async_session_maker() as session:
        test_session = await session.get(TestSession, user_id, with_for_update=True)
        if not test_session or test_session.is_finished:
            raise ValueError("Эта сессия уже завершена. Запустите тест заново.")
        attempt = await session.get(TestAttempt, test_session.attempt_id) if test_session.attempt_id else None
        if attempt and attempt.status in {"completing", "completed"}:
            raise ValueError("Эта сессия уже завершена. Запустите тест заново.")
        snapshot = load_test_attempt_snapshot(
            attempt.configuration_snapshot_json if attempt else None
        )
        if snapshot:
            questions = snapshot_questions(snapshot)
        else:
            questions = await _questions(
                session,
                test_session.test_set_id,
                topic_slug=test_session.invocation_topic_slug,
            )
        index = test_session.current_question_index
        if index >= len(questions):
            raise ValueError("Этот вопрос уже закрыт.")
        question = questions[index]
        record = (
            make_text_answer_record(question, index, payload)
            if is_text
            else make_option_answer_record(question, index, payload)
        )
        answers = parse_answers(test_session.answers)
        answers.append(record)
        serialized = serialize_answers(answers)

        cas_res = await session.execute(
            update(TestSession)
            .where(
                TestSession.user_id == user_id,
                TestSession.is_finished == False,
                TestSession.current_question_index == index,
            )
            .values(
                answers=serialized,
                current_question_index=index + 1,
            )
        )
        if (cas_res.rowcount or 0) == 0:
            await session.rollback()
            raise ValueError("Этот вопрос уже закрыт. Ответь на текущий вопрос.")

        if test_session.attempt_id:
            if attempt and attempt.purpose == "pre_dialogue" and attempt.status == "in_progress":
                await renew_pre_test_claim_lease(
                    session,
                    user_id=user_id,
                    topic_slug=attempt.topic_slug,
                    dialogue_id=attempt.dialogue_id,
                    test_set_id=test_session.test_set_id,
                )

        await session.commit()
        return index + 1, len(questions), answers


async def _send_long(
    bot: Bot,
    chat_id: int,
    text: str,
    parse_mode: Optional[str] = None,
    include_finish_markup: bool = True,
    reply_markup_override=None,
):
    remaining = (text or "").strip()
    if not remaining:
        remaining = "Интерпретация результата сейчас недоступна."
    if reply_markup_override is not None:
        finish_markup = reply_markup_override if include_finish_markup else None
    else:
        finish_markup = await kb.ai_exit_keyboard_for_topic() if include_finish_markup else None

    last_sent = None
    if parse_mode == "HTML":
        from md_utils import split_html_message, strip_telegram_html
        chunks = split_html_message(remaining, 4000)
        for i, chunk in enumerate(chunks):
            is_last = (i == len(chunks) - 1)
            try:
                last_sent = await bot.send_message(
                    chat_id,
                    chunk,
                    reply_markup=finish_markup if is_last else None,
                    parse_mode="HTML",
                )
            except TelegramBadRequest:
                plain_chunk = strip_telegram_html(chunk)
                last_sent = await bot.send_message(
                    chat_id,
                    plain_chunk,
                    reply_markup=finish_markup if is_last else None,
                    parse_mode=None,
                )
        return last_sent

    while remaining:
        if len(remaining) <= 4000:
            chunk, remaining = remaining, ""
        else:
            split_at = remaining.rfind("\n", 0, 4000)
            if split_at < 1000:
                split_at = 4000
            chunk, remaining = remaining[:split_at], remaining[split_at:].lstrip()
        last_sent = await bot.send_message(
            chat_id,
            chunk,
            reply_markup=finish_markup if not remaining else None,
            parse_mode=parse_mode,
        )
    return last_sent


_IN_FLIGHT_FINISH_ATTEMPTS: set[int] = set()


async def _heal_orphan_completing_attempt(session, attempt: TestAttempt | None) -> bool:
    """Reset an orphaned 'completing' attempt (from a prior crashed process) back to 'in_progress'."""
    if (
        attempt is None
        or attempt.status != "completing"
        or bool(attempt.is_completed)
        or attempt.id in _IN_FLIGHT_FINISH_ATTEMPTS
    ):
        return False
    res = await session.execute(
        update(TestAttempt)
        .where(
            TestAttempt.id == attempt.id,
            TestAttempt.status == "completing",
            TestAttempt.is_completed == False,
        )
        .values(status="in_progress")
    )
    if (res.rowcount or 0) > 0:
        attempt.status = "in_progress"
        logger.warning("Healed orphaned completing TestAttempt id=%s user_id=%s", attempt.id, attempt.user_id)
        return True
    return False


async def recover_stale_completing_test_attempts() -> int:
    """Startup recovery: release any TestAttempt rows stuck in 'completing' across a bot restart."""
    async with async_session_maker() as session:
        stmt = select(TestAttempt.id).where(
            TestAttempt.status == "completing",
            TestAttempt.is_completed == False,
        )
        stuck_ids = [
            aid for aid in (await session.scalars(stmt)).all()
            if aid not in _IN_FLIGHT_FINISH_ATTEMPTS
        ]
        if not stuck_ids:
            return 0
        res = await session.execute(
            update(TestAttempt)
            .where(
                TestAttempt.id.in_(stuck_ids),
                TestAttempt.status == "completing",
                TestAttempt.is_completed == False,
            )
            .values(status="in_progress")
        )
        await session.commit()
        return int(res.rowcount or 0)


async def _get_pending_completion_answers(
    session,
    user_id: int,
    *,
    expected_test_set_id: int | None = None,
    expected_topic_slug: str | None = None,
    expected_dialogue_id: int | None = None,
) -> tuple[bool, list[dict]]:
    """Detect a finished-answers TestSession waiting to complete after failure or restart."""
    tsess = await session.get(TestSession, user_id)
    if not tsess or tsess.is_finished:
        return False, []
    if expected_test_set_id is not None and tsess.test_set_id != expected_test_set_id:
        return False, []
    if expected_topic_slug is not None and tsess.invocation_topic_slug != expected_topic_slug:
        return False, []
    if expected_dialogue_id is not None and tsess.invocation_dialogue_id != expected_dialogue_id:
        return False, []

    attempt = await session.get(TestAttempt, tsess.attempt_id) if tsess.attempt_id else None
    if attempt is not None:
        if attempt.status == "completed" or bool(attempt.is_completed):
            return False, []
        if attempt.status == "completing":
            if attempt.id in _IN_FLIGHT_FINISH_ATTEMPTS:
                return False, []
            await _heal_orphan_completing_attempt(session, attempt)
            await session.flush()
        if attempt.status != "in_progress":
            return False, []

    snapshot = load_test_attempt_snapshot(attempt.configuration_snapshot_json if attempt else None)
    if snapshot:
        questions = snapshot_questions(snapshot)
    else:
        questions = await _questions(
            session,
            tsess.test_set_id,
            topic_slug=tsess.invocation_topic_slug,
        )
    if not questions:
        return False, []

    saved_answers = parse_answers(tsess.answers)
    if not saved_answers and attempt is not None:
        saved_answers = parse_answers(attempt.answers)
    if tsess.current_question_index >= len(questions) and len(saved_answers) >= len(questions):
        return True, saved_answers
    return False, []


async def _finish_test(bot: Bot, user_id: int, state: FSMContext, answers: list[dict]) -> None:
    # Validate readiness & blocked status BEFORE claiming 'completing' or sending loading indicator (AI-029).
    # Wrap claim + loading send + completion in ONE try/finally so a Telegram error on loading NEVER leaks the claim.
    claimed_attempt_id: int | None = None
    claimed_session_only = False
    loading = None
    loading_deleted = False
    completed_committed = False

    async def _dismiss_loading() -> None:
        nonlocal loading_deleted
        if loading is None or loading_deleted:
            return
        loading_deleted = True
        try:
            await loading.delete()
        except Exception:
            pass

    try:
        async with async_session_maker() as claim_session:
            claim_tsess = await claim_session.get(TestSession, user_id, with_for_update=True)
            if claim_tsess and claim_tsess.is_finished:
                logger.info("Skipping duplicate _finish_test for already-finished TestSession user_id=%s", user_id)
                return
            claim_attempt_id = claim_tsess.attempt_id if claim_tsess else None
            claim_attempt = await claim_session.get(TestAttempt, claim_attempt_id) if claim_attempt_id else None
            if claim_attempt:
                if claim_attempt.status == "completed" or bool(claim_attempt.is_completed):
                    logger.info(
                        "Skipping duplicate _finish_test for attempt_id=%s status=%s user_id=%s",
                        claim_attempt_id,
                        claim_attempt.status,
                        user_id,
                    )
                    return
                if claim_attempt.status == "completing":
                    if claim_attempt.id in _IN_FLIGHT_FINISH_ATTEMPTS:
                        logger.info(
                            "Skipping duplicate in-flight _finish_test for attempt_id=%s user_id=%s",
                            claim_attempt_id,
                            user_id,
                        )
                        return
                    await _heal_orphan_completing_attempt(claim_session, claim_attempt)

            pre_user = await claim_session.get(User, user_id)
            pre_live_test_set = await _get_test_set(claim_session, claim_tsess.test_set_id if claim_tsess else None)
            pre_snapshot = load_test_attempt_snapshot(
                claim_attempt.configuration_snapshot_json if claim_attempt else None
            )
            if pre_snapshot:
                pre_test_set = snapshot_test_set(pre_snapshot, pre_live_test_set)
                pre_questions = snapshot_questions(pre_snapshot)
            else:
                pre_test_set = pre_live_test_set
                pre_questions = await _questions(
                    claim_session,
                    claim_tsess.test_set_id if claim_tsess else None,
                    topic_slug=claim_tsess.invocation_topic_slug if claim_tsess else None,
                )
            if not pre_test_set:
                logger.warning("TestSet not found in _finish_test for user_id=%s, failing safely", user_id)
                await claim_session.rollback()
                await bot.send_message(user_id, "Ошибка: конфигурация теста не найдена.")
                return

            pre_topic_slug = claim_tsess.invocation_topic_slug if claim_tsess else (pre_user.current_topic_slug if pre_user else None)
            if not pre_snapshot and pre_topic_slug in {"diagnostics", "express"} and not is_test_set_ready(pre_test_set, len(pre_questions), pre_topic_slug):
                expected_q_count = expected_test_set_question_count(pre_test_set, pre_topic_slug)
                await claim_session.rollback()
                await send_test_setup_unavailable(
                    bot,
                    user_id,
                    state,
                    active_count=len(pre_questions),
                    expected_count=expected_q_count,
                )
                return

            if pre_user and pre_user.is_blocked:
                await claim_session.rollback()
                await bot.send_message(user_id, "⛔️ Ты заблокирован(а) администратором.")
                await state.clear()
                return

            if claim_attempt is not None:
                if claim_attempt.id in _IN_FLIGHT_FINISH_ATTEMPTS:
                    await claim_session.rollback()
                    return
                res = await claim_session.execute(
                    update(TestAttempt)
                    .where(TestAttempt.id == claim_attempt.id, TestAttempt.status == "in_progress")
                    .values(status="completing")
                )
                if (res.rowcount or 0) == 0:
                    await claim_session.rollback()
                    return
                await claim_session.commit()
                claimed_attempt_id = claim_attempt.id
                _IN_FLIGHT_FINISH_ATTEMPTS.add(claimed_attempt_id)
            elif claim_tsess is not None:
                res = await claim_session.execute(
                    update(TestSession)
                    .where(TestSession.user_id == user_id, TestSession.is_finished == False)
                    .values(is_finished=True)
                )
                if (res.rowcount or 0) == 0:
                    await claim_session.rollback()
                    return
                await claim_session.commit()
                claimed_session_only = True

        loading = await bot.send_message(user_id, "Спасибо! Анализирую ответы…")
        async with async_session_maker() as session:
            user = await session.get(User, user_id)
            test_session = await session.get(TestSession, user_id, with_for_update=True)
            attempt = await session.get(TestAttempt, test_session.attempt_id) if test_session and test_session.attempt_id else None
            live_test_set = await _get_test_set(session, test_session.test_set_id if test_session else None)
            snapshot = load_test_attempt_snapshot(
                attempt.configuration_snapshot_json if attempt else None
            )
            if snapshot:
                test_set = snapshot_test_set(snapshot, live_test_set)
                questions = snapshot_questions(snapshot)
            else:
                test_set = live_test_set
                questions = await _questions(
                    session,
                    test_session.test_set_id if test_session else None,
                    topic_slug=test_session.invocation_topic_slug if test_session else None,
                )
            if not test_set:
                logger.warning("TestSet not found in _finish_test for user_id=%s, failing safely", user_id)
                await _dismiss_loading()
                await bot.send_message(user_id, "Ошибка: конфигурация теста не найдена.")
                return

            topic_slug = test_session.invocation_topic_slug if test_session else (user.current_topic_slug if user else None)
            dialogue_id = test_session.invocation_dialogue_id if test_session else (user.current_dialogue_id if user else None)
            if not snapshot and topic_slug in {"diagnostics", "express"} and not is_test_set_ready(test_set, len(questions), topic_slug):
                await _dismiss_loading()
                await send_test_setup_unavailable(
                    bot,
                    user_id,
                    state,
                    active_count=len(questions),
                    expected_count=expected_test_set_question_count(test_set, topic_slug),
                )
                return

            formulas_enabled = test_set.formulas_enabled
            formulas_json = test_set.formulas_json
            formulas = json_loads(formulas_json, []) if formulas_enabled else []
            try:
                formula_results = calculate_formulas(answers, formulas) if formulas else {}
            except (ValueError, ZeroDivisionError, OverflowError):
                logger.exception("Universal test formula calculation failed for user_id=%s", user_id)
                formula_results = {}

            selected_vars = test_set.interpretation_selected_variables
            selected = json_loads(selected_vars, [])
            input_mode = test_set.interpretation_input_mode
            handoff_mode = (getattr(test_set, "handoff_mode", None) or "prompt").strip().lower()
            prelim_mode = (getattr(test_set, "preliminary_results_mode", None) or "simple").strip().lower()
            test_system_prompt = (getattr(test_set, "system_prompt", None) or "").strip()

            raw_answer_texts = [
                str(item.get("answer", "")).strip()
                for item in (answers or [])
                if isinstance(item, dict) and str(item.get("answer", "")).strip()
            ]
            if raw_answer_texts:
                from ai_integration import _apply_crisis_marker_protection
                await _apply_crisis_marker_protection(
                    session,
                    user_id=user_id,
                    user_text="\n".join(raw_answer_texts),
                    bot=bot,
                    dialogue_id=dialogue_id or 1,
                    scope="topic" if topic_slug else "main",
                    topic_slug=topic_slug,
                    alert_metadata={"entry": "universal_test_raw_answers", "test_set_id": test_set.id},
                )

            if user and user.is_blocked:
                await _dismiss_loading()
                await bot.send_message(user_id, "⛔️ Ты заблокирован(а) администратором.")
                await state.clear()
                return

            prompt_payload = build_prompt_payload(
                questions,
                answers,
                formula_results,
                mode=input_mode,
                selected_variables=selected,
            )
            sep_enabled = test_set.separate_result_prompt_enabled
            res_prompt = test_set.result_system_prompt
            separate_enabled = bool(sep_enabled and res_prompt)
            result_prompt = res_prompt

            attempt_id = test_session.attempt_id if test_session else None
            attempt_purpose = None
            if attempt_id:
                if attempt:
                    attempt_purpose = attempt.purpose
                    attempt.answers = serialize_answers(answers)
                    attempt.formula_results = json_dumps(formula_results) if formula_results else None
                    attempt.status = "completed"
                    attempt.is_completed = True
                    attempt.completed_at = msk_now()
                    if attempt.purpose == "pre_dialogue" and topic_slug:
                        await complete_pre_test_claim(
                            session,
                            user_id=user_id,
                            topic_slug=topic_slug,
                            dialogue_id=dialogue_id,
                            test_set_id=test_session.test_set_id or 1,
                            attempt_id=attempt.id,
                        )

            if test_session:
                if attempt_purpose == "preview":
                    await session.delete(test_session)
                else:
                    test_session.formula_results = json_dumps(formula_results) if formula_results else None
                    test_session.is_finished = True
            await session.commit()
            completed_committed = True

        user_name = ((user.name or user.first_name) if user else "пользователь") or "пользователь"
        user_name = user_name.strip()
        profile_str = build_ai_user_profile_context(user)

        def _compose_interp_system(base_prompt: str) -> str:
            parts: list[str] = []
            if test_system_prompt and test_system_prompt != base_prompt.strip():
                parts.append(test_system_prompt)
            if base_prompt.strip():
                parts.append(base_prompt.strip())
            if profile_str:
                parts.append(f"Профиль пользователя:\n{profile_str}")
            return "\n\n".join(parts)

        # Isolated Admin Preview completion semantics (P1-4)
        if attempt_purpose == "preview":
            lines = [f"📋 <b>Предпросмотр теста «{html.escape(test_set.title)}» завершён</b>\n"]
            if formula_results:
                lines.append("<b>Результаты расчёта формул:</b>")
                for var_name, val in formula_results.items():
                    lines.append(f"• <code>{html.escape(str(var_name))}</code> = {html.escape(str(val))}")
                lines.append("")

            if separate_enabled:
                try:
                    from ai_integration import is_ai_error_response
                    interp_system = _compose_interp_system(result_prompt)
                    preview_interp = await get_standalone_ai_response(
                        interp_system,
                        "Интерпретируй результаты теста в режиме предпросмотра:\n\n" + prompt_payload,
                        bot=bot,
                        chat_id=user_id,
                        user_id=user_id,
                        request_type="test_interpretation",
                    )
                    if is_ai_error_response(preview_interp):
                        lines.append("<i>(Интерпретация не сформирована)</i>")
                    else:
                        safe_interp = html.escape(preview_interp)
                        lines.append(f"<b>Интерпретация:</b>\n{safe_interp}")
                except Exception:
                    logger.exception("Preview test interpretation failed for user_id=%s", user_id)
                    lines.append("<i>(Интерпретация не сформирована)</i>")
            else:
                lines.append("✅ Все вопросы и ответы успешно пройдены в режиме предпросмотра.")

            result_text = "\n".join(lines)
            await _dismiss_loading()

            from crisis_safety import crisis_was_detected_in_turn, send_crisis_contacts_if_active
            crisis_detected_now = crisis_was_detected_in_turn(user_id)
            await _send_long(bot, user_id, result_text, parse_mode="HTML", include_finish_markup=not crisis_detected_now)
            if crisis_detected_now:
                await send_crisis_contacts_if_active(bot, user_id, user_id)
                await state.clear()
                return
            await state.clear()
            from test_set_admin_handlers import render_test_set_details
            class _PreviewCardEvent:
                async def answer(self, text, **kw):
                    return await bot.send_message(user_id, text, **kw)
            await render_test_set_details(_PreviewCardEvent(), test_set.id)
            return

        # Respect handoff_mode == "none" (AI-039): do NOT hand off to topic dialogue / get_ai_response_for_topic
        if handoff_mode == "none":
            from ai_integration import is_ai_error_response
            from crisis_safety import crisis_was_detected_in_turn, is_crisis_active, send_crisis_contacts_if_active
            from md_utils import markdown_to_html

            standalone_result = None
            if separate_enabled or test_system_prompt:
                try:
                    async with ai_typing_action(bot, user_id):
                        interp_system = _compose_interp_system(result_prompt if separate_enabled else "")
                        standalone_result = await get_standalone_ai_response(
                            interp_system,
                            "Интерпретируй результаты теста. Не показывай технические имена переменных и формул, "
                            "не придумывай максимальные баллы, нормы или пороги.\n\n" + prompt_payload,
                            bot=bot,
                            chat_id=user_id,
                            user_id=user_id,
                            request_type="test_interpretation",
                        )
                        if is_ai_error_response(standalone_result):
                            standalone_result = getattr(standalone_result, "user_message", None) or None
                except Exception:
                    logger.exception("Standalone test interpretation (handoff=none) failed for user_id=%s", user_id)
                    standalone_result = None

            formula_block = ""
            if prelim_mode == "formula" and formula_results:
                formula_lines = ["✅ <b>Тест завершён. Предварительные показатели:</b>"]
                for var_name, val in formula_results.items():
                    formula_lines.append(f"• {html.escape(str(var_name))}: <b>{val:g}</b>")
                formula_block = "\n".join(formula_lines)

            if standalone_result:
                interp_html = markdown_to_html(standalone_result)
                result_html = f"{formula_block}\n\n{interp_html}" if formula_block else interp_html
            elif formula_block:
                result_html = formula_block
            elif prelim_mode == "off":
                result_html = "✅ <b>Тест завершён!</b> Спасибо за ответы."
            else:
                result_html = f"✅ <b>Тест «{html.escape(test_set.title)}» завершён!</b> Спасибо за ответы."

            await _dismiss_loading()
            crisis_detected_now = crisis_was_detected_in_turn(user_id)
            async with async_session_maker() as session:
                crisis_active = await is_crisis_active(session, user_id)
            await _send_long(
                bot,
                user_id,
                result_html,
                parse_mode="HTML",
                include_finish_markup=not crisis_active,
            )
            if crisis_detected_now:
                await send_crisis_contacts_if_active(bot, user_id, user_id)
            await state.clear()
            return

        preliminary = None
        ai_failed = False
        try:
            from ai_integration import is_ai_error_response
            async with ai_typing_action(bot, user_id):
                if separate_enabled:
                    interp_system = _compose_interp_system(result_prompt)
                    preliminary = await get_standalone_ai_response(
                        interp_system,
                        "Интерпретируй результаты теста. Не показывай технические имена переменных и формул, "
                        "не придумывай максимальные баллы, нормы или пороги.\n\n" + prompt_payload,
                        bot=bot,
                        chat_id=user_id,
                        user_id=user_id,
                        request_type="test_interpretation",
                    )
                    if is_ai_error_response(preliminary):
                        preliminary = None
                handoff = build_result_handoff_prompt(
                    prompt_payload,
                    preliminary,
                    user_name,
                    profile_context=profile_str,
                )
                if test_system_prompt and not separate_enabled:
                    handoff = f"Системные правила набора тестов:\n{test_system_prompt}\n\n{handoff}"
                result_text = await get_ai_response_for_topic(
                    user_id,
                    handoff,
                    user_name,
                    topic_slug=topic_slug,
                    dialogue_id=dialogue_id,
                    bot=bot,
                    chat_id=user_id,
                )
            if not result_text or is_ai_error_response(result_text):
                ai_failed = True
                result_text = (
                    preliminary
                    or getattr(result_text, "user_message", None)
                    or "Не удалось сформировать интерпретацию. Ответы сохранены, попробуйте позже."
                )
            else:
                async with async_session_maker() as session:
                    session.add_all([
                        DBMessage(
                            user_id=user_id,
                            dialogue_id=dialogue_id,
                            topic_slug=topic_slug,
                            role="user",
                            content=handoff,
                            message_kind="test_handoff",
                            test_attempt_id=attempt_id,
                        ),
                        DBMessage(
                            user_id=user_id,
                            dialogue_id=dialogue_id,
                            topic_slug=topic_slug,
                            role="assistant",
                            content=result_text,
                            message_kind="test_handoff",
                            test_attempt_id=attempt_id,
                        ),
                    ])
                    await session.commit()
        except Exception:
            logger.exception("Universal test interpretation failed for user_id=%s", user_id)
            ai_failed = True
            result_text = preliminary or "Не удалось сформировать интерпретацию. Ответы сохранены, попробуйте позже."

        await _dismiss_loading()
        from crisis_safety import crisis_was_detected_in_turn, is_crisis_active, send_crisis_contacts_if_active

        crisis_detected_now = crisis_was_detected_in_turn(user_id)
        async with async_session_maker() as session:
            crisis_active = await is_crisis_active(session, user_id)

        from md_utils import markdown_to_html

        if prelim_mode == "formula" and formula_results and not crisis_active and not ai_failed:
            formula_prefix = "<b>Ключевые показатели теста:</b>\n" + "\n".join(
                f"• {html.escape(str(var_name))}: <b>{val:g}</b>"
                for var_name, val in formula_results.items()
            )
            rendered_result_html = f"{formula_prefix}\n\n{markdown_to_html(result_text)}"
        else:
            rendered_result_html = markdown_to_html(result_text)

        if crisis_active:
            await _send_long(
                bot,
                user_id,
                markdown_to_html(result_text),
                parse_mode="HTML",
                include_finish_markup=False,
            )
            if crisis_detected_now:
                await send_crisis_contacts_if_active(bot, user_id, user_id)
            await state.clear()
            return

        # Enter working dialogue directly after pre_dialogue test (no repeated welcome/start button)
        if attempt_purpose == "pre_dialogue" and topic_slug:
            from database import TopicDialogueConfig
            from ai_dialogue_service import deliver_prerecorded_first_message
            effective_did = dialogue_id or 1
            async with async_session_maker() as session:
                cfg = (await session.execute(
                    select(TopicDialogueConfig).where(TopicDialogueConfig.topic_slug == topic_slug)
                )).scalar_one_or_none()
                prerecorded_text = cfg.prerecorded_first_message if (cfg and cfg.prerecorded_first_message) else None

            markup = await kb.ai_response_keyboard_for_topic(topic_slug, effective_did)
            last_sent_message = None
            if prerecorded_text:
                result_msg = await _send_long(
                    bot,
                    user_id,
                    rendered_result_html,
                    parse_mode="HTML",
                    include_finish_markup=False,
                )
                sent_prerec = []
                async with async_session_maker() as session:
                    await deliver_prerecorded_first_message(
                        bot,
                        session,
                        user_id,
                        topic_slug,
                        effective_did,
                        prerecorded_text,
                        reply_markup=markup,
                        sent_messages=sent_prerec,
                    )
                if sent_prerec:
                    last_sent_message = sent_prerec[-1]
                else:
                    last_sent_message = result_msg
                    if isinstance(getattr(result_msg, "message_id", None), int):
                        try:
                            await bot.edit_message_reply_markup(
                                chat_id=user_id,
                                message_id=result_msg.message_id,
                                reply_markup=markup,
                            )
                        except Exception:
                            pass
            else:
                last_sent_message = await _send_long(
                    bot,
                    user_id,
                    rendered_result_html,
                    parse_mode="HTML",
                    include_finish_markup=True,
                    reply_markup_override=markup,
                )

            if crisis_detected_now:
                await send_crisis_contacts_if_active(bot, user_id, user_id)

            await state.set_state("UserStates:chatting")
            update_payload = {"current_topic_slug": topic_slug, "dialogue_id": effective_did}
            if isinstance(getattr(last_sent_message, "message_id", None), int):
                update_payload["ai_last_response_message_id"] = last_sent_message.message_id
            await state.update_data(**update_payload)
            return

        await _send_long(
            bot,
            user_id,
            rendered_result_html,
            parse_mode="HTML",
            include_finish_markup=True,
        )
        if crisis_detected_now:
            await send_crisis_contacts_if_active(bot, user_id, user_id)

        await state.set_state("UserStates:chatting")
    finally:
        if claimed_attempt_id is not None:
            _IN_FLIGHT_FINISH_ATTEMPTS.discard(claimed_attempt_id)
        if not completed_committed and (claimed_attempt_id is not None or claimed_session_only):
            try:
                async with async_session_maker() as rollback_session:
                    if claimed_attempt_id is not None:
                        rollback_vals: dict[str, Any] = {"status": "in_progress"}
                        if answers:
                            rollback_vals["answers"] = serialize_answers(answers)
                        await rollback_session.execute(
                            update(TestAttempt)
                            .where(TestAttempt.id == claimed_attempt_id, TestAttempt.status == "completing")
                            .values(**rollback_vals)
                        )
                    elif claimed_session_only:
                        await rollback_session.execute(
                            update(TestSession)
                            .where(TestSession.user_id == user_id, TestSession.is_finished == True)
                            .values(is_finished=False)
                        )
                    await rollback_session.commit()
            except Exception:
                logger.exception("Failed to release completing claim for user_id=%s", user_id)
        await _dismiss_loading()


@router.callback_query(UniversalTestStates.answering, F.data.startswith("test_opt_"))
async def answer_test_option(callback: CallbackQuery, state: FSMContext, bot: Bot):
    user_id = callback.from_user.id
    async with get_user_chat_lock(user_id):
        try:
            next_index, total, answers = await _save_answer(user_id, callback.data, is_text=False)
        except ValueError as exc:
            can_resume = False
            resume_answers: list[dict] = []
            async with async_session_maker() as resume_session:
                can_resume, resume_answers = await _get_pending_completion_answers(resume_session, user_id)
                if can_resume:
                    await resume_session.commit()
            if can_resume:
                await callback.answer("Завершаю обработку ответов…")
                await _finish_test(bot, user_id, state, resume_answers)
                return
            await callback.answer(str(exc), show_alert=True)
            return
        await callback.answer()
        try:
            await callback.message.edit_reply_markup(reply_markup=None)
        except TelegramBadRequest:
            pass
        if next_index < total:
            await _send_question(bot, user_id, next_index, state=state)
        else:
            await _finish_test(bot, user_id, state, answers)


@router.callback_query(UniversalTestStates.answering, F.data == "test_exit")
async def exit_universal_test(callback: CallbackQuery, state: FSMContext, bot: Bot):
    """Leave a questionnaire while keeping its persisted answers resumable."""
    user_id = callback.from_user.id
    async with async_session_maker() as session:
        test_session = await session.get(TestSession, user_id)
        if test_session and test_session.attempt_id:
            attempt = await session.get(TestAttempt, test_session.attempt_id)
            if attempt and attempt.status == "in_progress":
                attempt.answers = test_session.answers or "[]"
                await session.commit()

    await state.clear()
    await callback.answer()
    from handlers import send_main_menu
    await send_main_menu(callback, bot=bot)


@router.callback_query(F.data.startswith("test_opt_"))
async def answer_test_option_recovery(callback: CallbackQuery, state: FSMContext, bot: Bot):
    """Fallback recovery handler when a user clicks a test option button after FSM loss/restart."""
    user_id = callback.from_user.id
    async with async_session_maker() as session:
        test_session = await session.get(TestSession, user_id)
    if not test_session:
        await callback.answer("Тест уже завершён или сессия устарела.", show_alert=True)
        try:
            await callback.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
        return
    await state.set_state(UniversalTestStates.answering)
    await answer_test_option(callback, state, bot)


@router.callback_query(F.data == "test_exit")
async def exit_universal_test_recovery(callback: CallbackQuery, state: FSMContext, bot: Bot):
    """Fallback recovery handler when a user clicks test_exit outside UniversalTestStates.answering."""
    await exit_universal_test(callback, state, bot)


@router.message(UniversalTestStates.answering, F.text, ~F.text.startswith("/"))
async def answer_test_text(message: Message, state: FSMContext, bot: Bot):
    from crisis_safety import handle_incoming_crisis_message
    user_id = message.from_user.id
    if await handle_incoming_crisis_message(
        bot,
        user_id=user_id,
        chat_id=message.chat.id if getattr(message, "chat", None) else user_id,
        user_text=message.text,
        state=state,
        scope="main",
        alert_metadata={"entry": "universal_test_answer"},
        from_user=message.from_user,
        message_id=getattr(message, "message_id", None),
    ):
        return
    async with get_user_chat_lock(user_id):
        try:
            next_index, total, answers = await _save_answer(user_id, message.text, is_text=True)
        except ValueError as exc:
            can_resume = False
            resume_answers: list[dict] = []
            async with async_session_maker() as resume_session:
                can_resume, resume_answers = await _get_pending_completion_answers(resume_session, user_id)
                if can_resume:
                    await resume_session.commit()
            if can_resume:
                await _finish_test(bot, user_id, state, resume_answers)
                return
            await message.answer(str(exc))
            return
        if next_index < total:
            await _send_question(bot, user_id, next_index, state=state)
        else:
            await _finish_test(bot, user_id, state, answers)


@router.message(Command("test"))
async def preview_test(message: Message, state: FSMContext, bot: Bot):
    if not await _is_admin(message.from_user.id):
        await message.answer("⛔️ Доступ запрещён.")
        return
    await start_universal_test(bot, message.from_user.id, state, purpose="preview", admin_preview=True)


def _mode_label(mode: str) -> str:
    return {"all": "все вопросы и ответы", "selected": "только выбранные переменные", "formulas": "только результаты формул"}.get(mode, mode)


async def _show_admin_menu(event: CallbackQuery | Message) -> None:
    async with async_session_maker() as session:
        config = await _config(session)
        count = await session.scalar(select(func.count(TestQuestion.id))) or 0
        formulas = json_loads(config.formulas_json, [])
    text = (
        "<b>Универсальная система тестов</b>\n\n"
        f"Статус: <b>{'включена' if config.is_enabled else 'выключена'}</b>\n"
        f"Вопросов: <b>{count}</b>\n"
        f"Прогресс: <b>{'да' if config.show_progress else 'нет'}</b>\n"
        f"Формулы: <b>{'включены' if config.formulas_enabled else 'выключены'}</b> ({len(formulas)})\n"
        f"Отдельная интерпретация: <b>{'да' if config.separate_result_prompt_enabled else 'нет'}</b>\n"
        f"Передавать: <b>{html.escape(_mode_label(config.interpretation_input_mode))}</b>\n\n"
        "Команда запуска из ответа ИИ: <code>[START_TEST]</code>"
    )
    markup = kb.admin_test_system_keyboard(config, bool(formulas), count)
    if isinstance(event, CallbackQuery):
        await event.answer()
        try:
            await event.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
        except TelegramBadRequest:
            await event.message.answer(text, reply_markup=markup, parse_mode="HTML")
    else:
        await event.answer(text, reply_markup=markup, parse_mode="HTML")


@router.callback_query(F.data == "admin_test_system")
async def admin_test_menu(callback: CallbackQuery):
    if not await _is_admin(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await _show_admin_menu(callback)


async def _toggle(callback: CallbackQuery, attr: str) -> None:
    if not await _is_admin(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    async with async_session_maker() as session:
        config = await _config(session)
        if attr == "formulas_enabled" and not config.formulas_json:
            await callback.answer("Сначала загрузите формулы.", show_alert=True)
            return
        if attr == "separate_result_prompt_enabled" and not config.result_system_prompt:
            await callback.answer("Сначала задайте отдельный промпт.", show_alert=True)
            return
        setattr(config, attr, not bool(getattr(config, attr)))
        if attr == "formulas_enabled" and not config.formulas_enabled and config.interpretation_input_mode == "formulas":
            config.interpretation_input_mode = "all"
        await session.commit()
    await _show_admin_menu(callback)


@router.callback_query(F.data == "admin_test_toggle_enabled")
async def toggle_enabled(callback: CallbackQuery):
    await _toggle(callback, "is_enabled")


@router.callback_query(F.data == "admin_test_toggle_progress")
async def toggle_progress(callback: CallbackQuery):
    await _toggle(callback, "show_progress")


@router.callback_query(F.data == "admin_test_toggle_formulas")
async def toggle_formulas(callback: CallbackQuery):
    await _toggle(callback, "formulas_enabled")


@router.callback_query(F.data == "admin_test_toggle_separate")
async def toggle_separate(callback: CallbackQuery):
    await _toggle(callback, "separate_result_prompt_enabled")


@router.callback_query(F.data == "admin_test_cycle_mode")
async def cycle_mode(callback: CallbackQuery):
    if not await _is_admin(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    async with async_session_maker() as session:
        config = await _config(session)
        modes = ["all", "selected"] + (["formulas"] if config.formulas_json else [])
        current = modes.index(config.interpretation_input_mode) if config.interpretation_input_mode in modes else 0
        config.interpretation_input_mode = modes[(current + 1) % len(modes)]
        await session.commit()
    await _show_admin_menu(callback)


async def _ask_for_file(callback: CallbackQuery, state: FSMContext, target_state: State, title: str) -> None:
    if not await _is_admin(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await callback.answer()
    await state.set_state(target_state)
    await callback.message.answer(
        f"Отправьте {title}. Поддерживаются <b>.xlsx</b>, <b>.csv</b> и <b>.txt</b>. "
        "Данные заменятся только после полной проверки.",
        reply_markup=kb.admin_test_cancel_keyboard(),
        parse_mode="HTML",
    )


@router.callback_query(F.data == "admin_test_upload_questions")
async def ask_questions(callback: CallbackQuery, state: FSMContext):
    await _ask_for_file(callback, state, TestAdminStates.upload_questions, "файл с вопросами")


@router.callback_query(F.data == "admin_test_upload_formulas")
async def ask_formulas(callback: CallbackQuery, state: FSMContext):
    await _ask_for_file(callback, state, TestAdminStates.upload_formulas, "файл с формулами")


async def _download_document(message: Message, bot: Bot) -> tuple[io.BytesIO, str]:
    if not message.document:
        raise ValueError("Отправьте файл документом.")
    filename = message.document.file_name or "upload"
    extension = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    if extension not in {"xlsx", "csv", "txt"}:
        raise ValueError("Поддерживаются только .xlsx, .csv и .txt.")
    buffer = io.BytesIO()
    await bot.download(message.document, destination=buffer)
    buffer.seek(0)
    return buffer, filename


def _question_preview(data: dict):
    return type("QuestionPreview", (), data)()


@router.message(TestAdminStates.upload_questions, F.document | (F.text & ~F.text.startswith("/")))
async def receive_questions(message: Message, state: FSMContext, bot: Bot):
    if not await _is_admin(message.from_user.id):
        await state.clear()
        await message.answer("⛔️ Доступ запрещён.")
        return
    try:
        source, filename = await _download_document(message, bot)
        parsed = await parse_questions_file(source, filename)
        rows, formulas = parsed["questions"], parsed["formulas"]
        if not rows:
            raise ValueError("В файле не найдено ни одного вопроса.")
        async with async_session_maker() as session:
            state_data = await state.get_data()
            target_set_id = state_data.get("test_set_id", 1)
            target_ts = await _get_test_set(session, target_set_id)
            config = await _config(session)

            previews = [_question_preview(row) for row in rows]
            errors = validate_test_definition(previews, formulas)
            if errors:
                raise ValueError("\n".join(errors[:12]))
            old_formulas_disabled = False
            current_formulas_json = target_ts.formulas_json if target_ts else config.formulas_json
            if not formulas:
                old_formulas = json_loads(current_formulas_json, [])
                old_formulas_disabled = bool(old_formulas and validate_test_definition(previews, old_formulas))
            await session.execute(delete(TestQuestion).where(TestQuestion.test_set_id == target_set_id))
            session.add_all([TestQuestion(sort_order=index, test_set_id=target_set_id, **row) for index, row in enumerate(rows)])
            if target_ts:
                if formulas:
                    target_ts.formulas_json = json_dumps(formulas)
                    target_ts.formulas_enabled = True
                elif old_formulas_disabled:
                    target_ts.formulas_enabled = False
                    if target_ts.interpretation_input_mode == "formulas":
                        target_ts.interpretation_input_mode = "all"
            await session.commit()
        await state.clear()
        result = f"Загружено вопросов: {len(rows)}. Формул в этом файле: {len(formulas)}."
        if old_formulas_disabled:
            result += " Старые формулы несовместимы с новыми вопросами и поэтому выключены."
        await message.answer(result)
        await _show_admin_menu(message)
    except Exception as exc:
        await message.answer(
            f"Файл не принят:\n{html.escape(str(exc))}",
            reply_markup=kb.admin_test_cancel_keyboard(),
            parse_mode="HTML",
        )


@router.message(TestAdminStates.upload_formulas, F.document | (F.text & ~F.text.startswith("/")))
async def receive_formulas(message: Message, state: FSMContext, bot: Bot):
    if not await _is_admin(message.from_user.id):
        await state.clear()
        await message.answer("⛔️ Доступ запрещён.")
        return
    try:
        source, filename = await _download_document(message, bot)
        formulas = await parse_formulas_file(source, filename)
        if not formulas:
            raise ValueError("В файле не найдено ни одной формулы.")
        async with async_session_maker() as session:
            state_data = await state.get_data()
            target_set_id = state_data.get("test_set_id", 1)
            target_ts = await _get_test_set(session, target_set_id)
            config = await _config(session)
            questions = await _questions(session, target_set_id)
            errors = validate_test_definition(questions, formulas)
            if errors:
                raise ValueError("\n".join(errors[:12]))
            if target_ts:
                target_ts.formulas_json = json_dumps(formulas)
                target_ts.formulas_enabled = True
            await session.commit()
        await state.clear()
        await message.answer(f"Загружено и включено формул: {len(formulas)}.")
        await _show_admin_menu(message)
    except Exception as exc:
        await message.answer(
            f"Файл не принят:\n{html.escape(str(exc))}",
            reply_markup=kb.admin_test_cancel_keyboard(),
            parse_mode="HTML",
        )


@router.callback_query(F.data == "admin_test_set_prompt")
async def ask_result_prompt(callback: CallbackQuery, state: FSMContext):
    if not await _is_admin(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await callback.answer()
    await state.set_state(TestAdminStates.set_result_prompt)
    await callback.message.answer(
        "Отправьте текст отдельного системного промпта или файл .txt/.md.",
        reply_markup=kb.admin_test_cancel_keyboard(),
    )


@router.message(TestAdminStates.set_result_prompt, F.document | (F.text & ~F.text.startswith("/")))
async def receive_result_prompt(message: Message, state: FSMContext, bot: Bot):
    if not await _is_admin(message.from_user.id):
        await state.clear()
        await message.answer("⛔️ Доступ запрещён.")
        return
    prompt = (message.text or "").strip()
    if message.document:
        filename = message.document.file_name or ""
        if not filename.lower().endswith((".txt", ".md")):
            await message.answer("Для промпта поддерживаются только .txt и .md.")
            return
        buffer = io.BytesIO()
        await bot.download(message.document, destination=buffer)
        try:
            prompt = buffer.getvalue().decode("utf-8-sig").strip()
        except UnicodeDecodeError:
            prompt = buffer.getvalue().decode("cp1251").strip()
    if not prompt:
        await message.answer("Промпт пуст. Отправьте текст или файл.")
        return
    async with async_session_maker() as session:
        config = await _config(session)
        config.result_system_prompt = prompt
        config.separate_result_prompt_enabled = True
        await session.commit()
    await state.clear()
    await message.answer("Отдельный промпт сохранён и включён.")
    await _show_admin_menu(message)


@router.callback_query(F.data == "admin_test_set_selected")
async def ask_selected(callback: CallbackQuery, state: FSMContext):
    if not await _is_admin(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await callback.answer()
    async with async_session_maker() as session:
        questions = await _questions(session)
    variables = ", ".join((q.variable_name or f"answer_{i + 1:02d}") for i, q in enumerate(questions))
    await state.set_state(TestAdminStates.set_selected_variables)
    await callback.message.answer(
        "Отправьте через запятую переменные, которые нужно передавать в интерпретацию.\n\n"
        f"Доступны: <code>{html.escape(variables)}</code>",
        reply_markup=kb.admin_test_cancel_keyboard(),
        parse_mode="HTML",
    )


@router.message(TestAdminStates.set_selected_variables, F.text, ~F.text.startswith("/"))
async def receive_selected(message: Message, state: FSMContext):
    if not await _is_admin(message.from_user.id):
        await state.clear()
        await message.answer("⛔️ Доступ запрещён.")
        return
    requested = [item.strip() for item in re.split(r"[,;\n]", message.text) if item.strip()]
    async with async_session_maker() as session:
        config = await _config(session)
        questions = await _questions(session)
        available = {(q.variable_name or f"answer_{i + 1:02d}") for i, q in enumerate(questions)}
        unknown = [item for item in requested if item not in available]
        if unknown:
            await message.answer("Неизвестные переменные: " + ", ".join(unknown))
            return
        config.interpretation_selected_variables = json_dumps(requested)
        config.interpretation_input_mode = "selected"
        await session.commit()
    await state.clear()
    await message.answer("Список переменных сохранён.")
    await _show_admin_menu(message)


@router.callback_query(F.data == "admin_test_preview")
async def admin_preview(callback: CallbackQuery, state: FSMContext, bot: Bot):
    if not await _is_admin(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await callback.answer()
    await start_universal_test(bot, callback.from_user.id, state, purpose="preview", admin_preview=True)


@router.callback_query(F.data == "admin_test_cancel")
async def cancel_admin_test_action(callback: CallbackQuery, state: FSMContext):
    if not await _is_admin(callback.from_user.id):
        await state.clear()
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await state.clear()
    await _show_admin_menu(callback)


@router.callback_query(F.data == "admin_test_template")
async def download_template(callback: CallbackQuery):
    if not await _is_admin(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await callback.answer()
    content = (
        "Номер вопроса|Вопрос|Комментарий|Имя переменной|Свой ответ|Вывод кнопок|Вариант ответа 1|Вариант ответа 2|Числовое значение 1|Числовое значение 2\n"
        "1|Насколько вы довольны своим состоянием?||state_score||1|Низко|Высоко|1|2\n"
        "2|Опишите своё состояние|Можно ответить несколькими предложениями|state_text|ДА|||||\n"
        "[FORMULAS]\n"
        "Переменная|Формула\n"
        "total_score|state_score\n"
    ).encode("utf-8-sig")
    await callback.message.answer_document(
        BufferedInputFile(content, filename="test_template.csv"),
        caption="Шаблон теста. Формулы можно оставить в этом файле или загрузить отдельно.",
    )


from admin_roles import install_admin_router_guards as _install_admin_router_guards

_install_admin_router_guards(router)
