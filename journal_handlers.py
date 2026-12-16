import asyncio
import html
import json
import logging
import re
import uuid
from datetime import timedelta
from typing import Any, Optional
from weakref import WeakValueDictionary

from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import selectinload

from database import (
    Content,
    JournalAiOperation,
    JournalAnswer,
    JournalEntry,
    JournalQuestion,
    JournalSettings,
    Message as DBMessage,
    PaymentConfig,
    QuickNote,
    Topic,
    User,
    async_session_maker,
)
from handlers import check_and_request_ai_disclaimer, check_paid_access, has_paid_access_silent, send_smart_content
from crisis_safety import crisis_was_detected_in_turn, send_crisis_contacts_if_active
from journal_keyboards import (
    journal_completed_today_keyboard,
    journal_dynamics_menu_keyboard,
    journal_entry_keyboard,
    journal_entry_detail_keyboard,
    journal_history_list_keyboard,
    journal_in_progress_keyboard,
    journal_menu_keyboard,
    journal_question_keyboard,
    journal_reminder_time_keyboard,
    journal_snooze_menu_keyboard,
    quick_note_ai_error_keyboard,
    quick_note_ai_result_keyboard,
    quick_note_detail_keyboard,
    quick_note_input_keyboard,
    quick_note_saved_keyboard,
    quick_notes_keyboard,
    configured_journal_entry_keyboard,
    configured_journal_menu_keyboard,
    configured_journal_question_keyboard,
)
from journal_service import (
    build_questions_snapshot,
    execute_transaction_a,
    get_journal_stats,
    get_or_create_journal_settings,
)
from md_utils import markdown_to_html, split_html_message, strip_telegram_html
from time_utils import msk_now, user_local_date
from universal_tests import QUESTION_TYPE_SCALE, QUESTION_TYPE_TEXT, normalize_question_type
from worker_supervisor import spawn_background_task

logger = logging.getLogger("journal_handlers")
_quick_note_save_locks: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()
_quick_note_msg_locks: WeakValueDictionary[tuple[int, int], asyncio.Lock] = WeakValueDictionary()
_quick_note_handoff_locks: WeakValueDictionary[tuple[int, int], asyncio.Lock] = WeakValueDictionary()
_QUICK_NOTE_PAGE_SIZE = 10


def _get_weak_lock(store: WeakValueDictionary, key: Any) -> asyncio.Lock:
    lock = store.get(key)
    if lock is None:
        lock = asyncio.Lock()
        store[key] = lock
    return lock


def format_days_ru(days: int) -> str:
    n = abs(int(days))
    rem100 = n % 100
    rem10 = n % 10
    if 11 <= rem100 <= 19:
        form = "дней"
    elif rem10 == 1:
        form = "день"
    elif 2 <= rem10 <= 4:
        form = "дня"
    else:
        form = "дней"
    return f"{days} {form}"

router = Router(name="journal")


class JournalStates(StatesGroup):
    answering_question = State()
    setting_reminder_time = State()
    quick_note_input = State()


def _snapshot_question(snapshot: list[dict[str, Any]], position: int) -> dict[str, Any] | None:
    return next((item for item in snapshot if item.get("position") == position), None)


def _journal_question_text(question: dict[str, Any], position: int, total: int) -> str:
    lines = [f"📔 <b>Вопрос {position} из {total}</b>", "", html.escape(question.get("text", ""))]
    question_type = normalize_question_type(question.get("question_type"), QUESTION_TYPE_TEXT)
    options = question.get("options") or []
    if question_type == QUESTION_TYPE_TEXT:
        lines.extend(["", "Напиши свой ответ сообщением."])
    elif question.get("allow_custom_answer"):
        lines.extend(["", "Напиши свой ответ или выбери вариант ниже."])
    elif options:
        lines.extend(["", "Выбери один вариант ниже."])
    return "\n".join(lines)


def _is_media_message(msg: Any) -> bool:
    if msg is None:
        return False
    ct = getattr(msg, "content_type", None)
    if isinstance(ct, str) and ct.lower() != "text":
        return True
    if "text" in getattr(msg, "__dict__", {}) and msg.text is None:
        return True
    return False


def _parse_int_part(parts: list[str], index: int, *, default: int | None = None) -> int | None:
    if index >= len(parts):
        return default
    try:
        return int(parts[index])
    except (TypeError, ValueError):
        return default


def _format_journal_summary_html(
    entry: JournalEntry,
    *,
    header: str | None = None,
) -> str:
    """Format daily summary with safe Markdown->HTML conversion (escaping raw HTML tags) and deduplicated sections."""
    summary_raw = (entry.summary_text or "").strip()
    enc_raw = (entry.encouraging_message or "").strip()
    focus_raw = (entry.tomorrow_focus or "").strip()

    title = header or f"📔 <b>Итог дня ({entry.reflection_date})</b>"
    parts = [f"{title}\n\n{markdown_to_html(summary_raw, preserve_existing_html=False)}"]
    if enc_raw and enc_raw not in summary_raw:
        parts.append(f"💌 <b>Поддержка:</b>\n{markdown_to_html(enc_raw, preserve_existing_html=False)}")
    if focus_raw and focus_raw not in summary_raw:
        parts.append(f"🎯 <b>Фокус на завтра:</b>\n{markdown_to_html(focus_raw, preserve_existing_html=False)}")
    return "\n\n".join(parts)


async def _safe_send_chunk(
    bot: Bot,
    chat_id: int,
    chunk: str,
    *,
    reply_markup: Any = None,
    parse_mode: str | None = "HTML",
    edit_message: Any = None,
) -> Any:
    """Edit text message when possible; gracefully fall back to bot.send_message on media/edit errors or HTML parse errors."""
    edit_kwargs: dict[str, Any] = {}
    if reply_markup is not None:
        edit_kwargs["reply_markup"] = reply_markup
    if parse_mode is not None:
        edit_kwargs["parse_mode"] = parse_mode

    plain_edit_kwargs: dict[str, Any] = {}
    if reply_markup is not None:
        plain_edit_kwargs["reply_markup"] = reply_markup

    can_edit = edit_message is not None and not _is_media_message(edit_message) and hasattr(edit_message, "edit_text")
    if can_edit:
        try:
            return await edit_message.edit_text(chunk, **edit_kwargs)
        except TelegramBadRequest as exc:
            low = str(exc).lower()
            if "message is not modified" in low:
                return edit_message
            if parse_mode == "HTML" and "can't parse entities" in low:
                plain_chunk = strip_telegram_html(chunk)
                try:
                    return await edit_message.edit_text(plain_chunk, **plain_edit_kwargs)
                except TelegramBadRequest as plain_exc:
                    if "message is not modified" in str(plain_exc).lower():
                        return edit_message
                    return await bot.send_message(chat_id=chat_id, text=plain_chunk, **plain_edit_kwargs)
            try:
                return await bot.send_message(chat_id=chat_id, text=chunk, **edit_kwargs)
            except TelegramBadRequest as send_exc:
                if parse_mode == "HTML" and "can't parse entities" in str(send_exc).lower():
                    return await bot.send_message(chat_id=chat_id, text=strip_telegram_html(chunk), **plain_edit_kwargs)
                raise

    try:
        return await bot.send_message(chat_id=chat_id, text=chunk, **edit_kwargs)
    except TelegramBadRequest as exc:
        if parse_mode == "HTML" and "can't parse entities" in str(exc).lower():
            return await bot.send_message(chat_id=chat_id, text=strip_telegram_html(chunk), **plain_edit_kwargs)
        raise


async def _safe_edit_or_send_journal(
    event: Any,
    bot: Bot,
    text: str,
    *,
    reply_markup: Any = None,
    parse_mode: str | None = "HTML",
    send_new_message: bool = False,
) -> None:
    """Safely render journal text of any length (splitting >4000 chars) on both text and media callback messages."""
    is_cb = isinstance(event, CallbackQuery) or (hasattr(event, "data") and hasattr(event, "message"))
    chat_id = event.message.chat.id if is_cb else event.chat.id
    edit_msg = event.message if (is_cb and not send_new_message) else None

    if len(text) > 4000:
        if parse_mode == "HTML":
            chunks = split_html_message(text, 4000) or [text[:4000]]
        else:
            chunks = [text[i:i + 4000] for i in range(0, len(text), 4000)] or [text]
    else:
        chunks = [text]

    for idx, chunk in enumerate(chunks):
        chunk_markup = reply_markup if idx == len(chunks) - 1 else None
        await _safe_send_chunk(
            bot,
            chat_id,
            chunk,
            reply_markup=chunk_markup,
            parse_mode=parse_mode,
            edit_message=edit_msg if idx == 0 else None,
        )


async def _send_journal_question(
    bot: Bot,
    chat_id: int,
    state: FSMContext,
    entry_id: int,
    question: dict[str, Any],
    total: int,
    *,
    edit_message: Any = None,
) -> None:
    position = int(question["position"])
    await state.set_state(JournalStates.answering_question)
    await state.update_data(entry_id=entry_id, position=position, total=total)
    text_msg = _journal_question_text(question, position, total)
    markup = await configured_journal_question_keyboard(entry_id, position, question)
    await _safe_send_chunk(
        bot,
        chat_id,
        text_msg,
        reply_markup=markup,
        parse_mode="HTML",
        edit_message=edit_message,
    )


async def _persist_journal_answer(
    entry_id: int,
    user_id: int,
    position: int,
    answer_text: str = "",
    *,
    is_skipped: bool = False,
) -> tuple[bool, dict[str, Any] | None, dict[str, Any] | None]:
    """Persist one answer or skip and return completion plus the next snapshot item."""
    async with async_session_maker() as session:
        entry = await session.get(JournalEntry, entry_id)
        if not entry or entry.user_id != user_id:
            raise ValueError("Ошибка доступа к записи.")
        if entry.status == "completed":
            return True, None, {"already_completed": True}

        snapshot = json.loads(entry.questions_snapshot_json or "[]")
        current_question = _snapshot_question(snapshot, position)
        if not current_question:
            raise ValueError("Вопрос больше не найден в сохранённой версии дневника.")

        qid = current_question.get("question_id")
        valid_qid = qid if qid and await session.get(JournalQuestion, qid) else None
        answer = JournalAnswer(
            entry_id=entry_id,
            question_id=valid_qid,
            position=position,
            question_text_snapshot=current_question.get("text", ""),
            answer_text="" if is_skipped else answer_text.strip(),
            is_skipped=is_skipped,
        )
        try:
            async with session.begin_nested():
                session.add(answer)
                await session.flush()
        except IntegrityError:
            pass

        persisted_positions = set((await session.scalars(
            select(JournalAnswer.position).where(JournalAnswer.entry_id == entry_id)
        )).all())
        next_question = next(
            (item for item in snapshot if item.get("position") not in persisted_positions),
            None,
        )
        if next_question is None:
            result = await execute_transaction_a(session, entry_id=entry_id, user_id=user_id)
            return True, None, result

        await session.commit()
        return False, next_question, None


async def _continue_after_journal_answer(
    message: Any,
    state: FSMContext,
    bot: Bot,
    entry_id: int,
    user_id: int,
    position: int,
    answer_text: str = "",
    *,
    is_skipped: bool = False,
) -> None:
    completed, next_question, result = await _persist_journal_answer(
        entry_id,
        user_id,
        position,
        answer_text,
        is_skipped=is_skipped,
    )
    if (result or {}).get("already_completed"):
        await state.clear()
        await message.answer(
            "✅ Эта рефлексия уже завершена.",
            reply_markup=journal_completed_today_keyboard(entry_id),
        )
        return
    if not completed:
        await _send_journal_question(
            bot,
            message.chat.id,
            state,
            entry_id,
            next_question,
            int((await state.get_data()).get("total", 1)),
        )
        return

    await state.clear()
    points = (result or {}).get("points_awarded", 0)
    reward_granted = (result or {}).get("reward_granted", False)
    celebration_msg = (
        "✨ <b>Рефлексия на сегодня успешно завершена!</b>\n\n"
        f"⭐️ Начислено баллов: +{points}\n"
    )
    if reward_granted:
        celebration_msg += (
            "\n🎉 <b>Поздравляем! Ты завершил(а) 21 день рефлексии!</b>\n"
            "🎁 Тебе начислено <b>+7 дней подписки</b> в подарок!\n"
        )
    celebration_msg += "\n⏳ <i>Формирую бережный персональный итог дня...</i>"
    await message.answer(celebration_msg, parse_mode="HTML")
    spawn_background_task(
        run_journal_summary_and_update(entry_id, user_id, message.chat.id, bot),
        name=f"journal_summary:{entry_id}",
        bot=bot,
    )


async def show_journal_menu(
    event: Any,
    bot: Bot,
    send_new_message: bool = False,
    show_stats: bool = False,
) -> None:
    """Render the main Journal menu with current streak, progress, points, and day status."""
    user_id = event.from_user.id
    chat_id = event.message.chat.id if isinstance(event, CallbackQuery) else event.chat.id

    async with async_session_maker() as session:
        if not show_stats:
            content_intro = await session.get(Content, "journal_intro", options=[selectinload(Content.media)])
            intro_media = content_intro.media if content_intro and content_intro.media else None
            intro_text = content_intro.text_content if content_intro and content_intro.text_content else None
            if intro_text or intro_media:
                await send_smart_content(
                    event,
                    intro_text or "📔 Дневник саморефлексии",
                    intro_media,
                    reply_markup=await configured_journal_entry_keyboard(),
                    bot=bot,
                )
                return

        # Load journal_video content slot if configured
        content_video = await session.get(Content, "journal_video", options=[selectinload(Content.media)])
        video_media = content_video.media if (content_video and content_video.media) else None
        has_video = bool(video_media)

        stats = await get_journal_stats(session, user_id)
        user = await session.get(User, user_id)
        today = user_local_date(getattr(user, "habit_timezone", None) if user else None)

        today_entry = await session.scalar(
            select(JournalEntry).where(
                JournalEntry.user_id == user_id,
                JournalEntry.reflection_date == today,
            )
        )

        has_in_progress = False
        in_progress_id = None
        is_today_completed = False
        completed_id = None

        if today_entry:
            if today_entry.status == "completed":
                is_today_completed = True
                completed_id = today_entry.id
                day_status_line = "✅ Сегодняшняя рефлексия уже пройдена."
            else:
                has_in_progress = True
                in_progress_id = today_entry.id
                snapshot = json.loads(today_entry.questions_snapshot_json or "[]")
                answers_cnt = len((await session.scalars(select(JournalAnswer).where(JournalAnswer.entry_id == today_entry.id))).all())
                total = len(snapshot)
                day_status_line = f"⏳ Рефлексия начата (отвечено на {answers_cnt} из {total})."
        else:
            day_status_line = "✨ Сегодняшняя рефлексия ещё не начата."

        text_msg = (
            "📔 <b>Дневник саморефлексии</b>\n\n"
            f"🔥 Текущая серия: {stats['streak']} дн.\n"
            f"🎯 21 день: {stats['target_progress']}/{stats['target_days']}\n"
            f"⭐️ Баллы: {stats['points']}\n"
            f"⏰ Напоминание: {stats['reminder_str']}\n\n"
            f"{day_status_line}"
        )

        kb = await configured_journal_menu_keyboard(
            has_in_progress=has_in_progress,
            in_progress_id=in_progress_id,
            is_today_completed=is_today_completed,
            completed_id=completed_id,
            has_video=has_video,
        )

    await send_smart_content(event, text_msg, video_media, reply_markup=kb, bot=bot)


@router.callback_query(F.data == "journal_open_stats")
async def cb_journal_open_stats(callback: CallbackQuery, bot: Bot) -> None:
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return
    await show_journal_menu(callback, bot, show_stats=True)
    await callback.answer()


@router.callback_query(F.data == "mode_journal")
async def cb_mode_journal(
    callback: CallbackQuery,
    bot: Bot,
    state: FSMContext | None = None,
) -> None:
    """Root entry point for Journal feature."""
    if state is not None:
        await state.clear()
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    chat_id = callback.message.chat.id
    if not await check_and_request_ai_disclaimer(bot, callback.from_user.id, chat_id, flow_type="journal"):
        await callback.answer()
        return

    await show_journal_menu(callback, bot)
    await callback.answer()


def _quick_note_page_from_callback(data: str) -> int:
    try:
        return max(0, int(data.rsplit(":", 1)[1]))
    except (TypeError, ValueError):
        return 0


async def _render_quick_notes(
    target: Any,
    bot: Bot,
    page: int = 0,
    *,
    notice: str | None = None,
) -> None:
    user_id = target.from_user.id
    async with async_session_maker() as session:
        total_count = await session.scalar(
            select(func.count(QuickNote.id)).where(QuickNote.user_id == user_id)
        ) or 0
        total_pages = max(1, (total_count + _QUICK_NOTE_PAGE_SIZE - 1) // _QUICK_NOTE_PAGE_SIZE)
        page = max(0, min(int(page or 0), total_pages - 1))
        notes = (await session.scalars(
            select(QuickNote)
            .where(QuickNote.user_id == user_id)
            .order_by(QuickNote.created_at.desc(), QuickNote.id.desc())
            .offset(page * _QUICK_NOTE_PAGE_SIZE)
            .limit(_QUICK_NOTE_PAGE_SIZE)
        )).all()

    lines = []
    if notice:
        lines.extend([notice, ""])
    lines.extend([
        "📝 <b>Оперативные записи</b>",
        f"Страница {page + 1} из {total_pages}",
        "",
    ])
    if notes:
        lines.append("Выбери запись, чтобы открыть полный текст:")
        for note in notes:
            created_at = note.created_at.strftime("%d.%m.%Y %H:%M") if note.created_at else "дата неизвестна"
            preview = " ".join((note.text or "").split())
            if len(preview) > 120:
                preview = preview[:117] + "..."
            lines.append(f"• {html.escape(created_at)} — {html.escape(preview or 'Без текста')}")
    else:
        lines.append("Здесь можно сохранить мысль отдельно от ежедневного дневника, серии и наград.")

    markup = quick_notes_keyboard(page, total_pages, notes)
    is_callback = isinstance(target, CallbackQuery) or (
        hasattr(target, "data") and hasattr(target, "message")
    )
    if is_callback:
        await send_smart_content(target, "\n".join(lines), None, markup, bot=bot)
    else:
        await target.answer("\n".join(lines), parse_mode="HTML", reply_markup=markup)


@router.callback_query(F.data == "quick_notes")
@router.callback_query(F.data.startswith("quick_notes_page:"))
async def cb_quick_notes(
    callback: CallbackQuery,
    bot: Bot,
    state: FSMContext | None = None,
) -> None:
    if state is not None:
        await state.clear()
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return
    page = _quick_note_page_from_callback(callback.data) if ":" in callback.data else 0
    await _render_quick_notes(callback, bot, page)
    await callback.answer()


def _split_quick_note_text(text: str, limit: int = 3000) -> list[str]:
    text = text or ""
    if not text:
        return [""]

    chunks = []
    current = []
    current_size = 0
    for character in text:
        escaped_size = len(html.escape(character))
        if current and current_size + escaped_size > limit:
            chunks.append("".join(current))
            current = []
            current_size = 0
        current.append(character)
        current_size += escaped_size
    if current:
        chunks.append("".join(current))
    return chunks


@router.callback_query(F.data.startswith("quick_note_view:"))
async def cb_quick_note_view(
    callback: CallbackQuery,
    bot: Bot,
    state: FSMContext | None = None,
) -> None:
    if state is not None:
        await state.clear()
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    parts = callback.data.split(":")
    try:
        note_id = int(parts[1])
        page = max(0, int(parts[2])) if len(parts) > 2 else 0
    except (TypeError, ValueError):
        await callback.answer("Запись не найдена.", show_alert=True)
        return

    async with async_session_maker() as session:
        note = await session.scalar(
            select(QuickNote).where(
                QuickNote.id == note_id,
                QuickNote.user_id == callback.from_user.id,
            )
        )
    if note is None:
        await callback.answer("Запись не найдена или принадлежит другому пользователю.", show_alert=True)
        return

    created_at = note.created_at.strftime("%d.%m.%Y %H:%M") if note.created_at else "дата неизвестна"
    chunks = _split_quick_note_text(note.text)
    for index, chunk in enumerate(chunks):
        detail_text = (
            "📝 <b>Оперативная запись</b>\n"
            f"📅 <b>Дата и время:</b> {html.escape(created_at)}\n\n"
            f"{html.escape(chunk)}"
        )
        markup = quick_note_detail_keyboard(page, note_id=note.id) if index == len(chunks) - 1 else None
        if index == 0:
            await send_smart_content(callback, detail_text, None, markup, bot=bot)
        else:
            await bot.send_message(
                callback.message.chat.id,
                detail_text,
                parse_mode="HTML",
                reply_markup=markup,
            )
    await callback.answer()


@router.callback_query(F.data.startswith("quick_note_new"))
async def cb_quick_note_new(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return
    if await state.get_state() == JournalStates.quick_note_input.state:
        await callback.answer("Я уже жду текст записи.")
        return

    page = _quick_note_page_from_callback(callback.data) if ":" in callback.data else 0
    await state.set_state(JournalStates.quick_note_input)
    await state.update_data(
        quick_note_page=page,
        quick_note_operation_key=uuid.uuid4().hex,
    )
    await send_smart_content(
        callback,
        "📝 <b>Новая оперативная запись</b>\n\nНапиши одну мысль. Она сохранится отдельно от дневника, серии и наград.",
        None,
        quick_note_input_keyboard(page),
        bot=bot,
    )
    await callback.answer()


@router.callback_query(F.data.startswith("quick_note_cancel"))
async def cb_quick_note_cancel(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    data = await state.get_data()
    page = data.get("quick_note_page", _quick_note_page_from_callback(callback.data))
    await state.clear()
    await callback.answer("Запись отменена.")
    if await check_paid_access(callback, bot, topic_slug="journal"):
        await _render_quick_notes(callback, bot, page)


@router.message(JournalStates.quick_note_input, F.text, ~F.text.startswith("/"))
async def msg_quick_note_save(message: Message, state: FSMContext, bot: Bot) -> None:
    text = (message.text or "").strip()
    if not text:
        await message.answer("Запись не может быть пустой.")
        return

    user_id = message.from_user.id
    lock = _get_weak_lock(_quick_note_save_locks, user_id)
    async with lock:
        if await state.get_state() != JournalStates.quick_note_input.state:
            return

        # 1. MANDATORY: Crisis marker detection ALWAYS precedes any paywall / paid access check!
        from ai_integration import _apply_crisis_marker_protection, schedule_automation_events
        from crisis_safety import (
            _is_crisis_update_duplicate,
            _mark_crisis_update_handled,
            find_crisis_marker,
            get_crisis_marker_settings,
        )

        msg_id = getattr(message, "message_id", None)
        matched_crisis_phrase: str | None = None
        async with async_session_maker() as crisis_check_session:
            _, marker_enabled, markers = await get_crisis_marker_settings(crisis_check_session)
            if marker_enabled:
                matched_crisis_phrase = find_crisis_marker(text, markers)

        if matched_crisis_phrase:
            if _is_crisis_update_duplicate(message.chat.id, msg_id):
                await state.clear()
                return

            data = await state.get_data()
            operation_key = data.get("quick_note_operation_key")
            saved_note_id: int | None = None

            # Step 1a: Commit crisis flag & schedule authorized alert FIRST (never rolled back by paywall/note issues)
            async with async_session_maker() as crisis_session:
                user_row = await crisis_session.get(User, user_id)
                if user_row is None:
                    user_row = User(
                        id=user_id,
                        username=getattr(message.from_user, "username", None),
                        first_name=getattr(message.from_user, "first_name", None) or "Пользователь",
                        name=getattr(message.from_user, "first_name", None) or "Пользователь",
                    )
                    crisis_session.add(user_row)
                    await crisis_session.flush()

                crisis_was_detected_in_turn(user_id)
                newly_matched = await _apply_crisis_marker_protection(
                    crisis_session,
                    user_id=user_id,
                    user_text=text,
                    bot=bot,
                    dialogue_id=1,
                    scope="topic",
                    topic_slug="journal_note",
                    alert_metadata={"journal": "quick_note"},
                )
                crisis_was_detected_in_turn(user_id)
                await crisis_session.commit()
                if not newly_matched and bot is not None:
                    # Episode already active: dispatch idempotently (deduped if delivered, retries if failed)
                    schedule_automation_events(
                        bot,
                        user_id=user_id,
                        dialogue_id=1,
                        scope="topic",
                        topic_slug="journal_note",
                        events=("crisis_detected",),
                        metadata={
                            "journal": "quick_note",
                            "user_text": text,
                            "crisis_marker": matched_crisis_phrase,
                        },
                    )

            # Step 1b: Preserve note durability ONLY for users with valid paid access (silent check: zero paywall!)
            if operation_key:
                async with async_session_maker() as note_session:
                    if await has_paid_access_silent(note_session, user_id, topic_slug="journal"):
                        existing = await note_session.scalar(
                            select(QuickNote).where(QuickNote.operation_key == operation_key)
                        )
                        if existing is None:
                            note_obj = QuickNote(
                                user_id=user_id,
                                text=text,
                                operation_key=operation_key,
                            )
                            note_session.add(note_obj)
                            if await has_paid_access_silent(note_session, user_id, topic_slug="journal"):
                                try:
                                    await note_session.commit()
                                    existing = note_obj
                                except IntegrityError:
                                    await note_session.rollback()
                                    existing = await note_session.scalar(
                                        select(QuickNote).where(QuickNote.operation_key == operation_key)
                                    )
                            else:
                                await note_session.rollback()
                        if existing is not None:
                            saved_note_id = existing.id

            await state.clear()
            if saved_note_id is not None:
                await message.answer(
                    "✅ Запись сохранена.",
                    parse_mode="HTML",
                    reply_markup=None,
                )
            delivered = await send_crisis_contacts_if_active(
                bot,
                user_id,
                message.chat.id,
                allow_repeat_response=True,
            )
            if delivered:
                _mark_crisis_update_handled(message.chat.id, msg_id)
            return

        # 2. Non-crisis quick note: standard paid access & durability flow
        if not await check_paid_access(message, bot, topic_slug="journal"):
            await state.clear()
            return
        data = await state.get_data()
        operation_key = data.get("quick_note_operation_key")
        if not operation_key:
            await state.clear()
            return

        async with async_session_maker() as session:
            existing = await session.scalar(
                select(QuickNote).where(QuickNote.operation_key == operation_key)
            )
            if existing is None:
                note_obj = QuickNote(
                    user_id=user_id,
                    text=text,
                    operation_key=operation_key,
                )
                session.add(note_obj)
                if not await check_paid_access(message, bot, topic_slug="journal"):
                    await session.rollback()
                    await state.clear()
                    return
                try:
                    await session.commit()
                    existing = note_obj
                except IntegrityError:
                    await session.rollback()
                    existing = await session.scalar(
                        select(QuickNote).where(QuickNote.operation_key == operation_key)
                    )
                    if existing is None:
                        raise
            note_id = existing.id

        page = data.get("quick_note_page", 0)
        await state.clear()
        await message.answer(
            "✅ Запись сохранена.",
            parse_mode="HTML",
            reply_markup=quick_note_saved_keyboard(note_id, page),
        )


async def run_quick_note_ai_analysis(
    callback: CallbackQuery,
    bot: Bot,
    note_id: int,
    page: int = 0,
) -> None:
    user_id = callback.from_user.id
    chat_id = callback.message.chat.id

    async with async_session_maker() as session:
        topic_note = await session.scalar(select(Topic).where(Topic.slug == "journal_note"))
        user_row = await session.get(User, user_id)
        pay_cfg = await session.get(PaymentConfig, 1)
        already_paid_in_token_mode = False
        if (
            user_row
            and not user_row.is_blocked
            and pay_cfg
            and pay_cfg.mode == "token"
        ):
            succeeded_op = await session.scalar(
                select(JournalAiOperation.id)
                .where(
                    JournalAiOperation.user_id == user_id,
                    JournalAiOperation.operation_type == "quick_note_ai",
                    JournalAiOperation.operation_key.like(f"quick_note_ai:{note_id}:%"),
                    JournalAiOperation.status == "succeeded",
                )
                .limit(1)
            )
            already_paid_in_token_mode = succeeded_op is not None

    access_slug = "journal_note" if topic_note is not None else "journal"
    if not already_paid_in_token_mode:
        if not await check_paid_access(callback, bot, topic_slug=access_slug):
            return

    async with async_session_maker() as session:
        note = await session.scalar(
            select(QuickNote).where(
                QuickNote.id == note_id,
                QuickNote.user_id == user_id,
            )
        )
    if note is None:
        await callback.answer("Запись не найдена или принадлежит другому пользователю.", show_alert=True)
        return

    if not await check_and_request_ai_disclaimer(
        bot,
        user_id,
        chat_id,
        flow_type="quick_note_ai",
        payload={"note_id": note_id, "page": page},
    ):
        await callback.answer()
        return

    await callback.answer("⏳ Разбираю запись...")
    waiting = None
    try:
        waiting = await bot.send_message(chat_id, "⏳ Разбираю запись…")
    except Exception:
        waiting = None

    from ai_dialogue_service import allocate_global_dialogue_id
    from ai_integration import generate_journal_quick_note_analysis
    from handlers import send_safe_response
    import keyboards as main_kb

    crisis_was_detected_in_turn(user_id)
    try:
        res = await generate_journal_quick_note_analysis(
            note_id=note.id,
            user_id=user_id,
            chat_id=chat_id,
            bot=bot,
        )
    finally:
        if waiting is not None and getattr(waiting, "message_id", None) is not None:
            try:
                await bot.delete_message(chat_id, waiting.message_id)
            except Exception:
                pass

    if res.status == "already_running":
        return

    if res.status == "blocked":
        await bot.send_message(chat_id, res.text)
        return

    if res.status == "insufficient_tokens":
        await bot.send_message(chat_id, res.text, reply_markup=main_kb.token_alert_keyboard())
        return

    crisis_now = crisis_was_detected_in_turn(user_id)
    if not crisis_now:
        from crisis_safety import find_crisis_marker, get_crisis_marker_settings

        async with async_session_maker() as session:
            _, marker_enabled, markers = await get_crisis_marker_settings(session)
            if marker_enabled and find_crisis_marker(note.text, markers):
                user_row = await session.get(User, user_id)
                if user_row and user_row.crisis_detected_at:
                    crisis_now = True

    if res.status != "succeeded":
        await send_safe_response(
            chat_id,
            res.text or "⚠️ Не удалось разобрать запись. Попробуй повторить запрос позже.",
            bot,
            None if crisis_now else quick_note_ai_error_keyboard(note.id, page),
        )
        if crisis_now:
            await send_crisis_contacts_if_active(bot, user_id, chat_id)
        return

    asst_msg_id = await _ensure_quick_note_breakdown_message(
        user_id=user_id,
        note_id=note.id,
        note_text=note.text,
        ai_text=res.text,
    )

    reply_markup = None if crisis_now else quick_note_ai_result_keyboard(note.id, asst_msg_id)
    from handlers import _last_send_blocked, _last_send_delivered, _last_send_error
    _last_send_delivered.set(True)
    _last_send_blocked.set(False)
    _last_send_error.set(None)
    await send_safe_response(chat_id, res.text, bot, reply_markup)
    if not res.cached and not _last_send_delivered.get() and not _last_send_blocked.get():
        try:
            async with async_session_maker() as op_session:
                from database import JournalAiOperation
                charged_op = await op_session.scalar(
                    select(JournalAiOperation)
                    .where(
                        JournalAiOperation.user_id == user_id,
                        JournalAiOperation.operation_key.like(f"quick_note_ai:{note.id}:%"),
                        JournalAiOperation.token_cost > 0,
                        JournalAiOperation.charged_at.is_not(None),
                        JournalAiOperation.refunded_at.is_(None),
                    )
                    .order_by(JournalAiOperation.id.desc())
                    .limit(1)
                )
            if charged_op is not None:
                from error_reporting import notify_admins_about_error
                send_exc = _last_send_error.get()
                await notify_admins_about_error(
                    bot=bot,
                    title="Не удалось доставить оплаченный ответ",
                    stage="paid_delivery",
                    operation_label="Анализ быстрой заметки",
                    user_id=user_id,
                    exception=send_exc if isinstance(send_exc, Exception) else None,
                    what_happened=(
                        f"Оплаченный разбор быстрой заметки не удалось отправить пользователю в Telegram "
                        f"(списано {charged_op.token_cost:g} токенов)."
                    ),
                    consequence=(
                        "Разбор сохранён в истории диалога, но в чат не пришёл; "
                        "автоматический возврат токенов для этого шага не выполнялся."
                    ),
                    action=(
                        "Проверьте связь с Telegram; при обращении клиента проверьте запись "
                        "или начислите токены вручную."
                    ),
                    extra={"user_id": user_id, "operation_key": charged_op.operation_key},
                    include_traceback=False,
                    cooldown_key=f"paid_delivery:quick_note:{note.id}",
                    critical=True,
                    event_id=f"paid_delivery:quick_note:{note.id}",
                )
        except Exception:
            logger.warning("Failed to dispatch paid quick-note delivery alert note_id=%s", note.id)
    if crisis_now:
        await send_crisis_contacts_if_active(bot, user_id, chat_id)


async def _ensure_quick_note_breakdown_message(
    *,
    user_id: int,
    note_id: int,
    note_text: str,
    ai_text: str,
) -> int:
    """Return the single assistant DBMessage.id explicitly bound to `note_id` (`message_kind='quick_note:<id>'`)."""
    from ai_dialogue_service import allocate_global_dialogue_id

    note_kind = f"quick_note:{note_id}"
    msg_claim_key = f"quick_note_msg:{note_id}"
    lock = _get_weak_lock(_quick_note_msg_locks, (user_id, note_id))
    async with lock:
        async with async_session_maker() as session:
            existing_asst = await session.scalar(
                select(DBMessage)
                .where(
                    DBMessage.user_id == user_id,
                    DBMessage.role == "assistant",
                    DBMessage.topic_slug == "journal_note",
                    DBMessage.message_kind == note_kind,
                )
                .order_by(DBMessage.id.asc())
                .limit(1)
            )
            if existing_asst is not None:
                return existing_asst.id

            won_claim = False
            claim_op = None
            try:
                async with session.begin_nested():
                    claim_op = JournalAiOperation(
                        operation_key=msg_claim_key,
                        user_id=user_id,
                        operation_type="quick_note_msg",
                        status="succeeded",
                        token_cost=0.0,
                        completed_at=msk_now(),
                    )
                    session.add(claim_op)
                    await session.flush()
                    won_claim = True
            except IntegrityError:
                won_claim = False

            if not won_claim:
                existing_asst = await session.scalar(
                    select(DBMessage)
                    .where(
                        DBMessage.user_id == user_id,
                        DBMessage.role == "assistant",
                        DBMessage.topic_slug == "journal_note",
                        DBMessage.message_kind == note_kind,
                    )
                    .order_by(DBMessage.id.asc())
                    .limit(1)
                )
                if existing_asst is not None:
                    return existing_asst.id

            note_dialogue_id = await allocate_global_dialogue_id(session, user_id)
            user_msg = DBMessage(
                user_id=user_id,
                dialogue_id=note_dialogue_id,
                role="user",
                content=note_text,
                topic_slug="journal_note",
                message_kind=note_kind,
            )
            asst_msg = DBMessage(
                user_id=user_id,
                dialogue_id=note_dialogue_id,
                role="assistant",
                content=ai_text,
                topic_slug="journal_note",
                message_kind=note_kind,
            )
            session.add_all([user_msg, asst_msg])
            await session.flush()
            if claim_op is not None:
                claim_op.result_text = str(asst_msg.id)
            await session.commit()
            return asst_msg.id


@router.callback_query(F.data.startswith("quick_note_ai:"))
async def cb_quick_note_ai(callback: CallbackQuery, bot: Bot) -> None:
    parts = callback.data.split(":")
    try:
        note_id = int(parts[1])
        page = max(0, int(parts[2])) if len(parts) > 2 else 0
    except (TypeError, ValueError, IndexError):
        await callback.answer("Запись не найдена.", show_alert=True)
        return
    await run_quick_note_ai_analysis(callback, bot, note_id=note_id, page=page)


async def run_quick_note_continue_in_free_session(
    callback: CallbackQuery,
    state: FSMContext,
    bot: Bot,
    note_id: int,
    asst_msg_id: int,
) -> None:
    user_id = callback.from_user.id
    chat_id = callback.message.chat.id

    if not await check_paid_access(callback, bot, topic_slug="free_session"):
        return

    note_kind = f"quick_note:{note_id}"
    async with async_session_maker() as session:
        note = await session.scalar(
            select(QuickNote).where(
                QuickNote.id == note_id,
                QuickNote.user_id == user_id,
            )
        )
        asst_msg = await session.scalar(
            select(DBMessage).where(
                DBMessage.id == asst_msg_id,
                DBMessage.user_id == user_id,
                DBMessage.role == "assistant",
                DBMessage.topic_slug == "journal_note",
                DBMessage.message_kind == note_kind,
            )
        )
    if note is None or asst_msg is None:
        await callback.answer("Запись или разбор не найдены.", show_alert=True)
        return

    if not await check_and_request_ai_disclaimer(
        bot,
        user_id,
        chat_id,
        flow_type="quick_note_cont",
        payload={"note_id": note_id, "asst_msg_id": asst_msg_id},
    ):
        await callback.answer()
        return

    from handlers import (
        UserStates,
        _remember_ai_response_message,
        allocate_next_dialogue_id,
        send_safe_response,
        set_active_topic_dialogue_id,
    )
    import keyboards as main_kb

    handoff_key = f"quick_note_handoff:{note_id}"
    handoff_lock = _get_weak_lock(_quick_note_handoff_locks, (user_id, note_id))
    async with handoff_lock:
        try:
            await bot.edit_message_reply_markup(
                chat_id=chat_id,
                message_id=callback.message.message_id,
                reply_markup=None,
            )
        except Exception:
            pass

        created_now = False
        free_dialogue_id: int | None = None

        async with async_session_maker() as session:
            existing_handoff = await session.scalar(
                select(JournalAiOperation).where(JournalAiOperation.operation_key == handoff_key)
            )
            if existing_handoff is not None and (existing_handoff.result_text or "").isdigit():
                candidate_did = int(existing_handoff.result_text)
                existing_seed_cnt = await session.scalar(
                    select(func.count(DBMessage.id)).where(
                        DBMessage.user_id == user_id,
                        DBMessage.topic_slug == "free_session",
                        DBMessage.dialogue_id == candidate_did,
                    )
                )
                if existing_seed_cnt and existing_seed_cnt > 0:
                    free_dialogue_id = candidate_did

            if free_dialogue_id is None:
                handoff_op = existing_handoff
                won_handoff = existing_handoff is not None
                if handoff_op is None:
                    try:
                        async with session.begin_nested():
                            handoff_op = JournalAiOperation(
                                operation_key=handoff_key,
                                user_id=user_id,
                                operation_type="quick_note_handoff",
                                status="succeeded",
                                token_cost=0.0,
                                completed_at=msk_now(),
                            )
                            session.add(handoff_op)
                            await session.flush()
                            won_handoff = True
                    except IntegrityError:
                        won_handoff = False
                        handoff_op = await session.scalar(
                            select(JournalAiOperation).where(JournalAiOperation.operation_key == handoff_key)
                        )

                if not won_handoff and handoff_op is not None and (handoff_op.result_text or "").isdigit():
                    free_dialogue_id = int(handoff_op.result_text)
                else:
                    free_dialogue_id = await allocate_next_dialogue_id(session, user_id, "free_session")
                    if handoff_op is not None:
                        handoff_op.result_text = str(free_dialogue_id)
                    session.add_all([
                        DBMessage(
                            user_id=user_id,
                            dialogue_id=free_dialogue_id,
                            role="user",
                            content=f"Оперативная запись из дневника:\n{note.text}",
                            topic_slug="free_session",
                            message_kind=handoff_key,
                        ),
                        DBMessage(
                            user_id=user_id,
                            dialogue_id=free_dialogue_id,
                            role="assistant",
                            content=asst_msg.content,
                            topic_slug="free_session",
                            message_kind=handoff_key,
                        ),
                    ])
                    created_now = True

            await set_active_topic_dialogue_id(
                session,
                user_id,
                "free_session",
                free_dialogue_id,
                monotonic=False,
            )
            user = await session.get(User, user_id)
            if user:
                user.current_topic_slug = "free_session"
                if not user.current_dialogue_id or free_dialogue_id > user.current_dialogue_id:
                    user.current_dialogue_id = free_dialogue_id
            await session.commit()

        state_data = await state.get_data()
        already_in_this_dialogue = (
            not created_now
            and await state.get_state() == UserStates.chatting.state
            and isinstance(state_data, dict)
            and state_data.get("current_topic_slug") == "free_session"
            and state_data.get("dialogue_id") == free_dialogue_id
        )
        if already_in_this_dialogue:
            await callback.answer("Диалог уже открыт")
            return

        await state.clear()
        await state.set_state(UserStates.chatting)
        markup = await main_kb.ai_response_keyboard_for_topic("free_session", free_dialogue_id)
        sent_msg = await send_safe_response(
            chat_id,
            "💬 **Продолжаем с ИИ-Виталием**\n\nТвоя запись и разбор уже в контексте диалога. Напиши, что откликается или с чем хочешь поработать дальше.",
            bot,
            markup,
        )
        await _remember_ai_response_message(state, sent_msg)
        await state.update_data(
            current_topic_slug="free_session",
            dialogue_id=free_dialogue_id,
            quick_note_source_asst_id=asst_msg_id,
        )
        await callback.answer("Продолжаем с ИИ-Виталием")


@router.callback_query(F.data.startswith("quick_note_cont:"))
async def cb_quick_note_continue(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    parts = callback.data.split(":")
    try:
        note_id = int(parts[1])
        asst_msg_id = int(parts[2])
    except (TypeError, ValueError, IndexError):
        await callback.answer("Запись или разбор не найдены.", show_alert=True)
        return
    await run_quick_note_continue_in_free_session(
        callback,
        state,
        bot,
        note_id=note_id,
        asst_msg_id=asst_msg_id,
    )


@router.callback_query(F.data == "j_video")
async def cb_journal_video(callback: CallbackQuery, bot: Bot) -> None:
    """Show educational video for journal self-reflection."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    async with async_session_maker() as session:
        content_video = await session.get(Content, "journal_video", options=[selectinload(Content.media)])
        video_media = content_video.media if (content_video and content_video.media) else None
        caption_text = (content_video.text_content if content_video and content_video.text_content else "🎬 <b>Видеоурок по саморефлексии</b>")

    from aiogram.utils.keyboard import InlineKeyboardBuilder
    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ В меню Дневника", callback_data="mode_journal")

    await send_smart_content(callback, caption_text, video_media, reply_markup=builder.as_markup(), bot=bot)
    await callback.answer()


async def handle_journal_start(
    event: Any,
    state: FSMContext,
    bot: Bot,
    send_new_message: bool = False,
) -> None:
    """
    Start or resume today's reflection:
    - Handles concurrent clicks via nested transaction catch;
    - If completed, shows completed view;
    - If in progress, resumes at first unanswered question;
    - Freezes snapshot questions if new entry.
    """
    user_id = event.from_user.id
    chat_id = event.message.chat.id if isinstance(event, CallbackQuery) else event.chat.id

    async with async_session_maker() as session:
        user_obj = await session.get(User, user_id)
        today = user_local_date(getattr(user_obj, "habit_timezone", None) if user_obj else None)
        entry = await session.scalar(
            select(JournalEntry).where(
                JournalEntry.user_id == user_id,
                JournalEntry.reflection_date == today,
            )
        )

        if entry:
            if entry.status == "completed":
                msg = "✅ Сегодняшняя рефлексия уже пройдена."
                kb = journal_completed_today_keyboard(entry.id)
                await _safe_edit_or_send_journal(event, bot, msg, reply_markup=kb, parse_mode=None, send_new_message=send_new_message)
                return

            # Entry in progress -> resume
            snapshot = json.loads(entry.questions_snapshot_json or "[]")
            existing_answers = (await session.scalars(
                select(JournalAnswer).where(JournalAnswer.entry_id == entry.id)
            )).all()
            answered_positions = {a.position for a in existing_answers}

            # Defensive self-recovery if all answered
            if snapshot and len(answered_positions) >= len(snapshot):
                await execute_transaction_a(session, entry.id, user_id)
                spawn_background_task(
                    run_journal_summary_and_update(entry.id, user_id, chat_id, bot=bot),
                    name=f"journal_summary:{entry.id}",
                    bot=bot,
                )
                msg = "✅ Все ответы были сохранены! Рефлексия завершена.\n\n⏳ Формирую итог дня..."
                kb = journal_completed_today_keyboard(entry.id)
                await bot.send_message(chat_id=chat_id, text=msg, reply_markup=kb)
                return

            first_unanswered = None
            for q_data in snapshot:
                if q_data["position"] not in answered_positions:
                    first_unanswered = q_data
                    break

            if not first_unanswered:
                first_unanswered = snapshot[0]

            await _send_journal_question(bot, chat_id, state, entry.id, first_unanswered, len(snapshot))
            return

        # No entry exists -> create with snapshot
        snapshot = await build_questions_snapshot(session)
        if not snapshot:
            msg = "Вопросы рефлексии настраиваются. Попробуйте позже."
            await _safe_edit_or_send_journal(event, bot, msg, parse_mode=None, send_new_message=send_new_message)
            return

        snapshot_json = json.dumps(snapshot, ensure_ascii=False)
        is_winner = False
        try:
            async with session.begin_nested():
                entry = JournalEntry(
                    user_id=user_id,
                    reflection_date=today,
                    status="in_progress",
                    questions_snapshot_json=snapshot_json,
                )
                session.add(entry)
                await session.flush()
            await session.commit()
            is_winner = True
        except IntegrityError:
            # Race condition: concurrent click won. Reload existing entry by user_id + reflection_date.
            entry = await session.scalar(
                select(JournalEntry).where(
                    JournalEntry.user_id == user_id,
                    JournalEntry.reflection_date == today,
                )
            )

        if not is_winner:
            if not entry:
                return

            if entry.status == "completed":
                msg = "✅ Сегодняшняя рефлексия уже пройдена."
                kb = journal_completed_today_keyboard(entry.id)
                await _safe_edit_or_send_journal(event, bot, msg, reply_markup=kb, parse_mode=None, send_new_message=send_new_message)
                return

            # in_progress: reload snapshot and derive first unanswered position from DB answers
            snapshot = json.loads(entry.questions_snapshot_json or "[]")
            existing_answers = (await session.scalars(
                select(JournalAnswer).where(JournalAnswer.entry_id == entry.id)
            )).all()
            answered_positions = {a.position for a in existing_answers}

            if snapshot and len(answered_positions) >= len(snapshot):
                # Defensive self-recovery if all answered
                await execute_transaction_a(session, entry.id, user_id)
                spawn_background_task(
                    run_journal_summary_and_update(entry.id, user_id, chat_id, bot=bot),
                    name=f"journal_summary:{entry.id}",
                    bot=bot,
                )
                msg = "✅ Все ответы были сохранены! Рефлексия завершена.\n\n⏳ Формирую итог дня..."
                kb = journal_completed_today_keyboard(entry.id)
                await _safe_edit_or_send_journal(event, bot, msg, reply_markup=kb, parse_mode=None, send_new_message=send_new_message)
                return

            first_unanswered = None
            for q_data in snapshot:
                if q_data["position"] not in answered_positions:
                    first_unanswered = q_data
                    break

            if not first_unanswered and snapshot:
                first_unanswered = snapshot[0]

            if first_unanswered:
                await _send_journal_question(bot, chat_id, state, entry.id, first_unanswered, len(snapshot))
            return

        # Winner of insertion (brand new entry starting at position 1)
        first_q = snapshot[0]
        await _send_journal_question(bot, chat_id, state, entry.id, first_q, len(snapshot))


@router.callback_query(F.data == "j_start")
async def cb_journal_start(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    """Start today's reflection."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    chat_id = callback.message.chat.id
    if not await check_and_request_ai_disclaimer(bot, callback.from_user.id, chat_id, flow_type="journal_start"):
        await callback.answer()
        return

    await handle_journal_start(callback, state, bot)
    await callback.answer()


@router.callback_query(F.data.startswith("j_res:"))
async def cb_journal_resume(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    """Resume in-progress reflection."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    entry_id = _parse_int_part(callback.data.split(":"), 1)
    if entry_id is None:
        await callback.answer("⛔️ Некорректная запись.", show_alert=True)
        return
    user_id = callback.from_user.id
    chat_id = callback.message.chat.id

    async with async_session_maker() as session:
        entry = await session.get(JournalEntry, entry_id)
        if not entry or entry.user_id != user_id:
            await callback.answer("⛔️ Запись не найдена или принадлежит другому пользователю.", show_alert=True)
            return

        if entry.status == "completed":
            await _safe_edit_or_send_journal(
                callback, bot, "✅ Эта рефлексия уже завершена.",
                reply_markup=journal_completed_today_keyboard(entry.id),
                parse_mode=None,
            )
            await callback.answer()
            return

        snapshot = json.loads(entry.questions_snapshot_json or "[]")
        answers = (await session.scalars(select(JournalAnswer).where(JournalAnswer.entry_id == entry.id))).all()
        answered_positions = {a.position for a in answers}

        if snapshot and len(answered_positions) >= len(snapshot):
            # Defensive self-recovery
            await execute_transaction_a(session, entry.id, user_id)
            spawn_background_task(
                run_journal_summary_and_update(entry.id, user_id, chat_id, bot=bot),
                name=f"journal_summary:{entry.id}",
                bot=bot,
            )
            await _safe_edit_or_send_journal(
                callback,
                bot,
                "✅ Все ответы были сохранены! Рефлексия завершена.\n\n⏳ Формирую итог дня...",
                reply_markup=journal_completed_today_keyboard(entry.id),
                parse_mode=None,
            )
            await callback.answer()
            return

        next_q = None
        for q in snapshot:
            if q["position"] not in answered_positions:
                next_q = q
                break
        if not next_q and snapshot:
            next_q = snapshot[0]
        if not next_q:
            await callback.answer("Вопросы рефлексии не найдены.", show_alert=True)
            return

        await _send_journal_question(
            bot,
            chat_id,
            state,
            entry.id,
            next_q,
            len(snapshot),
            edit_message=callback.message,
        )
        await callback.answer()


@router.callback_query(F.data.startswith("j_rst:"))
async def cb_journal_restart(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    """Restart reflection from question 1 (clears existing answers, keeps snapshot)."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    entry_id = _parse_int_part(callback.data.split(":"), 1)
    if entry_id is None:
        await callback.answer("⛔️ Некорректная запись.", show_alert=True)
        return
    user_id = callback.from_user.id

    async with async_session_maker() as session:
        entry = await session.get(JournalEntry, entry_id)
        if not entry or entry.user_id != user_id:
            await callback.answer("⛔️ Запись не найдена или принадлежит другому пользователю.", show_alert=True)
            return

        if entry.status == "completed":
            await callback.answer("✅ Завершенную запись нельзя перезапустить.", show_alert=True)
            return

        await session.execute(delete(JournalAnswer).where(JournalAnswer.entry_id == entry_id))
        await session.commit()

        snapshot = json.loads(entry.questions_snapshot_json or "[]")
        if not snapshot:
            await callback.answer("Вопросы рефлексии не найдены.", show_alert=True)
            return
        first_q = snapshot[0]
        await _send_journal_question(
            bot,
            callback.message.chat.id,
            state,
            entry.id,
            first_q,
            len(snapshot),
            edit_message=callback.message,
        )
        await callback.answer("🔄 Ответы сброшены. Начинаем заново!")


@router.message(JournalStates.answering_question, F.text, ~F.text.startswith("/"))
async def msg_answer_question(message: Message, state: FSMContext, bot: Bot) -> None:
    """Handle text answer for question position 1..N."""
    user_id = message.from_user.id
    chat_id = message.chat.id
    answer_text = (message.text or "").strip()

    if not answer_text:
        await message.answer("Пожалуйста, напиши свой ответ текстом.")
        return

    from crisis_safety import handle_incoming_crisis_message
    if await handle_incoming_crisis_message(
        bot,
        user_id=user_id,
        chat_id=chat_id,
        user_text=answer_text,
        state=state,
        scope="main",
        topic_slug="journal",
        dialogue_id=1,
        alert_metadata={"journal": "daily_answer"},
        from_user=message.from_user,
        message_id=getattr(message, "message_id", None),
    ):
        return

    data = await state.get_data()
    entry_id = data.get("entry_id")
    pos = data.get("position", 1)
    total = data.get("total", 1)

    if not entry_id:
        await state.clear()
        await message.answer("Сессия ответа устарела. Откройте Дневник заново.")
        return

    async with async_session_maker() as session:
        user_row = await session.get(User, user_id)
        if user_row and user_row.is_blocked:
            await state.clear()
            await message.answer("⛔️ Ты заблокирован(а) администратором.")
            return
        if not await has_paid_access_silent(session, user_id, topic_slug="journal"):
            await state.clear()
            await check_paid_access(message, bot, topic_slug="journal")
            return
        entry = await session.get(JournalEntry, entry_id)
        if not entry or entry.user_id != user_id:
            await state.clear()
            await message.answer("Ошибка доступа к записи.")
            return

        if entry.status == "completed":
            await state.clear()
            await message.answer("✅ Эта рефлексия уже завершена.", reply_markup=journal_completed_today_keyboard(entry.id))
            return

        snapshot = json.loads(entry.questions_snapshot_json or "[]")
        current_q_snap = None
        for q in snapshot:
            if q.get("position") == pos:
                current_q_snap = q
                break

        if not current_q_snap:
            current_q_snap = {"position": pos, "text": f"Вопрос {pos}", "question_id": None}

        question_type = normalize_question_type(current_q_snap.get("question_type"), QUESTION_TYPE_TEXT)
        if question_type != QUESTION_TYPE_TEXT and not current_q_snap.get("allow_custom_answer"):
            await message.answer("Выбери один из вариантов кнопкой ниже.")
            return

        # Intermediate answer (pos < total)
        if pos < total:
            qid = current_q_snap.get("question_id")
            valid_qid = None
            if qid:
                q_exists = await session.get(JournalQuestion, qid)
                if q_exists:
                    valid_qid = qid

            ans = JournalAnswer(
                entry_id=entry_id,
                question_id=valid_qid,
                position=pos,
                question_text_snapshot=current_q_snap.get("text", ""),
                answer_text=answer_text,
            )
            try:
                async with session.begin_nested():
                    session.add(ans)
                    await session.flush()
                await session.commit()
            except IntegrityError:
                # Concurrent duplicate answer for this position.
                # Do NOT overwrite the first stored answer.
                pass

            # Reload answer positions from DB to determine source of truth
            answers_stmt = select(JournalAnswer.position).where(JournalAnswer.entry_id == entry_id)
            persisted_positions = set((await session.scalars(answers_stmt)).all())

            # Derive the first unanswered position from the immutable snapshot
            unanswered_pos = None
            for q in snapshot:
                p = q.get("position")
                if p not in persisted_positions:
                    unanswered_pos = p
                    break

            if unanswered_pos is None:
                # All questions answered! Check if entry is completed or complete it
                refreshed_entry = await session.get(JournalEntry, entry_id)
                if refreshed_entry and refreshed_entry.status == "completed":
                    await state.clear()
                    await message.answer("✅ Эта рефлексия уже завершена.", reply_markup=journal_completed_today_keyboard(entry_id))
                    return
                # If not yet completed, transition to Transaction A
                res = await execute_transaction_a(
                    session=session,
                    entry_id=entry_id,
                    user_id=user_id,
                )
                await state.clear()
                pts = res.get("points_awarded", 0)
                reward_granted = res.get("reward_granted", False)
                celebration_msg = (
                    "✨ <b>Рефлексия на сегодня успешно завершена!</b>\n\n"
                    f"⭐️ Начислено баллов: +{pts}\n"
                )
                if reward_granted:
                    celebration_msg += (
                        "\n🎉 <b>Поздравляем! Ты завершил(а) 21 день рефлексии!</b>\n"
                        "🎁 Тебе начислено <b>+7 дней подписки</b> в подарок!\n"
                    )
                celebration_msg += "\n⏳ <i>Формирую бережный персональный итог дня...</i>"
                await message.answer(celebration_msg, parse_mode="HTML")
                spawn_background_task(
                    run_journal_summary_and_update(entry_id, user_id, chat_id, bot=bot),
                    name=f"journal_summary:{entry_id}",
                    bot=bot,
                )
                return

            next_pos = unanswered_pos
            await state.update_data(position=next_pos)

            next_q = next((q for q in snapshot if q.get("position") == next_pos), None)
            if next_q:
                await state.set_state(JournalStates.answering_question)
                await state.update_data(entry_id=entry_id, position=next_pos, total=total)
                await message.answer(
                    _journal_question_text(next_q, next_pos, total),
                    parse_mode="HTML",
                    reply_markup=await configured_journal_question_keyboard(entry_id, next_pos, next_q),
                )
            return

        # Final answer (pos == total) -> execute Transaction A
        res = await execute_transaction_a(
            session=session,
            entry_id=entry_id,
            user_id=user_id,
            final_answer_text=answer_text,
            final_question_snapshot=current_q_snap,
        )
        await state.clear()

        pts = res.get("points_awarded", 0)
        reward_granted = res.get("reward_granted", False)

        celebration_msg = (
            "✨ <b>Рефлексия на сегодня успешно завершена!</b>\n\n"
            f"⭐️ Начислено баллов: +{pts}\n"
        )
        if reward_granted:
            celebration_msg += (
                "\n🎉 <b>Поздравляем! Ты завершил(а) 21 день рефлексии!</b>\n"
                "🎁 Тебе начислено <b>+7 дней подписки</b> в подарок!\n"
            )

        celebration_msg += "\n⏳ <i>Формирую бережный персональный итог дня...</i>"
        status_msg = await message.answer(celebration_msg, parse_mode="HTML")

        # Trigger AI summary generation
        spawn_background_task(
            run_journal_summary_and_update(entry_id, user_id, chat_id, bot),
            name=f"journal_summary:{entry_id}",
            bot=bot,
        )


@router.callback_query(F.data.startswith("j_opt:"))
async def cb_journal_option(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    try:
        _, entry_id_raw, position_raw, option_raw = callback.data.split(":", 3)
        entry_id, position, option_index = int(entry_id_raw), int(position_raw), int(option_raw)
    except (TypeError, ValueError):
        await callback.answer("Некорректный вариант ответа.", show_alert=True)
        return

    state_data = await state.get_data()
    if state_data.get("entry_id") != entry_id or state_data.get("position") != position:
        await callback.answer("Этот вопрос уже закрыт.", show_alert=True)
        return

    async with async_session_maker() as session:
        user_row = await session.get(User, callback.from_user.id)
        if user_row and user_row.is_blocked:
            await state.clear()
            await callback.answer("⛔️ Ты заблокирован(а) администратором.", show_alert=True)
            return
        if not await has_paid_access_silent(session, callback.from_user.id, topic_slug="journal"):
            await state.clear()
            await check_paid_access(callback, bot, topic_slug="journal")
            return
        entry = await session.get(JournalEntry, entry_id)
        if not entry or entry.user_id != callback.from_user.id:
            await callback.answer("⛔️ Запись не найдена.", show_alert=True)
            return
        snapshot = json.loads(entry.questions_snapshot_json or "[]")
        question = _snapshot_question(snapshot, position)
        options = question.get("options", []) if question else []
        if option_index < 0 or option_index >= len(options):
            await callback.answer("Такого варианта ответа нет.", show_alert=True)
            return
        option = options[option_index]
        answer_text = option.get("text", "") if isinstance(option, dict) else str(option)

    await callback.answer()
    try:
        q_type = normalize_question_type(question.get("question_type")) if question else None
        if q_type == QUESTION_TYPE_SCALE:
            if getattr(callback.message, "html_text", None):
                base_html = callback.message.html_text
            else:
                base_html = html.escape(callback.message.text or "")
            confirm_line = f"Твой ответ: {html.escape(str(answer_text))}"
            if "Выбери один вариант ниже." in base_html:
                updated_html = base_html.replace("Выбери один вариант ниже.", confirm_line)
            else:
                updated_html = f"{base_html}\n\n{confirm_line}"
            if hasattr(callback.message, "edit_text"):
                await callback.message.edit_text(updated_html, reply_markup=None, parse_mode="HTML")
            else:
                await callback.message.edit_reply_markup(reply_markup=None)
        else:
            await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
        try:
            await callback.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass
    await _continue_after_journal_answer(
        callback.message,
        state,
        bot,
        entry_id,
        callback.from_user.id,
        position,
        answer_text,
    )


@router.callback_query(F.data.startswith("j_skip:"))
async def cb_journal_skip(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    try:
        _, entry_id_raw, position_raw = callback.data.split(":", 2)
        entry_id, position = int(entry_id_raw), int(position_raw)
    except (TypeError, ValueError):
        await callback.answer("Некорректный вопрос.", show_alert=True)
        return

    state_data = await state.get_data()
    if state_data.get("entry_id") != entry_id or state_data.get("position") != position:
        await callback.answer("Этот вопрос уже закрыт.", show_alert=True)
        return

    async with async_session_maker() as session:
        user_row = await session.get(User, callback.from_user.id)
        if user_row and user_row.is_blocked:
            await state.clear()
            await callback.answer("⛔️ Ты заблокирован(а) администратором.", show_alert=True)
            return
        if not await has_paid_access_silent(session, callback.from_user.id, topic_slug="journal"):
            await state.clear()
            await check_paid_access(callback, bot, topic_slug="journal")
            return

    await callback.answer()
    try:
        await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
    await _continue_after_journal_answer(
        callback.message,
        state,
        bot,
        entry_id,
        callback.from_user.id,
        position,
        is_skipped=True,
    )


@router.callback_query(F.data == "j_exit")
async def cb_journal_exit(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    await state.clear()
    await callback.answer()
    from handlers import send_main_menu
    await send_main_menu(callback, bot=bot)


async def run_journal_summary_and_update(
    entry_id: int,
    user_id: int,
    chat_id: int,
    bot: Bot,
) -> None:
    """Run automatic daily summary and update chat according to JournalAiResult contract:
    - succeeded: render and send saved summary
    - already_running: idempotent duplicate, send nothing, winner produces final summary
    - insufficient_tokens: show standard token top-up alert
    - failed / unexpected error: log cleanly and show approved retry-summary action with fresh token
    """
    from ai_integration import generate_journal_daily_summary, JournalAiResult

    try:
        ai_res = await generate_journal_daily_summary(
            entry_id=entry_id,
            user_id=user_id,
            chat_id=chat_id,
            bot=bot,
        )

        if crisis_was_detected_in_turn(user_id):
            await send_crisis_contacts_if_active(bot, user_id, chat_id)
            return

        if ai_res == JournalAiResult.ALREADY_RUNNING:
            # Idempotent duplicate: existing running operation remains owner, send nothing
            return

        if ai_res == JournalAiResult.INSUFFICIENT_TOKENS:
            from keyboards import token_alert_keyboard
            await bot.send_message(
                chat_id=chat_id,
                text="❌ На твоем балансе недостаточно токенов для формирования итога дня. Пополни баланс, чтобы получить персональный анализ.",
                reply_markup=token_alert_keyboard(),
            )
            return

        async with async_session_maker() as final_session:
            completed_entry = await final_session.get(JournalEntry, entry_id)
            if ai_res == JournalAiResult.SUCCEEDED and completed_entry and completed_entry.summary_text:
                summary_block = _format_journal_summary_html(completed_entry)
                kb = journal_completed_today_keyboard(entry_id)
                chunks = split_html_message(summary_block, 4000) if len(summary_block) > 4000 else [summary_block]
                for idx, chunk in enumerate(chunks or [summary_block]):
                    chunk_kb = kb if idx == len(chunks) - 1 else None
                    await _safe_send_chunk(bot, chat_id, chunk, reply_markup=chunk_kb, parse_mode="HTML")
            else:
                token8 = uuid.uuid4().hex[:8]
                retry_kb = journal_entry_detail_keyboard(entry_id, has_summary=False, token8=token8)
                await bot.send_message(
                    chat_id=chat_id,
                    text="⚠️ Не удалось сформировать итог дня прямо сейчас. Вы можете повторить формирование позже из деталей записи.",
                    reply_markup=retry_kb,
                )
    except Exception:
        logger.exception(
            "Background run_journal_summary_and_update failed for entry_id=%s user_id=%s",
            entry_id,
            user_id,
        )
        try:
            token8 = uuid.uuid4().hex[:8]
            retry_kb = journal_entry_detail_keyboard(entry_id, has_summary=False, token8=token8)
            await bot.send_message(
                chat_id=chat_id,
                text="⚠️ Не удалось сформировать итог дня прямо сейчас. Вы можете повторить формирование позже из деталей записи.",
                reply_markup=retry_kb,
            )
        except Exception:
            pass


# History Handlers
@router.callback_query(F.data.startswith("j_h_p:"))
async def cb_journal_history_page(callback: CallbackQuery, bot: Bot) -> None:
    """Paginated list of completed entries (page size = 5)."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    page = _parse_int_part(callback.data.split(":"), 1, default=0)
    if page is None:
        page = 0
    user_id = callback.from_user.id
    page_size = 5

    async with async_session_maker() as session:
        total_count = (await session.scalar(
            select(func.count(JournalEntry.id)).where(
                JournalEntry.user_id == user_id,
                JournalEntry.status == "completed",
            )
        )) if "func" in globals() else len((await session.scalars(select(JournalEntry).where(JournalEntry.user_id == user_id, JournalEntry.status == "completed"))).all())

        total_pages = (total_count + page_size - 1) // page_size if total_count > 0 else 1
        page = max(0, min(page, total_pages - 1))

        entries_stmt = (
            select(JournalEntry)
            .where(
                JournalEntry.user_id == user_id,
                JournalEntry.status == "completed",
            )
            .order_by(JournalEntry.reflection_date.desc())
            .offset(page * page_size)
            .limit(page_size)
        )
        entries = (await session.scalars(entries_stmt)).all()

        if not entries:
            text_msg = "📖 У тебя пока нет сохранённых записей рефлексии."
            kb = await configured_journal_menu_keyboard()
        else:
            text_msg = f"📖 <b>Твои прошлые записи (страница {page + 1} из {total_pages})</b>:"
            kb = journal_history_list_keyboard(page, total_pages, entries)

        await _safe_edit_or_send_journal(callback, bot, text_msg, reply_markup=kb, parse_mode="HTML")
        await callback.answer()


@router.callback_query(F.data.startswith("j_h_v:"))
async def cb_journal_history_view(callback: CallbackQuery, bot: Bot) -> None:
    """Detail view of a completed entry."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    entry_id = _parse_int_part(callback.data.split(":"), 1)
    if entry_id is None:
        await callback.answer("⛔️ Запись не найдена.", show_alert=True)
        return
    user_id = callback.from_user.id

    async with async_session_maker() as session:
        entry = await session.get(JournalEntry, entry_id)
        if not entry or entry.user_id != user_id:
            await callback.answer("⛔️ Запись не найдена или принадлежит другому пользователю.", show_alert=True)
            return
        if entry.status != "completed":
            await callback.answer("⛔️ Запись ещё не завершена.", show_alert=True)
            return

        answers_stmt = (
            select(JournalAnswer)
            .where(JournalAnswer.entry_id == entry_id)
            .order_by(JournalAnswer.position.asc())
        )
        answers = (await session.scalars(answers_stmt)).all()

        text_lines = [f"📅 <b>Запись за {entry.reflection_date}</b>\n"]
        for a in answers:
            answer_label = "Пропущено" if a.is_skipped else (a.answer_text or "")
            text_lines.append(
                f"<b>Вопрос {a.position}:</b> {html.escape(a.question_text_snapshot)}\n"
                f"<b>Ответ:</b> {html.escape(answer_label)}\n"
            )

        has_summary = bool(entry.summary_text and entry.summary_text.strip())
        if has_summary:
            text_lines.append(_format_journal_summary_html(entry, header="✨ <b>Итог дня:</b>"))
        else:
            text_lines.append("<i>Итог дня ещё не сформирован.</i>\n")

        token8 = uuid.uuid4().hex[:8]
        kb = journal_entry_detail_keyboard(entry_id, has_summary=has_summary, token8=token8)
        content_text = "\n".join(text_lines)

        await _safe_edit_or_send_journal(callback, bot, content_text, reply_markup=kb, parse_mode="HTML")
        await callback.answer()


@router.callback_query(F.data.startswith("j_ret:"))
async def cb_journal_retry_summary(callback: CallbackQuery, bot: Bot) -> None:
    """Retry summary generation for an entry that lacks it."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    parts = callback.data.split(":")
    entry_id = _parse_int_part(parts, 1)
    if entry_id is None:
        await callback.answer("⛔️ Запись не найдена.", show_alert=True)
        return
    token8 = parts[2] if len(parts) > 2 else uuid.uuid4().hex[:8]
    user_id = callback.from_user.id
    chat_id = callback.message.chat.id

    if not await check_and_request_ai_disclaimer(bot, user_id, chat_id, flow_type="journal"):
        await callback.answer()
        return

    async with async_session_maker() as session:
        entry = await session.get(JournalEntry, entry_id)
        if not entry or entry.user_id != user_id or entry.status != "completed":
            await callback.answer("⛔️ Запись не найдена или ещё не завершена.", show_alert=True)
            return

        if entry.summary_text and entry.summary_text.strip():
            await callback.answer("Итог дня уже сформирован.", show_alert=True)
            return

    await callback.answer("⏳ Формирую итог дня...")
    status_msg = await _safe_send_chunk(
        bot, chat_id, "⏳ Формирую итог дня, пожалуйста, подождите...", parse_mode=None, edit_message=callback.message
    )

    from ai_integration import generate_journal_daily_summary
    op_key = f"summary_retry:{entry_id}:{token8}"
    res = await generate_journal_daily_summary(
        entry_id=entry_id,
        user_id=user_id,
        chat_id=chat_id,
        bot=bot,
        operation_key=op_key,
    )

    if crisis_was_detected_in_turn(user_id):
        try:
            if status_msg is not None and hasattr(status_msg, "delete"):
                await status_msg.delete()
        except Exception:
            pass
        await send_crisis_contacts_if_active(bot, user_id, chat_id)
        return

    if res == "succeeded":
        async with async_session_maker() as session:
            refreshed = await session.get(JournalEntry, entry_id)
        if refreshed and refreshed.summary_text:
            text_msg = _format_journal_summary_html(
                refreshed, header=f"✨ <b>Итог дня ({refreshed.reflection_date})</b>:"
            )
            kb = journal_entry_detail_keyboard(entry_id, has_summary=True, token8=token8)
            await _safe_edit_or_send_journal(callback, bot, text_msg, reply_markup=kb, parse_mode="HTML")
            return

    if res == "already_running":
        await _safe_edit_or_send_journal(
            callback, bot, "⏳ Итог дня уже формируется. Пожалуйста, подождите...", parse_mode=None
        )
        return

    if res == "insufficient_tokens":
        await _safe_edit_or_send_journal(
            callback, bot, "⚠️ Недостаточно токенов для формирования итога дня.", parse_mode=None
        )
        return

    # Failed
    kb = journal_entry_detail_keyboard(entry_id, has_summary=False, token8=uuid.uuid4().hex[:8])
    await _safe_edit_or_send_journal(
        callback,
        bot,
        "⚠️ Не удалось сформировать итог дня. Попробуйте повторить позже.",
        reply_markup=kb,
        parse_mode=None,
    )


# Dynamics Handlers
@router.callback_query(F.data == "j_dyn_menu")
async def cb_journal_dynamics_menu(callback: CallbackQuery, bot: Bot) -> None:
    """Menu to select dynamics window (7 or 21 days)."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    chat_id = callback.message.chat.id
    if not await check_and_request_ai_disclaimer(bot, callback.from_user.id, chat_id, flow_type="journal"):
        await callback.answer()
        return

    token8 = uuid.uuid4().hex[:8]
    kb = journal_dynamics_menu_keyboard(token8)
    text_msg = "📈 <b>Выбери период для анализа динамики</b>:\n\nИИ проанализирует изменения, закономерности и ключевые точки роста."
    await _safe_edit_or_send_journal(callback, bot, text_msg, reply_markup=kb, parse_mode="HTML")
    await callback.answer()


@router.callback_query(F.data.startswith("j_d7:") | F.data.startswith("j_d21:"))
async def cb_journal_run_dynamics(callback: CallbackQuery, bot: Bot) -> None:
    """Run 7-day or 21-day dynamics analysis."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    chat_id = callback.message.chat.id
    if not await check_and_request_ai_disclaimer(bot, callback.from_user.id, chat_id, flow_type="journal"):
        await callback.answer()
        return

    parts = callback.data.split(":", 1)
    if len(parts) < 2:
        await callback.answer("Некорректный запрос.", show_alert=True)
        return
    prefix, token8 = parts
    days = 7 if prefix == "j_d7" else 21
    days_label = format_days_ru(days)
    user_id = callback.from_user.id

    # Cross-process / double-click dedup: reject if a live dynamics op of the same period is already running
    async with async_session_maker() as check_session:
        live_dyn = await check_session.scalar(
            select(JournalAiOperation).where(
                JournalAiOperation.user_id == user_id,
                JournalAiOperation.operation_type == f"dynamics_{days}",
                JournalAiOperation.status == "running",
                JournalAiOperation.lease_until != None,
                JournalAiOperation.lease_until > msk_now(),
            )
        )
        if live_dyn is not None:
            await callback.answer("⏳ Анализ динамики уже формируется, подожди немного.", show_alert=True)
            return

    await callback.answer("⏳ Анализирую динамику...")
    status_msg = await _safe_send_chunk(
        bot,
        chat_id,
        f"⏳ Анализирую записи за {days_label}, пожалуйста, подожди...",
        parse_mode=None,
        edit_message=callback.message,
    )

    from ai_integration import generate_journal_dynamics_analysis
    success, result_text = await generate_journal_dynamics_analysis(
        user_id=user_id,
        days=days,
        chat_id=chat_id,
        token8=token8,
        bot=bot,
    )

    if crisis_was_detected_in_turn(user_id):
        try:
            if status_msg is not None and hasattr(status_msg, "delete"):
                await status_msg.delete()
        except Exception:
            pass
        await send_crisis_contacts_if_active(bot, user_id, chat_id)
        return

    kb = journal_dynamics_menu_keyboard(uuid.uuid4().hex[:8])
    if success:
        formatted_html = f"📈 <b>Анализ динамики за {days_label}</b>:\n\n{markdown_to_html(result_text)}"
        await _safe_edit_or_send_journal(callback, bot, formatted_html, reply_markup=kb, parse_mode="HTML")
    else:
        await _safe_edit_or_send_journal(callback, bot, result_text, reply_markup=kb, parse_mode=None)


# Reminder Settings Handlers
@router.callback_query(F.data == "j_time_menu")
async def cb_journal_reminder_menu(callback: CallbackQuery, bot: Bot, state: FSMContext | None = None) -> None:
    """Show reminder configuration screen."""
    if state is not None:
        await state.clear()
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    user_id = callback.from_user.id
    async with async_session_maker() as session:
        settings = await get_or_create_journal_settings(session, user_id)
        if settings.reminders_enabled and settings.reminder_time:
            status_text = f"Текущее время: <b>{settings.reminder_time} МСК</b> (включено)"
        else:
            status_text = "Напоминания <b>отключены</b>"

    text_msg = (
        f"⏰ <b>Настройка времени вечерней рефлексии</b>\n\n"
        f"{status_text}\n\n"
        "Выберите удобное время или укажите своё:"
    )
    kb = journal_reminder_time_keyboard()
    await _safe_edit_or_send_journal(callback, bot, text_msg, reply_markup=kb, parse_mode="HTML")
    await callback.answer()


@router.callback_query(F.data.startswith("j_time_set:"))
async def cb_journal_time_set_preset(callback: CallbackQuery, bot: Bot) -> None:
    """Set preset reminder time (19:00, 20:00, 21:00, 22:00)."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    code = callback.data.split(":")[1]
    time_map = {
        "1900": "19:00",
        "2000": "20:00",
        "2100": "21:00",
        "2200": "22:00",
    }
    target_time = time_map.get(code, "21:00")
    user_id = callback.from_user.id

    async with async_session_maker() as session:
        settings = await get_or_create_journal_settings(session, user_id)
        settings.reminder_time = target_time
        settings.reminders_enabled = True
        await session.commit()

    await callback.answer(f"⏰ Напоминание установлено на {target_time} МСК!", show_alert=True)
    await show_journal_menu(callback, bot)


@router.callback_query(F.data == "j_time_manual")
async def cb_journal_time_manual(callback: CallbackQuery, state: FSMContext, bot: Bot) -> None:
    """Switch to manual time input mode."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    await state.set_state(JournalStates.setting_reminder_time)
    text_msg = (
        "✏️ Введите желаемое время напоминания в формате <b>ЧЧ:ММ</b> по московскому времени (например, <code>21:30</code>):"
    )
    cancel_kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Отмена", callback_data="j_time_menu")]]
    )
    await _safe_edit_or_send_journal(callback, bot, text_msg, reply_markup=cancel_kb, parse_mode="HTML")
    await callback.answer()


@router.message(JournalStates.setting_reminder_time, F.text, ~F.text.startswith("/"))
async def msg_journal_time_manual_input(message: Message, state: FSMContext, bot: Bot) -> None:
    r"""Validate manual time input ^([01]\d|2[0-3]):[0-5]\d$."""
    raw = (message.text or "").strip()
    match = re.match(r"^([01]\d|2[0-3]):[0-5]\d$", raw)

    if not match:
        await message.answer(
            "⚠️ Неверный формат времени. Введите время в формате <b>ЧЧ:ММ</b> (от <code>00:00</code> до <code>23:59</code>, например: <code>21:15</code>):",
            parse_mode="HTML",
        )
        return

    normalized_time = match.group(0)
    hour_val = int(normalized_time.split(":")[0])
    user_id = message.from_user.id

    async with async_session_maker() as session:
        settings = await get_or_create_journal_settings(session, user_id)
        settings.reminder_time = normalized_time
        settings.reminders_enabled = True
        await session.commit()

    await state.clear()
    confirm_msg = f"✅ Время напоминания установлено на <b>{normalized_time} МСК</b>!"
    if hour_val >= 23 or hour_val < 9:
        confirm_msg += (
            "\n\nℹ️ Обрати внимание: с <b>23:00 до 09:00 МСК</b> действуют тихие часы, "
            "поэтому напоминание будет доставлено после 09:00 МСК."
        )
    await message.answer(confirm_msg, parse_mode="HTML")
    await show_journal_menu(message, bot, send_new_message=True)


@router.callback_query(F.data == "j_time_off")
async def cb_journal_time_off(callback: CallbackQuery, bot: Bot) -> None:
    """Turn off reminders (sets reminders_enabled=False, clears snooze). Allowed even if subscription expired."""
    user_id = callback.from_user.id
    async with async_session_maker() as session:
        user_row = await session.get(User, user_id)
        if user_row and user_row.is_blocked:
            await callback.answer("⛔️ Ты заблокирован(а) администратором.", show_alert=True)
            return
        settings = await get_or_create_journal_settings(session, user_id)
        settings.reminders_enabled = False
        settings.snooze_until = None
        settings.snooze_claimed_at = None
        await session.commit()
        can_open_menu = await has_paid_access_silent(session, user_id, topic_slug="journal")

    await callback.answer("🔕 Напоминания отключены.", show_alert=True)
    if can_open_menu:
        await show_journal_menu(callback, bot)
    else:
        try:
            await callback.message.edit_reply_markup(reply_markup=None)
        except Exception:
            pass


@router.callback_query(F.data == "j_snooze_menu")
async def cb_journal_snooze_menu(callback: CallbackQuery, bot: Bot) -> None:
    """Show snooze delay options."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    kb = journal_snooze_menu_keyboard()
    text_msg = "⏰ <b>Напомнить о рефлексии позже</b>:\n\nВыберите время отсрочки:"
    await _safe_edit_or_send_journal(callback, bot, text_msg, reply_markup=kb, parse_mode="HTML")
    await callback.answer()


@router.callback_query(F.data.startswith("j_snooze:"))
async def cb_journal_snooze_set(callback: CallbackQuery, bot: Bot) -> None:
    """Apply snooze duration (15, 30, 60 minutes)."""
    if not await check_paid_access(callback, bot, topic_slug="journal"):
        return

    mins = _parse_int_part(callback.data.split(":"), 1)
    if mins is None or mins <= 0:
        await callback.answer("Некорректное время отсрочки.", show_alert=True)
        return
    user_id = callback.from_user.id

    async with async_session_maker() as session:
        settings = await get_or_create_journal_settings(session, user_id)
        settings.snooze_until = msk_now() + timedelta(minutes=mins)
        settings.snooze_claimed_at = None
        await session.commit()

    await callback.answer(f"⏰ Напоминание отложено на {mins} минут.", show_alert=True)
    await show_journal_menu(callback, bot)
