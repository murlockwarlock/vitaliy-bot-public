import asyncio
import html
import io
import os
import re
import uuid
from typing import Any, Optional
import httpx
from sqlalchemy import delete, select, update
from pypdf import PdfReader
from docx import Document
from datetime import date, datetime, timedelta
from openai import AsyncOpenAI
from database import (
    async_session_maker,
    AILog,
    IndexingQueue,
    KnowledgeBase,
    Mailing,
    User,
    AIConfig,
    Habit,
    PaymentConfig,
    BotConfig,
    Content,
    FunnelState,
    FunnelLanding,
    JournalEntry,
    JournalSettings,
    DEFAULT_HABIT_REMINDER_TEXT,
    DEFAULT_JOURNAL_REMINDER_TEXT,
    DEFAULT_NOTIF_SUB_EXPIRING,
    DEFAULT_NOTIF_SUB_EXPIRED,
    DEFAULT_NOTIF_LOW_BALANCE,
)
from aiogram.exceptions import TelegramRetryAfter, TelegramForbiddenError, TelegramBadRequest
from aiogram.types import LinkPreviewOptions
from aiogram.utils.keyboard import InlineKeyboardBuilder
from logging_config import get_logger
from payment_integrity import round_tokens
from time_utils import as_utc, calculate_next_habit_reminder, format_msk, habit_local_now, msk_now, next_allowed_reminder_at, resolve_habit_timezone, utc_naive
from worker_supervisor import worker_heartbeat
from crisis_safety import automatic_send_allowed
from subscription_notifications import (
    get_notification_text,
    normalize_msk_naive,
    send_deduplicated_notification,
    send_html_with_fallback,
    was_notification_sent,
)
from vector_store import get_collection, get_active_path
from mailing_service import (
    claim_mailing_recipient,
    get_delivered_user_ids,
    record_delivery_attempt,
    send_mailing_to_recipient,
    update_delivery_status,
)

from config import OWNER_IDS as _OWNER_IDS

logger = get_logger("bot")
payments_logger = get_logger("payments")
vector_logger = get_logger("vector")


async def _get_mailing_recipients(session, audience: str, bot=None) -> list[int]:
    """Возвращает список user_id по выбранной аудитории."""
    now = msk_now()

    if audience == "me":
        return list(_OWNER_IDS)

    query = select(User.id).where(User.is_blocked == False, User.crisis_detected_at == None)

    if audience == "active":
        cutoff = now - timedelta(days=7)
        query = query.where(User.last_activity_at != None, User.last_activity_at >= cutoff)
    elif audience == "inactive":
        cutoff = now - timedelta(days=7)
        query = query.where((User.last_activity_at == None) | (User.last_activity_at < cutoff))
    elif audience == "has_sub":
        query = query.where(User.subscription_end != None, User.subscription_end > now)
    elif audience == "no_sub":
        query = query.where((User.subscription_end == None) | (User.subscription_end <= now))
    elif audience == "no_funnel":
        # Начали воронку, но не завершили (stage != 'completed')
        funnel_users = select(FunnelState.user_id).where(
            FunnelState.is_active == True
        )
        query = query.where(User.id.in_(funnel_users))
    elif audience == "paid_funnel":
        paid_users = select(FunnelLanding.user_id).where(FunnelLanding.status == "paid").distinct()
        query = query.where(User.id.in_(paid_users))

    result = await session.execute(query)
    return result.scalars().all()


async def get_embedding_client_and_model():
    """Return (client, embedding_model) for RAG strictly via configured OpenAI key (no implicit provider redirect)."""
    from ai_integration import DEFAULT_AI_OPENAI_TIMEOUT
    async with async_session_maker() as session:
        config = await session.get(AIConfig, 1)
        if not config:
            return None, None
        if config.openai_api_key:
            client = AsyncOpenAI(
                api_key=config.openai_api_key,
                timeout=DEFAULT_AI_OPENAI_TIMEOUT,
                max_retries=1,
            )
            return client, "text-embedding-3-small"
    return None, None


async def get_openai_client():
    client, _ = await get_embedding_client_and_model()
    return client


async def parse_file(file_bytes: io.BytesIO, filename: str) -> str:
    """Delegate parsing to canonical file_parser.parse_file (cp1251, DOCX tables, ZIP-bomb guard, to_thread)."""
    from file_parser import parse_file as canonical_parse_file
    return await canonical_parse_file(file_bytes, filename)


def smart_split(text: str, chunk_size: int = 1000, overlap: int = 100) -> list[str]:
    """Split text cleanly along paragraph and sentence boundaries with bounded overlap."""
    cleaned = (text or "").strip()
    if not cleaned:
        return []
    if chunk_size <= 0:
        return [cleaned]
    overlap = max(0, min(overlap, chunk_size // 2))

    # Split into paragraphs first, then split oversized paragraphs by sentence boundaries
    paragraphs = [p.strip() for p in re.split(r"\n\s*\n+", cleaned) if p.strip()]
    units: list[str] = []
    for para in paragraphs:
        if len(para) <= chunk_size:
            units.append(para)
            continue
        sentences = [s.strip() for s in re.split(r"(?<=[.!?…])\s+", para) if s.strip()]
        for sent in sentences:
            if len(sent) <= chunk_size:
                units.append(sent)
            else:
                step = max(1, chunk_size - overlap)
                for idx in range(0, len(sent), step):
                    piece = sent[idx : idx + chunk_size].strip()
                    if piece:
                        units.append(piece)

    chunks: list[str] = []
    current = ""
    for unit in units:
        sep = "\n\n" if current else ""
        if len(current) + len(sep) + len(unit) <= chunk_size:
            current = f"{current}{sep}{unit}"
        else:
            if current:
                chunks.append(current)
            if overlap > 0 and current:
                tail = current[-overlap:].lstrip()
                candidate = f"{tail}\n{unit}".strip() if tail else unit
                current = candidate if len(candidate) <= chunk_size else unit[:chunk_size]
            else:
                current = unit[:chunk_size]
    if current:
        chunks.append(current)
    return chunks


def _delete_vectors_for_file_sync(file_id: int) -> None:
    """Best-effort delete of all ChromaDB chunks belonging to file_id."""
    collection = get_collection()
    if collection is not None:
        collection.delete(where={"file_id": int(file_id)})


async def update_vector_index(
    file_id: int,
    text: str,
    client,
    *,
    embedding_model: str = "text-embedding-3-small",
):
    from ai_integration import sanitize_kb_chunk_text
    collection = await asyncio.to_thread(get_collection)
    if collection is None:
        raise RuntimeError("Векторная база Chroma недоступна. Проверьте директорию chroma_db.")

    raw_chunks = smart_split(text)
    chunks = [sanitize_kb_chunk_text(c) for c in raw_chunks if c and c.strip()]
    if not chunks:
        raise ValueError("После разбиения файла не получено ни одного текстового фрагмента.")

    # Use collision-proof chunk IDs and purge any stale vectors for this file_id before writing (AI-033)
    batch_nonce = uuid.uuid4().hex[:8]
    ids = [f"{file_id}_{batch_nonce}_{i}" for i in range(len(chunks))]
    metadatas = [{"file_id": int(file_id)} for _ in range(len(chunks))]

    embeddings = []
    embed_batch_size = 20
    for i in range(0, len(chunks), embed_batch_size):
        batch = chunks[i:i + embed_batch_size]
        response = await client.embeddings.create(input=batch, model=embedding_model)
        embeddings.extend([d.embedding for d in response.data])

    if embeddings:
        upsert_batch_size = 100

        def _replace_vectors_batched():
            # Purge any orphaned/previous chunks for a reused file_id before inserting new ones
            collection.delete(where={"file_id": int(file_id)})
            written = False
            try:
                for start in range(0, len(ids), upsert_batch_size):
                    end = start + upsert_batch_size
                    collection.upsert(
                        ids=ids[start:end],
                        embeddings=embeddings[start:end],
                        documents=chunks[start:end],
                        metadatas=metadatas[start:end],
                    )
                    written = True
            except Exception:
                if written:
                    try:
                        collection.delete(where={"file_id": int(file_id)})
                    except Exception as cleanup_exc:
                        vector_logger.warning(
                            "Failed to roll back partial vectors for file_id=%s: error_type=%s",
                            file_id,
                            type(cleanup_exc).__name__,
                        )
                raise

        await asyncio.to_thread(_replace_vectors_batched)


async def process_queue(bot):
    from config import OWNER_IDS
    consecutive_errors = 0
    while True:
        await asyncio.sleep(5)
        try:
            async with async_session_maker() as session:
                job = await session.scalar(select(IndexingQueue).where(IndexingQueue.status == 'pending'))
                if not job:
                    worker_heartbeat("process_queue")
                    consecutive_errors = 0
                    continue

                # Capture scalar identifiers upfront before any commit/rollback expires ORM state (AI-033)
                job_id = job.id
                job_file_id = job.file_id
                job_filename = job.filename
                job_uploader_id = job.uploader_id

                job.status = 'processing'
                await session.commit()

                client, embedding_model = await get_embedding_client_and_model()
                if not client:
                    failed_no_key = await session.get(IndexingQueue, job_id)
                    if failed_no_key is not None:
                        failed_no_key.status = 'failed'
                        await session.commit()
                    try:
                        await bot.send_message(
                            job_uploader_id,
                            "❌ Ошибка: не настроен OpenAI API ключ для индексации БЗ (укажите ключ OpenAI в настройках ИИ).",
                        )
                    except Exception:
                        pass
                    worker_heartbeat("process_queue")
                    continue

                kb_id: int | None = None
                indexed_committed = False
                active_path = "./chroma_db"
                try:
                    file_info = await bot.get_file(job_file_id)
                    file_bytes = await bot.download_file(file_info.file_path)
                    text = await parse_file(file_bytes, job_filename)

                    if not text:
                        raise ValueError("Не удалось извлечь текст из файла (пустой файл или неподдерживаемый формат).")

                    kb_record = KnowledgeBase(filename=job_filename, indexed_content=text[:100] + "...")
                    session.add(kb_record)
                    await session.flush()
                    kb_id = kb_record.id

                    await update_vector_index(
                        kb_id,
                        text,
                        client,
                        embedding_model=embedding_model or "text-embedding-3-small",
                    )

                    done_job = await session.get(IndexingQueue, job_id)
                    if done_job is not None:
                        done_job.status = 'completed'
                    await session.commit()
                    indexed_committed = True
                    active_path = get_active_path() or "./chroma_db"
                    vector_logger.info(
                        "Indexed KB file=%s kb_id=%s path=%s model=%s",
                        job_filename,
                        kb_id,
                        active_path,
                        embedding_model,
                    )
                except Exception as e:
                    # Roll back uncommitted KnowledgeBase row and clean up any partially written vectors (AI-033)
                    await session.rollback()
                    if kb_id is not None and not indexed_committed:
                        try:
                            await asyncio.to_thread(_delete_vectors_for_file_sync, kb_id)
                        except Exception as vec_cleanup_exc:
                            vector_logger.warning(
                                "Failed to clean up partial vectors kb_id=%s: error_type=%s",
                                kb_id,
                                type(vec_cleanup_exc).__name__,
                            )
                    failed_job = await session.get(IndexingQueue, job_id)
                    if failed_job is not None:
                        failed_job.status = 'failed'
                        await session.commit()
                    vector_logger.error("Indexing failed: file=%s error_type=%s", job_filename, type(e).__name__)

                    error_str = str(e)
                    user_text = f"❌ Не удалось обработать файл «{job_filename}»:\n"

                    send_quota_alert = False

                    if "insufficient_quota" in error_str:
                        user_text += "На балансе API-провайдера (OpenAI) закончились средства или исчерпана квота. Пополните счёт и повторите загрузку."
                        send_quota_alert = True
                    elif "Rate limit" in error_str or "429" in error_str:
                        user_text += "Провайдер временно ограничил частоту запросов. Попробуйте загрузить файл чуть позже."
                    elif "context_length_exceeded" in error_str:
                        user_text += "Файл слишком большой для обработки этой моделью."
                    elif "invalid_api_key" in error_str:
                        user_text += "Неверный или устаревший API-ключ для индексации базы знаний. Проверьте настройки ИИ."
                    elif isinstance(e, ValueError):
                        user_text += str(e)[:300]
                    else:
                        user_text += "Произошла техническая ошибка при обработке файла. Подробности записаны в логи."

                    try:
                        await bot.send_message(job_uploader_id, user_text)
                    except Exception:
                        pass

                    if send_quota_alert:
                        try:
                            from error_reporting import send_kb_quota_alert
                            await send_kb_quota_alert(bot, filename=job_filename, recipient_ids=OWNER_IDS)
                        except Exception as alert_exc:
                            vector_logger.warning("Failed to send KB quota alert err=%s", type(alert_exc).__name__)
                finally:
                    try:
                        await client.close()
                    except Exception:
                        pass

                # Notification is strictly post-commit and isolated so delivery failure NEVER marks a completed job failed (AI-033)
                if indexed_committed:
                    try:
                        await bot.send_message(
                            job_uploader_id,
                            f"✅ Файл {job_filename} успешно обработан и добавлен в базу знаний.\nХранилище: {active_path}",
                        )
                    except Exception as notify_exc:
                        vector_logger.warning(
                            "KB indexing completed (kb_id=%s) but admin notification failed: error_type=%s",
                            kb_id,
                            type(notify_exc).__name__,
                        )
            worker_heartbeat("process_queue")
            consecutive_errors = 0
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            consecutive_errors += 1
            vector_logger.exception("process_queue loop error (#%s): %s", consecutive_errors, type(exc).__name__)
            await asyncio.sleep(min(5 * (2 ** min(consecutive_errors - 1, 4)), 60))


async def process_mailings(bot):
    consecutive_errors = 0
    while True:
        await asyncio.sleep(10)
        try:
            async with async_session_maker() as session:
                mailing = await session.scalar(select(Mailing).where(Mailing.status.in_(['pending', 'sending'])))
                if not mailing:
                    worker_heartbeat("process_mailings")
                    consecutive_errors = 0
                    continue

                if mailing.status == 'pending':
                    mailing.status = 'sending'
                    await session.commit()

                audience = mailing.target_audience or 'all'
                ids = await _get_mailing_recipients(session, audience, bot)

                reply_markup = None
                if mailing.button_text and mailing.button_action:
                    kb = InlineKeyboardBuilder()
                    if mailing.button_action.startswith('http') or mailing.button_action.startswith('tg://'):
                        kb.button(text=mailing.button_text, url=mailing.button_action)
                    else:
                        kb.button(text=mailing.button_text, callback_data=mailing.button_action)
                    reply_markup = kb.as_markup()

                delivered_uids = await get_delivered_user_ids(session, mailing.id)
                success = len(delivered_uids)
                failed = mailing.failure_count or 0

                for uid in ids:
                    if uid in delivered_uids:
                        # Protection against duplicate delivery after worker restart/crash
                        continue

                    claimed = await claim_mailing_recipient(session, mailing.id, uid)
                    if not claimed:
                        continue
                    # Persist claim immediately so other concurrent workers observe it
                    await session.commit()

                    ok, status_code, err_msg = await send_mailing_to_recipient(
                        bot, uid, mailing, reply_markup=reply_markup, session=session
                    )
                    await update_delivery_status(session, mailing.id, uid, status_code, error=err_msg)

                    if ok:
                        success += 1
                        delivered_uids.add(uid)
                    elif status_code == "skipped":
                        # Intentional skip (e.g. active crisis protection) must not inflate failure_count (AI-060)
                        pass
                    else:
                        failed += 1

                    # Periodically update counts
                    mailing.success_count = success
                    mailing.failure_count = failed
                    await session.commit()
                    await asyncio.sleep(0.05)

                mailing.status = 'completed'
                mailing.success_count = success
                mailing.failure_count = failed
                await session.commit()
            worker_heartbeat("process_mailings")
            consecutive_errors = 0
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            consecutive_errors += 1
            logger.exception("process_mailings loop error (#%s): %s", consecutive_errors, type(exc).__name__)
            await asyncio.sleep(min(10 * (2 ** min(consecutive_errors - 1, 4)), 120))


def build_habit_reminder_text(habit_name: str | None, custom_template: str | None = None) -> str:
    safe_name = html.escape(habit_name or "")
    template = (custom_template or "").strip() or DEFAULT_HABIT_REMINDER_TEXT
    if "{habit_name}" in template:
        return template.replace("{habit_name}", safe_name)
    if safe_name:
        return f"🎗 <b>{safe_name}</b>\n\n{template}"
    return template


async def _process_habit_reminder(session, bot, habit, now_utc: datetime):
    user = await session.get(User, habit.user_id)
    if not user or user.is_blocked:
        return

    timezone_name = user.habit_timezone
    if habit.next_reminder_at is None:
        next_reminder_at = calculate_next_habit_reminder(
            habit.time_target,
            timezone_name,
            now=now_utc,
            last_reminder_at=habit.last_reminder_at,
        )
        claim = await session.execute(
            update(Habit)
            .where(Habit.id == habit.id, Habit.next_reminder_at == None)
            .values(next_reminder_at=utc_naive(next_reminder_at))
        )
        if claim.rowcount:
            await session.commit()
        return

    if as_utc(habit.next_reminder_at) > now_utc:
        return

    due = habit.next_reminder_at
    moscow = resolve_habit_timezone(None)
    now_msk = now_utc.astimezone(moscow).replace(tzinfo=None)
    allowed = next_allowed_reminder_at(now_msk, timezone_name)
    pending = update(Habit).where(
        Habit.id == habit.id, Habit.is_active == True, Habit.next_reminder_at == due,
    )
    if allowed > now_msk:
        deferred = utc_naive(allowed.replace(tzinfo=moscow))
        await session.execute(pending.values(next_reminder_at=deferred))
        await session.commit()
        return

    if habit.last_reminder_at is not None:
        current_local_date = habit_local_now(timezone_name, now_utc).date()
        last_local_date = habit_local_now(timezone_name, habit.last_reminder_at).date()
        if current_local_date == last_local_date:
            next_reminder_at = calculate_next_habit_reminder(
                habit.time_target,
                timezone_name,
                now=now_utc,
                last_reminder_at=habit.last_reminder_at,
            )
            claim = await session.execute(
                update(Habit)
                .where(Habit.id == habit.id, Habit.next_reminder_at == habit.next_reminder_at)
                .values(next_reminder_at=utc_naive(next_reminder_at))
            )
            if claim.rowcount:
                await session.commit()
            return

    if not await automatic_send_allowed(session, habit.user_id, "habit_reminder"):
        return

    next_due = calculate_next_habit_reminder(habit.time_target, timezone_name, now=now_utc)
    claimed_until = utc_naive(now_utc + timedelta(minutes=5))
    claim = await session.execute(pending.values(next_reminder_at=claimed_until))
    await session.commit()
    if not claim.rowcount:
        return

    habit_content = await session.get(Content, "habit_reminder_text")
    text = build_habit_reminder_text(
        habit.name,
        habit_content.text_content if habit_content else None,
    )
    markup = InlineKeyboardBuilder()
    markup.button(text="✅ Сделано!", callback_data=f"habit_done_track_{habit.id}")
    markup.button(text="⚙️ Мои привычки", callback_data="habit_my_list")
    markup.adjust(1)
    reply_markup = markup.as_markup()
    try:
        try:
            await bot.send_message(habit.user_id, text, reply_markup=reply_markup, parse_mode="HTML")
        except TelegramBadRequest as exc:
            if "parse entities" in str(exc).lower() or "entity" in str(exc).lower():
                await bot.send_message(habit.user_id, text, reply_markup=reply_markup, parse_mode=None)
            else:
                raise
    except TelegramRetryAfter as exc:
        values = {"next_reminder_at": utc_naive(now_utc + timedelta(seconds=max(60, exc.retry_after)))}
    except TelegramForbiddenError:
        user.is_blocked = True
        values = {"next_reminder_at": due}
    except Exception:
        logger.warning("Habit reminder delivery failed habit_id=%s", habit.id)
        values = {"next_reminder_at": utc_naive(now_utc + timedelta(minutes=1))}
    else:
        values = {
            "next_reminder_at": utc_naive(next_due),
            "last_reminder_at": utc_naive(now_utc),
        }
    await session.execute(update(Habit).where(
        Habit.id == habit.id, Habit.next_reminder_at == claimed_until
    ).values(**values))
    await session.commit()


async def process_habit_reminders(bot, now: datetime | None = None):
    async with async_session_maker() as session:
        habits = await session.execute(
            select(Habit).where(
                Habit.time_target != None,
                Habit.user_id != None,
                Habit.is_active == True,
            )
        )
        habits = habits.scalars().all()

        for habit in habits:
            try:
                await _process_habit_reminder(session, bot, habit, as_utc(now))
            except Exception:
                logger.exception(
                    "Habit reminder processing failed habit_id=%s user_id=%s",
                    habit.id,
                    habit.user_id,
                )


async def habits_worker(bot):
    while True:
        try:
            await process_habit_reminders(bot)
            worker_heartbeat("habits_worker")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Habits worker error: {e}")
        await asyncio.sleep(60)


async def process_payment_monitor(bot, now: datetime | None = None):
    now = normalize_msk_naive(now)
    kb_markup = payment_alert_keyboard()

    async with async_session_maker() as session:
        conf = await session.get(PaymentConfig, 1)
        if not conf:
            return

        if conf.mode == 'subscription':
            users_expiring = await session.execute(
                select(User).where(User.subscription_end != None)
            )
            users = users_expiring.scalars().all()

            for user in users:
                if user.is_admin:
                    continue
                if not await automatic_send_allowed(session, user.id, "subscription_reminder"):
                    continue
                sub_end = normalize_msk_naive(user.subscription_end)
                end_marker = sub_end.strftime("%Y%m%d%H%M")
                date_str = format_msk(sub_end)

                if sub_end < now:
                    expired_text = await get_notification_text(
                        session,
                        "notif_sub_expired",
                        DEFAULT_NOTIF_SUB_EXPIRED,
                        plan_name="",
                        date=date_str,
                    )
                    expired_key = f"sub_expired:{end_marker}"
                    sent = await send_deduplicated_notification(
                        bot,
                        user.id,
                        expired_text,
                        expired_key,
                        now,
                        reply_markup=kb_markup,
                        window=None,
                        source="subscription_reminder",
                        session_maker=async_session_maker,
                        logger_obj=payments_logger,
                    )
                    if sent:
                        payments_logger.info(f"Subscription expired for user {user.id}")
                    if sent or await was_notification_sent(
                        user.id,
                        expired_key,
                        now,
                        window=None,
                        session_maker=async_session_maker,
                    ):
                        user.subscription_end = None
                        await session.commit()
                else:
                    diff = sub_end - now
                    hours_left = diff.total_seconds() / 3600

                    notify_type = None
                    bucket = None
                    if 47 < hours_left <= 48:
                        notify_type = "48 часов"
                        bucket = "2d"
                    elif 23 < hours_left <= 24:
                        notify_type = "24 часа"
                        bucket = "1d"
                    elif 1 < hours_left <= 2:
                        notify_type = "2 часа"
                        bucket = "2h"

                    if notify_type and bucket:
                        warn_text = await get_notification_text(
                            session,
                            "notif_sub_expiring",
                            DEFAULT_NOTIF_SUB_EXPIRING,
                            time_left=notify_type,
                            date=date_str,
                        )
                        sent = await send_deduplicated_notification(
                            bot,
                            user.id,
                            warn_text,
                            f"sub_expiry_warn:{end_marker}:{bucket}",
                            now,
                            reply_markup=kb_markup,
                            window=None,
                            source="subscription_reminder",
                            session_maker=async_session_maker,
                            logger_obj=payments_logger,
                        )
                        if sent:
                            payments_logger.info(f"Subscription expiry reminder for user {user.id}: {notify_type}")

        elif conf.mode == 'token':
            users_low = await session.execute(
                select(User).where(User.balance <= conf.low_balance_threshold,
                                   User.low_balance_notified == False)
            )
            users = users_low.scalars().all()

            for user in users:
                if not await automatic_send_allowed(session, user.id, "low_balance_reminder"):
                    continue
                if user.is_admin:
                    continue
                low_text = await get_notification_text(
                    session,
                    "notif_low_balance",
                    DEFAULT_NOTIF_LOW_BALANCE,
                    balance=f"{round_tokens(user.balance):g}",
                    threshold=conf.low_balance_threshold,
                )
                payments_logger.info(f"Low token balance reminder for user {user.id}")
                delivered_or_blocked = False
                try:
                    await send_html_with_fallback(bot, user.id, low_text, reply_markup=kb_markup)
                    delivered_or_blocked = True
                except TelegramRetryAfter as e:
                    if e.retry_after <= 30:
                        await asyncio.sleep(e.retry_after)
                        if not await automatic_send_allowed(session, user.id, "low_balance_reminder"):
                            continue
                        try:
                            await send_html_with_fallback(bot, user.id, low_text, reply_markup=kb_markup)
                            delivered_or_blocked = True
                        except TelegramForbiddenError:
                            user.is_blocked = True
                            delivered_or_blocked = True
                        except Exception:
                            payments_logger.warning(f"Retry failed for low balance reminder to user {user.id}")
                except TelegramForbiddenError:
                    user.is_blocked = True
                    delivered_or_blocked = True
                except Exception:
                    payments_logger.warning(f"Failed to send low balance reminder to user {user.id}")
                if delivered_or_blocked:
                    user.low_balance_notified = True
                    await session.commit()

        await session.commit()


async def payment_monitor_worker(bot):
    while True:
        try:
            await process_payment_monitor(bot)
            worker_heartbeat("payment_monitor_worker")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            payments_logger.error(f"Payment monitor error: {e}")

        await asyncio.sleep(3600)


def payment_alert_keyboard():
    from aiogram.utils.keyboard import InlineKeyboardBuilder
    builder = InlineKeyboardBuilder()
    builder.button(text="💳 Продлить доступ к программе", callback_data="open_payment_menu")
    return builder.as_markup()


def main_reminder_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="Главное меню", callback_data="back_to_main_menu_text")
    builder.adjust(1)
    return builder.as_markup()


async def process_main_reminders(bot, now=None):
    async with async_session_maker() as session:
        config = await session.get(BotConfig, 1)
        if not config or not config.main_reminders_enabled:
            return
        users = (await session.scalars(select(User).where(
            User.next_main_reminder_at <= (now or msk_now()), User.is_blocked == False,
        ))).all()
        first = await session.get(Content, "main_reminder_first")
        common = await session.get(Content, "main_reminder_common")
        for user in users:
            current = now or msk_now()
            due = user.next_main_reminder_at
            pending = update(User).where(User.id == user.id, User.next_main_reminder_at == due)
            funnel = await session.get(FunnelState, user.id)
            if (funnel and funnel.is_active) or not await automatic_send_allowed(session, user.id, "main_reminder"):
                await session.execute(pending.values(next_main_reminder_at=None))
                await session.commit()
                continue
            allowed = next_allowed_reminder_at(current, user.habit_timezone)
            if allowed > current:
                await session.execute(pending.values(next_main_reminder_at=allowed))
                await session.commit()
                continue
            lease = current + timedelta(minutes=5)
            claim = await session.execute(pending.values(next_main_reminder_at=lease))
            await session.commit()
            if not claim.rowcount:
                continue
            text = (
                (not user.main_reminder_count and first and first.text_content)
                or (common and common.text_content)
                or "Давно не виделись! Загляни в бот, там много полезного."
            )
            kwargs = dict(reply_markup=main_reminder_keyboard(), link_preview_options=LinkPreviewOptions(is_disabled=True))
            try:
                try:
                    await bot.send_message(user.id, text, parse_mode="HTML", **kwargs)
                except TelegramBadRequest as exc:
                    low_err = str(exc).lower()
                    if any(tok in low_err for tok in ("chat not found", "user is deactivated", "bot was blocked", "forbidden")):
                        raise
                    await bot.send_message(user.id, text, parse_mode=None, **kwargs)
            except TelegramRetryAfter as exc:
                values = {"next_main_reminder_at": current + timedelta(seconds=max(60, exc.retry_after))}
            except TelegramForbiddenError:
                values = {"is_blocked": True, "next_main_reminder_at": None}
            except Exception as exc:
                low_err = str(exc).lower()
                if any(tok in low_err for tok in ("chat not found", "user is deactivated", "bot was blocked", "forbidden")):
                    logger.info("Stopping main reminders for unreachable user_id=%s err=%s", user.id, type(exc).__name__)
                    values = {"is_blocked": True, "next_main_reminder_at": None}
                else:
                    logger.warning("Main reminder delivery failed user_id=%s err=%s", user.id, type(exc).__name__)
                    values = {"next_main_reminder_at": current + timedelta(minutes=1)}
            else:
                values = {
                    "main_reminder_count": User.main_reminder_count + 1,
                    "next_main_reminder_at": current + timedelta(hours=config.main_next_reminder_hours),
                }
            await session.execute(update(User).where(
                User.id == user.id, User.next_main_reminder_at == lease,
            ).values(**values))
            await session.commit()


async def main_bot_reminder_worker(bot):
    while True:
        try:
            await process_main_reminders(bot)
            worker_heartbeat("main_bot_reminder_worker")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Main reminder worker error")
        await asyncio.sleep(60)


async def dispatch_journal_reminder_message(
    bot: Any,
    uid: int,
    reminder_text: str,
    kb: Any,
    is_snooze: bool,
    today: date,
    *,
    claim_time: datetime | None = None,
    now: datetime | None = None,
) -> bool:
    pending = update(JournalSettings).where(JournalSettings.user_id == uid)
    if claim_time is not None:
        pending = pending.where(JournalSettings.snooze_claimed_at == claim_time)
    elif not is_snooze:
        pending = pending.where(JournalSettings.last_reminded_date == today)

    async with async_session_maker() as session:
        user = await session.get(User, uid)
        if not user or user.is_blocked or not await automatic_send_allowed(session, uid, "journal_reminder"):
            if is_snooze:
                await session.execute(pending.values(snooze_until=None, snooze_claimed_at=None))
                await session.commit()
            return False
        # Skip journal reminders when user has no paid access in paid modes (AI-051)
        from handlers import has_paid_access_silent
        if not await has_paid_access_silent(session, uid, topic_slug="journal"):
            if is_snooze:
                await session.execute(pending.values(snooze_until=None, snooze_claimed_at=None))
                await session.commit()
            return False
        if claim_time is not None:
            if await session.scalar(select(JournalSettings.snooze_claimed_at).where(JournalSettings.user_id == uid)) != claim_time:
                return False
            current = now or msk_now()
            allowed = next_allowed_reminder_at(current, user.habit_timezone)
            if allowed > current:
                await session.execute(pending.values(snooze_until=allowed, snooze_claimed_at=None))
                await session.commit()
                return False
        try:
            try:
                await bot.send_message(chat_id=uid, text=reminder_text, reply_markup=kb, parse_mode="HTML")
            except TelegramBadRequest as exc:
                if "parse entities" in str(exc).lower() or "entity" in str(exc).lower():
                    await bot.send_message(chat_id=uid, text=reminder_text, reply_markup=kb, parse_mode=None)
                else:
                    raise
        except TelegramRetryAfter as exc:
            if is_snooze:
                values = {"snooze_claimed_at": None}
                if claim_time is not None:
                    values["snooze_until"] = (now or msk_now()) + timedelta(seconds=max(60, exc.retry_after))
            else:
                values = {"last_reminded_date": None}
            await session.execute(pending.values(**values))
        except TelegramForbiddenError:
            user.is_blocked = True
            if is_snooze:
                await session.execute(pending.values(snooze_until=None, snooze_claimed_at=None))
        except Exception as exc:
            logger.warning(
                "Journal reminder delivery failed user_id=%s is_snooze=%s err=%s",
                uid,
                is_snooze,
                type(exc).__name__,
            )
            if any(reason in str(exc).lower() for reason in ("blocked", "forbidden", "deactivated", "chat not found")):
                user.is_blocked = True
                if is_snooze:
                    await session.execute(pending.values(snooze_until=None, snooze_claimed_at=None))
            elif is_snooze:
                await session.execute(pending.values(snooze_claimed_at=None))
            else:
                await session.execute(pending.values(last_reminded_date=None))
        else:
            if is_snooze:
                await session.execute(pending.values(snooze_until=None, snooze_claimed_at=None))
            await session.commit()
            return True
        await session.commit()
        return False


async def process_journal_reminders(bot, now=None):
    from journal_keyboards import journal_reminder_message_keyboard

    current = now or msk_now()
    today = current.date()
    hhmm = current.strftime("%H:%M")
    settings = JournalSettings
    regular_due = (
        (settings.reminders_enabled == True)
        & (settings.reminder_time <= hhmm)
        & (settings.last_reminded_date.is_(None) | (settings.last_reminded_date < today))
    )
    snooze_due = (settings.snooze_until <= current) & (
        settings.snooze_claimed_at.is_(None) | (settings.snooze_claimed_at < current - timedelta(minutes=5))
    )
    async with async_session_maker() as session:
        candidates = (await session.execute(
            select(settings.user_id, User.habit_timezone).join(User, User.id == settings.user_id)
            .where(User.is_blocked == False, regular_due | snooze_due)
        )).all()
        reminder_content = await session.get(Content, "journal_reminder_text")
        reminder_text = (
            (reminder_content.text_content or "").strip()
            if reminder_content and reminder_content.text_content
            else DEFAULT_JOURNAL_REMINDER_TEXT
        )
    for uid, zone in candidates:
        from time_utils import user_local_date
        user_today = user_local_date(zone, current)
        async with async_session_maker() as session:
            pending = update(settings).where(settings.user_id == uid)
            completed = select(JournalEntry.id).where(
                JournalEntry.user_id == uid, JournalEntry.reflection_date == user_today,
                JournalEntry.status == "completed",
            ).exists()
            # Keep a user-selected snooze when the regular reminder is due too.
            allowed = next_allowed_reminder_at(current, zone)
            await session.execute(pending.where(regular_due, settings.snooze_until.is_(None), ~completed)
                                  .values(last_reminded_date=today, snooze_until=allowed))
            await session.execute(pending.where(regular_due, settings.snooze_until.is_not(None))
                                  .values(last_reminded_date=today))
            await session.execute(pending.where(snooze_due, completed)
                                  .values(snooze_until=None, snooze_claimed_at=None))
            if allowed > current:
                await session.execute(pending.where(snooze_due).values(snooze_until=allowed, snooze_claimed_at=None))
                await session.commit()
                continue
            claim = await session.execute(pending.where(snooze_due, ~completed).values(snooze_claimed_at=current))
            await session.commit()
            if not claim.rowcount:
                continue

        await dispatch_journal_reminder_message(
            bot, uid,
            reminder_text,
            journal_reminder_message_keyboard(), is_snooze=True, today=today, claim_time=current, now=now,
        )


async def journal_reminder_worker(bot):
    from journal_service import recover_stale_journal_ai_operations

    while True:
        try:
            await recover_stale_journal_ai_operations()
        except Exception:
            logger.exception("Error in recover_stale_journal_ai_operations")
        try:
            await process_journal_reminders(bot)
            worker_heartbeat("journal_reminder_worker")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Journal reminder worker error")
        await asyncio.sleep(60)


def get_ai_log_retention_policy() -> dict[str, Any]:
    """Return active AI log retention configuration (deletion is opt-in via AI_LOG_RETENTION_ENABLED=1)."""
    enabled = os.getenv("AI_LOG_RETENTION_ENABLED", "").strip().lower() in ("1", "true", "yes", "on")
    try:
        retention_days = max(7, int(os.getenv("AI_LOG_RETENTION_DAYS", "30")))
    except (TypeError, ValueError):
        retention_days = 30
    try:
        payload_days = max(1, int(os.getenv("AI_LOG_PAYLOAD_RETENTION_DAYS", "7")))
    except (TypeError, ValueError):
        payload_days = 7
    return {
        "enabled": enabled,
        "retention_days": retention_days,
        "payload_retention_days": payload_days,
    }


async def cleanup_old_ai_logs(
    session,
    *,
    retention_days: int = 30,
    payload_retention_days: int = 7,
    now: Optional[datetime] = None,
    dry_run: bool = False,
) -> dict[str, int]:
    """Apply retention policy to technical `ai_logs` table (never deletes user dialogues/diaries/tests).

    - Strips heavy raw payload columns on rows older than `payload_retention_days`.
    - Deletes rows older than `retention_days`.
    - In `dry_run=True`, counts eligible rows without mutating data.
    """
    ref_now = now or datetime.utcnow()
    delete_cutoff = ref_now - timedelta(days=max(1, int(retention_days)))
    payload_cutoff = ref_now - timedelta(days=max(1, int(payload_retention_days)))

    if dry_run:
        from sqlalchemy import func as sa_func
        to_delete = await session.scalar(
            select(sa_func.count(AILog.id)).where(AILog.created_at < delete_cutoff)
        ) or 0
        to_trim = await session.scalar(
            select(sa_func.count(AILog.id)).where(
                AILog.created_at >= delete_cutoff,
                AILog.created_at < payload_cutoff,
                (AILog.request_payload.is_not(None))
                | (AILog.raw_response.is_not(None))
                | (AILog.provider_response_payload.is_not(None)),
            )
        ) or 0
        return {"deleted_rows": int(to_delete), "trimmed_payload_rows": int(to_trim)}

    trim_res = await session.execute(
        update(AILog)
        .where(
            AILog.created_at >= delete_cutoff,
            AILog.created_at < payload_cutoff,
            (AILog.request_payload.is_not(None))
            | (AILog.raw_response.is_not(None))
            | (AILog.provider_response_payload.is_not(None)),
        )
        .values(
            request_payload=None,
            raw_response=None,
            provider_response_payload=None,
        )
    )
    del_res = await session.execute(
        delete(AILog).where(AILog.created_at < delete_cutoff)
    )
    await session.commit()
    return {
        "deleted_rows": int(del_res.rowcount or 0),
        "trimmed_payload_rows": int(trim_res.rowcount or 0),
    }


async def ai_logs_retention_worker(bot=None):
    """Daily maintenance worker for technical `ai_logs` retention (deletion strictly opt-in)."""
    while True:
        try:
            policy = get_ai_log_retention_policy()
            async with async_session_maker() as session:
                if policy["enabled"]:
                    stats = await cleanup_old_ai_logs(
                        session,
                        retention_days=policy["retention_days"],
                        payload_retention_days=policy["payload_retention_days"],
                        dry_run=False,
                    )
                    logger.info(
                        "AI logs retention cleanup executed: deleted=%s trimmed_payloads=%s retention_days=%s payload_days=%s",
                        stats["deleted_rows"],
                        stats["trimmed_payload_rows"],
                        policy["retention_days"],
                        policy["payload_retention_days"],
                    )
                else:
                    stats = await cleanup_old_ai_logs(
                        session,
                        retention_days=policy["retention_days"],
                        payload_retention_days=policy["payload_retention_days"],
                        dry_run=True,
                    )
                    logger.info(
                        "AI logs retention check (dry-run, AI_LOG_RETENTION_ENABLED=0): eligible_delete=%s eligible_trim=%s",
                        stats["deleted_rows"],
                        stats["trimmed_payload_rows"],
                    )
            worker_heartbeat("ai_logs_retention_worker")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("AI logs retention worker error: %s", type(exc).__name__)
        await asyncio.sleep(86400)


async def telegram_network_recovery_worker(bot=None):
    """Periodically probe Telegram API via getMe while a network outage incident is active."""
    from error_reporting import (
        TELEGRAM_NETWORK_RECOVERY_PROBE_INTERVAL_SECONDS,
        has_active_telegram_network_incident,
        record_telegram_network_success,
    )

    interval = max(10, int(TELEGRAM_NETWORK_RECOVERY_PROBE_INTERVAL_SECONDS))
    while True:
        try:
            await asyncio.sleep(interval)
            if bot is not None and has_active_telegram_network_incident():
                await record_telegram_network_success(bot)
            worker_heartbeat("telegram_network_recovery_worker")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Telegram network recovery worker error: %s", type(exc).__name__)
