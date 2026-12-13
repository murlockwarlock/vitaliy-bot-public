"""Admin UI for viewing, filtering, inspecting and downloading AI Logs (1:1 with PsychoBot)."""

from __future__ import annotations

import html
import io
import json
import math
import os
import re
import zipfile
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from aiogram import F, Router
from aiogram.types import BufferedInputFile, CallbackQuery, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder
from sqlalchemy import func, or_, select

import keyboards as kb
from ai_logs import (
    AILog,
    REDACTED_PRIVATE_CONTENT_NOTICE,
    ai_log_context_label,
    build_ai_attempt_txt_file,
    format_msk,
    format_safe_metadata_token,
    sanitize_diagnostics_allowlist,
)
from admin_html_preview import truncate_html_preview
from admin_roles import AdminPermission, user_has_permission
from config import should_capture_ai_log_content
from database import User, async_session_maker
from error_reporting import sanitize_secret_values
from logging_config import DEFAULT_LOG_BACKUP_COUNT, DEFAULT_LOG_MAX_BYTES, LOG_DIR
from time_utils import utc_naive
from worker_supervisor import get_active_background_tasks_count, get_workers_status_snapshot

MAX_EXPORT_AI_LOGS = 500
MAX_EXPORT_UNCOMPRESSED_BYTES = 40 * 1024 * 1024
MAX_DIAGNOSTICS_EXPORT_BYTES = 512 * 1024
MAX_DIAGNOSTICS_RECENT_ERRORS = 50


def _safe_int(val: Any, default: Optional[int] = None) -> Optional[int]:
    if val is None or val == "" or str(val).lower() in ("none", "null"):
        return default
    try:
        return int(val)
    except (ValueError, TypeError):
        return default


async def is_system_admin_actor(user_id: int) -> bool:
    return await user_has_permission(user_id, AdminPermission.SYSTEM)


async def is_client_admin_actor(user_id: int) -> bool:
    return await user_has_permission(user_id, AdminPermission.CLIENTS)


async def is_admin_actor(user_id: int) -> bool:
    """Backward-compatible guard for generic system AI logs."""
    return await is_system_admin_actor(user_id)


async def _can_open_ai_log(callback: CallbackQuery, filter_user_id: int | None = None) -> bool:
    if filter_user_id:
        return await is_client_admin_actor(callback.from_user.id)
    return await is_admin_actor(callback.from_user.id)


async def _deny_ai_log_access(event: Message | CallbackQuery) -> None:
    if isinstance(event, CallbackQuery) or hasattr(event, "data"):
        await event.answer("⛔️ Доступ к этому логу запрещён.", show_alert=True)
    else:
        await event.answer("⛔️ Доступ к этому логу запрещён.")


async def _load_authorized_ai_log(
    event: Message | CallbackQuery,
    log_id: int,
    filter_user_id: int | None = None,
) -> AILog | None:
    filter_user_id = filter_user_id if filter_user_id and filter_user_id > 0 else None
    actor_id = getattr(getattr(event, "from_user", None), "id", None)
    if filter_user_id is None:
        allowed = await is_system_admin_actor(actor_id)
    else:
        allowed = await is_client_admin_actor(actor_id)
    if not allowed:
        await _deny_ai_log_access(event)
        return None

    async with async_session_maker() as session:
        log_entry = await session.get(AILog, log_id)
    if log_entry is None:
        if isinstance(event, CallbackQuery) or hasattr(event, "data"):
            await event.answer("Запись лога не найдена.", show_alert=True)
        else:
            await event.answer("Запись лога не найдена.")
        return None
    if filter_user_id is not None and log_entry.user_id != filter_user_id:
        await _deny_ai_log_access(event)
        return None
    return log_entry


router = Router(name="ai_logs_admin")

AI_LOG_PERIOD_LABELS = {
    "all": "всё время",
    "today": "сегодня",
    "7d": "7 дней",
    "30d": "30 дней",
}

AI_LOG_TYPE_LABELS = {
    "all": "все типы",
    "chat": "обычные запросы",
    "followup": "догоняющие",
    "standalone": "автономные",
    "journal": "дневник",
    "journal_summary": "итог дня (дневник)",
    "journal_dynamics": "динамика (дневник)",
    "journal_note": "разбор заметки",
    "vision": "анализ фото",
    "transcription": "транскрибация",
    "image": "генерация фото",
    "image_edit": "редактирование фото",
}

AI_LOG_JOURNAL_TYPES = ("journal_summary", "journal_dynamics", "journal_note")

AI_LOG_STATUS_LABELS = {
    "all": "все статусы",
    "success": "успешные",
    "error": "с ошибками",
}


def _ai_log_period_start(period: str) -> Optional[datetime]:
    now_utc = utc_naive(datetime.now(timezone.utc))
    if period == "today":
        now_msk = now_utc + timedelta(hours=3)
        return now_msk.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(hours=3)
    if period == "7d":
        return now_utc - timedelta(days=7)
    if period == "30d":
        return now_utc - timedelta(days=30)
    return None


def _apply_ai_log_filters(
    query,
    *,
    filter_user_id: Optional[int],
    period: str,
    request_type: str = "all",
    status: str = "all",
):
    if filter_user_id:
        query = query.where(AILog.user_id == filter_user_id)
    period_start = _ai_log_period_start(period)
    if period_start is not None:
        query = query.where(AILog.created_at >= period_start)
    if request_type == "journal":
        query = query.where(AILog.request_type.in_(AI_LOG_JOURNAL_TYPES))
    elif request_type in AI_LOG_TYPE_LABELS and request_type != "all":
        query = query.where(AILog.request_type == request_type)
    if status == "success":
        query = query.where(or_(AILog.status == "success", AILog.status == None))
    elif status == "error":
        query = query.where(AILog.status == "error")
    return query


async def show_ai_logs_list(
    event: Message | CallbackQuery,
    page: int = 0,
    filter_user_id: Optional[int] = None,
    period: str = "all",
    request_type: str = "all",
    status: str = "all",
    back_callback: str = "ai",
):
    PER_PAGE = 8
    period = period if period in AI_LOG_PERIOD_LABELS else "all"
    request_type = request_type if request_type in AI_LOG_TYPE_LABELS else "all"
    status = status if status in AI_LOG_STATUS_LABELS else "all"

    async with async_session_maker() as session:
        query = _apply_ai_log_filters(
            select(AILog),
            filter_user_id=filter_user_id,
            period=period,
            request_type=request_type,
            status=status,
        )

        count_query = select(func.count()).select_from(query.subquery())
        total_count = (await session.execute(count_query)).scalar() or 0
        total_pages = math.ceil(total_count / PER_PAGE) if total_count > 0 else 1
        page = max(0, min(page, total_pages - 1))

        stmt = query.order_by(AILog.created_at.desc()).offset(page * PER_PAGE).limit(PER_PAGE)
        logs = (await session.execute(stmt)).scalars().all()

    if not logs:
        text = "📜 <b>Логи вызовов ИИ пусты.</b>"
        markup = kb.admin_ai_logs_keyboard(
            [],
            page=0,
            total_pages=1,
            filter_user_id=filter_user_id,
            period=period,
            request_type=request_type,
            status=status,
            back_callback=back_callback,
        )
        if getattr(event, "message", None) is not None:
            await event.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
            if hasattr(event, "answer"):
                await event.answer()
        else:
            await event.answer(text, reply_markup=markup, parse_mode="HTML")
        return

    filter_text = f" пользователя <code>ID {filter_user_id}</code>" if filter_user_id else ""
    header = (
        f"📜 <b>Логи вызовов ИИ{filter_text}</b> (Стр. {page + 1}/{total_pages})\n\n"
        f"Период: <b>{AI_LOG_PERIOD_LABELS[period]}</b>\n"
        f"Тип: <b>{AI_LOG_TYPE_LABELS[request_type]}</b>\n"
        f"Статус: <b>{AI_LOG_STATUS_LABELS[status]}</b>\n"
        f"Всего вызовов: <b>{total_count}</b>\nВыберите запись:"
    )

    markup = kb.admin_ai_logs_keyboard(
        logs,
        page=page,
        total_pages=total_pages,
        filter_user_id=filter_user_id,
        period=period,
        request_type=request_type,
        status=status,
        back_callback=back_callback,
    )
    if getattr(event, "message", None) is not None:
        await event.message.edit_text(header, reply_markup=markup, parse_mode="HTML")
        if hasattr(event, "answer"):
            await event.answer()
    else:
        await event.answer(header, reply_markup=markup, parse_mode="HTML")


async def show_ai_log_detail(
    event: Message | CallbackQuery,
    log_id: int,
    page: int = 0,
    filter_user_id: Optional[int] = None,
    period: str = "all",
    request_type: str = "all",
    status: str = "all",
    back_callback: str = "ai",
):
    log_entry = await _load_authorized_ai_log(event, log_id, filter_user_id)
    if log_entry is None:
        return
    async with async_session_maker() as session:
        u = await session.get(User, log_entry.user_id) if log_entry.user_id else None

        if u:
            uname = f"@{u.username}" if getattr(u, "username", None) else (getattr(u, "first_name", None) or getattr(u, "name", None) or "")
            user_info = f"<b>{html.escape(uname)}</b> (ID: {log_entry.user_id})"
        else:
            user_info = f"ID: {log_entry.user_id or 'не указан'}"

        identity_lines = [
            f"📱 <b>Платформа:</b> Telegram",
            f"👤 <b>Пользователь:</b> {user_info}",
            f"🆔 <b>Telegram ID:</b> <code>{log_entry.user_id if log_entry.user_id is not None else 'не указан'}</code>",
        ]
        if u and getattr(u, "name", None):
            identity_lines.append(f"💬 <b>Имя для общения:</b> {html.escape(u.name)}")

    actor_id = getattr(getattr(event, "from_user", None), "id", None)
    can_view_private_content = bool(actor_id and await is_system_admin_actor(actor_id))

    lat_text = f"{log_entry.latency_ms / 1000:.2f} сек" if log_entry.latency_ms is not None else "не измерялось"
    dt_str = format_msk(log_entry.created_at, "%d-%m-%Y %H:%M:%S МСК")
    log_type = getattr(log_entry, "request_type", "chat") or "chat"
    if can_view_private_content:
        request_preview = sanitize_secret_values(log_entry.request_payload or "не зафиксирован")
        prompt_plain = request_preview[:600] + "..." if len(request_preview) > 600 else request_preview
    else:
        prompt_plain = REDACTED_PRIVATE_CONTENT_NOTICE
    prompt_str = html.escape(prompt_plain)

    log_status = getattr(log_entry, "status", None) or "success"
    attempt_no = getattr(log_entry, "attempt_no", None) or 1
    attempt_role = getattr(log_entry, "attempt_role", None) or "primary"
    attempt_role_label = "primary" if attempt_role == "primary" else "fallback"
    group_id = getattr(log_entry, "request_group_id", None)
    group_line = f"🔗 <b>Группа запроса:</b> <code>{group_id}</code>\n" if group_id else ""

    if log_status == "error":
        if can_view_private_content:
            err_type = log_entry.error_type or "UnknownError"
            err_msg = sanitize_secret_values(log_entry.error_message or "не указано")
            err_cls = log_entry.error_classification or "не классифицировано"
            raw_resp_preview = sanitize_secret_values(
                log_entry.provider_response_payload or log_entry.raw_response or "не зафиксирован"
            )
            if len(raw_resp_preview) > 1000:
                raw_resp_preview = raw_resp_preview[:1000] + "\n\n[...] (Полный файл скачайте по кнопке ниже)"
        else:
            err_type = format_safe_metadata_token(log_entry.error_type, "UnknownError")
            err_msg = REDACTED_PRIVATE_CONTENT_NOTICE
            err_cls = format_safe_metadata_token(log_entry.error_classification, "не классифицировано")
            raw_resp_preview = REDACTED_PRIVATE_CONTENT_NOTICE

        diag_info = ""
        if log_entry.diagnostics_json:
            if can_view_private_content:
                diag_plain = sanitize_secret_values(log_entry.diagnostics_json)[:300]
            else:
                safe_diag = sanitize_diagnostics_allowlist(log_entry.diagnostics_json)
                diag_plain = (
                    json.dumps(safe_diag, ensure_ascii=False)[:300]
                    if safe_diag
                    else REDACTED_PRIVATE_CONTENT_NOTICE
                )
            diag_info = f"🔬 <b>Диагностика:</b>\n<code>{html.escape(diag_plain)}</code>\n\n"

        text = (
            f"❌ <b>Ошибка вызова ИИ #{log_entry.id}</b>\n\n"
            + "\n".join(identity_lines)
            + "\n"
            f"🧾 <b>Тип запроса:</b> {html.escape(AI_LOG_TYPE_LABELS.get(log_type, log_type))}\n"
            f"📍 <b>Контекст:</b> {html.escape(ai_log_context_label(log_entry))}\n"
            f"{group_line}"
            f"🤖 <b>Провайдер:</b> <b>{html.escape(log_entry.provider)}</b> (Попытка {attempt_no} / {attempt_role_label})\n"
            f"🧠 <b>Модель:</b> <code>{html.escape(log_entry.model)}</code>\n"
            f"⏱ <b>Время до ошибки:</b> <code>{lat_text}</code>\n"
            f"📅 <b>Дата вызова:</b> {dt_str}\n\n"
            f"🚨 <b>Ошибка приложения:</b>\n"
            f"<code>{html.escape(err_type)}</code>: <code>{html.escape(err_msg[:300])}</code>\n\n"
            f"🏷 <b>Классификация ошибки:</b>\n"
            f"<code>{html.escape(err_cls)}</code>\n\n"
            f"{diag_info}"
            f"📤 <b>Полный payload запроса (превью):</b>\n<code>{prompt_str}</code>\n\n"
            f"📥 <b>Сырой ответ провайдера (Raw Response / Payload):</b>\n"
            f"<code>{html.escape(raw_resp_preview)}</code>"
        )
    else:
        if can_view_private_content:
            raw_resp = sanitize_secret_values(log_entry.raw_response or "")
            raw_plain = raw_resp[:1200] + "\n\n[...] (Полный сырой файл скачайте по кнопке ниже)" if len(raw_resp) > 1200 else raw_resp
        else:
            raw_plain = REDACTED_PRIVATE_CONTENT_NOTICE
        display_raw = html.escape(raw_plain)

        text = (
            f"📄 <b>Детали лога ИИ #{log_entry.id}</b>\n\n"
            + "\n".join(identity_lines)
            + "\n"
            f"🧾 <b>Тип запроса:</b> {html.escape(AI_LOG_TYPE_LABELS.get(log_type, log_type))}\n"
            f"📍 <b>Контекст:</b> {html.escape(ai_log_context_label(log_entry))}\n"
            f"{group_line}"
            f"🤖 <b>Провайдер:</b> <b>{html.escape(log_entry.provider)}</b> (Попытка {attempt_no} / {attempt_role_label})\n"
            f"🧠 <b>Модель:</b> <code>{html.escape(log_entry.model)}</code>\n"
            f"⏱ <b>Время ответа:</b> <code>{lat_text}</code>\n"
            f"📅 <b>Дата вызова:</b> {dt_str}\n\n"
            f"📤 <b>Полный payload запроса (превью):</b>\n<code>{prompt_str}</code>\n\n"
            f"📥 <b>Сырой ответ модели (Raw LLM Output):</b>\n"
            f"<code>{display_raw}</code>"
        )

    if len(text) > 3800:
        text = truncate_html_preview(
            text,
            max_length=3800,
            suffix="\n\n[...] (Полный текст урезан под лимит Telegram. Скачайте файл ниже)",
        )

    markup = kb.admin_ai_log_detail_keyboard(
        log_id,
        page=page,
        filter_user_id=filter_user_id,
        period=period,
        request_type=request_type,
        status=status,
        back_callback=back_callback,
    )
    if getattr(event, "message", None) is not None:
        await event.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
        if hasattr(event, "answer"):
            await event.answer()
    else:
        await event.answer(text, reply_markup=markup, parse_mode="HTML")


async def send_ai_log_file(
    callback: CallbackQuery,
    log_id: int,
    filter_user_id: int | None = None,
):
    log_entry = await _load_authorized_ai_log(callback, log_id, filter_user_id)
    if log_entry is None:
        return

    actor_id = getattr(getattr(callback, "from_user", None), "id", None)
    redact_private = not bool(actor_id and await is_system_admin_actor(actor_id))
    content = build_ai_attempt_txt_file(log_entry, redact_private_content=redact_private)
    file_bytes = content.encode("utf-8")
    safe_provider = re.sub(r"[^A-Za-z0-9_.-]+", "_", log_entry.provider or "provider")
    safe_model = re.sub(r"[^A-Za-z0-9_.-]+", "_", log_entry.model or "model")
    filename = f"ai_log_{log_id}_{safe_provider}_{safe_model}.txt"
    input_file = BufferedInputFile(file_bytes, filename=filename)
    caption = (
        f"📄 Технический лог ИИ #{log_id} (приватное содержимое скрыто)"
        if redact_private
        else f"📄 Полный сырой лог ИИ #{log_id}"
    )
    await callback.message.answer_document(document=input_file, caption=caption)
    await callback.answer()

@router.callback_query(F.data.startswith("admin_ai_logs_"))
async def callback_admin_ai_logs(callback: CallbackQuery):
    if not await is_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    parts = callback.data.split("_")
    page = _safe_int(parts[3] if len(parts) > 3 else None, 0) or 0
    period = parts[4] if len(parts) > 4 and parts[4] in AI_LOG_PERIOD_LABELS else "all"
    request_type = parts[5] if len(parts) > 5 and parts[5] in AI_LOG_TYPE_LABELS else "all"
    status = parts[6] if len(parts) > 6 and parts[6] in AI_LOG_STATUS_LABELS else "all"
    back_callback = parts[-1] if parts[-1] in {"ai", "logs"} else "ai"
    await show_ai_logs_list(
        callback,
        page=page,
        period=period,
        request_type=request_type,
        status=status,
        back_callback=back_callback,
    )


@router.callback_query(F.data.startswith("admin_user_ai_logs_"))
async def callback_admin_user_ai_logs(callback: CallbackQuery):
    if not await is_client_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    parts = callback.data.split("_")
    user_id = _safe_int(parts[4] if len(parts) > 4 else None, None)
    if not user_id:
        await callback.answer("Неверный ID пользователя.", show_alert=True)
        return
    page = _safe_int(parts[5] if len(parts) > 5 else None, 0) or 0
    period = parts[6] if len(parts) > 6 and parts[6] in AI_LOG_PERIOD_LABELS else "all"
    request_type = parts[7] if len(parts) > 7 and parts[7] in AI_LOG_TYPE_LABELS else "all"
    status = parts[8] if len(parts) > 8 and parts[8] in AI_LOG_STATUS_LABELS else "all"
    await show_ai_logs_list(
        callback,
        page=page,
        filter_user_id=user_id,
        period=period,
        request_type=request_type,
        status=status,
        back_callback=parts[-1] if parts[-1] in {"ai", "logs"} else "ai",
    )


@router.callback_query(F.data.startswith("admin_ai_log_file_"))
async def callback_admin_ai_log_file_explicit(callback: CallbackQuery):
    parts = callback.data.split("_")
    filter_user_id = _safe_int(parts[5] if len(parts) > 5 else None, None)
    if not await _can_open_ai_log(callback, filter_user_id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    raw_id = parts[4] if len(parts) > 4 else None
    log_id = _safe_int(raw_id, None)
    if not log_id:
        await callback.answer("Неверный ID лога.", show_alert=True)
        return
    await send_ai_log_file(callback, log_id, filter_user_id)


@router.callback_query(F.data.startswith("admin_ai_log_"))
async def callback_admin_ai_log_detail(callback: CallbackQuery):
    parts = callback.data.split("_")
    if len(parts) > 3 and parts[3] == "file":
        filter_user_id = _safe_int(parts[5] if len(parts) > 5 else None, None)
        if not await _can_open_ai_log(callback, filter_user_id):
            await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
            return
        log_id = _safe_int(parts[4] if len(parts) > 4 else None, None)
        if not log_id:
            await callback.answer("Неверный ID лога.", show_alert=True)
            return
        await send_ai_log_file(callback, log_id, filter_user_id)
        return
    log_id = _safe_int(parts[3] if len(parts) > 3 else None, None)
    raw_filter = parts[5] if len(parts) > 5 else None
    filter_user_id = _safe_int(raw_filter, None) if raw_filter not in (None, "", "0", "None") else None
    if not await _can_open_ai_log(callback, filter_user_id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    if not log_id:
        await callback.answer("Неверный ID лога.", show_alert=True)
        return
    page = _safe_int(parts[4] if len(parts) > 4 else None, 0) or 0
    period = parts[6] if len(parts) > 6 and parts[6] in AI_LOG_PERIOD_LABELS else "all"
    request_type = parts[7] if len(parts) > 7 and parts[7] in AI_LOG_TYPE_LABELS else "all"
    status = parts[8] if len(parts) > 8 and parts[8] in AI_LOG_STATUS_LABELS else "all"
    back_callback = parts[-1] if parts[-1] in {"ai", "logs"} else "ai"
    await show_ai_log_detail(
        callback,
        log_id,
        page=page,
        filter_user_id=filter_user_id,
        period=period,
        request_type=request_type,
        status=status,
        back_callback=back_callback,
    )


@router.callback_query(F.data.startswith("export_ai_logs_"))
async def export_ai_logs_package(callback: CallbackQuery):
    parts = callback.data.split("_")
    raw_filter = parts[3] if len(parts) > 3 else None
    filter_user_id = _safe_int(raw_filter, None) if raw_filter not in (None, "", "0", "None") else None
    if not await _can_open_ai_log(callback, filter_user_id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    period = parts[4] if len(parts) > 4 and parts[4] in AI_LOG_PERIOD_LABELS else "all"
    request_type = parts[5] if len(parts) > 5 and parts[5] in AI_LOG_TYPE_LABELS else "all"
    status = parts[6] if len(parts) > 6 and parts[6] in AI_LOG_STATUS_LABELS else "all"
    actor_id = getattr(getattr(callback, "from_user", None), "id", None)
    redact_private = not bool(actor_id and await is_system_admin_actor(actor_id))
    async with async_session_maker() as session:
        stmt = _apply_ai_log_filters(
            select(AILog).order_by(AILog.created_at.desc()),
            filter_user_id=filter_user_id,
            period=period,
            request_type=request_type,
            status=status,
        ).limit(MAX_EXPORT_AI_LOGS + 1)
        fetched_logs = (await session.execute(stmt)).scalars().all()
    if not fetched_logs:
        await callback.answer("По выбранному фильтру логов нет.", show_alert=True)
        return

    truncated = len(fetched_logs) > MAX_EXPORT_AI_LOGS
    logs = fetched_logs[:MAX_EXPORT_AI_LOGS]

    archive_buffer = io.BytesIO()
    cumulative_bytes = 0
    exported_count = 0
    with zipfile.ZipFile(archive_buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        manifest = []
        for log_entry in logs:
            safe_provider = re.sub(r"[^A-Za-z0-9_.-]+", "_", log_entry.provider or "provider")
            filename = f"ai_log_{log_entry.id}_{safe_provider}.txt"
            txt_payload = build_ai_attempt_txt_file(log_entry, redact_private_content=redact_private)
            encoded_len = len(txt_payload.encode("utf-8"))
            if cumulative_bytes + encoded_len > MAX_EXPORT_UNCOMPRESSED_BYTES and exported_count > 0:
                truncated = True
                break
            cumulative_bytes += encoded_len
            exported_count += 1
            archive.writestr(filename, txt_payload)
            raw_err_type = getattr(log_entry, "error_type", None)
            raw_err_cls = getattr(log_entry, "error_classification", None)
            manifest_entry = {
                "id": log_entry.id,
                "status": getattr(log_entry, "status", None) or "success",
                "request_group_id": getattr(log_entry, "request_group_id", None),
                "attempt_no": getattr(log_entry, "attempt_no", None) or 1,
                "attempt_role": getattr(log_entry, "attempt_role", None) or "primary",
                "created_at": log_entry.created_at.isoformat() if log_entry.created_at else None,
                "user_id": log_entry.user_id,
                "platform": "telegram",
                "provider": log_entry.provider,
                "model": log_entry.model,
                "latency_ms": log_entry.latency_ms,
                "error_type": format_safe_metadata_token(raw_err_type, None) if redact_private else raw_err_type,
                "error_classification": format_safe_metadata_token(raw_err_cls, None) if redact_private else raw_err_cls,
                "http_status": getattr(log_entry, "http_status", None),
                "private_content_redacted": redact_private,
                "file": filename,
            }
            if redact_private:
                diagnostics = sanitize_diagnostics_allowlist(getattr(log_entry, "diagnostics_json", None))
                manifest_entry["provider_code"] = diagnostics.get("provider_code")
                if "trace_id" in diagnostics:
                    manifest_entry["trace_id"] = diagnostics["trace_id"]
                if "usage" in diagnostics:
                    manifest_entry["usage"] = diagnostics["usage"]
                if "cost_usd" in diagnostics:
                    manifest_entry["cost_usd"] = diagnostics["cost_usd"]
            else:
                try:
                    diagnostics = json.loads(getattr(log_entry, "diagnostics_json", None) or "{}")
                except (TypeError, ValueError):
                    diagnostics = {}
                if isinstance(diagnostics, dict):
                    manifest_entry["provider_code"] = diagnostics.get("provider_code")
                    raw_prov_msg = diagnostics.get("provider_message")
                    manifest_entry["provider_message"] = (
                        sanitize_secret_values(raw_prov_msg) if raw_prov_msg is not None else None
                    )
                    if "trace_id" in diagnostics:
                        manifest_entry["trace_id"] = diagnostics.get("trace_id")
                    if "usage" in diagnostics:
                        manifest_entry["usage"] = diagnostics.get("usage")
                    if "cost_usd" in diagnostics:
                        manifest_entry["cost_usd"] = diagnostics.get("cost_usd")
            manifest.append(manifest_entry)
        archive.writestr("manifest.json", json.dumps(manifest, ensure_ascii=False, indent=2))

    archive_buffer.seek(0)
    user_suffix = f"_user_{filter_user_id}" if filter_user_id else ""
    zip_filename = f"ai_logs_{period}{user_suffix}_{datetime.utcnow():%Y%m%d_%H%M%S}.zip"
    input_file = BufferedInputFile(archive_buffer.getvalue(), filename=zip_filename)
    trunc_note = " (урезано по лимиту выгрузки)" if truncated else ""
    privacy_note = " • приватное содержимое скрыто" if redact_private else ""
    await callback.message.answer_document(
        document=input_file,
        caption=f"📦 Логи ИИ: {exported_count} шт.{trunc_note}, период — {AI_LOG_PERIOD_LABELS[period]}{privacy_note}",
    )
    await callback.answer()


# ==============================================================================
# AI Diagnostics Dashboard («📊 Диагностика ИИ»)
# ==============================================================================

AI_DIAG_PERIOD_LABELS = {
    "24h": "24 часа",
    "7d": "7 дней",
    "30d": "30 дней",
    "all": "всё время",
}

AI_SCENARIO_LABELS = {
    "chat": "Диалоги (chat)",
    "journal_summary": "Дневник: итог дня",
    "journal_dynamics": "Дневник: динамика",
    "journal_note": "Дневник: заметка",
    "session_summary": "Итог сессии",
    "test_interpretation": "Тесты",
    "followup": "Догоняющие (followup)",
    "vision": "Фото (vision)",
    "transcription": "Аудио (ASR)",
    "image_generation": "Генерация фото",
    "image_edit": "Редактирование фото",
    "standalone": "Разовый вызов",
}


def _diag_period_start(period: str) -> Optional[datetime]:
    now_utc = datetime.utcnow()
    if period == "24h":
        return now_utc - timedelta(hours=24)
    if period == "7d":
        return now_utc - timedelta(days=7)
    if period == "30d":
        return now_utc - timedelta(days=30)
    return None


def _extract_row_usage_cost(log_entry: AILog) -> tuple[Optional[int], Optional[int], Optional[int], Optional[float]]:
    p_tok = getattr(log_entry, "prompt_tokens", None)
    c_tok = getattr(log_entry, "completion_tokens", None)
    t_tok = getattr(log_entry, "total_tokens", None)
    cost = getattr(log_entry, "cost_usd", None)

    if p_tok is None or c_tok is None or cost is None:
        safe_diag = sanitize_diagnostics_allowlist(getattr(log_entry, "diagnostics_json", None))
        if isinstance(safe_diag, dict):
            usage = safe_diag.get("usage")
            if isinstance(usage, dict):
                if p_tok is None and isinstance(usage.get("prompt_tokens"), int):
                    p_tok = usage["prompt_tokens"]
                if c_tok is None and isinstance(usage.get("completion_tokens"), int):
                    c_tok = usage["completion_tokens"]
                if t_tok is None and isinstance(usage.get("total_tokens"), int):
                    t_tok = usage["total_tokens"]
            if cost is None and isinstance(safe_diag.get("cost_usd"), (int, float)) and not isinstance(safe_diag.get("cost_usd"), bool):
                cost = float(safe_diag["cost_usd"])
    if t_tok is None and (p_tok is not None or c_tok is not None):
        t_tok = (p_tok or 0) + (c_tok or 0)
    return p_tok, c_tok, t_tok, (float(cost) if isinstance(cost, (int, float)) and not isinstance(cost, bool) else None)


def _compute_percentile(sorted_vals: list[int], pct: float) -> Optional[int]:
    if not sorted_vals:
        return None
    idx = int(math.ceil((pct / 100.0) * len(sorted_vals))) - 1
    idx = max(0, min(idx, len(sorted_vals) - 1))
    return sorted_vals[idx]


def _collect_log_files_summary() -> dict[str, Any]:
    total_bytes = 0
    file_count = 0
    files_info: list[dict[str, Any]] = []
    if os.path.isdir(LOG_DIR):
        try:
            for fname in sorted(os.listdir(LOG_DIR)):
                fpath = os.path.join(LOG_DIR, fname)
                if os.path.isfile(fpath):
                    size = os.path.getsize(fpath)
                    total_bytes += size
                    file_count += 1
                    files_info.append({"name": fname, "size_bytes": size})
        except OSError:
            pass
    return {
        "log_dir": LOG_DIR,
        "file_count": file_count,
        "total_bytes": total_bytes,
        "max_bytes_per_file": DEFAULT_LOG_MAX_BYTES,
        "backup_count": DEFAULT_LOG_BACKUP_COUNT,
        "files": files_info[:25],
    }


async def build_ai_diagnostics_snapshot(session, period: str = "24h") -> dict[str, Any]:
    """Compute privacy-safe operational AI diagnostics snapshot from `ai_logs`, workers, and log files.

    Never substitutes 0 for unknown provider API costs: tracks `known_cost_usd`, `known_cost_count`,
    and `unknown_cost_count` separately for totals and every breakdown group.
    """
    from background_worker import get_ai_log_retention_policy

    eff_period = period if period in AI_DIAG_PERIOD_LABELS else "24h"
    start_dt = _diag_period_start(eff_period)

    stmt = select(AILog).order_by(AILog.created_at.desc())
    if start_dt is not None:
        stmt = stmt.where(AILog.created_at >= start_dt)
    rows = (await session.execute(stmt)).scalars().all()

    total_db_rows = int((await session.scalar(select(func.count(AILog.id)))) or 0)
    oldest_row_dt = await session.scalar(select(func.min(AILog.created_at)))

    total_requests = len(rows)
    error_count = 0
    success_count = 0
    fallback_total = 0
    fallback_success = 0
    fallback_errors = 0
    latencies: list[int] = []

    known_cost_usd_total = 0.0
    known_cost_count = 0
    unknown_cost_count = 0
    prompt_tokens_total = 0
    completion_tokens_total = 0
    known_tokens_count = 0

    def _new_bucket() -> dict[str, Any]:
        return {
            "requests": 0,
            "errors": 0,
            "fallbacks": 0,
            "known_cost_usd": 0.0,
            "known_cost_count": 0,
            "unknown_cost_count": 0,
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "latency_sum": 0,
            "latency_count": 0,
        }

    by_provider: dict[str, dict[str, Any]] = {}
    by_model: dict[str, dict[str, Any]] = {}
    by_scenario: dict[str, dict[str, Any]] = {}
    error_categories: dict[str, int] = {}
    recent_errors: list[dict[str, Any]] = []

    for row in rows:
        is_err = (getattr(row, "status", None) or "success") == "error"
        is_fb = (getattr(row, "attempt_role", None) or "primary") == "fallback"
        if is_err:
            error_count += 1
            cat = format_safe_metadata_token(getattr(row, "error_classification", None), "unknown")
            error_categories[cat] = error_categories.get(cat, 0) + 1
            if len(recent_errors) < MAX_DIAGNOSTICS_RECENT_ERRORS:
                recent_errors.append(
                    {
                        "id": row.id,
                        "created_at": row.created_at.isoformat() if row.created_at else None,
                        "provider": format_safe_metadata_token(row.provider, "unknown"),
                        "model": format_safe_metadata_token(row.model, "unknown"),
                        "scenario": format_safe_metadata_token(getattr(row, "request_type", None), "chat"),
                        "attempt_role": format_safe_metadata_token(getattr(row, "attempt_role", None), "primary"),
                        "error_classification": cat,
                        "error_type": format_safe_metadata_token(getattr(row, "error_type", None), "Error"),
                        "http_status": getattr(row, "http_status", None),
                        "latency_ms": getattr(row, "latency_ms", None),
                        "request_group_id": format_safe_metadata_token(getattr(row, "request_group_id", None), None),
                    }
                )
        else:
            success_count += 1

        if is_fb:
            fallback_total += 1
            if is_err:
                fallback_errors += 1
            else:
                fallback_success += 1

        lat = getattr(row, "latency_ms", None)
        if isinstance(lat, int) and lat >= 0:
            latencies.append(lat)

        p_tok, c_tok, _, cost = _extract_row_usage_cost(row)
        if cost is not None:
            known_cost_usd_total += cost
            known_cost_count += 1
        else:
            unknown_cost_count += 1
        if p_tok is not None or c_tok is not None:
            known_tokens_count += 1
            prompt_tokens_total += p_tok or 0
            completion_tokens_total += c_tok or 0

        prov_key = format_safe_metadata_token(row.provider, "unknown")
        model_key = f"{prov_key}/{format_safe_metadata_token(row.model, 'unknown')}"
        scen_key = format_safe_metadata_token(getattr(row, "request_type", None), "chat")

        for mapping, key in ((by_provider, prov_key), (by_model, model_key), (by_scenario, scen_key)):
            bucket = mapping.setdefault(key, _new_bucket())
            bucket["requests"] += 1
            if is_err:
                bucket["errors"] += 1
            if is_fb:
                bucket["fallbacks"] += 1
            if cost is not None:
                bucket["known_cost_usd"] += cost
                bucket["known_cost_count"] += 1
            else:
                bucket["unknown_cost_count"] += 1
            if p_tok is not None:
                bucket["prompt_tokens"] += p_tok
            if c_tok is not None:
                bucket["completion_tokens"] += c_tok
            if isinstance(lat, int) and lat >= 0:
                bucket["latency_sum"] += lat
                bucket["latency_count"] += 1

    def _finalize_buckets(mapping: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
        items = []
        for key, b in mapping.items():
            avg_ms = int(round(b["latency_sum"] / b["latency_count"])) if b["latency_count"] > 0 else None
            items.append(
                {
                    "key": key,
                    "requests": b["requests"],
                    "errors": b["errors"],
                    "error_rate_pct": round((b["errors"] / b["requests"]) * 100.0, 1) if b["requests"] else 0.0,
                    "fallbacks": b["fallbacks"],
                    "known_cost_usd": round(b["known_cost_usd"], 6) if b["known_cost_count"] > 0 else None,
                    "known_cost_count": b["known_cost_count"],
                    "unknown_cost_count": b["unknown_cost_count"],
                    "prompt_tokens": b["prompt_tokens"],
                    "completion_tokens": b["completion_tokens"],
                    "avg_latency_ms": avg_ms,
                }
            )
        items.sort(key=lambda x: (-x["requests"], x["key"]))
        return items

    latencies.sort()
    avg_latency_ms = int(round(sum(latencies) / len(latencies))) if latencies else None
    p95_latency_ms = _compute_percentile(latencies, 95.0)
    max_latency_ms = latencies[-1] if latencies else None

    workers = get_workers_status_snapshot()
    retention_policy = get_ai_log_retention_policy()
    log_files = _collect_log_files_summary()

    return {
        "generated_at_utc": datetime.utcnow().isoformat(),
        "period": eff_period,
        "summary": {
            "total_requests": total_requests,
            "success_count": success_count,
            "error_count": error_count,
            "error_rate_pct": round((error_count / total_requests) * 100.0, 1) if total_requests else 0.0,
            "fallback_total": fallback_total,
            "fallback_success": fallback_success,
            "fallback_errors": fallback_errors,
            "fallback_rate_pct": round((fallback_total / total_requests) * 100.0, 1) if total_requests else 0.0,
            "avg_latency_ms": avg_latency_ms,
            "p95_latency_ms": p95_latency_ms,
            "max_latency_ms": max_latency_ms,
            "known_cost_usd": round(known_cost_usd_total, 6) if known_cost_count > 0 else None,
            "known_cost_count": known_cost_count,
            "unknown_cost_count": unknown_cost_count,
            "prompt_tokens_total": prompt_tokens_total,
            "completion_tokens_total": completion_tokens_total,
            "known_tokens_count": known_tokens_count,
        },
        "by_provider": _finalize_buckets(by_provider),
        "by_model": _finalize_buckets(by_model),
        "by_scenario": _finalize_buckets(by_scenario),
        "error_categories": error_categories,
        "recent_errors": recent_errors,
        "workers": workers,
        "active_background_tasks": get_active_background_tasks_count(),
        "storage_and_logging": {
            "ai_logs_total_rows": total_db_rows,
            "ai_logs_oldest_at": oldest_row_dt.isoformat() if oldest_row_dt else None,
            "capture_private_content": should_capture_ai_log_content(),
            "retention_policy": retention_policy,
            "file_logs": log_files,
        },
    }


def _format_cost_summary(known_cost_usd: Optional[float], known_cnt: int, unknown_cnt: int) -> str:
    if known_cnt > 0 and known_cost_usd is not None:
        base = f"${known_cost_usd:.4f}"
        if unknown_cnt > 0:
            return f"{base} (+{unknown_cnt} без цены)"
        return base
    if unknown_cnt > 0:
        return f"неизвестна ({unknown_cnt} без цены)"
    return "—"


def _format_ms(val: Optional[int]) -> str:
    if val is None:
        return "—"
    if val >= 1000:
        return f"{val / 1000:.2f} с"
    return f"{val} мс"


def ai_diagnostics_keyboard(period: str = "24h"):
    builder = InlineKeyboardBuilder()
    for p_key, p_label in AI_DIAG_PERIOD_LABELS.items():
        prefix = "✅ " if p_key == period else ""
        builder.button(text=f"{prefix}{p_label}", callback_data=f"admin_ai_diagnostics_{p_key}")
    log_period = "today" if period == "24h" else (period if period in AI_LOG_PERIOD_LABELS else "all")
    builder.button(
        text="❌ Последние ошибки (детали)",
        callback_data=f"admin_ai_logs_0_{log_period}_all_error_ai",
    )
    builder.button(
        text="📦 Выгрузить диагностику (JSON)",
        callback_data=f"export_ai_diagnostics_{period}",
    )
    builder.button(text="🔄 Обновить", callback_data=f"admin_ai_diagnostics_{period}")
    builder.button(text="⬅️ Назад", callback_data="admin_ai_settings")
    builder.adjust(4, 1, 1, 2)
    return builder.as_markup()


def format_ai_diagnostics_html(snapshot: dict[str, Any]) -> str:
    s = snapshot["summary"]
    period = snapshot["period"]
    period_label = AI_DIAG_PERIOD_LABELS.get(period, period)

    lines = [
        f"📊 <b>Диагностика ИИ</b> ({html.escape(period_label)})\n",
        "<b>1. Запросы и надёжность</b>",
        f"▫️ Всего попыток: <b>{s['total_requests']}</b> (✅ {s['success_count']} | ❌ {s['error_count']})",
        f"▫️ Доля ошибок: <b>{s['error_rate_pct']:.1f}%</b>",
        f"▫️ Fallback-попыток: <b>{s['fallback_total']}</b> ({s['fallback_rate_pct']:.1f}% | ✅ {s['fallback_success']} / ❌ {s['fallback_errors']})",
        f"▫️ Длительность: avg <b>{_format_ms(s['avg_latency_ms'])}</b> | p95 <b>{_format_ms(s['p95_latency_ms'])}</b> | max <b>{_format_ms(s['max_latency_ms'])}</b>",
        f"▫️ Расход API: <b>{html.escape(_format_cost_summary(s['known_cost_usd'], s['known_cost_count'], s['unknown_cost_count']))}</b>",
        f"▫️ Токены (изв. в {s['known_tokens_count']} зап.): in <b>{s['prompt_tokens_total']:,}</b> / out <b>{s['completion_tokens_total']:,}</b>",
    ]

    if snapshot["by_provider"]:
        lines.append("\n<b>2. По провайдерам</b>")
        for item in snapshot["by_provider"][:5]:
            cost_s = _format_cost_summary(item["known_cost_usd"], item["known_cost_count"], item["unknown_cost_count"])
            lines.append(
                f"▫️ <b>{html.escape(item['key'])}</b>: {item['requests']} зап., ❌ {item['errors']} ({item['error_rate_pct']:.1f}%), "
                f"avg {_format_ms(item['avg_latency_ms'])}, {html.escape(cost_s)}"
            )

    if snapshot["by_model"]:
        lines.append("\n<b>3. Топ моделей</b>")
        for item in snapshot["by_model"][:5]:
            cost_s = _format_cost_summary(item["known_cost_usd"], item["known_cost_count"], item["unknown_cost_count"])
            lines.append(
                f"▫️ <code>{html.escape(item['key'])}</code>: {item['requests']} зап., ❌ {item['errors']}, {html.escape(cost_s)}"
            )

    if snapshot["by_scenario"]:
        lines.append("\n<b>4. По сценариям</b>")
        for item in snapshot["by_scenario"][:6]:
            label = AI_SCENARIO_LABELS.get(item["key"], item["key"])
            cost_s = _format_cost_summary(item["known_cost_usd"], item["known_cost_count"], item["unknown_cost_count"])
            lines.append(
                f"▫️ {html.escape(label)}: {item['requests']} зап., ❌ {item['errors']}, {html.escape(cost_s)}"
            )

    if snapshot["recent_errors"]:
        lines.append("\n<b>5. Последние ошибки</b>")
        for err in snapshot["recent_errors"][:5]:
            http_part = f" HTTP {err['http_status']}" if err.get("http_status") else ""
            lines.append(
                f"▫️ #{err['id']} [{html.escape(err['provider'])}/{html.escape(err['scenario'])}] "
                f"<code>{html.escape(err['error_classification'])}{http_part}</code>"
            )

    workers = snapshot["workers"]
    lines.append("\n<b>6. Фоновые процессы</b>")
    if workers:
        running_cnt = sum(1 for w in workers if w["status"] == "running")
        degraded = [w for w in workers if w["status"] == "degraded" or w["restart_count"] > 0]
        lines.append(
            f"▫️ Воркеры: <b>{running_cnt}/{len(workers)}</b> активны | ad-hoc задач: <b>{snapshot['active_background_tasks']}</b>"
        )
        for w in degraded[:4]:
            lines.append(
                f"   ⚠️ {html.escape(w['name'])}: {html.escape(w['status'])}, рестартов={w['restart_count']}, "
                f"ошибка={html.escape(str(w.get('last_error_type') or '—'))}"
            )
    else:
        lines.append(f"▫️ Реестр воркеров пуст (ad-hoc задач: {snapshot['active_background_tasks']})")

    st = snapshot["storage_and_logging"]
    rp = st["retention_policy"]
    fl = st["file_logs"]
    total_mb = fl["total_bytes"] / (1024 * 1024)
    max_mb = fl["max_bytes_per_file"] // (1024 * 1024)
    lines.append("\n<b>7. Логирование и хранение</b>")
    lines.append(
        f"▫️ Файлы логов: {fl['file_count']} шт., <b>{total_mb:.1f} МБ</b> "
        f"(ротация {max_mb} МБ × {fl['backup_count']})"
    )
    lines.append(
        f"▫️ Таблица ai_logs: <b>{st['ai_logs_total_rows']}</b> строк | "
        f"автоочистка: <b>{'ВКЛ' if rp['enabled'] else 'ВЫКЛ (dry-run)'}</b> "
        f"({rp['retention_days']}д / payload {rp['payload_retention_days']}д)"
    )
    lines.append(
        f"▫️ Захват приватного текста: <b>{'ВКЛ' if st['capture_private_content'] else 'ВЫКЛ (безопасно)'}</b>"
    )

    text = "\n".join(lines)
    if len(text) > 3950:
        text = truncate_html_preview(text, max_length=3950, suffix="\n\n[...] (Подробности в JSON-выгрузке)")
    return text


async def show_ai_diagnostics(event: Message | CallbackQuery, period: str = "24h"):
    eff_period = period if period in AI_DIAG_PERIOD_LABELS else "24h"
    async with async_session_maker() as session:
        snapshot = await build_ai_diagnostics_snapshot(session, period=eff_period)
    text = format_ai_diagnostics_html(snapshot)
    markup = ai_diagnostics_keyboard(eff_period)
    if getattr(event, "message", None) is not None:
        try:
            await event.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
        except Exception:
            await event.message.answer(text, reply_markup=markup, parse_mode="HTML")
        if hasattr(event, "answer"):
            await event.answer()
    else:
        await event.answer(text, reply_markup=markup, parse_mode="HTML")


@router.callback_query(F.data == "admin_ai_diagnostics")
async def callback_admin_ai_diagnostics_default(callback: CallbackQuery):
    if not await is_system_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    await show_ai_diagnostics(callback, period="24h")


@router.callback_query(F.data.startswith("admin_ai_diagnostics_"))
async def callback_admin_ai_diagnostics_period(callback: CallbackQuery):
    if not await is_system_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    period = callback.data.removeprefix("admin_ai_diagnostics_")
    await show_ai_diagnostics(callback, period=period)


@router.callback_query(F.data.startswith("export_ai_diagnostics_"))
async def callback_export_ai_diagnostics(callback: CallbackQuery):
    if not await is_system_admin_actor(callback.from_user.id):
        await callback.answer("⛔️ Доступ запрещён.", show_alert=True)
        return
    period = callback.data.removeprefix("export_ai_diagnostics_")
    eff_period = period if period in AI_DIAG_PERIOD_LABELS else "24h"
    async with async_session_maker() as session:
        snapshot = await build_ai_diagnostics_snapshot(session, period=eff_period)
    payload_str = sanitize_secret_values(json.dumps(snapshot, ensure_ascii=False, indent=2))
    payload_bytes = payload_str.encode("utf-8")
    if len(payload_bytes) > MAX_DIAGNOSTICS_EXPORT_BYTES:
        snapshot["recent_errors"] = snapshot["recent_errors"][:15]
        snapshot["truncated"] = True
        payload_bytes = sanitize_secret_values(
            json.dumps(snapshot, ensure_ascii=False, indent=2)
        ).encode("utf-8")[:MAX_DIAGNOSTICS_EXPORT_BYTES]

    filename = f"ai_diagnostics_{eff_period}_{datetime.utcnow():%Y%m%d_%H%M%S}.json"
    input_file = BufferedInputFile(payload_bytes, filename=filename)
    await callback.message.answer_document(
        document=input_file,
        caption=(
            f"📊 Диагностика ИИ ({AI_DIAG_PERIOD_LABELS[eff_period]}) • "
            f"запросов: {snapshot['summary']['total_requests']}, ошибок: {snapshot['summary']['error_count']} • "
            "приватные тексты и секреты исключены"
        ),
    )
    await callback.answer()


from admin_roles import install_admin_router_guards as _install_admin_router_guards

_install_admin_router_guards(router)
