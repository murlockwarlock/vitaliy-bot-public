"""Admin UI for viewing, filtering, inspecting and downloading AI Logs (1:1 with PsychoBot)."""

from __future__ import annotations

import html
import io
import json
import math
import re
import zipfile
from datetime import datetime, timedelta
from typing import Any, Optional

from aiogram import F, Router
from aiogram.types import BufferedInputFile, CallbackQuery, Message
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
from database import User, async_session_maker
from error_reporting import sanitize_secret_values

MAX_EXPORT_AI_LOGS = 500
MAX_EXPORT_UNCOMPRESSED_BYTES = 40 * 1024 * 1024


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
}

AI_LOG_STATUS_LABELS = {
    "all": "все статусы",
    "success": "успешные",
    "error": "с ошибками",
}


def _ai_log_period_start(period: str) -> Optional[datetime]:
    now_utc = datetime.utcnow()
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
    if request_type in AI_LOG_TYPE_LABELS and request_type != "all":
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

    lat_text = f"{log_entry.latency_ms / 1000:.2f} сек" if log_entry.latency_ms else "не измерялось"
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


from admin_roles import install_admin_router_guards as _install_admin_router_guards

_install_admin_router_guards(router)
