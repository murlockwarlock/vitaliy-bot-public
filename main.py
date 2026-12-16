import asyncio
import logging
from aiogram import Bot
from aiogram.types import BotCommand, BotCommandScopeDefault, BotCommandScopeChat, ErrorEvent
from sqlalchemy import select

from config import BOT_TOKEN, OWNER_IDS
from fsm_storage import SQLAlchemyFSMStorage
from funnel import router as funnel_router, process_funnel_followups
from landing_webhook import run_landing_webhook_server
from logging_config import setup_logging, get_logger, get_trace_id
from crisis_safety import CrisisSafetyMiddleware
from handlers import (
    SafeCallbackAnswerMiddleware,
    TraceContextMiddleware,
    UserActivityMiddleware,
    install_callback_answer_tracker,
    payment_events_router,
    router,
)
from journal_handlers import router as journal_router
from journal_admin_handlers import router as journal_admin_router
from test_system_handlers import router as test_system_router
from topic_admin_handlers import router as topic_admin_router
from test_set_admin_handlers import router as test_set_admin_router
from database import init_db, async_session_maker, User
from background_worker import (
    ai_logs_retention_worker,
    process_queue,
    process_mailings,
    habits_worker,
    payment_monitor_worker,
    main_bot_reminder_worker,
    journal_reminder_worker,
    telegram_network_recovery_worker,
)
from payment_integrity import (
    create_payment_durable_dispatcher,
    recover_pending_telegram_payments,
    recover_stale_reconciliation_claims,
    telegram_payment_inbox_worker,
)
from subscription_scheduler import subscription_scheduler_worker
from telegram_client import create_telegram_bot
from worker_supervisor import supervise_worker

logger = get_logger("bot")


async def set_commands(bot: Bot):
    # 1. Команды для обычных пользователей (по умолчанию)
    user_commands = [
        BotCommand(command="start", description="🚀 Перезапустить бота"),
        BotCommand(command="menu", description="📱 Главное меню"),
        BotCommand(command="settings", description="⚙️ Настройки профиля"),
        BotCommand(command="subscription", description="💳 Подписка"),
    ]
    await bot.set_my_commands(user_commands, scope=BotCommandScopeDefault())

    # 2. Команды для админов
    admin_commands = [
        BotCommand(command="start", description="🚀 Перезапустить бота"),
        BotCommand(command="menu", description="📱 Главное меню"),
        BotCommand(command="settings", description="⚙️ Настройки профиля"),
        BotCommand(command="subscription", description="💳 Подписка"),
        BotCommand(command="admin", description="⚙️ Админ-панель"),
        BotCommand(command="help", description="📖 Инструкция по настройке"),
    ]

    # Собираем список всех админов (Владельцы + Админы из БД)
    admin_ids = set(OWNER_IDS)

    async with async_session_maker() as session:
        # Ищем тех, кого назначили админом через панель
        result = await session.execute(select(User.id).where(User.is_admin == True))
        db_admins = result.scalars().all()
        for admin_id in db_admins:
            admin_ids.add(admin_id)

    # Проставляем персональное меню каждому админу
    for admin_id in admin_ids:
        try:
            await bot.set_my_commands(admin_commands, scope=BotCommandScopeChat(chat_id=admin_id))
        except Exception as e:
            logger.warning(f"Не удалось обновить меню для админа {admin_id}: {e}")


async def handle_dispatcher_error(event: ErrorEvent, bot: Bot) -> bool:
    """Global Aiogram dispatcher error handler: privacy-safe logs, silent single Telegram glitches, PsychoBot-style alerts."""
    import traceback
    from error_reporting import (
        classify_external_error,
        is_benign_telegram_error,
        is_transient_telegram_network_error,
        notify_admins_about_error,
        record_telegram_network_error,
        sanitize_secret_values,
    )

    exc = event.exception
    update_obj = event.update
    user_id = None
    chat_id = None
    update_kind = "message"
    is_payment_update = False
    payment_event_id = None
    if update_obj is not None:
        pcq = getattr(update_obj, "pre_checkout_query", None)
        sp = getattr(getattr(update_obj, "message", None), "successful_payment", None)
        if pcq is not None:
            is_payment_update = True
            update_kind = "payment"
            pcq_id = getattr(pcq, "id", None)
            if pcq_id:
                payment_event_id = f"pcq:{pcq_id}"
        elif sp is not None:
            is_payment_update = True
            update_kind = "payment"
            chg_id = (
                getattr(sp, "telegram_payment_charge_id", None)
                or getattr(sp, "provider_payment_charge_id", None)
            )
            if chg_id:
                payment_event_id = f"chg:{chg_id}"
        elif getattr(update_obj, "callback_query", None) is not None:
            update_kind = "callback"

        if is_payment_update and not payment_event_id:
            upd_id = getattr(update_obj, "update_id", None)
            if upd_id is not None:
                payment_event_id = f"upd:{upd_id}"

        for attr in ("message", "callback_query", "pre_checkout_query", "edited_message"):
            inner = getattr(update_obj, attr, None)
            if inner is not None:
                fu = getattr(inner, "from_user", None)
                user_id = getattr(fu, "id", None)
                ch = getattr(inner, "chat", None) or getattr(getattr(inner, "message", None), "chat", None)
                chat_id = getattr(ch, "id", None)
                break

    trace_id = get_trace_id()
    method_obj = getattr(exc, "method", None)
    method_name = type(method_obj).__name__ if method_obj is not None else None
    tb_frames = (
        sanitize_secret_values("".join(traceback.format_tb(exc.__traceback__)))[-1500:]
        if getattr(exc, "__traceback__", None) is not None
        else ""
    )

    # 1. Expected / non-actionable Telegram responses (expired callback, blocked user, unchanged edit)
    if not is_payment_update and is_benign_telegram_error(exc):
        logger.warning(
            "Benign Telegram dispatcher error ignored: trace=%s user_id=%s error_type=%s method=%s",
            trace_id,
            user_id,
            type(exc).__name__,
            method_name or "-",
        )
        return True

    # 2. Transient Telegram network/proxy errors: keep single glitches in logs, escalate only prolonged outages
    if not is_payment_update and is_transient_telegram_network_error(exc):
        logger.warning(
            "Transient Telegram network error: trace=%s user_id=%s error_type=%s method=%s\n%s",
            trace_id,
            user_id,
            type(exc).__name__,
            method_name or "-",
            tb_frames,
        )
        # Never show a misleading error toast if AnswerCallbackQuery itself timed out (handler work already ran)
        if (
            method_name != "AnswerCallbackQuery"
            and update_obj is not None
            and getattr(update_obj, "callback_query", None) is not None
        ):
            try:
                await update_obj.callback_query.answer(
                    "⏳ Временная задержка связи с Telegram. Попробуй ещё раз через пару секунд.",
                    show_alert=False,
                )
            except Exception:
                pass
        try:
            await record_telegram_network_error(
                bot=bot,
                exception=exc,
                stage="dispatcher",
                method_name=method_name,
            )
        except Exception:
            pass
        return True

    # 3. Real application, auth, DB, or payment-update errors
    log_level = logger.critical if is_payment_update else logger.error
    log_level(
        "Unhandled dispatcher exception: trace=%s user_id=%s error_type=%s method=%s payment=%s\n%s",
        trace_id,
        user_id,
        type(exc).__name__,
        method_name or "-",
        is_payment_update,
        tb_frames,
    )
    if (
        method_name != "AnswerCallbackQuery"
        and update_obj is not None
        and getattr(update_obj, "callback_query", None) is not None
    ):
        try:
            await update_obj.callback_query.answer("⚠️ Произошла ошибка. Попробуйте ещё раз.", show_alert=False)
        except Exception:
            pass

    cls_code, _ = classify_external_error(exc)
    is_tg_auth = type(exc).__name__ == "TelegramUnauthorizedError"
    if is_payment_update:
        title = "Сбой при обработке платежа"
        stage = "payment_dispatcher"
        what_happened = "Во время обработки платёжного события от Telegram произошла ошибка."
        consequence = "Оплата могла не завершиться автоматически. Платёжные данные требуют проверки."
        action = (
            "Требуется вмешательство администратора: проверьте раздел «Подписки и оплата → Сверка платежей» "
            "и передайте разработчику номер события из строки ниже."
        )
    elif is_tg_auth:
        title = "Ошибка авторизации бота в Telegram"
        stage = "telegram_auth"
        what_happened = "Telegram отклонил токен бота (токен недействителен или отозван)."
        consequence = "Бот не может отвечать пользователям и отправлять уведомления до обновления токена."
        action = "Требуется вмешательство администратора: проверьте и обновите токен бота в настройках сервера."
    else:
        title = "Сбой при нажатии кнопки" if update_kind == "callback" else "Сбой при обработке сообщения"
        stage = "dispatcher_callback" if update_kind == "callback" else "dispatcher"
        if cls_code == "unknown":
            what_happened = "Не удалось обработать действие пользователя; точная причина сбоя не определена."
        else:
            what_happened = "Во время обработки действия пользователя произошла внутренняя ошибка в боте."
        consequence = "Текущий запрос пользователя не был выполнен. Бот продолжает работу."
        action = (
            "Если случай единичный — срочных действий не требуется. "
            "Если ошибка повторяется — передайте разработчику номер события и время из строки ниже."
        )

    try:
        if is_payment_update:
            eff_cooldown_key = (
                f"dispatcher:payment:{payment_event_id}:{type(exc).__name__}"
                if payment_event_id
                else None
            )
        else:
            eff_cooldown_key = f"dispatcher:{stage}:{type(exc).__name__}"
        await notify_admins_about_error(
            bot=bot,
            title=title,
            stage=stage,
            provider="Telegram" if is_tg_auth else None,
            user_id=user_id,
            exception=exc,
            what_happened=what_happened,
            consequence=consequence,
            action=action,
            extra={
                "chat_id": chat_id,
                "error_type": type(exc).__name__,
                "method": method_name,
                "update_kind": update_kind,
                "trace_id": trace_id,
                **({"payment_event_id": payment_event_id} if payment_event_id else {}),
            },
            include_traceback=False,
            cooldown_key=eff_cooldown_key,
            critical=is_payment_update or is_tg_auth,
            trace_id=trace_id,
            event_id=payment_event_id if is_payment_update else None,
        )
    except Exception:
        pass
    return True


async def main():
    setup_logging()
    logger.info("Запуск бота")

    await init_db()

    bot = create_telegram_bot(BOT_TOKEN)
    install_callback_answer_tracker(bot)
    from error_reporting import set_active_bot, set_bot_display_name
    set_active_bot(bot)
    try:
        me = await bot.get_me()
        if getattr(me, "username", None):
            set_bot_display_name(f"@{me.username}")
    except Exception:
        pass
    from followup_admin import router as followup_admin_router
    from ai_logs_admin import router as ai_logs_admin_router
    from automation_admin import router as automation_admin_router
    dp = create_payment_durable_dispatcher(storage=SQLAlchemyFSMStorage())

    @dp.error()
    async def global_dispatcher_error_handler(event: ErrorEvent):
        return await handle_dispatcher_error(event, bot)

    trace_middleware = TraceContextMiddleware()
    crisis_middleware = CrisisSafetyMiddleware()
    activity_middleware = UserActivityMiddleware()
    callback_answer_middleware = SafeCallbackAnswerMiddleware()
    dp.message.outer_middleware(trace_middleware)
    dp.message.outer_middleware(crisis_middleware)
    dp.message.outer_middleware(activity_middleware)
    dp.callback_query.outer_middleware(trace_middleware)
    dp.callback_query.outer_middleware(callback_answer_middleware)
    dp.callback_query.outer_middleware(activity_middleware)
    # Payment events (pre_checkout_query & successful_payment) MUST be included FIRST
    # so no FSM state handler in any router can ever swallow a real paid update!
    dp.include_router(payment_events_router)
    dp.include_router(funnel_router)
    dp.include_router(test_system_router)
    dp.include_router(topic_admin_router)
    dp.include_router(test_set_admin_router)
    dp.include_router(followup_admin_router)
    dp.include_router(ai_logs_admin_router)
    dp.include_router(automation_admin_router)
    dp.include_router(journal_admin_router)
    dp.include_router(journal_router)
    dp.include_router(router)

    await set_commands(bot)

    background_tasks: set[asyncio.Task] = set()

    def _spawn_supervised_worker(factory, name: str) -> asyncio.Task:
        task = asyncio.create_task(
            supervise_worker(factory, name=name, bot=bot),
            name=f"worker:{name}",
        )
        background_tasks.add(task)
        task.add_done_callback(background_tasks.discard)
        return task

    _spawn_supervised_worker(lambda: process_queue(bot), "process_queue")
    _spawn_supervised_worker(lambda: process_mailings(bot), "process_mailings")
    _spawn_supervised_worker(lambda: habits_worker(bot), "habits_worker")
    _spawn_supervised_worker(lambda: payment_monitor_worker(bot), "payment_monitor_worker")
    _spawn_supervised_worker(lambda: process_funnel_followups(bot), "process_funnel_followups")
    _spawn_supervised_worker(lambda: main_bot_reminder_worker(bot), "main_bot_reminder_worker")
    _spawn_supervised_worker(lambda: subscription_scheduler_worker(bot), "subscription_scheduler_worker")
    _spawn_supervised_worker(lambda: run_landing_webhook_server(bot), "webhook_http_server")
    from followups import followup_worker
    _spawn_supervised_worker(lambda: followup_worker(bot), "followup_worker")
    _spawn_supervised_worker(lambda: journal_reminder_worker(bot), "journal_reminder_worker")
    _spawn_supervised_worker(lambda: ai_logs_retention_worker(bot), "ai_logs_retention_worker")
    _spawn_supervised_worker(lambda: telegram_network_recovery_worker(bot), "telegram_network_recovery_worker")

    try:
        async with async_session_maker() as session:
            healed_claims = await recover_stale_reconciliation_claims(session, stale_seconds=0)
            if healed_claims:
                await session.commit()
                logger.info("Восстановлено незавершённых операций сверки после перезапуска: %s", healed_claims)
    except Exception as exc:
        logger.error("Ошибка восстановления зависших операций сверки: %s", exc)

    try:
        recovered_tg_payments = await recover_pending_telegram_payments(bot, stale_seconds=0)
        if recovered_tg_payments:
            logger.info("Восстановлено незавершённых платежей Telegram после перезапуска: %s", recovered_tg_payments)
    except Exception as exc:
        logger.error("Ошибка первичного восстановления очереди платежей Telegram: %s", exc)
    _spawn_supervised_worker(lambda: telegram_payment_inbox_worker(bot), "telegram_payment_inbox_worker")

    try:
        from test_system_handlers import recover_stale_completing_test_attempts
        healed_tests = await recover_stale_completing_test_attempts()
        if healed_tests:
            logger.info("Восстановлено незавершённых попыток тестирования после перезапуска: %s", healed_tests)
    except Exception as exc:
        logger.error("Ошибка восстановления зависших попыток тестирования: %s", type(exc).__name__)

    await bot.delete_webhook(drop_pending_updates=False)
    try:
        await dp.start_polling(bot)
    finally:
        try:
            from automation_events import wait_for_pending_automation_events
            await asyncio.wait_for(wait_for_pending_automation_events(), timeout=10.0)
        except Exception as drain_exc:
            logger.warning("Pending automation events drain interrupted on shutdown: %s", type(drain_exc).__name__)
        for task in list(background_tasks):
            task.cancel()
        if background_tasks:
            await asyncio.gather(*background_tasks, return_exceptions=True)
        await dp.storage.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
