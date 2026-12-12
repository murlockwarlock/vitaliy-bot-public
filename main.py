import asyncio
import logging
from aiogram import Bot
from aiogram.types import BotCommand, BotCommandScopeDefault, BotCommandScopeChat
from aiogram.fsm.storage.memory import MemoryStorage
from sqlalchemy import select

from config import BOT_TOKEN, OWNER_IDS
from funnel import router as funnel_router, process_funnel_followups
from landing_webhook import run_landing_webhook_server
from logging_config import setup_logging, get_logger
from crisis_safety import CrisisSafetyMiddleware
from handlers import payment_events_router, router, TraceContextMiddleware, UserActivityMiddleware
from journal_handlers import router as journal_router
from journal_admin_handlers import router as journal_admin_router
from test_system_handlers import router as test_system_router
from topic_admin_handlers import router as topic_admin_router
from test_set_admin_handlers import router as test_set_admin_router
from database import init_db, async_session_maker, User
from background_worker import process_queue, process_mailings, habits_worker, payment_monitor_worker, main_bot_reminder_worker, journal_reminder_worker
from payment_integrity import (
    create_payment_durable_dispatcher,
    recover_pending_telegram_payments,
    recover_stale_reconciliation_claims,
    telegram_payment_inbox_worker,
)
from subscription_scheduler import subscription_scheduler_worker
from telegram_client import create_telegram_bot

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


async def main():
    setup_logging()
    logger.info("Запуск бота")

    await init_db()

    bot = create_telegram_bot(BOT_TOKEN)
    from error_reporting import set_active_bot
    set_active_bot(bot)
    from followup_admin import router as followup_admin_router
    from ai_logs_admin import router as ai_logs_admin_router
    from automation_admin import router as automation_admin_router
    dp = create_payment_durable_dispatcher(storage=MemoryStorage())
    trace_middleware = TraceContextMiddleware()
    crisis_middleware = CrisisSafetyMiddleware()
    activity_middleware = UserActivityMiddleware()
    dp.message.outer_middleware(trace_middleware)
    dp.message.outer_middleware(crisis_middleware)
    dp.message.outer_middleware(activity_middleware)
    dp.callback_query.outer_middleware(trace_middleware)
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

    def _spawn_monitored_task(coro, name: str) -> asyncio.Task:
        task = asyncio.create_task(coro, name=name)

        def _on_done(finished: asyncio.Task) -> None:
            if finished.cancelled():
                return
            exc = finished.exception()
            if exc is not None:
                logger.critical("Фоновая задача %s неожиданно завершилась с ошибкой: %s", name, exc, exc_info=exc)

        task.add_done_callback(_on_done)
        return task

    _spawn_monitored_task(process_queue(bot), "process_queue")
    _spawn_monitored_task(process_mailings(bot), "process_mailings")
    _spawn_monitored_task(habits_worker(bot), "habits_worker")
    _spawn_monitored_task(payment_monitor_worker(bot), "payment_monitor_worker")
    _spawn_monitored_task(process_funnel_followups(bot), "process_funnel_followups")
    _spawn_monitored_task(main_bot_reminder_worker(bot), "main_bot_reminder_worker")
    _spawn_monitored_task(subscription_scheduler_worker(bot), "subscription_scheduler_worker")
    _spawn_monitored_task(run_landing_webhook_server(bot), "webhook_http_server")
    from followups import followup_worker
    _spawn_monitored_task(followup_worker(bot), "followup_worker")
    _spawn_monitored_task(journal_reminder_worker(bot), "journal_reminder_worker")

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
    _spawn_monitored_task(telegram_payment_inbox_worker(bot), "telegram_payment_inbox_worker")

    await bot.delete_webhook(drop_pending_updates=False)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
