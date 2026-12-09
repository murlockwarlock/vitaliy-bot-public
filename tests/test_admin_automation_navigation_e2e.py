"""Behavioral / E2E tests for VitaliyBot admin Automations & Notifications navigation.

All flows execute real aiogram updates through the real router stack from main.py,
clicking real bot-generated callback buttons and verifying actual screens, HTML validity,
callback routing, FSM state, role permissions, and SQLite DB persistence.
"""

from __future__ import annotations

import os
import sys
import unittest
from datetime import datetime
from types import SimpleNamespace
from typing import Any, AsyncGenerator, Dict, Optional
from unittest.mock import AsyncMock, patch

os.environ.setdefault("TESTING", "1")
os.environ.setdefault("BOT_TOKEN", "123456:TEST_TOKEN")
os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:////tmp/vitaliy_admin_nav_e2e.db")
sys.modules.setdefault(
    "vector_store",
    SimpleNamespace(get_collection=lambda: None, get_active_path=lambda: None),
)

from aiogram import Bot, Dispatcher
from aiogram.client.session.base import BaseSession
from aiogram.exceptions import TelegramBadRequest
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.methods import (
    AnswerCallbackQuery,
    DeleteMessage,
    EditMessageCaption,
    EditMessageReplyMarkup,
    EditMessageText,
    GetMe,
    SendChatAction,
    SendDocument,
    SendMessage,
    SendPhoto,
    SendVideo,
    TelegramMethod,
)
from aiogram.methods.base import TelegramType
from aiogram.types import (
    CallbackQuery,
    Chat,
    Document,
    InlineKeyboardMarkup,
    Message,
    MessageEntity,
    PhotoSize,
    Update,
    User as TgUser,
    Video,
)
from sqlalchemy import select

import ai_logs_admin
import automation_admin
import followup_admin
import funnel
import handlers
import journal_admin_handlers
import journal_handlers
import test_set_admin_handlers
import test_system_handlers
import topic_admin_handlers
from admin_html_preview import _HTMLPreviewParser
from admin_roles import AdminRole
from config import OWNER_IDS
from content_service import invalidate_content_cache
from database import (
    Base,
    BotConfig,
    Content,
    ContentMedia,
    HabitConfig,
    PaymentConfig,
    SubscriptionConfig,
    User,
    async_session_maker,
    engine,
    init_db,
)
from scripts import admin_navigation_map


def _validate_html_strict(text: str | None, method: TelegramMethod[Any]) -> None:
    if not text:
        return
    parser = _HTMLPreviewParser()
    try:
        parser.feed(text)
        parser.finish()
    except ValueError as exc:
        raise TelegramBadRequest(
            method=method,
            message=f"Bad Request: can't parse entities: {exc}",
        ) from exc


def _extract_buttons(markup: InlineKeyboardMarkup | None) -> list[tuple[str, str | None, str | None]]:
    if not markup or not getattr(markup, "inline_keyboard", None):
        return []
    result: list[tuple[str, str | None, str | None]] = []
    for row in markup.inline_keyboard:
        for btn in row:
            result.append((btn.text, getattr(btn, "callback_data", None), getattr(btn, "url", None)))
    return result


class FakeTelegramSession(BaseSession):
    """In-memory Telegram Bot API session executing real aiogram methods with strict HTML validation."""

    def __init__(self) -> None:
        super().__init__()
        self._next_message_id = 100
        self.messages: dict[int, Message] = {}
        self.events: list[dict[str, Any]] = []

    async def close(self) -> None:
        return None

    async def stream_content(
        self,
        url: str,
        headers: Optional[Dict[str, Any]] = None,
        timeout: int = 30,
        chunk_size: int = 65536,
        raise_for_status: bool = True,
    ) -> AsyncGenerator[bytes, None]:
        if False:
            yield b""

    def _bot_user(self, bot: Bot) -> TgUser:
        return TgUser(id=bot.id, is_bot=True, first_name="Vitaliy Test Bot", username="vitaliy_test_bot")

    async def make_request(
        self,
        bot: Bot,
        method: TelegramMethod[TelegramType],
        timeout: Optional[int] = None,
    ) -> TelegramType:
        if isinstance(method, GetMe):
            return self._bot_user(bot)  # type: ignore[return-value]

        if isinstance(method, SendChatAction):
            return True  # type: ignore[return-value]

        if isinstance(method, AnswerCallbackQuery):
            self.events.append({
                "kind": "callback_answer",
                "callback_query_id": method.callback_query_id,
                "text": method.text,
                "show_alert": bool(method.show_alert),
            })
            return True  # type: ignore[return-value]

        if isinstance(method, DeleteMessage):
            mid = int(method.message_id)
            self.messages.pop(mid, None)
            self.events.append({"kind": "delete_message", "chat_id": int(method.chat_id), "message_id": mid})
            return True  # type: ignore[return-value]

        if isinstance(method, SendMessage):
            if str(method.parse_mode or "").upper() == "HTML":
                _validate_html_strict(method.text, method)
            self._next_message_id += 1
            mid = self._next_message_id
            chat_id = int(method.chat_id)
            markup = method.reply_markup if isinstance(method.reply_markup, InlineKeyboardMarkup) else None
            msg = Message(
                message_id=mid,
                date=datetime.now(),
                chat=Chat(id=chat_id, type="private"),
                from_user=self._bot_user(bot),
                text=method.text,
                reply_markup=markup,
            ).as_(bot)
            self.messages[mid] = msg
            self.events.append({
                "kind": "send_message",
                "chat_id": chat_id,
                "message_id": mid,
                "text": method.text,
                "buttons": _extract_buttons(markup),
            })
            return msg  # type: ignore[return-value]

        if isinstance(method, (SendPhoto, SendVideo, SendDocument)):
            self._next_message_id += 1
            mid = self._next_message_id
            chat_id = int(method.chat_id)
            caption = getattr(method, "caption", None) or ""
            markup = method.reply_markup if isinstance(method.reply_markup, InlineKeyboardMarkup) else None
            msg = Message(
                message_id=mid,
                date=datetime.now(),
                chat=Chat(id=chat_id, type="private"),
                from_user=self._bot_user(bot),
                caption=caption,
                reply_markup=markup,
            ).as_(bot)
            self.messages[mid] = msg
            self.events.append({
                "kind": type(method).__name__.lower(),
                "chat_id": chat_id,
                "message_id": mid,
                "text": caption,
                "buttons": _extract_buttons(markup),
            })
            return msg  # type: ignore[return-value]

        if isinstance(method, EditMessageText):
            if str(method.parse_mode or "").upper() == "HTML":
                _validate_html_strict(method.text, method)
            mid = int(method.message_id or 0)
            existing = self.messages.get(mid)
            if existing is None:
                raise TelegramBadRequest(method=method, message="Bad Request: message to edit not found")
            markup = method.reply_markup if isinstance(method.reply_markup, InlineKeyboardMarkup) else None
            if existing.text == method.text and _extract_buttons(existing.reply_markup) == _extract_buttons(markup):
                raise TelegramBadRequest(method=method, message="Bad Request: message is not modified")
            updated = Message(
                message_id=mid,
                date=existing.date,
                chat=Chat(id=int(method.chat_id or existing.chat.id), type="private"),
                from_user=self._bot_user(bot),
                text=method.text,
                reply_markup=markup,
            ).as_(bot)
            self.messages[mid] = updated
            self.events.append({
                "kind": "edit_text",
                "chat_id": updated.chat.id,
                "message_id": mid,
                "text": method.text,
                "buttons": _extract_buttons(markup),
            })
            return updated  # type: ignore[return-value]

        if isinstance(method, EditMessageCaption):
            mid = int(method.message_id or 0)
            existing = self.messages.get(mid)
            if existing is None:
                raise TelegramBadRequest(method=method, message="Bad Request: message to edit not found")
            markup = method.reply_markup if isinstance(method.reply_markup, InlineKeyboardMarkup) else None
            updated = existing.model_copy(update={"caption": method.caption, "reply_markup": markup}).as_(bot)
            self.messages[mid] = updated
            self.events.append({
                "kind": "edit_caption",
                "chat_id": existing.chat.id,
                "message_id": mid,
                "text": method.caption or "",
                "buttons": _extract_buttons(markup),
            })
            return updated  # type: ignore[return-value]

        if isinstance(method, EditMessageReplyMarkup):
            mid = int(method.message_id or 0)
            existing = self.messages.get(mid)
            if existing is None:
                raise TelegramBadRequest(method=method, message="Bad Request: message to edit not found")
            markup = method.reply_markup if isinstance(method.reply_markup, InlineKeyboardMarkup) else None
            updated = existing.model_copy(update={"reply_markup": markup}).as_(bot)
            self.messages[mid] = updated
            self.events.append({
                "kind": "edit_reply_markup",
                "chat_id": existing.chat.id,
                "message_id": mid,
                "text": existing.text or "",
                "buttons": _extract_buttons(markup),
            })
            return updated  # type: ignore[return-value]

        return True  # type: ignore[return-value]


class AdminAutomationNavigationE2ETests(unittest.IsolatedAsyncioTestCase):
    """Real-Dispatcher E2E navigation, editing, FSM hygiene, and role boundary tests."""

    _ROUTERS = [
        funnel.router,
        test_system_handlers.router,
        topic_admin_handlers.router,
        test_set_admin_handlers.router,
        followup_admin.router,
        ai_logs_admin.router,
        automation_admin.router,
        journal_admin_handlers.router,
        journal_handlers.router,
        handlers.router,
    ]

    OWNER_ID = OWNER_IDS[0]
    FULL_ADMIN_ID = 88010002
    CONTENT_EDITOR_ID = 88010003
    SUPPORT_ID = 88010004
    REGULAR_USER_ID = 88010005

    async def asyncSetUp(self) -> None:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
            await conn.run_sync(Base.metadata.create_all)
        await init_db()
        invalidate_content_cache()

        for r in self._ROUTERS:
            r._parent_router = None

        self.tg = FakeTelegramSession()
        self.bot = Bot(token="123456:TEST_TOKEN", session=self.tg)
        self.storage = MemoryStorage()
        self.dp = Dispatcher(storage=self.storage)
        for r in self._ROUTERS:
            self.dp.include_router(r)

        self._update_seq = 1
        self._temp_notif_patcher = patch("handlers.send_temp_notification", new_callable=AsyncMock)
        self._temp_notif_patcher.start()

        async with async_session_maker() as session:
            session.add_all([
                User(id=self.OWNER_ID, first_name="Owner", is_admin=True, admin_role=AdminRole.OWNER.value),
                User(id=self.FULL_ADMIN_ID, first_name="FullAdmin", is_admin=True, admin_role=AdminRole.FULL_ADMIN.value),
                User(id=self.CONTENT_EDITOR_ID, first_name="ContentEditor", is_admin=True, admin_role=AdminRole.CONTENT_EDITOR.value),
                User(id=self.SUPPORT_ID, first_name="Support", is_admin=True, admin_role=AdminRole.SUPPORT.value),
                User(id=self.REGULAR_USER_ID, first_name="Client", is_admin=False, admin_role=None),
            ])
            await session.commit()

    async def asyncTearDown(self) -> None:
        self._temp_notif_patcher.stop()
        for r in self._ROUTERS:
            r._parent_router = None
        await self.storage.close()
        await self.bot.session.close()
        await engine.dispose()

    async def _fsm_state(self, user_id: int) -> str | None:
        key = StorageKey(bot_id=self.bot.id, chat_id=user_id, user_id=user_id)
        return await self.storage.get_state(key)

    async def _fsm_data(self, user_id: int) -> dict[str, Any]:
        key = StorageKey(bot_id=self.bot.id, chat_id=user_id, user_id=user_id)
        return await self.storage.get_data(key)

    async def _send_text(
        self,
        user_id: int,
        text: str | None,
        *,
        entities: list[MessageEntity] | None = None,
        caption: str | None = None,
        photo: list[PhotoSize] | None = None,
        video: Video | None = None,
        document: Document | None = None,
    ) -> list[dict[str, Any]]:
        before = len(self.tg.events)
        self._update_seq += 1
        self.tg._next_message_id += 1
        msg = Message(
            message_id=self.tg._next_message_id,
            date=datetime.now(),
            chat=Chat(id=user_id, type="private"),
            from_user=TgUser(id=user_id, is_bot=False, first_name="Admin"),
            text=text,
            entities=entities,
            caption=caption,
            photo=photo,
            video=video,
            document=document,
        )
        self.tg.messages[msg.message_id] = msg.as_(self.bot)
        upd = Update(update_id=self._update_seq, message=msg)
        await self.dp.feed_update(self.bot, upd)
        return self.tg.events[before:]

    async def _click(
        self,
        user_id: int,
        callback_data: str,
        *,
        message_id: int | None = None,
    ) -> list[dict[str, Any]]:
        before = len(self.tg.events)
        self._update_seq += 1
        if message_id is not None and message_id in self.tg.messages:
            target_msg = self.tg.messages[message_id]
        else:
            matching = [
                m
                for m in self.tg.messages.values()
                if m.chat.id == user_id
                and any(cb == callback_data for _, cb, _ in _extract_buttons(m.reply_markup))
            ]
            if matching:
                target_msg = max(matching, key=lambda m: m.message_id)
            else:
                bot_msgs = [
                    m
                    for m in self.tg.messages.values()
                    if m.chat.id == user_id and m.from_user is not None and m.from_user.is_bot
                ]
                if bot_msgs:
                    target_msg = max(bot_msgs, key=lambda m: m.message_id)
                else:
                    self.tg._next_message_id += 1
                    target_msg = Message(
                        message_id=self.tg._next_message_id,
                        date=datetime.now(),
                        chat=Chat(id=user_id, type="private"),
                        from_user=self.tg._bot_user(self.bot),
                        text="placeholder",
                    ).as_(self.bot)
                    self.tg.messages[target_msg.message_id] = target_msg

        cb = CallbackQuery(
            id=f"cbq_{self._update_seq}",
            from_user=TgUser(id=user_id, is_bot=False, first_name="Admin"),
            chat_instance=f"ci_{user_id}",
            message=target_msg,
            data=callback_data,
        )
        upd = Update(update_id=self._update_seq, callback_query=cb)
        await self.dp.feed_update(self.bot, upd)
        return self.tg.events[before:]

    def _last_screen(self, events: list[dict[str, Any]], *, context: str = "") -> dict[str, Any]:
        screens = [
            e
            for e in events
            if e["kind"] in {"send_message", "edit_text", "edit_reply_markup", "edit_caption"}
        ]
        self.assertTrue(screens, f"Expected a rendered screen ({context}), got events={events}")
        screen = screens[-1]
        for label, cb_data, _ in screen.get("buttons", []):
            if cb_data is not None:
                self.assertLessEqual(
                    len(cb_data.encode("utf-8")),
                    64,
                    f"Callback data exceeds 64 bytes on button '{label}': {cb_data}",
                )
        return screen

    def _button_by_label(self, screen: dict[str, Any], label_substring: str) -> tuple[str, str]:
        for label, cb_data, _ in screen.get("buttons", []):
            if label_substring in label and cb_data:
                return label, cb_data
        self.fail(
            f"Button containing '{label_substring}' not found on screen '{screen.get('text', '')[:80]}'. "
            f"Buttons: {screen.get('buttons')}"
        )

    def _button_callbacks(self, screen: dict[str, Any]) -> list[str]:
        return [cb for _, cb, _ in screen.get("buttons", []) if cb]

    def _button_labels(self, screen: dict[str, Any]) -> list[str]:
        return [label for label, _, _ in screen.get("buttons", [])]

    async def _open_admin_root(self, user_id: int) -> dict[str, Any]:
        events = await self._send_text(user_id, "/admin")
        return self._last_screen(events, context="/admin")

    async def _click_button(
        self,
        user_id: int,
        screen: dict[str, Any],
        label_substring: str,
    ) -> dict[str, Any]:
        _, cb_data = self._button_by_label(screen, label_substring)
        events = await self._click(user_id, cb_data, message_id=screen["message_id"])
        return self._last_screen(events, context=f"click '{label_substring}' ({cb_data})")

    # =========================================================================
    # 1. FULL WALKTHROUGH OF NEW AUTOMATIONS MENU & ALL NESTED SCREENS
    # =========================================================================

    async def test_automation_menu_opens_every_item_and_nested_screens_with_exact_back_walkthrough(self):
        uid = self.OWNER_ID
        root = await self._open_admin_root(uid)
        auto = await self._click_button(uid, root, "Автоматизации")

        # Verify exact required 8-button menu in exact order
        self.assertEqual(
            self._button_labels(auto),
            [
                "⚙️ Основные автоматизации",
                "🔔 Напоминания неактивным",
                "💳 Уведомления о подписке и оплате",
                "🧘 Напоминания о привычках",
                "📔 Напоминания о дневнике",
                "⏱ Напоминания по цепочке",
                "✉️ Рассылки",
                "⬅️ Назад",
            ],
        )
        self.assertEqual(
            self._button_callbacks(auto),
            [
                "automation_menu",
                "admin_reminders_settings",
                "admin_sub_notifs_auto",
                "admin_habit_reminders",
                "admin_journal_reminders",
                "admin_followup_list",
                "admin_mailing",
                "admin_panel",
            ],
        )

        # 1) ⚙️ Основные автоматизации + every nested screen and back
        core = await self._click_button(uid, auto, "Основные автоматизации")
        self.assertIn("Основные автоматизации", core["text"])
        self.assertNotIn("admin_fu_list", self._button_callbacks(core))
        for nested_label in (
            "Обработчики событий",
            "Кризисные маркеры",
            "Статистика этапов",
            "Справка по данным сценария",
        ):
            nested = await self._click_button(uid, core, nested_label)
            back_cb = self._button_callbacks(nested)[-1]
            self.assertEqual(back_cb, "automation_menu", f"{nested_label} must return to automation_menu")
            core = self._last_screen(
                await self._click(uid, back_cb, message_id=nested["message_id"]),
                context=f"back from {nested_label}",
            )
            self.assertIn("Основные автоматизации", core["text"])
        auto = await self._click_button(uid, core, "В раздел автоматизаций")
        self.assertIn("Автоматизации", auto["text"])

        # 2) 🔔 Напоминания неактивным: ONLY inactivity controls, zero foreign categories
        inactivity = await self._click_button(uid, auto, "Напоминания неактивным")
        self.assertIn("Напоминания неактивным", inactivity["text"])
        inact_cbs = self._button_callbacks(inactivity)
        self.assertEqual(
            inact_cbs,
            [
                "admin_toggle_reminders",
                "admin_set_reminder_first",
                "admin_set_reminder_next",
                "edit_cont_main:main_reminder_first:admin_reminders_settings",
                "edit_cont_main:main_reminder_common:admin_reminders_settings",
                "admin_section_automation",
            ],
        )
        for sub_label in (
            "Первое напоминание",
            "Повторные напоминания",
            "Текст первого напоминания",
            "Текст повторного напоминания",
        ):
            prompt = await self._click_button(uid, inactivity, sub_label)
            self.assertIsNotNone(await self._fsm_state(uid))
            inactivity = await self._click_button(uid, prompt, "Отмена")
            self.assertIsNone(await self._fsm_state(uid))
            self.assertIn("Напоминания неактивным", inactivity["text"])
        auto = await self._click_button(uid, inactivity, "Назад")
        self.assertEqual(self._button_callbacks(auto)[-1], "admin_panel")

        # 3) 💳 Уведомления о подписке и оплате
        sub_notifs = await self._click_button(uid, auto, "Уведомления о подписке и оплате")
        self.assertIn("Уведомления о подписке и оплате", sub_notifs["text"])
        sub_cbs = self._button_callbacks(sub_notifs)
        self.assertEqual(len([c for c in sub_cbs if c.startswith("edit_cont_sub:")]), 7)
        self.assertEqual(sub_cbs[-1], "admin_section_automation")
        toggled = await self._click_button(uid, sub_notifs, "Оповещения админам (оплаты и истечения)")
        self.assertEqual(self._button_callbacks(toggled)[-1], "admin_section_automation")
        auto = await self._click_button(uid, toggled, "Назад")
        self.assertIn("Автоматизации", auto["text"])

        # 4) 🧘 Напоминания о привычках + all 3 nested editors & cancel back
        habits_rem = await self._click_button(uid, auto, "Напоминания о привычках")
        self.assertIn("Напоминания о привычках", habits_rem["text"])
        self.assertEqual(
            self._button_callbacks(habits_rem),
            [
                "edit_cont_habits:habit_reminder_text:admin_habit_reminders",
                "set_game_window:admin_habit_reminders",
                "set_game_broken_msg:admin_habit_reminders",
                "admin_section_automation",
            ],
        )
        for sub_label in ("Текст напоминания о привычке", "Окно выполнения", "Текст при прерванной серии"):
            prompt = await self._click_button(uid, habits_rem, sub_label)
            self.assertIsNotNone(await self._fsm_state(uid))
            habits_rem = await self._click_button(uid, prompt, "Отмена")
            self.assertIsNone(await self._fsm_state(uid))
            self.assertIn("Напоминания о привычках", habits_rem["text"])
        auto = await self._click_button(uid, habits_rem, "Назад")
        self.assertIn("Автоматизации", auto["text"])

        # 5) 📔 Напоминания о дневнике + nested editor & cancel back
        journal_rem = await self._click_button(uid, auto, "Напоминания о дневнике")
        self.assertIn("Напоминания о дневнике", journal_rem["text"])
        self.assertEqual(
            self._button_callbacks(journal_rem),
            [
                "edit_cont_journal:journal_reminder_text:admin_journal_reminders",
                "admin_section_automation",
            ],
        )
        j_prompt = await self._click_button(uid, journal_rem, "Изменить текст напоминания")
        self.assertIsNotNone(await self._fsm_state(uid))
        journal_rem = await self._click_button(uid, j_prompt, "Отмена")
        self.assertIsNone(await self._fsm_state(uid))
        self.assertIn("Напоминания о дневнике", journal_rem["text"])
        auto = await self._click_button(uid, journal_rem, "Назад")
        self.assertIn("Автоматизации", auto["text"])

        # 6) ⏱ Напоминания по цепочке + create cancel back
        followup = await self._click_button(uid, auto, "Напоминания по цепочке")
        self.assertIn("Напоминания по цепочке", followup["text"])
        self.assertNotIn("Напоминания неактивным", followup["text"])
        fu_add = await self._click_button(uid, followup, "Новая цепочка")
        self.assertIsNotNone(await self._fsm_state(uid))
        followup = await self._click_button(uid, fu_add, "Отмена")
        self.assertIsNone(await self._fsm_state(uid))
        self.assertIn("Напоминания по цепочке", followup["text"])
        auto = await self._click_button(uid, followup, "В раздел автоматизаций")
        self.assertIn("Автоматизации", auto["text"])

        # 7) ✉️ Рассылки + back clears FSM
        mailing = await self._click_button(uid, auto, "Рассылки")
        self.assertEqual(await self._fsm_state(uid), handlers.AdminStates.mailing_content.state)
        auto = await self._click_button(uid, mailing, "Назад")
        self.assertIsNone(await self._fsm_state(uid))
        self.assertIn("Автоматизации", auto["text"])

        # 8) Back to /admin root
        back_root = await self._click_button(uid, auto, "Назад")
        self.assertIn("Админ-панель", back_root["text"])
        self.assertIn("admin_section_automation", self._button_callbacks(back_root))

    # =========================================================================
    # 2. EDIT, SAVE, AND CANCEL FOR ALL 7 SUBSCRIPTION TEMPLATES
    # =========================================================================

    async def test_all_seven_subscription_templates_edit_save_and_cancel_from_automations(self):
        uid = self.OWNER_ID
        root = await self._open_admin_root(uid)
        auto = await self._click_button(uid, root, "Автоматизации")
        sub_menu = await self._click_button(uid, auto, "Уведомления о подписке и оплате")

        template_expectations = {
            "notif_trial_expiring": ("Пробник до {date} ({time_left})", ("{date}", "{time_left}")),
            "notif_trial_discount": ("Скидка {discount}% до {date} ({time_left})", ("{date}", "{time_left}", "{discount}")),
            "notif_trial_finished": ("Пробный период завершён {date}", ("{date}",)),
            "notif_sub_renewal": ("Продление {plan_name} на {price} ₽ {date}", ("{date}", "{plan_name}", "{price}")),
            "notif_sub_expiring": ("Подписка истекает через {time_left} ({date})", ("{time_left}", "{date}")),
            "notif_sub_expired": ("Подписка {plan_name} истекла ({date})", ("{plan_name}", "{date}")),
            "notif_low_balance": ("Баланс ниже {threshold} токенов", ("{threshold}",)),
        }

        edit_buttons = [
            (label, cb)
            for label, cb, _ in sub_menu["buttons"]
            if cb and cb.startswith("edit_cont_sub:")
        ]
        self.assertEqual(len(edit_buttons), 7)

        seen_keys: set[str] = set()
        for label, cb_data in edit_buttons:
            key = cb_data.split(":", 2)[1]
            seen_keys.add(key)
            new_text, expected_vars = template_expectations[key]

            async with async_session_maker() as session:
                before_text = (await session.get(Content, key)).text_content

            # Enter editor -> check UX elements (current text, formatting, variables, example, cancel target)
            prompt = await self._click_button(uid, sub_menu, label)
            self.assertEqual(await self._fsm_state(uid), handlers.AdminStates.edit_content.state)
            self.assertIn("Текущий текст", prompt["text"])
            self.assertIn("Оформление", prompt["text"])
            self.assertIn("Пример того, как увидит пользователь", prompt["text"])
            for token in expected_vars:
                self.assertIn(token, prompt["text"])
            _, cancel_cb = self._button_by_label(prompt, "Отмена")
            self.assertEqual(cancel_cb, "admin_sub_notifs_auto")

            # Cancel -> returns to admin_sub_notifs_auto, clears FSM, late text cannot save
            sub_menu = await self._click_button(uid, prompt, "Отмена")
            self.assertIsNone(await self._fsm_state(uid))
            self.assertEqual(await self._fsm_data(uid), {})
            self.assertEqual(self._button_callbacks(sub_menu)[-1], "admin_section_automation")
            await self._send_text(uid, "Случайный текст после отмены")
            async with async_session_maker() as session:
                self.assertEqual((await session.get(Content, key)).text_content, before_text)

            # Re-open -> Save -> persists in DB & returns to admin_sub_notifs_auto
            prompt_again = await self._click_button(uid, sub_menu, label)
            save_events = await self._send_text(uid, new_text)
            sub_menu = self._last_screen(save_events, context=f"after save {key}")
            self.assertIsNone(await self._fsm_state(uid))
            self.assertEqual(self._button_callbacks(sub_menu)[-1], "admin_section_automation")
            self.assertIn("Уведомления о подписке и оплате", sub_menu["text"])
            async with async_session_maker() as session:
                self.assertEqual((await session.get(Content, key)).text_content, new_text)

        self.assertEqual(seen_keys, set(template_expectations.keys()))

        # Final back step returns cleanly to Automations
        back_auto = await self._click_button(uid, sub_menu, "Назад")
        self.assertIn("Автоматизации", back_auto["text"])
        self.assertEqual(self._button_callbacks(back_auto)[-1], "admin_panel")

    # =========================================================================
    # 3. ALTERNATIVE ENTRY POINTS SHARE DB & RETURN TO THEIR OWN PARENTS
    # =========================================================================

    async def test_alternative_entry_points_share_db_and_return_to_their_own_parents(self):
        uid = self.OWNER_ID
        root = await self._open_admin_root(uid)

        # --- A. Payments -> Payment Settings -> Subscription Notifications ---
        payments = await self._click_button(uid, root, "Подписки и оплата")
        pay_settings = await self._click_button(uid, payments, "Настройки оплаты")
        sub_from_pay = await self._click_button(uid, pay_settings, "Уведомления о подписке и оплате")
        self.assertEqual(self._button_callbacks(sub_from_pay)[-1], "admin_prodamus_settings")

        # Toggle purchase notifications from admin_sub_notifs -> stays on admin_sub_notifs
        async with async_session_maker() as session:
            before_notif = (await session.get(SubscriptionConfig, 1)).notifications_enabled
        sub_from_pay = await self._click_button(uid, sub_from_pay, "Оповещения админам (оплаты и истечения)")
        self.assertEqual(self._button_callbacks(sub_from_pay)[-1], "admin_prodamus_settings")
        async with async_session_maker() as session:
            self.assertEqual((await session.get(SubscriptionConfig, 1)).notifications_enabled, not before_notif)

        # Edit & Cancel -> returns to admin_sub_notifs
        p_prompt = await self._click_button(uid, sub_from_pay, "Напоминание об автопродлении")
        self.assertEqual(self._button_by_label(p_prompt, "Отмена")[1], "admin_sub_notifs")
        sub_from_pay = await self._click_button(uid, p_prompt, "Отмена")
        self.assertEqual(self._button_callbacks(sub_from_pay)[-1], "admin_prodamus_settings")

        # Edit & Save -> updates DB & returns to admin_sub_notifs -> Back -> admin_prodamus_settings -> admin_payment_settings
        p_prompt = await self._click_button(uid, sub_from_pay, "Напоминание об автопродлении")
        sub_from_pay = self._last_screen(
            await self._send_text(uid, "Списание из раздела оплаты {date} {plan_name} {price}"),
            context="save notif_sub_renewal from payments",
        )
        self.assertEqual(self._button_callbacks(sub_from_pay)[-1], "admin_prodamus_settings")
        pay_settings = await self._click_button(uid, sub_from_pay, "Назад")
        self.assertIn("Настройки оплаты", pay_settings["text"])
        self.assertEqual(self._button_callbacks(pay_settings)[-1], "admin_payment_settings")

        # Also verify editing «Текст О подписке» from admin_prodamus_settings saves cleanly and returns to admin_prodamus_settings
        sub_info_prompt = await self._click_button(uid, pay_settings, "О подписке")
        pay_settings = self._last_screen(
            await self._send_text(uid, "Обновлённый текст о подписке"),
            context="save subscription_info from admin_prodamus_settings",
        )
        self.assertIn("Настройки оплаты", pay_settings["text"])
        self.assertEqual(self._button_callbacks(pay_settings)[-1], "admin_payment_settings")
        payments = await self._click_button(uid, pay_settings, "Назад")
        self.assertIn("Подписки и оплата", payments["text"])
        root = await self._click_button(uid, payments, "Назад")

        # --- B. Content -> Content & Sections -> Подписка ---
        content_sec = await self._click_button(uid, root, "Контент и программы")
        content_list = await self._click_button(uid, content_sec, "Контент и разделы")
        cat_sub = await self._click_button(uid, content_list, "Подписка")
        # Confirm it reads the EXACT same DB row saved from Payments!
        cat_sub_prompt = await self._click_button(uid, cat_sub, "Напоминание об автопродлении")
        self.assertIn("Списание из раздела оплаты", cat_sub_prompt["text"])
        self.assertEqual(self._button_by_label(cat_sub_prompt, "Отмена")[1], "admin_cat_subscription")
        cat_sub = await self._click_button(uid, cat_sub_prompt, "Отмена")
        self.assertEqual(self._button_callbacks(cat_sub)[-1], "admin_content_list")

        cat_sub_prompt = await self._click_button(uid, cat_sub, "Подписка истекла")
        cat_sub = self._last_screen(
            await self._send_text(uid, "Подписка истекла — правка из контента ({date})"),
            context="save notif_sub_expired from content",
        )
        self.assertEqual(self._button_callbacks(cat_sub)[-1], "admin_content_list")
        async with async_session_maker() as session:
            self.assertEqual(
                (await session.get(Content, "notif_sub_expired")).text_content,
                "Подписка истекла — правка из контента ({date})",
            )

        # --- C. Content -> Content & Sections -> Привычки / Дневник / Главное меню ---
        content_list = await self._click_button(uid, cat_sub, "Назад к категориям")
        cat_habits = await self._click_button(uid, content_list, "Привычки")
        h_cat_prompt = await self._click_button(uid, cat_habits, "Напоминание о привычке")
        self.assertEqual(self._button_by_label(h_cat_prompt, "Отмена")[1], "admin_cat_habits")
        cat_habits = self._last_screen(
            await self._send_text(uid, "Привычка из категории контента: {habit_name}"),
            context="save habit_reminder_text from admin_cat_habits",
        )
        self.assertEqual(self._button_callbacks(cat_habits)[-1], "admin_content_list")

        content_list = await self._click_button(uid, cat_habits, "Назад к категориям")
        cat_journal = await self._click_button(uid, content_list, "Дневник")
        j_cat_prompt = await self._click_button(uid, cat_journal, "Напоминание о дневнике")
        self.assertEqual(self._button_by_label(j_cat_prompt, "Отмена")[1], "admin_cat_journal")
        cat_journal = self._last_screen(
            await self._send_text(uid, "Дневник из категории контента"),
            context="save journal_reminder_text from admin_cat_journal",
        )
        self.assertEqual(self._button_callbacks(cat_journal)[-1], "admin_content_list")

        content_list = await self._click_button(uid, cat_journal, "Назад к категориям")
        cat_main = await self._click_button(uid, content_list, "Главное меню / Старт")
        m_cat_prompt = await self._click_button(uid, cat_main, "Первое напоминание неактивным")
        self.assertEqual(self._button_by_label(m_cat_prompt, "Отмена")[1], "admin_cat_main")
        cat_main = self._last_screen(
            await self._send_text(uid, "Неактивным из категории контента"),
            context="save main_reminder_first from admin_cat_main",
        )
        self.assertEqual(self._button_callbacks(cat_main)[-1], "admin_content_list")
        content_list = await self._click_button(uid, cat_main, "Назад к категориям")
        content_sec = await self._click_button(uid, content_list, "Назад")

        # --- D. Content -> Привычки (admin_habit_settings + admin_habit_game) ---
        habit_settings = await self._click_button(uid, content_sec, "Привычки")
        h_set_prompt = await self._click_button(uid, habit_settings, "Текст напоминания о привычке")
        self.assertIn("Привычка из категории контента", h_set_prompt["text"])
        self.assertEqual(self._button_by_label(h_set_prompt, "Отмена")[1], "admin_habit_settings")
        habit_settings = self._last_screen(
            await self._send_text(uid, "Привычка из раздела Привычки: {habit_name}"),
            context="save habit_reminder_text from admin_habit_settings",
        )
        self.assertEqual(self._button_callbacks(habit_settings)[-1], "admin_section_content")

        habit_game = await self._click_button(uid, habit_settings, "Геймификации")
        win_prompt = await self._click_button(uid, habit_game, "время (минуты)")
        self.assertEqual(self._button_by_label(win_prompt, "Отмена")[1], "admin_habit_game")
        habit_game = self._last_screen(await self._send_text(uid, "75"), context="save window from habit_game")
        self.assertEqual(self._button_callbacks(habit_game)[-1], "admin_habit_settings")
        brk_prompt = await self._click_button(uid, habit_game, "текст прерванной серии")
        self.assertEqual(self._button_by_label(brk_prompt, "Отмена")[1], "admin_habit_game")
        habit_game = self._last_screen(
            await self._send_text(uid, "Срыв из геймификации: {reward}"),
            context="save broken streak from habit_game",
        )
        self.assertEqual(self._button_callbacks(habit_game)[-1], "admin_habit_settings")
        habit_settings = await self._click_button(uid, habit_game, "Назад")
        content_sec = await self._click_button(uid, habit_settings, "Назад")

        # --- E. Content -> Дневник (admin_journal_menu) ---
        journal_menu = await self._click_button(uid, content_sec, "Дневник")
        j_menu_prompt = await self._click_button(uid, journal_menu, "Текст напоминания о дневнике")
        self.assertIn("Дневник из категории контента", j_menu_prompt["text"])
        self.assertEqual(self._button_by_label(j_menu_prompt, "Отмена")[1], "admin_journal_menu")
        journal_menu = self._last_screen(
            await self._send_text(uid, "Дневник из раздела Дневник"),
            context="save journal_reminder_text from admin_journal_menu",
        )
        self.assertEqual(self._button_callbacks(journal_menu)[-1], "admin_section_content")

        # --- F. Legacy callback compatibility: admin_sub_notifs_rem ---
        legacy_sub = self._last_screen(
            await self._click(uid, "admin_sub_notifs_rem"),
            context="legacy admin_sub_notifs_rem",
        )
        self.assertIn("Уведомления о подписке и оплате", legacy_sub["text"])
        self.assertEqual(self._button_callbacks(legacy_sub)[-1], "admin_section_automation")
        leg_prompt = await self._click_button(uid, legacy_sub, "Подписка истекла")
        self.assertIn("правка из контента", leg_prompt["text"])
        self.assertEqual(self._button_by_label(leg_prompt, "Отмена")[1], "admin_sub_notifs_rem")
        legacy_sub = await self._click_button(uid, leg_prompt, "Отмена")
        self.assertEqual(self._button_callbacks(legacy_sub)[-1], "admin_section_automation")

    # =========================================================================
    # 4. EDITING HABITS, JOURNAL, AND INACTIVITY REMINDERS FROM AUTOMATIONS
    # =========================================================================

    async def test_edit_save_cancel_for_habits_journal_and_inactivity_reminders_from_automations(self):
        uid = self.OWNER_ID
        root = await self._open_admin_root(uid)
        auto = await self._click_button(uid, root, "Автоматизации")

        # --- Inactivity reminders ---
        inact = await self._click_button(uid, auto, "Напоминания неактивным")
        async with async_session_maker() as session:
            before_enabled = (await session.get(BotConfig, 1)).main_reminders_enabled
            before_first = (await session.get(BotConfig, 1)).main_first_reminder_hours
            before_next = (await session.get(BotConfig, 1)).main_next_reminder_hours

        # Toggle enabled
        inact = await self._click_button(uid, inact, "Включить" if not before_enabled else "Выключить")
        async with async_session_maker() as session:
            self.assertEqual((await session.get(BotConfig, 1)).main_reminders_enabled, not before_enabled)

        # First hours: invalid input keeps Cancel button, Cancel clears FSM, late text ignored, Save updates DB
        p_first = await self._click_button(uid, inact, "Первое напоминание")
        err_first = self._last_screen(await self._send_text(uid, "0"), context="invalid first hours")
        self.assertEqual(self._button_by_label(err_first, "Отмена")[1], "admin_reminders_settings")
        inact = await self._click_button(uid, err_first, "Отмена")
        self.assertIsNone(await self._fsm_state(uid))
        await self._send_text(uid, "555")
        async with async_session_maker() as session:
            self.assertEqual((await session.get(BotConfig, 1)).main_first_reminder_hours, before_first)

        p_first = await self._click_button(uid, inact, "Первое напоминание")
        inact = self._last_screen(await self._send_text(uid, "18"), context="save first hours")
        self.assertIn("18 ч.", inact["text"])
        async with async_session_maker() as session:
            self.assertEqual((await session.get(BotConfig, 1)).main_first_reminder_hours, 18)

        # Next hours: cancel + save
        p_next = await self._click_button(uid, inact, "Повторные напоминания")
        inact = await self._click_button(uid, p_next, "Отмена")
        await self._send_text(uid, "666")
        async with async_session_maker() as session:
            self.assertEqual((await session.get(BotConfig, 1)).main_next_reminder_hours, before_next)

        p_next = await self._click_button(uid, inact, "Повторные напоминания")
        inact = self._last_screen(await self._send_text(uid, "72"), context="save next hours")
        self.assertIn("72 ч.", inact["text"])
        async with async_session_maker() as session:
            self.assertEqual((await session.get(BotConfig, 1)).main_next_reminder_hours, 72)

        # First & Common reminder texts: Save returns to admin_reminders_settings
        for btn_label, key, value in (
            ("Текст первого напоминания", "main_reminder_first", "Первое напоминание из автоматизаций"),
            ("Текст повторного напоминания", "main_reminder_common", "Повторное напоминание из автоматизаций"),
        ):
            prompt = await self._click_button(uid, inact, btn_label)
            self.assertIn("Оформление", prompt["text"])
            self.assertIn("Пример того, как увидит пользователь", prompt["text"])
            inact = self._last_screen(await self._send_text(uid, value), context=f"save {key}")
            self.assertEqual(self._button_callbacks(inact)[-1], "admin_section_automation")
            self.assertIn(value, inact["text"])
            async with async_session_maker() as session:
                self.assertEqual((await session.get(Content, key)).text_content, value)

        auto = await self._click_button(uid, inact, "Назад")

        # --- Habit reminders ---
        hab = await self._click_button(uid, auto, "Напоминания о привычках")

        # Reminder text (using real Telegram bold entity to verify rich formatting persistence)
        h_prompt = await self._click_button(uid, hab, "Текст напоминания о привычке")
        self.assertIn("{habit_name}", h_prompt["text"])
        self.assertIn("Утренняя медитация", h_prompt["text"])
        raw_habit_text = "Пора сделать привычку {habit_name}!"
        hab = self._last_screen(
            await self._send_text(
                uid,
                raw_habit_text,
                entities=[MessageEntity(type="bold", offset=raw_habit_text.index("{habit_name}"), length=len("{habit_name}"))],
            ),
            context="save habit_reminder_text from automations",
        )
        self.assertIn("Напоминания о привычках", hab["text"])
        self.assertEqual(self._button_callbacks(hab)[-1], "admin_section_automation")
        async with async_session_maker() as session:
            self.assertEqual(
                (await session.get(Content, "habit_reminder_text")).text_content,
                "Пора сделать привычку <b>{habit_name}</b>!",
            )

        # Window minutes: invalid -> cancel -> save
        w_prompt = await self._click_button(uid, hab, "Окно выполнения")
        w_err = self._last_screen(await self._send_text(uid, "не число"), context="invalid habit window")
        self.assertEqual(self._button_by_label(w_err, "Отмена")[1], "admin_habit_reminders")
        hab = await self._click_button(uid, w_err, "Отмена")
        self.assertIsNone(await self._fsm_state(uid))
        w_prompt = await self._click_button(uid, hab, "Окно выполнения")
        hab = self._last_screen(await self._send_text(uid, "45"), context="save habit window")
        self.assertIn("45 мин.", hab["text"])
        self.assertEqual(self._button_callbacks(hab)[-1], "admin_section_automation")
        async with async_session_maker() as session:
            self.assertEqual((await session.get(HabitConfig, 1)).time_window_minutes, 45)

        # Broken streak text: cancel -> save (with real Telegram bold entity)
        b_prompt = await self._click_button(uid, hab, "Текст при прерванной серии")
        self.assertIn("{reward}", b_prompt["text"])
        self.assertIn("Пример того, как увидит пользователь", b_prompt["text"])
        hab = await self._click_button(uid, b_prompt, "Отмена")
        await self._send_text(uid, "Поздний текст после отмены")
        b_prompt = await self._click_button(uid, hab, "Текст при прерванной серии")
        raw_broken_text = "Серия обновлена! Твоя буква: {reward}"
        hab = self._last_screen(
            await self._send_text(
                uid,
                raw_broken_text,
                entities=[MessageEntity(type="bold", offset=raw_broken_text.index("{reward}"), length=len("{reward}"))],
            ),
            context="save broken streak from automations",
        )
        self.assertIn("Напоминания о привычках", hab["text"])
        self.assertIn("Серия обновлена!", hab["text"])
        async with async_session_maker() as session:
            self.assertEqual(
                (await session.get(HabitConfig, 1)).broken_streak_message,
                "Серия обновлена! Твоя буква: <b>{reward}</b>",
            )

        auto = await self._click_button(uid, hab, "Назад")

        # --- Journal reminders ---
        jrn = await self._click_button(uid, auto, "Напоминания о дневнике")
        j_prompt = await self._click_button(uid, jrn, "Изменить текст напоминания")
        self.assertIn("Оформление", j_prompt["text"])
        self.assertIn("Пример того, как увидит пользователь", j_prompt["text"])
        jrn = await self._click_button(uid, j_prompt, "Отмена")
        self.assertIsNone(await self._fsm_state(uid))
        await self._send_text(uid, "Не должно сохраниться")
        async with async_session_maker() as session:
            self.assertNotEqual((await session.get(Content, "journal_reminder_text")).text_content, "Не должно сохраниться")

        j_prompt = await self._click_button(uid, jrn, "Изменить текст напоминания")
        jrn = self._last_screen(
            await self._send_text(uid, "Вечерняя рефлексия ждёт тебя 📔"),
            context="save journal_reminder_text from automations",
        )
        self.assertIn("Напоминания о дневнике", jrn["text"])
        self.assertIn("Вечерняя рефлексия ждёт тебя", jrn["text"])
        self.assertEqual(self._button_callbacks(jrn)[-1], "admin_section_automation")
        async with async_session_maker() as session:
            self.assertEqual(
                (await session.get(Content, "journal_reminder_text")).text_content,
                "Вечерняя рефлексия ждёт тебя 📔",
            )

    # =========================================================================
    # 5. SEQUENTIAL CROSS-CATEGORY VISITS WITHOUT STALE FSM CARRY-OVER
    # =========================================================================

    async def test_sequential_cross_category_navigation_never_carries_stale_fsm_context(self):
        uid = self.OWNER_ID
        root = await self._open_admin_root(uid)
        auto = await self._click_button(uid, root, "Автоматизации")

        # 1) Start editing inactivity reminder, then jump directly to Content -> Habits without cancelling
        inact = await self._click_button(uid, auto, "Напоминания неактивным")
        await self._click_button(uid, inact, "Текст первого напоминания")
        self.assertEqual((await self._fsm_data(uid)).get("return_callback"), "admin_reminders_settings")

        cat_habits = self._last_screen(await self._click(uid, "admin_cat_habits"), context="jump to admin_cat_habits")
        self.assertIsNone(await self._fsm_state(uid))
        self.assertEqual(await self._fsm_data(uid), {})
        h_prompt = await self._click_button(uid, cat_habits, "Напоминание о привычке")
        self.assertEqual(self._button_by_label(h_prompt, "Отмена")[1], "admin_cat_habits")
        after_h = self._last_screen(
            await self._send_text(uid, "Чистый контекст привычки {habit_name}"),
            context="save habit after jump",
        )
        self.assertEqual(self._button_callbacks(after_h)[-1], "admin_content_list")

        # 2) Start editing subscription notification from Automations, then jump to Payments subscription notifications
        sub_auto = self._last_screen(await self._click(uid, "admin_sub_notifs_auto"), context="sub auto")
        await self._click_button(uid, sub_auto, "Окончание пробного периода")
        self.assertEqual((await self._fsm_data(uid)).get("return_callback"), "admin_sub_notifs_auto")

        sub_pay = self._last_screen(await self._click(uid, "admin_sub_notifs"), context="jump to sub payments")
        p_prompt = await self._click_button(uid, sub_pay, "Окончание пробного периода")
        self.assertEqual(self._button_by_label(p_prompt, "Отмена")[1], "admin_sub_notifs")
        after_p = self._last_screen(
            await self._send_text(uid, "Чистый контекст оплаты {date} {time_left}"),
            context="save notif from payments after jump",
        )
        self.assertEqual(self._button_callbacks(after_p)[-1], "admin_prodamus_settings")

        # 3) Start editing habit window from Automations, then jump to Habit Gamification in Content
        hab_rem = self._last_screen(await self._click(uid, "admin_habit_reminders"), context="habit reminders")
        await self._click_button(uid, hab_rem, "Окно выполнения")
        self.assertEqual((await self._fsm_data(uid)).get("game_return_callback"), "admin_habit_reminders")

        hab_game = self._last_screen(await self._click(uid, "admin_habit_game"), context="jump to habit game")
        self.assertIsNone(await self._fsm_state(uid))
        g_prompt = await self._click_button(uid, hab_game, "время (минуты)")
        self.assertEqual(self._button_by_label(g_prompt, "Отмена")[1], "admin_habit_game")
        after_g = self._last_screen(await self._send_text(uid, "50"), context="save window from habit_game")
        self.assertEqual(self._button_callbacks(after_g)[-1], "admin_habit_settings")

        # 4) Visit admin_reminders_settings, then click bare legacy edit_cont_main:main_reminder_first (no stale return_callback!)
        await self._click(uid, "admin_reminders_settings")
        legacy_prompt = self._last_screen(
            await self._click(uid, "edit_cont_main:main_reminder_first"),
            context="bare legacy edit_cont_main",
        )
        self.assertEqual(self._button_by_label(legacy_prompt, "Отмена")[1], "admin_cat_main")

        # 5) Jump into Mailing, back out -> FSM completely empty, subsequent text does not mutate DB
        mailing = self._last_screen(await self._click(uid, "admin_mailing"), context="jump to mailing")
        self.assertEqual(await self._fsm_state(uid), handlers.AdminStates.mailing_content.state)
        await self._click_button(uid, mailing, "Назад")
        self.assertIsNone(await self._fsm_state(uid))
        self.assertEqual(await self._fsm_data(uid), {})

    # =========================================================================
    # 6. ALL FOUR ADMIN ROLES ACCESS BOUNDARIES
    # =========================================================================

    async def test_all_four_admin_roles_access_boundaries_on_automations_and_editors(self):
        # 1) OWNER and FULL_ADMIN can access all Automations, Payments, and Content screens
        for uid in (self.OWNER_ID, self.FULL_ADMIN_ID):
            root = await self._open_admin_root(uid)
            root_cbs = self._button_callbacks(root)
            self.assertIn("admin_section_automation", root_cbs)
            self.assertIn("admin_payment_settings", root_cbs)
            self.assertIn("admin_section_content", root_cbs)

            auto = await self._click_button(uid, root, "Автоматизации")
            self.assertEqual(len(self._button_callbacks(auto)), 8)

            for cb in (
                "automation_menu",
                "admin_reminders_settings",
                "admin_sub_notifs_auto",
                "admin_habit_reminders",
                "admin_journal_reminders",
                "admin_followup_list",
                "admin_sub_notifs",
            ):
                screen = self._last_screen(await self._click(uid, cb), context=f"role {uid} -> {cb}")
                self.assertTrue(screen["buttons"], f"Expected buttons for {uid} on {cb}")

        # 2) CONTENT_EDITOR: sees Content, NOT Automations/Payments; blocked from direct Automations/Payments callbacks
        editor_root = await self._open_admin_root(self.CONTENT_EDITOR_ID)
        editor_root_cbs = self._button_callbacks(editor_root)
        self.assertIn("admin_section_content", editor_root_cbs)
        self.assertNotIn("admin_section_automation", editor_root_cbs)
        self.assertNotIn("admin_payment_settings", editor_root_cbs)

        forbidden_for_editor = (
            "admin_section_automation",
            "automation_menu",
            "admin_reminders_settings",
            "admin_toggle_reminders",
            "admin_set_reminder_first",
            "admin_set_reminder_next",
            "admin_sub_notifs_auto",
            "admin_sub_notifs_rem",
            "admin_sub_notifs",
            "admin_toggle_sub_notifs__admin_sub_notifs_auto",
            "admin_toggle_sub_notifs__admin_sub_notifs",
            "admin_habit_reminders",
            "admin_journal_reminders",
            "admin_followup_list",
            "admin_mailing",
            "admin_payment_settings",
            "admin_prodamus_settings",
            "edit_cont_sub:notif_trial_expiring:admin_sub_notifs_auto",
            "edit_cont_sub:notif_trial_expiring:admin_sub_notifs",
            "edit_cont_main:main_reminder_first:admin_reminders_settings",
            "edit_cont_habits:habit_reminder_text:admin_habit_reminders",
            "edit_cont_journal:journal_reminder_text:admin_journal_reminders",
            "set_game_window:admin_habit_reminders",
            "set_game_broken_msg:admin_habit_reminders",
        )
        for cb in forbidden_for_editor:
            events = await self._click(self.CONTENT_EDITOR_ID, cb)
            answers = [e for e in events if e["kind"] == "callback_answer"]
            renders = [e for e in events if e["kind"] in {"send_message", "edit_text", "edit_reply_markup"}]
            self.assertTrue(
                answers and any(a["show_alert"] for a in answers),
                f"CONTENT_EDITOR must get show_alert denial on {cb}, got {events}",
            )
            self.assertEqual(renders, [], f"CONTENT_EDITOR must not receive screen on {cb}")
            self.assertIsNone(await self._fsm_state(self.CONTENT_EDITOR_ID))

        # CONTENT_EDITOR CAN edit notification texts via Content entry points & returns to Content parents
        editor_content = await self._click_button(self.CONTENT_EDITOR_ID, editor_root, "Контент и программы")
        editor_list = await self._click_button(self.CONTENT_EDITOR_ID, editor_content, "Контент и разделы")
        editor_sub_cat = await self._click_button(self.CONTENT_EDITOR_ID, editor_list, "Подписка")
        editor_prompt = await self._click_button(self.CONTENT_EDITOR_ID, editor_sub_cat, "Окончание подписки")
        editor_back_cat = self._last_screen(
            await self._send_text(self.CONTENT_EDITOR_ID, "Редактор обновил текст ({time_left}, {date})"),
            context="CONTENT_EDITOR save notif_sub_expiring",
        )
        self.assertEqual(self._button_callbacks(editor_back_cat)[-1], "admin_content_list")
        async with async_session_maker() as session:
            self.assertEqual(
                (await session.get(Content, "notif_sub_expiring")).text_content,
                "Редактор обновил текст ({time_left}, {date})",
            )

        editor_habits = self._last_screen(await self._click(self.CONTENT_EDITOR_ID, "admin_habit_settings"))
        editor_h_prompt = await self._click_button(self.CONTENT_EDITOR_ID, editor_habits, "Текст напоминания о привычке")
        self.assertEqual(self._button_by_label(editor_h_prompt, "Отмена")[1], "admin_habit_settings")
        await self._click_button(self.CONTENT_EDITOR_ID, editor_h_prompt, "Отмена")

        editor_journal = self._last_screen(await self._click(self.CONTENT_EDITOR_ID, "admin_journal_menu"))
        editor_j_prompt = await self._click_button(self.CONTENT_EDITOR_ID, editor_journal, "Текст напоминания о дневнике")
        self.assertEqual(self._button_by_label(editor_j_prompt, "Отмена")[1], "admin_journal_menu")
        await self._click_button(self.CONTENT_EDITOR_ID, editor_j_prompt, "Отмена")

        # 3) SUPPORT: sees only Clients; blocked from Automations, Payments, AND Content editors
        support_root = await self._open_admin_root(self.SUPPORT_ID)
        self.assertEqual(self._button_callbacks(support_root), ["admin_clients_list_0"])

        forbidden_for_support = (
            *forbidden_for_editor,
            "admin_section_content",
            "admin_content_list",
            "admin_cat_subscription",
            "admin_cat_habits",
            "admin_cat_journal",
            "admin_habit_settings",
            "admin_habit_game",
            "admin_journal_menu",
            "edit_cont_subscription:notif_trial_expiring",
            "edit_cont_habits:habit_reminder_text:admin_habit_settings",
            "edit_cont_journal:journal_reminder_text:admin_journal_menu",
            "set_game_window",
            "set_game_broken_msg",
        )
        for cb in forbidden_for_support:
            events = await self._click(self.SUPPORT_ID, cb)
            answers = [e for e in events if e["kind"] == "callback_answer"]
            renders = [e for e in events if e["kind"] in {"send_message", "edit_text", "edit_reply_markup"}]
            self.assertTrue(
                answers and any(a["show_alert"] for a in answers),
                f"SUPPORT must get show_alert denial on {cb}, got {events}",
            )
            self.assertEqual(renders, [], f"SUPPORT must not receive screen on {cb}")
            self.assertIsNone(await self._fsm_state(self.SUPPORT_ID))

    # =========================================================================
    # 7. NAVIGATION MAP CONTRACT VALIDATION
    # =========================================================================

    async def test_admin_navigation_map_contract_validates_cleanly(self):
        errors = admin_navigation_map.validate_routes()
        self.assertEqual(errors, [], f"admin_navigation_map contract errors: {errors}")

        entries = {route.entry_callback for route in admin_navigation_map.NAVIGATION_ROUTES}
        for required_entry in (
            "admin_section_automation",
            "automation_menu",
            "admin_reminders_settings",
            "admin_sub_notifs_auto",
            "admin_habit_reminders",
            "admin_journal_reminders",
            "admin_followup_list",
            "admin_mailing",
            "admin_sub_notifs",
            "admin_habit_settings",
            "admin_habit_game",
            "admin_journal_menu",
            "admin_cat_subscription",
        ):
            self.assertIn(required_entry, entries, f"Missing route in admin_navigation_map: {required_entry}")

    # =========================================================================
    # 8. TARGETED CHECKS: HONEST EDITOR PROMPTS, ATTACHMENTS, PREVIEWS & LABELS
    # =========================================================================

    async def test_text_only_notification_editors_do_not_offer_media_and_reject_attachments(self):
        uid = self.OWNER_ID
        sample_photo = [PhotoSize(file_id="fake_photo_id", file_unique_id="u_photo", width=100, height=100)]
        sample_video = Video(file_id="fake_video_id", file_unique_id="u_video", width=100, height=100, duration=5)
        sample_doc = Document(file_id="fake_doc_id", file_unique_id="u_doc", file_name="note.pdf")

        # 1) Verify all 11 text-only notification prompts do NOT invite photo/video and explain text-only limit
        text_only_callbacks = [
            *(f"edit_cont_sub:{key}:admin_sub_notifs_auto" for key, _ in handlers.SUBSCRIPTION_NOTIFICATION_ITEMS),
            "edit_cont_habits:habit_reminder_text:admin_habit_reminders",
            "edit_cont_journal:journal_reminder_text:admin_journal_reminders",
            "edit_cont_main:main_reminder_first:admin_reminders_settings",
            "edit_cont_main:main_reminder_common:admin_reminders_settings",
        ]
        for cb_data in text_only_callbacks:
            prompt = self._last_screen(await self._click(uid, cb_data), context=f"prompt {cb_data}")
            self.assertNotIn("фото/видео с подписью", prompt["text"], cb_data)
            self.assertIn("текстовое уведомление", prompt["text"].lower(), cb_data)
            cancel_cb = self._button_by_label(prompt, "Отмена")[1]
            await self._click(uid, cancel_cb, message_id=prompt["message_id"])

        # 2) Sending photo (with caption), video, or document to a text-only notification is rejected without saving
        key = "notif_trial_expiring"
        async with async_session_maker() as session:
            before_text = (await session.get(Content, key)).text_content

        prompt = self._last_screen(
            await self._click(uid, f"edit_cont_sub:{key}:admin_sub_notifs_auto"),
            context="open notif_trial_expiring for attachment rejection",
        )
        for kind, kwargs in (
            ("photo", {"photo": sample_photo, "caption": "Подпись к фото"}),
            ("video", {"video": sample_video, "caption": "Подпись к видео"}),
            ("document", {"document": sample_doc, "caption": "Документ"}),
        ):
            err_screen = self._last_screen(
                await self._send_text(uid, None, **kwargs),
                context=f"reject {kind} for {key}",
            )
            self.assertIn("не поддерживаются", err_screen["text"])
            self.assertEqual(self._button_by_label(err_screen, "Отмена")[1], "admin_sub_notifs_auto")
            self.assertEqual(await self._fsm_state(uid), handlers.AdminStates.edit_content.state)
            async with async_session_maker() as session:
                self.assertEqual((await session.get(Content, key)).text_content, before_text)
                media_rows = (
                    await session.execute(select(ContentMedia).where(ContentMedia.content_key == key))
                ).scalars().all()
                self.assertEqual(media_rows, [], f"{kind} must not persist ContentMedia for text-only notification")

        # After rejection, sending plain text still saves cleanly and returns to admin_sub_notifs_auto
        saved_screen = self._last_screen(
            await self._send_text(uid, "Чистый текст уведомления до {date} ({time_left})"),
            context="save plain text after rejected attachment",
        )
        self.assertEqual(self._button_callbacks(saved_screen)[-1], "admin_section_automation")
        async with async_session_maker() as session:
            self.assertEqual(
                (await session.get(Content, key)).text_content,
                "Чистый текст уведомления до {date} ({time_left})",
            )

        # 3) Broken streak editor also explains text-only limit and rejects attachments without DB mutation
        async with async_session_maker() as session:
            before_broken = (await session.get(HabitConfig, 1)).broken_streak_message
        broken_prompt = self._last_screen(
            await self._click(uid, "set_game_broken_msg:admin_habit_reminders"),
            context="broken streak prompt",
        )
        self.assertIn("текстовое уведомление", broken_prompt["text"].lower())
        broken_err = self._last_screen(
            await self._send_text(uid, None, photo=sample_photo, caption="Фото срыва"),
            context="reject photo in set_game_broken_msg",
        )
        self.assertIn("не поддерживаются", broken_err["text"])
        self.assertEqual(self._button_by_label(broken_err, "Отмена")[1], "admin_habit_reminders")
        async with async_session_maker() as session:
            self.assertEqual((await session.get(HabitConfig, 1)).broken_streak_message, before_broken)

    async def test_notif_sub_expired_hint_and_preview_match_empty_plan_name_behavior(self):
        uid = self.OWNER_ID
        # 1) Default notif_sub_expired prompt warns that {plan_name} can be empty in part of checks
        prompt = self._last_screen(
            await self._click(uid, "edit_cont_sub:notif_sub_expired:admin_sub_notifs_auto"),
            context="default notif_sub_expired prompt",
        )
        self.assertIn("{date}", prompt["text"])
        self.assertIn("{plan_name}", prompt["text"])
        self.assertIn("может остаться пустой", prompt["text"])

        # 2) Save template using {plan_name}, then re-open -> preview shows BOTH named-plan and empty-plan outputs
        await self._send_text(uid, "Тариф «{plan_name}» завершился {date}.")
        prompt_with_plan = self._last_screen(
            await self._click(uid, "edit_cont_sub:notif_sub_expired:admin_sub_notifs_auto"),
            context="notif_sub_expired prompt with {plan_name}",
        )
        self.assertIn("Тариф «Премиум» завершился 25.11.2026 19:00.", prompt_with_plan["text"])
        self.assertIn("Тариф «» завершился 25.11.2026 19:00.", prompt_with_plan["text"])

        # 3) notif_low_balance preview uses the actual PaymentConfig.low_balance_threshold from DB
        async with async_session_maker() as session:
            pay_cfg = await session.get(PaymentConfig, 1)
            pay_cfg.low_balance_threshold = 27.5
            await session.commit()
        low_prompt = self._last_screen(
            await self._click(uid, "edit_cont_sub:notif_low_balance:admin_sub_notifs_auto"),
            context="notif_low_balance prompt",
        )
        self.assertIn("27.5", low_prompt["text"])

    async def test_admin_alerts_toggle_label_reflects_payments_and_expirations(self):
        uid = self.OWNER_ID
        for entry_cb in ("admin_sub_notifs_auto", "admin_sub_notifs", "admin_prodamus_settings"):
            screen = self._last_screen(await self._click(uid, entry_cb), context=f"alerts label on {entry_cb}")
            labels = self._button_labels(screen)
            self.assertFalse(
                any("о покупках" in label.lower() for label in labels),
                f"Old purchase-only label still shown on {entry_cb}: {labels}",
            )
            toggle_label, toggle_cb = self._button_by_label(screen, "оплаты и истечения")
            self.assertTrue(toggle_cb.startswith("admin_toggle_sub_notifs__"))
            self.assertIn("истечения", toggle_label.lower())

        # Verify toggling from admin_sub_notifs_auto updates SubscriptionConfig.notifications_enabled
        async with async_session_maker() as session:
            before = (await session.get(SubscriptionConfig, 1)).notifications_enabled
        screen = self._last_screen(await self._click(uid, "admin_sub_notifs_auto"), context="sub auto toggle")
        self.assertIn("истечения подписок", screen["text"].lower())
        await self._click_button(uid, screen, "оплаты и истечения")
        async with async_session_maker() as session:
            self.assertEqual((await session.get(SubscriptionConfig, 1)).notifications_enabled, not before)

    async def test_habit_victory_message_editor_does_not_promise_formatting_and_stores_plain_text(self):
        uid = self.OWNER_ID
        sample_photo = [PhotoSize(file_id="win_photo", file_unique_id="u_win", width=100, height=100)]

        game_screen = self._last_screen(await self._click(uid, "admin_habit_game"), context="open admin_habit_game")
        prompt = await self._click_button(uid, game_screen, "Изменить текст победы")

        # Must NOT promise Telegram formatting; must explicitly state plain text without formatting/attachments
        self.assertNotIn("🎨", prompt["text"])
        self.assertIn("обычным текстом без форматирования", prompt["text"].lower())
        self.assertIn("ПОБЕДА! ЦИКЛ ЗАВЕРШЕН!", prompt["text"])
        self.assertEqual(self._button_by_label(prompt, "Отмена")[1], "admin_habit_game")

        # Attachment is rejected without modifying DB
        async with async_session_maker() as session:
            before_final = (await session.get(HabitConfig, 1)).final_message
        err = self._last_screen(
            await self._send_text(uid, None, photo=sample_photo, caption="Фото победы"),
            context="reject photo in set_game_msg",
        )
        self.assertIn("не поддерживаются", err["text"])
        async with async_session_maker() as session:
            self.assertEqual((await session.get(HabitConfig, 1)).final_message, before_final)

        # Sending formatted Telegram text with bold entity stores PLAIN text (no raw <b> tags that runtime would escape!)
        raw_victory = "Поздравляем! Ты прошёл путь героя!"
        after_save = self._last_screen(
            await self._send_text(
                uid,
                raw_victory,
                entities=[MessageEntity(type="bold", offset=0, length=12)],
            ),
            context="save plain victory message",
        )
        self.assertIn("Настройки геймификации", after_save["text"])
        async with async_session_maker() as session:
            saved_final = (await session.get(HabitConfig, 1)).final_message
            self.assertEqual(saved_final, raw_victory)
            self.assertNotIn("<b>", saved_final)
