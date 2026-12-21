"""Telegram от имени аккаунта пользователя (Telethon). Только чтение + пометка прочитанным."""
import asyncio
import logging
import os
from datetime import datetime, timezone

from telethon import TelegramClient, utils
from telethon.errors import SessionPasswordNeededError

from . import db
from .settings import DATA_DIR, Settings

log = logging.getLogger("tg_digest.tg")

SESSION_PATH = os.path.join(DATA_DIR, "telegram")  # Telethon добавит .session
PAUSE_BETWEEN_CHATS = 3  # секунды, чтобы не частить запросами


class Telegram:
    def __init__(self, settings: Settings):
        self.s = settings
        self.client: TelegramClient | None = None
        self.me_id: int | None = None
        self.me_name: str = ""
        self._phone: str | None = None
        self._phone_code_hash: str | None = None

    # ---------- подключение и вход ----------

    async def connect(self) -> None:
        if not self.s.tg_ready:
            return
        self.client = TelegramClient(
            SESSION_PATH, self.s.api_id, self.s.api_hash,
            device_model="TG Digest (Home Assistant)",
            flood_sleep_threshold=600,  # на FloodWait до 10 минут просто ждём
        )
        await self.client.connect()
        if await self.client.is_user_authorized():
            await self._load_me()

    async def _load_me(self) -> None:
        me = await self.client.get_me()
        self.me_id = me.id
        self.me_name = utils.get_display_name(me)

    @property
    def authorized(self) -> bool:
        return self.me_id is not None

    async def send_code(self, phone: str) -> None:
        sent = await self.client.send_code_request(phone)
        self._phone, self._phone_code_hash = phone, sent.phone_code_hash

    async def sign_in(self, code: str, password: str | None = None) -> str:
        """Возвращает 'ok' или 'password_needed'."""
        try:
            await self.client.sign_in(self._phone, code, phone_code_hash=self._phone_code_hash)
        except SessionPasswordNeededError:
            if not password:
                return "password_needed"
            await self.client.sign_in(password=password)
        await self._load_me()
        return "ok"

    async def sign_in_password(self, password: str) -> None:
        await self.client.sign_in(password=password)
        await self._load_me()

    # ---------- чаты ----------

    async def refresh_dialogs(self) -> int:
        chats = []
        async for d in self.client.iter_dialogs():
            if d.is_group:
                kind = "группа"
            elif d.is_channel:
                kind = "канал"
            else:
                continue  # личные переписки не трогаем
            chats.append((d.id, d.name or str(d.id), kind))
        db.upsert_chats(chats)
        return len(chats)

    # ---------- сообщения ----------

    async def fetch(self, chat_id: int, start: datetime, end: datetime) -> tuple[int, int]:
        """Скачивает сообщения чата за [start, end) (UTC) в базу. Ничего не помечает прочитанным.
        Возвращает (сколько текстовых сообщений сохранено, максимальный id любого сообщения периода)."""
        entity = await self.client.get_entity(chat_id)
        rows, batch, max_id = 0, [], 0
        async for m in self.client.iter_messages(entity, offset_date=start, reverse=True, wait_time=1):
            if m.date >= end:
                break
            max_id = max(max_id, m.id)
            text = (m.message or "").strip()
            if not text:
                continue  # медиа без подписи, стикеры, голосовые, служебные
            sender = m.sender
            name = utils.get_display_name(sender) if sender else ""
            if not name and m.post_author:
                name = m.post_author
            reply_to = m.reply_to.reply_to_msg_id if m.reply_to else None
            batch.append((
                chat_id, m.id, m.date.astimezone(timezone.utc).isoformat(timespec="seconds"),
                m.sender_id, name or "без имени", int(m.sender_id == self.me_id),
                int(bool(m.mentioned)), reply_to, text,
            ))
            if len(batch) >= 200:
                db.save_messages(batch)
                rows += len(batch)
                batch = []
        db.save_messages(batch)
        rows += len(batch)
        await asyncio.sleep(PAUSE_BETWEEN_CHATS)
        return rows, max_id

    async def mark_read(self, chat_id: int, max_id: int) -> None:
        """Помечает прочитанным до max_id. Счётчик упоминаний (@) не трогаем."""
        entity = await self.client.get_entity(chat_id)
        await self.client.send_read_acknowledge(entity, max_id=max_id, clear_mentions=False)
