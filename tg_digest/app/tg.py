"""Telegram от имени аккаунта пользователя (Telethon). Только чтение + пометка прочитанным."""
import asyncio
import json
import logging
import os
from datetime import datetime, timezone

from telethon import TelegramClient, functions, types, utils
from telethon.errors import SessionPasswordNeededError

from . import db
from .settings import DATA_DIR, Settings

log = logging.getLogger("tg_digest.tg")

SESSION_PATH = os.path.join(DATA_DIR, "telegram")  # Telethon добавит .session
PAUSE_BETWEEN_CHATS = 3  # секунды, чтобы не частить запросами


def link_preview(m) -> str | None:
    """Предпросмотр ссылки, который Telegram сам подтягивает к сообщению: заголовок и описание страницы.
    Исходный URL сохраняется как есть; на сам сайт мы не ходим."""
    media = getattr(m, "media", None)
    if not isinstance(media, types.MessageMediaWebPage):
        return None
    wp = media.webpage
    if not isinstance(wp, types.WebPage):
        return None  # предпросмотр ещё не готов или пустой
    url = wp.url or ""
    domain = (wp.display_url or url).split("//")[-1].split("/")[0].removeprefix("www.")
    data = {"url": url, "title": (wp.title or "").strip()[:200], "description": (wp.description or "").strip()[:300],
            "site": (wp.site_name or "").strip()[:60], "domain": domain}
    return json.dumps(data, ensure_ascii=False) if data["title"] or data["description"] else None


def media_label(m) -> str | None:
    """Плейсхолдер для медиа: [фото], [файл: name.pdf], [голосовое 0:42] …"""
    if not m.media:
        return None
    if m.sticker:
        return "стикер"
    if m.photo:
        return "фото"
    if m.voice:
        d = int(getattr(m.file, "duration", 0) or 0)
        return f"голосовое {d // 60}:{d % 60:02d}"
    if m.video_note:
        return "видеокружок"
    if m.video:
        return "видео"
    if m.gif:
        return "gif"
    if m.poll:
        q = m.poll.poll.question
        q = getattr(q, "text", q)
        return f"опрос: {q}"
    if m.geo or m.venue:
        return "геолокация"
    if m.contact:
        return "контакт"
    if m.document:
        name = getattr(m.file, "name", None)
        return f"файл: {name}" if name else "файл"
    if isinstance(m.media, types.MessageMediaWebPage):
        return None  # превью ссылки — сама ссылка уже в тексте
    return "медиа"


def topic_of(m) -> int | None:
    r = m.reply_to
    if r is not None and getattr(r, "forum_topic", False):
        return r.reply_to_top_id or r.reply_to_msg_id
    return None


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

    # ---------- чаты и темы ----------

    async def refresh_dialogs(self) -> int:
        rows = []
        async for d in self.client.iter_dialogs():
            if d.is_group:
                kind = "группа"
            elif d.is_channel:
                kind = "канал"
            else:
                continue  # личные переписки не трогаем
            ent = d.entity
            forum = bool(getattr(ent, "forum", False))
            rows.append(dict(key=db.source_key(d.id, None), chat_id=d.id, topic_id=None,
                             title=d.name or str(d.id), kind=kind,
                             username=getattr(ent, "username", None), is_forum=int(forum)))
        db.upsert_sources(rows)
        return len(rows)

    async def refresh_topics(self, chat_id: int) -> int:
        """Список тем группы-форума → отдельные источники «Группа / Тема»."""
        parent = db.get_source(str(chat_id))
        entity = await self.client.get_entity(chat_id)
        res = await self.client(functions.channels.GetForumTopicsRequest(
            channel=entity, offset_date=None, offset_id=0, offset_topic=0, limit=100))
        rows = []
        for t in res.topics:
            if not isinstance(t, types.ForumTopic):
                continue
            rows.append(dict(key=db.source_key(chat_id, t.id), chat_id=chat_id, topic_id=t.id,
                             title=f"{parent['title']} / {t.title}", kind="тема",
                             username=parent["username"], is_forum=0))
        db.upsert_sources(rows)
        return len(rows)

    # ---------- сообщения ----------

    async def fetch(self, chat_id: int, start: datetime, end: datetime) -> tuple[int, int]:
        """Скачивает сообщения чата за [start, end) (UTC) в базу. Ничего не помечает прочитанным.
        Возвращает (сколько сохранено, максимальный id сообщения периода)."""
        entity = await self.client.get_entity(chat_id)
        rows, batch, max_id = 0, [], 0
        async for m in self.client.iter_messages(entity, offset_date=start, reverse=True, wait_time=1):
            if m.date >= end:
                break
            max_id = max(max_id, m.id)
            if isinstance(m, types.MessageService):
                continue  # вход/выход участников и прочие служебные
            text = (m.message or "").strip()
            media = media_label(m)
            if not text and not media:
                continue
            sender = m.sender
            name = utils.get_display_name(sender) if sender else ""
            if getattr(sender, "bot", False):
                name = f"🤖 {name}"  # пометка: сообщения ботов в сводку не идут
            if not name and m.post_author:
                name = m.post_author
            reactions = sum(r.count for r in m.reactions.results) if m.reactions and m.reactions.results else 0
            reply_to = m.reply_to.reply_to_msg_id if m.reply_to else None
            topic = topic_of(m)
            if topic and reply_to == topic and not (m.reply_to and m.reply_to.reply_to_top_id):
                reply_to = None  # «ответ» на корень темы — это просто сообщение в теме
            batch.append(dict(
                chat_id=chat_id, msg_id=m.id,
                date_utc=m.date.astimezone(timezone.utc).isoformat(timespec="seconds"),
                sender_id=m.sender_id, sender_name=name or "без имени",
                is_me=int(m.sender_id == self.me_id), mentioned=int(bool(m.mentioned)),
                reply_to=reply_to, text=text, topic_id=topic, fwd=int(m.fwd_from is not None),
                media=media, reactions=reactions, replies=m.replies.replies if m.replies else 0,
                views=m.views, pinned=int(bool(getattr(m, "pinned", False))), edited=int(m.edit_date is not None),
                preview=link_preview(m),
            ))
            if len(batch) >= 200:
                db.save_messages(batch)
                rows += len(batch)
                batch = []
        db.save_messages(batch)
        rows += len(batch)
        await self._mark_pinned(entity, chat_id)
        await asyncio.sleep(PAUSE_BETWEEN_CHATS)
        return rows, max_id

    async def _mark_pinned(self, entity, chat_id: int) -> None:
        """Признак pinned в истории приходит не всегда — сверяемся со списком закрепов."""
        try:
            ids = [m.id async for m in self.client.iter_messages(
                entity, filter=types.InputMessagesFilterPinned, limit=50)]
            if ids:
                marks = ",".join("?" * len(ids))
                db.execute(f"UPDATE messages SET pinned=1 WHERE chat_id=? AND msg_id IN ({marks})", (chat_id, *ids))
        except Exception as e:  # noqa: BLE001
            log.info("закрепы %s: %s", chat_id, e)

    async def mark_read(self, chat_id: int, max_id: int, topic_id: int | None = None) -> None:
        """Помечает прочитанным до max_id (для темы — только её). Счётчик упоминаний (@) не трогаем."""
        entity = await self.client.get_entity(chat_id)
        if topic_id:
            await self.client(functions.messages.ReadDiscussionRequest(
                peer=entity, msg_id=topic_id, read_max_id=max_id))
        else:
            await self.client.send_read_acknowledge(entity, max_id=max_id, clear_mentions=False)
