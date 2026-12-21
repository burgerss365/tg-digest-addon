"""Сводки: ежедневная за вчера и первая (за выбранный период, по одному дню от старого к новому)."""
import asyncio
import logging
from collections import deque
from datetime import date, datetime, time, timedelta, timezone

import httpx

from . import db
from .llm import LLM
from .settings import Settings
from .tg import Telegram

log = logging.getLogger("tg_digest.digest")

TG_LIMIT = 4000
MAX_MSG_CHARS = 1500

SYSTEM_FINAL = """Ты аналитик переписки в Telegram. Пишешь по-русски, коротко и только по фактам из текста. Ничего не выдумывай.
Пользователь, для которого пишется сводка, в переписке обозначен как «Я». Сообщения с пометкой [ТЕБЕ] адресованы ему.

Формат ответа (пустые разделы пропускай, без вступлений и заключений):
📌 Главное:
• ...
✅ Решения и договорённости:
• ...
❓ Адресовано тебе:
• кто — что просит или спрашивает
📅 Даты, сроки, суммы:
• ...
Всего не больше 15 пунктов."""

SYSTEM_NOTES = """Ты делаешь промежуточные заметки по фрагменту переписки в Telegram для последующей сводки.
По-русски, сжато, списком, только факты из текста, без выдумок.
Пользователь обозначен как «Я». Сообщения с пометкой [ТЕБЕ] адресованы ему — их сохраняй обязательно, с указанием автора.
Выпиши: темы, решения и договорённости, вопросы и просьбы к пользователю, кто что обещал, даты, сроки, суммы."""


def est_tokens(text: str) -> int:
    return len(text) // 3 + 1  # кириллица: ~3 символа на токен, с запасом


class Digest:
    def __init__(self, settings: Settings, tg: Telegram, llm: LLM):
        self.s, self.tg, self.llm = settings, tg, llm
        self.lock = asyncio.Lock()
        self.status = "ожидание"
        self.cancel_requested = False
        self.events: deque[str] = deque(maxlen=60)

    # ---------- служебное ----------

    def event(self, msg: str) -> None:
        stamp = datetime.now(self.s.tz).strftime("%d.%m %H:%M:%S")
        self.events.appendleft(f"{stamp}  {msg}")
        log.info(msg)

    def _check_cancel(self) -> None:
        if self.cancel_requested:
            raise asyncio.CancelledError("остановлено пользователем")

    def local_midnight(self, d: date) -> datetime:
        return datetime.combine(d, time(0, 0), tzinfo=self.s.tz).astimezone(timezone.utc)

    # ---------- форматирование переписки ----------

    def _lines(self, rows) -> list[str]:
        out = []
        for r in rows:
            dt = datetime.fromisoformat(r["date_utc"]).astimezone(self.s.tz)
            who = "Я" if r["is_me"] else r["sender_name"]
            mark = " [ТЕБЕ]" if (not r["is_me"] and (r["mentioned"] or r["reply_to_me"])) else ""
            text = r["text"].replace("\n", " ")
            if len(text) > MAX_MSG_CHARS:
                text = text[:MAX_MSG_CHARS] + "…"
            out.append(f"[{dt:%d.%m %H:%M}] {who}{mark}: {text}")
        return out

    def _chunks(self, lines: list[str]) -> list[str]:
        chunks, cur, size = [], [], 0
        for line in lines:
            t = est_tokens(line)
            if cur and size + t > self.s.chunk_tokens:
                chunks.append("\n".join(cur))
                cur, size = [], 0
            cur.append(line)
            size += t
        if cur:
            chunks.append("\n".join(cur))
        return chunks

    # ---------- map-reduce ----------

    async def summarize(self, title: str, lines: list[str], period: str) -> str:
        header = f"Группа «{title}», период: {period}.\n\n"
        chunks = self._chunks(lines)
        if len(chunks) == 1:
            return await self.llm.chat(SYSTEM_FINAL, header + "Переписка:\n" + chunks[0])

        notes = []
        for i, chunk in enumerate(chunks, 1):
            self._check_cancel()
            self.status = f"«{title}»: часть {i}/{len(chunks)}"
            notes.append(await self.llm.chat(SYSTEM_NOTES, header + "Фрагмент переписки:\n" + chunk, 800))

        # если заметок слишком много — сворачиваем их ещё раз
        while est_tokens("\n\n".join(notes)) > self.s.chunk_tokens and len(notes) > 1:
            merged = []
            for i in range(0, len(notes), 4):
                self._check_cancel()
                merged.append(await self.llm.chat(SYSTEM_NOTES, header + "Заметки:\n" + "\n\n".join(notes[i:i + 4]), 800))
            notes = merged
        return await self.llm.chat(SYSTEM_FINAL, header + "Заметки по частям переписки:\n" + "\n\n".join(notes))

    # ---------- публикация ----------

    async def post(self, text: str) -> None:
        if not self.s.bot_ready:
            raise RuntimeError("не заданы bot_token / channel_id в конфигурации")
        parts, cur = [], ""
        for para in text.split("\n"):
            while len(para) > TG_LIMIT:
                parts.append(para[:TG_LIMIT])
                para = para[TG_LIMIT:]
            if len(cur) + len(para) + 1 > TG_LIMIT:
                parts.append(cur)
                cur = ""
            cur += para + "\n"
        if cur.strip():
            parts.append(cur)
        async with httpx.AsyncClient(timeout=30) as client:
            for part in parts:
                r = await client.post(
                    f"https://api.telegram.org/bot{self.s.bot_token}/sendMessage",
                    json={"chat_id": self.s.channel_id, "text": part.strip(),
                          "link_preview_options": {"is_disabled": True}},
                )
                if r.status_code != 200:
                    raise RuntimeError(f"бот не смог отправить сообщение: {r.text[:200]}")
                await asyncio.sleep(1)

    async def _after_post(self, chat, max_id: int) -> None:
        if chat["mark_read"] and max_id:
            await self.tg.mark_read(chat["id"], max_id)
            self.event(f"«{chat['title']}»: помечено прочитанным")

    # ---------- задачи ----------

    async def run_daily(self, day: date | None = None) -> None:
        """Сводка за прошедший день (по умолчанию вчера) по всем выбранным чатам с готовой первой сводкой."""
        async with self.lock:
            self.cancel_requested = False
            today = datetime.now(self.s.tz).date()
            day = day or (today - timedelta(days=1))
            start, end = self.local_midnight(day), self.local_midnight(day + timedelta(days=1))
            chats = [c for c in db.selected_chats() if c["backfilled"]]
            self.event(f"Ежедневная сводка за {day:%d.%m.%Y}: чатов {len(chats)}")
            quiet = []
            try:
                for chat in chats:
                    self._check_cancel()
                    self.status = f"скачиваю «{chat['title']}»"
                    _, max_id = await self.tg.fetch(chat["id"], start, end)
                    rows = db.messages_between(chat["id"], start.isoformat(), end.isoformat())
                    if not rows:
                        quiet.append(chat["title"])
                        continue
                    self.status = f"анализирую «{chat['title']}» ({len(rows)} сообщ.)"
                    summary = await self.summarize(chat["title"], self._lines(rows), f"{day:%d.%m.%Y}")
                    db.save_summary(chat["id"], "daily", start.isoformat(), end.isoformat(), summary)
                    await self.post(f"📊 {chat['title']}\n{day:%d.%m.%Y} · {len(rows)} сообщ.\n\n{summary}")
                    await self._after_post(chat, max_id)
                    self.event(f"«{chat['title']}»: сводка отправлена ({len(rows)} сообщ.)")
                if quiet:
                    await self.post(f"💤 Без активности {day:%d.%m.%Y}: " + ", ".join(quiet))
                db.kv_set("last_daily", day.isoformat())
                cutoff = datetime.now(timezone.utc) - timedelta(days=self.s.retention_days)
                db.purge_old_messages(cutoff.isoformat())
                self.event("Ежедневная сводка готова")
            except asyncio.CancelledError:
                self.event("Ежедневная сводка остановлена")
            except Exception as e:  # noqa: BLE001
                self.event(f"Ошибка ежедневной сводки: {e}")
                log.exception("daily failed")
            finally:
                self.status = "ожидание"

    async def run_backfill(self, chat_id: int) -> None:
        """Первая сводка по чату за выбранный период: по одному дню, от старого к вчерашнему.
        Каждый готовый день сразу публикуется. После перезапуска продолжает со следующего дня."""
        async with self.lock:
            self.cancel_requested = False
            chat = db.get_chat(chat_id)
            days = chat["backfill_days"] or self.s.default_backfill_days
            today = datetime.now(self.s.tz).date()
            first_day = today - timedelta(days=days)
            resume_key = f"backfill_next_{chat_id}"
            resume = db.kv_get(resume_key)
            d = max(first_day, date.fromisoformat(resume)) if resume else first_day
            title = chat["title"]
            total = (today - first_day).days
            self.event(f"«{title}»: первая сводка по дням за {total} дн., начиная с {d:%d.%m.%Y}")
            try:
                if d < today:
                    self.status = f"скачиваю «{title}» за {(today - d).days} дн."
                    await self.tg.fetch(chat_id, self.local_midnight(d), self.local_midnight(today))
                while d < today:
                    self._check_cancel()
                    n = (d - first_day).days + 1
                    start, end = self.local_midnight(d), self.local_midnight(d + timedelta(days=1))
                    rows = db.messages_between(chat_id, start.isoformat(), end.isoformat())
                    if rows:
                        self.status = f"«{title}»: день {d:%d.%m} ({n}/{total}, {len(rows)} сообщ.)"
                        summary = await self.summarize(title, self._lines(rows), f"{d:%d.%m.%Y}")
                        db.save_summary(chat_id, "daily", start.isoformat(), end.isoformat(), summary)
                        await self.post(f"📊 {title}\n{d:%d.%m.%Y} · {len(rows)} сообщ. · "
                                        f"первая сводка, день {n}/{total}\n\n{summary}")
                        await self._after_post(chat, max(r["msg_id"] for r in rows))
                        self.event(f"«{title}»: {d:%d.%m} отправлено ({len(rows)} сообщ.)")
                    d += timedelta(days=1)
                    db.kv_set(resume_key, d.isoformat())
                db.execute("UPDATE chats SET backfilled=1 WHERE id=?", (chat_id,))
                db.execute("DELETE FROM kv WHERE key=?", (resume_key,))
                self.event(f"«{title}»: первая сводка готова")
            except asyncio.CancelledError:
                self.event(f"«{title}»: первая сводка остановлена на {d:%d.%m}, продолжится с этого дня")
            except Exception as e:  # noqa: BLE001
                self.event(f"«{title}»: ошибка первой сводки на {d:%d.%m}: {e}")
                log.exception("backfill failed")
            finally:
                self.status = "ожидание"

    async def run_pending_backfills(self) -> None:
        self.cancel_requested = False
        for chat in db.selected_chats():
            if not chat["backfilled"] and not self.cancel_requested:
                await self.run_backfill(chat["id"])
