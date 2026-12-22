"""Бот в личке владельца: подробности по теме из дайджеста и вопросы.

- Заголовок темы в дайджесте — ссылка t.me/<бот>?start=t<id>. По ней бот присылает подробное саммари темы
  и запоминает её как текущую.
- Дальше любое сообщение — вопрос по текущей теме (ответ по сообщениям этой ветки).
- /search <вопрос> или вопрос без выбранной темы — поиск по переписке выбранных чатов за 30 дней.
- /topics — последние темы со ссылками, /reset — забыть текущую тему.
Отвечает только владельцу аккаунта Telegram, вошедшего в аддон; остальным — вежливый отказ.
"""
import asyncio
import html
import logging
import re
from datetime import datetime, timedelta, timezone

import httpx

from . import db, pipeline as pl
from .llm import LLM
from .settings import Settings

log = logging.getLogger("tg_digest.bot")

SYSTEM_DETAIL = """Ты делаешь подробное саммари одной темы из Telegram-группы по сообщениям ниже. По-русски, только факты
из сообщений, ничего не выдумывай, имена, числа, модели и цены дословно. Без шуток и болтовни.
Структура (пустые разделы пропускай):
Суть — 2–3 предложения.
Подробности — 3–8 пунктов: кто что сказал по делу, опыт, цифры, настройки.
Итог / решение — если есть.
Открытые вопросы — если есть.
Номера сообщений (#…) в ответ не вставляй."""

SYSTEM_QA = """Ты отвечаешь на вопрос пользователя по переписке из Telegram-группы. Отвечай по-русски, коротко и по делу,
только на основании сообщений ниже. Если ответа в сообщениях нет — так и скажи. Имена, числа, модели и цены — дословно.
Номера сообщений (#…) в ответ не вставляй."""

STOP_WORDS = {"что", "как", "где", "когда", "почему", "какой", "какая", "какие", "который", "это", "или", "для",
              "про", "есть", "был", "была", "были", "будет", "можно", "нужно", "ли", "the", "and", "чем", "кто"}


class Bot:
    def __init__(self, settings: Settings, tg, llm: LLM, digest):
        self.s, self.tg, self.llm, self.digest = settings, tg, llm, digest
        self.api = f"https://api.telegram.org/bot{settings.bot_token}"
        self.username: str | None = None
        self.current: dict[int, int] = {}            # chat_id в личке → id текущей темы
        self.history: dict[int, list[tuple[str, str]]] = {}
        self.status = "выключен"

    # ---------- Bot API ----------

    async def call(self, client: httpx.AsyncClient, method: str, **params):
        r = await client.post(f"{self.api}/{method}", json=params, timeout=70)
        data = r.json()
        if not data.get("ok"):
            raise RuntimeError(f"{method}: {data.get('error_code')} {data.get('description')}")
        return data["result"]

    async def send(self, client, chat_id: int, text: str) -> None:
        for part in split(text):
            await self.call(client, "sendMessage", chat_id=chat_id, text=part, parse_mode="HTML",
                            link_preview_options={"is_disabled": True})

    # ---------- цикл ----------

    async def run(self) -> None:
        if not self.s.bot_token:
            return
        async with httpx.AsyncClient() as client:
            try:
                me = await self.call(client, "getMe")
                self.username = me.get("username")
                self.digest.bot_username = self.username
            except Exception as ex:  # noqa: BLE001
                self.status = f"ошибка: {ex}"
                self.digest.event(f"Бот: не удалось подключиться: {ex}")
                return
            offset = int(db.kv_get("bot_offset", "0") or 0)
            self.status = f"работает (@{self.username})"
            self.digest.event(f"Бот @{self.username}: жду вопросов в личке")
            while True:
                try:
                    updates = await self.call(client, "getUpdates", offset=offset, timeout=50,
                                              allowed_updates=["message"])
                except Exception as ex:  # noqa: BLE001
                    msg = str(ex)
                    if "409" in msg:
                        self.status = "конфликт: у бота включён webhook или его опрашивает другая программа"
                        self.digest.event("Бот: Telegram отвечает 409 — этим ботом уже пользуется другая программа "
                                          "(webhook или polling). Вопросы в личке не работают; см. DOCS.")
                        await asyncio.sleep(600)
                    else:
                        log.warning("getUpdates: %s", ex)
                        await asyncio.sleep(15)
                    continue
                for u in updates:
                    offset = u["update_id"] + 1
                    db.kv_set("bot_offset", str(offset))
                    m = u.get("message")
                    if m and m.get("text"):
                        asyncio.create_task(self.handle(client, m))

    # ---------- обработка ----------

    async def handle(self, client, m: dict) -> None:
        chat_id, user_id, text = m["chat"]["id"], m["from"]["id"], m["text"].strip()
        if m["chat"]["type"] != "private":
            return
        if not self.tg.me_id or user_id != self.tg.me_id:
            await self.send(client, chat_id, "Это личный бот, он отвечает только владельцу.")
            return
        try:
            if text.startswith("/start"):
                arg = text.split(maxsplit=1)[1] if " " in text else ""
                if arg.startswith("t") and arg[1:].isdigit():
                    await self.topic_detail(client, chat_id, int(arg[1:]))
                else:
                    await self.send(client, chat_id, HELP)
            elif text.startswith("/topics"):
                await self.list_topics(client, chat_id)
            elif text.startswith("/reset"):
                self.current.pop(chat_id, None)
                self.history.pop(chat_id, None)
                await self.send(client, chat_id, "Тема сброшена. Вопросы теперь — поиск по всей переписке.")
            elif text.startswith("/search"):
                q = text.split(maxsplit=1)[1] if " " in text else ""
                await self.search(client, chat_id, q)
            elif chat_id in self.current:
                await self.ask_topic(client, chat_id, text)
            else:
                await self.search(client, chat_id, text)
        except Exception as ex:  # noqa: BLE001
            log.exception("bot handle")
            await self.send(client, chat_id, f"Не получилось: {html.escape(str(ex))[:300]}")

    async def typing(self, client, chat_id: int, note: str) -> None:
        await self.send(client, chat_id, note)
        await self.call(client, "sendChatAction", chat_id=chat_id, action="typing")

    def topic_lines(self, topic) -> tuple[list[str], object]:
        import json
        src = db.get_source(topic["source_key"])
        rows = db.messages_by_ids(topic["chat_id"], json.loads(topic["msg_ids"]))
        msgs = pl.to_msgs(rows, self.s.tz)
        lines = pl.thread_lines(pl.Thread(msgs)) if msgs else []
        return lines, src

    async def topic_detail(self, client, chat_id: int, topic_id: int) -> None:
        topic = db.get_topic(topic_id)
        if not topic:
            await self.send(client, chat_id, "Тема не найдена (возможно, старые сообщения уже удалены).")
            return
        self.current[chat_id] = topic_id
        self.history[chat_id] = []
        lines, src = self.topic_lines(topic)
        if not lines:
            await self.send(client, chat_id, "Сообщения этой темы уже удалены из базы.")
            return
        await self.typing(client, chat_id, f"⏳ <b>{pl.e(topic['title'])}</b> — готовлю подробности, "
                                           f"на NUC это 1–3 минуты…")
        context = await self.fit(lines, f"Группа «{src['title'] if src else ''}», {topic['day']}, тема «{topic['title']}».")
        answer = pl.tidy_text(await self.llm.chat(SYSTEM_DETAIL, context, 900))
        link = pl.msg_link(src, json_first(topic["msg_ids"])) if src else None
        await self.send(client, chat_id, f"🔍 <b>{pl.e(topic['title'])}</b> · {topic['day'][8:10]}.{topic['day'][5:7]}"
                                         f"{pl.a(link, 'к обсуждению →')}\n\n{pl.e(answer)}\n\n"
                                         f"<i>Задай вопрос по этой теме сообщением. /reset — выйти из темы.</i>")

    async def ask_topic(self, client, chat_id: int, question: str) -> None:
        topic = db.get_topic(self.current[chat_id])
        lines, src = self.topic_lines(topic)
        await self.typing(client, chat_id, "⏳ Думаю…")
        hist = "\n".join(f"Вопрос: {q}\nОтвет: {a}" for q, a in self.history.get(chat_id, [])[-3:])
        context = await self.fit(lines, f"Тема «{topic['title']}».")
        user = f"{context}\n\n{('Предыдущие вопросы:' + chr(10) + hist + chr(10) + chr(10)) if hist else ''}Вопрос: {question}"
        answer = pl.tidy_text(await self.llm.chat(SYSTEM_QA, user, 600))
        self.history.setdefault(chat_id, []).append((question, answer))
        await self.send(client, chat_id, pl.e(answer))

    async def search(self, client, chat_id: int, question: str) -> None:
        if not question:
            await self.send(client, chat_id, "Напиши вопрос, например: <i>/search зимний запас хода Atto 3</i>")
            return
        words = [w for w in re.findall(r"[A-Za-zА-Яа-яЁё0-9]{3,}", question.lower()) if w not in STOP_WORDS]
        words = [w[:-2] if len(w) > 6 else w for w in words][:8]  # грубая «основа» слова: окончания не мешают
        sources = db.selected_sources()
        since = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
        rows = db.search_messages(list({s["chat_id"] for s in sources}), words, since)
        if not rows:
            await self.send(client, chat_id, "В переписке за 30 дней ничего похожего не нашёл.")
            return
        await self.typing(client, chat_id, f"⏳ Нашёл {len(rows)} сообщений, собираю ответ…")
        by_chat = {s["chat_id"]: s for s in sources if not s["topic_id"]}
        rows = sorted(rows, key=lambda r: r["date_utc"])
        lines = [f"[{datetime.fromisoformat(r['date_utc']).astimezone(self.s.tz):%d.%m %H:%M}] "
                 f"{r['sender_name']}: {r['text'][:500]}" for r in rows]
        context = await self.fit(lines, "Найденные сообщения:")
        answer = pl.tidy_text(await self.llm.chat(SYSTEM_QA, f"{context}\n\nВопрос: {question}", 600))
        top = sorted(rows, key=lambda r: -r["hits"])[:3]
        refs = [pl.msg_link(by_chat.get(r["chat_id"]), r["msg_id"]) for r in top if by_chat.get(r["chat_id"])]
        tail = "\n\nИсточники: " + " ".join(pl.a(u, f"[{i}]") for i, u in enumerate(refs, 1) if u) if refs else ""
        await self.send(client, chat_id, pl.e(answer) + tail)

    async def list_topics(self, client, chat_id: int) -> None:
        topics = db.recent_topics(15)
        if not topics:
            await self.send(client, chat_id, "Тем пока нет — они появятся после первого дайджеста.")
            return
        out = ["🗂 <b>Последние темы</b>"]
        for t in topics:
            url = f"https://t.me/{self.username}?start=t{t['id']}"
            out.append(f"• {t['day'][8:10]}.{t['day'][5:7]} " + pl.a(url, pl.e(t["title"])).strip())
        await self.send(client, chat_id, "\n".join(out))

    async def fit(self, lines: list[str], header: str) -> str:
        """Укладывает сообщения в контекст модели: если не влезают — сначала сжимает частями."""
        chunks = pl.chunks(lines, max(self.s.chunk_tokens * 2, 4000))
        if len(chunks) == 1:
            return f"{header}\nСообщения:\n{chunks[0]}"
        notes = []
        for c in chunks[:6]:
            notes.append(await self.llm.chat("Сожми фрагмент переписки в заметки по делу, с цифрами и именами. По-русски.",
                                             c, 500))
        return f"{header}\nЗаметки по частям переписки:\n" + "\n\n".join(notes)


HELP = ("Я присылаю подробности по темам из дайджеста и отвечаю на вопросы.\n\n"
        "• Нажми на заголовок темы в дайджесте — пришлю подробное саммари, дальше спрашивай по теме.\n"
        "• Без выбранной темы любой вопрос — поиск по переписке выбранных чатов за 30 дней.\n"
        "• /topics — последние темы, /reset — выйти из темы, /search &lt;вопрос&gt; — поиск.")


def json_first(raw: str) -> int:
    import json
    ids = json.loads(raw)
    return ids[0] if ids else 0


def split(text: str, limit: int = 4000) -> list[str]:
    if len(text) <= limit:
        return [text]
    parts, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > limit:
            parts.append(cur)
            cur = ""
        cur += line + "\n"
    if cur.strip():
        parts.append(cur)
    return parts
