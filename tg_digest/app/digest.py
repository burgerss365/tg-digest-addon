"""Дайджесты: ежедневный за вчера и первая сводка (за выбранный период, по дню от старого к новому).

Один день одного источника (чата или темы):
  сообщения → фильтр шума → ветки → скоринг → отбор → извлечение фактов моделью (JSON по веткам)
  → отбор «по делу» и склейка дублей одним сравнительным запросом → сборка по шаблону → публикация → прочитано.
"""
import asyncio
import logging
import time as clock
from collections import deque
from datetime import date, datetime, time, timedelta, timezone

import httpx

from . import db, pipeline as pl
from .llm import LLM
from .settings import Settings
from .tg import Telegram

log = logging.getLogger("tg_digest.digest")

TG_LIMIT = 4000

SYSTEM_MAP = """Ты извлекаешь факты из одной ветки обсуждения в Telegram-группе. Отвечай на русском, строго JSON по схеме.
Правила:
- только то, что есть в сообщениях; ничего не добавляй от себя;
- имена, числа, даты, цены, модели и названия переноси дословно;
- topic — понятное без контекста название: О ЧЁМ речь и ПРО КАКОЙ предмет (марка, модель, место, услуга),
  например «Ремонт ячеек батареи BYD в Минске», а не «Ремонт» или «Модель 240»;
- gist — 2–3 предложения: что за ситуация или вопрос, что ответили или посоветовали участники, к чему пришли.
  Пиши так, чтобы человек, не читавший чат, понял суть;
- facts — до 4 конкретных фактов с числами, ценами, моделями, местами; decisions — решения и договорённости;
  deadlines — сроки и даты событий;
- links — только URL, которые есть в сообщениях;
- importance 1–5: 5 — новость, изменение, решение или срок, важные многим; 3 — полезное обсуждение
  с конкретикой (цены, характеристики, опыт, адреса, настройки); 1 — приветствия, эмоции, болтовня;
- шутки, мемы, ирония, приколы, оффтоп, «оцените фото» — это category «флуд» и importance 1,
  даже если у них много реакций;
- в gist и facts НЕ пересказывай шутки, иронию, метафоры, подколки и эмоции — только суть по делу;
- если в ветке перемешаны несколько не связанных вопросов, описывай один главный, остальное не упоминай;
- не делай выводов, которых нет в сообщениях; если на вопрос не ответили — так и напиши: «ответа не было»;
- непонятные сокращения и названия не расшифровывай наугад — пиши как в сообщениях;
- не больше 3 фактов, коротко; номера сообщений в текст не вставляй;
- source_msg_ids — номера (#…) 1–3 ключевых сообщений.
Пометка [ТЕБЕ] — сообщение адресовано пользователю, [ЗАКРЕП] — закреплённое сообщение."""

SYSTEM_SELECT = """Ниже список тем за день из Telegram-группы «{title}». Выбери номера тем ПО ДЕЛУ: новости, опыт
эксплуатации, цены, покупка и продажа, технические вопросы и ответы, сервис, сроки, решения, полезные советы.
НЕ выбирай шутки, мемы, приколы, иронию, оффтоп, приветствия, «оцените фото», просьбы скинуть фото или видео,
перепалки. НЕ выбирай темы, из описания которых непонятно, о чём речь и что из этого следует.
Также найди ДУБЛИ — разные номера про одно и то же (один предмет и одно обсуждение) — и верни их группами в same,
например [[2,4]]. Если дублей нет — same: [].
Верни строго JSON по схеме: keep — номера выбранных тем, same — группы дублей."""

SYSTEM_PRE = """Ниже ветки обсуждений за день из Telegram-группы «{title}» — у каждой номер и короткий отрывок.
Назови номера веток, которые ТОЧНО не по делу: целиком шутка, мем, прикол, перепалка, приветствия,
«оцените фото», просьба скинуть фото или видео, оффтоп без отношения к теме группы.
Если в ветке есть хоть что-то полезное — вопрос, опыт, цена, модель, сервис, правила, новость, совет —
её НЕ называй, даже если там есть шутки. Сомневаешься — не называй.
Найди ДУБЛИ — разные номера про один и тот же предмет и одно обсуждение — и верни группами в same, например [[2,4]].
Верни строго JSON по схеме: drop — номера веток точно не по делу (или []), same — группы дублей (или [])."""

SYSTEM_TLDR ="""Ниже темы дня из Telegram-группы. Составь 3–5 самых важных пунктов дня для читателя, по-русски, коротко,
каждый пункт — одно предложение с конкретикой (числа, даты, названия дословно). Только по делу: шутки и болтовню пропускай.
Ничего не выдумывай. Строго JSON по схеме."""


class Digest:
    def __init__(self, settings: Settings, tg: Telegram, llm: LLM):
        self.s, self.tg, self.llm = settings, tg, llm
        self.lock = asyncio.Lock()
        self.status = "ожидание"
        self.cancel_requested = False
        self.events: deque[str] = deque(maxlen=80)
        self.bot_username: str | None = None  # для ссылок «подробнее по теме» (задаёт бот при старте)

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

    # ---------- один день одного источника ----------

    async def build(self, src, day: date) -> tuple[str | None, int, dict]:
        """→ (текст дайджеста или None, если сообщений нет; max id сообщений дня; статистика)."""
        start, end = self.local_midnight(day), self.local_midnight(day + timedelta(days=1))
        rows = db.messages_between(src["chat_id"], start.isoformat(), end.isoformat(), src["topic_id"])
        if not rows:
            return None, 0, {}
        t0 = clock.monotonic()
        max_id = max(r["msg_id"] for r in rows)
        msgs = pl.clean(pl.to_msgs(rows, self.s.tz))
        ths = pl.threads(msgs, self.s.thread_gap_min)
        pl.score(ths, self.s.watch_words)
        detailed, also = pl.select(ths, self.s.max_topics)
        n_selected = len(detailed)

        # предотбор: мелочь отсекаем сразу, остальное — один быстрый проход по коротким отрывкам,
        # чтобы подробно (и медленно) разбирать только ветки по делу
        detailed = [t for t in detailed if not pl.is_small(t, self.s.min_topic_msgs)]
        n_small = n_selected - len(detailed)
        n_pre_dups = 0
        if len(detailed) > 3:
            self._check_cancel()
            self.status = f"«{src['title']}» {day:%d.%m}: предотбор {len(detailed)} веток"
            listing = "\n\n".join(f"{n}. ({t.size} сообщ., {t.participants} участн.)\n{pl.preview(t)}"
                                  for n, t in enumerate(detailed, 1))
            try:
                res = await self.llm.chat_json(SYSTEM_PRE.replace("{title}", src["title"]), listing,
                                               pl.DROP_SCHEMA, 200)
            except Exception as e:  # предотбор — только ускорение; при сбое разбираем всё
                log.warning("предотбор не удался: %s", e)
                res = {}
            drop = {n for n in (res.get("drop") or []) if isinstance(n, int) and 1 <= n <= len(detailed)}
            if len(drop) > len(detailed) * 0.6:  # выкинуть почти всё — подозрительно, разбираем всё
                log.warning("предотбор хотел выкинуть %s из %s — игнорирую", len(drop), len(detailed))
                drop = set()
            gone = set()
            for group in res.get("same") or []:
                idx = [n for n in group if isinstance(n, int) and 1 <= n <= len(detailed) and n not in gone]
                if len(idx) < 2:
                    continue
                base = detailed[idx[0] - 1]
                for n in idx[1:]:
                    pl.join_threads(base, detailed[n - 1])
                    if n not in drop:
                        drop.discard(idx[0])  # склеенная ветка живёт, если хоть одна часть по делу
                    gone.add(n)
            n_pre_dups = len(gone)
            n_dropped = len(drop - gone)
            detailed = [t for n, t in enumerate(detailed, 1)
                        if n not in gone and (n not in drop or t.mandatory)]
            log.info("предотбор: оставлено %s из %s, выкинуто %s, склеено %s, мелких %s",
                     len(detailed), n_selected - n_small, n_dropped, n_pre_dups, n_small)

        mapped, parts_total = [], 0
        for i, t in enumerate(detailed, 1):
            self._check_cancel()
            self.status = f"«{src['title']}» {day:%d.%m}: ветка {i}/{len(detailed)} ({t.size} сообщ.)"
            parts = []
            for chunk in pl.chunks(pl.thread_lines(t), self.s.chunk_tokens):
                parts.append(await self.llm.chat_json(
                    SYSTEM_MAP, f"Группа «{src['title']}», {day:%d.%m.%Y}.\nВетка:\n{chunk}", pl.MAP_SCHEMA, 900))
                parts_total += 1
            mapped.append((t, pl.merge_parts([p for p in parts if p], t)))
        mapped = pl.merge_same_topics(mapped)

        # одна сравнительная проверка «по делу или шутка» по всему списку тем дня
        cands = [(t, j) for t, j in mapped if not j.get("empty")]
        keep: set[int] = set()
        if cands:
            self._check_cancel()
            self.status = f"«{src['title']}» {day:%d.%m}: отбор тем по делу"
            listing = "\n".join(f"{n}. {j['topic']} — {j['gist']}" for n, (_, j) in enumerate(cands, 1))
            res = await self.llm.chat_json(SYSTEM_SELECT.replace("{title}", src["title"]), listing,
                                           pl.SELECT_SCHEMA, 200)
            for n in res.get("keep", []):
                if isinstance(n, int) and 1 <= n <= len(cands):
                    keep.add(id(cands[n - 1][0]))
            # склейка дублей: всё вливаем в первую тему группы
            gone = set()
            for group in res.get("same", []) or []:
                idx = [n for n in group if isinstance(n, int) and 1 <= n <= len(cands) and n not in gone]
                if len(idx) < 2:
                    continue
                base_t, base_j = cands[idx[0] - 1]
                for n in idx[1:]:
                    t, j = cands[n - 1]
                    pl.absorb(base_t, base_j, t, j)
                    if id(t) in keep:
                        keep.add(id(base_t))
                    keep.discard(id(t))
                    gone.add(n)
            if gone:
                gone_ids = {id(cands[n - 1][0]) for n in gone}
                mapped = [(t, j) for t, j in mapped if id(t) not in gone_ids]
            # мелочь (пара реплик, один-два человека) — не тема дня, если там нет ссылки
            small = {id(t) for t, j in mapped if not t.mandatory and not j.get("links")
                     and (t.size < self.s.min_topic_msgs or t.participants < 2)}
            dropped = len(keep & small)
            keep -= small
            log.info("отбор по делу: %s из %s, склеено дублей: %s, отброшено мелких: %s",
                     len(keep), len(cands), len(gone), dropped)

        tldr: list[str] = []  # раздел «Главное» убран по просьбе пользователя

        # темы по делу сохраняем: по ссылке из заголовка бот пришлёт подробности и ответит на вопросы
        deep = {}
        for t, j in mapped:
            if pl.useful(t, j, keep):
                tid = db.save_topic(src["key"], src["chat_id"], day.isoformat(), j["topic"], j["gist"],
                                    sorted(t.ids))
                if self.bot_username:
                    deep[id(t)] = f"https://t.me/{self.bot_username}?start=t{tid}"

        text = pl.render(src, datetime.combine(day, time(0)), len(rows), ths, mapped, tldr, deep, keep)
        stats = dict(raw=len(rows), clean=len(msgs), threads=len(ths), pre=n_selected, llm=len(detailed), parts=parts_total,
                     kept=len(keep),
                     minutes=round((clock.monotonic() - t0) / 60, 1))
        return text, max_id, stats

    # ---------- публикация ----------

    async def post(self, text: str) -> None:
        """HTML-сообщение в канал; длинное делится по разделам (пустым строкам), а не обрезается."""
        if not self.s.bot_ready:
            raise RuntimeError("не заданы bot_token / channel_id в конфигурации")
        parts, cur = [], ""
        for block in text.split("\n\n"):
            block = block.strip("\n")
            if len(block) > TG_LIMIT:  # огромный раздел — делим по строкам
                for line in block.split("\n"):
                    if len(cur) + len(line) + 1 > TG_LIMIT:
                        parts.append(cur)
                        cur = ""
                    cur += line + "\n"
                continue
            if cur and len(cur) + len(block) + 2 > TG_LIMIT:
                parts.append(cur)
                cur = ""
            cur += block + "\n\n"
        if cur.strip():
            parts.append(cur)
        async with httpx.AsyncClient(timeout=30) as client:
            for part in parts:
                body = {"chat_id": self.s.channel_id, "text": part.strip(), "parse_mode": "HTML",
                        "link_preview_options": {"is_disabled": True}}
                for attempt in range(6):  # Wi-Fi/сеть иногда рвётся — повторяем только эту часть
                    try:
                        r = await client.post(
                            f"https://api.telegram.org/bot{self.s.bot_token}/sendMessage", json=body)
                    except httpx.TransportError as e:
                        if attempt == 5:
                            raise RuntimeError(f"нет связи с Telegram: {type(e).__name__}") from None
                        log.warning("Telegram недоступен (%s), повтор через %s с", type(e).__name__, 10 * (attempt + 1))
                        await asyncio.sleep(10 * (attempt + 1))
                        continue
                    if r.status_code == 429 or r.status_code >= 500:
                        wait = 10 * (attempt + 1)
                        try:
                            wait = max(wait, int(r.json().get("parameters", {}).get("retry_after", 0)) + 1)
                        except Exception:
                            pass
                        if attempt < 5:
                            await asyncio.sleep(wait)
                            continue
                    break
                if r.status_code != 200:
                    raise RuntimeError(f"бот не смог отправить сообщение: {r.text[:200]}")
                await asyncio.sleep(1)

    async def _publish(self, src, day: date, label: str = "") -> bool:
        """Дайджест за день: собрать, отправить, пометить прочитанным. → были ли сообщения."""
        text, max_id, st = await self.build(src, day)
        if text is None:
            return False
        if label:
            text = text.replace("\n", f" · {label}\n", 1)
        db.save_summary(src["key"], "daily", day.isoformat(), day.isoformat(), text)
        await self.post(text)
        if src["mark_read"] and max_id:
            await self.tg.mark_read(src["chat_id"], max_id, src["topic_id"])
        self.event(f"«{src['title']}» {day:%d.%m}: отправлено · сообщ. {st['raw']} → после фильтра {st['clean']} "
                   f"→ веток {st['threads']} → подробно {st['llm']} из {st.get('pre', st['llm'])} ({st['parts']} запр.) → по делу {st['kept']} · {st['minutes']} мин")
        return True

    async def _fetch_chats(self, sources, start: datetime, end: datetime) -> None:
        for chat_id in dict.fromkeys(s["chat_id"] for s in sources):
            self._check_cancel()
            self.status = f"скачиваю чат {chat_id}"
            await self.tg.fetch(chat_id, start, end)

    # ---------- задачи ----------

    async def run_daily(self, day: date | None = None) -> None:
        """Дайджест за прошедший день (по умолчанию вчера) по всем выбранным источникам с готовой первой сводкой."""
        async with self.lock:
            self.cancel_requested = False
            today = datetime.now(self.s.tz).date()
            day = day or (today - timedelta(days=1))
            sources = [s for s in db.selected_sources() if s["backfilled"]]
            self.event(f"Ежедневный дайджест за {day:%d.%m.%Y}: источников {len(sources)}")
            quiet = []
            try:
                await self._fetch_chats(sources, self.local_midnight(day), self.local_midnight(day + timedelta(days=1)))
                for src in sources:
                    self._check_cancel()
                    if not await self._publish(src, day):
                        quiet.append(src["title"])
                if quiet:
                    await self.post(f"💤 Без активности {day:%d.%m.%Y}: " + ", ".join(pl.e(q) for q in quiet))
                db.kv_set("last_daily", day.isoformat())
                cutoff = datetime.now(timezone.utc) - timedelta(days=self.s.retention_days)
                db.purge_old_messages(cutoff.isoformat())
                self.event("Ежедневный дайджест готов")
            except asyncio.CancelledError:
                self.event("Ежедневный дайджест остановлен")
            except Exception as ex:  # noqa: BLE001
                self.event(f"Ошибка ежедневного дайджеста: {ex}")
                log.exception("daily failed")
            finally:
                self.status = "ожидание"

    async def run_backfill(self, key: str) -> None:
        """Первая сводка по источнику: по одному дню, от старого к вчерашнему, каждый день сразу в канал.
        После остановки или перезапуска продолжает со следующего необработанного дня."""
        async with self.lock:
            self.cancel_requested = False
            src = db.get_source(key)
            if not src or src["backfilled"] or not src["selected"]:
                return  # уже сделано другим запуском или снят с выбора
            days = src["backfill_days"] or self.s.default_backfill_days
            today = datetime.now(self.s.tz).date()
            first_day = today - timedelta(days=days)
            resume_key = f"backfill_next_{key}"
            resume = db.kv_get(resume_key)
            d = max(first_day, date.fromisoformat(resume)) if resume else first_day
            title = src["title"]
            self.event(f"«{title}»: первая сводка по дням за {days} дн., начиная с {d:%d.%m.%Y}")
            try:
                if d < today:
                    self.status = f"скачиваю «{title}» за {(today - d).days} дн."
                    await self.tg.fetch(src["chat_id"], self.local_midnight(d), self.local_midnight(today))
                while d < today:
                    self._check_cancel()
                    n = (d - first_day).days + 1
                    await self._publish(src, d, f"первая сводка, день {n}/{days}")
                    d += timedelta(days=1)
                    db.kv_set(resume_key, d.isoformat())
                db.execute("UPDATE sources SET backfilled=1 WHERE key=?", (key,))
                db.kv_del(resume_key)
                self.event(f"«{title}»: первая сводка готова")
            except asyncio.CancelledError:
                self.event(f"«{title}»: первая сводка остановлена на {d:%d.%m}, продолжится с этого дня")
            except Exception as ex:  # noqa: BLE001
                self.event(f"«{title}»: ошибка первой сводки на {d:%d.%m}: {ex}")
                log.exception("backfill failed")
            finally:
                self.status = "ожидание"

    async def run_day(self, key: str, day: date) -> None:
        """Дайджест одного источника за выбранный день (пересчёт): скачать день и опубликовать."""
        async with self.lock:
            self.cancel_requested = False
            src = db.get_source(key)
            try:
                self.status = f"скачиваю «{src['title']}» за {day:%d.%m}"
                await self.tg.fetch(src["chat_id"], self.local_midnight(day), self.local_midnight(day + timedelta(days=1)))
                if not await self._publish(src, day, "пересчёт"):
                    self.event(f"«{src['title']}» {day:%d.%m}: сообщений нет")
            except asyncio.CancelledError:
                self.event(f"«{src['title']}» {day:%d.%m}: остановлено")
            except Exception as ex:  # noqa: BLE001
                self.event(f"«{src['title']}» {day:%d.%m}: ошибка: {ex}")
                log.exception("run_day failed")
            finally:
                self.status = "ожидание"

    async def run_pending_backfills(self) -> None:
        self.cancel_requested = False
        for src in db.selected_sources():
            if self.cancel_requested:
                break
            if not src["backfilled"]:
                await self.run_backfill(src["key"])

    def reset_backfill(self, key: str) -> None:
        """Пересчитать первую сводку источника заново, с самого первого дня."""
        db.execute("UPDATE sources SET backfilled=0 WHERE key=?", (key,))
        db.kv_del(f"backfill_next_{key}")
