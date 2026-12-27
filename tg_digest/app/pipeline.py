"""Обработка дня без модели: фильтр шума → ветки → скоринг → отбор; сборка текста дайджеста."""
import html
import json
import math
import difflib
import re
from dataclasses import dataclass, field
from datetime import datetime

MAX_MSG_CHARS = 1000

ACK_RE = re.compile(
    r"^(\+\d*|\++|ок(ей)?|ok(ay)?|да|нет|не|ага|угу|ясно|понял[а]?|понятно|хорошо|ладно|спасибо|спс|пасиб[о]?|"
    r"благодарю|thx|thanks|ty|норм|класс|супер|круто|согласен|согласна|точно|\?+|!+)[\s!.)(,]*$",
    re.I,
)
WORD_RE = re.compile(r"[A-Za-zА-Яа-яЁё0-9]")
URL_RE = re.compile(r"https?://[^\s<>()\"']+")
DATE_RE = re.compile(
    r"\b(\d{1,2}[./]\d{1,2}([./]\d{2,4})?|\d{1,2}\s+(янв|фев|мар|апр|ма[йя]|июн|июл|авг|сен|окт|ноя|дек)\w*|"
    r"сегодня|завтра|послезавтра|понедельник|вторник|сред[ау]|четверг|пятниц[ау]|суббот[ау]|воскресенье)\b",
    re.I,
)
AMOUNT_RE = re.compile(r"\d[\d\s.,]*\s?(руб|р\.|byn|бел|€|eur|евро|\$|usd|долл|тыс|k\b|к\b|млн|%)", re.I)
SKIP_MEDIA = {"стикер", "gif"}


@dataclass
class Msg:
    id: int
    dt: datetime
    author: str
    author_id: int | None
    is_me: bool
    to_me: bool            # упоминание или ответ на моё сообщение
    reply_to: int | None
    text: str
    media: str | None
    reactions: int
    replies: int
    pinned: bool
    topic: int | None
    dup: int = 1           # сколько одинаковых сообщений склеено
    preview: dict | None = None  # предпросмотр ссылки из Telegram: url, title, description, site, domain


@dataclass
class Thread:
    msgs: list[Msg]
    score: float = 0.0
    mandatory: bool = False
    reasons: list[str] = field(default_factory=list)

    @property
    def ids(self) -> set[int]:
        return {m.id for m in self.msgs}

    @property
    def root(self) -> Msg:
        return self.msgs[0]

    @property
    def participants(self) -> int:
        return len({m.author_id or m.author for m in self.msgs})

    @property
    def size(self) -> int:
        return sum(m.dup for m in self.msgs)

    def snippet(self, limit: int = 80) -> str:
        for m in self.msgs:
            if len(m.text) >= 15:
                return short(m.text, limit)
        return short(self.msgs[0].text or f"[{self.msgs[0].media}]", limit)


def plural(n: int, one: str, few: str, many: str) -> str:
    if n % 10 == 1 and n % 100 != 11:
        return f"{n} {one}"
    if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14:
        return f"{n} {few}"
    return f"{n} {many}"


def short(text: str, limit: int) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


# ---------- 1. фильтр шума ----------

def _preview(raw) -> dict | None:
    try:
        return json.loads(raw) if raw else None
    except (TypeError, ValueError):
        return None


def to_msgs(rows, tz) -> list[Msg]:
    out = []
    for r in rows:
        keys = r.keys()
        out.append(Msg(
            id=r["msg_id"], dt=datetime.fromisoformat(r["date_utc"]).astimezone(tz),
            author="Я" if r["is_me"] else (r["sender_name"] or "без имени"), author_id=r["sender_id"],
            is_me=bool(r["is_me"]),
            to_me=bool(not r["is_me"] and (r["mentioned"] or r["reply_to_me"])),
            reply_to=r["reply_to"], text=(r["text"] or "")[:MAX_MSG_CHARS],
            media=r["media"] if "media" in keys else None,
            reactions=r["reactions"] if "reactions" in keys else 0,
            replies=r["replies"] if "replies" in keys else 0,
            pinned=bool(r["pinned"]) if "pinned" in keys else False,
            topic=r["topic_id"] if "topic_id" in keys else None,
            preview=_preview(r["preview"]) if "preview" in keys else None,
        ))
    return out


def apply_corrections(msgs: list[Msg]) -> None:
    """Бот группы поправляет названия ответом «*маланка» — исправляем слово в исходном сообщении."""
    by_id = {m.id: m for m in msgs}
    for m in msgs:
        fix = re.fullmatch(r"\*\s*([\w-]{4,30})", (m.text or "").strip())
        parent = by_id.get(m.reply_to)
        if not fix or not parent or not parent.text:
            continue
        good = fix.group(1)
        for w in sorted(set(re.findall(r"[\w-]{4,}", parent.text)), key=len, reverse=True):
            stem = w.lower()[:len(good) - 1]  # окончание («малинкой») сравнению не мешает
            if stem != good.lower()[:-1] and \
                    difflib.SequenceMatcher(None, stem, good.lower()[:-1]).ratio() >= 0.8 and abs(len(w) - len(good)) <= 3:
                tail = w[len(good) - 1:]
                new = good[:-1] + tail
                parent.text = re.sub(rf"\b{re.escape(w)}\b", new.capitalize() if w[0].isupper() else new, parent.text)


def clean(msgs: list[Msg]) -> list[Msg]:
    apply_corrections(msgs)
    by_id = {m.id: m for m in msgs}
    out: list[Msg] = []
    seen: dict[str, Msg] = {}
    for m in msgs:
        if m.media in SKIP_MEDIA and not m.text:
            continue
        if m.author.startswith("🤖"):  # боты чата: пересказы, исправления — не новости
            continue
        if m.to_me or m.pinned:
            out.append(m)
            continue
        if m.text and not WORD_RE.search(m.text) and not m.media:
            continue  # только эмодзи/знаки
        if m.text and ACK_RE.match(m.text) and not m.media:
            parent = by_id.get(m.reply_to)
            if not (parent and "?" in parent.text and m.text.lower().strip(" !.") in ("да", "нет", "не")):
                continue  # «+», «ок», «спасибо»; короткий ответ на вопрос оставляем
        norm = " ".join(m.text.lower().split())
        if len(norm) >= 20 and norm in seen:
            seen[norm].dup += 1
            continue
        if len(norm) >= 20:
            seen[norm] = m
        out.append(m)
    return out


# ---------- 2. ветки ----------

def threads(msgs: list[Msg], gap_min: int, max_segment: int = 25) -> list[Thread]:
    parent: dict[int, int] = {m.id: m.id for m in msgs}

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)

    ids = set(parent)
    last_free: dict[object, Msg] = {}      # последнее сообщение без reply в «потоке» темы
    seg_size: dict[object, int] = {}
    for m in msgs:
        if m.reply_to in ids:
            union(m.id, m.reply_to)
            continue
        lane = m.topic or 0
        prev = last_free.get(lane)
        if prev and (m.dt - prev.dt).total_seconds() <= gap_min * 60 and seg_size.get(lane, 0) < max_segment:
            union(m.id, prev.id)
            seg_size[lane] = seg_size.get(lane, 0) + 1
        else:
            seg_size[lane] = 1
        last_free[lane] = m

    groups: dict[int, list[Msg]] = {}
    for m in msgs:
        groups.setdefault(find(m.id), []).append(m)
    return sorted((Thread(sorted(g, key=lambda x: (x.dt, x.id))) for g in groups.values()),
                  key=lambda t: (t.root.dt, t.root.id))


def join_continuations(ths: list[Thread], join_min: int, max_size: int = 28) -> list[Thread]:
    """Те же люди продолжили разговор без reply: присоединяем к их предыдущей ветке.
    Условия строгие: пауза не больше join_min минут, в продолжении минимум двое, и почти все они уже были в той ветке."""
    if join_min <= 0:
        return ths
    out: list[Thread] = []
    for t in ths:
        who = {m.author_id or m.author for m in t.msgs}
        best = None
        if len(who) >= 2 and not t.root.reply_to:
            for p in reversed(out):
                before = [m.dt for m in p.msgs if m.dt <= t.root.dt]
                gap = (t.root.dt - max(before)).total_seconds()
                old = {m.author_id or m.author for m in p.msgs}
                if gap <= join_min * 60 and len(who & old) >= 2 and len(who & old) / len(who) >= 0.66 \
                        and len(p.msgs) + len(t.msgs) <= max_size:
                    if best is None or gap < best[0]:
                        best = (gap, p)
        if best:
            best[1].msgs = sorted(best[1].msgs + t.msgs, key=lambda x: (x.dt, x.id))
        else:
            out.append(t)
    return out


# ---------- 3. скоринг ----------

def score(ths: list[Thread], watchlist: list[str]) -> None:
    mean_react = (sum(sum(m.reactions for m in t.msgs) for t in ths) / len(ths)) if ths else 0
    words = [w.strip().lower() for w in watchlist if w.strip()]
    for t in ths:
        text = " ".join(m.text for m in t.msgs).lower()
        react = sum(m.reactions for m in t.msgs) + sum(m.replies for m in t.msgs)
        s = 0.0
        if any(m.to_me for m in t.msgs):
            t.mandatory = True
            t.reasons.append("тебя упомянули")
        if any(m.pinned for m in t.msgs):
            t.mandatory = True
            t.reasons.append("закреп")
        hits = sum(1 for w in words if w in text)
        if hits:
            s += 3 * min(hits, 2)
            t.reasons.append("watchlist")
        concrete = bool(DATE_RE.search(text) or AMOUNT_RE.search(text) or URL_RE.search(text) or hits)
        s += (2 if concrete else 0.7) * min(react / (mean_react + 1), 5)
        s += 1.5 * math.log2(1 + t.participants)
        s += math.log2(1 + t.size)
        if DATE_RE.search(text):
            s += 1
        if AMOUNT_RE.search(text):
            s += 1
        if URL_RE.search(text) or any(m.media and m.media.startswith("файл") for m in t.msgs):
            s += 0.5
        t.score = round(s, 2)


def unanswered(t: Thread) -> bool:
    """Вопрос, на который никто не ответил: в ветке пишет один человек и есть «?»."""
    return len({m.author_id or m.author for m in t.msgs}) == 1 and any("?" in m.text for m in t.msgs)


def select(ths: list[Thread], max_topics: int) -> tuple[list[Thread], list[Thread]]:
    """→ (ветки для модели, ветки «Также обсуждали»)."""
    must = [t for t in ths if t.mandatory]
    rest = sorted((t for t in ths if not t.mandatory), key=lambda t: -t.score)
    trivial = [t for t in rest if t.size == 1 and not unanswered(t) and t.score < 3]
    rest = [t for t in rest if t not in trivial]
    room = max(max_topics - len(must), 0)
    detailed = must + rest[:room]
    also = rest[room:room + 20]
    return sorted(detailed, key=lambda t: (t.root.dt, t.root.id)), also


# ---------- 4. текст для модели ----------

def thread_lines(t: Thread) -> list[str]:
    out = []
    for m in t.msgs:
        extra = []
        if m.reply_to in t.ids:
            extra.append(f"↩#{m.reply_to}")
        if m.to_me:
            extra.append("[ТЕБЕ]")
        if m.pinned:
            extra.append("[ЗАКРЕП]")
        if m.dup > 1:
            extra.append(f"[×{m.dup}]")
        if m.reactions:
            extra.append(f"[реакций {m.reactions}]")
        body = m.text.replace("\n", " ")
        if m.media:
            body = f"[{m.media}] {body}".strip()
        if m.preview and m.preview.get("title"):
            body += f" [ссылка: {m.preview['title'][:120]}]"
        out.append(f"#{m.id} {m.dt:%H:%M} {m.author}{' ' + ' '.join(extra) if extra else ''}: {body}")
    return out


def chunks(lines: list[str], max_tokens: int, overlap: int = 5) -> list[str]:
    def tok(s: str) -> int:
        return len(s) // 3 + 1

    if sum(tok(x) for x in lines) <= max_tokens:
        return ["\n".join(lines)]
    out, cur, size = [], [], 0
    for line in lines:
        if cur and size + tok(line) > max_tokens:
            out.append("\n".join(cur))
            cur = cur[-overlap:]
            size = sum(tok(x) for x in cur)
        cur.append(line)
        size += tok(line)
    if cur:
        out.append("\n".join(cur))
    return out


STATUSES = ["решено", "в процессе", "открытый вопрос", "не договорились", "не подтверждено", "информация"]
STATUS_ICON = {"решено": "✅ решено", "в процессе": "⏳ в процессе", "открытый вопрос": "❓ открытый вопрос",
               "не договорились": "⚖️ не договорились", "не подтверждено": "🤔 не подтверждено",
               "информация": "ℹ️ информация"}
CATEGORIES = ["решение", "новость", "проблема", "вопрос", "обсуждение", "флуд"]

MAP_SCHEMA = {
    "type": "object",
    "properties": {
        "topic": {"type": "string"},
        "status": {"type": "string", "enum": STATUSES},
        "gist": {"type": "string"},
        "decisions": {"type": "array", "maxItems": 2, "items": {
            "type": "object",
            "properties": {"text": {"type": "string"},
                           "ids": {"type": "array", "items": {"type": "integer"}, "maxItems": 2}},
            "required": ["text", "ids"]}},
        "tasks": {"type": "array", "items": {"type": "string"}, "maxItems": 2},
        "links": {"type": "array", "maxItems": 3, "items": {
            "type": "object",
            "properties": {"url": {"type": "string"}, "about": {"type": "string"}},
            "required": ["url", "about"]}},
        "importance": {"type": "integer", "minimum": 1, "maximum": 5},
        "category": {"type": "string", "enum": CATEGORIES},
        "source_msg_ids": {"type": "array", "items": {"type": "integer"}, "maxItems": 3},
    },
    "required": ["topic", "status", "gist", "decisions", "tasks", "links",
                 "importance", "category", "source_msg_ids"],
}

JUDGE_SCHEMA = {
    "type": "object",
    "properties": {
        "what": {"type": "string"},
        "kind": {"type": "string", "enum": ["новость", "опыт", "совет", "спор", "вопрос", "игра", "болтовня"]},
        "value": {"type": "integer", "minimum": 0, "maximum": 3},
    },
    "required": ["what", "kind", "value"],
}

BRIEF_SCHEMA = {
    "type": "object",
    "properties": {"text": {"type": "string"}, "topic": {"type": "string"}, "id": {"type": "integer"}},
    "required": ["text", "topic", "id"],
}


BRIEF2_SCHEMA = {
    "type": "object",
    "properties": {"notes": {"type": "array", "minItems": 1, "maxItems": 2, "items": BRIEF_SCHEMA}},
    "required": ["notes"],
}


def brief_topic(b: dict, t: Thread, value: int, kind: str | None) -> dict:
    """Короткая тема из ответа модели. Ссылки берём из сообщений кодом — модель их не пишет."""
    links = []
    for m in t.msgs:
        for u in URL_RE.findall(m.text or ""):
            u = u.rstrip(".,;:!?»")
            if all(u != x["url"] for x in links):
                links.append({"url": u, "about": ""})
    i = b.get("id")
    text = strip_jokes(tidy(b.get("text") or ""))
    return {"topic": tidy(b.get("topic") or "") or t.snippet(50), "status": "информация", "gist": text,
            "decisions": [], "tasks": [], "facts": [], "links": links[:3], "importance": 2 + value,
            "category": "обсуждение", "source_msg_ids": [i if i in t.ids else t.root.id],
            "value": value, "kind": kind, "empty": len(text) < 15}

QUOTE_SCHEMA = {
    "type": "object",
    "properties": {"ids": {"type": "array", "items": {"type": "integer"}, "minItems": 1, "maxItems": 7},
                   "topic": {"type": "string"}},
    "required": ["ids", "topic"],
}


def quote_topic(b: dict, t: Thread, value: int, kind: str | None) -> dict:
    """Тема словами самих людей: модель только выбирает номера сообщений, текст берётся из переписки без изменений."""
    def body(m: Msg, n: int = 600) -> str:
        return short(re.sub(r"\s+", " ", URL_RE.sub("", m.text or "")).strip(), n)

    by_id = {m.id: m for m in t.msgs}
    ids = [i for i in dict.fromkeys(b.get("ids") or []) if i in by_id and len(body(by_id[i])) >= 12][:7]
    if not ids:  # модель ошиблась номером — самое содержательное сообщение ветки
        ids = [max(t.msgs, key=lambda m: min(len(body(m)), 230) + 40 * (m.replies + m.reactions)).id]
    picked = sorted((by_id[i] for i in ids), key=lambda m: (m.dt, m.id))
    quotes = []
    for m in picked:
        if not body(m):
            continue
        parent = by_id.get(m.reply_to)  # на что ответили, если этого сообщения нет среди выбранных
        ctx = f"{parent.author}: {body(parent, 110)}" if parent and parent.id not in ids and body(parent) else ""
        quotes.append((m.author, body(m), ctx))
    j = brief_topic({"topic": b.get("topic"), "id": ids[0], "text": ""}, t, value, kind)
    j["quotes"] = quotes
    j["gist"] = " ".join(f"{who}: «{q}»" for who, q, _ in quotes)
    j["empty"] = not quotes
    return j


VERIFY_SCHEMA = {
    "type": "object",
    "properties": {"topic": {"type": "string"}, "gist": {"type": "string"}},
    "required": ["topic", "gist"],
}

TLDR_SCHEMA = {
    "type": "object",
    "properties": {"bullets": {"type": "array", "items": {"type": "string"}}},
    "required": ["bullets"],
}


ID_RE = re.compile(r"\s*\(?(в |из )?(сообщени[еийя]+|msg|message)?\s*#\d{3,}\)?", re.I)


def tidy(text: str) -> str:
    """Убирает служебные номера (#413248, «в сообщении #123») и лишние пробелы."""
    return " ".join(ID_RE.sub("", str(text)).split()).strip(" .,;") 


def tidy_text(text: str) -> str:
    """Как tidy, но для длинного ответа: строки и абзацы сохраняются."""
    out = [" ".join(ID_RE.sub("", line).split()) for line in str(text).split("\n")]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(out)).strip()


# пустые «факты», которые модель пишет, когда сказать нечего; короткие, но содержательные («цена — 50$») остаются
JUNK_FACT_RE = re.compile(
    r"(не указан|не уточн[её]н|не известн|неизвестн|нет данных|нет информации|информации нет"
    r"|^(вопрос|уточнение|комментари[йи]|обсуждени[ея]|упоминани[ея]|реплика|сообщение|фото|видео)"
    r"( [а-яё]+)?(,? (о|об|от|про|по|с|к|на|где|как|когда|что|зачем|почему) |$)"
    r"|^(обсуждал|обсуждается|обсуждаются|обсуждали|участники обсуждают|в ветке обсуждается|в чате обсуждается)"
    r"|^(обсуждалась|была затронута|затронута) (тема|проблема)|^задан вопрос|^вопрос остаётся открытым$"
    r"|^(упоминается|упоминаются|упомянут[аоы]?|затрагивается)\b"
    r"|^(ветка|тема|обсуждение|разговор) (относится|посвящена|касается|связана)"
    r"|^в (ветке|чате|обсуждении) (упоминается|говорится|идёт речь|речь идёт)|^речь (идёт|шла) о\b"
    r"|^ссылка на\b|^https?://"
    r"|^(автор|пользователь|участник)( сообщени[яй])?( \S+)? (поделил(ся|ась)|прислал|отправил|скинул) "
    r"(фото|видео|ссылк|картинк|скриншот))",
    re.I)


def _stems(text: str) -> set[str]:
    """Основы слов для сравнения; числа считаются всегда — «50$» и «цена 50$» про одно и то же."""
    return {w[:5] for w in re.findall(r"[a-zа-яё0-9]+", text.lower()) if len(w) > 2 or w.isdigit()}


def clean_items(items: list[str], topic: str = "") -> list[str]:
    """Убирает пустые факты, повторы заголовка и дубли. Длина сама по себе не причина удалять."""
    out, seen = [], []
    top = _stems(topic)
    for x in items:
        x = " ".join(str(x).split()).strip(" .;,—-")
        if not x or JUNK_FACT_RE.search(x):
            continue
        st = _stems(x)
        if top and st and st <= top:  # факт целиком из слов заголовка — ничего нового
            continue
        dup = next((i for i, prev in enumerate(seen) if st and _overlap(st, prev) >= 0.75), None)
        if dup is not None:  # почти повтор — оставляем более полную формулировку
            if len(x) > len(out[dup]):
                out[dup], seen[dup] = x, st
            continue
        seen.append(st)
        out.append(x)
    return out


def is_trivial(t: Thread) -> bool:
    """Одна-две реплики одного человека без ссылки, вопроса, чисел и файлов — почти всегда шутка или реплика
    в пустоту. Такую ветку не отдаём модели. «Когда привезут? — В пятницу» остаётся: там вопрос и два человека.
    Число само по себе пользы не доказывает — ветка с числом просто идёт к модели, и та решает."""
    if t.mandatory or len(t.msgs) > 2 or t.participants > 1:
        return False
    for m in t.msgs:
        text = m.text or ""
        if URL_RE.search(text) or m.preview or "?" in text or re.search(r"\d", text):
            return False
        if m.media and (m.media.startswith("файл") or m.media.startswith("опрос")):
            return False
    return True


JOKE_SENT_RE = re.compile(r"\b(шут|пошути|ирони|прикол|подкол|мем[аыу ]|юмор|смеш|ржут|хохм)\w*", re.I)


def strip_jokes(text: str) -> str:
    """Убирает из сути предложения про шутки («участники шутят, что…»): пересказ шуток — не суть по делу."""
    parts = re.split(r"(?<=[.!?])\s+", text.strip())
    kept = [p for p in parts if not JOKE_SENT_RE.search(p)]
    return " ".join(kept) if kept else text


def not_in_gist(items: list[str], gist: str) -> list[str]:
    """Пункт, который почти дословно повторяет суть, — лишний."""
    g = _stems(gist)
    return [x for x in items if not (_stems(x) and len(_stems(x) & g) / len(_stems(x)) >= 0.75)]


def _drop_fact_decisions(res: dict) -> None:
    """Решение — это договорённость, а не факт: «услуга стоит 50$» из decisions уходит в facts.
    «Решено» без единого настоящего решения превращается в «информацию»."""
    keep = []
    for d in res["decisions"]:
        st = _stems(d["text"])
        same_as_fact = any(st and _overlap(st, _stems(f)) >= 0.75 for f in res["facts"])
        if same_as_fact:
            continue
        if not DECISION_RE.search(d["text"]):
            if all(d["text"] != f for f in res["facts"]):
                res["facts"].append(d["text"])
            continue
        keep.append(d)
    res["decisions"] = keep
    if res["status"] == "решено" and not keep:
        res["status"] = "информация"


# признаки договорённости: без них «решение» — просто факт или ответ на вопрос
DECISION_RE = re.compile(
    r"(договорил|решил|решено|согласовал|согласил|утвердил|утверждён|выбрал|выбран|берём|берем|возьм|"
    r"покупа[ею]м|купим|закаж|заказал|сделаем|делаем|оставля|отказал|отменил|перенес|перенос|назначил|назначен|"
    r"примем|приняли|принято|будем|итог|в итоге|сошлись|остановил|отправ|поручил|ответствен)",
    re.I)


def merge_parts(parts: list[dict], t: Thread) -> dict:
    """Склеивает JSON частей одной ветки и проверяет ссылки на сообщения и URL."""
    ids, texts = t.ids, " ".join(m.text for m in t.msgs)
    res = {"topic": "", "status": "", "gist": "", "decisions": [], "tasks": [], "facts": [],
           "links": [], "importance": 1, "category": "флуд", "source_msg_ids": []}
    gists = []
    for p in parts:
        res["topic"] = res["topic"] or tidy(p.get("topic", ""))
        if p.get("status") in STATUSES:
            res["status"] = p["status"]  # статус на конец дня — берём из последней части
        if p.get("gist"):
            gists.append(tidy(p["gist"]))
        for d in p.get("decisions") or []:
            if isinstance(d, str):
                d = {"text": d, "ids": []}
            text = tidy(d.get("text", "")) if isinstance(d, dict) else ""
            if text and all(text != x["text"] for x in res["decisions"]):
                res["decisions"].append({"text": text, "ids": [i for i in d.get("ids") or []
                                                               if isinstance(i, int) and i in ids]})
        for k in ("tasks", "facts"):
            for x in p.get(k) or []:
                x = tidy(x)
                if x and x not in res[k]:
                    res[k].append(x)
        for ln in p.get("links") or []:
            if isinstance(ln, str):
                ln = {"url": ln, "about": ""}
            u = str(ln.get("url", "")).strip() if isinstance(ln, dict) else ""
            if u and u in texts and all(u != x["url"] for x in res["links"]):  # только реальные ссылки
                res["links"].append({"url": u, "about": tidy(ln.get("about", ""))})
        try:
            res["importance"] = max(res["importance"], int(p.get("importance", 1)))
        except (TypeError, ValueError):
            pass
        cat = p.get("category", "флуд")
        if cat in CATEGORIES and CATEGORIES.index(cat) < CATEGORIES.index(res["category"]):
            res["category"] = cat
        for i in p.get("source_msg_ids") or []:
            if isinstance(i, int) and i in ids and i not in res["source_msg_ids"]:
                res["source_msg_ids"].append(i)
    res["topic"] = res["topic"] or t.snippet(50)
    res["status"] = res["status"] or "информация"
    _drop_fact_decisions(res)
    res["facts"] = clean_items(res["facts"], res["topic"])
    res["tasks"] = clean_items(res["tasks"], res["topic"])
    res["gist"] = strip_jokes(" ".join(g for g in gists[:2] if g)) or (res["facts"][0] if res["facts"] else "")
    # пусто или слишком туманно (нет ни подробной сути, ни фактов) — тему не показываем
    # пусто или совсем туманно: суть короче 20 символов без решений и без единой цифры или имени собственного
    res["empty"] = not res["gist"] or (len(res["gist"]) < 20 and not res["decisions"]
                                       and not re.search(r"\d|[A-ZА-ЯЁ][a-zа-яё]+.*[A-ZА-ЯЁ]", res["gist"]))
    if not res["source_msg_ids"]:
        res["source_msg_ids"] = [t.root.id]
    res["status"] = res["status"] or "информация"
    res["topic"] = res["topic"] or t.snippet(50)
    if t.mandatory:
        res["importance"] = max(res["importance"], 4)
    return res


def _merge_into(j0: dict, j: dict) -> None:
    j0["gist"] = j0["gist"] if len(j0["gist"]) >= len(j["gist"]) else j["gist"]
    for f in ("tasks", "facts"):
        j0[f] += [x for x in j[f] if x not in j0[f]]
    j0["decisions"] += [d for d in j["decisions"] if all(d["text"] != x["text"] for x in j0["decisions"])]
    j0["links"] += [x for x in j["links"] if all(x["url"] != y["url"] for y in j0["links"])]
    j0["importance"] = max(j0["importance"], j["importance"])
    if "value" in j0 and "value" in j:
        j0["value"] = max(j0["value"], j["value"])
    if CATEGORIES.index(j["category"]) < CATEGORIES.index(j0["category"]):
        j0["category"] = j["category"]
    # статус: «решено» у любой части сильнее остальных
    if j["status"] == "решено" or j0["status"] == "информация":
        j0["status"] = j["status"]


def _overlap(a: set, b: set) -> float:
    return len(a & b) / min(len(a), len(b)) if a and b else 0.0


def same_subject(a: dict, b: dict) -> bool:
    """Одна ли это тема: похожи И названия, И описания. По одним общим словам («зарядных станций») не склеиваем."""
    skip = _stems("обсуждение электромобиль электромобилей автомобиль автомобилей беларуси беларусь проблема вопрос "
                  "использование работа система группе telegram участники сообщил отметил зарядка зарядных зарядки станций")
    ta, tb = _stems(a["topic"]) - skip, _stems(b["topic"]) - skip
    ga, gb = ta | (_stems(a["gist"]) - skip), tb | (_stems(b["gist"]) - skip)
    return len(ta & tb) >= 1 and _overlap(ta, tb) >= 0.5 and _overlap(ga, gb) >= 0.35


def merge_same_topics(mapped: list[tuple[Thread, dict]]) -> list[tuple[Thread, dict]]:
    """Одна тема, разорванная на несколько веток (паузы, длинный день), — одна строка в дайджесте."""
    out: list[tuple[Thread, dict]] = []
    for t, j in mapped:
        k = next((i for i, (_, j0) in enumerate(out) if same_subject(j0, j)), None)
        if k is None:
            out.append((t, j))
            continue
        t0, j0 = out[k]
        both = (j0.get("quotes") or []) + (j.get("quotes") or [])
        _merge_into(j0, j)
        if both:
            j0["quotes"] = both[:8]
        t0.msgs = sorted(t0.msgs + t.msgs, key=lambda m: (m.dt, m.id))  # для «подробнее» — вся переписка темы
        if t.mandatory and not t0.mandatory:  # обязательная ветка задаёт ссылку и место в списке
            j0["source_msg_ids"] = j["source_msg_ids"] + j0["source_msg_ids"]
            t0.mandatory = True
    return out


def rank(t: Thread, j: dict) -> tuple:
    """Порядок тем: адресованное мне → решения → поручения/сроки → новости → проблемы → остальное."""
    if "value" in j:  # оценка по исходным сообщениям: важное выше, затем новости, советы, опыт, споры
        order = {"новость": 0, "совет": 1, "опыт": 2, "спор": 3}.get(j.get("kind"), 4)
        return (-int(t.mandatory), -j["value"], order, -t.score)
    kind = {"решение": 0, "новость": 2, "проблема": 3, "вопрос": 3}.get(j["category"], 4)
    if j["decisions"] and j["status"] == "решено":
        kind = 0
    elif j["tasks"]:
        kind = min(kind, 1)
    return (-int(t.mandatory), kind, -j["importance"], -t.score)


# строгий итоговый выбор тем дня (8B справляется): номера тем по делу и дубли
KEEP_SCHEMA = {
    "type": "object",
    "properties": {
        "keep": {"type": "array", "items": {"type": "integer"}, "maxItems": 30},
        "same": {"type": "array", "maxItems": 6,
                 "items": {"type": "array", "items": {"type": "integer"}, "minItems": 2, "maxItems": 4}},
    },
    "required": ["keep", "same"],
}

# мягкий предотбор: модель называет только явный мусор, всё остальное разбирается
DROP_SCHEMA = {
    "type": "object",
    "properties": {
        "drop": {"type": "array", "items": {"type": "integer"}, "maxItems": 20},
        "same": {"type": "array", "maxItems": 6,
                 "items": {"type": "array", "items": {"type": "integer"}, "minItems": 2, "maxItems": 4}},
    },
    "required": ["drop", "same"],
}


def absorb(t0: Thread, j0: dict, t: Thread, j: dict) -> None:
    """Вливает тему (t, j) в (t0, j0): одна тема из нескольких веток."""
    _merge_into(j0, j)
    t0.msgs = sorted(t0.msgs + t.msgs, key=lambda m: (m.dt, m.id))
    t0.mandatory = t0.mandatory or t.mandatory
    t0.score = max(t0.score, t.score)


def is_flood(j: dict) -> bool:
    """Модель сама пометила тему как флуд или поставила важность 1 (приветствия, эмоции, шутки)."""
    return j.get("category") == "флуд" or int(j.get("importance") or 1) <= 1


def useful(t: Thread, j: dict, keep: set[int]) -> bool:
    """По делу: обязательное (упоминание, закреп) или выбранное моделью при сравнении тем дня и не флуд."""
    if j.get("empty"):
        return t.mandatory
    return t.mandatory or (id(t) in keep and not is_flood(j))


def pick_topics(mapped: list[tuple[Thread, dict]], keep: set[int], limit: int = 8) -> list[tuple[Thread, dict]]:
    return sorted((x for x in mapped if useful(*x, keep)), key=lambda x: rank(*x))[:limit]


# ---------- 5. сборка дайджеста ----------

def msg_link(source, msg_id: int) -> str | None:
    if not source or not msg_id:
        return None
    topic = source["topic_id"]
    path = f"{topic}/{msg_id}" if topic and topic != 1 else str(msg_id)
    if source["username"]:
        return f"https://t.me/{source['username']}/{path}"
    cid = str(source["chat_id"])
    if cid.startswith("-100"):
        return f"https://t.me/c/{cid[4:]}/{path}"
    return None  # у обычных (не супер-) групп ссылок на сообщения нет


def a(url: str | None, label: str = "→") -> str:
    return f' <a href="{html.escape(url)}">{label}</a>' if url else ""


def e(x) -> str:
    return html.escape(str(x))


def _host(url: str) -> str:
    m = re.match(r"https?://(?:www\.)?([^/]+)", url)
    return m.group(1) if m else url


VIDEO_HOSTS = ("youtube.com", "youtu.be", "tiktok.com", "kkclip.com", "vimeo.com", "rutube.ru", "vk.com/video")


def _kind(url: str) -> str:
    u = url.lower()
    if any(h in u for h in VIDEO_HOSTS) or "/reel" in u or "/shorts/" in u:
        return "Видео"
    if any(h in u for h in ("t.me/", "x.com/", "twitter.com/", "threads.", "instagram.com/p/", "facebook.com/")):
        return "Пост"
    if re.search(r"\.(jpe?g|png|webp|gif)(\?|$)", u):
        return "Картинка"
    if re.search(r"\.pdf(\?|$)", u):
        return "PDF"
    return "Ссылка"


def _norm_url(u: str) -> str:
    return re.sub(r"^https?://(www\.)?", "", u.strip().lower()).split("?")[0].rstrip("/")


AUTHOR_TITLE_RE = re.compile(r"( on (X|Twitter|Threads|Instagram|Facebook|TikTok)$|^\S.* in .+$|^@\w+$|\(@\w+\))", re.I)


def link_label(url: str, msgs: list[Msg], about: str = "") -> str:
    """Подпись ссылки: заголовок предпросмотра Telegram → его описание → подпись модели по тексту рядом →
    нейтральное «Видео (youtube.com)». Сама ссылка не подменяется."""
    nu = _norm_url(url)
    for m in msgs:
        p = m.preview
        if p and (_norm_url(p.get("url", "")) == nu or url in (m.text or "")):
            title, desc = p.get("title", ""), p.get("description", "")
            # у постов X/Threads/Instagram/Telegram заголовок — это имя автора, суть — в описании
            if desc and AUTHOR_TITLE_RE.search(title):
                return short(desc, 90)
            if title:
                return short(title, 90)
            if desc:
                return short(desc, 90)
    if about and about.lower() not in ("видео", "статья", "пост", "ссылка", "фото"):
        return short(about, 90)
    return f"{_kind(url)} ({_host(url)})"


def render(source, day: datetime, raw_count: int, ths: list[Thread], mapped: list[tuple[Thread, dict]],
           tldr: list[str], deep: dict[int, str] | None = None, keep: set[int] | None = None,
           incomplete: str = "") -> tuple[str, list[tuple[str, int]]]:
    """deep: id(ветки) → id сохранённой темы. → (текст, кнопки «🔍 подробнее» под сводкой: (подпись, id темы))."""
    deep, keep = deep or {}, keep or set()
    link = lambda i: msg_link(source, i)  # noqa: E731
    lines = [f"📌 <b>{e(source['title'])}</b> · {day:%d.%m} · {raw_count} сообщ. → "
             f"{plural(len(ths), 'ветка', 'ветки', 'веток')}"]
    if incomplete:
        lines.append(f"⚠️ <i>Сводка неполная: {e(incomplete)}</i>")

    mentions = [m for t in ths for m in t.msgs if m.to_me]
    if mentions:
        lines += ["", "⚡ <b>Требует внимания</b>"]
        lines += [f"• {e(m.author)}: «{e(short(m.text or '[' + (m.media or '') + ']', 160))}»{a(link(m.id))}"
                  for m in mentions[:10]]

    important = pick_topics(mapped, keep, 12 if any("value" in j for _, j in mapped) else 8)
    buttons: list[tuple[str, int]] = []
    if not mentions and not important:
        lines += ["", "😴 Спокойный день: ничего важного по делу."]

    if important:
        lines += ["", "🗂 <b>Темы</b>"]
        for n, (t, j) in enumerate(important, 1):
            title = f"<b>{e(j['topic'])}</b>"
            if id(t) in deep:
                buttons.append((f"🔍 {n} · {short(j['topic'], 45)}", deep[id(t)]))
            status = "" if j["status"] == "информация" else f" · <i>{STATUS_ICON.get(j['status'], j['status'])}</i>"
            lines.append(f"{n}. {title}{status}")
            start = a(link(t.msgs[0].id))  # стрелка ведёт на начало разговора, читать дальше — вниз
            if j.get("quotes"):
                lines[-1] += start
                for who, q, ctx in j["quotes"][:8]:
                    if ctx:
                        lines.append(f"   ↪️ <i>{e(ctx)}</i>")
                    lines.append(f"   <b>{e(who)}:</b> {e(q)}")
            else:
                lines.append(f"   {e(j['gist'])}{start}")
            g_stems = _stems(j["gist"])
            for d in j["decisions"][:2]:
                ds = _stems(d["text"])
                if ds and len(ds & g_stems) / len(ds) >= 0.75 and not d["ids"]:
                    continue  # решение уже сказано в сути, а ссылки на него нет — не повторяем
                lines.append(f"   ✅ {e(d['text'])}{a(link(d['ids'][0]) if d['ids'] else None)}")
            for x in not_in_gist(clean_items(j["tasks"], j["topic"]), j["gist"])[:2]:
                lines.append(f"   📌 {e(x)}")
            lines.append(f"   <i>{t.size} сообщ., {plural(t.participants, 'участник', 'участника', 'участников')}</i>")

    # одной строкой — всё содержательное, что не вошло в «Темы»; шутки и флуд не показываем
    shown = {id(t) for t, _ in important}
    extra = [(t, j) for t, j in sorted(mapped, key=lambda x: rank(*x)) if id(t) not in shown and useful(t, j, keep)]
    if extra:
        lines += ["", "💬 <b>Также по делу</b>"]
        for n, (t, j) in enumerate(extra, len(important) + 1):
            if id(t) in deep:
                buttons.append((f"🔍 {n} · {short(j['topic'], 45)}", deep[id(t)]))
            lines.append(f"{n}. {e(j['topic'])}{a(link(t.msgs[0].id))}")

    # «Полезное»: ссылки из тем по делу — с подписью, что за ссылкой
    seen, labels, useful_links = set(), set(), []
    for t, j in important + extra:
        for ln in j["links"]:
            if ln["url"] in seen:
                continue
            seen.add(ln["url"])
            label = link_label(ln["url"], t.msgs, ln.get("about", ""))
            if label.lower() in labels and not label.endswith(")"):
                continue  # одно и то же видео по двум разным адресам
            labels.add(label.lower())
            useful_links.append((ln, label))
    files = list({m.media: (m.media, m.id) for t, _ in important + extra for m in reversed(t.msgs)
                  if m.media and m.media.startswith("файл") and m.media != "файл"}.values())
    if useful_links or files:
        lines += ["", "🔗 <b>Полезное</b>"]
        for ln, label in useful_links[:8]:
            host = _host(ln["url"])
            tail = "" if label.endswith(f"({host})") else f" <i>({e(host)})</i>"
            lines.append(f'• <a href="{e(ln["url"])}">{e(label)}</a>{tail}')
        lines += [f"• 📎 {e(f)}{a(link(i))}" for f, i in files[:4]]
    if buttons:
        lines += ["", "<i>🔍 — подробности темы. Вопрос — ответом (reply) на эту сводку или на карточку темы.</i>"]
    return "\n".join(lines), buttons


# ---------- 2б. быстрый предотбор до подробного разбора ----------

def preview(t: Thread, max_chars: int = 700) -> str:
    """Короткий отрывок ветки для предотбора: начало + самые «отвечаемые» сообщения."""
    def line(m: Msg, n: int) -> str:
        body = (f"[{m.media}] " if m.media else "") + (m.text or "").replace("\n", " ")
        return f"{m.author}: {body[:n]}"

    first = t.msgs[0]
    rest = sorted(t.msgs[1:], key=lambda m: (m.replies + m.reactions, len(m.text or "")), reverse=True)
    out, used = [line(first, 220)], 0
    for m in sorted(rest[:6], key=lambda m: (m.dt, m.id)):
        s = line(m, 110)
        if used + len(s) > max_chars:
            break
        out.append(s)
        used += len(s)
    return "\n".join(out)


def join_threads(t0: Thread, t: Thread) -> None:
    """Склейка двух веток про одно и то же ещё до разбора."""
    t0.msgs = sorted(t0.msgs + t.msgs, key=lambda m: (m.dt, m.id))
    t0.mandatory = t0.mandatory or t.mandatory
    t0.score = max(t0.score, t.score)
    t0.reasons = list(dict.fromkeys(t0.reasons + t.reasons))
