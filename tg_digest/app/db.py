"""SQLite: источники (чаты и темы), сообщения, сводки, служебные значения."""
import os
import json
import sqlite3
import threading
from datetime import datetime, timezone

from .settings import DATA_DIR

DB_PATH = os.path.join(DATA_DIR, "tg_digest.db")
_lock = threading.Lock()
_conn: sqlite3.Connection | None = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS sources (
    key           TEXT PRIMARY KEY,          -- "<chat_id>" или "<chat_id>/<topic_id>"
    chat_id       INTEGER NOT NULL,
    topic_id      INTEGER,                   -- NULL = весь чат
    title         TEXT NOT NULL,
    kind          TEXT NOT NULL,
    username      TEXT,
    is_forum      INTEGER NOT NULL DEFAULT 0,
    selected      INTEGER NOT NULL DEFAULT 0,
    mark_read     INTEGER NOT NULL DEFAULT 0,
    backfill_days INTEGER,
    backfilled    INTEGER NOT NULL DEFAULT 0,
    updated_at    TEXT
);
CREATE TABLE IF NOT EXISTS messages (
    chat_id     INTEGER NOT NULL,
    msg_id      INTEGER NOT NULL,
    date_utc    TEXT NOT NULL,
    sender_id   INTEGER,
    sender_name TEXT,
    is_me       INTEGER NOT NULL DEFAULT 0,
    mentioned   INTEGER NOT NULL DEFAULT 0,
    reply_to    INTEGER,
    text        TEXT NOT NULL,
    PRIMARY KEY (chat_id, msg_id)
);
CREATE INDEX IF NOT EXISTS idx_messages_date ON messages(chat_id, date_utc);
CREATE TABLE IF NOT EXISTS summaries (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id      INTEGER NOT NULL,
    kind         TEXT NOT NULL,
    period_start TEXT NOT NULL,
    period_end   TEXT NOT NULL,
    text         TEXT NOT NULL,
    created_at   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS lab_runs (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    source_key TEXT NOT NULL,
    day        TEXT NOT NULL,
    model      TEXT NOT NULL,
    params     TEXT NOT NULL,
    text       TEXT NOT NULL,
    trace      TEXT NOT NULL,
    minutes    REAL
);
CREATE TABLE IF NOT EXISTS topics (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    source_key TEXT NOT NULL,
    chat_id    INTEGER NOT NULL,
    day        TEXT NOT NULL,
    title      TEXT NOT NULL,
    gist       TEXT NOT NULL,
    msg_ids    TEXT NOT NULL,          -- JSON-список id сообщений ветки
    created_at TEXT NOT NULL
);
"""

# колонки, добавленные в 0.2.0 (старые базы дополняются через ALTER TABLE)
MESSAGE_EXTRA = {
    "topic_id": "INTEGER",
    "fwd": "INTEGER NOT NULL DEFAULT 0",
    "media": "TEXT",
    "reactions": "INTEGER NOT NULL DEFAULT 0",
    "replies": "INTEGER NOT NULL DEFAULT 0",
    "views": "INTEGER",
    "pinned": "INTEGER NOT NULL DEFAULT 0",
    "edited": "INTEGER NOT NULL DEFAULT 0",
    "preview": "TEXT",  # 0.4.1: предпросмотр ссылки из Telegram (JSON: url, title, description, site, domain)
}


def conn() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        os.makedirs(DATA_DIR, exist_ok=True)
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _conn.row_factory = sqlite3.Row
        _conn.execute("PRAGMA journal_mode=WAL")
        _conn.executescript(SCHEMA)
        _migrate(_conn)
    return _conn


def _migrate(c: sqlite3.Connection) -> None:
    cols = {r["name"] for r in c.execute("PRAGMA table_info(messages)")}
    for name, ddl in MESSAGE_EXTRA.items():
        if name not in cols:
            c.execute(f"ALTER TABLE messages ADD COLUMN {name} {ddl}")
    # 0.1.x: таблица chats → sources (выбор чатов сохраняется)
    if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='chats'").fetchone():
        c.execute("""INSERT OR IGNORE INTO sources(key,chat_id,title,kind,selected,mark_read,backfill_days,backfilled,updated_at)
                     SELECT CAST(id AS TEXT), id, title, kind, selected, mark_read, backfill_days, backfilled, updated_at
                     FROM chats""")
        c.execute("DROP TABLE chats")
        # ключи backfill_next_<chat_id> совпадают с новым форматом backfill_next_<key> — переносить нечего
    c.commit()


def execute(sql: str, params=()) -> None:
    with _lock:
        c = conn()
        c.execute(sql, params)
        c.commit()


def executemany(sql: str, rows) -> None:
    with _lock:
        c = conn()
        c.executemany(sql, rows)
        c.commit()


def query(sql: str, params=()) -> list[sqlite3.Row]:
    with _lock:
        return conn().execute(sql, params).fetchall()


def kv_get(key: str, default: str | None = None) -> str | None:
    rows = query("SELECT value FROM kv WHERE key=?", (key,))
    return rows[0]["value"] if rows else default


def kv_set(key: str, value: str) -> None:
    execute("INSERT INTO kv(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value))


def kv_del(key: str) -> None:
    execute("DELETE FROM kv WHERE key=?", (key,))


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------- источники ----------

def source_key(chat_id: int, topic_id: int | None) -> str:
    return f"{chat_id}/{topic_id}" if topic_id else str(chat_id)


def upsert_sources(rows: list[dict]) -> None:
    ts = now_iso()
    executemany(
        "INSERT INTO sources(key,chat_id,topic_id,title,kind,username,is_forum,updated_at) "
        "VALUES(:key,:chat_id,:topic_id,:title,:kind,:username,:is_forum,:ts) "
        "ON CONFLICT(key) DO UPDATE SET title=excluded.title, kind=excluded.kind, username=excluded.username, "
        "is_forum=excluded.is_forum, updated_at=excluded.updated_at",
        [{**r, "ts": ts} for r in rows],
    )


def list_sources() -> list[sqlite3.Row]:
    # чаты по алфавиту, темы сразу под своим чатом
    return query("""
        SELECT s.* FROM sources s
        LEFT JOIN sources p ON p.key = CAST(s.chat_id AS TEXT)
        ORDER BY COALESCE(p.selected, s.selected) DESC, COALESCE(p.title, s.title) COLLATE NOCASE,
                 s.chat_id, s.topic_id IS NOT NULL, s.title COLLATE NOCASE
    """)


def selected_sources() -> list[sqlite3.Row]:
    return query("SELECT * FROM sources WHERE selected=1 ORDER BY title COLLATE NOCASE, key")


def sources_with_messages() -> list[sqlite3.Row]:
    """Выбранные источники и те, по которым уже есть скачанные сообщения (для ручного пересчёта дня)."""
    return query("SELECT * FROM sources WHERE selected=1 OR chat_id IN (SELECT DISTINCT chat_id FROM messages) "
                 "ORDER BY selected DESC, title")


def get_source(key: str) -> sqlite3.Row | None:
    rows = query("SELECT * FROM sources WHERE key=?", (key,))
    return rows[0] if rows else None


# ---------- сообщения ----------

MSG_COLS = ("chat_id", "msg_id", "date_utc", "sender_id", "sender_name", "is_me", "mentioned", "reply_to",
            "text", "topic_id", "fwd", "media", "reactions", "replies", "views", "pinned", "edited", "preview")


def save_messages(rows: list[dict]) -> None:
    if rows:
        executemany(
            f"INSERT OR REPLACE INTO messages({','.join(MSG_COLS)}) VALUES({','.join(':' + c for c in MSG_COLS)})",
            [{"preview": None, **r} for r in rows],
        )


def messages_between(chat_id: int, start_utc: str, end_utc: str, topic_id: int | None = None) -> list[sqlite3.Row]:
    """Сообщения за период (для темы — только её) + признак «ответ на моё сообщение»."""
    if topic_id == 1:  # тема General: у её сообщений нет признака темы
        topic_sql, extra = " AND (m.topic_id IS NULL OR m.topic_id = 1)", ()
    elif topic_id:
        topic_sql, extra = " AND m.topic_id = ?", (topic_id,)
    else:
        topic_sql, extra = "", ()
    params = (chat_id, start_utc, end_utc) + extra
    return query(
        f"""
        SELECT m.*, COALESCE(p.is_me, 0) AS reply_to_me
        FROM messages m
        LEFT JOIN messages p ON p.chat_id = m.chat_id AND p.msg_id = m.reply_to
        WHERE m.chat_id = ? AND m.date_utc >= ? AND m.date_utc < ?{topic_sql}
        ORDER BY m.date_utc, m.msg_id
        """,
        params,
    )


def purge_old_messages(before_utc: str) -> None:
    execute("DELETE FROM messages WHERE date_utc < ?", (before_utc,))


def save_summary(source_key_: str, kind: str, start: str, end: str, text: str) -> None:
    # колонка chat_id в summaries исторически INTEGER; ключ источника кладём в kind
    execute("INSERT INTO summaries(chat_id,kind,period_start,period_end,text,created_at) VALUES(?,?,?,?,?,?)",
            (0, f"{kind}:{source_key_}", start, end, text, now_iso()))


def remember_post(message_id: int, meta: dict) -> None:
    """Что лежит в сообщении канала: сводка (key, day) или карточка темы (topic) — для ответов на reply."""
    kv_set(f"post:{message_id}", json.dumps(meta, ensure_ascii=False))


def post_meta(message_id: int) -> dict | None:
    raw = kv_get(f"post:{message_id}")
    try:
        return json.loads(raw) if raw else None
    except ValueError:
        return None


def day_topics(source_key_: str, day: str) -> list[sqlite3.Row]:
    return query("SELECT * FROM topics WHERE source_key=? AND day=? ORDER BY id", (source_key_, day))


def save_lab_run(source_key_: str, day: str, model: str, params: dict, text: str, trace: list, minutes: float) -> int:
    with _lock:
        c = conn()
        cur = c.execute("INSERT INTO lab_runs(created_at,source_key,day,model,params,text,trace,minutes) "
                        "VALUES(?,?,?,?,?,?,?,?)",
                        (now_iso(), source_key_, day, model, json.dumps(params, ensure_ascii=False), text,
                         json.dumps(trace, ensure_ascii=False), minutes))
        c.commit()
        return cur.lastrowid


def lab_runs(limit: int = 30) -> list[sqlite3.Row]:
    return query("SELECT id,created_at,source_key,day,model,params,text,minutes FROM lab_runs ORDER BY id DESC LIMIT ?",
                 (limit,))


def lab_run(run_id: int) -> sqlite3.Row | None:
    rows = query("SELECT * FROM lab_runs WHERE id=?", (run_id,))
    return rows[0] if rows else None


def has_summary(source_key_: str, day: str) -> bool:
    """Уже отправлялась ли сводка источника за этот день (ежедневная, первая или пересчёт)."""
    return bool(query("SELECT 1 FROM summaries WHERE kind=? AND period_start=? LIMIT 1",
                      (f"daily:{source_key_}", day)))


def delete_summaries(source_key_: str) -> None:
    execute("DELETE FROM summaries WHERE kind=?", (f"daily:{source_key_}",))


# ---------- темы дайджеста (для «подробнее» и вопросов в боте) ----------

def save_topic(source_key_: str, chat_id: int, day: str, title: str, gist: str, msg_ids: list[int]) -> int:
    import json
    with _lock:
        c = conn()
        cur = c.execute("INSERT INTO topics(source_key,chat_id,day,title,gist,msg_ids,created_at) VALUES(?,?,?,?,?,?,?)",
                        (source_key_, chat_id, day, title, gist, json.dumps(msg_ids), now_iso()))
        c.commit()
        return cur.lastrowid


def get_topic(topic_id: int) -> sqlite3.Row | None:
    rows = query("SELECT * FROM topics WHERE id=?", (topic_id,))
    return rows[0] if rows else None


def recent_topics(limit: int = 20) -> list[sqlite3.Row]:
    return query("SELECT * FROM topics ORDER BY id DESC LIMIT ?", (limit,))


def messages_by_ids(chat_id: int, ids: list[int]) -> list[sqlite3.Row]:
    if not ids:
        return []
    marks = ",".join("?" * len(ids))
    return query(
        f"""SELECT m.*, COALESCE(p.is_me, 0) AS reply_to_me FROM messages m
            LEFT JOIN messages p ON p.chat_id = m.chat_id AND p.msg_id = m.reply_to
            WHERE m.chat_id = ? AND m.msg_id IN ({marks}) ORDER BY m.date_utc, m.msg_id""",
        (chat_id, *ids),
    )


def search_messages(chat_ids: list[int], words: list[str], since_utc: str, limit: int = 80) -> list[sqlite3.Row]:
    """Простой поиск по словам: сообщения, где встречается больше всего слов запроса."""
    if not chat_ids or not words:
        return []
    hit = " + ".join("(instr(lower(m.text), ?) > 0)" for _ in words)
    marks = ",".join("?" * len(chat_ids))
    return query(
        f"""SELECT m.*, 0 AS reply_to_me, ({hit}) AS hits FROM messages m
            WHERE m.chat_id IN ({marks}) AND m.date_utc >= ? AND ({hit}) > 0
            ORDER BY hits DESC, m.date_utc DESC LIMIT ?""",
        (*[w.lower() for w in words], *chat_ids, since_utc, *[w.lower() for w in words], limit),
    )
