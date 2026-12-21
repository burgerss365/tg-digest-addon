"""SQLite: чаты, сообщения, сводки, служебные значения."""
import os
import sqlite3
import threading
from datetime import datetime, timezone

from .settings import DATA_DIR

DB_PATH = os.path.join(DATA_DIR, "tg_digest.db")
_lock = threading.Lock()
_conn: sqlite3.Connection | None = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS chats (
    id            INTEGER PRIMARY KEY,
    title         TEXT NOT NULL,
    kind          TEXT NOT NULL,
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
"""


def conn() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        os.makedirs(DATA_DIR, exist_ok=True)
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _conn.row_factory = sqlite3.Row
        _conn.execute("PRAGMA journal_mode=WAL")
        _conn.executescript(SCHEMA)
    return _conn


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


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------- чаты ----------

def upsert_chats(chats: list[tuple[int, str, str]]) -> None:
    ts = now_iso()
    executemany(
        "INSERT INTO chats(id,title,kind,updated_at) VALUES(?,?,?,?) "
        "ON CONFLICT(id) DO UPDATE SET title=excluded.title, kind=excluded.kind, updated_at=excluded.updated_at",
        [(cid, title, kind, ts) for cid, title, kind in chats],
    )


def list_chats() -> list[sqlite3.Row]:
    return query("SELECT * FROM chats ORDER BY selected DESC, title COLLATE NOCASE")


def selected_chats() -> list[sqlite3.Row]:
    return query("SELECT * FROM chats WHERE selected=1 ORDER BY title COLLATE NOCASE")


def get_chat(chat_id: int) -> sqlite3.Row | None:
    rows = query("SELECT * FROM chats WHERE id=?", (chat_id,))
    return rows[0] if rows else None


# ---------- сообщения ----------

def save_messages(rows: list[tuple]) -> None:
    if rows:
        executemany(
            "INSERT OR REPLACE INTO messages"
            "(chat_id,msg_id,date_utc,sender_id,sender_name,is_me,mentioned,reply_to,text) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            rows,
        )


def messages_between(chat_id: int, start_utc: str, end_utc: str) -> list[sqlite3.Row]:
    """Сообщения за период + признак «ответ на моё сообщение»."""
    return query(
        """
        SELECT m.*, COALESCE(p.is_me, 0) AS reply_to_me
        FROM messages m
        LEFT JOIN messages p ON p.chat_id = m.chat_id AND p.msg_id = m.reply_to
        WHERE m.chat_id = ? AND m.date_utc >= ? AND m.date_utc < ?
        ORDER BY m.date_utc, m.msg_id
        """,
        (chat_id, start_utc, end_utc),
    )


def purge_old_messages(before_utc: str) -> None:
    execute("DELETE FROM messages WHERE date_utc < ?", (before_utc,))


def save_summary(chat_id: int, kind: str, start: str, end: str, text: str) -> None:
    execute("INSERT INTO summaries(chat_id,kind,period_start,period_end,text,created_at) VALUES(?,?,?,?,?,?)",
            (chat_id, kind, start, end, text, now_iso()))
