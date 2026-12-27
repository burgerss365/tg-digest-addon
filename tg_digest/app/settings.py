"""Настройки аддона: /data/options.json (заполняется Supervisor'ом) и часовой пояс."""
import json
import os
from dataclasses import dataclass
from zoneinfo import ZoneInfo

DATA_DIR = os.environ.get("TG_DIGEST_DATA", "/data")
OPTIONS_FILE = os.path.join(DATA_DIR, "options.json")


@dataclass
class Settings:
    api_id: int = 0
    api_hash: str = ""
    bot_token: str = ""
    channel_id: str = ""
    ollama_url: str = "http://172.30.32.1:11434"
    model: str = "qwen3:4b"
    num_ctx: int = 16384
    num_thread: int = 6
    chunk_tokens: int = 6000
    keep_alive: str = "2m"
    daily_time: str = "10:00"
    default_backfill_days: int = 30
    retention_days: int = 120
    max_topics: int = 20
    short_notes: bool = False
    quotes: bool = False
    judge_model: str = "qwen3:14b"
    thread_gap_min: int = 25
    watchlist: str = ("дедлайн, срок, перенос, отмен, важно, внимание, срочно, собрание, встреча, "
                      "обновлени, прошивк, отзыв, акци, скидк, бесплатно")

    @property
    def watch_words(self) -> list[str]:
        return [w.strip() for w in self.watchlist.split(",") if w.strip()]

    @property
    def tz(self) -> ZoneInfo:
        # Supervisor передаёт аддонам часовой пояс HA через переменную TZ
        try:
            return ZoneInfo(os.environ.get("TZ") or "Europe/Berlin")
        except Exception:
            return ZoneInfo("Europe/Berlin")

    @property
    def tg_ready(self) -> bool:
        return bool(self.api_id and self.api_hash)

    @property
    def bot_ready(self) -> bool:
        return bool(self.bot_token and self.channel_id)


def load_settings() -> Settings:
    s = Settings()
    try:
        with open(OPTIONS_FILE, encoding="utf-8") as f:
            raw = json.load(f)
    except FileNotFoundError:
        return s
    for key, value in raw.items():
        if hasattr(s, key) and value not in (None, ""):
            setattr(s, key, type(getattr(s, key))(value))
    return s
