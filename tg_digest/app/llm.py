"""Клиент Ollama: один запрос за раз, без thinking, явный контекст, выгрузка модели после работы."""
import asyncio
import contextvars
import json
import logging
import re
import time

import httpx

from .settings import Settings

log = logging.getLogger("tg_digest.llm")
# модель для текущей задачи (пересчёт дня другой моделью); бот и прочие задачи — модель из настроек
MODEL_OVERRIDE: contextvars.ContextVar[str | None] = contextvars.ContextVar("model_override", default=None)
TEMP_OVERRIDE: contextvars.ContextVar[float | None] = contextvars.ContextVar("temp_override", default=None)
THINK_RE = re.compile(r"<think>.*?</think>", re.S)


class LLM:
    def __init__(self, settings: Settings):
        self.s = settings
        self.last_stats: dict = {}

    async def chat(self, system: str, user: str, max_tokens: int = 1200, fmt: dict | None = None) -> str:
        payload = {
            "model": MODEL_OVERRIDE.get() or self.s.model,
            "stream": False,
            "think": False,
            "keep_alive": self.s.keep_alive,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "options": {
                "num_ctx": self.s.num_ctx,
                "num_thread": self.s.num_thread,
                "num_predict": max_tokens,
                "temperature": TEMP_OVERRIDE.get() if TEMP_OVERRIDE.get() is not None else 0.2,
            },
        }
        if fmt:
            payload["format"] = fmt  # структурированный ответ строго по JSON-схеме
        t0 = time.monotonic()
        async with httpx.AsyncClient(timeout=httpx.Timeout(3600, connect=15)) as client:
            for attempt in range(4):  # Ollama мог перезапускаться — несколько попыток
                try:
                    r = await client.post(f"{self.s.ollama_url.rstrip('/')}/api/chat", json=payload)
                    break
                except (httpx.ConnectError, httpx.RemoteProtocolError, httpx.ReadError) as e:
                    if attempt == 3:
                        raise RuntimeError(f"нет связи с Ollama: {type(e).__name__}") from None
                    log.warning("Ollama недоступна (%s), повтор через %s с", type(e).__name__, 15 * (attempt + 1))
                    await asyncio.sleep(15 * (attempt + 1))
            if r.status_code == 400 and "think" in r.text:
                # старые версии Ollama не знают параметр think
                payload.pop("think")
                payload["messages"][0]["content"] += "\n/no_think"
                r = await client.post(f"{self.s.ollama_url.rstrip('/')}/api/chat", json=payload)
            if r.status_code != 200:
                raise RuntimeError(f"Ollama {r.status_code}: {r.text[:300]}")
            data = r.json()
        self.last_stats = _stats(data, time.monotonic() - t0)
        prompt_tokens = data.get("prompt_eval_count", 0)
        if prompt_tokens >= self.s.num_ctx - 50:
            log.warning("Запрос (%s токенов) упёрся в num_ctx=%s — часть текста могла обрезаться",
                        prompt_tokens, self.s.num_ctx)
        text = data.get("message", {}).get("content", "")
        return strip_thinking(text)

    async def chat_json(self, system: str, user: str, schema: dict, max_tokens: int = 700) -> dict:
        """Ответ модели как JSON по схеме; при битом JSON — одна повторная попытка."""
        for _ in range(2):
            raw = await self.chat(system, user, max_tokens, fmt=schema)
            try:
                return json.loads(raw)
            except json.JSONDecodeError:
                m = re.search(r"\{.*\}", raw, re.S)
                if m:
                    try:
                        return json.loads(m.group(0))
                    except json.JSONDecodeError:
                        pass
                log.warning("модель вернула не JSON: %s", raw[:200])
        return {}

    async def benchmark(self) -> dict:
        sample = ("[09:12] Анна: Коллеги, напоминаю, что отчёт по проекту нужно сдать до пятницы.\n"
                  "[09:15] Игорь: Я возьму раздел про бюджет, там сумма 12 400 евро.\n"
                  "[09:20] Анна: Отлично. Александр, сможешь проверить график поставок?\n") * 20
        await self.chat("Кратко перескажи переписку по-русски в 3 пунктах.", sample, max_tokens=200)
        return self.last_stats

    @property
    def base(self) -> str:
        return self.s.ollama_url.rstrip("/")

    async def list_models(self) -> list[str]:
        return [m["name"] for m in await self.models_info()]

    async def models_info(self) -> list[dict]:
        """Скачанные модели: имя, размер на диске (ГБ), квантование."""
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(f"{self.base}/api/tags")
            r.raise_for_status()
            return [{"name": m["name"], "gb": round(m.get("size", 0) / 1e9, 1),
                     "quant": m.get("details", {}).get("quantization_level", "")}
                    for m in r.json().get("models", [])]

    async def loaded(self) -> list[dict]:
        """Модели, загруженные сейчас в память: имя и сколько занимают (ГБ)."""
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(f"{self.base}/api/ps")
            r.raise_for_status()
            return [{"name": m["name"], "gb": round(m.get("size", 0) / 1e9, 1)} for m in r.json().get("models", [])]

    async def pull(self, name: str, progress: dict) -> None:
        """Скачивание модели в Ollama с прогрессом: progress обновляется по ходу (status, completed, total)."""
        progress.update(name=name, status="запуск", completed=0, total=0, done=False, error="")
        async with httpx.AsyncClient(timeout=httpx.Timeout(None, connect=15)) as client:
            async with client.stream("POST", f"{self.base}/api/pull", json={"model": name, "stream": True}) as r:
                if r.status_code != 200:
                    progress.update(error=f"Ollama {r.status_code}: {(await r.aread())[:200]!r}", done=True)
                    return
                async for line in r.aiter_lines():
                    if not line.strip():
                        continue
                    try:
                        ev = json.loads(line)
                    except ValueError:
                        continue
                    if ev.get("error"):
                        progress.update(error=str(ev["error"])[:300], done=True)
                        return
                    progress["status"] = ev.get("status", progress["status"])
                    if ev.get("total"):
                        progress["total"] = ev["total"]
                        progress["completed"] = ev.get("completed", 0)
        progress.update(done=True, status="готово" if progress.get("status") == "success" else progress["status"])

    async def unload(self, model: str) -> None:
        """Сразу освободить память от модели (ошибка не важна: Ollama выгрузит её сама позже)."""
        try:
            async with httpx.AsyncClient(timeout=60) as client:
                await client.post(f"{self.base}/api/generate", json={"model": model, "keep_alive": 0})
        except Exception as ex:  # noqa: BLE001
            log.warning("не удалось выгрузить %s: %s", model, ex)

    async def raw_chat(self, model: str, system: str, user: str, fmt: dict | None, max_tokens: int) -> dict:
        """Один запрос без обработки ответа — для проверки модели (видно поле thinking и сырой текст)."""
        payload = {"model": model, "stream": False, "think": False, "keep_alive": self.s.keep_alive,
                   "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
                   "options": {"num_ctx": self.s.num_ctx, "num_thread": self.s.num_thread,
                               "num_predict": max_tokens, "temperature": 0.2}}
        if fmt:
            payload["format"] = fmt
        t0 = time.monotonic()
        async with httpx.AsyncClient(timeout=httpx.Timeout(3600, connect=15)) as client:
            r = await client.post(f"{self.base}/api/chat", json=payload)
        if r.status_code != 200:
            raise RuntimeError(f"Ollama {r.status_code}: {r.text[:300]}")
        data = r.json()
        data["_stats"] = _stats(data, time.monotonic() - t0)
        return data


def mem_available_gb() -> float | None:
    """Свободная память всего компьютера (контейнер видит /proc/meminfo хоста)."""
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return round(int(line.split()[1]) / 1024 / 1024, 1)
    except OSError:
        pass
    return None


def mem_total_gb() -> float | None:
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    return round(int(line.split()[1]) / 1024 / 1024, 1)
    except OSError:
        pass
    return None


def strip_thinking(text: str) -> str:
    """Убирает рассуждения модели: и <think>…</think>, и случай, когда есть только закрывающий тег."""
    text = THINK_RE.sub("", text)
    if "</think>" in text:
        text = text.rsplit("</think>", 1)[1]
    return text.strip()


def _stats(data: dict, wall: float) -> dict:
    def rate(count_key, dur_key):
        c, d = data.get(count_key, 0), data.get(dur_key, 0)
        return round(c / (d / 1e9), 1) if c and d else None

    return {
        "prompt_tokens": data.get("prompt_eval_count"),
        "prompt_tps": rate("prompt_eval_count", "prompt_eval_duration"),
        "output_tokens": data.get("eval_count"),
        "output_tps": rate("eval_count", "eval_duration"),
        "load_s": round(data.get("load_duration", 0) / 1e9, 1),
        "total_s": round(wall, 1),
    }
