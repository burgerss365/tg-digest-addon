"""Веб-интерфейс (через Ingress HA) + планировщик."""
import asyncio
import contextvars
import html
import logging
import re
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta

import uvicorn
from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse

from . import db
from .bot import Bot
from .digest import Digest
from .llm import LLM, mem_available_gb, mem_total_gb
from .settings import load_settings
from .tg import Telegram

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("tg_digest")
# httpx пишет в лог полный адрес запроса — с токеном бота. Скрываем.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

INGRESS_IP = "172.30.32.2"  # Supervisor: страница доступна только через Ingress HA
BACKFILL_CHOICES = (1, 7, 14, 30, 60)

settings = load_settings()
tg = Telegram(settings)
llm = LLM(settings)
digest = Digest(settings, tg, llm)
bot = Bot(settings, tg, llm, digest)
ui_state = {"login_step": "phone", "flash": "", "bench": None, "pull": {}, "check": None, "checking": False}
SUGGESTED_MODELS = ["qwen3:8b", "qwen2.5:7b-instruct", "gemma3:4b", "llama3.1:8b"]
bg_tasks: set[asyncio.Task] = set()
ingress_prefix: contextvars.ContextVar[str] = contextvars.ContextVar("ingress_prefix", default="")


def spawn(coro) -> None:
    t = asyncio.create_task(coro)
    bg_tasks.add(t)
    t.add_done_callback(bg_tasks.discard)


def next_run_time() -> datetime:
    hh, mm = map(int, settings.daily_time.split(":"))
    now = datetime.now(settings.tz)
    run = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    return run if run > now else run + timedelta(days=1)


async def scheduler() -> None:
    # если NUC был выключен в момент запуска — догоняем сводку за вчера
    await asyncio.sleep(30)
    yesterday = (datetime.now(settings.tz).date() - timedelta(days=1)).isoformat()
    hh, mm = map(int, settings.daily_time.split(":"))
    passed = datetime.now(settings.tz).time() >= datetime.min.time().replace(hour=hh, minute=mm)
    if tg.authorized and passed and db.kv_get("last_daily") not in (None, yesterday):
        digest.event("Пропущенная сводка — запускаю сейчас")
        await digest.run_daily()
    while True:
        nxt = next_run_time()
        await asyncio.sleep(max(1, (nxt - datetime.now(settings.tz)).total_seconds()))
        if tg.authorized:
            await digest.run_daily()  # сначала свежая сводка за вчера, потом история догоняет
            await digest.run_pending_backfills()


@asynccontextmanager
async def lifespan(_: FastAPI):
    db.conn()
    try:
        await tg.connect()
        if tg.authorized:
            digest.event(f"Telegram: вход выполнен ({tg.me_name})")
            spawn(digest.run_pending_backfills())
    except Exception as e:  # noqa: BLE001
        digest.event(f"Telegram: не удалось подключиться: {e}")
    spawn(scheduler())
    spawn(bot.run())
    yield
    if tg.client:
        await tg.client.disconnect()


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)


@app.middleware("http")
async def only_ingress(request: Request, call_next):
    if request.client and request.client.host not in (INGRESS_IP, "127.0.0.1"):
        return PlainTextResponse("Доступ только через Home Assistant", status_code=403)
    # Ingress может передать путь с префиксом или с двойными слэшами — приводим к виду "/…"
    prefix = request.headers.get("x-ingress-path", "").rstrip("/")
    path = request.scope["path"]
    if prefix and path.startswith(prefix):
        path = path[len(prefix):]
    path = re.sub(r"^/(api/hassio_ingress|app)/[^/]+", "", path)
    path = "/" + re.sub(r"/+", "/", path).strip("/")
    log.info("%s %s -> %s", request.method, request.scope["path"], path)
    request.scope["path"] = path
    request.scope["raw_path"] = path.encode()
    ingress_prefix.set(prefix)
    return await call_next(request)


def back(msg: str = "") -> RedirectResponse:
    ui_state["flash"] = msg
    return RedirectResponse(f"{ingress_prefix.get()}/", status_code=303)


# ---------- страницы ----------

CSS = """
body{font-family:system-ui,sans-serif;max-width:900px;margin:20px auto;padding:0 12px;color:#222}
h1{font-size:22px} h2{font-size:17px;margin-top:28px;border-bottom:1px solid #ddd;padding-bottom:4px}
.card{background:#f6f8fa;border-radius:8px;padding:12px 14px;margin:10px 0}
.flash{background:#fff4d6;border-radius:8px;padding:10px 14px}
table{border-collapse:collapse;width:100%} td,th{padding:6px;border-bottom:1px solid #eee;text-align:left;font-size:14px}
button{background:#03a9f4;color:#fff;border:0;border-radius:6px;padding:7px 14px;cursor:pointer;margin:2px}
button.gray{background:#888} input[type=text],input[type=password]{padding:6px;width:220px}
.muted{color:#777;font-size:13px} pre{white-space:pre-wrap;font-size:12px;margin:0}
"""


def e(x) -> str:
    return html.escape(str(x))


async def models_section() -> str:
    """Модели Ollama: скачанные, загруженные в память, скачивание с прогрессом, проверка модели."""
    out = ["<h2>Модели</h2><div class='card'>"]
    try:
        info = await llm.models_info()
        loaded = {m["name"]: m["gb"] for m in await llm.loaded()}
    except Exception as ex:  # noqa: BLE001
        return f"<h2>Модели</h2><div class='card'>Ollama недоступна: {e(ex)}</div>"
    total, avail = mem_total_gb(), mem_available_gb()
    out.append(f"<p>Память компьютера: свободно {avail} из {total} ГБ.</p><table>"
               "<tr><th>Модель</th><th>На диске</th><th>Сейчас в памяти</th></tr>")
    for m in info:
        mark = " ✅ в настройках" if m["name"] == settings.model else ""
        mem = f"{loaded[m['name']]} ГБ" if m["name"] in loaded else "—"
        out.append(f"<tr><td>{e(m['name'])}{mark}</td><td>{m['gb']} ГБ {e(m['quant'])}</td><td>{mem}</td></tr>")
    out.append("</table>")

    p = ui_state["pull"]
    if p:
        if p.get("error"):
            line = f"❌ {e(p['name'])}: {e(p['error'])}"
        elif p.get("done"):
            line = f"✅ {e(p['name'])}: {e(p.get('status', ''))}"
        else:
            pct = f" · {p['completed'] / p['total'] * 100:.0f}% ({p['completed'] / 1e9:.1f} из {p['total'] / 1e9:.1f} ГБ)" \
                if p.get("total") else ""
            line = f"⏳ Скачиваю {e(p['name'])}: {e(p.get('status', ''))}{pct}"
        out.append(f"<p>{line}</p>")
    sugg = "".join(f"<option value='{e(x)}'>" for x in SUGGESTED_MODELS)
    out.append("<form method='post' action='model/pull'>Скачать модель: "
               f"<input name='name' list='sugg' placeholder='например qwen3:8b' required>"
               f"<datalist id='sugg'>{sugg}</datalist> <button class='gray'>Скачать</button></form>")
    if info:
        opts = "".join(f"<option value='{e(m['name'])}'{' selected' if m['name'] != settings.model else ''}>"
                       f"{e(m['name'])}</option>" for m in info)
        out.append("<form method='post' action='model/check' style='margin-top:8px'>Проверить модель: "
                   f"<select name='name'>{opts}</select> повторов "
                   "<select name='repeats'><option>3</option><option>5</option></select> "
                   "<button class='gray'>Проверить</button>"
                   "<span class='muted'> — реальная ветка из базы, настоящий формат ответа: thinking, "
                   "строгий JSON, скорость, память. Настройки не меняются.</span></form>")
    if ui_state["checking"]:
        out.append(f"<p>⏳ {e(digest.status)}</p>")
    c = ui_state["check"]
    if c:
        out.append(f"<div style='margin-top:8px'><b>Проверка {e(c['model'])}</b>"
                   + (f" · {e(c.get('sample', ''))}" if c.get("sample") else "") + "<br>")
        if c.get("error"):
            out.append(f"❌ {e(c['error'])}")
        else:
            out.append("<table><tr><th>#</th><th>JSON</th><th>Thinking</th><th>Генерация</th><th>Время</th>"
                       "<th>Статус / тема</th></tr>")
            for r in c["runs"]:
                if r.get("error"):
                    out.append(f"<tr><td>{r['n']}</td><td colspan='5'>❌ {e(r['error'])}</td></tr>")
                    continue
                js = "✅" if r.get("json") and not r.get("missing") else (
                    f"⚠️ нет полей: {e(', '.join(r['missing']))}" if r.get("json") else f"❌ {e(r.get('raw', ''))}")
                if r.get("cut"):
                    js += " (обрезан по длине)"
                out.append(f"<tr><td>{r['n']}</td><td>{js}</td><td>{'❌ есть' if r.get('thinking') else '✅ нет'}</td>"
                           f"<td>{r.get('output_tps')} ток/с</td><td>{r.get('total_s')} с</td>"
                           f"<td>{e(r.get('status') or '')} · {e(r.get('topic') or '')}</td></tr>")
            out.append("</table>")
            loaded_txt = ", ".join(f"{e(x['name'])} {x['gb']} ГБ" for x in c.get("loaded", [])) or "—"
            out.append(f"Память: было свободно {c.get('mem_before')} ГБ, минимум во время проверки "
                       f"{c.get('mem_min')} из {c.get('mem_total')} ГБ; модель в памяти: {loaded_txt}<br>"
                       f"<b>{e(c.get('verdict', ''))}</b>")
        out.append("</div>")
    out.append("</div>")
    return "".join(out)


@app.get("/", response_class=HTMLResponse)
async def index():
    busy_model = (ui_state["pull"] and not ui_state["pull"].get("done")) or ui_state["checking"]
    parts = [f"<!doctype html><html><head><meta charset='utf-8'><title>TG Digest</title>"
             + ("<meta http-equiv='refresh' content='5'>" if busy_model else "")
             +
             f"<base href='{e(ingress_prefix.get())}/'>"
             f"<style>{CSS}</style></head><body><h1>📊 TG Digest</h1>"]
    if ui_state["flash"]:
        parts.append(f"<div class='flash'>{e(ui_state['flash'])}</div>")
        ui_state["flash"] = ""

    # статус
    parts.append("<div class='card'>")
    parts.append(f"<b>Состояние:</b> {e(digest.status)}<br>")
    parts.append(f"<b>Модель:</b> {e(settings.model)} · контекст {settings.num_ctx} · потоков {settings.num_thread}<br>")
    parts.append(f"<b>Следующая сводка:</b> {next_run_time():%d.%m.%Y %H:%M} "
                 f"<span class='muted'>({e(settings.tz.key)})</span><br>")
    parts.append(f"<b>Публикация:</b> {'бот → ' + e(settings.channel_id) if settings.bot_ready else '❌ не настроена (bot_token / channel_id)'}<br>")
    parts.append(f"<b>Вопросы в личке бота:</b> {e(bot.status)}")
    parts.append("</div>")

    # вход в Telegram
    parts.append("<h2>Telegram</h2>")
    if not settings.tg_ready:
        parts.append("<p>Укажи <code>api_id</code> и <code>api_hash</code> в конфигурации аддона "
                     "(получить: my.telegram.org → API development tools) и перезапусти аддон.</p>")
    elif tg.authorized:
        parts.append(f"<p>✅ Вход выполнен: <b>{e(tg.me_name)}</b></p>")
    else:
        step = ui_state["login_step"]
        if step == "phone":
            parts.append("<form method='post' action='login/phone'>Номер телефона: "
                         "<input type='text' name='phone' placeholder='+49…'> <button>Получить код</button></form>")
        elif step == "code":
            parts.append("<form method='post' action='login/code'>Код из Telegram: "
                         "<input type='text' name='code' autocomplete='one-time-code'> <button>Войти</button></form>"
                         "<p class='muted'>Код придёт в приложение Telegram.</p>")
        elif step == "password":
            parts.append("<form method='post' action='login/password'>Облачный пароль (2FA): "
                         "<input type='password' name='password'> <button>Войти</button></form>")

    # чаты и темы
    if tg.authorized:
        sources = db.list_sources()
        parts.append("<h2>Чаты и темы</h2>")
        parts.append("<form method='post' action='chats/refresh'><button class='gray'>Обновить список из Telegram</button></form>")
        if sources:
            opts = lambda cur: "".join(  # noqa: E731
                f"<option value='{d}' {'selected' if d == cur else ''}>{d} дн.</option>" for d in BACKFILL_CHOICES)
            parts.append("<form method='post' action='chats/save'><table>"
                         "<tr><th>Дайджест</th><th>Чат / тема</th><th>Тип</th><th>Помечать прочитанным</th>"
                         "<th>Первая сводка</th></tr>")
            for c in sources:
                k = e(c["key"])
                if c["backfilled"]:
                    first = (f"✅ готова <button class='gray' name='reset' value='{k}' formaction='sources/reset' "
                             f"title='Пересчитать первую сводку заново'>↺</button>")
                elif c["selected"]:
                    first = (f"<select name='days_{k}'>{opts(c['backfill_days'] or settings.default_backfill_days)}"
                             f"</select> ⏳ <button class='gray' name='reset' value='{k}' formaction='sources/reset' "
                             f"title='Начать первую сводку заново с первого дня'>↺</button>")
                else:
                    first = f"<select name='days_{k}'>{opts(settings.default_backfill_days)}</select>"
                title = e(c["title"])
                if c["topic_id"]:
                    title = "&nbsp;&nbsp;&nbsp;↳ " + e(c["title"].split(" / ", 1)[-1])
                elif c["is_forum"]:
                    title += (f" <button class='gray' name='chat' value='{c['chat_id']}' formaction='topics/refresh' "
                              f"title='Показать темы этой группы'>Темы</button>")
                parts.append(
                    f"<tr><td><input type='checkbox' name='sel_{k}' {'checked' if c['selected'] else ''}></td>"
                    f"<td>{title}</td><td class='muted'>{e(c['kind'])}</td>"
                    f"<td><input type='checkbox' name='read_{k}' {'checked' if c['mark_read'] else ''}></td>"
                    f"<td>{first}</td></tr>")
            parts.append("</table><button>Сохранить</button></form>")
            parts.append("<p class='muted'>Отметь чат целиком или отдельные темы (кнопка «Темы» у групп-форумов) — "
                         "у каждой темы свой дайджест. Ежедневная сводка за вчера приходит по всем отмеченным сразу; "
                         "кроме того, новые отмеченные встают в очередь на первую сводку: по одному дню, "
                         "от старого к вчерашнему (дни, уже присланные ежедневной сводкой, пропускаются). ↺ — пересчитать первую сводку заново (старые сообщения в канале "
                         "удали сам). «Помечать прочитанным» — только после успешной публикации и только до последнего "
                         "сообщения дня; упоминания (@) не снимаются.</p>")
        else:
            parts.append("<p>Список пуст — нажми «Обновить список из Telegram».</p>")

    # действия
    parts.append("<h2>Действия</h2><div>"
                 "<form style='display:inline' method='post' action='run/daily'><button>Сводка за вчера сейчас</button></form>"
                 "<form style='display:inline' method='post' action='run/bench'><button class='gray'>Тест скорости модели</button></form>"
                 "<form style='display:inline' method='post' action='run/cancel'><button class='gray'>Остановить</button></form>"
                 + ("<form style='display:inline' method='post' action='run/resume'>"
                    "<button>Продолжить первую сводку</button></form>" if digest.backfill_paused else "")
                 + "</div>")
    if digest.backfill_paused:
        parts.append("<p class='muted'>Первая сводка на паузе (кнопка «Остановить»): после перезапуска аддона "
                     "она сама не продолжится. Ежедневная сводка в обычное время приходит всё равно.</p>")
    picked = list(db.sources_with_messages()) if tg.authorized else []
    if picked:
        yesterday = (datetime.now(settings.tz).date() - timedelta(days=1)).isoformat()
        options = "".join(f"<option value='{e(c['key'])}'>{e(c['title'])}{'' if c['selected'] else ' (не выбран)'}"
                          f"</option>" for c in picked)
        try:
            installed = await llm.list_models()
        except Exception:  # noqa: BLE001
            installed = []
        mopts = f"<option value=''>{e(settings.model)} (из настроек)</option>" + "".join(
            f"<option value='{e(m)}'>{e(m)}</option>" for m in installed if m != settings.model)
        parts.append("<form method='post' action='run/day' style='margin-top:8px'>Дайджест за день: "
                     f"<select name='key'>{options}</select> "
                     f"<input type='date' name='day' value='{yesterday}' max='{yesterday}'> "
                     f"модель <select name='model'>{mopts}</select> "
                     "<button class='gray'>Сделать и отправить</button></form>")
    if ui_state["bench"]:
        b = ui_state["bench"]
        parts.append(f"<div class='card'>Тест {e(settings.model)}: чтение {b.get('prompt_tps')} ток/с, "
                     f"генерация {b.get('output_tps')} ток/с, загрузка модели {b.get('load_s')} с, "
                     f"всего {b.get('total_s')} с</div>")

    parts.append(await models_section())

    recent = db.query("SELECT kind, period_start, text, created_at FROM summaries ORDER BY id DESC LIMIT 5")
    if recent:
        parts.append("<h2>Последние дайджесты</h2>")
        for r in recent:
            # текст — наш собственный HTML (содержимое уже экранировано при сборке)
            body = r["text"].replace("\n", "<br>")
            parts.append(f"<details class='card'><summary>{e(r['period_start'])} · "
                         f"{e(r['kind'].split(':', 1)[-1])}</summary><div style='margin-top:8px'>{body}</div></details>")
    parts.append("<h2>Журнал</h2><div class='card'><pre>" + e("\n".join(digest.events) or "пусто") + "</pre></div>")
    parts.append("<p class='muted'>Обновить страницу, чтобы увидеть прогресс.</p></body></html>")
    return "".join(parts)


# ---------- вход ----------

@app.post("/login/phone")
async def login_phone(phone: str = Form(...)):
    try:
        await tg.send_code(phone.strip())
        ui_state["login_step"] = "code"
        return back("Код отправлен в Telegram")
    except Exception as ex:  # noqa: BLE001
        return back(f"Ошибка: {ex}")


@app.post("/login/code")
async def login_code(code: str = Form(...)):
    try:
        res = await tg.sign_in(code.strip())
        if res == "password_needed":
            ui_state["login_step"] = "password"
            return back("Нужен облачный пароль")
        await tg.refresh_dialogs()
        return back("Вход выполнен, список чатов загружен")
    except Exception as ex:  # noqa: BLE001
        return back(f"Ошибка: {ex}")


@app.post("/login/password")
async def login_password(password: str = Form(...)):
    try:
        await tg.sign_in_password(password)
        await tg.refresh_dialogs()
        return back("Вход выполнен, список чатов загружен")
    except Exception as ex:  # noqa: BLE001
        return back(f"Ошибка: {ex}")


# ---------- чаты ----------

@app.post("/chats/refresh")
async def chats_refresh():
    try:
        n = await tg.refresh_dialogs()
        return back(f"Найдено групп и каналов: {n}")
    except Exception as ex:  # noqa: BLE001
        return back(f"Ошибка: {ex}")


@app.post("/topics/refresh")
async def topics_refresh(chat: int = Form(...)):
    try:
        n = await tg.refresh_topics(chat)
        return back(f"Тем загружено: {n}")
    except Exception as ex:  # noqa: BLE001
        return back(f"Ошибка загрузки тем: {ex}")


@app.post("/sources/reset")
async def sources_reset(reset: str = Form(...)):
    if digest.lock.locked():
        return back("Сейчас идёт обработка — нажми «Остановить», дождись остановки и повтори")
    src = db.get_source(reset)
    if not src:
        return back("Источник не найден")
    digest.reset_backfill(reset)
    spawn(digest.run_pending_backfills())
    return back(f"«{src['title']}»: первая сводка начата заново с первого дня")


@app.post("/chats/save")
async def chats_save(request: Request):
    form = await request.form()
    newly = 0
    for c in db.list_sources():
        k = c["key"]
        sel = int(f"sel_{k}" in form)
        read = int(f"read_{k}" in form)
        days = c["backfill_days"]
        if sel and not c["backfilled"] and f"days_{k}" in form:
            days = int(form[f"days_{k}"])
            if not c["selected"]:
                newly += 1
        db.execute("UPDATE sources SET selected=?, mark_read=?, backfill_days=? WHERE key=?", (sel, read, days, k))
    if newly:
        digest.resume_backfill()  # новый чат — первая сводка начинается, даже если раньше была пауза
        busy = digest.lock.locked()
        spawn(digest.run_pending_backfills())
        return back(f"Сохранено. Первая сводка для новых ({newly}) "
                    + ("начнётся после текущей обработки" if busy else "запущена"))
    return back("Сохранено")


# ---------- действия ----------

@app.post("/run/daily")
async def run_daily():
    if digest.lock.locked():
        return back("Уже идёт обработка — дождись окончания")
    spawn(digest.run_daily())
    return back("Сводка за вчера запущена")


@app.post("/run/bench")
async def run_bench():
    if digest.lock.locked():
        return back("Сейчас идёт обработка — тест после неё")

    async def bench():
        async with digest.lock:
            digest.status = "тест модели"
            try:
                ui_state["bench"] = await llm.benchmark()
                digest.event(f"Тест {settings.model}: {ui_state['bench']}")
            except Exception as ex:  # noqa: BLE001
                digest.event(f"Тест модели: Ollama недоступна или ошибка: {ex}")
            finally:
                digest.status = "ожидание"

    spawn(bench())
    return back("Тест запущен — обнови страницу через минуту")


@app.post("/model/pull")
async def model_pull(name: str = Form(...)):
    name = name.strip()
    if not re.fullmatch(r"[A-Za-z0-9._:/-]{2,80}", name):
        return back("Неверное имя модели")
    if ui_state["pull"] and not ui_state["pull"].get("done"):
        return back("Уже идёт скачивание")
    ui_state["pull"] = {"name": name, "status": "запуск", "done": False}

    async def job():
        try:
            await llm.pull(name, ui_state["pull"])
            digest.event(f"Модель {name}: {ui_state['pull'].get('error') or 'скачана'}")
        except Exception as ex:  # noqa: BLE001
            ui_state["pull"].update(error=str(ex)[:300], done=True)

    spawn(job())
    return back(f"Скачиваю {name} — страница обновляется сама")


@app.post("/model/check")
async def model_check(name: str = Form(...), repeats: int = Form(3)):
    if digest.lock.locked() or ui_state["checking"]:
        return back("Сейчас идёт обработка — проверка после неё")
    ui_state["checking"] = True

    async def job():
        try:
            ui_state["check"] = await digest.check_model(name, max(1, min(5, repeats)))
        except Exception as ex:  # noqa: BLE001
            ui_state["check"] = {"model": name, "error": str(ex)[:300], "runs": []}
        finally:
            ui_state["checking"] = False

    spawn(job())
    return back(f"Проверяю {name} — страница обновляется сама")


@app.post("/run/day")
async def run_day(key: str = Form(...), day: str = Form(...), model: str = Form("")):
    if digest.lock.locked():
        return back("Сейчас идёт обработка — нажми «Остановить», дождись остановки и повтори")
    try:
        d = date.fromisoformat(day)
    except ValueError:
        return back("Неверная дата")
    model = model.strip() or None
    spawn(digest.run_day(key, d, model))
    return back(f"Дайджест за {d:%d.%m.%Y} запущен{' моделью ' + model if model else ''} — "
                "обнови страницу через несколько минут")


@app.post("/run/cancel")
async def run_cancel():
    digest.pause_backfill()
    return back("Остановка после текущего шага. Первая сводка на паузе до кнопки «Продолжить первую сводку»")


@app.post("/run/resume")
async def run_resume():
    digest.resume_backfill()
    busy = digest.lock.locked()
    spawn(digest.run_pending_backfills())
    return back("Первая сводка продолжится" + (" после текущей обработки" if busy else ""))


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8099, log_level="info")
