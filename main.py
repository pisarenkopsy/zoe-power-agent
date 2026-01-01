import os
import re
import time as time_mod
import hashlib
import requests
from bs4 import BeautifulSoup
from dataclasses import dataclass, field
from datetime import datetime, timedelta, time
from zoneinfo import ZoneInfo

from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import Application, CommandHandler, ContextTypes

from apscheduler.schedulers.asyncio import AsyncIOScheduler


# =========================
# CONFIG
# =========================

TZ = ZoneInfo("Europe/Kyiv")

# Primary source
ZOE_URL = os.getenv(
    "ZOE_URL",
    "https://www.zoe.com.ua/%D0%B3%D1%80%D0%B0%D1%84%D1%96%D0%BA%D0%B8-%D0%BF%D0%BE%D0%B3%D0%BE%D0%B4%D0%B8%D0%BD%D0%BD%D0%B8%D1%85-%D1%81%D1%82%D0%B0%D0%B1%D1%96%D0%BB%D1%96%D0%B7%D0%B0%D1%86%D1%96%D0%B9%D0%BD%D0%B8%D1%85/"
)

# Fallback source
CHANNEL_URL = os.getenv(
    "CHANNEL_URL",
    "https://t.me/s/Zaporizhzhyaoblenergo_news"
)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()

# Defaults (can be overridden by commands per-chat)
DEFAULT_QUEUES = os.getenv("QUEUES", "4.2,5.1").strip()
DEFAULT_INTERVAL_MIN = int(os.getenv("CHECK_INTERVAL_MIN", "30"))
ONLY_ON_CHANGE = os.getenv("ONLY_ON_CHANGE", "1").strip() == "1"

# ZOE request behavior
ZOE_RETRIES = int(os.getenv("ZOE_RETRIES", "3"))
ZOE_TIMEOUT = int(os.getenv("ZOE_TIMEOUT", "25"))

# Telegram scan behavior
TG_MAX_SCAN_POSTS = int(os.getenv("TG_MAX_SCAN_POSTS", "60"))  # how many recent posts to scan backward
TG_TARGET_COLLECTED = int(os.getenv("TG_TARGET_COLLECTED", "8"))  # stop earlier if already collected enough relevant posts

UA_MONTHS = {
    "січня": 1, "лютого": 2, "березня": 3, "квітня": 4, "травня": 5, "червня": 6,
    "липня": 7, "серпня": 8, "вересня": 9, "жовтня": 10, "листопада": 11, "грудня": 12,
}

DATE_RE = re.compile(
    r"(\d{1,2})\s+(січня|лютого|березня|квітня|травня|червня|липня|серпня|вересня|жовтня|листопада|грудня)",
    re.IGNORECASE
)


# =========================
# STATE (in-memory)
# =========================

@dataclass
class ChatSettings:
    queues: set[str] = field(default_factory=set)
    paused: bool = False


settings_by_chat: dict[int, ChatSettings] = {}
last_hash_by_chat: dict[int, str] = {}

current_interval_min: int = DEFAULT_INTERVAL_MIN
scheduler: AsyncIOScheduler | None = None

# debug info (last run)
last_debug_info: dict = {}


# =========================
# Helpers
# =========================

def parse_queues_str(s: str) -> set[str]:
    parts = re.split(r"[\s,;]+", s.strip())
    queues = set()
    for p in parts:
        if re.fullmatch(r"\d\.\d", p):
            queues.add(p)
    return queues


DEFAULT_QUEUE_SET = parse_queues_str(DEFAULT_QUEUES) or {"4.2", "5.1"}


def fetch_html(url: str, timeout: int = 25) -> str:
    r = requests.get(
        url,
        timeout=timeout,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept-Language": "uk-UA,uk;q=0.9,en;q=0.8",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        },
    )
    r.raise_for_status()
    return r.text


def fetch_html_with_retries(url: str, retries: int, timeout: int) -> str:
    last_err = None
    for i in range(retries):
        try:
            return fetch_html(url, timeout=timeout)
        except Exception as e:
            last_err = e
            time_mod.sleep(0.6 + 0.9 * i)
    raise last_err


# =========================
# Multi-day segmentation by UA dates
# =========================

def find_all_ua_dates_with_pos(text: str):
    out = []
    for m in DATE_RE.finditer(text):
        out.append((m.start(), m.group(0).lower()))
    return out


def raw_ua_date_to_date(raw_date: str, now: datetime):
    parts = raw_date.split()
    day = int(parts[0])
    month = UA_MONTHS.get(parts[1], now.month)
    return now.replace(month=month, day=day).date()


def split_text_by_dates(text: str) -> dict[str, str]:
    dates = find_all_ua_dates_with_pos(text)
    if not dates:
        return {}
    segments = {}
    for i, (pos, raw) in enumerate(dates):
        start = pos
        end = dates[i + 1][0] if i + 1 < len(dates) else len(text)
        segments[raw] = text[start:end]
    return segments


# =========================
# Schedule parsing
# =========================

def parse_schedule_for_queues(text: str, queues: set[str]) -> dict[str, list[tuple[str, str]]]:
    """
    Supports:
      - "4.2: 15:30 – 19:00"
      - multiple queues in one line/paragraph
      - "Черги 4.2, 5.1: не задіяні" -> empty intervals for these queues
    """
    # Normalize spaces/dashes
    norm = text.replace("\u00A0", " ")  # NBSP -> space
    norm = norm.replace("—", "–")       # em dash -> en dash

    # Split paragraphs where "4.2: ... 5.1: ..." appears in one line
    norm = re.sub(r"\s+(?=\d\.\d\s*:)", "\n", norm)

    # Handle "Черги 4.2, 5.1: не задіяні/не задіяна"
    m = re.search(r"Черги\s+([0-9\.\s,]+)\s*:\s*(не\s+задіяні|не\s+задіяна)", norm, re.IGNORECASE)
    if m:
        qs_raw = m.group(1)
        status = m.group(2).lower()
        found_qs = set(re.findall(r"\d\.\d", qs_raw))
        for q in (found_qs & queues):
            norm += f"\n{q}: {status}"

    out = {q: [] for q in queues}

    for line in norm.splitlines():
        line = line.strip()
        if not line:
            continue

        m = re.match(r"^(?:Черга\s+)?(\d\.\d)\s*:\s*(.+)$", line, re.IGNORECASE)
        if not m:
            continue

        q = m.group(1)
        if q not in queues:
            continue

        tail = m.group(2).strip().rstrip(".;")

        if re.search(r"не\s+задія", tail, re.IGNORECASE):
            out[q] = []
            continue

        intervals = re.findall(r"(\d{2}:\d{2})\s*[–-]\s*(\d{2}:\d{2}|24:00)", tail)
        out[q] = [(a, b) for a, b in intervals]

    return out


def parse_multi_day_schedules(full_text: str, now: datetime, queues: set[str]) -> dict:
    """
    Returns dict[date] -> schedules_for_queues
    If no explicit date headers in the text, assumes "today".
    """
    result: dict = {}
    segments = split_text_by_dates(full_text)

    if segments:
        for raw, segment_text in segments.items():
            d = raw_ua_date_to_date(raw, now)
            schedules = parse_schedule_for_queues(segment_text, queues)
            result[d] = schedules
        return result

    # No dates in the text -> treat as today
    result[now.date()] = parse_schedule_for_queues(full_text, queues)
    return result


def has_any_intervals(schedules: dict[str, list[tuple[str, str]]]) -> bool:
    return any(len(v) > 0 for v in schedules.values())


# =========================
# Time helpers
# =========================

def next_outage(schedule: list[tuple[str, str]], day_date, now: datetime):
    windows = []
    for s, e in schedule:
        sh, sm = map(int, s.split(":"))
        start_dt = datetime.combine(day_date, time(sh, sm), tzinfo=TZ)

        if e == "24:00":
            end_dt = datetime.combine(day_date, time(0, 0), tzinfo=TZ) + timedelta(days=1)
        else:
            eh, em = map(int, e.split(":"))
            end_dt = datetime.combine(day_date, time(eh, em), tzinfo=TZ)

        windows.append((start_dt, end_dt))

    future = [(a, b) for a, b in windows if a > now]
    return min(future, key=lambda x: x[0]) if future else None


def minutes_until(dt: datetime, now: datetime) -> int:
    return max(0, int((dt - now).total_seconds() // 60))


# =========================
# Source extraction
# =========================

def get_text_from_zoe_html(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")
    return soup.get_text("\n", strip=True)


def looks_like_gpv(text: str) -> bool:
    t = text.lower()
    if "гпв" in t or "графік погодинних" in t or "графiк погодинних" in t or "оновлено" in t:
        return True
    if re.search(r"\b\d\.\d\s*:", text):  # "4.2:" lines
        return True
    if "черги" in t and re.search(r"\b\d\.\d\b", text):
        return True
    return False


def get_text_from_telegram_channel(html: str, now: datetime, queues: set[str]) -> str:
    """
    Scan recent posts backward; collect only GPV-like posts.
    Stop early when we already have "today" (and optionally "tomorrow") with intervals,
    or if collected enough relevant posts.
    """
    soup = BeautifulSoup(html, "html.parser")
    posts = soup.select(".tgme_widget_message_text")

    today = now.date()
    tomorrow = today + timedelta(days=1)

    checked = 0
    collected = []

    # We scan last TG_MAX_SCAN_POSTS posts (or fewer if channel is short)
    slice_posts = posts[-TG_MAX_SCAN_POSTS:] if len(posts) > TG_MAX_SCAN_POSTS else posts

    for post in reversed(slice_posts):
        checked += 1
        text = post.get_text("\n", strip=True)
        if not text:
            continue
        if not looks_like_gpv(text):
            continue

        collected.append(text)

        joined = "\n\n".join(collected)
        per_day = parse_multi_day_schedules(joined, now, queues)

        ok_today = (today in per_day) and has_any_intervals(per_day[today])
        ok_tom = (tomorrow in per_day) and has_any_intervals(per_day[tomorrow])

        # Save debug snapshot
        last_debug_info["telegram"] = {
            "checked_posts": checked,
            "collected_posts": len(collected),
            "ok_today": ok_today,
            "ok_tomorrow": ok_tom,
            "text_preview": joined[:1200],
        }

        # Stop conditions:
        # - got today with intervals (tomorrow optional)
        # - or already collected enough relevant posts
        if ok_today and (ok_tom or True):
            return joined

        if len(collected) >= TG_TARGET_COLLECTED and (ok_today or ok_tom):
            return joined

    joined = "\n\n".join(collected)
    last_debug_info["telegram"] = {
        "checked_posts": checked,
        "collected_posts": len(collected),
        "ok_today": False,
        "ok_tomorrow": False,
        "text_preview": joined[:1200],
    }
    return joined


def build_from_sources(now: datetime, queues: set[str]) -> tuple[dict, str]:
    """
    Return (per_day_schedules, source_name)
    """
    today = now.date()

    # ---- Try ZOE first ----
    last_debug_info["zoe"] = {}
    try:
        # Use explicit requests.get for better debug of status/url
        r = requests.get(
            ZOE_URL,
            timeout=ZOE_TIMEOUT,
            headers={
                "User-Agent": "Mozilla/5.0",
                "Accept-Language": "uk-UA,uk;q=0.9,en;q=0.8",
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Referer": "https://www.zoe.com.ua/",
            },
            allow_redirects=True,
        )
        last_debug_info["zoe"]["status"] = r.status_code
        last_debug_info["zoe"]["final_url"] = r.url
        last_debug_info["zoe"]["html_head"] = (r.text[:500]).replace("\n", " ")

        if r.status_code == 200 and r.text:
            zoe_text = get_text_from_zoe_html(r.text)
            last_debug_info["zoe"]["text_preview"] = zoe_text[:1200]

            per_day = parse_multi_day_schedules(zoe_text, now, queues)

            # Consider ZOE "valid" if today exists and has intervals
            if today in per_day and has_any_intervals(per_day[today]):
                last_debug_info["source_used"] = "ZOE"
                return per_day, "ZOE"

            # If ZOE opened but doesn't contain parsable intervals for today, we'll fallback
            last_debug_info["zoe"]["reason"] = "opened_but_no_intervals_for_today"
        else:
            last_debug_info["zoe"]["reason"] = "non_200_or_empty"

    except Exception as e:
        last_debug_info["zoe"]["error"] = repr(e)
        last_debug_info["zoe"]["reason"] = "exception"

    # ---- Fallback to Telegram ----
    tg_html = fetch_html(CHANNEL_URL, timeout=25)
    tg_text = get_text_from_telegram_channel(tg_html, now, queues)
    per_day = parse_multi_day_schedules(tg_text, now, queues)
    last_debug_info["source_used"] = "Telegram (fallback)"
    return per_day, "Telegram (fallback)"


# =========================
# Hashing & reporting
# =========================

def schedules_hash_for_days(per_day: dict, today, tomorrow, queues: set[str]) -> str:
    """
    Hash today + (tomorrow only if there are real intervals)
    """
    def norm(day):
        schedules = per_day.get(day)
        if schedules is None:
            schedules = {q: [] for q in queues}

        items = []
        for q in sorted(queues, key=lambda x: (int(x.split(".")[0]), int(x.split(".")[1]))):
            intervals = schedules.get(q, [])
            items.append(q + "=" + ",".join([f"{a}-{b}" for a, b in intervals]))

        return day.isoformat() + "|" + "|".join(items)

    payload = norm(today)

    tom_sched = per_day.get(tomorrow)
    if tom_sched is not None and has_any_intervals(tom_sched):
        payload += "||" + norm(tomorrow)

    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def format_report(now: datetime, per_day: dict, source_name: str, queues: set[str]) -> str:
    today = now.date()
    tomorrow = today + timedelta(days=1)

    lines = [f"🔎 Джерело: <b>{source_name}</b>"]

    queues_sorted = sorted(queues, key=lambda x: (int(x.split(".")[0]), int(x.split(".")[1])))

    def block(day_date, title, countdown: bool):
        schedules = per_day.get(day_date)
        if schedules is None:
            return

        # Tomorrow only if there are real intervals
        if day_date == tomorrow and not has_any_intervals(schedules):
            return

        lines.append(f"\n⚡ <b>{title}</b> — <b>{day_date.strftime('%d.%m.%Y')}</b>")

        for q in queues_sorted:
            intervals = schedules.get(q, [])
            lines.append(f"\n<b>Черга {q}:</b>")

            if not intervals:
                lines.append("  ✅ відключень не знайдено")
                continue

            for a, b in intervals:
                lines.append(f"  ❌ {a}–{b}")

            if countdown:
                nxt = next_outage(intervals, day_date, now)
                if nxt:
                    start_dt, _ = nxt
                    mins = minutes_until(start_dt, now)
                    lines.append(f"  ⏳ до найближчого відключення: <b>{mins} хв</b> (о {start_dt.strftime('%H:%M')})")
                else:
                    lines.append("  ✅ найближчих майбутніх відключень сьогодні не лишилось")

    # Today block
    block(today, "ГПВ на сьогодні", countdown=True)
    # Tomorrow block (if exists with intervals)
    block(tomorrow, "ГПВ на завтра (якщо вже опубліковано)", countdown=False)

    lines.append(f"\n🕒 перевірено: {now.strftime('%H:%M:%S')} (Europe/Kyiv)")
    return "\n".join(lines)


# =========================
# Telegram Commands
# =========================

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if chat_id not in settings_by_chat:
        settings_by_chat[chat_id] = ChatSettings(queues=set(DEFAULT_QUEUE_SET), paused=False)

    st = settings_by_chat[chat_id]
    await update.message.reply_text(
        "Я агент ГПВ.\n"
        "Працюю так: <b>ZOE (site-first)</b> → <b>Telegram (fallback)</b>\n\n"
        f"chat_id: <code>{chat_id}</code>\n"
        f"Черги: <b>{', '.join(sorted(st.queues))}</b>\n"
        f"Автоінтервал: <b>{current_interval_min} хв</b>\n"
        f"Режим: <b>{'лише при змінах' if ONLY_ON_CHANGE else 'кожного разу'}</b>\n\n"
        "Команди:\n"
        "/g — графік зараз\n"
        "/status — статус\n"
        "/queues 4.2,5.1 — змінити черги\n"
        "/interval 60 — інтервал (хв)\n"
        "/pause — пауза для цього чату\n"
        "/resume — відновити\n"
        "/debug — діагностика\n"
        "/id — chat_id\n",
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True
    )


async def cmd_id(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(f"chat_id: {update.effective_chat.id}")


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    st = settings_by_chat.get(chat_id)
    if not st:
        await update.message.reply_text("Спочатку зроби /start 🙂")
        return

    await update.message.reply_text(
        f"📌 <b>Статус</b>\n"
        f"chat_id: <code>{chat_id}</code>\n"
        f"Черги: <b>{', '.join(sorted(st.queues))}</b>\n"
        f"Пауза: <b>{'так' if st.paused else 'ні'}</b>\n"
        f"Автоінтервал: <b>{current_interval_min} хв</b>\n"
        f"Режим: <b>{'лише при змінах' if ONLY_ON_CHANGE else 'кожного разу'}</b>\n"
        f"ZOE retries/timeout: <b>{ZOE_RETRIES}/{ZOE_TIMEOUT}s</b>\n"
        f"TG scan/collect: <b>{TG_MAX_SCAN_POSTS}/{TG_TARGET_COLLECTED}</b>\n",
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True
    )


async def cmd_g(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    st = settings_by_chat.get(chat_id)
    if not st:
        settings_by_chat[chat_id] = ChatSettings(queues=set(DEFAULT_QUEUE_SET), paused=False)
        st = settings_by_chat[chat_id]

    now = datetime.now(TZ)
    per_day, source = build_from_sources(now, st.queues)
    report = format_report(now, per_day, source, st.queues)

    await update.message.reply_text(report, parse_mode=ParseMode.HTML, disable_web_page_preview=True)


async def cmd_pause(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    st = settings_by_chat.get(chat_id)
    if not st:
        await update.message.reply_text("Спочатку зроби /start 🙂")
        return
    st.paused = True
    await update.message.reply_text("⏸ Автооновлення для цього чату поставлено на паузу.")


async def cmd_resume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    st = settings_by_chat.get(chat_id)
    if not st:
        await update.message.reply_text("Спочатку зроби /start 🙂")
        return
    st.paused = False
    await update.message.reply_text("▶️ Автооновлення для цього чату відновлено.")


async def cmd_queues(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    st = settings_by_chat.get(chat_id)
    if not st:
        await update.message.reply_text("Спочатку зроби /start 🙂")
        return

    arg = " ".join(context.args).strip()
    if not arg:
        await update.message.reply_text(
            f"Поточні черги: {', '.join(sorted(st.queues))}\n"
            f"Формат: /queues 4.2,5.1"
        )
        return

    new_q = parse_queues_str(arg)
    if not new_q:
        await update.message.reply_text("Не бачу черг у форматі X.Y. Приклад: /queues 4.2,5.1")
        return

    st.queues = new_q
    last_hash_by_chat.pop(chat_id, None)  # force next auto update for this chat
    await update.message.reply_text(f"✅ Ок. Тепер черги: {', '.join(sorted(st.queues))}")


def reschedule_interval(new_interval: int):
    global current_interval_min, scheduler
    current_interval_min = new_interval
    if scheduler is None:
        return
    try:
        scheduler.reschedule_job("gpv_job", trigger="interval", minutes=current_interval_min)
    except Exception:
        pass


async def cmd_interval(update: Update, context: ContextTypes.DEFAULT_TYPE):
    arg = context.args[0].strip() if context.args else ""
    if not arg.isdigit():
        await update.message.reply_text("Формат: /interval 30 (хв). Приклад: /interval 60")
        return

    new_interval = int(arg)
    if new_interval < 1 or new_interval > 360:
        await update.message.reply_text("Інтервал має бути від 1 до 360 хв.")
        return

    reschedule_interval(new_interval)
    await update.message.reply_text(f"✅ Інтервал автооновлення тепер: {current_interval_min} хв.")


async def cmd_debug(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    st = settings_by_chat.get(chat_id)
    queues = st.queues if st else DEFAULT_QUEUE_SET

    now = datetime.now(TZ)
    today = now.date()
    tomorrow = today + timedelta(days=1)

    per_day, source = build_from_sources(now, queues)

    today_ok = (today in per_day) and has_any_intervals(per_day[today])
    tom_ok = (tomorrow in per_day) and has_any_intervals(per_day[tomorrow])

    zoe = last_debug_info.get("zoe", {})
    tg = last_debug_info.get("telegram", {})

    preview = ""
    if source == "ZOE":
        preview = zoe.get("text_preview", "") or zoe.get("html_head", "")
    else:
        preview = tg.get("text_preview", "")

    # keep message short enough for Telegram
    preview = (preview or "")[:900]

    lines = [
        "🛠 <b>DEBUG</b>",
        "",
        f"Джерело використано: <b>{source}</b>",
        f"Черги: <b>{', '.join(sorted(queues))}</b>",
        "",
        f"Сьогодні ({today.strftime('%d.%m.%Y')}): {'✅' if today_ok else '❌'}",
        f"Завтра ({tomorrow.strftime('%d.%m.%Y')}): {'✅' if tom_ok else '❌'}",
        "",
        "<b>ZOE</b>:",
        f"status: <b>{zoe.get('status','?')}</b>",
        f"final_url: <code>{str(zoe.get('final_url',''))[:120]}</code>",
    ]
    if "error" in zoe:
        lines.append(f"error: <code>{str(zoe.get('error'))[:160]}</code>")
    if "reason" in zoe:
        lines.append(f"reason: <code>{str(zoe.get('reason'))[:160]}</code>")

    lines.extend([
        "",
        "<b>Telegram</b>:",
        f"checked_posts: <b>{tg.get('checked_posts','?')}</b>",
        f"collected_posts: <b>{tg.get('collected_posts','?')}</b>",
        "",
        "<b>Фрагмент тексту (preview)</b>:",
        f"<pre>{preview}</pre>",
        "",
        f"🕒 Час: {now.strftime('%H:%M:%S')} (Europe/Kyiv)"
    ])

    await update.message.reply_text(
        "\n".join(lines),
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True
    )


# =========================
# Scheduled job
# =========================

async def scheduled_job(app: Application):
    """
    Runs every N minutes and sends updates to chats that:
    - have /start settings
    - are not paused
    - and changed (if ONLY_ON_CHANGE=1)
    """
    if not settings_by_chat:
        return

    now = datetime.now(TZ)
    today = now.date()
    tomorrow = today + timedelta(days=1)

    # Group chats by identical queue sets to minimize fetches
    groups: dict[tuple[str, ...], list[int]] = {}
    for chat_id, st in settings_by_chat.items():
        if st.paused:
            continue
        key = tuple(sorted(st.queues))
        groups.setdefault(key, []).append(chat_id)

    for queues_tuple, chat_ids in groups.items():
        queues = set(queues_tuple)

        per_day, source = build_from_sources(now, queues)
        report = format_report(now, per_day, source, queues)
        state_hash = schedules_hash_for_days(per_day, today, tomorrow, queues)

        for chat_id in chat_ids:
            prev = last_hash_by_chat.get(chat_id)
            changed = (prev != state_hash)

            if ONLY_ON_CHANGE and not changed:
                continue

            try:
                await app.bot.send_message(
                    chat_id=chat_id,
                    text=report,
                    parse_mode=ParseMode.HTML,
                    disable_web_page_preview=True,
                )
                last_hash_by_chat[chat_id] = state_hash
            except Exception:
                continue


# =========================
# Main
# =========================

def main():
    global scheduler, current_interval_min

    if not BOT_TOKEN:
        raise RuntimeError("Не задано BOT_TOKEN (Variables).")

    current_interval_min = DEFAULT_INTERVAL_MIN

    app = Application.builder().token(BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("id", cmd_id))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("g", cmd_g))
    app.add_handler(CommandHandler("pause", cmd_pause))
    app.add_handler(CommandHandler("resume", cmd_resume))
    app.add_handler(CommandHandler("queues", cmd_queues))
    app.add_handler(CommandHandler("interval", cmd_interval))
    app.add_handler(CommandHandler("debug", cmd_debug))

    scheduler = AsyncIOScheduler(timezone=str(TZ))
    scheduler.add_job(
        scheduled_job,
        "interval",
        minutes=current_interval_min,
        args=[app],
        id="gpv_job",
        replace_existing=True,
        coalesce=True,
        max_instances=1,
    )
    scheduler.start()

    app.run_polling(close_loop=False)


if __name__ == "__main__":
    main()
