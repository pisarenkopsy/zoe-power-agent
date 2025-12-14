import os
import re
import hashlib
import requests
from bs4 import BeautifulSoup
from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import Application, CommandHandler, ContextTypes

from apscheduler.schedulers.asyncio import AsyncIOScheduler

TZ = ZoneInfo("Europe/Kyiv")

# Источник (официальный канал, где публикуют ГПВ текстом)
CHANNEL_URL = os.getenv("CHANNEL_URL", "https://t.me/s/Zaporizhzhyaoblenergo_news")

# Очереди по умолчанию (можно переопределить env QUEUES="4.2,5.1")
DEFAULT_QUEUES = os.getenv("QUEUES", "4.2,5.1")
TARGET_QUEUES = {q.strip() for q in DEFAULT_QUEUES.split(",") if q.strip()}

BOT_TOKEN = os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")  # можно не указывать — бот покажет твой chat_id в /start
CHECK_INTERVAL_MIN = int(os.getenv("CHECK_INTERVAL_MIN", "30"))
ONLY_ON_CHANGE = os.getenv("ONLY_ON_CHANGE", "1") == "1"  # 1 = слать только если изменения

UA_MONTHS = {
    "січня": 1, "лютого": 2, "березня": 3, "квітня": 4, "травня": 5, "червня": 6,
    "липня": 7, "серпня": 8, "вересня": 9, "жовтня": 10, "листопада": 11, "грудня": 12,
}

# Память последней версии (для режима "только при изменениях")
_last_hash = None
_last_day = None


def fetch_html(url: str) -> str:
    r = requests.get(url, timeout=25, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    return r.text


def parse_latest_gpv_post(html: str) -> tuple[str, str]:
    """
    Возвращает (text, raw_date_str) для самого свежего поста с ГПВ/графиком.
    raw_date_str может быть типа '09 грудня' или '' если не нашли.
    """
    soup = BeautifulSoup(html, "html.parser")
    posts = soup.select(".tgme_widget_message_text")

    # от новых к старым
    for post in reversed(posts):
        text = post.get_text("\n", strip=True)

        # маркеры постов с графиками
        if ("ГПВ" not in text) and ("ГРАФІК ПОГОДИННИХ" not in text) and ("ОНОВЛЕНО" not in text):
            continue

        # вытащить дату вида "09 грудня"
        m = re.search(
            r"(\d{1,2})\s+(січня|лютого|березня|квітня|травня|червня|липня|серпня|вересня|жовтня|листопада|грудня)",
            text,
            re.IGNORECASE
        )
        raw_date = m.group(0).lower() if m else ""
        return text, raw_date

    return "", ""


def parse_raw_date_to_date(raw_date: str, now: datetime):
    """
    raw_date типа '09 грудня'. Год берём текущий.
    Если даты нет — считаем, что график на сегодня.
    """
    if not raw_date:
        return now.date()
    parts = raw_date.split()
    day = int(parts[0])
    month = UA_MONTHS.get(parts[1], now.month)
    return now.replace(month=month, day=day).date()


def parse_schedule_for_queues(text: str, queues: set[str]) -> dict[str, list[tuple[str, str]]]:
    """
    Ищем строки формата:
      4.2: 01:30 – 06:30, 10:30 – 15:30, 19:30 – 24:00
    """
    out = {q: [] for q in queues}

    for line in text.splitlines():
        # Иногда пишут "Черга 4.2:" — поддержим оба варианта
        m = re.match(r"^\s*(?:Черга\s+)?(\d\.\d)\s*:\s*(.+)$", line, re.IGNORECASE)
        if not m:
            continue

        q = m.group(1)
        if q not in queues:
            continue

        tail = m.group(2).strip()

        # Вытаскиваем интервалы (учитываем разные тире)
        intervals = re.findall(r"(\d{2}:\d{2})\s*[–-]\s*(\d{2}:\d{2}|24:00)", tail)
        out[q] = [(a, b) for a, b in intervals]

    return out


def next_outage(schedule: list[tuple[str, str]], day_date, now: datetime):
    """Ближайшее будущее окно отключения (start_dt, end_dt) или None."""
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


def format_report(day_date, schedules: dict[str, list[tuple[str, str]]], now: datetime) -> str:
    queues_sorted = sorted(schedules.keys(), key=lambda x: (int(x.split(".")[0]), int(x.split(".")[1])))
    lines = [f"⚡ <b>ГПВ</b> на <b>{day_date.strftime('%d.%m.%Y')}</b> (очереди: {', '.join(queues_sorted)})"]

    for q in queues_sorted:
        intervals = schedules.get(q, [])
        lines.append(f"\n<b>Очередь {q}:</b>")
        if not intervals:
            lines.append("  ✅ данных по отключениям не найдено в посте")
            continue

        for a, b in intervals:
            lines.append(f"  ❌ {a}–{b}")

        nxt = next_outage(intervals, day_date, now)
        if nxt:
            start_dt, _ = nxt
            mins = minutes_until(start_dt, now)
            lines.append(f"  ⏳ до ближайшего отключения: <b>{mins} мин</b> (в {start_dt.strftime('%H:%M')})")
        else:
            lines.append("  ✅ ближайших будущих отключений сегодня не осталось")

    lines.append(f"\n🕒 проверено: {now.strftime('%H:%M:%S')} (Europe/Kyiv)")
    return "\n".join(lines)


def compute_state_hash(day_date, schedules: dict[str, list[tuple[str, str]]]) -> str:
    payload = f"{day_date.isoformat()}|" + "|".join(
        f"{q}=" + ",".join([f"{a}-{b}" for a, b in schedules[q]]) for q in sorted(schedules.keys())
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


async def build_report() -> tuple[str, bool]:
    """
    Возвращает (html_report, changed_flag).
    """
    global _last_hash, _last_day

    now = datetime.now(TZ)
    html = fetch_html(CHANNEL_URL)
    post_text, raw_date = parse_latest_gpv_post(html)
    if not post_text:
        return "Не нашёл свежий пост с ГПВ/графиком в источнике.", True

    day_date = parse_raw_date_to_date(raw_date, now)
    schedules = parse_schedule_for_queues(post_text, TARGET_QUEUES)

    report = format_report(day_date, schedules, now)
    new_hash = compute_state_hash(day_date, schedules)

    changed = (new_hash != _last_hash) or (_last_day != day_date)
    _last_hash, _last_day = new_hash, day_date

    return report, changed


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    await update.message.reply_text(
        "Я агент ГПВ.\n\n"
        f"Твой chat_id: {chat_id}\n"
        f"Очереди: {', '.join(sorted(TARGET_QUEUES))}\n\n"
        "Команды:\n"
        "/g — показать график сейчас\n"
        "/id — показать chat_id\n"
    )


async def cmd_id(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(f"chat_id: {update.effective_chat.id}")


async def cmd_g(update: Update, context: ContextTypes.DEFAULT_TYPE):
    report, _ = await build_report()
    await update.message.reply_text(report, parse_mode=ParseMode.HTML, disable_web_page_preview=True)


async def scheduled_job(app: Application):
    """
    Периодическая проверка и отправка в чат.
    """
    global CHAT_ID
    if not CHAT_ID:
        # Если chat_id не задан — некуда слать. Бот покажет его в /start.
        return

    report, changed = await build_report()
    if ONLY_ON_CHANGE and not changed:
        return

    await app.bot.send_message(
        chat_id=int(CHAT_ID),
        text=report,
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )


def main():
    if not BOT_TOKEN:
        raise RuntimeError("Не задан BOT_TOKEN (переменная окружения).")

    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("id", cmd_id))
    app.add_handler(CommandHandler("g", cmd_g))

    scheduler = AsyncIOScheduler(timezone=str(TZ))
    scheduler.add_job(lambda: scheduled_job(app), "interval", minutes=CHECK_INTERVAL_MIN)
    scheduler.start()

    app.run_polling(close_loop=False)


if __name__ == "__main__":
    main()
