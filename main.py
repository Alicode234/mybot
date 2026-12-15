"""
قابلیت «چی از دستم رفت؟» برای گروه تلگرام — نسخه وبهوک مخصوص Render
======================================================================
- پیام‌های گروه رو ذخیره می‌کنه (وقتی ادمین فعالش کرده باشه)
- آخرین پیام دیده‌شده هر کاربر رو نگه می‌داره
- وقتی کاربر می‌نویسه «چی از دستم رفت؟» یا «خلاصه کن» یا دستور /missed رو می‌زنه،
  پیام‌های بعد از آخرین بازدیدش رو با مدل xKiro خلاصه می‌کنه
- اسم آدم‌ها توی خلاصه به‌صورت منشن واقعی و قابل‌کلیک میاد، با اسم پروفایلشون
- وبهوک: تلگرام آپدیت‌ها رو به POST /webhook می‌فرسته (بدون لانگ پولینگ)
- بیدار باش (keep-alive): هر KEEPALIVE_SECONDS ثانیه به /health خود سرویس پینگ می‌زنه
  تا سرویس رایگان Render نخوابه

متغیرهای محیطی (Environment Variables در Render):
    BOT_TOKEN            توکن ربات از BotFather (اجباری)
    XKIRO_API_KEY        کلید xKiro (اختیاری؛ بدون کلید خلاصه داخلی کار می‌کنه)
    XKIRO_BASE_URL       پیش‌فرض: https://api.xkiro.com/v1
    XKIRO_MODEL          پیش‌فرض: qwen/qwen3.7-plus:free
    WEBHOOK_SECRET       رمز وبهوک (اختیاری ولی توصیه می‌شه؛ فقط A-Z a-z 0-9 _ -)
    KEEPALIVE_SECONDS    فاصله پینگ بیدار باش، پیش‌فرض 240 (۴ دقیقه)؛ 0 یعنی خاموش
    PUBLIC_URL           آدرس عمومی سرویس؛ روی Render خودش از RENDER_EXTERNAL_URL پر می‌شه
    PORT                 روی Render خودش ست می‌شه
    DB_PATH              مسیر فایل دیتابیس، پیش‌فرض missed_bot.db
    BACKUP_CHAT_ID       آیدی کانال/پی‌وی بکاپ (اختیاری)؛ پیام‌ها دسته‌ای به‌صورت فایل JSONL اونجا فرستاده می‌شن
    OWNER_ID             آیدی عددی صاحب ربات (اختیاری)؛ فقط اون می‌تونه توی پی‌وی restore/export بزنه
    BACKUP_EVERY_N       هر چند پیام یه فایل بکاپ بفرسته، پیش‌فرض 20
    BACKUP_FLUSH_SECONDS حداکثر صبر برای پر شدن دسته، پیش‌فرض 60

اجرا:
    pip install -r requirements.txt
    BOT_TOKEN=... python main.py
"""

import asyncio
import collections
import html
import io
import json
import logging
import os
import re
import sqlite3
import urllib.error
import urllib.request
from datetime import datetime, timedelta

import aiohttp
from aiohttp import web
from telegram import Update
try:
    from telegram.error import TelegramBadRequest
except ImportError:  # python-telegram-bot نسخه ۲۰
    from telegram.error import BadRequest as TelegramBadRequest
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("missed_bot")

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
# روی Render متغیر RENDER_EXTERNAL_URL خودش ست می‌شه؛ دستی هم می‌تونی PUBLIC_URL بذاری
PUBLIC_URL = (
    os.getenv("PUBLIC_URL")
    or os.getenv("KEEPALIVE_URL")
    or os.getenv("RENDER_EXTERNAL_URL")
    or ""
).rstrip("/")
PORT = int(os.getenv("PORT", "10000"))
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
KEEPALIVE_SECONDS = int(os.getenv("KEEPALIVE_SECONDS", "240"))

XKIRO_API_KEY = os.getenv("XKIRO_API_KEY") or os.getenv("OPENAI_API_KEY") or ""
XKIRO_BASE_URL = os.getenv("XKIRO_BASE_URL", "https://api.xkiro.com/v1").rstrip("/")
XKIRO_MODEL = os.getenv("XKIRO_MODEL", "qwen/qwen3.7-plus:free")

DB_PATH = os.getenv("DB_PATH", "missed_bot.db")
# بکاپ JSONL به تلگرام: اگه BACKUP_CHAT_ID ست باشه، پیام‌ها دسته‌ای به‌صورت فایل .jsonl
# به اون کانال/پی‌وی فرستاده می‌شن تا با Redeploy روی Render رایگان پاک نشن.
BACKUP_CHAT_ID_RAW = os.getenv("BACKUP_CHAT_ID", "").strip()
try:
    BACKUP_CHAT_ID = int(BACKUP_CHAT_ID_RAW) if BACKUP_CHAT_ID_RAW else None
except ValueError:
    BACKUP_CHAT_ID = None
OWNER_ID_RAW = os.getenv("OWNER_ID", "").strip()
try:
    OWNER_ID = int(OWNER_ID_RAW) if OWNER_ID_RAW else None
except ValueError:
    OWNER_ID = None
BACKUP_EVERY_N = max(1, int(os.getenv("BACKUP_EVERY_N", "20")))
BACKUP_FLUSH_SECONDS = max(5, int(os.getenv("BACKUP_FLUSH_SECONDS", "60")))
MAX_MISSED = 200          # حداکثر پیام برای خلاصه
MAX_AGE_HOURS = 72        # فقط پیام‌های ۳ روز اخیر

TRIGGER_PHRASES = [
    "چی از دستم رفت",
    "خلاصه کن",
    "خلاصه چت",
    "خلاصه‌ی چت",
    "خلاصه ی چت",
]

STOPWORDS = {
    "و", "به", "از", "که", "این", "اون", "یه", "را", "رو", "با", "برای",
    "در", "بر", "هم", "همه", "من", "تو", "ما", "شما", "او", "چی", "چیه",
    "می", "میشه", "باشه", "هست", "نیست", "کرد", "کن", "گفت", "گفتم", "گفتن",
    "الان", "بعد", "قبل", "اگه", "اگر", "ولی", "اما", "چون", "پس", "دیگه",
    "خیلی", "همین", "همون", "اینو", "اونو", "ببین", "باش", "بود", "شد",
    "the", "a", "an", "to", "of", "and", "is", "in", "it", "you", "that",
}


# ---------------------------------------------------------------- دیتابیس
def init_db() -> None:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.executescript(
        """
        CREATE TABLE IF NOT EXISTS settings (
            chat_id INTEGER PRIMARY KEY,
            enabled INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            username TEXT,
            first_name TEXT,
            text TEXT NOT NULL,
            date TEXT NOT NULL,
            mentions TEXT DEFAULT '[]'
        );
        CREATE INDEX IF NOT EXISTS idx_messages_chat_id ON messages(chat_id, id);
        CREATE TABLE IF NOT EXISTS last_seen (
            chat_id INTEGER NOT NULL,
            user_id INTEGER NOT NULL,
            last_message_id INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (chat_id, user_id)
        );
        """
    )
    conn.commit()
    # مهاجرت دیتابیس‌های قدیمی: ستون mentions رو اگه نبود اضافه کن
    cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()]
    if "mentions" not in cols:
        conn.execute("ALTER TABLE messages ADD COLUMN mentions TEXT DEFAULT '[]'")
        conn.commit()
    conn.close()


def is_enabled(chat_id: int) -> bool:
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute(
        "SELECT enabled FROM settings WHERE chat_id = ?", (chat_id,)
    ).fetchone()
    conn.close()
    return bool(row and row[0])


def set_enabled(chat_id: int, enabled: bool) -> None:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO settings(chat_id, enabled) VALUES(?, ?) "
        "ON CONFLICT(chat_id) DO UPDATE SET enabled = excluded.enabled",
        (chat_id, 1 if enabled else 0),
    )
    conn.commit()
    conn.close()


def save_message(chat_id, user_id, username, first_name, text, date_iso, mentions=None) -> int:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.execute(
        "INSERT INTO messages(chat_id, user_id, username, first_name, text, date, mentions) "
        "VALUES(?,?,?,?,?,?,?)",
        (chat_id, user_id, username, first_name, text, date_iso, json.dumps(mentions or [], ensure_ascii=False)),
    )
    conn.commit()
    new_id = cur.lastrowid
    conn.close()
    return new_id


def get_last_seen(chat_id: int, user_id: int) -> int:
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute(
        "SELECT last_message_id FROM last_seen WHERE chat_id=? AND user_id=?",
        (chat_id, user_id),
    ).fetchone()
    conn.close()
    return row[0] if row else 0


def set_last_seen(chat_id: int, user_id: int, message_id: int) -> None:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO last_seen(chat_id, user_id, last_message_id) VALUES(?,?,?) "
        "ON CONFLICT(chat_id, user_id) DO UPDATE SET last_message_id=excluded.last_message_id",
        (chat_id, user_id, message_id),
    )
    conn.commit()
    conn.close()


def get_missed_messages(chat_id: int, user_id: int):
    """پیام‌های بعد از آخرین بازدید کاربر (بدون پیام‌های خودش)."""
    last_id = get_last_seen(chat_id, user_id)
    since = (datetime.utcnow() - timedelta(hours=MAX_AGE_HOURS)).isoformat()
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        """
        SELECT id, chat_id, user_id, username, first_name, text, date, mentions FROM messages
        WHERE chat_id = ? AND id > ? AND user_id != ? AND date >= ?
        ORDER BY id ASC
        LIMIT ?
        """,
        (chat_id, last_id, user_id, since, MAX_MISSED),
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def get_latest_message_id(chat_id: int) -> int:
    conn = sqlite3.connect(DB_PATH)
    row = conn.execute(
        "SELECT MAX(id) FROM messages WHERE chat_id = ?", (chat_id,)
    ).fetchone()
    conn.close()
    return row[0] or 0


def get_user_directory(chat_id: int):
    """دایرکتوری کاربران گروه از روی پیام‌های ذخیره‌شده: user_id -> {first_name, username}.

    اسم پروفایل (first_name) موقع ارسال پیام از خود تلگرام ذخیره شده؛ منشن‌های
    @یوزرنیم هم از همین دایرکتوری به user_id و اسم پروفایل وصل می‌شن.
    برمی‌گردونه: (directory, by_username)
    """
    directory: dict[int, dict] = {}
    by_username: dict[str, int] = {}
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT user_id, username, first_name FROM messages WHERE chat_id = ? ORDER BY id ASC",
        (chat_id,),
    ).fetchall()
    mention_rows = conn.execute(
        "SELECT mentions FROM messages WHERE chat_id = ?", (chat_id,)
    ).fetchall()
    conn.close()
    for r in rows:
        uid = r["user_id"]
        if uid:
            directory[uid] = {"first_name": r["first_name"], "username": r["username"]}
            if r["username"]:
                by_username[str(r["username"]).lower().lstrip("@")] = uid
    for r in mention_rows:
        for men in _parse_mentions(r["mentions"]):
            if not isinstance(men, dict):
                continue
            uid = men.get("user_id")
            if uid:
                cur = directory.get(uid, {})
                directory[uid] = {
                    "first_name": men.get("first_name") or cur.get("first_name"),
                    "username": men.get("username") or cur.get("username"),
                }
                uname = directory[uid]["username"]
                if uname:
                    by_username[str(uname).lower().lstrip("@")] = uid
    return directory, by_username


def prune_old_messages() -> None:
    """پیام‌های قدیمی‌تر از MAX_AGE_HOURS رو پاک می‌کنه تا دیتابیس باد نکنه."""
    cutoff = (datetime.utcnow() - timedelta(hours=MAX_AGE_HOURS)).isoformat()
    conn = sqlite3.connect(DB_PATH)
    conn.execute("DELETE FROM messages WHERE date < ?", (cutoff,))
    conn.commit()
    conn.close()


# ---------------------------------------------------------------- بکاپ JSONL به تلگرام
# پیام‌ها دسته‌ای به‌صورت فایل .jsonl (هر خط یه JSON) به BACKUP_CHAT_ID فرستاده می‌شن.
# اینطوری با Redeploy/Crash روی Render رایگان، دیتابیس SQLite پاک می‌شه ولی بکاپ‌ها توی تلگرام می‌مونن
# و با دستور /restore توی پی‌وی ربات برمی‌گردن.
_pending_backup: list[dict] = []
_backup_lock = asyncio.Lock()


async def _flush_backup(bot) -> None:
    if not BACKUP_CHAT_ID:
        return
    async with _backup_lock:
        if not _pending_backup:
            return
        batch = list(_pending_backup)
        _pending_backup.clear()
    lines = [json.dumps(r, ensure_ascii=False) for r in batch]
    content = "\n".join(lines).encode("utf-8")
    first_date = str(batch[0].get("date", ""))[:10] or "backup"
    filename = f"backup-{first_date}-{batch[0].get('id', 0)}-{batch[-1].get('id', 0)}.jsonl"
    caption = f"🗂 بکاپ خودکار — {len(batch)} رکورد ({filename})"
    try:
        await bot.send_document(
            chat_id=BACKUP_CHAT_ID,
            document=io.BytesIO(content),
            filename=filename,
            caption=caption,
        )
        log.info("[backup] %s رکورد به %s فرستاده شد", len(batch), BACKUP_CHAT_ID)
    except Exception as e:
        log.warning("[backup] ارسال بکاپ خطا داد، برمی‌گرده به صف: %r", e)
        async with _backup_lock:
            _pending_backup[:0] = batch


async def enqueue_backup(bot, record: dict) -> None:
    if not BACKUP_CHAT_ID:
        return
    async with _backup_lock:
        _pending_backup.append(record)
        should_flush = len(_pending_backup) >= BACKUP_EVERY_N
    if should_flush:
        asyncio.create_task(_flush_backup(bot))


async def _backup_worker(bot) -> None:
    """هر BACKUP_FLUSH_SECONDS ثانیه دسته نصفه رو هم می‌فرسته تا پیام آخری گم نشه."""
    while True:
        await asyncio.sleep(BACKUP_FLUSH_SECONDS)
        await _flush_backup(bot)


def _all_messages_as_jsonl() -> bytes:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    lines = []
    # اول تنظیمات گروه‌ها (روشن/خاموش) تا بعد از بازیابی لازم نباشه دوباره /enable_missed بزنی
    for r in conn.execute("SELECT chat_id, enabled FROM settings ORDER BY chat_id ASC").fetchall():
        lines.append(json.dumps({"type": "setting", "chat_id": r["chat_id"], "enabled": bool(r["enabled"])}, ensure_ascii=False))
    rows = conn.execute(
        "SELECT id, chat_id, user_id, username, first_name, text, date, mentions "
        "FROM messages ORDER BY id ASC"
    ).fetchall()
    conn.close()
    for r in rows:
        d = dict(r)
        try:
            d["mentions"] = json.loads(d.get("mentions") or "[]")
        except Exception:
            d["mentions"] = []
        d2 = {"type": "message"}
        d2.update(d)
        lines.append(json.dumps(d2, ensure_ascii=False))
    return "\n".join(lines).encode("utf-8")


def _restore_jsonl(data: bytes) -> tuple[int, int]:
    """فایل JSONL بکاپ رو برمی‌گردونه توی دیتابیس. برمی‌گردونه: (پیام‌های اضافه‌شده، رکورد تنظیمات)."""
    text = data.decode("utf-8", "ignore")
    added = 0
    settings_count = 0
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except Exception:
            continue
        if rec.get("type") == "setting" and rec.get("chat_id") is not None:
            cur.execute(
                "INSERT INTO settings(chat_id, enabled) VALUES(?, ?) "
                "ON CONFLICT(chat_id) DO UPDATE SET enabled=excluded.enabled",
                (rec["chat_id"], 1 if rec.get("enabled") else 0),
            )
            settings_count += 1
        elif rec.get("text") is not None and rec.get("chat_id") is not None:
            mentions = rec.get("mentions") or []
            if isinstance(mentions, str):
                mentions_str = mentions
            else:
                mentions_str = json.dumps(mentions, ensure_ascii=False)
            # اگه id رکورد توی دیتابیس جدید خالیه همون id رو نگه دار، وگرنه INSERT OR IGNORE ردش می‌کنه
            if rec.get("id"):
                cur.execute(
                    "INSERT OR IGNORE INTO messages(id, chat_id, user_id, username, first_name, text, date, mentions) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (rec["id"], rec["chat_id"], rec.get("user_id", 0), rec.get("username"),
                     rec.get("first_name"), rec["text"], rec.get("date", ""), mentions_str),
                )
            else:
                cur.execute(
                    "INSERT INTO messages(chat_id, user_id, username, first_name, text, date, mentions) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (rec["chat_id"], rec.get("user_id", 0), rec.get("username"),
                     rec.get("first_name"), rec["text"], rec.get("date", ""), mentions_str),
                )
            if cur.rowcount:
                added += 1
    conn.commit()
    conn.close()
    return added, settings_count


# ---------------------------------------------------------------- خلاصه‌سازی
def _sender_name(msg) -> str:
    if msg.get("first_name"):
        return msg["first_name"]
    if msg.get("username"):
        return "@" + msg["username"].lstrip("@")
    return "یکی از اعضا"


def _parse_mentions(raw) -> list:
    if isinstance(raw, list):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            v = json.loads(raw)
            return v if isinstance(v, list) else []
        except Exception:
            return []
    return []


def _mention_label(m) -> str:
    """برچسب خوانای منشن: اسم اگه باشه، وگرنه @یوزرنیم."""
    if isinstance(m, dict):
        if m.get("first_name"):
            return str(m["first_name"])
        if m.get("username"):
            return "@" + str(m["username"]).lstrip("@")
        if m.get("user_id"):
            return f"کاربر {m['user_id']}"
    return str(m)


def _mention_html(user_id, display_name, username=None) -> str:
    """منشن واقعی و قابل‌کلیک تلگرام: اسم پروفایل لینک می‌شه به tg://user?id=..."""
    name = html.escape(str(display_name)) if display_name else ""
    if user_id:
        return f'<a href="tg://user?id={user_id}">{name}</a>'
    if username:
        uname = str(username).lstrip("@")
        return f'<a href="https://t.me/{uname}">{name or html.escape("@" + uname)}</a>'
    return name


def _profile_name(directory, user_id, fallback=None) -> str:
    """اسم پروفایل کاربر از دایرکتوری؛ اگه نبود fallback یا «کاربر N»."""
    info = (directory or {}).get(user_id) or {}
    if info.get("first_name"):
        return str(info["first_name"])
    if fallback:
        return str(fallback)
    if info.get("username"):
        return "@" + str(info["username"]).lstrip("@")
    return f"کاربر {user_id}"


def _sender_html(m, directory=None) -> str:
    """فرستنده پیام به‌صورت منشن واقعی با اسم پروفایلش."""
    uid = m.get("user_id")
    name = _profile_name(directory, uid, fallback=_sender_name(m))
    return _mention_html(uid, name, username=m.get("username"))


def _mention_target_html(men, directory=None, by_username=None) -> str:
    """منشن‌شده رو به منشن واقعی تبدیل می‌کنه؛ @یوزرنیم رو از دایرکتوری به اسم پروفایل وصل می‌کنه."""
    if not isinstance(men, dict):
        return html.escape(str(men))
    uid = men.get("user_id")
    username = men.get("username")
    if not uid and username and by_username:
        uid = by_username.get(str(username).lower().lstrip("@"))
    if uid:
        name = _profile_name(directory, uid, fallback=men.get("first_name"))
        return _mention_html(uid, name, username=username)
    if username:
        uname = str(username).lstrip("@")
        return _mention_html(None, "@" + uname, username=uname)
    return html.escape(_mention_label(men))


def _linkify_names(text: str, directory=None, by_username=None) -> str:
    """اسم آدم‌ها و @یوزرنیم‌ها توی متن خلاصه رو به منشن واقعی تلگرام تبدیل می‌کنه.

    متن اول escape می‌شه (که HTML خراب نشه)، بعد هر اسم پروفایل/یوزرنیم با
    لینک tg://user?id=... جایگزین می‌شه. همه اسم‌ها توی یه regex واحد و
    از بلندترین به کوتاه‌ترین جایگزین می‌شن تا اسم کوتاه‌تر وسط اسم بلندتر نیفته
    و لینک توی لینک درست نشه.
    """
    if not text:
        return ""
    if not directory:
        return html.escape(text)
    link_by_needle: dict[str, str] = {}
    for uid, info in directory.items():
        if not uid:
            continue
        info = info or {}
        first = info.get("first_name")
        username = info.get("username")
        link = _mention_html(uid, _profile_name(directory, uid), username=username)
        needles = [first, ("@" + str(username).lstrip("@")) if username else None]
        for needle in needles:
            if not needle:
                continue
            needle = str(needle)
            if len(needle.strip()) < 2 or needle.lower() in STOPWORDS:
                continue
            link_by_needle.setdefault(needle, link)
    if not link_by_needle:
        return html.escape(text)
    needles_sorted = sorted(link_by_needle, key=len, reverse=True)
    pattern = r"(?<!\w)(?:" + "|".join(re.escape(html.escape(n)) for n in needles_sorted) + r")(?!\w)"

    def _repl(m):
        return link_by_needle.get(html.unescape(m.group(0)), m.group(0))

    return re.sub(pattern, _repl, html.escape(text))


def _transcript_line(m, directory=None, by_username=None) -> str:
    """یه خط از متن چت برای مدل: «الکس: سلام رایان» + منشن‌ها به‌صورت [منشن: رایان].

    اسم منشن‌شده از پروفایلش (دایرکتوری) میاد؛ منشن @یوزرنیم هم اگه کاربر
    قبلاً توی گروه پیام داده باشه به اسم پروفایلش وصل می‌شه.
    """
    mentions = _parse_mentions(m.get("mentions"))
    suffix = ""
    if mentions:
        labels = []
        for x in mentions:
            if isinstance(x, dict):
                uid = x.get("user_id")
                if not uid and x.get("username") and by_username:
                    uid = by_username.get(str(x["username"]).lower().lstrip("@"))
                labels.append(_profile_name(directory, uid, fallback=_mention_label(x)) if uid else _mention_label(x))
            else:
                labels.append(_mention_label(x))
        suffix = f" [منشن: {', '.join(labels)}]"
    return f"{_sender_name(m)}: {m['text']}{suffix}"


def summarize_with_llm(messages, directory=None, by_username=None) -> str | None:
    """با xKiro خلاصه هوشمند می‌سازه؛ اگه کلید نباشه یا خطا بده None برمی‌گردونه."""
    if not XKIRO_API_KEY:
        return None
    transcript = "\n".join(_transcript_line(m, directory, by_username) for m in messages)[:12000]
    payload = {
        "model": XKIRO_MODEL,
        "messages": [
            {
                "role": "system",
                "content": (
                    "تو خلاصه‌کننده چت گروهی فارسی هستی. "
                    "خلاصه‌ای کوتاه، دقیق و خوانا به فارسی بنویس: "
                    "موضوع‌های اصلی، تصمیم‌ها و سؤال‌های بی‌جواب. "
                    "حتماً با اسم آدم‌ها بنویس؛ مثلاً «الکس در مورد قهوه حرف زد و رایان در مورد ماشین». "
                    "اگه کسی کسی رو منشن کرده، اون رو هم با اسم بگو؛ مثلاً «الکس رایان رو منشن کرد و پرسید ماشینش چطوره». "
                    "منشن‌ها توی متن با برچسب [منشن: اسم] مشخصن. "
                    "اسم هر آدم رو دقیقاً همون‌طوری بنویس که توی متن اومده (اسم پروفایلش)، نه یوزرنیمش. "
                    "یوزرنیم رو فقط وقتی بیار که اسم واقعی طرف توی متن نیست."
                ),
            },
            {"role": "user", "content": transcript},
        ],
        "temperature": 0.3,
    }
    req = urllib.request.Request(
        f"{XKIRO_BASE_URL}/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {XKIRO_API_KEY}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=45) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        return data["choices"][0]["message"]["content"].strip()
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "ignore")[:300] if e.fp else ""
        log.warning("[xkiro] HTTP %s: %s", e.code, body)
        return None
    except Exception as e:
        log.warning("[xkiro] خطا: %r", e)
        return None


async def summarize_messages(messages, directory=None, by_username=None) -> str:
    if not messages:
        return "چیزی رو از دست ندادی ✅\nاز آخرین باری که توی گروه بودی پیام جدیدی نیومده."

    # فراخوانی شبکه‌ای رو توی ترد جدا اجرا می‌کنیم تا حلقه رویداد قفل نشه
    llm_text = await asyncio.to_thread(summarize_with_llm, messages, directory, by_username)
    if llm_text:
        linked = _linkify_names(llm_text, directory, by_username)
        return f"📋 خلاصه چت‌هایی که از دست دادی ({len(messages)} پیام):\n\n{linked}"

    # خلاصه داخلی (بدون نیاز به API)
    senders = collections.Counter(m.get("user_id") for m in messages)
    sample_by_uid = {}
    for m in messages:
        sample_by_uid.setdefault(m.get("user_id"), m)
    top_senders = ", ".join(
        f"{_sender_html(sample_by_uid[uid], directory)} ({n})"
        for uid, n in senders.most_common(3)
    )

    words = []
    for m in messages:
        words.extend(re.findall(r"[^\s\W_]{3,}", m["text"], flags=re.UNICODE))
    keywords = [
        w for w, _ in collections.Counter(
            w for w in words if w.lower() not in STOPWORDS
        ).most_common(8)
    ]

    questions = [
        m for m in messages if "؟" in m["text"] or "?" in m["text"]
    ][:3]
    long_msgs = sorted(messages, key=lambda m: len(m["text"]), reverse=True)[:3]

    lines = [f"📋 از وقتی نبودی {len(messages)} پیام اومده:", ""]
    lines.append(f"👥 فعال‌ترین‌ها: {top_senders}")
    if keywords:
        lines.append(f"🔑 موضوع‌های پرتکرار: {', '.join(keywords)}")

    if questions:
        lines.append("\n❓ سؤال‌های مطرح‌شده:")
        for m in questions:
            lines.append(f"• {_sender_html(m, directory)}: {html.escape(m['text'][:120])}")

    # منشن‌ها با اسم: «الکس رایان رو منشن کرد»
    mention_lines = []
    for m in messages:
        for men in _parse_mentions(m.get("mentions")):
            mention_lines.append(f"• {_sender_html(m, directory)} ← {_mention_target_html(men, directory, by_username)}: {html.escape(m['text'][:100])}")
    if mention_lines:
        lines.append("\n🔔 منشن‌ها:")
        lines.extend(mention_lines[:5])

    if len(messages) <= 15:
        lines.append("\n💬 متن پیام‌ها:")
        for m in messages:
            lines.append(f"• {_sender_html(m, directory)}: {html.escape(m['text'][:200])}")
    else:
        lines.append("\n📌 پیام‌های مهم‌تر:")
        for m in long_msgs:
            lines.append(f"• {_sender_html(m, directory)}: {html.escape(m['text'][:200])}")

    return "\n".join(lines)


# ---------------------------------------------------------------- هندلرها
async def is_admin(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    chat_id = update.effective_chat.id
    user_id = update.effective_user.id
    member = await context.bot.get_chat_member(chat_id, user_id)
    return member.status in ("administrator", "creator")


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private":
        await update.message.reply_text(
            "سلام 👋\n"
            "من ربات «چی از دستم رفت؟» هستم.\n"
            "توی گروه: /enable_missed رو بزن (فقط ادمین)، بعد هر وقت برگشتی بنویس «چی از دستم رفت؟».\n"
            "توی پی‌وی (فقط صاحب ربات):\n"
            "• /export — دانلود کل دیتابیس به‌صورت فایل JSONL\n"
            "• /restore — یه فایل بکاپ .jsonl بفرست تا برگرده توی دیتابیس\n"
            "• /backup_now — همین الان یه بکاپ از همه پیام‌ها بفرست به کانال بکاپ"
        )
        return
    await update.message.reply_text(
        "سلام 👋\n"
        "برای فعال‌کردن قابلیت «چی از دستم رفت؟» توی گروه، دستور /enable_missed رو بزن (فقط ادمین).\n"
        "بعدش هر وقت برگشتی بنویس: چی از دستم رفت؟"
    )


async def id_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """آیدی عددی چت و کاربر رو می‌گه؛ برای ست‌کردن BACKUP_CHAT_ID و OWNER_ID توی Render."""
    chat = update.effective_chat
    user = update.effective_user
    lines = [f"🆔 آیدی این چت: <code>{chat.id}</code>"]
    if user:
        lines.append(f"🆔 آیدی تو: <code>{user.id}</code>")
    if chat.type != "private":
        lines.append(
            "برای بکاپ: همین آیدی چت رو توی Render به‌عنوان BACKUP_CHAT_ID بذار "
            "(گروه خصوصی + ربات ادمین)."
        )
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


async def enable_missed(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private":
        await update.message.reply_text("این قابلیت فقط توی گروه کار می‌کنه.")
        return
    if not await is_admin(update, context):
        await update.message.reply_text("فقط ادمین گروه می‌تونه این قابلیت رو روشن کنه.")
        return
    set_enabled(update.effective_chat.id, True)
    # از همین لحظه به بعد پیام‌ها رو برای همه «دیده‌شده» حساب کن
    set_last_seen(
        update.effective_chat.id,
        update.effective_user.id,
        get_latest_message_id(update.effective_chat.id),
    )
    await update.message.reply_text(
        "✅ قابلیت «چی از دستم رفت؟» روشن شد.\n"
        "از حالا پیام‌ها ذخیره می‌شن؛ هرکی بنویسه «چی از دستم رفت؟» خلاصه‌ش رو می‌گیرم."
    )


async def disable_missed(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private":
        await update.message.reply_text("این قابلیت فقط توی گروه کار می‌کنه.")
        return
    if not await is_admin(update, context):
        await update.message.reply_text("فقط ادمین گروه می‌تونه این قابلیت رو خاموش کنه.")
        return
    set_enabled(update.effective_chat.id, False)
    await update.message.reply_text("🔕 قابلیت «چی از دستم رفت؟» خاموش شد.")


async def send_missed_summary(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    user_id = update.effective_user.id
    if not is_enabled(chat_id):
        await update.message.reply_text(
            "این قابلیت توی این گروه هنوز روشن نشده.\n"
            "ادمین می‌تونه با /enable_missed روشنش کنه."
        )
        return
    missed = get_missed_messages(chat_id, user_id)
    directory, by_username = get_user_directory(chat_id)
    # منشن‌های @یوزرنیم که کاربرشون توی دایرکتوری نیست رو از پروفایلش می‌گیریم
    unresolved = []
    for m in missed:
        for men in _parse_mentions(m.get("mentions")):
            if isinstance(men, dict) and men.get("username") and not men.get("user_id"):
                uname = str(men["username"]).lower().lstrip("@")
                if uname not in by_username and uname not in unresolved:
                    unresolved.append(uname)
    for uname in unresolved[:10]:
        try:
            chat = await context.bot.get_chat(f"@{uname}")
        except Exception:
            continue
        if chat and chat.id:
            directory[chat.id] = {"first_name": chat.first_name, "username": chat.username or uname}
            by_username[uname] = chat.id
    summary_text = await summarize_messages(missed, directory, by_username)
    try:
        await update.message.reply_text(summary_text, parse_mode="HTML")
    except TelegramBadRequest:
        # اگه HTML جایی خراب بود، متن ساده می‌فرستیم تا خلاصه حتماً برسه
        plain = re.sub(r"<[^>]+>", "", summary_text)
        await update.message.reply_text(plain)
    # بعد از خلاصه، همه پیام‌های فعلی رو «دیده‌شده» حساب کن
    set_last_seen(chat_id, user_id, get_latest_message_id(chat_id))


def _is_owner(update: Update) -> bool:
    if OWNER_ID is None:
        return False
    return update.effective_user and update.effective_user.id == OWNER_ID


async def export_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """توی پی‌وی: کل دیتابیس رو به‌صورت فایل JSONL می‌فرسته (فقط صاحب ربات)."""
    if update.effective_chat.type != "private":
        await update.message.reply_text("این دستور فقط توی پی‌وی ربات کار می‌کنه.")
        return
    if not _is_owner(update):
        await update.message.reply_text("فقط صاحب ربات می‌تونه خروجی بگیره.")
        return
    data = await asyncio.to_thread(_all_messages_as_jsonl)
    await update.message.reply_document(
        document=io.BytesIO(data),
        filename="missed-bot-export.jsonl",
        caption="🗂 خروجی کامل دیتابیس (JSONL)",
    )


async def backup_now_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """توی پی‌وی: همین الان یه بکاپ کامل به کانال بکاپ می‌فرسته (فقط صاحب ربات)."""
    if update.effective_chat.type != "private":
        await update.message.reply_text("این دستور فقط توی پی‌وی ربات کار می‌کنه.")
        return
    if not _is_owner(update):
        await update.message.reply_text("فقط صاحب ربات می‌تونه بکاپ بگیره.")
        return
    if not BACKUP_CHAT_ID:
        await update.message.reply_text("BACKUP_CHAT_ID ست نشده؛ اول توی Render تنظیمش کن.")
        return
    data = await asyncio.to_thread(_all_messages_as_jsonl)
    await context.bot.send_document(
        chat_id=BACKUP_CHAT_ID,
        document=io.BytesIO(data),
        filename="missed-bot-backup-full.jsonl",
        caption="🗂 بکاپ کامل دستی",
    )
    await update.message.reply_text("✅ بکاپ کامل فرستاده شد به کانال بکاپ.")


async def restore_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """توی پی‌وی: فایل بکاپ .jsonl رو که همراه دستور فرستادی برمی‌گردونه توی دیتابیس."""
    if update.effective_chat.type != "private":
        await update.message.reply_text("این دستور فقط توی پی‌وی ربات کار می‌کنه.")
        return
    if not _is_owner(update):
        await update.message.reply_text("فقط صاحب ربات می‌تونه بازیابی کنه.")
        return
    doc = update.message.document if update.message else None
    if not doc:
        await update.message.reply_text(
            "یه فایل بکاپ .jsonl رو به‌همراه دستور /restore بفرست تا برگردونمش توی دیتابیس."
        )
        return
    try:
        tg_file = await doc.get_file()
        data = bytes(await tg_file.download_as_bytearray())
    except Exception as e:
        await update.message.reply_text(f"دانلود فایل نشد: {e}")
        return
    added, settings_count = await asyncio.to_thread(_restore_jsonl, data)
    await update.message.reply_text(
        f"✅ بازیابی تموم شد: {added} پیام و {settings_count} تنظیم برگشت توی دیتابیس."
    )


async def on_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg or not msg.text:
        return
    chat = update.effective_chat
    user = update.effective_user
    if chat.type == "private":
        return
    if not is_enabled(chat.id):
        return

    text = msg.text.strip()
    date_iso = msg.date.replace(tzinfo=None).isoformat() if msg.date else datetime.utcnow().isoformat()

    # استخراج منشن‌ها با اسم: text_mention (منشن بدون یوزرنیم) و mention (@یوزرنیم)
    mentions = []
    for ent in (msg.entities or []):
        if ent.type == "text_mention" and ent.user:
            mentions.append({
                "user_id": ent.user.id,
                "username": ent.user.username,
                "first_name": ent.user.first_name,
            })
        elif ent.type == "mention":
            uname = text[ent.offset:ent.offset + ent.length].lstrip("@")
            mentions.append({"username": uname})

    # اول ببین پیام تریگر خلاصه‌ست یا نه (قبل از آپدیت last_seen)
    is_trigger = any(p in text for p in TRIGGER_PHRASES)
    bot_mentioned = context.bot.username and f"@{context.bot.username}" in text
    if bot_mentioned and "خلاصه" in text:
        is_trigger = True

    new_id = save_message(chat.id, user.id, user.username, user.first_name, text, date_iso, mentions)

    # بکاپ JSONL: رکورد رو بذار توی صف تا دسته‌ای به کانال بکاپ بره
    record = {
        "type": "message",
        "id": new_id,
        "chat_id": chat.id,
        "user_id": user.id,
        "username": user.username,
        "first_name": user.first_name,
        "text": text,
        "date": date_iso,
        "mentions": mentions,
    }
    await enqueue_backup(context.bot, record)

    if is_trigger:
        await send_missed_summary(update, context)
        return

    # پیام عادی: برای فرستنده‌اش «دیده‌شده» حساب می‌شه
    set_last_seen(chat.id, user.id, new_id)


# ---------------------------------------------------------------- بیدار باش
async def keep_alive():
    """هر KEEPALIVE_SECONDS ثانیه به /health خود سرویس پینگ می‌زنه تا Render نخوابه."""
    if not PUBLIC_URL:
        log.warning("RENDER_EXTERNAL_URL/KEEPALIVE_URL تنظیم نیست؛ پینگ غیرفعال.")
        return
    if KEEPALIVE_SECONDS <= 0:
        log.info("[keepalive] خاموش است (KEEPALIVE_SECONDS=0).")
        return
    await asyncio.sleep(60)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=25)) as s:
        while True:
            try:
                async with s.get(PUBLIC_URL + "/health") as r:
                    log.info("[keepalive] %s -> %s", PUBLIC_URL, r.status)
                prune_old_messages()
            except Exception as e:
                log.warning("[keepalive] خطا: %r", e)
            await asyncio.sleep(KEEPALIVE_SECONDS)


# ---------------------------------------------------------------- سرور وبهوک
async def health(request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "service": "missed-bot"})


async def index(request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "service": "missed-bot", "health": "/health"})


def create_web_app(ptb_app: Application) -> web.Application:
    async def webhook_handler(request: web.Request) -> web.Response:
        if WEBHOOK_SECRET and request.headers.get("X-Telegram-Bot-Api-Secret-Token") != WEBHOOK_SECRET:
            return web.json_response({"ok": False}, status=403)
        try:
            data = await request.json()
        except Exception:
            return web.json_response({"ok": False, "error": "bad json"}, status=400)
        update = Update.de_json(data, ptb_app.bot)
        await ptb_app.process_update(update)
        return web.json_response({"ok": True})

    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/health", health)
    app.router.add_post("/webhook", webhook_handler)
    return app


async def set_webhook(bot) -> None:
    if not PUBLIC_URL:
        log.warning("PUBLIC_URL/RENDER_EXTERNAL_URL تنظیم نیست؛ وبهوک ست نشد.")
        return
    secret = None
    if WEBHOOK_SECRET:
        if re.fullmatch(r"[A-Za-z0-9_-]{1,256}", WEBHOOK_SECRET):
            secret = WEBHOOK_SECRET
        else:
            log.warning("WEBHOOK_SECRET فرمت درست ندارد (فقط A-Z a-z 0-9 _ -)؛ بدون رمز ست می‌شود.")
    url = PUBLIC_URL + "/webhook"
    await bot.set_webhook(
        url=url,
        secret_token=secret,
        drop_pending_updates=True,
        allowed_updates=["message"],
    )
    log.info("Webhook set: %s", url)


# ---------------------------------------------------------------- اجرا
async def main_async() -> None:
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN رو ست کن:  BOT_TOKEN=... python main.py")
    init_db()
    ptb_app = Application.builder().token(BOT_TOKEN).build()

    ptb_app.add_handler(CommandHandler("start", start))
    ptb_app.add_handler(CommandHandler("id", id_cmd))
    ptb_app.add_handler(CommandHandler("enable_missed", enable_missed))
    ptb_app.add_handler(CommandHandler("disable_missed", disable_missed))
    ptb_app.add_handler(CommandHandler("missed", send_missed_summary))
    ptb_app.add_handler(CommandHandler("chi_az_dastam_raft", send_missed_summary))
    ptb_app.add_handler(CommandHandler("export", export_cmd))
    ptb_app.add_handler(CommandHandler("backup_now", backup_now_cmd))
    ptb_app.add_handler(CommandHandler("restore", restore_cmd))
    ptb_app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_message))

    await ptb_app.initialize()
    await ptb_app.start()

    runner = None
    keep_task = None
    backup_task = None
    try:
        await set_webhook(ptb_app.bot)
        keep_task = asyncio.create_task(keep_alive())
        if BACKUP_CHAT_ID:
            backup_task = asyncio.create_task(_backup_worker(ptb_app.bot))
            log.info("[backup] فعال است؛ مقصد %s، هر %s پیام یا %s ثانیه", BACKUP_CHAT_ID, BACKUP_EVERY_N, BACKUP_FLUSH_SECONDS)

        runner = web.AppRunner(create_web_app(ptb_app))
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", PORT).start()
        log.info("Server listening on 0.0.0.0:%s (webhook mode)", PORT)

        await asyncio.Event().wait()  # تا وقتی پروسس رو متوقف کنی همین‌جا می‌مونه
    finally:
        if backup_task:
            backup_task.cancel()
        if keep_task:
            keep_task.cancel()
        if runner:
            await runner.cleanup()
        await ptb_app.stop()
        await ptb_app.shutdown()


def main() -> None:
    asyncio.run(main_async())


if __name__ == "__main__":
    main()
