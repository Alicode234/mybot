# -*- coding: utf-8 -*-
"""
ترکیبی مکس‌روبیکا (یک پروسه، دو بخش کاملاً مستقل):
  ۱) سلف روبیکا  : ساعت (HH:MM) و تاریخ شمسی (YYYY/MM/DD) روی موسیقی پروفایل، هر دقیقه
  ۲) بات روبیکا: /start + دو دکمه شیشه‌ای (تاریخ / ساعت) با پیام زنده  (وبهوک)
  ۳) کیپ‌الایو  : هر ۱۰ دقیقه یک درخواست به آدرس وبهوک خودِ پروژه (رندر رایگان نخوابد)

متغیرهای محیطی (Environment در رندر):
  BOT_TOKEN             توکن بات روبیکا                 (الزامی)
  RUBIKA_STRING_SESSION   استرینگ‌سشن اکانت روبیکا            (برای بخش سلف)
  RUBIKA_PASSWORD         رمز استرینگ‌سشن، اگر گذاشتی      (اختیاری)
  TRACK_INDEX           شماره موسیقی در پلی‌لیست، از ۰    (پیش‌فرض ۰)
  WEBHOOK_URL           آدرس عمومی سرویس؛ در رندر خودکار از RENDER_EXTERNAL_URL پر می‌شود
  WEBHOOK_PATH          مسیر وبهوک (پیش‌فرض /wk)
  PORT                  رندر خودش می‌گذارد
  KEEPALIVE_SECONDS     پیش‌فرض 600
"""
import asyncio
import logging
import os
import time
from collections import OrderedDict
from datetime import datetime, timedelta, timezone

import aiohttp
from aiohttp import web
from maxrubika import Bot, Messenger
from maxrubika.bot.exceptions import InvalidToken

try:
    from zoneinfo import ZoneInfo
    TZ = ZoneInfo("Asia/Tehran")
except Exception:  # ایران ساعت تابستانی ندارد؛ آفست ثابت ۳:۳۰+
    TZ = timezone(timedelta(hours=3, minutes=30))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("clock")
# کتابخانه کلید سشن را در سطح INFO چاپ می‌کند؛ پس ساکتش کن
logging.getLogger("maxrubika").setLevel(logging.WARNING)
logging.getLogger("aiohttp.access").setLevel(logging.WARNING)

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
RUBIKA_STRING_SESSION = os.getenv("RUBIKA_STRING_SESSION", "")
RUBIKA_PASSWORD = os.getenv("RUBIKA_PASSWORD") or None
TRACK_INDEX = int(os.getenv("TRACK_INDEX", "0"))
PORT = int(os.getenv("PORT", "8080"))
WEBHOOK_PATH = os.getenv("WEBHOOK_PATH", "/wk")
WEBHOOK_BASE = (os.getenv("WEBHOOK_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").rstrip("/")
KEEPALIVE_SECONDS = int(os.getenv("KEEPALIVE_SECONDS", "600"))
MAX_LIVE = int(os.getenv("MAX_LIVE", "100"))  # سقف پیام‌های زنده هم‌زمان


# ───────────────────────── ابزار زمان و تقویم شمسی ─────────────────────────
def now_tehran() -> datetime:
    return datetime.now(TZ)


def gregorian_to_jalali(gy: int, gm: int, gd: int):
    g_d_m = (0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334)
    if gy > 1600:
        jy, gy = 979, gy - 1600
    else:
        jy, gy = 0, gy - 621
    gy2 = gy + 1 if gm > 2 else gy
    days = (365 * gy + (gy2 + 3) // 4 - (gy2 + 99) // 100 + (gy2 + 399) // 400
            - 80 + gd + g_d_m[gm - 1])
    jy += 33 * (days // 12053)
    days %= 12053
    jy += 4 * (days // 1461)
    days %= 1461
    if days > 365:
        jy += (days - 1) // 365
        days = (days - 1) % 365
    if days < 186:
        jm, jd = 1 + days // 31, 1 + days % 31
    else:
        jm, jd = 7 + (days - 186) // 30, 1 + (days - 186) % 30
    return jy, jm, jd


MONTHS = ("فروردین", "اردیبهشت", "خرداد", "تیر", "مرداد", "شهریور",
          "مهر", "آبان", "آذر", "دی", "بهمن", "اسفند")
WEEKDAYS = ("دوشنبه", "سه‌شنبه", "چهارشنبه", "پنجشنبه", "جمعه", "شنبه", "یکشنبه")  # weekday(): دوشنبه=0


def jalali_str(dt: datetime) -> str:
    jy, jm, jd = gregorian_to_jalali(dt.year, dt.month, dt.day)
    return f"{jy:04d}/{jm:02d}/{jd:02d}"


def seconds_to_next(period: float, offset: float = 0.3) -> float:
    """فاصله تا مرز بعدیِ period ثانیه (بر اساس ساعت دیواری، نه شمارنده)؛ مقاوم در برابر نوسان."""
    return period - (time.time() % period) + offset


# ═════════════════════════════ بخش ۱: سلف روبیکا ═════════════════════════════
_TRACK_KEYS = ("file_id", "dc_id", "access_hash_rec", "mime", "file_name", "size",
               "type", "time", "music_performer", "width", "height", "is_spoil", "is_round")
_REQUIRED = ("file_id", "dc_id", "access_hash_rec", "mime", "size")


def collect_tracks(node, out=None):
    """هر دیکشنری که file_id و access_hash_rec دارد یک موسیقی است."""
    out = [] if out is None else out
    if isinstance(node, dict):
        if "file_id" in node and "access_hash_rec" in node:
            out.append(node)
        else:
            for v in node.values():
                collect_tracks(v, out)
    elif isinstance(node, (list, tuple)):
        for v in node:
            collect_tracks(v, out)
    return out


def normalize_track(t: dict) -> dict:
    miss = [k for k in _REQUIRED if k not in t]
    if miss:
        raise ValueError(f"فیلدهای لازم موسیقی پیدا نشد: {miss}")
    item = {k: t[k] for k in _TRACK_KEYS if k in t}
    item.setdefault("type", "Music")
    item.setdefault("time", 1)
    item.setdefault("width", 0)
    item.setdefault("height", 0)
    item.setdefault("is_spoil", False)
    item.setdefault("is_round", False)
    item.setdefault("file_name", "")
    item.setdefault("music_performer", "")
    return item


class ProfileClock:
    def __init__(self):
        self.client = None
        self.tracks = []
        self.target_file_id = None
        self.last = None

    async def _connect(self):
        self.client = Messenger(string_session=RUBIKA_STRING_SESSION, password=RUBIKA_PASSWORD, show_welcome=False)
        await self.client.start()
        log.info("[self] به روبیکا وصل شد")

    async def _load(self):
        res = await self.client.get_saved_music_playlist("me")
        data = res.to_dict() if hasattr(res, "to_dict") else res
        tracks = [normalize_track(t) for t in collect_tracks(data)]
        if not tracks:
            raise RuntimeError("پلی‌لیست پروفایل خالی است؛ اول یک موسیقی در پروفایل آپلود کن.")
        idx = TRACK_INDEX if TRACK_INDEX < len(tracks) else 0
        if self.target_file_id:  # اگر ترتیب عوض شده بود، همان موسیقی قبلی را پیدا کن
            for i, t in enumerate(tracks):
                if t["file_id"] == self.target_file_id:
                    idx = i
                    break
        self.target_file_id = tracks[idx]["file_id"]
        self.tracks = tracks
        log.info("[self] %d موسیقی در پلی‌لیست؛ هدف: شماره %d", len(tracks), idx)

    async def _push(self, name: str, performer: str):
        payload = []
        for t in self.tracks:
            item = dict(t)
            if item["file_id"] == self.target_file_id:
                item["file_name"] = name
                item["music_performer"] = performer
            payload.append(item)
        # نکته: این متد کل پلی‌لیست را جایگزین می‌کند، پس بقیهٔ موسیقی‌ها هم همراه فرستاده می‌شوند.
        await self.client.set_saved_music_playlist(file_inlines=payload)
        for t in self.tracks:
            if t["file_id"] == self.target_file_id:
                t["file_name"], t["music_performer"] = name, performer

    async def run(self):
        backoff = 5
        while True:
            try:
                if self.client is None:
                    await self._connect()
                if not self.tracks:
                    await self._load()
                while True:
                    now = now_tehran()
                    cur = (now.strftime("%H:%M"), jalali_str(now))
                    if cur != self.last:
                        await self._push(*cur)
                        self.last = cur
                        log.info("[self] آپدیت شد: %s | %s", *cur)
                    backoff = 5
                    await asyncio.sleep(seconds_to_next(60))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.error("[self] خطا: %r — تلاش دوباره تا %ds دیگر", e, backoff)
                self.tracks = []  # دفعهٔ بعد پلی‌لیست از نو خوانده می‌شود
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 120)


# ═════════════════════════════ بخش ۲: بات روبیکا ═════════════════════════════
if not Bot.TOKEN_PATTERN.match(BOT_TOKEN.strip()):
    # بدون این چک، کتابخانه روی سرور منتظر ورودی کنسول می‌ماند و پروژه بالا نمی‌آید
    raise SystemExit("BOT_TOKEN تنظیم نشده یا فرمتش اشتباه است.")
bot = Bot(BOT_TOKEN.strip(), show_welcome=False)

KEYPAD = [[("📅 تاریخ", "date"), ("⏰ ساعت", "time")]]
WELCOME = "👋 خوش آمدید!\n\nیکی از گزینه‌ها را انتخاب کنید:"


def render(mode: str) -> str:
    now = now_tehran()
    if mode == "time":
        return f"⏰ ساعت (به وقت ایران)\n\n{now:%H:%M:%S}"
    jy, jm, jd = gregorian_to_jalali(now.year, now.month, now.day)
    return (f"📅 تاریخ امروز\n\n{WEEKDAYS[now.weekday()]} {jd} {MONTHS[jm - 1]} {jy}\n"
            f"{jy:04d}/{jm:02d}/{jd:02d}")


# (chat_id, message_id) -> (mode, task)
live: "OrderedDict[tuple, tuple]" = OrderedDict()


async def live_loop(chat_id: str, message_id: str, mode: str):
    last, fails = None, 0
    try:
        while True:
            text = render(mode)
            if text != last:
                try:
                    await bot.edit_message(chat_id, message_id, text)
                    last, fails = text, 0
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    fails += 1
                    log.warning("[bot] ویرایش ناموفق (%d): %r", fails, e)
                    if fails >= 8:  # مثلاً پیام پاک شده
                        return
                    await asyncio.sleep(min(2 * fails, 10))
                    continue
            # ساعت: هر ثانیه | تاریخ: تا نیمه‌شب (حداکثر ۳۰ ثانیه برای ایمنی)
            await asyncio.sleep(seconds_to_next(1, 0.05) if mode == "time" else min(seconds_to_next(30), 30))
    finally:
        key = (chat_id, message_id)
        cur = live.get(key)
        if cur and cur[1] is asyncio.current_task():
            live.pop(key, None)


@bot.on_command("start")
async def on_start(bot, event):
    await bot.send_message(chat_id=event.chat_id, text=WELCOME, inline_keypad=KEYPAD)


@bot.on_callback()
async def on_button(bot, event):
    mode = event.button_id
    if mode not in ("date", "time"):
        return
    key = (event.chat_id, str(event.message_id))
    old = live.get(key)
    if old and old[0] == mode and not old[1].done():
        return  # همین حالت از قبل زنده است
    if old:
        old[1].cancel()
    while len(live) >= MAX_LIVE:  # قدیمی‌ترین را آزاد کن
        _, (_, t) = live.popitem(last=False)
        t.cancel()
    task = asyncio.create_task(live_loop(key[0], key[1], mode))
    live[key] = (mode, task)


# ═════════════════════════════ بخش ۳: کیپ‌الایو ═════════════════════════════
async def keep_alive(url: str):
    await asyncio.sleep(60)
    timeout = aiohttp.ClientTimeout(total=25)
    async with aiohttp.ClientSession(timeout=timeout) as s:
        while True:
            try:
                # POST خالی به همان آدرس وبهوک؛ هندلر وبهوک آن را بی‌اثر می‌پذیرد (OK)
                async with s.post(url, json={"keepalive": True}) as r:
                    log.info("[keepalive] %s -> %s", url, r.status)
            except Exception as e:
                log.warning("[keepalive] خطا: %r", e)
            await asyncio.sleep(KEEPALIVE_SECONDS)



# ═══════════ وبهوک: اول سرور بالا می‌آید، بعد ثبت در روبیکا (با تلاش مجدد) ═══════════
_SUBS = ("", "/receiveUpdate", "/receiveInlineMessage", "/receiveQuery", "/getSelectionItem", "/searchSelectionItems")
_TYPES = ("ReceiveUpdate", "ReceiveInlineMessage", "ReceiveQuery", "GetSelectionItem", "SearchSelectionItems")


async def register_endpoints(full_url: str):
    pending, delay = list(_TYPES), 5
    while pending:
        for t in list(pending):
            try:
                await bot.update_bot_endpoints(full_url, t)
                pending.remove(t)
                log.info("[webhook] ثبت شد: %s -> %s", t, full_url)
            except InvalidToken:
                raise
            except Exception as e:
                log.warning("[webhook] ثبت %s روی %s ناموفق: %r", t, full_url, e)
        if pending:
            await asyncio.sleep(delay)
            delay = min(delay * 2, 120)


async def run_webhook():
    base = WEBHOOK_PATH.rstrip("/")
    app = web.Application()
    for sub in _SUBS:
        app.router.add_post(f"{base}{sub}", bot._handle_webhook)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    log.info("[webhook] سرور روی پورت %s بالا آمد", PORT)
    await bot._registry.fire_startup()
    reg = asyncio.create_task(register_endpoints(WEBHOOK_BASE + base))
    try:
        await asyncio.Event().wait()
    finally:
        reg.cancel()
        await runner.cleanup()
        await bot._registry.fire_shutdown()
        await bot.close()

# ═════════════════════════════════ اجرا ═════════════════════════════════
async def main():
    if not WEBHOOK_BASE:
        raise SystemExit("WEBHOOK_URL (یا RENDER_EXTERNAL_URL) تنظیم نشده است.")

    tasks = []
    if RUBIKA_STRING_SESSION:
        tasks.append(asyncio.create_task(ProfileClock().run()))
    else:
        log.warning("RUBIKA_STRING_SESSION خالی است؛ بخش سلف اجرا نمی‌شود.")
    tasks.append(asyncio.create_task(keep_alive(WEBHOOK_BASE + WEBHOOK_PATH)))

    try:
        await run_webhook()
    finally:
        for t in tasks:
            t.cancel()
        for _, t in list(live.values()):
            t.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
