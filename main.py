# -*- coding: utf-8 -*-
"""
سلف تلگرام (Telethon) برای رندر رایگان
  ۱) تقلید فعالیت پیوی (تایپ، ضبط ویس، آپلود و ...)
  ۲) فرمت خودکار پیام‌های خروجی (بولد، نقل‌قول و ...)
  ۳) پنل مدیریت داخل Saved Messages (دستورهای .panel / .fmt / .mirror / .tag)
  ۴) بیدار نگه داشتن رندر (سرور کوچک + پینگ هر ۱۰ دقیقه)

قابلیت تگ (.tag):
  .tag                 ← همهٔ فرستنده‌های امروزِ گروه فعلی را تگ می‌کند (پیام دستور حذف می‌شود)
  .tag listen          ← از این لحظه هر پیامِ گروه را ذخیره می‌کند تا با .tag تگ شوند
  .tag('19:20')        ← فقط کسانی که از آن ساعتِ امروز پیام داده‌اند تگ می‌شوند
  .tag off / .tag clear / .tag list
  لیست ذخیره‌شده‌ها داخل یک پیام #selftag در Saved Messages است (حافظهٔ رندر لازم ندارد).
  تگ‌شدن فقط با منشنِ قابل‌کلیک انجام می‌شود (حذف خودکار پیام‌های قدیمی‌تر از ۷ روز).


متغیرهای محیطی:
  TG_API_ID, TG_API_HASH   از my.telegram.org
  TG_STRING_SESSION        خروجی get_session.py   (محرمانه!)
  PORT                     رندر خودش می‌گذارد
  RENDER_EXTERNAL_URL      رندر خودش می‌گذارد (یا KEEPALIVE_URL)
  KEEPALIVE_SECONDS        پیش‌فرض 600
تنظیمات پنل داخل خود Saved Messages ذخیره می‌شود (با ری‌استارت رندر از بین نمی‌رود).
"""
import asyncio
import copy
import json
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone

import aiohttp
from aiohttp import web
from telethon import TelegramClient, errors, events, functions, types
from telethon.sessions import StringSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("telethon").setLevel(logging.WARNING)
logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
log = logging.getLogger("self")

API_ID = int(os.getenv("TG_API_ID", "0") or 0)
API_HASH = os.getenv("TG_API_HASH", "")
STRING_SESSION = os.getenv("TG_STRING_SESSION", "")
PORT = int(os.getenv("PORT", "8080"))
PUBLIC_URL = (os.getenv("KEEPALIVE_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").rstrip("/")
KEEPALIVE_SECONDS = int(os.getenv("KEEPALIVE_SECONDS", "600"))

# ───────────────────────────── تنظیمات ─────────────────────────────
CFG_TAG = "#selfcfg"
TAG_TAG = "#selftag"
TAG_TTL_DAYS = 7          # پیام‌های قدیمی‌تر از این از لیست تگ پاک می‌شوند
TAG_MAX_USERS = 180       # سقف تعداد تگ در یک پیام
FMT_KEYS = ("bold", "italic", "underline", "strike", "mono", "spoiler", "quote")
FMT_FA = {"bold": "بولد", "italic": "ایتالیک", "underline": "زیرخط", "strike": "خط‌خورده",
          "mono": "مونواسپیس", "spoiler": "اسپویلر", "quote": "نقل‌قول"}
FMT_ALIAS = {"b": "bold", "i": "italic", "u": "underline", "s": "strike", "m": "mono", "code": "mono",
             "sp": "spoiler", "q": "quote"}
DEFAULTS = {
    "fmt": {"on": False, "bold": False, "italic": False, "underline": False, "strike": False,
            "mono": False, "spoiler": False, "quote": True},
    "mirror": {"on": False, "mode": "all", "allow": {}, "deny": {}},
    "tag": {"on": False, "chats": {}},
}
ON = {"on", "1", "روشن", "true"}
OFF = {"off", "0", "خاموش", "false"}


def merge(base: dict, new: dict) -> dict:
    for k, v in new.items():
        if isinstance(v, dict) and isinstance(base.get(k), dict) and base[k]:
            merge(base[k], v)
        elif k in base:  # دیکشنری خالی (لیست سفید/سیاه) آزاد است و کامل جایگزین می‌شود
            base[k] = v
    return base


class Store:
    """تنظیمات را داخل یک پیام #selfcfg در Saved Messages نگه می‌دارد."""

    def __init__(self, client):
        self.client = client
        self.data = copy.deepcopy(DEFAULTS)
        self.msg_id = None

    async def load(self):
        async for m in self.client.iter_messages("me", search=CFG_TAG, limit=10):
            if m.out and (m.raw_text or "").startswith(CFG_TAG):
                try:
                    merge(self.data, json.loads(m.raw_text[len(CFG_TAG):].strip()))
                    self.msg_id = m.id
                    log.info("تنظیمات از Saved Messages خوانده شد")
                    return
                except Exception:
                    continue
        await self.save()

    async def save(self):
        text = CFG_TAG + "\n" + json.dumps(self.data, ensure_ascii=False)
        if self.msg_id:
            try:
                await self.client.edit_message("me", self.msg_id, text)
                return
            except errors.MessageNotModifiedError:
                return
            except Exception as e:
                log.warning("ویرایش پیام تنظیمات ناموفق: %r", e)
        m = await self.client.send_message("me", text)
        self.msg_id = m.id


class TagStore:
    """لیست فرستنده‌های هر گروه را داخل یک پیام #selftag در Saved Messages نگه می‌دارد.

    ساختار: {"<chat_id>": {"<user_id>": {"n": نام, "u": یوزرنیم, "t": آخرین زمان (epoch)}}}
    با ری‌استارت/کرش رندر از بین نمی‌رود و حافظهٔ رندر مصرف نمی‌کند.
    """

    def __init__(self, client):
        self.client = client
        self.data = {}
        self.msg_id = None
        self._lock = asyncio.Lock()

    async def load(self):
        async for m in self.client.iter_messages("me", search=TAG_TAG, limit=10):
            if m.out and (m.raw_text or "").startswith(TAG_TAG):
                try:
                    self.data = json.loads(m.raw_text[len(TAG_TAG):].strip()) or {}
                    self.msg_id = m.id
                    log.info("لیست تگ از Saved Messages خوانده شد")
                    return
                except Exception:
                    continue
        await self.save()

    async def save(self):
        async with self._lock:
            text = TAG_TAG + "\n" + json.dumps(self.data, ensure_ascii=False)
            if self.msg_id:
                try:
                    await self.client.edit_message("me", self.msg_id, text)
                    return
                except errors.MessageNotModifiedError:
                    return
                except Exception as e:
                    log.warning("ویرایش پیام لیست تگ ناموفق: %r", e)
            m = await self.client.send_message("me", text)
            self.msg_id = m.id

    def prune(self):
        """حذف رکوردهای قدیمی‌تر از TAG_TTL_DAYS روز."""
        cutoff = time.time() - TAG_TTL_DAYS * 86400
        for chat in list(self.data):
            for uid in list(self.data[chat]):
                if self.data[chat][uid].get("t", 0) < cutoff:
                    del self.data[chat][uid]
            if not self.data[chat]:
                del self.data[chat]

    def add(self, chat_id: int, user_id: int, name: str, username: str = ""):
        chat = self.data.setdefault(str(chat_id), {})
        rec = chat.setdefault(str(user_id), {})
        rec["t"] = time.time()
        if name:
            rec["n"] = name
        if username:
            rec["u"] = username

    def users(self, chat_id: int, since: float = 0.0):
        """فرستنده‌های گروه؛ اگر since داده شود فقط آن‌هایی که از آن لحظه پیام داده‌اند."""
        chat = self.data.get(str(chat_id), {})
        out = []
        for uid, rec in chat.items():
            if rec.get("t", 0) >= since:
                out.append((int(uid), rec.get("n") or "؟", rec.get("u") or ""))
        out.sort(key=lambda x: x[0])  # مرتب بر اساس آیدی، برای خروجی پایدار
        return out

    def clear(self, chat_id: int | None = None):
        if chat_id is None:
            self.data = {}
        else:
            self.data.pop(str(chat_id), None)


# ───────────────────────────── فرمت خودکار ─────────────────────────────
_USER_FORMAT_ENTITIES = (
    types.MessageEntityBold, types.MessageEntityItalic, types.MessageEntityUnderline,
    types.MessageEntityStrike, types.MessageEntitySpoiler, types.MessageEntityCode,
    types.MessageEntityPre, types.MessageEntityBlockquote, types.MessageEntityTextUrl,
    types.MessageEntityMentionName, types.InputMessageEntityMentionName,
    types.MessageEntityCustomEmoji,
)


def utf16_len(s: str) -> int:
    return len(s.encode("utf-16-le")) // 2


def build_entities(text: str, fmt: dict, existing):
    n = utf16_len(text)
    if fmt["mono"]:
        # کد نمی‌تواند چیز دیگری را داخل خودش داشته باشد؛ فقط کد (+ نقل‌قول دور آن)
        out = [types.MessageEntityPre(0, n, "") if "\n" in text else types.MessageEntityCode(0, n)]
    else:
        out = list(existing or [])  # لینک/منشن/هشتگ خودکار حفظ می‌شود
        for key, cls in (("bold", types.MessageEntityBold), ("italic", types.MessageEntityItalic),
                         ("underline", types.MessageEntityUnderline), ("strike", types.MessageEntityStrike),
                         ("spoiler", types.MessageEntitySpoiler)):
            if fmt[key]:
                out.append(cls(0, n))
    if fmt["quote"]:
        out.append(types.MessageEntityBlockquote(0, n))
    return out


async def format_outgoing(client, my_id: int, store: Store, chat_id: int, msg):
    fmt = store.data["fmt"]
    if not fmt["on"] or not any(fmt[k] for k in FMT_KEYS):
        return
    if chat_id == my_id:  # Saved Messages = پنل؛ دست نمی‌زنیم
        return
    text = msg.raw_text
    if not text or msg.fwd_from or getattr(msg, "via_bot_id", None):
        return
    existing = msg.entities or []
    if any(isinstance(e, _USER_FORMAT_ENTITIES) for e in existing):
        return  # خودت فرمت داده‌ای
    ents = build_entities(text, fmt, existing)
    for attempt in range(2):
        try:
            await client.edit_message(
                chat_id, msg.id, text, formatting_entities=ents,
                link_preview=isinstance(msg.media, types.MessageMediaWebPage))
            return
        except errors.FloodWaitError as e:
            await asyncio.sleep(min(e.seconds + 1, 60))
        except errors.MessageNotModifiedError:
            return
        except Exception as e:
            log.warning("فرمت پیام ناموفق: %r", e)
            return


# ───────────────────────────── تقلید فعالیت ─────────────────────────────
_PROGRESS = (types.SendMessageUploadAudioAction, types.SendMessageUploadVideoAction,
             types.SendMessageUploadPhotoAction, types.SendMessageUploadDocumentAction,
             types.SendMessageUploadRoundAction)
_PLAIN = (types.SendMessageTypingAction, types.SendMessageRecordAudioAction,
          types.SendMessageRecordVideoAction, types.SendMessageRecordRoundAction,
          types.SendMessageGamePlayAction, types.SendMessageChooseContactAction,
          types.SendMessageGeoLocationAction, types.SendMessageChooseStickerAction)


def clone_action(a):
    if isinstance(a, _PROGRESS):
        return type(a)(progress=0)
    if isinstance(a, _PLAIN):
        return type(a)()
    return None


class Mimic:
    HOLD = 7.0      # بعد از آخرین خبر از طرف مقابل، این‌قدر ادامه می‌دهیم
    REFRESH = 4.0   # تلگرام هر فعالیت را چند ثانیه نشان می‌دهد؛ پس تازه‌اش می‌کنیم

    def __init__(self, client, store: Store, my_id: int):
        self.client, self.store, self.my_id = client, store, my_id
        self.state = {}  # user_id -> {"action", "deadline", "peer", "task"}

    def allowed(self, uid: int) -> bool:
        m = self.store.data["mirror"]
        if not m["on"] or uid == self.my_id:
            return False
        if m["mode"] == "only":
            return str(uid) in m["allow"]
        return str(uid) not in m["deny"]

    async def _send(self, peer, action):
        try:
            await self.client(functions.messages.SetTypingRequest(peer=peer, action=action))
            return True
        except errors.FloodWaitError as e:
            await asyncio.sleep(min(e.seconds + 1, 30))
        except Exception as e:
            log.warning("ارسال فعالیت ناموفق: %r", e)
        return False

    async def on_action(self, uid: int, peer, action):
        if isinstance(action, types.SendMessageCancelAction):
            await self.stop(uid)
            return
        act = clone_action(action)
        if act is None or not self.allowed(uid):
            return
        now = time.monotonic()
        st = self.state.get(uid)
        if st:
            changed = type(st["action"]) is not type(act)
            st.update(action=act, deadline=now + self.HOLD)
            if changed:
                await self._send(st["peer"], act)
            return
        st = {"action": act, "deadline": now + self.HOLD, "peer": peer}
        st["task"] = asyncio.create_task(self._run(uid, st))
        self.state[uid] = st

    async def _run(self, uid, st):
        try:
            while time.monotonic() < st["deadline"]:
                await self._send(st["peer"], st["action"])
                await asyncio.sleep(self.REFRESH)
            await self._send(st["peer"], types.SendMessageCancelAction())
        except asyncio.CancelledError:
            pass
        finally:
            if self.state.get(uid) is st:
                self.state.pop(uid, None)

    async def stop(self, uid: int):
        st = self.state.pop(uid, None)
        if st:
            st["task"].cancel()
            await self._send(st["peer"], types.SendMessageCancelAction())

    async def stop_all(self):
        for uid in list(self.state):
            await self.stop(uid)


# ───────────────────────────── پنل (Saved Messages) ─────────────────────────────
HELP = (
    "دستورها (فقط همین‌جا، Saved Messages):\n"
    ".panel  ← نمایش وضعیت\n"
    ".fmt on|off  ← کل فرمت خودکار\n"
    ".fmt <نوع> on|off  ← bold / italic / underline / strike / mono / spoiler / quote\n"
    ".mirror on|off  ← تقلید فعالیت\n"
    ".mirror mode all|only  ← all: همه به‌جز سیاه | only: فقط سفید\n"
    ".mirror allow <@یوزرنیم یا آیدی>  ← افزودن به لیست سفید\n"
    ".mirror deny <@یوزرنیم یا آیدی>  ← افزودن به لیست سیاه\n"
    ".mirror rm <@یوزرنیم یا آیدی>  ← حذف از هر دو لیست\n"
    "\n"
    "تگ (داخل گروه):\n"
    ".tag  ← تگ همهٔ فرستنده‌های امروزِ گروه (پیام دستور حذف می‌شود)\n"
    ".tag listen  ← از این لحظه هر پیامِ گروه ذخیره می‌شود\n"
    ".tag('19:20')  ← فقط کسانی که از آن ساعت امروز پیام داده‌اند\n"
    ".tag off / .tag clear / .tag list\n"
    "\n"
    "نکته: مونواسپیس با بقیهٔ استایل‌ها ترکیب نمی‌شود (فقط نقل‌قول کنارش کار می‌کند)."
)


def _flag(v) -> str:
    return "✅" if v else "❌"


def _names(d: dict) -> str:
    return "، ".join(f"{v} ({k})" for k, v in d.items()) or "—"


def render_panel(data: dict) -> str:
    f, m, t = data["fmt"], data["mirror"], data["tag"]
    styles = "  ".join(f"{FMT_FA[k]} {_flag(f[k])}" for k in FMT_KEYS)
    mode = "همه به‌جز لیست سیاه" if m["mode"] == "all" else "فقط لیست سفید"
    chats = "، ".join(str(c) for c in t["chats"]) or "—"
    return (f"⚙️ پنل سلف\n\n🎨 فرمت خودکار: {_flag(f['on'])}\n{styles}\n\n"
            f"🪞 تقلید فعالیت: {_flag(m['on'])}\nحالت: {mode}\n"
            f"سفید: {_names(m['allow'])}\nسیاه: {_names(m['deny'])}\n\n"
            f"🏷️ ذخیرهٔ تگ: {_flag(t['on'])}\nگروه‌های در حال ذخیره: {chats}\n\n{HELP}")


async def resolve_person(client, arg: str):
    arg = arg.strip()
    try:
        ent = await client.get_entity(int(arg) if arg.lstrip("-").isdigit() else arg)
        if not isinstance(ent, types.User):
            return None, None
        name = " ".join(x for x in (ent.first_name, ent.last_name) if x) or (ent.username or str(ent.id))
        return ent.id, name
    except Exception:
        if arg.lstrip("-").isdigit():
            return int(arg), "؟"
        return None, None


async def handle_command(client, store: Store, mimic: Mimic, text: str) -> str:
    parts = text.strip().split()
    cmd = parts[0].lower()
    args = [p.lower() for p in parts[1:]]
    data = store.data
    if cmd in (".panel", ".help"):
        return render_panel(data)

    if cmd == ".fmt":
        if len(args) == 1 and args[0] in ON | OFF:
            data["fmt"]["on"] = args[0] in ON
        elif len(args) == 2 and args[1] in ON | OFF:
            key = FMT_ALIAS.get(args[0], args[0])
            if key not in FMT_KEYS:
                return "نوع نامعتبر.\n\n" + HELP
            data["fmt"][key] = args[1] in ON
        else:
            return HELP
        await store.save()
        return render_panel(data)

    if cmd == ".mirror":
        if len(args) == 1 and args[0] in ON | OFF:
            data["mirror"]["on"] = args[0] in ON
            if not data["mirror"]["on"]:
                await mimic.stop_all()
        elif len(args) == 2 and args[0] == "mode" and args[1] in ("all", "only"):
            data["mirror"]["mode"] = args[1]
        elif len(parts) == 3 and args[0] in ("allow", "deny", "rm"):
            uid, name = await resolve_person(client, parts[2])
            if uid is None:
                return "کاربر پیدا نشد (یوزرنیم، شماره یا آیدی عددی بده)."
            m = data["mirror"]
            m["allow"].pop(str(uid), None)
            m["deny"].pop(str(uid), None)
            if args[0] != "rm":
                m[args[0]][str(uid)] = name
            await mimic.stop(uid)
        else:
            return HELP
        await store.save()
        return render_panel(data)
    return HELP


# ───────────────────────────── قابلیت تگ (.tag) ─────────────────────────────
_TG_TIME = re.compile(r"^\(?(\d{1,2})[:.](\d{2})\)?$")


def _today_start_ts() -> float:
    """نیمه‌شب امروز به وقت تهران (UTC+3:30)."""
    now = datetime.now(timezone(timedelta(hours=3, minutes=30)))
    return now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


def _time_arg(arg: str):
    """'19:20' یا ('19:20') → timestamp امروز؛ None یعنی نامعتبر."""
    m = _TG_TIME.match(arg.strip())
    if not m:
        return None
    h, mi = int(m.group(1)), int(m.group(2))
    if h > 23 or mi > 59:
        return None
    now = datetime.now(timezone(timedelta(hours=3, minutes=30)))
    return now.replace(hour=h, minute=mi, second=0, microsecond=0).timestamp()


async def _delete_soon(client, chat_id: int, msg_id: int):
    try:
        await client.delete_messages(chat_id, msg_id)
    except Exception as e:
        log.warning("حذف پیام دستور ناموفق: %r", e)


async def build_tag_message(client, chat, users) -> tuple[str, list]:
    """متن + انتیتی‌های منشن قابل‌کلیک. users: [(uid, name, username), ...]"""
    parts, ents, pos = [], [], 0
    for i, (uid, name, uname) in enumerate(users[:TAG_MAX_USERS]):
        if i:
            parts.append("، ")
            pos += len("، ")
        parts.append(name)
        ents.append(types.MessageEntityMentionName(pos, len(name),
                    await client.get_input_entity(uid)))
        pos += len(name)
    return "".join(parts), ents


async def handle_tag_command(client, store: Store, tstore: TagStore, event) -> str | None:
    """دستور .tag داخل گروه. مقدار برگشتی = پاسخی که در Saved Messages فرستاده شود (None = فقط حذف)."""
    chat = await event.get_chat()
    chat_id = event.chat_id
    text = (event.raw_text or "").strip()
    arg = text[4:].strip()  # بعد از ".tag"
    low = arg.lower()

    if low == "off":
        tstore.data.pop(str(chat_id), None)
        store.data["tag"]["chats"].pop(str(chat_id), None)
        await store.save()
        await tstore.save()
        return "✅ ذخیرهٔ تگ این گروه خاموش شد و لیستش پاک شد."

    if low == "clear":
        tstore.clear(chat_id)
        await tstore.save()
        return "✅ لیست ذخیره‌شدهٔ این گروه خالی شد."

    if low == "list":
        users = tstore.users(chat_id)
        if not users:
            return "لیست این گروه خالی است. با `.tag listen` شروع به ذخیره کن."
        lines = [f"• {n}" + (f" (@{u})" if u else "") for _, n, u in users[:40]]
        more = f"\n… و {len(users) - 40} نفر دیگر" if len(users) > 40 else ""
        return f"🏷️ {len(users)} نفر ذخیره شده:\n" + "\n".join(lines) + more

    if low == "listen":
        store.data["tag"]["on"] = True
        store.data["tag"]["chats"][str(chat_id)] = True
        await store.save()
        return "👂 گوش دادن به این گروه روشن شد؛ هر پیامی که بفرستند ذخیره می‌شود. با `.tag` تگشان کن یا `.tag off` خاموشش کن."

    # تگ کردن: همهٔ امروز، یا از یک ساعت خاص
    since = _today_start_ts()
    if arg:
        ts = _time_arg(arg)
        if ts is None:
            return "ساعت نامعتبر. نمونه: `.tag('19:20')`"
        since = ts

    users = tstore.users(chat_id, since=since)
    if not users:
        return "کسی در این بازه پیام نداده (یا لیست خالی است)."

    msg_text, ents = await build_tag_message(client, chat, users)
    try:
        await client.send_message(chat, msg_text, formatting_entities=ents)
    except errors.FloodWaitError as e:
        return f"⏳ تلگرام موقتاً محدود کرده؛ {e.seconds} ثانیه بعد دوباره بزن."
    except Exception as e:
        log.warning("ارسال تگ ناموفق: %r", e)
        return "ارسال تگ ناموفق بود؛ لاگ رندر را ببین."
    return None


# ───────────────────────────── بیدار نگه داشتن رندر ─────────────────────────────
async def start_web():
    async def ok(_):
        return web.Response(text="ok")

    app = web.Application()
    app.router.add_get("/", ok)
    app.router.add_get("/health", ok)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    log.info("سرور سلامت روی پورت %s بالا آمد", PORT)
    return runner


async def keep_alive():
    if not PUBLIC_URL:
        log.warning("RENDER_EXTERNAL_URL/KEEPALIVE_URL تنظیم نیست؛ پینگ غیرفعال.")
        return
    await asyncio.sleep(60)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=25)) as s:
        while True:
            try:
                async with s.get(PUBLIC_URL + "/health") as r:
                    log.info("[keepalive] %s -> %s", PUBLIC_URL, r.status)
            except Exception as e:
                log.warning("[keepalive] خطا: %r", e)
            await asyncio.sleep(KEEPALIVE_SECONDS)


# ───────────────────────────── اجرا ─────────────────────────────
async def main():
    if not (API_ID and API_HASH and STRING_SESSION):
        raise SystemExit("TG_API_ID / TG_API_HASH / TG_STRING_SESSION را در Environment بگذار.")
    runner = await start_web()  # اول پورت باز شود تا رندر سالم ببیند
    client = TelegramClient(StringSession(STRING_SESSION), API_ID, API_HASH,
                            connection_retries=-1, retry_delay=2, auto_reconnect=True)
    await client.connect()
    if not await client.is_user_authorized():
        raise SystemExit("استرینگ‌سشن معتبر نیست؛ دوباره با get_session.py بگیر.")
    me = await client.get_me()
    store = Store(client)
    await store.load()
    tstore = TagStore(client)
    await tstore.load()
    tstore.prune()
    await tstore.save()
    mimic = Mimic(client, store, me.id)

    @client.on(events.NewMessage(outgoing=True))
    async def _out(event):
        if event.chat_id == me.id and event.raw_text.startswith("."):
            reply = await handle_command(client, store, mimic, event.raw_text)
            try:
                await client.edit_message("me", event.id, reply)  # دستور تبدیل به پاسخ می‌شود
            except Exception:
                await client.send_message("me", reply)
            return
        if event.is_group and (event.raw_text or "").strip().startswith(".tag"):
            await _delete_soon(client, event.chat_id, event.id)  # پیام دستور حذف می‌شود
            reply = await handle_tag_command(client, store, tstore, event)
            if reply:
                await client.send_message("me", reply)
            return
        await format_outgoing(client, me.id, store, event.chat_id, event.message)

    @client.on(events.UserUpdate)
    async def _upd(event):
        if event.action is None or not event.is_private:
            return
        try:
            peer = await event.get_input_sender()
        except Exception:
            return
        if peer is not None:
            await mimic.on_action(event.sender_id, peer, event.action)

    @client.on(events.NewMessage(incoming=True))
    async def _in(event):
        if event.is_private:  # وقتی پیام فرستاد، تایپش تمام شده
            await mimic.stop(event.sender_id)
        elif event.is_group and store.data["tag"]["on"] \
                and str(event.chat_id) in store.data["tag"]["chats"]:
            if event.sender_id and event.sender_id != me.id:
                u = await event.get_sender()
                name = " ".join(x for x in (getattr(u, "first_name", None),
                                            getattr(u, "last_name", None)) if x) or "؟"
                tstore.add(event.chat_id, event.sender_id, name,
                           getattr(u, "username", "") or "")
                await tstore.save()

    tasks = [asyncio.create_task(keep_alive())]
    log.info("سلف آماده است: %s", me.id)
    try:
        await client.run_until_disconnected()
    finally:
        for t in tasks:
            t.cancel()
        await mimic.stop_all()
        await runner.cleanup()
    raise SystemExit("اتصال قطع شد؛ رندر دوباره اجرا می‌کند.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
