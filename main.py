# -*- coding: utf-8 -*-
"""
سلف تلگرام (Telethon) برای رندر رایگان
  ۱) تقلید فعالیت پیوی (تایپ، ضبط ویس، آپلود و ...)
  ۲) فرمت خودکار پیام‌های خروجی (بولد، نقل‌قول و ...)
  ۲.۵) تگ گروهی: .tag / .tag(listen) / .tag('HH:MM') (لیست افراد داخل Saved Messages)
  ۲.۷) ساعت و تاریخ شمسی روی بیو (و/یا نام) پروفایل، هر دقیقه: .clock on|off
  ۳) پنل مدیریت داخل Saved Messages (دستورهای .panel / .fmt / .mirror)
  ۴) بیدار نگه داشتن رندر (سرور کوچک + پینگ هر ۱۰ دقیقه)

متغیرهای محیطی:
  TG_API_ID, TG_API_HASH   از my.telegram.org
  TG_STRING_SESSION        خروجی get_session.py   (محرمانه!)
  STORAGE_CHAT_ID          آیدی عددی گروه برای پنل/تنظیمات/لیست تگ (مثل -1001234567890)؛
                           اگر خالی باشد Saved Messages استفاده می‌شود. آیدی را با «.id» بگیر.
  PORT                     رندر خودش می‌گذارد
  RENDER_EXTERNAL_URL      رندر خودش می‌گذارد (یا KEEPALIVE_URL)
  KEEPALIVE_SECONDS        پیش‌فرض 600
تنظیمات پنل و لیست تگ داخل همان گروه (یا Saved Messages) ذخیره می‌شود؛ با ری‌استارت رندر از بین نمی‌رود.
"""
import asyncio
import copy
import io
import ipaddress
import json
import logging
import os
import re
import time
import zipfile
from urllib.parse import unquote, urljoin, urlsplit, urlunsplit
from datetime import datetime, timedelta, timezone

import aiohttp
from aiohttp import web
from telethon import TelegramClient, errors, events, functions, types, utils
from telethon.sessions import StringSession

try:
    from zoneinfo import ZoneInfo
    TZ = ZoneInfo("Asia/Tehran")
except Exception:  # ایران ساعت تابستانی ندارد
    TZ = timezone(timedelta(hours=3, minutes=30))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("telethon").setLevel(logging.WARNING)
logging.getLogger("aiohttp.access").setLevel(logging.WARNING)
log = logging.getLogger("self")

API_ID = int(os.getenv("TG_API_ID", "0") or 0)
API_HASH = os.getenv("TG_API_HASH", "")
STRING_SESSION = os.getenv("TG_STRING_SESSION", "")
STORAGE_CHAT_ID = os.getenv("STORAGE_CHAT_ID", "").strip()  # خالی = Saved Messages
PORT = int(os.getenv("PORT", "8080"))
PUBLIC_URL = (os.getenv("KEEPALIVE_URL") or os.getenv("RENDER_EXTERNAL_URL") or "").rstrip("/")
KEEPALIVE_SECONDS = int(os.getenv("KEEPALIVE_SECONDS", "600"))

# ───────────────────────────── تنظیمات ─────────────────────────────
CFG_TAG = "#selfcfg"
FMT_KEYS = ("bold", "italic", "underline", "strike", "mono", "spoiler", "quote")
FMT_FA = {"bold": "بولد", "italic": "ایتالیک", "underline": "زیرخط", "strike": "خط‌خورده",
          "mono": "مونواسپیس", "spoiler": "اسپویلر", "quote": "نقل‌قول"}
FMT_ALIAS = {"b": "bold", "i": "italic", "u": "underline", "s": "strike", "m": "mono", "code": "mono",
             "sp": "spoiler", "q": "quote"}
DEFAULTS = {
    "fmt": {"on": False, "bold": False, "italic": False, "underline": False, "strike": False,
            "mono": False, "spoiler": False, "quote": True, "font": "off"},
    "mirror": {"on": False, "mode": "all", "allow": {}, "deny": {}},
    "tag": {"on": True, "size": 30, "max": 200},
    "clock": {"on": False, "target": "bio", "base_bio": "", "base_last": "", "lead": 0},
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

    def __init__(self, client, home="me"):
        self.client, self.home = client, home
        self.data = copy.deepcopy(DEFAULTS)
        self.msg_id = None

    async def load(self):
        async for m in self.client.iter_messages(self.home, search=CFG_TAG, limit=10):
            if m.out and (m.raw_text or "").startswith(CFG_TAG):
                try:
                    stored = json.loads(m.raw_text[len(CFG_TAG):].strip())
                    merge(self.data, stored)
                    old_font = (stored.get("font") or {}).get("en")
                    if self.data["fmt"]["font"] == "off" and old_font in STYLE_MAPS:
                        self.data["fmt"]["font"] = old_font  # مهاجرت از تنظیم قدیمیِ جدا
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
                await self.client.edit_message(self.home, self.msg_id, text)
                return
            except errors.MessageNotModifiedError:
                return
            except Exception as e:  # از جمله پیام قدیمی که دیگر قابل ویرایش نیست
                log.warning("ویرایش پیام تنظیمات ناموفق: %r", e)
        m = await self.client.send_message(self.home, text)
        self.msg_id = m.id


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
    if chat_id == my_id:  # محل پنل (Saved Messages یا گروه ذخیره‌سازی)؛ دست نمی‌زنیم
        return
    text = msg.raw_text
    if not text or msg.fwd_from or getattr(msg, "via_bot_id", None):
        return
    existing = msg.entities or []
    if any(isinstance(e, _USER_FORMAT_ENTITIES) for e in existing):
        return  # خودت فرمت داده‌ای
    plan = plan_edit(text, existing, store.data)  # فونت + فرمت در یک ویرایش
    if plan is None:
        return
    text2, ents = plan
    for attempt in range(2):
        try:
            await client.edit_message(
                chat_id, msg.id, text2, formatting_entities=ents,
                link_preview=isinstance(msg.media, types.MessageMediaWebPage))
            return
        except errors.FloodWaitError as e:
            await asyncio.sleep(min(e.seconds + 1, 60))
        except errors.MessageNotModifiedError:
            return
        except Exception as e:
            log.warning("ویرایش پیام ناموفق: %r", e)
            return


# ───────────────────────────── فونت انگلیسی (یونیکد) ─────────────────────────────
import string as _string

_UP, _LO, _DG = _string.ascii_uppercase, _string.ascii_lowercase, _string.digits


def _seq(start: int, n: int):
    return [chr(start + i) for i in range(n)]


def _mk(up=None, lo=None, dg=None, up_over=None, lo_over=None, caps_for_lower=False):
    d = {}
    if up:
        d.update(zip(_UP, _seq(up, 26)))
    if lo:
        d.update(zip(_LO, _seq(lo, 26)))
    if dg:
        d.update(zip(_DG, _seq(dg, 10)))
    d.update(up_over or {})
    d.update(lo_over or {})
    if caps_for_lower:  # استایل‌هایی که فقط حروف بزرگ دارند (مربع، قاب)
        d.update({l: d[u] for l, u in zip(_LO, _UP)})
    return d


_SCRIPT_UP = {"B": "ℬ", "E": "ℰ", "F": "ℱ", "H": "ℋ", "I": "ℐ", "L": "ℒ", "M": "ℳ", "R": "ℛ"}
_SCRIPT_LO = {"e": "ℯ", "g": "ℊ", "o": "ℴ"}
_DOUBLE_UP = {"C": "ℂ", "H": "ℍ", "N": "ℕ", "P": "ℙ", "Q": "ℚ", "R": "ℝ", "Z": "ℤ"}
_SMALLCAPS = dict(zip(_LO, "ᴀʙᴄᴅᴇꜰɢʜɪᴊᴋʟᴍɴᴏᴘǫʀꜱᴛᴜᴠᴡxʏᴢ"))
_SMALLCAPS.update({u: _SMALLCAPS[l] for u, l in zip(_UP, _LO)})
_TINY_LO = dict(zip(_LO, "ᵃᵇᶜᵈᵉᶠᵍʰⁱʲᵏˡᵐⁿᵒᵖᑫʳˢᵗᵘᵛʷˣʸᶻ"))
_TINY_UP = dict(zip(_UP, "ᴬᴮᶜᴰᴱᶠᴳᴴᴵᴶᴷᴸᴹᴺᴼᴾᑫᴿˢᵀᵁⱽᵂˣʸᶻ"))
_TINY_DG = dict(zip(_DG, "⁰¹²³⁴⁵⁶⁷⁸⁹"))
_BUBBLE_DG = dict(zip(_DG, "⓪①②③④⑤⑥⑦⑧⑨"))
_FULL = _mk(0xFF21, 0xFF41, 0xFF10)

STYLE_MAPS = {
    "boldsans": _mk(0x1D5D4, 0x1D5EE, 0x1D7EC),
    "boldscript": _mk(0x1D4D0, 0x1D4EA),
    "smallcaps": _SMALLCAPS,
    "cursive": _mk(0x1D49C, 0x1D4B6, None, _SCRIPT_UP, _SCRIPT_LO),
    "gothic": _mk(0x1D56C, 0x1D586),
    "fullwidth": _FULL,
    "spaced": {},  # ویژه (پایین)
    "bubbles": {**_mk(0x24B6, 0x24D0), **_BUBBLE_DG},
    "darksquare": _mk(0x1F170, None, None, None, None, caps_for_lower=True),
    "tinytop": {**_TINY_LO, **_TINY_UP, **_TINY_DG},
    "double": _mk(0x1D538, 0x1D552, 0x1D7D8, _DOUBLE_UP),
}
STYLE_ORDER = list(STYLE_MAPS)
STYLE_TITLES = {"boldsans": "bold sans", "boldscript": "bold script", "smallcaps": "small caps",
                "cursive": "cursive", "gothic": "gothic bold", "fullwidth": "full width", "spaced": "spaced",
                "bubbles": "bubbles", "darksquare": "dark square", "tinytop": "tiny top",
                "double": "double struck"}
_STYLE_ALIASES = {"sansbold": "boldsans", "bs": "boldsans", "bscript": "boldscript", "sc": "smallcaps",
                  "script": "cursive", "gothicbold": "gothic", "fraktur": "gothic", "wide": "fullwidth",
                  "full": "fullwidth", "circled": "bubbles", "bubble": "bubbles", "dark": "darksquare",
                  "darksquares": "darksquare", "tiny": "tinytop", "superscript": "tinytop", "ds": "double",
                  "doublestruck": "double", "doublestrike": "double"}


def resolve_style(name: str, allow_index: bool = False):
    key = re.sub(r"[\s_\-]+", "", (name or "").lower())
    if allow_index and key.isdigit() and 1 <= int(key) <= len(STYLE_ORDER):
        return STYLE_ORDER[int(key) - 1]
    key = _STYLE_ALIASES.get(key, key)
    return key if key in STYLE_MAPS else None


def style_char(style: str, ch: str, nxt: str) -> str:
    if style == "spaced":
        return ch + (" " if nxt and ch.isascii() and ch.isalnum() else "")
    return STYLE_MAPS[style].get(ch, ch)


def apply_style(style: str, text: str) -> str:
    return "".join(style_char(style, c, text[i + 1] if i + 1 < len(text) else "") for i, c in enumerate(text))


_TOKEN_RE = re.compile(r"https?://\S+|www\.\S+|[\w.+-]+@[\w-]+\.[\w.]+|@\w{3,}|#\w+|(?<!\S)/\w+", re.U)
_PROTECT_ENTITIES = (
    types.MessageEntityUrl, types.MessageEntityMention, types.MessageEntityHashtag,
    types.MessageEntityCashtag, types.MessageEntityBotCommand, types.MessageEntityEmail,
    types.MessageEntityPhone, types.MessageEntityBankCard, types.MessageEntityMentionName,
    types.InputMessageEntityMentionName, types.MessageEntityCustomEmoji,
    types.MessageEntityCode, types.MessageEntityPre,
)


def restyle(text: str, entities, style: str):
    """حروف انگلیسی را با استایل عوض می‌کند؛ لینک/منشن/هشتگ/کد دست نمی‌خورد و entityها جابه‌جا می‌شوند."""
    n = len(text)
    old, c = [0] * (n + 1), 0
    for i, ch in enumerate(text):
        old[i] = c
        c += 2 if ord(ch) > 0xFFFF else 1
    old[n] = c
    at = {o: i for i, o in enumerate(old)}
    prot = [False] * n
    for e in entities or []:
        if isinstance(e, _PROTECT_ENTITIES):
            a, b = at.get(e.offset), at.get(e.offset + e.length)
            if a is not None and b is not None:
                for k in range(a, b):
                    prot[k] = True
    for m in _TOKEN_RE.finditer(text):
        for k in range(*m.span()):
            prot[k] = True
    out, new, cur = [], [0] * (n + 1), 0
    for i, ch in enumerate(text):
        new[i] = cur
        piece = ch if prot[i] else style_char(style, ch, text[i + 1] if i + 1 < n else "")
        out.append(piece)
        cur += utf16_len(piece)
    new[n] = cur
    res = []
    for e in entities or []:
        a, b = at.get(e.offset), at.get(e.offset + e.length)
        if a is None or b is None:
            continue
        e2 = copy.copy(e)
        e2.offset, e2.length = new[a], new[b] - new[a]
        if e2.length > 0:
            res.append(e2)
    return "".join(out), res


def plan_edit(text: str, existing, data: dict, style=None):
    """متن و entityهای نهایی (فونت + فرمت)، یا None اگر چیزی عوض نمی‌شود."""
    fmt = data["fmt"]
    use_fmt = fmt["on"] and any(fmt[k] for k in FMT_KEYS)
    if style is None and fmt["on"] and fmt["font"] in STYLE_MAPS and not text.startswith(("/", ".")):
        style = fmt["font"]  # فونت بخشی از فرمت خودکار است و با «.fmt on» فعال می‌شود
    text2, ents = text, list(existing or [])
    if style and not (use_fmt and fmt["mono"]):
        text2, ents = restyle(text, existing, style)
    if use_fmt:
        ents = build_entities(text2, fmt, ents)
    if text2 == text and not use_fmt:
        return None
    return text2, ents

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



# ───────────────────────────── تگ گروهی (.tag) ─────────────────────────────
TAG_FILE = "#selftag"
TAG_RE = re.compile(r"^\.tag(?:\(\s*['\"]?([^'\")]*?)['\"]?\s*\))?(?:\s+(.*))?$", re.S)
_DIGITS = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "01234567890123456789")
TIME_RE = re.compile(r"^(\d{1,2})[:.](\d{2})$")


def short_name(u) -> str:
    name = (getattr(u, "first_name", None) or getattr(u, "username", None) or "").replace("\n", " ").strip()
    return name[:16] or "👤"


def taggable(u) -> bool:
    return (isinstance(u, types.User) and not u.bot and not u.is_self and not u.deleted
            and u.access_hash is not None)


class TagStore:
    """لیست افراد گوش‌داده‌شده؛ داخل یک فایل JSON در Saved Messages (کپشن #selftag) ذخیره می‌شود."""

    def __init__(self, client, home="me"):
        self.client, self.home = client, home
        self.data = {"chats": {}}
        self.msg_id = None
        self.dirty = False
        self._lock = asyncio.Lock()

    async def load(self):
        async for m in self.client.iter_messages(self.home, search=TAG_FILE, limit=10):
            if m.out and m.document and (m.raw_text or "").strip() == TAG_FILE:
                try:
                    raw = await m.download_media(file=bytes)
                    loaded = json.loads(raw)
                    if isinstance(loaded.get("chats"), dict):
                        self.data = loaded
                    self.msg_id = m.id
                    log.info("لیست تگ از Saved Messages خوانده شد (%d گروه)", len(self.data["chats"]))
                    return
                except Exception as e:
                    log.warning("خواندن لیست تگ ناموفق: %r", e)

    def chat(self, chat_id):
        return self.data["chats"].get(str(chat_id))

    def is_listening(self, chat_id) -> bool:
        e = self.chat(chat_id)
        return bool(e and e.get("listen"))

    def start_listen(self, chat_id, title: str):
        self.data["chats"][str(chat_id)] = {"title": title, "listen": True, "users": {}}
        self.dirty = True

    def add_user(self, chat_id, user):
        e = self.chat(chat_id)
        if not e or not e.get("listen") or not taggable(user):
            return
        if str(user.id) not in e["users"]:
            e["users"][str(user.id)] = [user.access_hash, short_name(user)]
            self.dirty = True

    def remove_chat(self, chat_id) -> bool:
        if self.data["chats"].pop(str(chat_id), None) is not None:
            self.dirty = True
            return True
        return False

    async def flush(self):
        if not self.dirty:
            return
        async with self._lock:
            self.dirty = False
            payload = io.BytesIO(json.dumps(self.data, ensure_ascii=False).encode("utf-8"))
            payload.name = "selftag.json"
            try:
                if self.msg_id:
                    await self.client.edit_message(self.home, self.msg_id, TAG_FILE, file=payload)
                else:
                    m = await self.client.send_file(self.home, payload, caption=TAG_FILE, force_document=True)
                    self.msg_id = m.id
            except errors.MessageNotModifiedError:
                pass
            except errors.FloodWaitError as e:
                self.dirty = True
                await asyncio.sleep(min(e.seconds + 1, 60))
            except (errors.MessageIdInvalidError, errors.MessageEditTimeExpiredError):
                self.msg_id, self.dirty = None, True  # پیام قدیمی قابل ویرایش نیست؛ نسخهٔ جدید می‌فرستیم
            except Exception as e:
                self.dirty = True
                log.warning("ذخیرهٔ لیست تگ ناموفق: %r", e)

    async def loop(self):
        while True:
            await asyncio.sleep(30)  # پشت‌سرهم ویرایش نمی‌کنیم تا FloodWait نخوریم
            await self.flush()


def build_tag_messages(users, header: str, size: int):
    """users: [(id, hash, name)] -> [(text, entities)]"""
    out = []
    for i in range(0, len(users), size):
        text, ents = (header + "\n") if (i == 0 and header) else "", []
        for uid, h, name in users[i:i + size]:
            label = name or "👤"
            ents.append(types.InputMessageEntityMentionName(
                utf16_len(text), utf16_len(label), types.InputUser(int(uid), int(h))))
            text += label + " "
        out.append((text.rstrip(), ents))
    return out


class Tagger:
    def __init__(self, client, store: Store, tags: TagStore):
        self.client, self.store, self.tags = client, store, tags

    async def notify(self, text: str):
        """جواب‌ها به محل ذخیره‌سازی (گروه پنل یا Saved Messages) می‌روند، نه گروهی که دستور در آن بود."""
        try:
            await self.client.send_message(self.tags.home, text)
        except Exception as e:
            log.warning("اعلان ناموفق: %r", e)

    async def _collect_all(self, chat_id):
        users = {}
        async for u in self.client.iter_participants(chat_id):
            if taggable(u):
                users[u.id] = (u.id, u.access_hash, short_name(u))
        return list(users.values())

    async def _collect_since(self, chat_id, since_utc):
        users = {}
        async for m in self.client.iter_messages(chat_id, limit=5000):
            if m.date < since_utc:
                break
            u = m.sender
            if taggable(u) and u.id not in users:
                users[u.id] = (u.id, u.access_hash, short_name(u))
        return list(users.values())

    async def _send(self, chat_id, users, header, reply_to):
        cfg = self.store.data["tag"]
        if len(users) > cfg["max"]:
            await self.notify(f"⚠️ {len(users)} نفر پیدا شد؛ طبق سقف ({cfg['max']}) فقط همین‌قدر تگ می‌شود. "
                              f"با «.tags max N» سقف را عوض کن.")
            users = users[:cfg["max"]]
        for idx, (text, ents) in enumerate(build_tag_messages(users, header, cfg["size"])):
            for attempt in range(2):
                try:
                    await self.client.send_message(chat_id, text, formatting_entities=ents,
                                                   reply_to=reply_to if idx == 0 else None)
                    break
                except errors.FloodWaitError as e:
                    await asyncio.sleep(min(e.seconds + 1, 60))
                except Exception as e:
                    log.warning("ارسال تگ ناموفق: %r", e)
                    await self.notify(f"⚠️ ارسال تگ ناموفق بود: {e!r}")
                    return
            await asyncio.sleep(1.5)

    async def handle(self, event, arg, header: str):
        chat_id = event.chat_id
        reply_to = event.message.reply_to_msg_id
        arg = (arg or "").translate(_DIGITS).strip().lower()
        header = (header or "").strip()
        try:
            await event.delete()  # پیام دستور حذف می‌شود
        except Exception as e:
            log.warning("حذف پیام دستور ناموفق: %r", e)
        chat = await event.get_chat()
        title = getattr(chat, "title", None) or str(chat_id)

        if arg == "listen":
            self.tags.start_listen(chat_id, title)
            await self.notify(f"🎧 گوش دادن شروع شد: {title}\nهر کسی از الان پیام بده ذخیره می‌شود؛ بعداً «.tag» بزن.")
            return
        if arg == "stop":
            e = self.tags.chat(chat_id)
            if e:
                e["listen"] = False
                self.tags.dirty = True
            await self.notify(f"⏹ گوش دادن متوقف شد: {title} ({len(e['users']) if e else 0} نفر ذخیره است)")
            return

        users, label = [], ""
        try:
            m = TIME_RE.match(arg)
            if m:
                h, mi = int(m.group(1)), int(m.group(2))
                now = datetime.now(TZ)
                if h > 23 or mi > 59:
                    await self.notify(f"⚠️ ساعت نامعتبر: {arg}")
                    return
                since = now.replace(hour=h, minute=mi, second=0, microsecond=0)
                if since > now:
                    await self.notify(f"⚠️ {arg} هنوز نرسیده؛ فقط ساعت‌های امروز که گذشته‌اند قابل‌قبول است (روز قبل را نمی‌گیرد).")
                    return
                users = await self._collect_since(chat_id, since.astimezone(timezone.utc))
                label = f"از ساعت {arg}"
            elif arg in ("", "all"):
                e = self.tags.chat(chat_id)
                if arg == "" and e and e["users"]:
                    users = [(int(k), v[0], v[1]) for k, v in e["users"].items()]
                    label = "لیست ذخیره‌شده"
                else:
                    users = await self._collect_all(chat_id)
                    label = "همهٔ اعضا"
            else:
                await self.notify(f"⚠️ آرگومان ناشناخته: {arg}\nمجاز: listen / stop / all / 'HH:MM'")
                return
        except errors.ChatAdminRequiredError:
            await self.notify("⚠️ تلگرام لیست اعضای این گروه را به غیرادمین‌ها نمی‌دهد. "
                              "از «.tag(listen)» یا «.tag('HH:MM')» استفاده کن.")
            return
        except Exception as e:
            log.warning("جمع‌آوری افراد ناموفق: %r", e)
            await self.notify(f"⚠️ جمع‌آوری افراد ناموفق بود: {e!r}")
            return

        if not users:
            await self.notify(f"ℹ️ کسی برای تگ پیدا نشد ({label}) در {title}.")
            return
        await self._send(chat_id, users, header, reply_to)
        if label == "لیست ذخیره‌شده":
            self.tags.remove_chat(chat_id)  # یک‌بار مصرف: بعد از تگ، لیست پاک و گوش دادن تمام می‌شود
        await self.notify(f"✅ {len(users)} نفر تگ شدند ({label}) در {title}.")


# ───────────────────────────── ساعت و تاریخ شمسی پروفایل ─────────────────────────────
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


def jalali_str(dt: datetime) -> str:
    jy, jm, jd = gregorian_to_jalali(dt.year, dt.month, dt.day)
    return f"{jy:04d}/{jm:02d}/{jd:02d}"


_CLOCK_BIO_RE = re.compile(
    r"\s*\|?\s*(?:⏰\s*)?\d{1,2}:\d{2}\s*\|\s*(?:📅\s*)?\d{1,4}/\d{1,2}/\d{1,4}\s*$"  # بدون ایموجی یا با ایموجی قدیمی
    r"|\s*\|?\s*⏰\s*\d{1,2}:\d{2}.*$", re.S)
_CLOCK_NAME_RE = re.compile(r"\s*\d{1,2}:\d{2}\s*$")


def strip_clock_bio(text: str) -> str:
    return _CLOCK_BIO_RE.sub("", text or "").strip()


def strip_clock_name(text: str) -> str:
    return _CLOCK_NAME_RE.sub("", text or "").strip()


class Clock:
    """ساعت (HH:MM) و تاریخ شمسی را روی بیو و/یا نام (فامیل) پروفایل می‌نویسد."""

    def __init__(self, client, store: Store, me):
        self.client, self.store = client, store
        self.limit = 140 if getattr(me, "premium", False) else 70
        self.last = None

    def texts(self, now: datetime):
        c = self.store.data["clock"]
        lead = int(c.get("lead", 0))
        if lead and now.second + lead >= 60:  # چند ثانیه زودتر، ساعتِ دقیقهٔ بعد را بنویس
            now = now + timedelta(seconds=lead)
        t, d = now.strftime("%H:%M"), jalali_str(now)
        bio = last = None
        if c["target"] in ("bio", "both"):
            core = f"{t} | {d}"  # مثلاً 12:58 | 1405/09/27 (بدون ایموجی)
            base = (c["base_bio"] or "").strip()
            room = self.limit - len(core) - 3
            if base and room > 1:
                base = base if len(base) <= room else base[:room - 1].rstrip() + "…"
                bio = f"{base} | {core}"
            else:
                bio = core
        if c["target"] in ("name", "both"):
            last = f"{(c['base_last'] or '').strip()} {t}".strip()[:64]
        return bio, last

    async def _apply(self, bio, last):
        kw = {}
        if bio is not None:
            kw["about"] = bio
        if last is not None:
            kw["last_name"] = last
        if kw:
            await self.client(functions.account.UpdateProfileRequest(**kw))

    async def capture(self):
        """بیو و فامیل فعلی را (بدون ساعت قبلی) به‌عنوان پایه ذخیره می‌کند."""
        full = await self.client(functions.users.GetFullUserRequest(types.InputUserSelf()))
        me = await self.client.get_me()
        c = self.store.data["clock"]
        c["base_bio"] = strip_clock_bio(full.full_user.about or "")
        c["base_last"] = strip_clock_name(me.last_name or "")

    async def restore(self):
        """پروفایل را به حالت قبل از ساعت برمی‌گرداند."""
        c = self.store.data["clock"]
        await self._apply((c["base_bio"] or "")[:self.limit], (c["base_last"] or "")[:64])
        self.last = None

    async def update_now(self):
        bio, last = self.texts(datetime.now(TZ))
        if (bio, last) != self.last:
            t0 = time.monotonic()
            await self._apply(bio, last)
            self.last = (bio, last)
            log.info("[clock] ثبت شد (%.1f ثانیه طول کشید)", time.monotonic() - t0)

    async def run(self):
        backoff = 5
        while True:
            try:
                if self.store.data["clock"]["on"]:
                    await self.update_now()
                backoff = 5
                lead = int(self.store.data["clock"].get("lead", 0))
                await asyncio.sleep((60 - lead - (time.time() % 60)) % 60 + 0.3)  # از روی ساعت دیواری
            except asyncio.CancelledError:
                raise
            except errors.FloodWaitError as e:
                log.warning("[clock] FloodWait %ds", e.seconds)
                await asyncio.sleep(min(e.seconds + 1, 600))
            except errors.MessageNotModifiedError:
                backoff = 5
            except Exception as e:
                log.warning("[clock] خطا: %r — تلاش دوباره تا %ds", e, backoff)
                self.last = None
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 120)


F_RE = re.compile(r"^\.f(?:\s+(.*))?$", re.S | re.I)


def split_style(raw: str, start: int):
    """از متن بعد از «.f» استایل (یک یا دو کلمه) را جدا می‌کند؛ خروجی: (استایل|None, شروع متن)"""
    rest = raw[start:]
    m = re.match(r"\s*(\S+)\s+(\S+)(\s+|$)", rest)
    if m and resolve_style(m.group(1) + m.group(2)):
        return resolve_style(m.group(1) + m.group(2)), start + m.end()
    m = re.match(r"\s*(\S+)(\s+|$)", rest)
    if m and resolve_style(m.group(1)):
        return resolve_style(m.group(1)), start + m.end()
    return None, start + (len(rest) - len(rest.lstrip()))


async def handle_f(client, home, store: Store, event, mf):
    raw = event.raw_text
    start = mf.start(1) if mf.group(1) is not None else len(raw)
    style, tstart = split_style(raw, start)
    text = raw[tstart:]
    if not text.strip():
        try:
            await event.delete()
        except Exception:
            pass
        await client.send_message(home, "استفاده: .f <متن>  یا  .f <استایل> <متن>  (لیست استایل‌ها: .font list)")
        return
    prefix = utf16_len(raw[:tstart])
    shifted = []
    for e in event.message.entities or []:
        if e.offset >= prefix:
            e2 = copy.copy(e)
            e2.offset -= prefix
            shifted.append(e2)
    cur = store.data["fmt"]["font"]
    style = style or (cur if cur in STYLE_MAPS else "boldsans")
    plan = plan_edit(text, shifted, store.data, style=style)
    text2, ents = plan if plan else (text, shifted)
    try:
        await client.edit_message(event.chat_id, event.id, text2, formatting_entities=ents or None)
    except Exception as e:
        log.warning("[font] ویرایش ناموفق: %r", e)
        await client.send_message(home, f"⚠️ تبدیل فونت ناموفق بود: {e!r}")

# ───────────────────────────── پنل (Saved Messages) ─────────────────────────────
HELP = (
    "دستورها (فقط داخل محل پنل: گروه ذخیره‌سازی یا Saved Messages):\n"
    ".panel  ← نمایش وضعیت\n"
    ".fmt on|off  ← کل فرمت خودکار\n"
    ".fmt <نوع> on|off  ← bold / italic / underline / strike / mono / spoiler / quote\n"
    ".mirror on|off  ← تقلید فعالیت\n"
    ".mirror mode all|only  ← all: همه به‌جز سیاه | only: فقط سفید\n"
    ".mirror allow <@یوزرنیم یا آیدی>  ← افزودن به لیست سفید\n"
    ".mirror deny <@یوزرنیم یا آیدی>  ← افزودن به لیست سیاه\n"
    ".mirror rm <@یوزرنیم یا آیدی>  ← حذف از هر دو لیست\n"
    ".tags  ← لیست‌های ذخیره‌شدهٔ تگ | .tags on|off | .tags size N | .tags max N\n"
    ".tags rm <آیدی گروه>  ← حذف لیست یک گروه | .tags clear  ← حذف همه\n"
    "داخل گروه: .tag | .tag(listen) | .tag(stop) | .tag(all) | .tag('19:20') | .tag متن\n"
    ".game <لینک بازی>  ← فایل‌های بازی (html/js/css/...) را می‌گیرد و zip می‌کند و همین‌جا می‌فرستد\n"
    ".fmt font <استایل|off>  ← فونت انگلیسی؛ بخشی از فرمت خودکار (با .fmt on کار می‌کند) | .font list ← لیست استایل‌ها\n"
    ".f <متن> | .f <استایل> <متن>  ← تبدیل همان یک پیام (در هر چتی)\n"
    ".clock on|off  ← ساعت و تاریخ شمسی روی پروفایل (هر دقیقه)\n"
    ".clock target bio|name|both  ← روی بیو (ساعت+تاریخ) / روی فامیل (ساعت) / هر دو\n"
    ".clock lead N  ← N ثانیه زودتر (۰ تا ۴۵) برای جبران تأخیر؛ پیش‌فرض ۰\n"
    ".clock base <متن>  ← متن ثابت بیو کنار ساعت | .clock base -  ← بدون متن ثابت\n"
    "نکته: مونواسپیس با بقیهٔ استایل‌ها ترکیب نمی‌شود (فقط نقل‌قول کنارش کار می‌کند)."
)


def _flag(v) -> str:
    return "✅" if v else "❌"


def _names(d: dict) -> str:
    return "، ".join(f"{v} ({k})" for k, v in d.items()) or "—"


def render_tags(data: dict, tags) -> str:
    t = data["tag"]
    lines = [f"🏷 تگ: {_flag(t['on'])}  | هر پیام {t['size']} نفر | سقف {t['max']} نفر"]
    for cid, e in (tags.data["chats"].items() if tags else []):
        lines.append(f"• {e.get('title', '?')} ({cid}): {len(e['users'])} نفر | {'🎧 در حال گوش دادن' if e.get('listen') else '⏹ متوقف'}")
    if len(lines) == 1:
        lines.append("هیچ لیست ذخیره‌شده‌ای نیست.")
    return "\n".join(lines)


def render_clock(data: dict) -> str:
    c = data["clock"]
    tgt = {"bio": "بیو", "name": "فامیل", "both": "بیو و فامیل"}[c["target"]]
    base = c["base_bio"] or "—"
    return f"🕒 ساعت پروفایل: {_flag(c['on'])} | هدف: {tgt} | زودتر: {c.get('lead', 0)} ثانیه\nمتن ثابت بیو: {base}"


def render_font(data: dict, listing: bool = False) -> str:
    cur = STYLE_TITLES.get(data["fmt"]["font"], "خاموش")
    head = f"🔤 فونت انگلیسی (بخشی از فرمت): {cur}"
    if not listing:
        return head
    sample = "Kernary Abc 123"
    rows = [f"{i}. {STYLE_TITLES[k]}: {apply_style(k, sample)}" for i, k in enumerate(STYLE_ORDER, 1)]
    return head + "\n" + "\n".join(rows)


def render_panel(data: dict, tags=None) -> str:
    f, m = data["fmt"], data["mirror"]
    styles = "  ".join(f"{FMT_FA[k]} {_flag(f[k])}" for k in FMT_KEYS)
    mode = "همه به‌جز لیست سیاه" if m["mode"] == "all" else "فقط لیست سفید"
    return (f"⚙️ پنل سلف\n\n🎨 فرمت خودکار: {_flag(f['on'])}\n{styles}\n{render_font(data)}\n\n"
            f"🪞 تقلید فعالیت: {_flag(m['on'])}\nحالت: {mode}\n"
            f"سفید: {_names(m['allow'])}\nسیاه: {_names(m['deny'])}\n\n{render_tags(data, tags)}\n\n{render_clock(data)}\n\n{HELP}")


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


async def handle_command(client, store: Store, mimic: Mimic, text: str, tags=None, clock=None) -> str:
    parts = text.strip().split()
    cmd = parts[0].lower()
    args = [p.lower() for p in parts[1:]]
    data = store.data
    if cmd in (".panel", ".help"):
        return render_panel(data, tags)

    if cmd == ".font":
        if not args or args == ["list"]:
            return render_font(data, listing=True)
        if args[0] == "en" and len(args) >= 2:  # میان‌بر: همان «.fmt font <استایل>»
            return await handle_command(client, store, mimic, ".fmt font " + " ".join(parts[2:]), tags, clock)
        return "فونت حالا بخشی از فرمت خودکار است: «.fmt on» و «.fmt font <استایل|off>».\n\n" + render_font(data, listing=True)

    if cmd == ".clock" and clock is not None:
        c = data["clock"]
        try:
            if not args:
                return render_clock(data)
            if len(args) == 1 and args[0] in ON | OFF:
                turn_on = args[0] in ON
                if turn_on and not c["on"]:
                    await clock.capture()  # بیو/فامیل فعلی = پایه
                    c["on"] = True
                    await clock.update_now()
                elif not turn_on and c["on"]:
                    c["on"] = False
                    await clock.restore()
            elif len(args) == 2 and args[0] == "target" and args[1] in ("bio", "name", "both"):
                was_on = c["on"]
                if was_on:
                    await clock.restore()
                c["target"] = args[1]
                if was_on:
                    await clock.update_now()
            elif len(args) == 2 and args[0] == "lead" and args[1].isdigit():
                c["lead"] = max(0, min(45, int(args[1])))
                clock.last = None
                if c["on"]:
                    await clock.update_now()
            elif parts[1].lower() == "base" and len(parts) >= 3:
                c["base_bio"] = "" if parts[2] == "-" else " ".join(parts[2:])[:clock.limit - 25]  # جا برای ساعت و تاریخ
                clock.last = None
                if c["on"]:
                    await clock.update_now()
            else:
                return HELP
        except errors.FloodWaitError as e:
            return f"⚠️ تلگرام گفت {e.seconds} ثانیه صبر کن؛ بعداً دوباره امتحان کن."
        except Exception as e:
            return f"⚠️ خطا: {e!r}"
        await store.save()
        return render_panel(data, tags)

    if cmd == ".tags":
        t = data["tag"]
        if not args:
            return render_tags(data, tags)
        if len(args) == 1 and args[0] in ON | OFF:
            t["on"] = args[0] in ON
        elif len(args) == 2 and args[0] in ("size", "max") and args[1].isdigit():
            lo, hi = (1, 50) if args[0] == "size" else (1, 2000)
            t[args[0]] = max(lo, min(hi, int(args[1])))
        elif len(args) == 2 and args[0] == "rm" and tags is not None:
            if not tags.remove_chat(args[1]):
                return "گروهی با این آیدی در لیست نیست.\n\n" + render_tags(data, tags)
        elif args == ["clear"] and tags is not None:
            tags.data["chats"].clear()
            tags.dirty = True
        else:
            return HELP
        await store.save()
        if tags is not None:
            await tags.flush()
        return render_panel(data, tags)

    if cmd == ".fmt":
        if args and args[0] == "font":
            if len(args) == 1 or args[1] == "list":
                return render_font(data, listing=True)
            val = " ".join(args[1:])
            if val in OFF:
                data["fmt"]["font"] = "off"
            else:
                sid = resolve_style(val, allow_index=True)
                if not sid:
                    return "استایل نامعتبر.\n\n" + render_font(data, listing=True)
                data["fmt"]["font"] = sid
            await store.save()
            warn = "" if data["fmt"]["on"] else "\n\n⚠️ فرمت خودکار خاموش است؛ با «.fmt on» روشنش کن تا فونت روی پیام‌ها اعمال شود."
            return render_panel(data, tags) + warn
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
        return render_panel(data, tags)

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
        return render_panel(data, tags)
    return HELP



# ───────────────────────────── دانلود فایل‌های بازی (.game) ─────────────────────────────
GAME_MAX_FILES = 250
GAME_MAX_TOTAL = 60 * 1024 * 1024
GAME_MAX_FILE = 25 * 1024 * 1024
GAME_DEADLINE = 120  # ثانیه
GAME_UA = "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 Chrome/120 Mobile Safari/537.36"
_EXT = "png|jpe?g|gif|svg|webp|ico|mp3|ogg|wav|m4a|json|js|css|woff2?|ttf|otf|atlas|txt|xml|bin|wasm|html?|glb|gltf|mp4|webm"
_REF_RE = re.compile(r"""["'`(]([^"'`()\s<>\\]{2,300}?\.(?:%s))(?:\?[^"'`()\s<>\\]*)?["'`)]""" % _EXT, re.I)
_HTML_RE = re.compile(r"""(?:src|href|data-src|poster)\s*=\s*["']([^"']+)["']""", re.I)
_CSS_RE = re.compile(r"""url\(\s*["']?([^"')\s]+)["']?\s*\)|@import\s+["']([^"']+)["']""", re.I)
_TEXT_EXT = (".js", ".css", ".html", ".htm", ".json", ".atlas", ".txt", ".xml")


def _local_path(url: str) -> str:
    sp = urlsplit(url)
    parts = [x for x in unquote(sp.path).split("/") if x not in ("", ".", "..")]
    name = "/".join(parts) if parts and not sp.path.endswith("/") else "/".join(parts + ["index.html"])
    return f"{sp.hostname}/{name}"


def _refs(url: str, body: bytes, ctype: str):
    low = url.lower().split("?")[0]
    if len(body) > 3 * 1024 * 1024 or not (any(low.endswith(e) for e in _TEXT_EXT) or "text" in ctype
                                           or "json" in ctype or "javascript" in ctype):
        return []
    text = body.decode("utf-8", "ignore")
    out = []
    if low.endswith((".html", ".htm")) or "html" in ctype or low.endswith("/"):
        out += _HTML_RE.findall(text)
    if low.endswith(".css") or "css" in ctype:
        out += [a or b for a, b in _CSS_RE.findall(text)]
    out += _REF_RE.findall(text)
    return [r for r in out if not r.startswith(("data:", "javascript:", "#", "mailto:", "blob:"))]


async def fetch_game(url: str, allow_private: bool = False):
    """صفحهٔ بازی + اسکریپت/استایل/تصویر/صدا و ... را (بدون fragment/query) می‌گیرد و zip می‌سازد."""
    sp = urlsplit(url.strip())
    if sp.scheme not in ("https", "http") or not sp.hostname or (sp.scheme == "http" and not allow_private):
        raise ValueError("لینک باید https باشد.")
    base = urlunsplit((sp.scheme, sp.netloc, sp.path or "/", "", ""))  # hash و query (توکن‌ها) حذف می‌شوند
    cache, files, failed, misses = {}, {}, [], 0
    deadline = time.monotonic() + GAME_DEADLINE
    sem = asyncio.Semaphore(6)
    total = 0

    async def public(host):
        if allow_private:
            return True
        if host not in cache:
            try:
                infos = await asyncio.get_running_loop().getaddrinfo(host, None)
                cache[host] = all(ipaddress.ip_address(i[4][0]).is_global for i in infos)
            except Exception:
                cache[host] = False
        return cache[host]

    async def get(session, u):
        async with sem:
            for _ in range(4):
                p = urlsplit(u)
                if p.scheme not in ("https", "http") or not p.hostname or not await public(p.hostname):
                    return None
                try:
                    async with session.get(u, allow_redirects=False) as r:
                        loc = r.headers.get("Location")
                        if r.status in (301, 302, 303, 307, 308) and loc:
                            u = urljoin(u, loc)
                            continue
                        if r.status != 200 or (r.content_length or 0) > GAME_MAX_FILE:
                            return None
                        body = bytearray()
                        async for chunk in r.content.iter_chunked(65536):  # read(n) فقط تکه‌ای از فایل را می‌دهد
                            body += chunk
                            if len(body) > GAME_MAX_FILE:
                                return None
                        return bytes(body), r.headers.get("Content-Type", "").lower()
                except Exception:
                    return None
            return None

    timeout = aiohttp.ClientTimeout(total=25)
    async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": GAME_UA}) as session:
        level, seen = [(base, 0)], {base}
        while level and len(files) < GAME_MAX_FILES and time.monotonic() < deadline:
            results = await asyncio.gather(*[get(session, u) for u, _ in level])
            nxt = []
            for (u, d), res in zip(level, results):
                if res is None:
                    if d <= 1:
                        failed.append(u)
                    else:
                        misses += 1
                    continue
                body, ctype = res
                if total + len(body) > GAME_MAX_TOTAL or len(files) >= GAME_MAX_FILES:
                    continue
                files[u], total = body, total + len(body)
                if d >= 3:
                    continue
                host = urlsplit(u).hostname
                for ref in _refs(u, body, ctype):
                    for cand in {urljoin(u, ref), urljoin(base, ref)}:
                        cand = urlunsplit(urlsplit(cand)._replace(fragment="", query=""))
                        if cand in seen or urlsplit(cand).scheme not in ("https", "http"):
                            continue
                        if d > 0 and urlsplit(cand).hostname != host:
                            continue  # اسکریپت‌های بیرونی فقط وقتی مستقیم در HTML بیایند
                        seen.add(cand)
                        nxt.append((cand, d + 1))
            level = nxt
    if base not in files:
        raise ValueError("صفحهٔ اصلی بازی دانلود نشد (آدرس اشتباه، 404، یا سرور اجازه نداد).")

    def build() -> bytes:
        bio = io.BytesIO()
        with zipfile.ZipFile(bio, "w", zipfile.ZIP_DEFLATED) as z:
            names = []
            for u, body in files.items():
                n = _local_path(u)
                names.append(n)
                z.writestr(n, body)
            z.writestr("_manifest.txt", "فایل‌های دانلودشده:\n" + "\n".join(names) +
                       "\n\nدانلود نشد (احتمالاً 404 یا خارج از دامنه):\n" + "\n".join(failed) + "\n")
        return bio.getvalue()

    data = await asyncio.to_thread(build)
    return data, {"files": len(files), "bytes": total, "failed": len(failed), "misses": misses,
                  "host": urlsplit(base).hostname}


async def run_game(client, home, status_id: int, url: str):
    try:
        data, st = await fetch_game(url)
        bio = io.BytesIO(data)
        bio.name = f"game_{st['host']}.zip"
        await client.send_file(home, bio, force_document=True,
                               caption=f"🎮 {st['host']} — {st['files']} فایل، {st['bytes'] / 1048576:.1f} مگابایت")
        msg = f"✅ تمام شد: {st['files']} فایل (دانلودنشده: {st['failed']})"
    except Exception as e:
        log.warning("[game] ناموفق: %r", e)
        msg = f"⚠️ دانلود بازی ناموفق: {e}"
    try:
        await client.edit_message(home, status_id, msg)
    except Exception:
        pass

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


async def resolve_home(client, me):
    """محل پنل/تنظیمات/لیست تگ: گروه STORAGE_CHAT_ID یا Saved Messages."""
    if not STORAGE_CHAT_ID:
        return "me", me.id
    raw = STORAGE_CHAT_ID
    if raw.lstrip("-").isdigit():
        n = int(raw)
        tries = [n] if n < 0 else [n, int(f"-100{n}"), -n]  # آیدی بدون -100 را هم امتحان می‌کنیم
    else:
        tries = [raw]  # یوزرنیم گروه
    await client.get_dialogs()  # کش موجودیت‌ها (استرینگ‌سشن بعد از ری‌استارت کش ندارد)
    for t in tries:
        try:
            peer = await client.get_input_entity(t)
            log.info("محل ذخیره‌سازی: گروه %s", utils.get_peer_id(peer))
            return peer, utils.get_peer_id(peer)
        except Exception:
            continue
    raise SystemExit("گروه STORAGE_CHAT_ID پیدا نشد؛ مطمئن شو اکانت عضو گروه است و آیدی درست است (با .id بگیر).")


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
    home, home_id = await resolve_home(client, me)
    store = Store(client, home)
    await store.load()
    mimic = Mimic(client, store, me.id)
    tags = TagStore(client, home)
    await tags.load()
    tagger = Tagger(client, store, tags)
    clock = Clock(client, store, me)

    @client.on(events.NewMessage(outgoing=True))
    async def _out(event):
        if event.raw_text.strip() == ".id":  # برای پیدا کردن آیدی گروه ذخیره‌سازی
            try:
                await client.edit_message(event.chat_id, event.id, f"🆔 {event.chat_id}")
            except Exception:
                pass
            return
        mf = F_RE.match(event.raw_text)
        if mf:  # .f در هر چتی کار می‌کند
            await handle_f(client, home, store, event, mf)
            return
        if event.chat_id == home_id and event.raw_text.lower().startswith(".game"):
            parts = event.raw_text.split(None, 1)
            if len(parts) < 2:
                await client.edit_message(home, event.id, "استفاده: .game <لینک بازی>")
                return
            # پیام را فوراً ویرایش می‌کنیم تا لینک (که توکن امتیاز دارد) در گروه نماند
            await client.edit_message(home, event.id, "⏳ در حال دانلود فایل‌های بازی...")
            asyncio.create_task(run_game(client, home, event.id, parts[1].strip()))
            return
        if event.chat_id == home_id and event.raw_text.startswith("."):
            reply = await handle_command(client, store, mimic, event.raw_text, tags, clock)
            try:
                await client.edit_message(home, event.id, reply)  # دستور تبدیل به پاسخ می‌شود
            except Exception:
                await client.send_message(home, reply)
            return
        if event.is_group and store.data["tag"]["on"] and event.raw_text.startswith(".tag"):
            mt = TAG_RE.match(event.raw_text.strip())
            if mt:
                await tagger.handle(event, mt.group(1), mt.group(2))
                return
        await format_outgoing(client, home_id, store, event.chat_id, event.message)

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
        elif event.is_group and tags.is_listening(event.chat_id):
            try:
                tags.add_user(event.chat_id, event.sender or await event.get_sender())
            except Exception as e:
                log.warning("ثبت فرستنده ناموفق: %r", e)

    tasks = [asyncio.create_task(keep_alive()), asyncio.create_task(tags.loop()), asyncio.create_task(clock.run())]
    log.info("سلف آماده است: %s", me.id)
    try:
        await client.run_until_disconnected()
    finally:
        for t in tasks:
            t.cancel()
        await mimic.stop_all()
        await tags.flush()
        await runner.cleanup()
    raise SystemExit("اتصال قطع شد؛ رندر دوباره اجرا می‌کند.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
