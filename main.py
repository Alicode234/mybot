"""
shad_splitter.py
----------------
با Shad (کتابخانه maxrubika) یک لینک مستقیم می‌گیرد، فایل را دانلود می‌کند،
به قسمت‌هایی که مشخص کرده‌اید تقسیم می‌کند و در «پیام‌های ذخیره‌شده» (Saved Messages) آپلود می‌کند.

طرز استفاده: داخل Saved Messages خودتان یکی از این پیام‌ها را بفرستید:

    /dl https://example.com/file.zip                 ← قسمت‌های پیش‌فرض (DEFAULT_PART_MB)
    /dl https://example.com/file.zip size=100MB      ← هر قسمت ۱۰۰ مگابایت
    /dl https://example.com/file.zip size=1.5GB
    /dl https://example.com/file.zip parts=5         ← تقسیم به ۵ قسمت مساوی
    /cancel                                          ← لغو کار جاری (بقیه‌ی صف ادامه می‌دهد)
    /cancelall                                       ← لغو کار جاری و خالی کردن صف
    /queue                                           ← نمایش وضعیت صف

صف: می‌توانید چند خط /dl را در یک پیام بفرستید یا در چند پیام جدا؛ همه به ترتیب
در یک صف می‌روند و با پایان هر کدام، بعدی خودکار شروع می‌شود.

اتصال قسمت‌ها (بعد از دانلود همه‌ی قسمت‌ها از Saved Messages):
    Linux/Mac :  cat file.zip.part* > file.zip
    Windows   :  copy /b file.zip.part001+file.zip.part002+... file.zip

نصب:  pip install maxrubika aiohttp
"""

import asyncio
import os
import re
import shutil
import time
from pathlib import Path
from typing import Callable, Optional
from urllib.parse import unquote, urlparse

import aiohttp
from maxrubika import Shad
from maxrubika.client.filters import IsMe, IsText

# ───────────────────────── تنظیمات ─────────────────────────
SESSION_NAME = "shad_session"        # اولین اجرا شماره و کد تأیید می‌خواهد
PLATFORM = "shad_web"                # shad_web | shad_pwa | shad_android
WORK_DIR = Path("./work")            # پوشه‌ی موقت دانلود/تقسیم
DEFAULT_PART_MB = 100                # اندازه‌ی پیش‌فرض هر قسمت
MAX_PARTS = 500                      # سقف تعداد قسمت‌ها (محافظ)
CHUNK = 1024 * 1024                  # اندازه‌ی بلاک خواندن/نوشتن
UPLOAD_RETRIES = 3
PROGRESS_EVERY = 4.0                 # حداقل ثانیه بین ویرایش پیام وضعیت
# ───────────────────────────────────────────────────────────

UNITS = {"b": 1, "kb": 1024, "mb": 1024**2, "gb": 1024**3}
URL_RE = re.compile(r"https?://\S+")


# ───────────── توابع کمکی (مستقل از Shad، قابل تست) ─────────────
def human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024


def parse_size(text: str) -> int:
    m = re.fullmatch(r"\s*([\d.]+)\s*(b|kb|mb|gb)?\s*", text.lower())
    if not m:
        raise ValueError(f"اندازه نامعتبر: {text}")
    value = float(m.group(1))
    return int(value * UNITS[m.group(2) or "mb"])


def parse_command(text: str):
    """خروجی: (url, part_size_bytes | None, parts | None)"""
    url_match = URL_RE.search(text)
    if not url_match:
        raise ValueError("لینک مستقیم پیدا نشد.")
    url = url_match.group(0)
    rest = text.replace(url, " ")

    size = parts = None
    if m := re.search(r"size\s*=\s*([\d.]+\s*[a-zA-Z]*)", rest):
        size = parse_size(m.group(1))
    if m := re.search(r"parts?\s*=\s*(\d+)", rest):
        parts = int(m.group(1))
    if size and parts:
        raise ValueError("فقط یکی از size یا parts را بدهید.")
    if size is not None and size <= 0:
        raise ValueError("size باید بزرگ‌تر از صفر باشد.")
    if parts is not None and parts <= 0:
        raise ValueError("parts باید بزرگ‌تر از صفر باشد.")
    return url, size, parts


def safe_name(name: str) -> str:
    name = unquote(name).strip().replace("\\", "/").split("/")[-1]
    name = re.sub(r'[<>:"|?*\x00-\x1f]', "_", name)
    return name or f"file_{int(time.time())}"


def filename_from_response(url: str, headers) -> str:
    cd = headers.get("Content-Disposition", "")
    m = re.search(r"filename\*\s*=\s*[\w-]+''([^;]+)", cd, re.I) or re.search(
        r'filename\s*=\s*"?([^";]+)"?', cd, re.I
    )
    if m:
        return safe_name(m.group(1))
    return safe_name(urlparse(url).path)


def plan_parts(total: int, part_size: Optional[int], parts: Optional[int]):
    """لیست (شروع، طول) برای هر قسمت."""
    if parts:
        part_size = -(-total // parts)  # ceil
    part_size = part_size or DEFAULT_PART_MB * 1024**2
    part_size = max(part_size, 1)
    ranges, pos = [], 0
    while pos < total:
        ranges.append((pos, min(part_size, total - pos)))
        pos += part_size
    if len(ranges) > MAX_PARTS:
        raise ValueError(f"تعداد قسمت‌ها ({len(ranges)}) از سقف {MAX_PARTS} بیشتر است؛ size را بزرگ‌تر کنید.")
    return ranges


async def download(url: str, dest_dir: Path, on_progress: Callable[[int, int], None], cancel: asyncio.Event) -> Path:
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=120)
    async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": "Mozilla/5.0"}) as session:
        async with session.get(url, allow_redirects=True) as resp:
            if resp.status != 200:
                raise RuntimeError(f"دانلود ناموفق بود (HTTP {resp.status})")
            total = int(resp.headers.get("Content-Length") or 0)
            path = dest_dir / filename_from_response(str(resp.url), resp.headers)
            done = 0
            with open(path, "wb") as f:
                async for block in resp.content.iter_chunked(CHUNK):
                    if cancel.is_set():
                        raise asyncio.CancelledError
                    f.write(block)
                    done += len(block)
                    on_progress(done, total)
    if path.stat().st_size == 0:
        raise RuntimeError("فایل دانلودشده خالی است.")
    return path


def write_part(src: Path, dst: Path, start: int, length: int) -> None:
    with open(src, "rb") as fin, open(dst, "wb") as fout:
        fin.seek(start)
        left = length
        while left > 0:
            block = fin.read(min(CHUNK, left))
            if not block:
                break
            fout.write(block)
            left -= len(block)


# ───────────────────────── بخش Shad ─────────────────────────
app = Shad(SESSION_NAME, platform=PLATFORM)

_cancel = asyncio.Event()
_queue: "asyncio.Queue" = None   # صف کارها (به‌صورت lazy ساخته می‌شود)
_worker_task = None
_current = None                  # (url) کار در حال اجرا


class Status:
    """یک پیام وضعیت در Saved Messages که با throttle ویرایش می‌شود."""

    def __init__(self):
        self.msg_id = None
        self.last = 0.0

    async def send(self, text: str):
        try:
            res = await app.send_message("me", text)
            self.msg_id = res.find_keys("message_id", default=None) if hasattr(res, "find_keys") else None
        except Exception:
            self.msg_id = None

    async def update(self, text: str, force: bool = False):
        if self.msg_id is None:
            return await self.send(text)
        now = time.monotonic()
        if not force and now - self.last < PROGRESS_EVERY:
            return
        self.last = now
        try:
            await app.edit_message("me", self.msg_id, text)
        except Exception:
            pass


def bar(done: int, total: int) -> str:
    if not total:
        return human(done)
    pct = done / total
    filled = int(pct * 10)
    return f"{'▓' * filled}{'░' * (10 - filled)} {pct * 100:.0f}% ({human(done)}/{human(total)})"


async def upload_part(path: Path, caption: str, on_progress) -> None:
    last_err = None
    for attempt in range(1, UPLOAD_RETRIES + 1):
        try:
            # upload_file فایل را تکه‌تکه از دیسک می‌خواند (حافظه‌ی کم)
            up = await app.upload_file(file=str(path), file_name=path.name, callback=on_progress)
            inline = up.to_dict() if hasattr(up, "to_dict") else dict(up)
            inline.update(
                type="File", time=1000, width=200, height=200,
                music_performer="", is_spoil=False,
            )
            await app.send_file("me", file_inline=inline, text=caption)
            return
        except Exception as e:  # noqa: BLE001
            last_err = e
            await asyncio.sleep(2 * attempt)
    raise RuntimeError(f"آپلود {path.name} ناموفق بود: {last_err}")


async def process(url: str, part_size: Optional[int], parts: Optional[int]):
    job_dir = WORK_DIR / f"job_{int(time.time())}"
    job_dir.mkdir(parents=True, exist_ok=True)
    st = Status()
    _cancel.clear()
    try:
        await st.send("⏳ **شروع دانلود...**")
        loop = asyncio.get_running_loop()

        def dl_progress(done, total):
            loop.create_task(st.update(f"⬇️ **در حال دانلود**\n{bar(done, total)}"))

        src = await download(url, job_dir, dl_progress, _cancel)
        total = src.stat().st_size
        ranges = plan_parts(total, part_size, parts)
        n = len(ranges)
        await st.update(
            f"✅ دانلود تمام شد: `{src.name}` ({human(total)})\n📦 تقسیم به **{n}** قسمت و شروع آپلود...",
            force=True,
        )

        for i, (start, length) in enumerate(ranges, 1):
            if _cancel.is_set():
                raise asyncio.CancelledError
            part = job_dir / f"{src.name}.part{i:03d}"
            await asyncio.to_thread(write_part, src, part, start, length)

            def up_progress(total_b, done_b, i=i):
                loop.create_task(
                    st.update(f"⬆️ **آپلود قسمت {i}/{n}**\n{bar(done_b, total_b)}")
                )

            caption = f"📦 {src.name}\nقسمت {i} از {n} • {human(length)}"
            await upload_part(part, caption, up_progress)
            part.unlink(missing_ok=True)  # دیسک را زود آزاد کن

        await st.update(
            f"🎉 **تمام شد!** {n} قسمت در Saved Messages آپلود شد.\n"
            f"برای اتصال: `cat {src.name}.part* > {src.name}`",
            force=True,
        )
    except asyncio.CancelledError:
        await st.update("🛑 **کار لغو شد.**", force=True)
    except Exception as e:  # noqa: BLE001
        await st.update(f"❌ **خطا:** {e}", force=True)
    finally:
        shutil.rmtree(job_dir, ignore_errors=True)


def is_saved_messages(event) -> bool:
    return event.chat_guid == app.guid


def short(url: str) -> str:
    return filename_from_response(url, {}) or url[:40]


async def worker():
    """کارها را یکی‌یکی از صف برمی‌دارد؛ با پایان هر کدام سراغ بعدی می‌رود."""
    global _current
    while True:
        url, size, parts = await _queue.get()
        _current = url
        try:
            await process(url, size, parts)
        except Exception as e:  # noqa: BLE001  (worker هرگز نباید بمیرد)
            try:
                await app.send_message("me", f"❌ خطای غیرمنتظره: {e}")
            except Exception:
                pass
        finally:
            _current = None
            _queue.task_done()


def ensure_worker():
    global _queue, _worker_task
    if _queue is None:
        _queue = asyncio.Queue()
    if _worker_task is None or _worker_task.done():
        _worker_task = asyncio.create_task(worker())


def clear_queue() -> int:
    n = 0
    while _queue is not None and not _queue.empty():
        _queue.get_nowait()
        _queue.task_done()
        n += 1
    return n


@app.on_new_message(IsText(), IsMe())
async def on_cmd(event):
    if not is_saved_messages(event):
        return
    text = (event.text or "").strip()
    reply = event.message_id

    if text.startswith("/cancelall"):
        n = clear_queue()
        _cancel.set()
        await app.send_message("me", f"🛑 لغو شد. {n} کار از صف حذف شد.", reply_to_message_id=reply)
        return

    if text.startswith("/cancel"):
        _cancel.set()
        return

    if text.startswith("/queue"):
        waiting = _queue.qsize() if _queue else 0
        cur = f"▶️ در حال اجرا: `{short(_current)}`\n" if _current else "😴 کاری در حال اجرا نیست.\n"
        await app.send_message("me", f"{cur}📋 در صف: **{waiting}** کار", reply_to_message_id=reply)
        return

    # هر خطی که لینک دارد = یک کار (چند خط در یک پیام هم پشتیبانی می‌شود)
    jobs, errors = [], []
    for line in text.splitlines():
        line = line.strip()
        if not (line.startswith("/dl") or URL_RE.fullmatch(line)):
            continue
        try:
            jobs.append(parse_command(line))
        except ValueError as e:
            errors.append(f"• {line[:50]}… → {e}")

    if errors:
        await app.send_message("me", "⚠️ این خط‌ها نامعتبر بودند:\n" + "\n".join(errors),
                               reply_to_message_id=reply)
    if not jobs:
        return

    ensure_worker()
    busy = (_current is not None) or (not _queue.empty())
    for job in jobs:
        await _queue.put(job)

    if busy or len(jobs) > 1:
        await app.send_message(
            "me",
            f"📋 **{len(jobs)}** کار به صف اضافه شد. در صف: **{_queue.qsize()}**"
            + (" (یک کار در حال اجراست)" if _current else ""),
            reply_to_message_id=reply,
        )


if __name__ == "__main__":
    WORK_DIR.mkdir(exist_ok=True)
    print("Shad splitter آماده است. لینک را در Saved Messages بفرستید.")
    app.run()
