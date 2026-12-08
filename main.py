
import os
import asyncio
from datetime import datetime
from zoneinfo import ZoneInfo

import aiohttp
import jdatetime
from maxrubika import Bot


# ================= تنظیمات =================

TOKEN = os.getenv("BOT_TOKEN")

BASE_URL = os.getenv(
    "RENDER_EXTERNAL_URL",
    "https://mybot-87vm.onrender.com"
).strip().rstrip("/")

PORT = int(os.getenv("PORT", "10000"))

IRAN_TIMEZONE = ZoneInfo("Asia/Tehran")

bot = Bot(TOKEN)

clock_tasks = {}


# ================= تاریخ و ساعت =================

def iran_now():
    return datetime.now(IRAN_TIMEZONE)


def clock_text():
    now = iran_now()

    return (
        "🕒 ساعت رسمی ایران\n\n"
        f"⏰ {now.strftime('%H:%M:%S')}"
    )


def date_text():
    now = iran_now()

    jalali = jdatetime.date.fromgregorian(
        date=now.date()
    )

    weekdays = [
        "دوشنبه",
        "سه‌شنبه",
        "چهارشنبه",
        "پنجشنبه",
        "جمعه",
        "شنبه",
        "یکشنبه"
    ]

    return (
        "📅 تاریخ امروز\n\n"
        f"روز: {weekdays[now.weekday()]}\n"
        f"تاریخ: {jalali.strftime('%Y/%m/%d')}"
    )


# ================= دکمه‌ها =================

KEYBOARD = [
    [
        ("🕒 ساعت", "clock"),
        ("📅 تاریخ", "date")
    ]
]


# ================= ابزارها =================

def stop_clock(chat_id):
    task = clock_tasks.pop(chat_id, None)

    if task and not task.done():
        task.cancel()


def extract_message_id(result):
    if isinstance(result, dict):
        if result.get("message_id"):
            return str(result["message_id"])

        data = result.get("data")

        if isinstance(data, dict):
            if data.get("message_id"):
                return str(data["message_id"])

    message_id = getattr(result, "message_id", None)

    if message_id:
        return str(message_id)

    data = getattr(result, "data", None)

    if data:
        message_id = getattr(data, "message_id", None)

        if message_id:
            return str(message_id)

    return None


# ================= دستور start =================

@bot.on_command("start")
async def start_handler(bot, event):

    chat_id = event.chat_id

    stop_clock(chat_id)

    result = await bot.send_message(
        chat_id=chat_id,
        text="سلام! خوش اومدی 🌹\n\nیکی از گزینه‌های زیر رو انتخاب کن:",
        inline_keypad=KEYBOARD
    )

    message_id = extract_message_id(result)

    print("Start message result:", result)
    print("Message ID:", message_id)

    if not message_id:
        print("خطا: شناسه پیام از پاسخ ارسال استخراج نشد.")


# ================= ساعت زنده =================

async def update_clock(chat_id, message_id):

    try:
        while True:

            await bot.edit_message(
                chat_id,
                message_id,
                clock_text()
            )

            await asyncio.sleep(1)

    except asyncio.CancelledError:
        pass

    except Exception as error:
        print("Clock error:", repr(error))


# ================= کلیک دکمه‌ها =================

@bot.on_callback()
async def callback_handler(bot, event):

    chat_id = event.chat_id
    message_id = event.msg_id

    button_id = (
        event.callback_button_id
        or event.button_id
    )

    print(
        "Callback:",
        "chat_id =", chat_id,
        "message_id =", message_id,
        "button_id =", button_id
    )

    if not message_id or not button_id:
        return

    message_id = str(message_id)

    # انتخاب ساعت
    if button_id == "clock":

        stop_clock(chat_id)

        await bot.edit_message(
            chat_id,
            message_id,
            clock_text()
        )

        clock_tasks[chat_id] = asyncio.create_task(
            update_clock(chat_id, message_id)
        )

    # انتخاب تاریخ
    elif button_id == "date":

        stop_clock(chat_id)

        await bot.edit_message(
            chat_id,
            message_id,
            date_text()
        )


# ================= Keep Alive =================

async def keep_alive():

    timeout = aiohttp.ClientTimeout(total=20)

    async with aiohttp.ClientSession(timeout=timeout) as session:

        while True:

            await asyncio.sleep(600)

            try:
                async with session.get(BASE_URL) as response:
                    print("Keep Alive:", response.status)

            except Exception as error:
                print("Keep Alive Error:", repr(error))


# ================= اجرای ربات =================

async def main():

    if not TOKEN:
        raise RuntimeError(
            "متغیر BOT_TOKEN در Render تنظیم نشده است."
        )

    print("MAXRubika Webhook Bot")
    print("BASE_URL:", repr(BASE_URL))
    print("Webhook URL:", BASE_URL + "/wk")
    print("PORT:", PORT)

    asyncio.create_task(keep_alive())

    await bot.start(
        webhook_url=BASE_URL,
        webhook_path="/wk",
        host="0.0.0.0",
        port=PORT
    )


if __name__ == "__main__":
    asyncio.run(main())
    
