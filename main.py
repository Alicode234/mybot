
import os
import asyncio
import inspect
from datetime import datetime
from zoneinfo import ZoneInfo

import aiohttp
import jdatetime
from maxrubika import Bot


# ------------------ تنظیمات ------------------

TOKEN = os.getenv("BOT_TOKEN")
BASE_URL = "https://mybot-87vm.onrender.com"
PORT = int(os.getenv("PORT", "10000"))

IRAN_TZ = ZoneInfo("Asia/Tehran")

bot = Bot(TOKEN)

# نگهداری وظیفه ساعت برای هر چت
clock_tasks = {}


# ------------------ ابزارهای کمکی ------------------

async def call_method(method, *args, **kwargs):
    """پشتیبانی از متدهای همگام و ناهمگام کتابخانه."""
    result = method(*args, **kwargs)

    if inspect.isawaitable(result):
        result = await result

    return result


def get_message_id(result):
    """استخراج شناسه پیام از پاسخ ارسال پیام."""
    if isinstance(result, dict):
        message_id = result.get("message_id")

        if message_id:
            return str(message_id)

        data = result.get("data")
        if isinstance(data, dict):
            return str(data.get("message_id") or "")

    message_id = getattr(result, "message_id", None)

    if message_id:
        return str(message_id)

    data = getattr(result, "data", None)
    if data:
        return str(getattr(data, "message_id", "") or "")

    return None


def iran_now():
    return datetime.now(IRAN_TZ)


def get_clock_text():
    now = iran_now()
    return (
        "🕒 ساعت رسمی ایران\n\n"
        f"ساعت: {now.strftime('%H:%M:%S')}"
    )


def get_date_text():
    now = iran_now()
    jalali_date = jdatetime.date.fromgregorian(date=now.date())

    weekdays = [
        "دوشنبه", "سه‌شنبه", "چهارشنبه",
        "پنجشنبه", "جمعه", "شنبه", "یکشنبه"
    ]

    weekday = weekdays[now.weekday()]

    return (
        "📅 تاریخ امروز\n\n"
        f"{weekday}\n"
        f"{jalali_date.strftime('%Y/%m/%d')}"
    )


# ------------------ دکمه‌ها ------------------

INLINE_KEYPAD = {
    "rows": [
        {
            "buttons": [
                {
                    "id": "clock",
                    "type": "Simple",
                    "button_text": "🕒 ساعت"
                },
                {
                    "id": "date",
                    "type": "Simple",
                    "button_text": "📅 تاریخ"
                }
            ]
        }
    ]
}


# ------------------ مدیریت ساعت زنده ------------------

async def clock_updater(chat_id, message_id):
    try:
        while True:
            text = get_clock_text()

            await call_method(
                bot.edit_message,
                chat_id,
                message_id,
                text
            )

            await asyncio.sleep(1)

    except asyncio.CancelledError:
        pass

    except Exception as error:
        print(f"Clock update error: {error}")


def stop_clock(chat_id):
    task = clock_tasks.pop(chat_id, None)

    if task and not task.done():
        task.cancel()


# ------------------ دریافت پیام‌ها و کلیک‌ها ------------------

@bot.on_message()
async def handle_message(bot_instance, event):

    try:
        chat_id = event.chat_id
        text = event.text or ""

        # دستور شروع
        if text.strip().split()[0] == "/start" if text.strip() else False:

            stop_clock(chat_id)

            result = await call_method(
                bot.send_message,
                chat_id=chat_id,
                text="سلام! خوش اومدی 🌹\n\nیکی از گزینه‌های زیر رو انتخاب کن:",
                inline_keypad=INLINE_KEYPAD
            )

            message_id = get_message_id(result)

            if not message_id:
                print("Could not extract message_id:", result)

            return

        # دریافت شناسه دکمه شیشه‌ای
        button_id = (
            getattr(event, "callback_button_id", None)
            or getattr(event, "button_id", None)
        )

        message_id = (
            getattr(event, "msg_id", None)
            or getattr(event, "message_id", None)
        )

        if not button_id or not message_id:
            return

        message_id = str(message_id)

        # دکمه ساعت
        if button_id == "clock":

            stop_clock(chat_id)

            await call_method(
                bot.edit_message,
                chat_id,
                message_id,
                get_clock_text()
            )

            clock_tasks[chat_id] = asyncio.create_task(
                clock_updater(chat_id, message_id)
            )

        # دکمه تاریخ
        elif button_id == "date":

            stop_clock(chat_id)

            await call_method(
                bot.edit_message,
                chat_id,
                message_id,
                get_date_text()
            )

    except Exception as error:
        print(f"Handler error: {error}")


# ------------------ Keep Alive ------------------

async def keep_alive():
    """درخواست دوره‌ای به آدرس سرویس."""
    timeout = aiohttp.ClientTimeout(total=20)

    async with aiohttp.ClientSession(timeout=timeout) as session:
        while True:
            await asyncio.sleep(600)

            try:
                async with session.get(BASE_URL) as response:
                    print("Keep-alive status:", response.status)

            except Exception as error:
                print("Keep-alive error:", error)


# ------------------ اجرای اصلی ------------------

async def main():

    if not TOKEN:
        raise RuntimeError("متغیر BOT_TOKEN در محیط تنظیم نشده است.")

    try:
        # ثبت آدرس وب‌هوک در روبیکا
        result = await call_method(
            bot.register_all_endpoints,
            BASE_URL
        )

        print("Webhook registration:", result)

        # اجرای درخواست دوره‌ای
        asyncio.create_task(keep_alive())

        # اجرای سرور وب‌هوک خود MAXRubika
        print(f"Bot starting on port {PORT}...")

        await bot.start(
            webhook_url=BASE_URL,
            webhook_path="/wk",
            host="0.0.0.0",
            port=PORT
        )

    except Exception as error:
        print("Main error:", error)
        raise


if __name__ == "__main__":
    asyncio.run(main())
    
