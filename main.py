
import os
import asyncio
import aiohttp
import jdatetime

from datetime import datetime
from zoneinfo import ZoneInfo
from aiohttp import web
from maxrubika import Bot

TOKEN = os.getenv("RUBIKA_TOKEN")
PORT = int(os.getenv("PORT", 10000))

BASE_URL = "https://mybot-87vm.onrender.com"
WEBHOOK_URL = BASE_URL + "/wk"

bot = Bot(TOKEN)
IRAN = ZoneInfo("Asia/Tehran")

# وضعیت پیام‌های زنده
active_messages = {}
message_tasks = {}


def get_keyboard():
    return [
        [
            ("🕒 ساعت", "show_time", "Simple"),
            ("📅 تاریخ", "show_date", "Simple")
        ]
    ]


def get_content(mode):
    now = datetime.now(IRAN)

    if mode == "time":
        return (
            "سلام 👋\n\n"
            "🕒 ساعت دقیق ایران:\n"
            f"{now.strftime('%H:%M:%S')}"
        )

    today = jdatetime.datetime.now()
    return (
        "سلام 👋\n\n"
        "📅 تاریخ امروز:\n"
        f"{today.year}/{today.month:02}/{today.day:02}"
    )


async def live_update(chat_id, message_id, mode):
    while True:
        try:
            text = get_content(mode)

            await bot.edit_message(
                chat_id=chat_id,
                message_id=message_id,
                text=text
            )

        except Exception as e:
            print("Edit Error:", e)

        await asyncio.sleep(1)


@bot.on_command("start")
async def start(bot, event):

    sent = await bot.send_message(
        chat_id=event.chat_id,
        text="سلام 👋\n\nیکی از گزینه‌ها رو انتخاب کن:",
        inline_keypad=get_keyboard()
    )

    print("Start message:", sent)


@bot.on_callback()
async def callback(bot, event):

    button = (
        event.button_id
        or event.callback_button_id
    )

    if button not in ("show_time", "show_date"):
        return

    mode = "time" if button == "show_time" else "date"

    # شناسه پیام اصلی که دکمه روی آن کلیک شده
    message_id = event.msg_id

    # توقف آپدیت قبلی در همین چت
    old_task = message_tasks.get(event.chat_id)

    if old_task:
        old_task.cancel()

    # ویرایش همان پیام
    await bot.edit_message(
        chat_id=event.chat_id,
        message_id=message_id,
        text=get_content(mode)
    )

    # شروع آپدیت زنده
    task = asyncio.create_task(
        live_update(event.chat_id, message_id, mode)
    )

    message_tasks[event.chat_id] = task


# صفحه سلامت Render
async def health(request):
    return web.Response(text="Bot is alive!")


async def keep_alive():
    await asyncio.sleep(600)

    while True:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    BASE_URL + "/health",
                    timeout=aiohttp.ClientTimeout(total=20)
                ) as response:
                    print("Keep Alive:", response.status)

        except Exception as e:
            print("Keep Alive Error:", e)

        await asyncio.sleep(600)


async def main():

    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(app=runner, host="0.0.0.0", port=PORT)
    await site.start()

    # ثبت Webhook
    result = await bot.register_all_endpoints(BASE_URL)
    print("Webhook:", result)

    # Keep Alive
    asyncio.create_task(keep_alive())

    # اجرای Webhook بدون Polling
    await bot.start(
        webhook_url=BASE_URL,
        webhook_path="/wk",
        host="0.0.0.0",
        port=PORT
    )


if __name__ == "__main__":
    asyncio.run(main())
    
