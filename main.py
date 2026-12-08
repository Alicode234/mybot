
import os
import asyncio
import aiohttp
from datetime import datetime
from zoneinfo import ZoneInfo
import jdatetime
from maxrubika import Bot

TOKEN = os.getenv("RUBIKA_TOKEN")
BASE_URL = "https://mybot-87vm.onrender.com"
PORT = int(os.getenv("PORT", 10000))

bot = Bot(TOKEN)
IRAN = ZoneInfo("Asia/Tehran")


@bot.on_command("start")
async def start(bot, event):
    await event.reply(
        "سلام! یکی از گزینه‌ها رو انتخاب کن:",
        inline_keypad=[
            [
                ("🕒 ساعت", "show_time", "Simple"),
                ("📅 تاریخ", "show_date", "Simple")
            ]
        ]
    )


@bot.on_callback()
async def callback(bot, event):
    now = datetime.now(IRAN)

    if event.button_id == "show_time":
        result = "🕒 ساعت ایران:\n" + now.strftime("%H:%M:%S")

    elif event.button_id == "show_date":
        today = jdatetime.datetime.now()
        result = (
            "📅 تاریخ امروز:\n"
            f"{today.year}/{today.month:02}/{today.day:02}"
        )
    else:
        return

    await event.reply(result)


async def keep_alive():
    await asyncio.sleep(600)

    while True:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    BASE_URL + "/",
                    timeout=aiohttp.ClientTimeout(total=20)
                ) as response:
                    print("PING:", response.status)

        except Exception as e:
            print("PING ERROR:", e)

        await asyncio.sleep(600)


async def main():
    # ثبت Webhook برای دریافت پیام‌ها و کلیک دکمه‌ها
    result = await bot.register_all_endpoints(BASE_URL)
    print("Webhook registration:", result)

    # Keep Alive
    asyncio.create_task(keep_alive())

    # اجرای واقعی Webhook، بدون Polling
    await bot.start(
        webhook_url=BASE_URL,
        webhook_path="/wk",
        host="0.0.0.0",
        port=PORT
    )


if __name__ == "__main__":
    asyncio.run(main())
    
