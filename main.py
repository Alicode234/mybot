
import os
import asyncio
import aiohttp
from datetime import datetime
from zoneinfo import ZoneInfo
from aiohttp import web
from maxrubika import Bot
import jdatetime

TOKEN = os.getenv("RUBIKA_TOKEN")
PORT = int(os.getenv("PORT", 10000))

bot = Bot(TOKEN)
IRAN = ZoneInfo("Asia/Tehran")

# دستور شروع
@bot.on_command("start")
async def start(bot, event):
    await bot.send_message(
        chat_id=event.chat_id,
        text="سلام! یکی از گزینه‌ها رو انتخاب کن:",
        inline_keypad=[
            [
                ("🕒 ساعت", "show_time"),
                ("📅 تاریخ", "show_date")
            ]
        ]
    )

# دریافت کلیک دکمه شیشه‌ای
@bot.on_callback()
async def callback(bot, event):
    now = datetime.now(IRAN)

    if event.button_id == "show_time":
        text = "🕒 ساعت ایران:\n" + now.strftime("%H:%M:%S")

    elif event.button_id == "show_date":
        today = jdatetime.date.today()
        text = (
            "📅 تاریخ امروز:\n"
            f"{today.year}/{today.month:02}/{today.day:02}"
        )
    else:
        return

    await bot.send_message(
        chat_id=event.chat_id,
        text=text
    )

# صفحه سلامت Render
async def health(request):
    return web.Response(text="Bot is alive!")

# حلقه درخواست GET
async def keep_alive():
    await asyncio.sleep(600)

    while True:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    "https://mybot-87vm.onrender.com/health",
                    timeout=aiohttp.ClientTimeout(total=20)
                ) as response:
                    print("Ping:", response.status)

        except Exception as e:
            print("Ping Error:", e)

        await asyncio.sleep(600)

# اجرای سرور و ربات
async def main():
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()

    asyncio.create_task(keep_alive())

    print("Web server started!")

    await bot.start()


if __name__ == "__main__":
    asyncio.run(main())
                    
