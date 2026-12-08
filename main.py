
import os
import asyncio
import aiohttp
from datetime import datetime
from zoneinfo import ZoneInfo
import jdatetime
from maxrubika import Bot

TOKEN = os.getenv("BOT_TOKEN")
BASE_URL = "https://mybot-87vm.onrender.com"
PORT = int(os.getenv("PORT", 10000))

bot = Bot(TOKEN)
IRAN = ZoneInfo("Asia/Tehran")

clock_tasks = {}


def get_time():
    now = datetime.now(IRAN)
    return "🕒 ساعت ایران:\n" + now.strftime("%H:%M:%S")


def get_date():
    today = jdatetime.datetime.now()
    return (
        "📅 تاریخ امروز:\n"
        f"{today.year}/{today.month:02}/{today.day:02}"
    )


def stop_clock(chat_id):
    task = clock_tasks.pop(chat_id, None)
    if task and not task.done():
        task.cancel()


@bot.on_command("start")
async def start(bot, event):
    stop_clock(event.chat_id)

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
    chat_id = event.chat_id
    message_id = event.msg_id
    button_id = event.button_id

    if button_id == "show_time":
        stop_clock(chat_id)

        await bot.edit_message(
            chat_id,
            message_id,
            get_time()
        )

        clock_tasks[chat_id] = asyncio.create_task(
            live_clock(chat_id, message_id)
        )

    elif button_id == "show_date":
        stop_clock(chat_id)

        await bot.edit_message(
            chat_id,
            message_id,
            get_date()
        )


async def live_clock(chat_id, message_id):
    try:
        while True:
            await bot.edit_message(
                chat_id,
                message_id,
                get_time()
            )

            await asyncio.sleep(1)

    except asyncio.CancelledError:
        pass

    except Exception as e:
        print("CLOCK ERROR:", repr(e))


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
    # همان ثبت وب‌هوک نسخه موفق
    result = await bot.register_all_endpoints(BASE_URL)
    print("Webhook registration:", result)

    # Keep Alive
    asyncio.create_task(keep_alive())

    # همان پورت و تنظیمات نسخه موفق
    await bot.start(
        webhook_url=BASE_URL,
        webhook_path="/wk",
        host="0.0.0.0",
        port=PORT
    )


if __name__ == "__main__":
    asyncio.run(main())
    
