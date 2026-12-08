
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

# وظایف ساعت زنده
clock_tasks = {}


# ---------------- ساعت و تاریخ ----------------

def get_time():
    now = datetime.now(IRAN)
    return (
        "🕒 ساعت ایران:\n\n"
        + now.strftime("%H:%M:%S")
    )


def get_date():
    now = datetime.now(IRAN)

    today = jdatetime.date.fromgregorian(
        date=now.date()
    )

    return (
        "📅 تاریخ امروز:\n\n"
        f"{today.year}/{today.month:02}/{today.day:02}"
    )


# ---------------- توقف ساعت قبلی ----------------

def stop_clock(key):
    task = clock_tasks.pop(key, None)

    if task and not task.done():
        task.cancel()


# ---------------- دستور شروع ----------------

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


# ---------------- ساعت زنده ----------------

async def live_clock(chat_id, message_id, key):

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

    except Exception as error:
        print("CLOCK ERROR:", repr(error))

    finally:
        if clock_tasks.get(key) is asyncio.current_task():
            clock_tasks.pop(key, None)


# ---------------- کلیک دکمه‌ها ----------------

@bot.on_callback()
async def callback(bot, event):

    chat_id = event.chat_id
    message_id = event.msg_id
    button_id = event.button_id

    print(
        "BUTTON CLICK:",
        button_id,
        "CHAT:",
        chat_id,
        "MESSAGE:",
        message_id
    )

    if not chat_id or not message_id:
        print("ERROR: chat_id or message_id is missing")
        return

    key = (chat_id, message_id)

    # دکمه ساعت
    if button_id == "show_time":

        stop_clock(key)

        # ویرایش همان پیام
        await bot.edit_message(
            chat_id,
            message_id,
            get_time()
        )

        # به‌روزرسانی ساعت هر ثانیه
        clock_tasks[key] = asyncio.create_task(
            live_clock(chat_id, message_id, key)
        )

    # دکمه تاریخ
    elif button_id == "show_date":

        stop_clock(key)

        # ویرایش همان پیام
        await bot.edit_message(
            chat_id,
            message_id,
            get_date()
        )


# ---------------- Keep Alive ----------------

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

        except Exception as error:
            print("PING ERROR:", repr(error))

        await asyncio.sleep(600)


# ---------------- اجرای ربات ----------------


async def main():
    if not TOKEN:
        raise RuntimeError("RUBIKA_TOKEN تنظیم نشده است.")

    webhook_url = BASE_URL.rstrip("/") + "/wk"

    print("BASE_URL:", repr(BASE_URL))
    print("WEBHOOK_URL:", repr(webhook_url))
    print("TOKEN exists:", bool(TOKEN))
    print("TOKEN length:", len(TOKEN) if TOKEN else 0)

    # ابتدا سرور وب‌هوک را اجرا می‌کنیم
    server_task = asyncio.create_task(
        bot.start(
            webhook_url=BASE_URL,
            webhook_path="/wk",
            host="0.0.0.0",
            port=PORT
        )
    )

    # فرصت می‌دهیم سرور بالا بیاید
    await asyncio.sleep(3)

    if server_task.done():
        print("Webhook server stopped unexpectedly.")
        await server_task
        return

    print("Webhook server started. Registering endpoints...")

    try:
        result1 = await bot.update_bot_endpoints(
            url=webhook_url,
            endpoint_type="ReceiveUpdate"
        )
        print("ReceiveUpdate result:", result1)

        result2 = await bot.update_bot_endpoints(
            url=webhook_url,
            endpoint_type="ReceiveInlineMessage"
        )
        print("ReceiveInlineMessage result:", result2)

    except Exception as e:
        print("ENDPOINT REGISTRATION ERROR:", repr(e))
        raise

    asyncio.create_task(keep_alive())

    await server_task


if __name__ == "__main__":
    asyncio.run(main())
