import os
from maxrubika import Bot

TOKEN = os.environ["RUBIKA_BOT_TOKEN"]

bot = Bot(TOKEN)


@bot.on_command("start")
async def start_command(bot, event):
    await event.reply("خوش اومدی! 🎉💕")


@bot.on_message()
async def echo(bot, event):
    await event.reply(f"گفتی: {event.text}")


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "10000"))

    bot.run(
        webhook_url=os.environ["WEBHOOK_URL"],
        webhook_path="/wk",
        host="0.0.0.0",
        port=port
  )
