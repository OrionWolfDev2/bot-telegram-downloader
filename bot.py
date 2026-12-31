import os, re, io, time, asyncio, signal
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.errors import MessageNotModifiedError, FloodWaitError

API_ID       = int(os.environ["API_ID"])
API_HASH     = os.environ["API_HASH"]
BOT_TOKEN    = os.environ["BOT_TOKEN"]
USER_SESSION = os.environ["USER_SESSION"]

SESSION_DIR = os.environ.get("SESSION_DIR", ".session")
os.makedirs(SESSION_DIR, exist_ok=True)
BOT_SESSION_PATH = os.path.join(SESSION_DIR, "bot")

bot  = TelegramClient(BOT_SESSION_PATH, API_ID, API_HASH).start(bot_token=BOT_TOKEN)
user = TelegramClient(StringSession(USER_SESSION), API_ID, API_HASH)
user.start()

LINK_PATTERN = re.compile(r'https?://t\.me/(?:c/)?([^/\s]+)/(\d+)')
MIN_EDIT_INTERVAL = 2.5


def human_size(n: float) -> str:
    for unit in ('B', 'KB', 'MB', 'GB'):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def make_progress(state, label):
    async def cb(current, total):
        now = time.monotonic()
        is_done = total and current >= total
        if not is_done and now - state.get('last_time', 0) < MIN_EDIT_INTERVAL:
            return
        state['last_time'] = now
        pct = (current / total * 100) if total else 0
        text = f"{label}\n{pct:5.1f}%  {human_size(current)} / {human_size(total or 0)}"
        try:
            state['msg'] = await state['msg'].edit(text)
        except MessageNotModifiedError:
            pass
        except FloodWaitError as e:
            await asyncio.sleep(e.seconds)
        except Exception:
            pass
    return cb


@bot.on(events.NewMessage(pattern=LINK_PATTERN))
async def handler(event):
    m = LINK_PATTERN.search(event.message.message.strip())
    if not m:
        return
    chat_part, msg_id = m.group(1), int(m.group(2))
    status = await event.reply("🔎 Resolviendo enlace…")

    try:
        entity = await user.get_entity(int(chat_part) if chat_part.isdigit() else chat_part)
        msg = await user.get_messages(entity, ids=msg_id)
        if not msg or not msg.media:
            await status.edit("❌ El mensaje no contiene archivo multimedia descargable.")
            return

        dl_state = {'msg': status, 'last_time': 0}
        await status.edit("⬇️ Descargando…")
        data = await user.download_media(
            msg, file=bytes,
            progress_callback=make_progress(dl_state, "⬇️ Descargando…"),
        )
        if not data:
            await status.edit("❌ La descarga falló (¿sin permiso de acceso?).")
            return

        filename = getattr(msg.file, 'name', None) or f'file_{msg_id}'
        status = await status.edit(f"⬆️ Subiendo…\nTotal: {human_size(len(data))}")
        up_state = {'msg': status, 'last_time': 0}

        await bot.send_file(
            event.chat_id, io.BytesIO(data),
            caption=msg.message or '',
            filename=filename,
            reply_to=event.message.id,
            progress_callback=make_progress(up_state, "⬆️ Subiendo…"),
        )
        try:
            await up_state['msg'].delete()
        except Exception:
            pass
    except Exception as e:
        try:
            await status.edit(f"❌ Error: {e}")
        except Exception:
            pass


async def main():
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass

    bot_task = asyncio.create_task(bot.run_until_disconnected())
    stop_task = asyncio.create_task(stop.wait())
    done, pending = await asyncio.wait(
        {bot_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
    )
    for t in pending:
        t.cancel()
    await bot.disconnect()
    await user.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
