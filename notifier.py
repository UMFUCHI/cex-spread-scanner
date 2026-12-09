"""Optional Telegram alerts. Without a token the scanner just logs to console and CSV.

Convergence messages are sent as replies to the original signal, so each
opportunity reads as one thread in the channel.
"""
import asyncio
import logging

import config

logger = logging.getLogger(__name__)

_queue: asyncio.Queue = asyncio.Queue()
_open_messages: dict[str, int] = {}


def enabled() -> bool:
    return bool(config.TELEGRAM_BOT_TOKEN and config.TELEGRAM_CHAT_ID)


async def notify(symbol: str, text: str, status: str) -> None:
    if enabled():
        await _queue.put((symbol, text, status))


async def telegram_worker() -> None:
    if not enabled():
        logger.info("[TELEGRAM] disabled (no TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID)")
        return
    from aiogram import Bot

    bot = Bot(token=config.TELEGRAM_BOT_TOKEN)
    while True:
        symbol, text, status = await _queue.get()
        try:
            reply_to = None if status == "OPEN" else _open_messages.get(symbol)
            msg = await bot.send_message(chat_id=config.TELEGRAM_CHAT_ID, text=text, reply_to_message_id=reply_to)
            if status == "OPEN":
                _open_messages[symbol] = msg.message_id
            else:
                _open_messages.pop(symbol, None)
        except Exception as e:
            logger.warning("[TELEGRAM] %s %s failed: %s", symbol, status, e)
        finally:
            _queue.task_done()
            await asyncio.sleep(1)  # stay under Telegram's rate limit
