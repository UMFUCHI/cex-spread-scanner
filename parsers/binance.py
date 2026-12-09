import asyncio
import json
import websockets
import logging
import random
from curl_cffi.requests import AsyncSession

from scanner import on_price_update
from config import symbol_update_delay, min_volume
from parsers.market_utils import normalize_symbol, update_liquid_set, should_emit, subscription_sleep
from parsers.subscription_manager import SubscriptionManager

logger = logging.getLogger()


async def binance_futures_monitor():
    logger.info("[BINANCE] Starting futures monitor...")
    uri = "wss://fstream.binance.com/ws"

    subscribe_msg = {
        "method": "SUBSCRIBE",
        "params": [
            "!bookTicker",
            "!markPrice@arr"
        ],
        "id": 1
    }

    interval_cache = {}
    funding_cache = {}
    volume_cache = {}
    liquid_set = set()
    last_emit = {}

    async def fetch_funding_intervals():
        url = "https://fapi.binance.com/fapi/v1/fundingInfo"
        async with AsyncSession() as session:
            try:
                resp = await session.get(url, timeout=15)
                resp.raise_for_status()

                data = resp.json()

                for item in data:
                    symbol = item.get("symbol")
                    if not symbol:
                        continue

                    interval_h = float(item.get("fundingIntervalHours", 8.0))
                    interval_cache[symbol] = interval_h

            except Exception as e:
                logger.warning(f"[BINANCE] Failed to load funding intervals: {e}")


    async def fetch_volumes():
        url = "https://fapi.binance.com/fapi/v1/ticker/24hr"
        async with AsyncSession() as session:
            try:
                resp = await session.get(url, timeout=15)
                resp.raise_for_status()

                data = resp.json()
                for item in data:
                    symbol = item.get("symbol")
                    if not symbol:
                        continue
                    try:
                        volume_cache[symbol] = float(item.get("quoteVolume", 0))
                    except Exception:
                        volume_cache[symbol] = 0

                update_liquid_set(liquid_set, volume_cache, min_volume, volume_cache.keys())

            except Exception as e:
                logger.warning(f"[BINANCE] Failed to load volumes: {e}")


    async def symbol_updater():
        while True:
            await fetch_volumes()
            await subscription_sleep(symbol_update_delay * 3600)


    async def funding_updater():
        while True:
            await fetch_funding_intervals()
            await subscription_sleep(symbol_update_delay * 3600)


    async def websocket_reader(ws):
        async for message in ws:
            data = None
            try:
                data = json.loads(message)
            except Exception:
                continue

            if isinstance(data, list):
                for ticker in data:
                    symbol = ticker.get("s")
                    if not symbol:
                        continue

                    funding_raw = float(ticker.get("r", 0))
                    interval_h = interval_cache.get(symbol, 8.0)
                    funding_hourly = funding_raw / interval_h if interval_h > 0 else funding_raw
                    funding_cache[symbol] = funding_hourly
                continue

            symbol = data.get("s")
            if not symbol:
                continue

            bid = float(data.get("b", 0))
            ask = float(data.get("a", 0))
            bid_size = data.get("B")
            ask_size = data.get("A")

            if bid <= 0 or ask <= 0:
                continue
            if ask < bid:
                continue

            volume = volume_cache.get(symbol, 0)
            if volume < min_volume:
                continue

            funding = funding_cache.get(symbol)
            if funding is None:
                continue
            symbol_norm = normalize_symbol(symbol)

            if not should_emit(last_emit, symbol_norm, bid, ask, funding):
                continue

            logger.debug(f'[BINANCE] {symbol_norm} | BID {bid} | ASK {ask} | funding={funding}')
            await on_price_update("binance", symbol_norm, bid, ask, funding, bid_size=bid_size, ask_size=ask_size)


    async def subscribe_noop(ws, symbols):
        return


    async def unsubscribe_noop(ws, symbols):
        return


    async def _ping_loop(ws):
        """Send explicit ping every 90s. Stops naturally when ws is closed."""
        while True:
            await asyncio.sleep(90)
            try:
                await ws.ping()
            except Exception:
                break


    async def subscription_worker(ws, manager):
        while True:
            await manager.sync(ws, liquid_set)
            await subscription_sleep(5)


    asyncio.create_task(symbol_updater())
    asyncio.create_task(funding_updater())

    await asyncio.sleep(5)

    while True:
        try:
            async with websockets.connect(
                uri,
                ping_interval=None,
                ping_timeout=None,
                max_size=None
            ) as ws:

                await ws.send(json.dumps(subscribe_msg))

                manager = SubscriptionManager(subscribe_noop, unsubscribe_noop)

                ping_task = asyncio.create_task(_ping_loop(ws))
                sub_task = asyncio.create_task(subscription_worker(ws, manager))
                reader_task = asyncio.create_task(websocket_reader(ws))

                try:
                    await reader_task
                finally:
                    for t in (ping_task, sub_task):
                        if t and not t.done():
                            t.cancel()
                            try:
                                await t
                            except asyncio.CancelledError:
                                pass

        except Exception as e:
            logger.warning(f"[BINANCE] reconnect: {e}")
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(binance_futures_monitor())
