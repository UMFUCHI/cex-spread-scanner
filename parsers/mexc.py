import asyncio
import json
import websockets
from curl_cffi.requests import AsyncSession
import logging
import random

from scanner import on_price_update
from config import symbol_update_delay, min_volume
from parsers.market_utils import normalize_symbol, update_liquid_set, should_emit, subscription_sleep
from parsers.subscription_manager import SubscriptionManager

logger = logging.getLogger()

symbols = []
turnover_cache = {}
liquid_set = set()

funding_cache = {}
interval_cache = {}

funding_lock = asyncio.Lock()
last_emit = {}


async def fetch_symbols():
    global symbols, turnover_cache
    url = "https://futures.mexc.com/api/v1/contract/ticker"

    while True:
        new_symbols = []
        new_turnover = {}
        async with AsyncSession() as session:
            try:
                resp = await session.get(url, timeout=15)
                data = resp.json()

                if data.get("success"):
                    for item in data["data"]:
                        s = item.get("symbol")
                        if s and s.endswith("_USDT"):
                            new_symbols.append(s)
                            turnover = item.get("amount24") or 0

                            try:
                                new_turnover[s] = float(turnover)
                            except Exception:
                                new_turnover[s] = 0
            except Exception as e:
                logger.info(f"[MEXC] symbol fetch error {e}")

        symbols = new_symbols
        turnover_cache = new_turnover
        update_liquid_set(liquid_set, turnover_cache, min_volume, symbols)

        await subscription_sleep(symbol_update_delay * 3600)


async def get_funding():
    url = "https://futures.mexc.com/api/v1/contract/funding_rate"
    async with AsyncSession() as session:
        try:
            resp = await session.get(url, timeout=15)
            data = resp.json()
            if data.get("success"):
                return data["data"]

        except Exception as e:
            logger.info(f"[MEXC] funding error {e}")

    return []


async def funding_updater():
    global funding_cache
    while True:
        try:
            data = await get_funding()
            new_cache = {}
            for item in data:
                sym = item["symbol"]
                funding = float(item["fundingRate"])
                cycle = item.get("collectCycle", 8)
                funding_hour = funding / cycle
                new_cache[sym] = funding_hour

            async with funding_lock:
                funding_cache.clear()
                funding_cache.update(new_cache)

        except Exception as e:
            logger.error(f"[MEXC] funding update error {e}")

        await asyncio.sleep(600)


async def subscribe(ws, symbols_batch):
    for s in symbols_batch:
        try:
            msg = {
                "method": "sub.ticker",
                "param": {
                    "symbol": s
                }
            }

            await ws.send(json.dumps(msg))
            await asyncio.sleep(0.01)

        except Exception as e:
            logger.info(f"[MEXC] subscribe error {s} {e}")


async def unsubscribe(ws, symbols_batch):
    for s in symbols_batch:
        try:
            msg = {
                "method": "unsub.ticker",
                "param": {
                    "symbol": s
                }
            }

            await ws.send(json.dumps(msg))
            await asyncio.sleep(0.01)

        except Exception as e:
            logger.info(f"[MEXC] unsubscribe error {s} {e}")


async def ping_loop(ws):
    try:
        while True:
            await asyncio.sleep(10)
            if ws and getattr(ws, "open", False):
                await ws.send(json.dumps({"method": "ping"}))

    except asyncio.CancelledError:
        return


async def websocket_reader(ws):
    async for raw in ws:
        try:
            msg = json.loads(raw)
        except Exception:
            continue

        if msg.get("channel") != "push.ticker":
            continue

        data = msg.get("data")
        if not data:
            continue

        symbol = data.get("symbol")
        if not symbol:
            continue

        try:
            bid = float(data["bid1"])
            ask = float(data["ask1"])
            bid_size = data.get("bid1Size") or data.get("bidSize")
            ask_size = data.get("ask1Size") or data.get("askSize")
        except Exception:
            continue

        if bid <= 0 or ask <= 0:
            continue

        volume = turnover_cache.get(symbol, 0)
        if volume < min_volume:
            continue

        async with funding_lock:
            funding = funding_cache.get(symbol)
        if funding is None:
            continue

        symbol_clean = normalize_symbol(symbol, remove_underscores=True)

        if not should_emit(last_emit, symbol_clean, bid, ask, funding):
            continue
        
        logger.debug(f'[MEXC] {symbol_clean} | BID {bid} | ASK {ask} | funding={funding}')
        await on_price_update("mexc", symbol_clean, bid, ask, funding, bid_size=bid_size, ask_size=ask_size)


async def subscription_worker(ws, manager):
    while True:
        await manager.sync(ws, list(liquid_set))
        await subscription_sleep(5)


async def mexc_futures_monitor():
    logger.info("[MEXC] Starting futures monitor...")

    asyncio.create_task(fetch_symbols())
    asyncio.create_task(funding_updater())

    while not symbols:
        await asyncio.sleep(1)

    while True:
        try:
            async with websockets.connect(
                "wss://futures.mexc.com/edge",
                ping_interval=None,
                ping_timeout=None,
                max_size=None
            ) as ws:

                manager = SubscriptionManager(subscribe, unsubscribe, chunk_size=200)

                ping_task = asyncio.create_task(ping_loop(ws))
                sub_task = asyncio.create_task(subscription_worker(ws, manager))
                reader_task = asyncio.create_task(websocket_reader(ws))

                try:
                    await reader_task
                finally:
                    if sub_task and not sub_task.done():
                        sub_task.cancel()
                        try:
                            await sub_task
                        except asyncio.CancelledError:
                            pass

                    if ping_task and not ping_task.done():
                        ping_task.cancel()
                        try:
                            await ping_task
                        except asyncio.CancelledError:
                            pass

        except Exception:
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(mexc_futures_monitor())
