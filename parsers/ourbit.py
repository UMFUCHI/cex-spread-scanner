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

symbols = []
turnover_cache = {}
liquid_set = set()

funding_cache = {}
funding_lock = asyncio.Lock()

best_bid = {}
best_ask = {}
best_bid_size = {}
best_ask_size = {}
last_emit = {}


async def fetch_symbols():
    global symbols, turnover_cache

    url = "https://futures.ourbit.com/api/v1/contract/ticker"

    while True:
        new_symbols = []
        new_turnover = {}

        async with AsyncSession() as session:
            try:
                r = await session.get(url)
                data = r.json()

                for item in data["data"]:
                    s = item["symbol"]

                    if s.endswith("USDT"):
                        new_symbols.append(s)

                        vol = item.get("amount24", 0)

                        try:
                            new_turnover[s] = float(vol)
                        except Exception:
                            new_turnover[s] = 0

            except Exception as e:
                logger.info(f"[OURBIT] symbol fetch error {e}")

        symbols = new_symbols
        turnover_cache = new_turnover
        update_liquid_set(liquid_set, turnover_cache, min_volume, symbols)
        # update_liquid_set(turnover_cache, liquid_set, min_volume, symbols)
        await subscription_sleep(symbol_update_delay * 3600)


async def get_funding():
    url = "https://futures.ourbit.com/api/v1/contract/funding_rate"

    async with AsyncSession() as session:
        try:
            r = await session.get(url)
            data = r.json()

            if data.get("code") == 0:
                return data["data"]

        except Exception as e:
            logger.info(f"[OURBIT] funding error {e}")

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
                new_cache[sym] = funding / cycle

            async with funding_lock:
                funding_cache.clear()
                funding_cache.update(new_cache)
        except Exception as e:
            logger.error(f"[OURBIT] funding update error {e}")

        await asyncio.sleep(600)


async def heartbeat(ws):
    while True:
        try:
            await asyncio.sleep(15)
            await ws.send(json.dumps({"method": "ping"}))
        except Exception:
            break


async def subscribe_books(ws, symbols_batch):
    for s in symbols_batch:
        try:
            msg = {
                "method": "sub.depth",
                "param": {
                    "symbol": s,
                    "limit": 5
                }
            }

            await ws.send(json.dumps(msg))
            await asyncio.sleep(0.01)

        except Exception as e:
            logger.info(f"[OURBIT] subscribe error {s} {e}")


async def unsubscribe_books(ws, symbols_batch):
    for s in symbols_batch:
        try:
            msg = {
                "method": "unsub.depth",
                "param": {
                    "symbol": s,
                    "limit": 5
                }
            }

            await ws.send(json.dumps(msg))
            await asyncio.sleep(0.01)

        except Exception as e:
            logger.info(f"[OURBIT] unsubscribe error {s} {e}")


async def websocket_reader(ws):
    async for message in ws:
        try:
            raw = json.loads(message)
        except Exception:
            continue

        if raw.get("channel") != "push.depth":
            continue

        symbolr = raw.get("symbol")
        if not symbolr:
            continue

        data = raw.get("data", {})

        bids = data.get("bids", [])
        asks = data.get("asks", [])

        if bids:
            try:
                best_bid[symbolr] = float(bids[0][0])
                best_bid_size[symbolr] = float(bids[0][1]) if len(bids[0]) > 1 else None
            except Exception:
                pass

        if asks:
            try:
                best_ask[symbolr] = float(asks[0][0])
                best_ask_size[symbolr] = float(asks[0][1]) if len(asks[0]) > 1 else None
            except Exception:
                pass

        bid = best_bid.get(symbolr)
        ask = best_ask.get(symbolr)

        if bid is None or ask is None:
            continue

        volume = turnover_cache.get(symbolr, 0)
        if volume < min_volume:
            continue

        async with funding_lock:
            funding = funding_cache.get(symbolr)

        if funding is None:
            continue

        symbol = normalize_symbol(symbolr, remove_underscores=True)

        if not should_emit(last_emit, symbol, bid, ask, funding):
            continue

        logger.debug(f'[OURBIT] {symbol} | BID {bid} | ASK {ask} | funding={funding}')
        await on_price_update("ourbit", symbol, bid, ask, funding, bid_size=best_bid_size.get(symbolr), ask_size=best_ask_size.get(symbolr),)


async def subscription_worker(ws, manager):
    while True:
        await manager.sync(ws, list(liquid_set))
        await subscription_sleep(5)


async def ourbit_futures_monitor():
    logger.info("[OURBIT] Starting futures monitor...")

    asyncio.create_task(fetch_symbols())
    asyncio.create_task(funding_updater())

    while not symbols:
        await asyncio.sleep(1)

    uri = "wss://futures.ourbit.com/ws"

    while True:
        try:
            async with websockets.connect(
                uri,
                ping_interval=None,
                ping_timeout=None,
                max_size=None
            ) as ws:

                manager = SubscriptionManager(subscribe_books, unsubscribe_books, chunk_size=200)

                hb_task = asyncio.create_task(heartbeat(ws))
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

                    if hb_task and not hb_task.done():
                        hb_task.cancel()
                        try:
                            await hb_task
                        except asyncio.CancelledError:
                            pass

        except Exception:
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(ourbit_futures_monitor())
