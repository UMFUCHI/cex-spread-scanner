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

funding_cache = {}
interval_cache = {}
volume_cache = {}
liquid_set = set()

best_bid = {}
best_ask = {}
best_bid_size = {}
best_ask_size = {}

funding_lock = asyncio.Lock()
volume_lock = asyncio.Lock()
last_emit = {}


async def fetch_symbols():
    global symbols
    url = "https://www.xt.com/fapi/market/v1/public/q/tickers"
    while True:

        new_symbols = []
        new_volumes = {}

        async with AsyncSession() as client:
            try:
                r = await client.get(url)
                data = r.json()
                for item in data["result"]:
                    s = item["s"]
                    if not s.endswith("_usdt"):
                        continue
                    new_symbols.append(s)

                    try:
                        new_volumes[s] = float(item.get("v", 0))
                    except Exception:
                        new_volumes[s] = 0

            except Exception as e:
                logger.info(f"[XT] symbol fetch error {e}")

        symbols = new_symbols
        async with volume_lock:
            volume_cache.clear()
            volume_cache.update(new_volumes)

        update_liquid_set(liquid_set, new_volumes, min_volume, new_symbols)

        await subscription_sleep(symbol_update_delay * 3600)


async def get_funding():
    url = "https://www.xt.com/fapi/market/v1/public/q/funding-rate-record?limit=9999"
    async with AsyncSession() as session:
        try:
            resp = await session.get(url)
            data = resp.json()
            if data.get("returnCode") == 0:
                return data["result"]["items"]
        except Exception as e:
            logger.info(f"[XT] funding error {e}")
    return []


async def funding_updater():
    global funding_cache
    while True:
        try:
            data = await get_funding()
            new_cache = {}
            new_intervals = {}
            for item in data:
                sym = item["symbol"]

                funding = float(item["fundingRate"])
                interval_h = item["collectionInternal"] / 3600
                if interval_h <= 0:
                    interval_h = 8

                new_intervals[sym] = interval_h
                new_cache[sym] = funding / interval_h
            async with funding_lock:
                funding_cache.clear()
                funding_cache.update(new_cache)
                interval_cache.clear()
                interval_cache.update(new_intervals)

        except Exception as e:
            logger.error(f"[XT] funding update error {e}")

        await asyncio.sleep(600)


async def heartbeat(ws):
    while True:
        try:
            await asyncio.sleep(10)
            await ws.ping()
        except Exception:
            break


async def subscribe_books(ws, symbols_batch):
    for s in symbols_batch:
        try:
            msg = {
                "method": "subscribe",
                "params": [
                    f"depth_update@{s}",
                    f"fund_rate@{s}"
                ]
            }
            await ws.send(json.dumps(msg))
            await asyncio.sleep(0.01)
        except Exception as e:
            logger.info(f"[XT] subscribe error {s} {e}")


async def unsubscribe_books(ws, symbols_batch):
    for s in symbols_batch:
        try:
            msg = {
                "method": "unsubscribe",
                "params": [
                    f"depth_update@{s}",
                    f"fund_rate@{s}"
                ]
            }
            await ws.send(json.dumps(msg))
            await asyncio.sleep(0.01)
        except Exception as e:
            logger.info(f"[XT] unsubscribe error {s} {e}")


async def websocket_reader(ws):
    async for message in ws:
        try:
            data = json.loads(message)
        except Exception:
            continue

        if "topic" not in data or "data" not in data:
            continue

        topic = data["topic"]
        payload = data["data"]

        symbolr = payload.get("s")
        if not symbolr:
            continue
        symbol = normalize_symbol(symbolr, remove_underscores=True)

        if topic.startswith("depth_update"):
            bids = payload.get("b", [])
            asks = payload.get("a", [])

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

        elif topic.startswith("fund_rate"):
            try:
                funding = float(payload["r"])
            except Exception:
                continue

            interval_h = interval_cache.get(symbolr, 8)
            funding_hourly = funding / interval_h if interval_h > 0 else funding

            async with funding_lock:
                funding_cache[symbolr] = funding_hourly

        bid = best_bid.get(symbolr)
        ask = best_ask.get(symbolr)

        if bid is None or ask is None:
            continue

        async with funding_lock:
            funding = funding_cache.get(symbolr)
        if funding is None:
            continue

        async with volume_lock:
            volume = volume_cache.get(symbolr, 0)
        if volume < min_volume:
            continue

        if not should_emit(last_emit, symbol, bid, ask, funding):
            continue
        
        logger.debug(f'[XT] {symbol} | BID {bid} | ASK {ask} | funding={funding}')
        await on_price_update(
            "xt",
            symbol,
            bid,
            ask,
            funding,
            bid_size=best_bid_size.get(symbolr),
            ask_size=best_ask_size.get(symbolr),
        )


async def subscription_worker(ws, manager):
    while True:
        await manager.sync(ws, list(liquid_set))
        await subscription_sleep(5)


async def xt_futures_monitor():
    logger.info("[XT] Starting futures monitor...")

    asyncio.create_task(fetch_symbols())
    asyncio.create_task(funding_updater())

    while not symbols:
        await asyncio.sleep(1)

    uri = "wss://fstream.xt.com/ws/market"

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
    asyncio.run(xt_futures_monitor())
