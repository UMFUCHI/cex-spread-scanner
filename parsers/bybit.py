import asyncio
import json
import websockets
import httpx
import logging
import random

from scanner import on_price_update
from config import symbol_update_delay, min_volume
from parsers.market_utils import update_liquid_set, should_emit, subscription_sleep
from parsers.subscription_manager import SubscriptionManager

logger = logging.getLogger()

SUBSCRIBE_BATCH = 200
symbols = []

funding_cache = {}
volume_cache = {}
liquid_set = set()
last_emit = {}


async def _fetch_all_symbols() -> list[str]:
    url = "https://api.bybit.com/v5/market/instruments-info"
    global symbols
    while True:
        cursor = None
        new_symbols = []
        async with httpx.AsyncClient(timeout=10.0) as client:
            while True:

                params = {"category": "linear", "limit": 1000}
                if cursor:
                    params["cursor"] = cursor

                try:
                    resp = await client.get(url, params=params)
                    resp.raise_for_status()
                    data = resp.json()

                    batch = [item["symbol"] for item in data["result"]["list"] if item["symbol"].endswith("USDT")]
                    new_symbols.extend(batch)
                    cursor = data["result"].get("nextPageCursor")

                    if not cursor:
                        break

                    await asyncio.sleep(0.05)

                except Exception as e:
                    logger.info(f"[BYBIT] Failed to load symbols: {e}")
                    new_symbols = []
                    break
        if new_symbols != symbols:
            symbols = new_symbols

        update_liquid_set(liquid_set, volume_cache, min_volume, symbols)

        await subscription_sleep(symbol_update_delay * 3600)


async def funding_updater():
    while True:
        await subscription_sleep(symbol_update_delay * 3600)


def _chunk(lst, size):
    for i in range(0, len(lst), size):
        yield lst[i:i + size]


async def subscribe_tickers(ws, symbols_batch):
    topics = [f"tickers.{s}" for s in symbols_batch]
    for batch in _chunk(topics, SUBSCRIBE_BATCH):
        req = {"op": "subscribe", "args": batch}
        await ws.send(json.dumps(req))
        await asyncio.sleep(0.1)


async def unsubscribe_tickers(ws, symbols_batch):
    topics = [f"tickers.{s}" for s in symbols_batch]
    for batch in _chunk(topics, SUBSCRIBE_BATCH):
        req = {"op": "unsubscribe", "args": batch}
        await ws.send(json.dumps(req))
        await asyncio.sleep(0.1)


async def subscribe_orderbook(ws, symbols_batch):
    topics = [f"orderbook.1.{s}" for s in symbols_batch]
    for batch in _chunk(topics, SUBSCRIBE_BATCH):
        req = {"op": "subscribe", "args": batch}
        await ws.send(json.dumps(req))
        await asyncio.sleep(0.1)


async def unsubscribe_orderbook(ws, symbols_batch):
    topics = [f"orderbook.1.{s}" for s in symbols_batch]
    for batch in _chunk(topics, SUBSCRIBE_BATCH):
        req = {"op": "unsubscribe", "args": batch}
        await ws.send(json.dumps(req))
        await asyncio.sleep(0.1)


async def heartbeat(ws):
    try:
        while True:
            await asyncio.sleep(20)
            if ws and getattr(ws, "open", False):
                try:
                    await ws.ping()
                except Exception:
                    pass
    except asyncio.CancelledError:
        return


async def websocket_reader(ws):
    async for message in ws:
        try:
            msg = json.loads(message)
        except Exception:
            continue

        topic = msg.get("topic", "")
        data = msg.get("data")

        if not data:
            continue

        if topic.startswith("tickers."):
            items = data if isinstance(data, list) else [data]

            for item in items:
                symbol = item.get("symbol")
                if not symbol:
                    continue

                fr = item.get("fundingRate")
                fih = item.get("fundingIntervalHour")

                if fr and fih:
                    funding_cache[symbol] = float(fr) / int(fih)

                v24 = item.get("turnover24h")
                if v24:
                    try:
                        volume_cache[symbol] = float(v24)
                    except Exception:
                        volume_cache[symbol] = 0
                    update_liquid_set(liquid_set, volume_cache, min_volume, [symbol])

            continue

        if topic.startswith("orderbook.1."):
            symbol = topic.split(".")[-1]

            if volume_cache.get(symbol, 0) < min_volume:
                continue

            bids = data.get("b")
            asks = data.get("a")

            if not bids or not asks:
                continue

            try:
                bid = float(bids[0][0])
                ask = float(asks[0][0])
                bid_size = float(bids[0][1]) if len(bids[0]) > 1 else None
                ask_size = float(asks[0][1]) if len(asks[0]) > 1 else None
            except Exception:
                continue
            if bid <= 0 or ask <= 0:
                continue
            if ask < bid:
                continue

            funding = funding_cache.get(symbol)
            if funding is None:
                continue

            if not should_emit(last_emit, symbol, bid, ask, funding):
                continue

            logger.debug(f'[BYBIT] {symbol} | BID {bid} | ASK {ask} | funding={funding}')
            await on_price_update("bybit", symbol, bid, ask, funding, bid_size=bid_size, ask_size=ask_size)


async def subscription_worker(ws, ticker_manager, orderbook_manager):
    while True:
        await ticker_manager.sync(ws, symbols)
        await orderbook_manager.sync(ws, list(liquid_set))
        await subscription_sleep(5)


async def bybit_futures_monitor():
    logger.info("[BYBIT] Starting futures monitor...")

    asyncio.create_task(_fetch_all_symbols())
    asyncio.create_task(funding_updater())

    while not symbols:
        await asyncio.sleep(5)

    url = "wss://stream.bybit.com/v5/public/linear"

    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=None,
                ping_timeout=20,
                max_size=None,
            ) as ws:

                ticker_manager = SubscriptionManager(subscribe_tickers, unsubscribe_tickers, chunk_size=200)
                orderbook_manager = SubscriptionManager(subscribe_orderbook, unsubscribe_orderbook, chunk_size=200)

                heartbeat_task = asyncio.create_task(heartbeat(ws))
                sub_task = asyncio.create_task(subscription_worker(ws, ticker_manager, orderbook_manager))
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

                    if heartbeat_task and not heartbeat_task.done():
                        heartbeat_task.cancel()
                        try:
                            await heartbeat_task
                        except asyncio.CancelledError:
                            pass

        except Exception as e:
            logger.info(f"[BYBIT] reconnect: {e}")
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(bybit_futures_monitor())
