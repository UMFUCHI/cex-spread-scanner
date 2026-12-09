import asyncio
import json
import websockets
import aiohttp
import time
import logging

from scanner import on_price_update
from config import min_volume, symbol_update_delay
from parsers.market_utils import normalize_symbol, update_liquid_set, should_emit, subscription_sleep
from parsers.subscription_manager import SubscriptionManager

logger = logging.getLogger()

symbols = []
liquid_set = set()

funding_cache = {}
funding_lock = asyncio.Lock()
volume_cache = {}
volume_lock = asyncio.Lock()

symbol_groups = [[], []]
group_sets = [set(), set()]
last_emit = {}


async def get_ws_url():
    url = "https://api-futures.kucoin.com/api/v1/bullet-public"
    async with aiohttp.ClientSession() as session:
        async with session.post(url) as resp:
            data = await resp.json()
            token = data["data"]["token"]
            endpoint = data["data"]["instanceServers"][0]["endpoint"]
            return f"{endpoint}?token={token}"


async def get_contracts():
    url = "https://api-futures.kucoin.com/api/v1/contracts/active"
    async with aiohttp.ClientSession() as session:
        async with session.get(url) as resp:
            return await resp.json()


async def get_funding():
    url = "https://www.kucoin.com/_api_kumex/web-front/contract/realtime-funding-rates?c=&lang=en_US"
    async with aiohttp.ClientSession() as session:
        async with session.get(url) as resp:
            data = await resp.json()
            return data["data"]


async def symbol_updater():
    global symbols, symbol_groups, group_sets
    while True:
        try:
            data = await get_contracts()
            new_symbols = []
            new_volume = {}

            for item in data["data"]:
                symbol = item["symbol"]
                new_symbols.append(symbol)
                try:
                    volume = float(item.get("turnoverOf24h", 0))
                except Exception:
                    volume = 0
                new_volume[symbol] = volume

            symbols = new_symbols

            half = len(new_symbols) // 2
            group1 = new_symbols[:half]
            group2 = new_symbols[half:]

            symbol_groups[0] = group1
            symbol_groups[1] = group2
            group_sets[0] = set(group1)
            group_sets[1] = set(group2)

            async with volume_lock:
                volume_cache.clear()
                volume_cache.update(new_volume)

            update_liquid_set(liquid_set, new_volume, min_volume, new_symbols)

        except Exception as e:
            logger.error(f"[KUCOIN] symbol/volume error {e}")

        await subscription_sleep(symbol_update_delay * 3600)


async def funding_updater():
    while True:
        try:
            data = await get_funding()
            new_cache = {}
            for f in data:
                symbol = f["symbol"]
                funding = float(f["value"])
                gran = f.get("granularity")
                hours = 8

                if gran:
                    hours = gran / (1000 * 3600)

                funding_hour = funding / hours
                new_cache[symbol] = funding_hour
            async with funding_lock:
                funding_cache.clear()
                funding_cache.update(new_cache)

        except Exception as e:
            logger.error(e)

        await subscription_sleep(symbol_update_delay * 3600)


def chunk(lst, size):
    for i in range(0, len(lst), size):
        yield lst[i:i + size]


async def subscribe_batch(ws, symbols_batch):
    for group in chunk(symbols_batch, 40):
        if not group:
            continue
        topic = "/contractMarket/tickerV2:" + ",".join(group)

        msg = {
            "id": str(int(time.time() * 1000)),
            "type": "subscribe",
            "topic": topic,
            "response": True
        }

        await ws.send(json.dumps(msg))
        await asyncio.sleep(0.05)


async def unsubscribe_batch(ws, symbols_batch):
    for group in chunk(symbols_batch, 40):
        if not group:
            continue
        topic = "/contractMarket/tickerV2:" + ",".join(group)

        msg = {
            "id": str(int(time.time() * 1000)),
            "type": "unsubscribe",
            "topic": topic,
            "response": True
        }

        await ws.send(json.dumps(msg))
        await asyncio.sleep(0.05)


async def websocket_reader(ws):
    async for raw in ws:
        try:
            msg = json.loads(raw)
        except Exception:
            continue

        if msg.get("type") != "message":
            continue

        data = msg.get("data")
        if not data:
            continue

        symbol = data.get("symbol")
        if not symbol:
            continue

        async with volume_lock:
            volume = volume_cache.get(symbol, 0)
        if volume < min_volume:
            continue

        try:
            bid = float(data["bestBidPrice"])
            ask = float(data["bestAskPrice"])
            bid_size = float(data.get("bestBidSize")) if data.get("bestBidSize") is not None else None
            ask_size = float(data.get("bestAskSize")) if data.get("bestAskSize") is not None else None
        except Exception:
            continue

        if bid <= 0 or ask <= 0:
            continue

        async with funding_lock:
            funding = funding_cache.get(symbol)
        if funding is None:
            continue

        symbol_clean = normalize_symbol(symbol, replace_map={"USDTM": "USDT"})

        if not should_emit(last_emit, symbol_clean, bid, ask, funding):
            continue
        
        logger.debug(f'[KUCOIN] {symbol_clean} | BID {bid} | ASK {ask} | funding={funding}')
        await on_price_update("kucoin", symbol_clean, bid, ask, funding, bid_size=bid_size, ask_size=ask_size)


async def subscription_worker(ws, manager, shard_id):
    while True:
        liquid_snapshot = set(liquid_set)
        target = group_sets[shard_id].intersection(liquid_snapshot)
        await manager.sync(ws, target)
        await subscription_sleep(5)


async def ws_worker(shard_id):
    while True:
        try:
            url = await get_ws_url()

            async with websockets.connect(
                url,
                ping_interval=20,
                ping_timeout=20,
                max_size=None
            ) as ws:

                manager = SubscriptionManager(subscribe_batch, unsubscribe_batch, chunk_size=40)

                sub_task = asyncio.create_task(subscription_worker(ws, manager, shard_id))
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

        except Exception as e:
            logger.error(f"[KUCOIN] reconnect {e}")
            await asyncio.sleep(3)


async def kucoin_futures_monitor():
    logger.info("[KUCOIN] Starting futures monitor...")
    asyncio.create_task(symbol_updater())
    asyncio.create_task(funding_updater())

    while not symbols:
        await asyncio.sleep(2)

    await asyncio.gather(
        ws_worker(0),
        ws_worker(1)
    )


if __name__ == "__main__":
    asyncio.run(kucoin_futures_monitor())
