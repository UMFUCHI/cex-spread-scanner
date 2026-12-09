import asyncio
import json
import websockets
from curl_cffi.requests import AsyncSession
import logging
import random
import time

from scanner import on_price_update
from config import symbol_update_delay, min_volume
from parsers.market_utils import normalize_symbol, update_liquid_set, should_emit, subscription_sleep
from parsers.subscription_manager import SubscriptionManager

logger = logging.getLogger()

symbols = []

interval_cache = {}
funding_cache = {}
volume_cache = {}
liquid_set = set()
last_emit = {}


async def _fetch_all_symbols():
    url = "https://api.gateio.ws/api/v4/futures/usdt/contracts"

    global symbols

    while True:
        new_symbols = []
        new_intervals = {}
        async with AsyncSession() as session:
            try:
                resp = await session.get(url, timeout=15)
                resp.raise_for_status()
                data = resp.json()

                for item in data:
                    s = item.get("name")
                    if not s or not s.endswith("_USDT"):
                        continue

                    new_symbols.append(s)
                    fi_sec = item.get("funding_interval", 28800)
                    new_intervals[s] = fi_sec / 3600
            except Exception as e:
                logger.info(f"[GATE] Failed to load symbols: {e}")

        if new_symbols != symbols:
            symbols = new_symbols

        interval_cache.update(new_intervals)
        update_liquid_set(liquid_set, volume_cache, min_volume, symbols)

        await subscription_sleep(symbol_update_delay * 3600)


async def funding_updater():
    while True:
        await subscription_sleep(symbol_update_delay * 3600)


async def subscribe_tickers(ws, symbols_batch):
    try:
        if not symbols_batch:
            return
        msg = {
            "channel": "futures.tickers",
            "event": "subscribe",
            "payload": {
                "change_from": "24h",
                "markets": symbols_batch
            },
            "id": 2,
            "time": int(time.time() * 1000)
        }
        await ws.send(json.dumps(msg))
    except Exception as e:
        logger.info(f"[GATE] subscribe tickers error: {e}")


async def unsubscribe_tickers(ws, symbols_batch):
    try:
        if not symbols_batch:
            return
        msg = {
            "channel": "futures.tickers",
            "event": "unsubscribe",
            "payload": {
                "change_from": "24h",
                "markets": symbols_batch
            },
            "id": 2,
            "time": int(time.time() * 1000)
        }
        await ws.send(json.dumps(msg))
    except Exception as e:
        logger.info(f"[GATE] unsubscribe tickers error: {e}")


async def subscribe_orderbook(ws, symbols_batch):
    try:
        if not symbols_batch:
            return
        payloads = [[s, "1", "1"] for s in symbols_batch]
        msg = {
            "channel": "futures.order_book",
            "event": "subscribe",
            "payload": payloads,
            "id": 5,
            "time": int(time.time() * 1000)
        }
        await ws.send(json.dumps(msg))
    except Exception as e:
        logger.info(f"[GATE] subscribe orderbook error: {e}")


async def unsubscribe_orderbook(ws, symbols_batch):
    try:
        if not symbols_batch:
            return
        payloads = [[s, "1", "1"] for s in symbols_batch]
        msg = {
            "channel": "futures.order_book",
            "event": "unsubscribe",
            "payload": payloads,
            "id": 5,
            "time": int(time.time() * 1000)
        }
        await ws.send(json.dumps(msg))
    except Exception as e:
        logger.info(f"[GATE] unsubscribe orderbook error: {e}")


async def ping_loop(ws):
    try:
        while True:
            await asyncio.sleep(10)
            try:
                if ws and getattr(ws, "open", False):
                    await ws.send(json.dumps({
                        "time": int(time.time()),
                        "channel": "futures.ping"
                    }))
            except Exception:
                pass
    except asyncio.CancelledError:
        return


async def websocket_reader(ws):
    async for message in ws:
        try:
            message = json.loads(message)
        except Exception:
            continue

        if message.get('event') not in ('update', 'all'):
            continue

        channel = message.get("channel")
        if channel not in ("futures.tickers", "futures.order_book"):
            continue

        if channel == "futures.tickers":
            result = message.get('result')
            if not result:
                continue
            # result can be a list (snapshot) or a single dict (update)
            data = result[0] if isinstance(result, list) else result
            if not data:
                continue
            symbol = data.get("contract")
            if not symbol:
                continue

            funding = float(data['funding_rate'])
            interval_h = interval_cache.get(symbol, 8)
            funding_cache[symbol] = float(funding) / interval_h

            vol = data.get("volume_24h_quote")
            if vol is not None:
                try:
                    volume_cache[symbol] = float(vol)
                except Exception:
                    volume_cache[symbol] = 0
                update_liquid_set(liquid_set, volume_cache, min_volume, [symbol])

            continue

        if channel == "futures.order_book":
            data = message['result']
            symbol = data["contract"]
            bids = data["bids"]
            asks = data["asks"]
            if not bids or not asks:
                continue
            try:
                bid = float(bids[0]["p"])
                ask = float(asks[0]["p"])
                bid_size = float(bids[0].get("s") or bids[0].get("q") or 0) or None
                ask_size = float(asks[0].get("s") or asks[0].get("q") or 0) or None
            except Exception:
                continue
            if bid <= 0 or ask <= 0:
                continue
            if ask < bid:
                continue

            if volume_cache.get(symbol, 0) < min_volume:
                continue

            funding = funding_cache.get(symbol)
            if funding is None:
                continue

            symbol_clean = normalize_symbol(symbol, remove_underscores=True)

            if not should_emit(last_emit, symbol_clean, bid, ask, funding):
                continue

            logger.debug(f'[GATE] {symbol_clean} | BID {bid} | ASK {ask} | funding={funding}')
            await on_price_update("gate", symbol_clean, bid, ask, funding, bid_size=bid_size, ask_size=ask_size)


async def subscription_worker(ws, ticker_manager, orderbook_manager):
    while True:
        await ticker_manager.sync(ws, symbols)
        await orderbook_manager.sync(ws, list(liquid_set))
        await subscription_sleep(5)


async def gate_futures_monitor():
    logger.info("[GATE] Starting futures monitor...")

    asyncio.create_task(_fetch_all_symbols())
    asyncio.create_task(funding_updater())

    while not symbols:
        await asyncio.sleep(5)

    url = "wss://fx-ws.gateio.ws/v4/ws/usdt"

    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=None,
                ping_timeout=None,
                max_size=None,
            ) as ws:

                ticker_manager = SubscriptionManager(subscribe_tickers, unsubscribe_tickers, chunk_size=200)
                orderbook_manager = SubscriptionManager(subscribe_orderbook, unsubscribe_orderbook, chunk_size=200)

                ping_task = asyncio.create_task(ping_loop(ws))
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

                    if ping_task and not ping_task.done():
                        ping_task.cancel()
                        try:
                            await ping_task
                        except asyncio.CancelledError:
                            pass

        except Exception as e:
            logger.info(f"[GATE] reconnect: {e}")
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(gate_futures_monitor())
