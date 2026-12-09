import asyncio
import json
import websockets
import cloudscraper
import logging
import random

from scanner import on_price_update
from config import symbol_update_delay, min_volume
from parsers.market_utils import normalize_symbol, update_liquid_set, should_emit, subscription_sleep
from parsers.subscription_manager import SubscriptionManager

logger = logging.getLogger()

symbols = []
interval_cache: dict[str, float] = {}
volume_cache = {}
liquid_set = set()
last_emit = {}


async def _fetch_all_symbols():
    global symbols, interval_cache
    url = "https://www.bitget.com/v1/mcp/contract/symbols"
    while True:
        def fetch_sync():
            scraper = cloudscraper.create_scraper()
            try:
                resp = scraper.get(url, timeout=10)
                resp.raise_for_status()

                data = resp.json()

                new_symbols = []
                new_intervals = {}

                for item in data["data"]["listDTOS"][0]["symbolDTOList"]:
                    if item["pricedSymbol"] != "USDT":
                        continue
                    if item.get("betaShow") is True:
                        continue

                    symbol_code = item["symbolCode"]
                    symbol_id = item["symbolId"]

                    new_symbols.append(symbol_code)
                    interval = item.get("lsfRc", 8)
                    try:
                        new_intervals[symbol_id] = float(interval)
                    except Exception:
                        new_intervals[symbol_id] = 8.0

                return new_symbols, new_intervals
            except Exception as e:
                logger.error(f"[BITGET] symbol fetch error: {e}")
                return [], {}

        new_symbols, new_intervals = await asyncio.to_thread(fetch_sync)
        if new_symbols:
            symbols[:] = new_symbols
            interval_cache.update(new_intervals)

        # Single tickers call gives volume + fundingRate + fundingIntervalHours
        # No separate funding_updater needed — avoids the invalid funding-time endpoint.
        try:
            from curl_cffi.requests import AsyncSession as _AsyncSession
            tickers_url = "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES"
            async with _AsyncSession() as _sess:
                _resp = await _sess.get(tickers_url, timeout=15)
                _data = _resp.json()
                if _data.get("code") == "00000":
                    new_funding: dict[str, float] = {}
                    for _item in _data.get("data", []):
                        _sym = _item.get("symbol", "")
                        try:
                            volume_cache[_sym] = float(_item.get("usdtVolume", 0))
                        except Exception:
                            volume_cache[_sym] = 0.0
                        # fundingRate is per-interval (not per-hour) — divide by interval
                        try:
                            _rate = float(_item.get("fundingRate", 0))
                            _interval_h = float(_item.get("fundingIntervalHours", 8) or 8)
                            if _interval_h <= 0:
                                _interval_h = 8.0
                            new_funding[_sym] = _rate / _interval_h
                        except Exception:
                            pass
                    async with funding_lock:
                        funding_cache.clear()
                        funding_cache.update(new_funding)
                    logger.debug(
                        f"[BITGET] tickers updated: {len(volume_cache)} vol, "
                        f"{len(funding_cache)} funding"
                    )
                else:
                    logger.warning(f"[BITGET] tickers API error: {_data.get('msg')}")
        except Exception as _ve:
            logger.warning(f"[BITGET] tickers fetch error: {_ve}")

        update_liquid_set(liquid_set, volume_cache, min_volume, symbols)
        await subscription_sleep(symbol_update_delay * 3600)


funding_cache: dict[str, float] = {}
funding_lock = asyncio.Lock()


async def funding_updater():
    """
    Funding is now fetched inside _fetch_all_symbols via the tickers endpoint,
    which returns fundingRate + usdtVolume in a single call.
    This loop refreshes funding more frequently between symbol-list updates.
    Endpoint: GET /api/v2/mix/market/current-fund-rate?productType=usdt-futures
    Returns all symbols when no `symbol` param is given.
    """
    from curl_cffi.requests import AsyncSession as _AsyncSession
    url = "https://api.bitget.com/api/v2/mix/market/current-fund-rate"
    params = {"productType": "usdt-futures"}   # lowercase required
    while True:
        await asyncio.sleep(600)
        try:
            async with _AsyncSession() as session:
                resp = await session.get(url, params=params, timeout=15)
                data = resp.json()
                if data.get("code") == "00000":
                    new_cache: dict[str, float] = {}
                    for item in data.get("data", []):
                        sym = item.get("symbol", "")
                        try:
                            rate = float(item.get("fundingRate", 0))
                        except Exception:
                            rate = 0.0
                        try:
                            interval_h = float(item.get("fundingIntervalHours", 8) or 8)
                        except Exception:
                            interval_h = 8.0
                        if interval_h <= 0:
                            interval_h = 8.0
                        new_cache[sym] = rate / interval_h
                    async with funding_lock:
                        funding_cache.clear()
                        funding_cache.update(new_cache)
                    logger.debug(f"[BITGET] funding refreshed: {len(new_cache)} symbols")
                else:
                    logger.warning(f"[BITGET] current-fund-rate error: {data.get('msg')}")
        except Exception as e:
            logger.warning(f"[BITGET] funding_updater error: {e}")


async def subscribe(ws, symbols_batch):
    try:
        # books1 = best bid/ask only (1 level), USDT-FUTURES perpetuals
        # instId format matches symbolCode: "BTCUSDT", "ETHUSDT", etc.
        args = [{"instType": "USDT-FUTURES", "channel": "books1", "instId": s} for s in symbols_batch]
        if not args:
            return
        await ws.send(json.dumps({"op": "subscribe", "args": args}))
    except Exception as e:
        logger.info(f"[BITGET] Failed to send subscribe: {e}")


async def unsubscribe(ws, symbols_batch):
    try:
        args = [{"instType": "USDT-FUTURES", "channel": "books1", "instId": s} for s in symbols_batch]
        if not args:
            return
        await ws.send(json.dumps({"op": "unsubscribe", "args": args}))
    except Exception as e:
        logger.info(f"[BITGET] Failed to send unsubscribe: {e}")


async def heartbeat(ws):
    try:
        while True:
            await asyncio.sleep(30)
            try:
                if ws and getattr(ws, "open", False):
                    await ws.send("ping")
            except Exception:
                pass
    except asyncio.CancelledError:
        return
    except Exception as e:
        logger.info(f"[BITGET] heartbeat crashed: {e}")


async def websocket_reader(ws):
    async for message in ws:
        try:
            if message == "pong":
                continue

            msg = json.loads(message)

            # Skip control frames
            if msg.get("event") in ("subscribe", "unsubscribe", "error"):
                if msg.get("event") == "error":
                    logger.warning(f"[BITGET] WS error: {msg}")
                continue

            arg = msg.get("arg", {})
            channel = arg.get("channel", "")
            if channel != "books1":
                continue

            data_list = msg.get("data")
            if not data_list:
                continue
            data = data_list[0]

            # instId is the clean symbol: "BTCUSDT"
            inst_id = arg.get("instId", "")
            if not inst_id:
                continue

            bids = data.get("bids")
            asks = data.get("asks")
            if not bids or not asks:
                continue

            try:
                bid = float(bids[0][0])
                ask = float(asks[0][0])
                bid_size = float(bids[0][1]) if len(bids[0]) > 1 else None
                ask_size = float(asks[0][1]) if len(asks[0]) > 1 else None
            except (IndexError, ValueError):
                continue

            if bid <= 0 or ask <= 0 or ask < bid:
                continue

            if volume_cache.get(inst_id, 0) < min_volume:
                continue

            funding = funding_cache.get(inst_id)
            if funding is None:
                continue

            symbol = normalize_symbol(inst_id)

            if not should_emit(last_emit, symbol, bid, ask, funding):
                continue

            logger.debug(f'[BITGET] {symbol} | BID {bid} | ASK {ask} | funding={funding}')
            await on_price_update("bitget", symbol, bid, ask, funding,
                                  bid_size=bid_size, ask_size=ask_size)

        except Exception as parse_e:
            logger.info(f"[BITGET] parse error: {parse_e} | raw: {message}")


async def subscription_worker(ws, manager):
    while True:
        # Subscribe only to liquid symbols to avoid hitting rate limits
        await manager.sync(ws, list(liquid_set))
        await subscription_sleep(5)


async def bitget_futures_monitor():
    logger.info("[BITGET] Starting futures monitor...")

    asyncio.create_task(_fetch_all_symbols())
    asyncio.create_task(funding_updater())

    while not symbols:
        await asyncio.sleep(5)

    url = 'wss://ws.bitget.com/v2/ws/public'

    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=None,
                ping_timeout=60,
                max_size=None,
                open_timeout=20,
            ) as ws:

                manager = SubscriptionManager(subscribe, unsubscribe, chunk_size=100)

                sub_task = asyncio.create_task(subscription_worker(ws, manager))
                heartbeat_task = asyncio.create_task(heartbeat(ws))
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

        except Exception:
            await asyncio.sleep(3)


if __name__ == '__main__':
    asyncio.run(bitget_futures_monitor())
