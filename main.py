import asyncio
import importlib
import logging
import sys

import config
from notifier import telegram_worker
from scanner import run_scanner

MONITORS = {
    "binance": "binance_futures_monitor",
    "bitget": "bitget_futures_monitor",
    "bybit": "bybit_futures_monitor",
    "gate": "gate_futures_monitor",
    "kucoin": "kucoin_futures_monitor",
    "mexc": "mexc_futures_monitor",
    "ourbit": "ourbit_futures_monitor",
    "xt": "xt_futures_monitor",
}


class _OwnLogsOnly(logging.Filter):
    NOISY = ("asyncio", "aiohttp", "aiogram", "curl_cffi", "urllib3", "websockets", "httpx", "charset_normalizer")

    def filter(self, record):
        return not record.name.startswith(self.NOISY)


def setup_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("[%(asctime)s] %(message)s", "%H:%M:%S"))
    handler.addFilter(_OwnLogsOnly())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)


def load_monitors():
    tasks = []
    for name in config.EXCHANGES:
        if name not in MONITORS:
            logging.warning("Unknown exchange '%s' skipped", name)
            continue
        module = importlib.import_module(f"parsers.{name}")
        tasks.append(getattr(module, MONITORS[name])())
    return tasks


async def main() -> None:
    logging.info("CEX spread scanner | exchanges: %s", ", ".join(config.EXCHANGES))
    await asyncio.gather(*load_monitors(), run_scanner(), telegram_worker())


if __name__ == "__main__":
    setup_logging()
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Stopped")
