"""Runtime settings. Everything can be overridden with environment variables or a .env file."""
import os

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # python-dotenv is optional
    pass


def _f(name: str, default: float) -> float:
    return float(os.getenv(name, default))


def _list(name: str, default: str) -> list[str]:
    return [x.strip().lower() for x in os.getenv(name, default).split(",") if x.strip()]


# Exchanges to stream (any of: binance, bitget, bybit, gate, kucoin, mexc, ourbit, xt)
EXCHANGES = _list("EXCHANGES", "binance,bitget,bybit,gate,kucoin,mexc,ourbit,xt")

# Market filters
min_volume = _f("MIN_VOLUME_USD", 500_000)          # 24h volume filter per exchange
symbol_update_delay = _f("SYMBOL_UPDATE_HOURS", 0.25)  # how often symbol lists / volumes are refreshed
BLACKLIST = {s.upper() for s in _list("BLACKLIST", "")}

# Signal logic
TAKER_FEE = _f("TAKER_FEE", 0.001)                  # per side, 0.1%
OPEN_SPREAD = _f("OPEN_SPREAD", 0.006)               # net spread (after fees) to raise a signal, 0.6%
CLOSE_SPREAD = _f("CLOSE_SPREAD", 0.0)               # net exit spread at which the signal is marked converged
CONFIRM_SECONDS = _f("CONFIRM_SECONDS", 0.5)         # spread must persist this long before a signal fires
PRICE_STALE_SECONDS = _f("PRICE_STALE_SECONDS", 5)   # quotes older than this are ignored
SIGNAL_COOLDOWN_SECONDS = _f("SIGNAL_COOLDOWN_SECONDS", 300)

# Output
SIGNALS_CSV = os.getenv("SIGNALS_CSV", "signals.csv")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
