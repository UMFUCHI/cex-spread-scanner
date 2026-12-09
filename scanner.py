"""Cross-exchange spread detection.

Every exchange parser pushes top-of-book quotes into `on_price_update`.
A single worker re-evaluates only the symbols that changed, finds the cheapest
ask (where to buy / go long) and the richest bid (where to sell / go short),
and raises a signal when the fee-adjusted spread stays above the threshold
for `CONFIRM_SECONDS`. Active signals are tracked until the spread converges.
"""
import asyncio
import csv
import logging
import os
import time
from dataclasses import dataclass, field

import config
from notifier import notify

logger = logging.getLogger(__name__)


@dataclass
class Quote:
    bid: float
    ask: float
    funding_h: float | None  # hourly funding rate, fraction
    bid_size: float | None
    ask_size: float | None
    ts: float  # monotonic receive time


@dataclass
class Signal:
    symbol: str
    long_ex: str
    short_ex: str
    open_spread: float
    max_spread: float
    started: float = field(default_factory=time.time)


quotes: dict[str, dict[str, Quote]] = {}   # symbol -> exchange -> Quote
_dirty: set[str] = set()
_pending: dict[str, tuple[str, str, float]] = {}   # symbol -> (long_ex, short_ex, first_seen_mono)
active: dict[str, Signal] = {}
_last_signal: dict[str, float] = {}


def _to_float(x) -> float | None:
    try:
        return float(x) if x is not None else None
    except (TypeError, ValueError):
        return None


async def on_price_update(exchange, symbol, bid, ask, funding=None, t_recv_ns=None, bid_size=None, ask_size=None):
    """Called by every parser for each top-of-book change."""
    if symbol.upper() in config.BLACKLIST:
        return
    if not bid or not ask or bid <= 0 or ask <= 0 or ask < bid:
        return
    quotes.setdefault(symbol, {})[exchange] = Quote(
        float(bid), float(ask), _to_float(funding), _to_float(bid_size), _to_float(ask_size), time.monotonic()
    )
    _dirty.add(symbol)


def net_open_spread(ask_long: float, bid_short: float) -> float:
    """Profit fraction of buying at ask_long and selling at bid_short, after taker fees on both legs."""
    fee = config.TAKER_FEE
    return (bid_short * (1 - fee) - ask_long * (1 + fee)) / ask_long


def net_close_spread(bid_long: float, ask_short: float) -> float:
    """Exit edge: selling the long leg at bid_long and buying back the short leg at ask_short."""
    fee = config.TAKER_FEE
    return (bid_long * (1 - fee) - ask_short * (1 + fee)) / ask_short


def _fresh(symbol: str, now: float) -> dict[str, Quote]:
    return {ex: q for ex, q in quotes.get(symbol, {}).items() if now - q.ts <= config.PRICE_STALE_SECONDS}


def best_pair(symbol: str, now: float):
    """Return (long_ex, short_ex, net_spread) for the widest pair, or None."""
    fresh = _fresh(symbol, now)
    if len(fresh) < 2:
        return None
    long_ex = min(fresh, key=lambda e: fresh[e].ask)
    short_ex = max((e for e in fresh if e != long_ex), key=lambda e: fresh[e].bid, default=None)
    if short_ex is None:
        return None
    return long_ex, short_ex, net_open_spread(fresh[long_ex].ask, fresh[short_ex].bid)


def _funding_line(symbol: str, long_ex: str, short_ex: str) -> str:
    q = quotes[symbol]
    fl, fs = q[long_ex].funding_h, q[short_ex].funding_h
    if fl is None or fs is None:
        return "funding: n/a"
    # long pays funding when rate > 0, short receives it
    net = (fs - fl) * 100
    return f"funding/h: long {fl * 100:+.4f}% | short {fs * 100:+.4f}% | net {net:+.4f}%"


def _write_csv(row: dict) -> None:
    new = not os.path.exists(config.SIGNALS_CSV)
    with open(config.SIGNALS_CSV, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)


async def _open_signal(symbol: str, long_ex: str, short_ex: str, spread: float) -> None:
    sig = Signal(symbol, long_ex, short_ex, spread, spread)
    active[symbol] = sig
    _last_signal[symbol] = time.monotonic()
    q = quotes[symbol]
    text = (
        f"🟢 {symbol}  {spread * 100:.2f}% net\n"
        f"LONG  {long_ex.upper()} @ {q[long_ex].ask}\n"
        f"SHORT {short_ex.upper()} @ {q[short_ex].bid}\n"
        f"{_funding_line(symbol, long_ex, short_ex)}"
    )
    logger.info("[SIGNAL] %s long=%s short=%s spread=%.3f%%", symbol, long_ex, short_ex, spread * 100)
    _write_csv({
        "time": time.strftime("%Y-%m-%d %H:%M:%S"), "event": "open", "symbol": symbol,
        "long": long_ex, "short": short_ex, "spread_pct": round(spread * 100, 4),
        "long_ask": q[long_ex].ask, "short_bid": q[short_ex].bid,
    })
    await notify(symbol, text, "OPEN")


async def _check_active(symbol: str, now: float) -> None:
    sig = active[symbol]
    fresh = _fresh(symbol, now)
    if sig.long_ex not in fresh or sig.short_ex not in fresh:
        return
    long_q, short_q = fresh[sig.long_ex], fresh[sig.short_ex]
    sig.max_spread = max(sig.max_spread, net_open_spread(long_q.ask, short_q.bid))
    exit_edge = net_close_spread(long_q.bid, short_q.ask)
    if exit_edge < config.CLOSE_SPREAD:
        return
    lifetime = time.time() - sig.started
    del active[symbol]
    logger.info("[CONVERGED] %s after %.0fs (max %.3f%%)", symbol, lifetime, sig.max_spread * 100)
    _write_csv({
        "time": time.strftime("%Y-%m-%d %H:%M:%S"), "event": "converged", "symbol": symbol,
        "long": sig.long_ex, "short": sig.short_ex, "spread_pct": round(exit_edge * 100, 4),
        "long_ask": long_q.bid, "short_bid": short_q.ask,
    })
    await notify(symbol, f"✅ {symbol} converged after {lifetime / 60:.1f} min, max spread {sig.max_spread * 100:.2f}%", "CLOSE")


async def _evaluate(symbol: str, now: float) -> None:
    if symbol in active:
        await _check_active(symbol, now)
        return
    pair = best_pair(symbol, now)
    if pair is None or pair[2] < config.OPEN_SPREAD:
        _pending.pop(symbol, None)
        return
    long_ex, short_ex, spread = pair
    prev = _pending.get(symbol)
    if prev is None or prev[:2] != (long_ex, short_ex):
        _pending[symbol] = (long_ex, short_ex, now)
        return
    if now - prev[2] < config.CONFIRM_SECONDS:
        return
    if now - _last_signal.get(symbol, -1e9) < config.SIGNAL_COOLDOWN_SECONDS:
        return
    _pending.pop(symbol, None)
    await _open_signal(symbol, long_ex, short_ex, spread)


async def run_scanner() -> None:
    logger.info("[SCANNER] threshold %.2f%% net, confirm %.1fs", config.OPEN_SPREAD * 100, config.CONFIRM_SECONDS)
    while True:
        # pending symbols need re-checks even without new ticks, so the confirmation timer can complete
        batch = _dirty | set(_pending)
        _dirty.clear()
        now = time.monotonic()
        for i, symbol in enumerate(batch, 1):
            await _evaluate(symbol, now)
            if i % 500 == 0:
                await asyncio.sleep(0)
        await asyncio.sleep(0.05)
