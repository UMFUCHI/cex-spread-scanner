import asyncio
import time

import config
import scanner


def setup_function():
    scanner.quotes.clear(); scanner._dirty.clear(); scanner._pending.clear()
    scanner.active.clear(); scanner._last_signal.clear()
    config.TAKER_FEE = 0.001
    config.OPEN_SPREAD = 0.006
    config.CLOSE_SPREAD = 0.0
    config.CONFIRM_SECONDS = 0.0
    config.PRICE_STALE_SECONDS = 5
    config.SIGNAL_COOLDOWN_SECONDS = 300


def test_net_spread_includes_fees():
    # 1% gross minus 0.1% fee on each leg ~= 0.8% net
    assert abs(scanner.net_open_spread(100, 101) - 0.00799) < 1e-4


def test_best_pair_picks_cheapest_ask_and_richest_bid():
    asyncio.run(scanner.on_price_update("a", "XUSDT", 99.9, 100.0))
    asyncio.run(scanner.on_price_update("b", "XUSDT", 101.5, 101.6))
    asyncio.run(scanner.on_price_update("c", "XUSDT", 100.5, 100.6))
    long_ex, short_ex, spread = scanner.best_pair("XUSDT", time.monotonic())
    assert (long_ex, short_ex) == ("a", "b") and spread > 0.01


def test_stale_quotes_are_ignored():
    asyncio.run(scanner.on_price_update("a", "XUSDT", 99.9, 100.0))
    asyncio.run(scanner.on_price_update("b", "XUSDT", 102, 102.1))
    scanner.quotes["XUSDT"]["b"].ts -= 60
    assert scanner.best_pair("XUSDT", time.monotonic()) is None


def test_signal_opens_then_converges(tmp_path):
    config.SIGNALS_CSV = str(tmp_path / "s.csv")

    async def run():
        await scanner.on_price_update("a", "XUSDT", 99.9, 100.0)
        await scanner.on_price_update("b", "XUSDT", 102, 102.1)
        now = time.monotonic()
        await scanner._evaluate("XUSDT", now)          # starts confirmation
        await scanner._evaluate("XUSDT", now + 0.01)   # confirmed -> signal
        assert "XUSDT" in scanner.active
        await scanner.on_price_update("a", "XUSDT", 101.0, 101.1)
        await scanner.on_price_update("b", "XUSDT", 100.5, 100.6)
        await scanner._evaluate("XUSDT", time.monotonic())
        assert "XUSDT" not in scanner.active

    asyncio.run(run())
    assert (tmp_path / "s.csv").read_text().count("\n") == 3  # header + open + converged


def test_inverted_or_zero_quotes_rejected():
    asyncio.run(scanner.on_price_update("a", "XUSDT", 101, 100))
    asyncio.run(scanner.on_price_update("b", "XUSDT", 0, 100))
    assert "XUSDT" not in scanner.quotes
