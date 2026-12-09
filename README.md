# CEX Spread Scanner

Real-time scanner that streams perpetual-futures order books from **8 centralized exchanges** over WebSocket and alerts when the same coin trades at a meaningfully different price on two venues.

Supported: **Binance, Bitget, Bybit, Gate, KuCoin, MEXC, Ourbit, XT**

Example console output (illustrative values):

```
[14:02:11] [SIGNAL] ALPHAUSDT long=mexc short=gate spread=0.84%
[14:09:37] [CONVERGED] ALPHAUSDT after 446s (max 1.12%)
```

Telegram alert format:

```
🟢 ALPHAUSDT  0.84% net
LONG  MEXC @ 0.01843
SHORT GATE @ 0.01862
funding/h: long +0.0021% | short +0.0104% | net +0.0083%
   ↳ ✅ ALPHAUSDT converged after 7.4 min, max spread 1.12%
```

## What it does

- **Live order books, not polling.** Each exchange has its own async WebSocket client with auto-reconnect, keep-alive pings and dynamic subscribe/unsubscribe in batches as the list of liquid symbols changes.
- **Liquidity filter.** Only symbols above a 24h volume threshold are subscribed; the list refreshes on a timer.
- **Fee-aware spread.** The spread is calculated after taker fees on both legs, so a signal means there is edge left after costs.
- **Noise protection.** A spread must persist for `CONFIRM_SECONDS` before it fires; stale quotes (older than `PRICE_STALE_SECONDS`) are ignored, and inverted or zero books are dropped.
- **Funding context.** Funding rates are normalized to an hourly rate per exchange, so venues with 1h, 4h and 8h funding intervals are comparable. Each signal shows what each leg would pay or receive.
- **Signal lifecycle.** Every opportunity is tracked until it converges, then the result is logged with its lifetime and peak spread. Telegram convergence messages are threaded as replies to the original alert.
- **CSV log** of every signal for later analysis.

## Architecture

```
parsers/<exchange>.py  ──►  scanner.on_price_update()  ──►  run_scanner() loop
   (WebSocket per exchange)       (latest quote per          (re-checks only changed symbols,
                                   symbol × exchange)          confirms, opens / closes signals)
                                                                     │
                                                          notifier (Telegram) + signals.csv
```

- `parsers/` – one module per exchange, plus `subscription_manager.py` (diff-based batched subscriptions) and `market_utils.py` (symbol normalization, liquidity set, de-duplication of unchanged ticks).
- `scanner.py` – quote store, best long/short selection, spread math, confirmation and convergence tracking.
- `notifier.py` – rate-limited Telegram queue (optional).
- `config.py` – all settings, overridable through `.env`.

## Quick start

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows  (Linux/macOS: source .venv/bin/activate)
pip install -r requirements.txt
cp .env.example .env          # edit thresholds / Telegram token if needed
python main.py
```

Python 3.10+. No exchange API keys are required – only public market data is used.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `EXCHANGES` | all 8 | Comma-separated list of exchanges to stream |
| `MIN_VOLUME_USD` | 500000 | 24h volume filter |
| `TAKER_FEE` | 0.001 | Fee per leg (0.1%) |
| `OPEN_SPREAD` | 0.006 | Net spread that triggers a signal (0.6%) |
| `CLOSE_SPREAD` | 0.0 | Exit edge at which a signal counts as converged |
| `CONFIRM_SECONDS` | 0.5 | How long the spread must persist |
| `PRICE_STALE_SECONDS` | 5 | Max quote age |
| `SIGNAL_COOLDOWN_SECONDS` | 300 | Min time between signals on one symbol |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | – | Enable Telegram alerts |

## Tests

```bash
pip install pytest
python -m pytest -q
```

## Notes

This repository is the market-data and signal part of a larger arbitrage system; order execution is intentionally not included. Use it for research and alerts. Nothing here is financial advice.
