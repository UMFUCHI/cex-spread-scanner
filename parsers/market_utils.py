import asyncio
import random
from typing import Dict, Iterable, Optional, Set, Tuple


def normalize_symbol(
    symbol: str,
    *,
    upper: bool = True,
    strip_suffixes: Tuple[str, ...] = (),
    replace_map: Optional[Dict[str, str]] = None,
    remove_underscores: bool = False,
) -> str:
    if not symbol:
        return ""

    s = symbol

    if replace_map:
        for src, dst in replace_map.items():
            s = s.replace(src, dst)

    if strip_suffixes:
        for suffix in strip_suffixes:
            if s.endswith(suffix):
                s = s[: -len(suffix)]
                break

    if remove_underscores:
        s = s.replace("_", "")

    if upper:
        s = s.upper()

    return s


def update_liquid_set(
    liquid_set: Set[str],
    volume_cache: Dict[str, float],
    min_volume: float,
    symbols: Optional[Iterable[str]] = None,
) -> bool:
    changed = False
    if symbols is None:
        symbols = volume_cache.keys()

    for s in symbols:
        vol = volume_cache.get(s, 0.0)
        if vol >= min_volume:
            if s not in liquid_set:
                liquid_set.add(s)
                changed = True
        else:
            if s in liquid_set:
                liquid_set.remove(s)
                changed = True

    return changed


def should_emit(
    last_emit: Dict[str, Tuple[float, float, Optional[float]]],
    symbol: str,
    bid: float,
    ask: float,
    funding: Optional[float],
) -> bool:
    prev = last_emit.get(symbol)
    current = (bid, ask, funding)
    if prev == current:
        return False
    last_emit[symbol] = current
    return True


async def subscription_sleep(seconds: float, jitter: float = 0.1) -> None:
    if seconds <= 0:
        await asyncio.sleep(0)
        return
    if jitter <= 0:
        await asyncio.sleep(seconds)
        return
    delta = seconds * jitter
    await asyncio.sleep(random.uniform(seconds - delta, seconds))

