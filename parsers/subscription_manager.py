import asyncio
from typing import Iterable, List, Optional, Set


def _chunk_list(items: List[str], size: Optional[int]) -> Iterable[List[str]]:
    if not size or size <= 0 or len(items) <= size:
        yield items
        return
    for i in range(0, len(items), size):
        yield items[i:i + size]


class SubscriptionManager:

    def __init__(self, subscribe_fn, unsubscribe_fn, *, chunk_size: Optional[int] = None):
        self.subscribe_fn = subscribe_fn
        self.unsubscribe_fn = unsubscribe_fn
        self.chunk_size = chunk_size
        self.subscribed: Set[str] = set()
        self.lock = asyncio.Lock()

    async def reset(self) -> None:
        async with self.lock:
            self.subscribed.clear()

    async def sync(self, ws, target_symbols: Iterable[str]) -> None:
        async with self.lock:
            target = set(target_symbols)

            if target == self.subscribed:
                return

            new_symbols = [s for s in target if s not in self.subscribed]
            dead_symbols = [s for s in self.subscribed if s not in target]

            for batch in _chunk_list(new_symbols, self.chunk_size):
                if batch:
                    await self.subscribe_fn(ws, batch)
                    self.subscribed.update(batch)

            for batch in _chunk_list(dead_symbols, self.chunk_size):
                if batch:
                    await self.unsubscribe_fn(ws, batch)
                    for s in batch:
                        self.subscribed.discard(s)
