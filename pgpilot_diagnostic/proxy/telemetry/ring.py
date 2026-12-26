"""Bounded, non-blocking event buffer. The hot path only ever calls push()."""
from __future__ import annotations

from collections import deque
from typing import Generic, TypeVar

T = TypeVar("T")


class RingBuffer(Generic[T]):
    """When full, the OLDEST entry is dropped (and counted). push() never blocks or raises.

    Single-threaded asyncio use: no locking needed.
    """

    def __init__(self, capacity: int):
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self.capacity = capacity
        self._d: deque[T] = deque()
        self.dropped = 0

    def push(self, item: T) -> None:
        d = self._d
        if len(d) >= self.capacity:
            d.popleft()
            self.dropped += 1
        d.append(item)

    def drain(self, max_items: int) -> list[T]:
        """Remove and return up to max_items of the oldest entries, in order."""
        d = self._d
        n = min(max_items, len(d))
        return [d.popleft() for _ in range(n)]

    def requeue_front(self, items: list[T]) -> int:
        """Put a batch that could not be delivered back at the FRONT, keeping its order.

        The batch is older than everything buffered, so if there is no room it is the part that
        is dropped. Returns how many items were dropped.
        """
        d = self._d
        dropped = 0
        for item in reversed(items):
            if len(d) >= self.capacity:
                dropped += 1
            else:
                d.appendleft(item)
        self.dropped += dropped
        return dropped

    def __len__(self) -> int:
        return len(self._d)