"""Where drained telemetry batches go."""
from __future__ import annotations

import asyncio
from typing import Protocol

import redis.asyncio as aioredis

from proxy.telemetry.events import TelemetryEvent


class Sink(Protocol):
    async def write(self, events: list[TelemetryEvent]) -> None: ...
    async def close(self) -> None: ...


class RedisStreamSink:
    """XADD every event to a Redis Stream (approximate MAXLEN trimming)."""

    def __init__(self, url: str, stream: str, maxlen: int):
        self.stream = stream
        self.maxlen = maxlen
        self._client = aioredis.from_url(
            url, decode_responses=True, socket_timeout=1.5, socket_connect_timeout=1.0)

    async def write(self, events: list[TelemetryEvent]) -> None:
        pipe = self._client.pipeline(transaction=False)
        for e in events:
            pipe.xadd(self.stream, e.to_fields(), maxlen=self.maxlen, approximate=True)
        await pipe.execute()

    async def close(self) -> None:
        try:
            await self._client.aclose()
        except Exception:
            pass


class MemorySink:
    """Keeps events in a list. For tests; can be told to fail or to hang."""

    def __init__(self) -> None:
        self.events: list[TelemetryEvent] = []
        self.batches: list[int] = []
        self.fail = False
        self.gate: asyncio.Event | None = None   # if set, write() waits until the gate opens
        self.closed = False

    async def write(self, events: list[TelemetryEvent]) -> None:
        if self.gate is not None:
            await self.gate.wait()
        if self.fail:
            raise ConnectionError("sink unavailable")
        self.events.extend(events)
        self.batches.append(len(events))

    async def close(self) -> None:
        self.closed = True