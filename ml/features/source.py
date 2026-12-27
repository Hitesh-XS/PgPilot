"""Pull training events out of Redis Streams (sync psycopg-style, called via asyncio.to_thread
by callers, matching the rest of the project's Windows-safe pattern for blocking I/O)."""
from __future__ import annotations

import redis

from proxy.telemetry.events import TelemetryEvent


def read_stream(redis_url: str, stream: str, max_events: int = 200_000) -> list[TelemetryEvent]:
    """Read up to `max_events` of the most recent entries from a telemetry stream."""
    r = redis.Redis.from_url(redis_url, decode_responses=True)
    entries = r.xrevrange(stream, count=max_events)
    return [TelemetryEvent.from_fields(fields) for _, fields in reversed(entries)]


def stream_length(redis_url: str, stream: str) -> int:
    r = redis.Redis.from_url(redis_url, decode_responses=True)
    try:
        return int(r.xlen(stream))
    finally:
        r.close()
