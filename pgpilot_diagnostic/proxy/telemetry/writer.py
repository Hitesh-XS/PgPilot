"""Background task that moves events from the ring buffer to a sink, in batches.

Fail-open by design: the sink can be slow, down, or hung and the proxy's query path is never
affected. The worst case is that the ring fills and the oldest events are dropped (counted).
"""
from __future__ import annotations

import asyncio
import logging

from proxy.telemetry.events import TelemetryEvent
from proxy.telemetry.ring import RingBuffer
from proxy.telemetry.sinks import Sink

log = logging.getLogger("pgpilot.telemetry")


class TelemetryWriter:
    def __init__(self, ring: RingBuffer[TelemetryEvent], sink: Sink, *, batch_size: int = 500,
                 flush_interval: float = 0.25, write_timeout: float = 2.0,
                 backoff_initial: float = 0.5, backoff_max: float = 5.0):
        self.ring = ring
        self.sink = sink
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.write_timeout = write_timeout
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        # counters, read at scrape time
        self.written = 0
        self.write_errors = 0
        self.dropped_on_error = 0          # requeue overflow after failed writes
        self.healthy = True
        self._backoff = 0.0
        self._wake = asyncio.Event()
        self._stopping = False
        self._task: asyncio.Task | None = None

    def wake(self) -> None:
        """Ask for an early flush (a full batch is waiting). Cheap and non-blocking."""
        self._wake.set()

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        self._stopping = True
        self._wake.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=self.write_timeout * 2)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._task.cancel()
                await asyncio.gather(self._task, return_exceptions=True)
        try:
            await asyncio.wait_for(self._flush(), timeout=self.write_timeout)   # last, best-effort
        except Exception:
            pass
        await self.sink.close()

    # ------------------------------------------------------------------ loop
    async def _run(self) -> None:
        while not self._stopping:
            try:
                await asyncio.wait_for(self._wake.wait(), self.flush_interval)
            except asyncio.TimeoutError:
                pass
            self._wake.clear()
            await self._flush()
            if self._backoff and not self._stopping:
                await asyncio.sleep(self._backoff)       # cool down while the sink is unhealthy

    async def _flush(self) -> None:
        while len(self.ring):
            batch = self.ring.drain(self.batch_size)
            try:
                await asyncio.wait_for(self.sink.write(batch), self.write_timeout)
            except asyncio.CancelledError:
                self.ring.requeue_front(batch)
                raise
            except Exception as e:
                self.write_errors += 1
                self.dropped_on_error += self.ring.requeue_front(batch)
                self._backoff = min(self.backoff_max,
                                    self._backoff * 2 if self._backoff else self.backoff_initial)
                if self.healthy:
                    log.warning("telemetry sink failed (%r); buffering, will keep retrying", e)
                self.healthy = False
                return
            self.written += len(batch)
            if not self.healthy:
                log.info("telemetry sink recovered")
            self.healthy = True
            self._backoff = 0.0