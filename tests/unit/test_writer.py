import asyncio
import time

import pytest

from proxy.telemetry.ring import RingBuffer
from proxy.telemetry.sinks import MemorySink
from proxy.telemetry.writer import TelemetryWriter


def ev(i):
    from proxy.telemetry.events import TelemetryEvent
    return TelemetryEvent(ts=float(i), fingerprint="f", kind="read", target="primary",
                          latency_us=i, overhead_us=0, rows=0, bytes=0, cache_hit=False,
                          replica_lag_ms=0, inflight=0, policy_version="v", arm="static",
                          error=False, reason="scored")


def make(capacity=1000, **kw):
    ring = RingBuffer(capacity)
    sink = MemorySink()
    opts = dict(batch_size=50, flush_interval=0.02, write_timeout=0.2,
                backoff_initial=0.01, backoff_max=0.04)
    opts.update(kw)
    return ring, sink, TelemetryWriter(ring, sink, **opts)


async def wait_for(pred, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


async def test_events_are_flushed_on_the_interval():
    ring, sink, w = make()
    await w.start()
    for i in range(3):
        ring.push(ev(i))
    await wait_for(lambda: len(sink.events) == 3)
    assert [e.latency_us for e in sink.events] == [0, 1, 2]
    await w.stop()


async def test_a_full_batch_is_flushed_without_waiting_for_the_interval():
    ring, sink, w = make(batch_size=5, flush_interval=30)
    await w.start()
    for i in range(5):
        ring.push(ev(i))
    w.wake()
    await wait_for(lambda: len(sink.events) == 5, timeout=1.0)
    await w.stop()


async def test_batches_never_exceed_batch_size():
    ring, sink, w = make(batch_size=7)
    for i in range(30):
        ring.push(ev(i))
    await w.start()
    await wait_for(lambda: len(sink.events) == 30)
    assert max(sink.batches) <= 7 and sum(sink.batches) == 30
    await w.stop()


async def test_sink_outage_loses_nothing_and_preserves_order():
    ring, sink, w = make()
    sink.fail = True
    await w.start()
    for i in range(40):
        ring.push(ev(i))
    await wait_for(lambda: w.write_errors >= 2)
    assert not w.healthy and sink.events == []
    assert len(ring) == 40                       # everything is still buffered
    sink.fail = False
    await wait_for(lambda: len(sink.events) == 40)
    assert [e.latency_us for e in sink.events] == list(range(40))     # in order, no duplicates
    assert w.healthy
    await w.stop()


async def test_backoff_grows_and_is_capped():
    ring, sink, w = make(backoff_initial=0.01, backoff_max=0.04)
    sink.fail = True
    ring.push(ev(0))
    await w.start()
    await wait_for(lambda: w.write_errors >= 4)
    assert w._backoff == pytest.approx(0.04)
    await w.stop()


async def test_a_hung_sink_never_blocks_producers_and_memory_stays_bounded():
    ring, sink, w = make(capacity=100, write_timeout=0.05)
    sink.gate = asyncio.Event()                  # never opened: write() hangs forever
    await w.start()
    t0 = time.perf_counter()
    for i in range(50_000):
        ring.push(ev(i))
    elapsed = time.perf_counter() - t0
    assert elapsed < 2.0                          # push is O(1) and never waits on the sink
    assert len(ring) <= 100 and ring.dropped > 0
    await w.stop()


async def test_stop_flushes_what_is_left_and_closes_the_sink():
    ring, sink, w = make(flush_interval=30)
    await w.start()
    for i in range(7):
        ring.push(ev(i))
    await w.stop()
    assert len(sink.events) == 7 and sink.closed


async def test_stop_does_not_hang_when_the_sink_is_down():
    ring, sink, w = make(flush_interval=30, write_timeout=0.1)
    sink.gate = asyncio.Event()
    await w.start()
    ring.push(ev(0))
    t0 = time.perf_counter()
    await w.stop()
    assert time.perf_counter() - t0 < 2.0 and sink.closed


async def test_written_counter():
    ring, sink, w = make()
    await w.start()
    for i in range(12):
        ring.push(ev(i))
    await wait_for(lambda: w.written == 12)
    await w.stop()