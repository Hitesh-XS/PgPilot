import asyncio

import pytest

from proxy.config import Settings
from proxy.lag.tracker import LagTracker
from proxy.pool.backend import BackendConn


class FakeWriter:
    def __init__(self):
        self.closing = False

    def is_closing(self):
        return self.closing

    def close(self):
        self.closing = True

    def write(self, data):
        pass

    async def drain(self):
        pass


class FakeReader:
    def at_eof(self):
        return False


class FakeConn:
    def __init__(self, block=False):
        self.closed = False
        self.writer = FakeWriter()
        self.reader = FakeReader()
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        if not block:
            self.release.set()
        self.active = 0
        self.max_active = 0

    async def simple_query(self, sql, timeout=5.0):
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        self.entered.set()
        try:
            await asyncio.wait_for(self.release.wait(), timeout)
            return [[b"0/10"]]
        finally:
            self.active -= 1

    async def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_background_primary_poll_does_not_block_request(monkeypatch):
    tracker = LagTracker(Settings())
    poll_conn = FakeConn(block=True)
    request_conn = FakeConn()
    connections = iter([poll_conn, request_conn])

    async def connect(*args, **kwargs):
        return next(connections)

    monkeypatch.setattr(BackendConn, "connect", connect)

    poll = asyncio.create_task(tracker._poll_primary_lsn())
    await asyncio.wait_for(poll_conn.entered.wait(), 1)

    result = await asyncio.wait_for(tracker.primary_lsn(), 1)

    assert result == 16
    assert tracker._primary_conn is request_conn
    assert tracker._poll_primary_conn is poll_conn

    poll_conn.release.set()
    await asyncio.wait_for(poll, 1)
    await tracker.stop()

    assert poll_conn.closed
    assert request_conn.closed


@pytest.mark.asyncio
async def test_request_primary_lsn_fetches_remain_serialized(monkeypatch):
    tracker = LagTracker(Settings())
    conn = FakeConn(block=True)

    async def connect(*args, **kwargs):
        return conn

    monkeypatch.setattr(BackendConn, "connect", connect)

    first = asyncio.create_task(tracker.primary_lsn())
    await asyncio.wait_for(conn.entered.wait(), 1)
    second = asyncio.create_task(tracker.primary_lsn())

    await asyncio.sleep(0)
    assert conn.max_active == 1

    conn.release.set()
    assert await asyncio.wait_for(first, 1) == 16
    assert await asyncio.wait_for(second, 1) == 16
    assert conn.max_active == 1

    await tracker.stop()
