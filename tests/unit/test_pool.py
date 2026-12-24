import asyncio

import pytest

from proxy.pool.backend import BackendConn
from proxy.pool.pool import Pool, PoolTimeout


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


def fake_conn(key):
    return BackendConn(
        "localhost", 5432, FakeReader(), FakeWriter(),
        1, 1, [], key,
    )


@pytest.mark.asyncio
async def test_waiter_reuses_released_connection(monkeypatch):
    pool = Pool("primary", "localhost", 5432, "user", "pass", max_size=1)
    key = pool.make_key("app", {})
    conn = fake_conn(key)

    async def connect(*args):
        return conn

    monkeypatch.setattr(BackendConn, "connect", connect)

    first = await pool.acquire("app", {})
    waiter = asyncio.create_task(pool.acquire("app", {}))

    while pool.stats()["waiting"] == 0:
        await asyncio.sleep(0)

    await pool.release(first, reusable=True, reset=False)
    second = await asyncio.wait_for(waiter, 1)

    assert second is first
    assert pool.stats()["wait_events"] == 1
    assert pool.stats()["waiting"] == 0
    assert pool.stats()["leased"] == 1

    await pool.release(second, reusable=False)


@pytest.mark.asyncio
async def test_cancelled_waiter_cleans_up_metrics(monkeypatch):
    pool = Pool("primary", "localhost", 5432, "user", "pass", max_size=1)
    key = pool.make_key("app", {})
    conn = fake_conn(key)

    async def connect(*args):
        return conn

    monkeypatch.setattr(BackendConn, "connect", connect)

    first = await pool.acquire("app", {})
    waiter = asyncio.create_task(pool.acquire("app", {}))

    while pool.stats()["waiting"] == 0:
        await asyncio.sleep(0)

    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter

    assert pool.stats()["waiting"] == 0
    assert pool.stats()["wait_events"] == 1
    assert pool.stats()["leased"] == 1

    await pool.release(first, reusable=False)


@pytest.mark.asyncio
async def test_multiple_waiters_are_woken_as_connections_release(monkeypatch):
    pool = Pool("primary", "localhost", 5432, "user", "pass", max_size=1)
    key = pool.make_key("app", {})
    conn = fake_conn(key)

    async def connect(*args):
        return conn

    monkeypatch.setattr(BackendConn, "connect", connect)

    first = await pool.acquire("app", {})
    waiters = [
        asyncio.create_task(pool.acquire("app", {}))
        for _ in range(3)
    ]

    while pool.stats()["waiting"] != 3:
        await asyncio.sleep(0)

    for _ in waiters:
        await pool.release(first, reusable=True, reset=False)
        first = await asyncio.wait_for(_, 1)

    assert pool.stats()["waiting"] == 0
    assert pool.stats()["wait_events"] == 3
    assert pool.stats()["leased"] == 1

    await pool.release(first, reusable=False)


@pytest.mark.asyncio
async def test_timeout_cleans_up_waiting_metrics(monkeypatch):
    pool = Pool(
        "primary", "localhost", 5432, "user", "pass",
        max_size=1, acquire_timeout=0.05,
    )
    key = pool.make_key("app", {})
    conn = fake_conn(key)

    async def connect(*args):
        return conn

    monkeypatch.setattr(BackendConn, "connect", connect)

    first = await pool.acquire("app", {})

    with pytest.raises(PoolTimeout):
        await pool.acquire("app", {})

    stats = pool.stats()
    assert stats["waiting"] == 0
    assert stats["wait_events"] == 1
    assert stats["wait_seconds"] >= 0.04
    assert stats["peak_waiting"] == 1
    assert stats["leased"] == 1

    await pool.release(first, reusable=False)

def test_waiting_property_matches_stats():
    pool = Pool("primary", "localhost", 5432, "user", "password")
    assert pool.waiting == pool.stats()["waiting"]
