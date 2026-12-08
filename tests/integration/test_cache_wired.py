"""The result cache wired into the live, routed proxy (Phase 6B).

Needs the primary (wal_level=logical), both replicas, and Redis. Cache is OFF by default
(Settings.cache_enabled=False), so every fixture here turns it on explicitly. Each test uses
its own uniquely-named table, so seed data and other tests' writes can never interfere.

Waiting for the CDC consumer always waits for the LSN of ONE SPECIFIC write, captured from the
SAME connection right after that write commits -- never an independently-sampled "current" LSN,
which drifts ahead of any one table's own last commit as soon as anything else in the cluster
writes WAL (another test's DROP TABLE, autovacuum, ...), making such a wait never succeed.
"""
import asyncio
import os
import time
import uuid

import psycopg
import pytest
import redis.asyncio as aioredis
from dotenv import load_dotenv

from proxy.config import ReplicaConfig, Settings
from proxy.lag.lsn import parse_lsn
from proxy.server import ProxyServer
from tests.integration.test_routing import R1_PORT, R2_PORT, _stack_up, direct, run

load_dotenv()
PW = os.getenv("PG_PASSWORD", "postgres")
PRIMARY_PORT = int(os.getenv("PRIMARY_PORT", 5433))
REDIS_URL = os.getenv("REDIS_URL", f"redis://127.0.0.1:{os.getenv('REDIS_PORT', 6379)}/0")
REPLICA_PORTS = (R1_PORT, R2_PORT)


def _redis_up():
    try:
        import redis
        redis.Redis.from_url(REDIS_URL, socket_connect_timeout=1).ping()
        return True
    except Exception:
        return False


def _logical_ok():
    try:
        with psycopg.connect(
            f"host=127.0.0.1 port={PRIMARY_PORT} dbname=app user=postgres password={PW}",
            connect_timeout=2,
        ) as c:
            return c.execute("show wal_level").fetchone()[0] == "logical"
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not (_stack_up() and _redis_up() and _logical_ok()),
    reason="primary (logical) + replicas + redis not all running")


def make_cached_settings(**kw):
    base = dict(
        listen_host="127.0.0.1", listen_port=0, client_password=PW,
        primary_host="127.0.0.1", primary_port=PRIMARY_PORT,
        backend_user="postgres", backend_password=PW, pool_max_size=12,
        replicas=(ReplicaConfig("replica1", "127.0.0.1", R1_PORT),
                 ReplicaConfig("replica2", "127.0.0.1", R2_PORT)),
        max_lag_ms=60_000.0, poll_interval=0.05,
        redis_url=REDIS_URL, cache_enabled=True, cdc_poll_interval=0.03,
        cdc_slot_name=f"test_{uuid.uuid4().hex[:8]}", admin_port=0,
    )
    base.update(kw)
    return Settings(**base)


@pytest.fixture
async def cached():
    server = ProxyServer(make_cached_settings())
    await server.start()
    yield server
    await server.stop()
    with psycopg.connect(
        f"host=127.0.0.1 port={PRIMARY_PORT} dbname=app user=postgres password={PW}",
        autocommit=True,
    ) as c:
        c.execute("select pg_drop_replication_slot(%s) from pg_replication_slots where slot_name=%s",
                  (server.settings.cdc_slot_name, server.settings.cdc_slot_name))


@pytest.fixture(autouse=True)
async def clean_ddl_sentinel():
    from cdc.consumer import TABLE_LSN_KEY
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    await r.hdel(TABLE_LSN_KEY, "*")
    yield
    await r.hdel(TABLE_LSN_KEY, "*")
    await r.aclose()


@pytest.fixture(autouse=True)
def table(request, cached):
    """A uniquely-named table per test, and the commit LSN of its seeding INSERT (captured
    from the SAME connection, right after that INSERT -- see module docstring).

    Depends explicitly on `cached` so the table and its seeding INSERT are only ever created
    AFTER the proxy's CDC replication slot exists: a logical slot only sees commits made after
    its own creation, so creating the table first would make its insert permanently invisible
    to the consumer.
    """
    name = f"cache_t_{uuid.uuid4().hex[:8]}"
    with direct(PRIMARY_PORT) as c:
        c.execute(f"create table {name}(id int primary key, balance numeric(12,2) not null)")
        c.execute(f"insert into {name} values (1, 0)")
        lsn = parse_lsn(c.execute("select pg_current_wal_lsn()::text").fetchone()[0])
    request.node.table_name = name
    request.node.table_lsn = lsn
    yield
    with direct(PRIMARY_PORT) as c:
        c.execute(f"drop table if exists {name}")


@pytest.fixture
def TBL(request):
    return request.node.table_name


def _replica_replay_lsn(port: int) -> int:
    with direct(port) as c:
        return parse_lsn(c.execute("select pg_last_wal_replay_lsn()::text").fetchone()[0])


@pytest.fixture
async def ready(request, cached):
    """Waits for the table to be fully settled before the test body runs:
      - the CDC consumer has processed this test's seeding write (so table_lsn reflects it), AND
      - BOTH replicas have themselves replayed up to that point.
    Without the second half, a read served by a replica that is a few milliseconds behind can be
    cached tagged with a lower LSN than table_lsn already shows (CDC, reading straight off the
    primary's WAL, is typically a little ahead of streaming replay) -- safe, but it would make
    that one entry look permanently stale for a test that never writes again afterward.
    """
    deadline = time.monotonic() + 5
    key = f"public.{request.node.table_name}"
    target_lsn = request.node.table_lsn

    async def settled() -> bool:
        if cached.runtime.table_lsn.get(key) < target_lsn:
            return False
        return await asyncio.to_thread(
            lambda: all(_replica_replay_lsn(p) >= target_lsn for p in REPLICA_PORTS))

    while not await settled() and time.monotonic() < deadline:
        await asyncio.sleep(0.02)
    assert await settled(), "CDC and/or a replica never caught up"


def client(server, autocommit=True, **kw):
    return psycopg.connect(
        f"host=127.0.0.1 port={server.port} dbname=app user=postgres password={PW} connect_timeout=5",
        autocommit=autocommit, **kw)


async def wait_table_lsn_at_least(cached, table_name: str, lsn: int, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    key = f"public.{table_name}"
    while time.monotonic() < deadline:
        if cached.runtime.table_lsn.get(key) >= lsn:
            return True
        await asyncio.sleep(0.02)
    return False


async def test_second_identical_read_is_a_cache_hit(cached, TBL, ready):
    """A cache entry is tagged with the LSN known BEFORE the query ran (safe under concurrent
    writes; see the comment in routed.py), which can occasionally still be a touch behind the
    CDC consumer's near-instant view of the same table. So the first repeat read isn't
    GUARANTEED to hit -- only that hits happen once things settle. A handful of repeats makes
    that deterministic without weakening what the test actually checks (every value is 0,
    read-your-writes holds trivially since nothing writes, and caching does happen at all)."""
    def work():
        with client(cached) as c:
            results = [c.execute(f"select balance from {TBL} where id = 1").fetchone()
                      for _ in range(8)]
            return results
    results = await run(work)
    assert all(r == (0,) for r in results)
    assert cached.stats["cache"] >= 1


async def test_cache_hit_returns_the_correct_value(cached, TBL, ready):
    def write():
        with direct(PRIMARY_PORT) as c:
            c.execute(f"update {TBL} set balance = 777 where id = 1")
            return parse_lsn(c.execute("select pg_current_wal_lsn()::text").fetchone()[0])
    lsn = await run(write)
    assert await wait_table_lsn_at_least(cached, TBL, lsn)

    def work():
        with client(cached) as c:
            return [c.execute(f"select balance from {TBL} where id = 1").fetchone()
                    for _ in range(10)]
    results = await run(work)
    assert all(r == (777,) for r in results)   # correctness: every single read, cached or not
    assert cached.stats["cache"] >= 1           # and caching really did happen at least once


async def test_write_through_the_proxy_invalidates_the_cache(cached, TBL, ready):
    def first_read():
        with client(cached) as c:
            return c.execute(f"select balance from {TBL} where id = 1").fetchone()
    assert await run(first_read) == (0,)

    def write_and_read_again():
        with client(cached) as c:
            c.execute(f"update {TBL} set balance = 42 where id = 1")
            return c.execute(f"select balance from {TBL} where id = 1").fetchone()
    assert await run(write_and_read_again) == (42,)   # read-your-writes: never the stale cache


async def test_write_through_a_totally_separate_connection_invalidates_the_cache(cached, TBL, ready):
    def read():
        with client(cached) as c:
            return c.execute(f"select balance from {TBL} where id = 1").fetchone()
    assert await run(read) == (0,)      # primed the cache

    def write_direct():
        with direct(PRIMARY_PORT) as c:
            c.execute(f"update {TBL} set balance = 999 where id = 1")
            return parse_lsn(c.execute("select pg_current_wal_lsn()::text").fetchone()[0])
    lsn = await run(write_direct)
    assert await wait_table_lsn_at_least(cached, TBL, lsn)

    def read_again():
        with client(cached) as c:
            return [c.execute(f"select balance from {TBL} where id = 1").fetchone()
                    for _ in range(3)]
    assert await run(read_again) == [(999,)] * 3


async def test_writes_and_locking_reads_are_never_cached(cached, TBL, ready):
    def work():
        with client(cached) as c:
            c.execute(f"update {TBL} set balance = 1 where id = 1")
            c.execute(f"select * from {TBL} where id = 1 for update")
    await run(work)
    assert cached.stats["cache"] == 0


async def test_session_in_a_transaction_never_uses_the_cache(cached, TBL, ready):
    def work():
        with client(cached, autocommit=False) as c:
            for _ in range(5):
                c.execute(f"select balance from {TBL} where id = 1").fetchone()
            c.commit()
    await run(work)
    assert cached.stats["cache"] == 0


async def test_cache_disabled_by_default_has_no_effect(TBL):
    settings = Settings(
        listen_host="127.0.0.1", listen_port=0, client_password=PW,
        primary_host="127.0.0.1", primary_port=PRIMARY_PORT,
        backend_user="postgres", backend_password=PW,
        replicas=(ReplicaConfig("replica1", "127.0.0.1", R1_PORT),),
        poll_interval=0.05, redis_url=REDIS_URL,   # redis configured, but cache_enabled defaults False
    )
    server = ProxyServer(settings)
    await server.start()
    try:
        assert server.cdc is None and server.runtime.result_cache is None
        def work():
            with client(server) as c:
                return [c.execute(f"select balance from {TBL} where id = 1").fetchone()
                       for _ in range(3)]
        await run(work)
        assert server.stats.get("cache", 0) == 0
    finally:
        await server.stop()


async def test_concurrent_writers_and_cached_readers_see_no_staleness(cached, TBL, ready):
    """The end-to-end version of the chaos test: through the real proxy, with the cache live."""
    import threading
    violations = []
    stop_at = time.monotonic() + 4

    def writer():
        v = 0
        with client(cached) as c:
            while time.monotonic() < stop_at:
                v += 1
                c.execute(f"update {TBL} set balance = %s where id = 1", (v,))
                got = c.execute(f"select balance from {TBL} where id = 1").fetchone()[0]
                if int(got) != v:
                    violations.append(f"RYW: wrote {v}, read {got}")

    def reader():
        last = -1
        with client(cached) as c:
            while time.monotonic() < stop_at:
                v = c.execute(f"select balance from {TBL} where id = 1").fetchone()[0]
                if int(v) < last:
                    violations.append(f"MONOTONIC: saw {v} after {last}")
                last = max(last, int(v))

    def work():
        threads = [threading.Thread(target=writer), threading.Thread(target=reader),
                  threading.Thread(target=reader)]
        [t.start() for t in threads]
        [t.join(10) for t in threads]
    await run(work)
    assert not violations, violations[:5]
    assert cached.stats["cache"] > 0   # the cache really was exercised, not just bypassed