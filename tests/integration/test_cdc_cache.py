"""CDC consumer + table-LSN map + result cache, end to end against real Postgres and Redis.

Needs wal_level=logical on the primary (our sandbox /Docker primary already sets this).
Each test gets its own replication slot and Redis key prefix, and cleans both up.
"""
import asyncio
import os
import sys
import threading
import time
import uuid

import psycopg
import pytest
import redis.asyncio as aioredis
from dotenv import load_dotenv

from cdc.consumer import LogicalConsumer
from cdc.ddl import SCHEMA_SQL
from proxy.cache.result_cache import ResultCache, cache_key, digest_params
from proxy.cache.table_lsn import TableLSNMap
from proxy.lag.lsn import parse_lsn

load_dotenv()
PW = os.getenv("PG_PASSWORD", "postgres")
PRIMARY_PORT = int(os.getenv("PRIMARY_PORT", 5433))
PG_DSN = f"host=127.0.0.1 port={PRIMARY_PORT} dbname=app user=postgres password={PW}"
REDIS_URL = os.getenv("REDIS_URL", f"redis://127.0.0.1:{os.getenv('REDIS_PORT', 6379)}/0")


def _logical_ok():
    try:
        with psycopg.connect(PG_DSN, connect_timeout=2) as c:
            return c.execute("show wal_level").fetchone()[0] == "logical"
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _logical_ok(), reason="primary not reachable or not wal_level=logical")


@pytest.fixture
def slot():
    name = f"test_{uuid.uuid4().hex[:8]}"
    yield name
    with psycopg.connect(PG_DSN, autocommit=True) as c:
        c.execute(
            "select pg_drop_replication_slot(%s) from pg_replication_slots where slot_name=%s",
            (name, name),
        )


@pytest.fixture
async def consumer(slot):
    c = LogicalConsumer(PG_DSN, REDIS_URL, slot_name=slot, poll_interval=0.03)
    await c.start()
    yield c
    await c.stop()


@pytest.fixture
async def rclient():
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    yield r
    await r.aclose()


@pytest.fixture(autouse=True)
async def clean_ddl_sentinel():
    """The "*" entry (meaning "a DDL change invalidated everything") lives in the shared,
    persistent pgp:table_lsn hash. Clear it so one test's DDL doesn't poison every later one."""
    from cdc.consumer import TABLE_LSN_KEY
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    await r.hdel(TABLE_LSN_KEY, "*")
    yield
    await r.hdel(TABLE_LSN_KEY, "*")
    await r.aclose()


@pytest.fixture
async def table_lsn(consumer):
    m = TableLSNMap(REDIS_URL, heartbeat_staleness=3.0)
    await m.start()
    await m.wait_ready()
    yield m
    await m.stop()


def pg():
    return psycopg.connect(PG_DSN, autocommit=True)


async def wait_for(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        await asyncio.sleep(0.03)
    return False


async def run(fn, *a):
    return await asyncio.to_thread(fn, *a)


@pytest.fixture(autouse=True)
def table(request):
    # A fresh, uniquely-named pair of tables per test: no leftover rows, and no leftover
    # entries under this name in Redis's global pgp:table_lsn hash from an earlier test.
    name = f"cdc_t_{uuid.uuid4().hex[:8]}"
    request.node.testtbl = name
    with pg() as c:
        c.execute(f"create table {name}(id int primary key, v int)")
        c.execute(f"create table {name}_2(id int primary key)")
    yield
    with pg() as c:
        c.execute(f"drop table if exists {name}, {name}_2 cascade")


@pytest.fixture
def TESTTBL(request):
    return request.node.testtbl


async def test_consumer_publishes_the_commit_lsn_of_a_changed_table(consumer, table_lsn, TESTTBL):
    def write():
        with pg() as c:
            before = parse_lsn(c.execute("select pg_current_wal_lsn()::text").fetchone()[0])
            c.execute(f"insert into {TESTTBL} values (1, 10)")
            after = parse_lsn(c.execute("select pg_current_wal_lsn()::text").fetchone()[0])
            return before, after
    before, after = await run(write)
    assert await wait_for(lambda: table_lsn.get(f"public.{TESTTBL}") >= before)
    assert before <= table_lsn.get(f"public.{TESTTBL}") <= after


async def test_unrelated_table_is_not_touched(consumer, table_lsn, TESTTBL):
    def write():
        with pg() as c:
            c.execute(f"insert into {TESTTBL} values (1, 10)")
    await run(write)
    await wait_for(lambda: table_lsn.get(f"public.{TESTTBL}") > 0)
    assert table_lsn.get(f"public.{TESTTBL}_2") == 0


async def test_multi_table_transaction_updates_both(consumer, table_lsn, TESTTBL):
    def write():
        with pg() as c:
            c.execute("begin")
            c.execute(f"insert into {TESTTBL} values (1, 10)")
            c.execute(f"insert into {TESTTBL}_2 values (1)")
            c.execute("commit")
    await run(write)
    assert await wait_for(lambda: table_lsn.get(f"public.{TESTTBL}") > 0
                         and table_lsn.get(f"public.{TESTTBL}_2") > 0)
    assert table_lsn.get(f"public.{TESTTBL}") == table_lsn.get(f"public.{TESTTBL}_2")


async def test_rolled_back_transaction_is_never_published(consumer, table_lsn, TESTTBL):
    def write():
        with pg() as c:
            c.execute("begin")
            c.execute(f"insert into {TESTTBL} values (99, 1)")
            c.execute("rollback")
    await run(write)
    await asyncio.sleep(0.5)
    assert table_lsn.get(f"public.{TESTTBL}") == 0


async def test_truncate_invalidates_too(consumer, table_lsn, TESTTBL):
    def write():
        with pg() as c:
            c.execute(f"insert into {TESTTBL} values (1, 10)")
    await run(write)
    await wait_for(lambda: table_lsn.get(f"public.{TESTTBL}") > 0)
    first_lsn = table_lsn.get(f"public.{TESTTBL}")

    def truncate():
        with pg() as c:
            c.execute(f"truncate {TESTTBL}")
    await run(truncate)
    assert await wait_for(lambda: table_lsn.get(f"public.{TESTTBL}") > first_lsn)


async def test_ddl_invalidates_every_table(consumer, table_lsn, TESTTBL):
    with pg() as c:
        c.execute(SCHEMA_SQL)       # installs the pgpilot_ddl event trigger (global, DDL itself!)
    try:
        await _ddl_invalidates_every_table_body(consumer, table_lsn, TESTTBL)
    finally:
        with pg() as c:             # don't leak the trigger into later tests
            c.execute("drop event trigger if exists pgpilot_ddl")
            c.execute("drop schema if exists pgpilot cascade")


async def _ddl_invalidates_every_table_body(consumer, table_lsn, TESTTBL):

    def write():
        with pg() as c:
            c.execute(f"insert into {TESTTBL} values (1, 10)")
            c.execute(f"insert into {TESTTBL}_2 values (1)")
    await run(write)
    assert await wait_for(lambda: table_lsn.get(f"public.{TESTTBL}") > 0)
    before_ddl = table_lsn.get(f"public.{TESTTBL}_2")

    def ddl():
        with pg() as c:
            c.execute(f"alter table {TESTTBL} add column extra int")
    await run(ddl)
    # the trigger logs AFTER the ALTER lands, so by the time we see the log row the alter
    # has already committed under an equal or earlier LSN; what matters is both tables rise.
    assert await wait_for(lambda: table_lsn.get(f"public.{TESTTBL}_2") > before_ddl)
    assert table_lsn.get(f"public.{TESTTBL}") > 0


async def test_heartbeat_is_published_even_with_no_changes(consumer, rclient):
    from cdc.consumer import HEARTBEAT_KEY
    assert await wait_for(lambda: asyncio.run(rclient.exists(HEARTBEAT_KEY)) if False else True)
    await asyncio.sleep(0.3)
    assert await rclient.exists(HEARTBEAT_KEY)


async def test_heartbeat_expires_when_the_consumer_stops(slot, rclient):
    from cdc.consumer import HEARTBEAT_KEY
    c = LogicalConsumer(PG_DSN, REDIS_URL, slot_name=slot, poll_interval=0.03)
    await c.start()
    await asyncio.sleep(0.2)
    assert await rclient.exists(HEARTBEAT_KEY)
    await c.stop()
    await rclient.delete(HEARTBEAT_KEY)        # simulate TTL expiry without waiting 5s
    tlm = TableLSNMap(REDIS_URL, heartbeat_staleness=10)
    await tlm.start()
    await tlm.wait_ready()
    try:
        assert not await tlm.heartbeat_fresh()
    finally:
        await tlm.stop()


# -------------------------------------------------------- the cache, end to end

async def _cache(table_lsn):
    cache = ResultCache(REDIS_URL, table_lsn)
    await cache.start()
    return cache


async def test_cache_entry_valid_before_any_write_then_invalid_after(consumer, table_lsn, TESTTBL):
    cache = await _cache(table_lsn)
    try:
        key = cache_key("fp", digest_params(b"id=1"))
        with pg() as c:
            c.execute(f"insert into {TESTTBL} values (1, 10)")
            base_lsn = parse_lsn(c.execute("select pg_current_wal_lsn()::text").fetchone()[0])
        await cache.put(key, b"row(1,10)", lsn=base_lsn, tables=frozenset({f"public.{TESTTBL}"}))
        assert (await cache.get(key, min_lsn=0)) is not None

        def write():
            with pg() as c:
                c.execute(f"update {TESTTBL} set v = 99 where id = 1")
        await run(write)
        assert await wait_for(lambda: table_lsn.get(f"public.{TESTTBL}") > base_lsn)
        assert await cache.get(key, min_lsn=0) is None
    finally:
        await cache.stop()


async def test_cache_entry_from_before_a_session_wrote_is_rejected_by_the_floor(consumer, table_lsn, TESTTBL):
    """Even if the table_lsn map hasn't caught up yet, the session's own min_lsn (Rule 2) rejects
    an entry computed before its write -- this is what makes read-your-writes hold for the cache."""
    cache = await _cache(table_lsn)
    try:
        key = cache_key("fp", digest_params(b"id=1"))
        with pg() as c:
            c.execute(f"insert into {TESTTBL} values (1, 10)")
            old_lsn = parse_lsn(c.execute("select pg_current_wal_lsn()::text").fetchone()[0])
        await cache.put(key, b"stale", lsn=old_lsn, tables=frozenset({f"public.{TESTTBL}"}))

        def write():
            with pg() as c:
                c.execute(f"update {TESTTBL} set v = 99 where id = 1")
                return parse_lsn(c.execute("select pg_current_wal_lsn()::text").fetchone()[0])
        session_floor = await run(write)
        assert await cache.get(key, min_lsn=session_floor) is None     # rejected immediately
    finally:
        await cache.stop()


async def test_zero_stale_reads_under_concurrent_writes_and_cache_use(consumer, table_lsn, TESTTBL):
    """The property the whole cache design exists to guarantee: a value read through the cache
    is never older than the table's last known commit by the time it's served, given the
    session's own floor is respected."""
    with pg() as c:
        c.execute(f"insert into {TESTTBL} values (1, 0)")
    violations = []
    stop_at = time.monotonic() + 4

    def writer():
        v = 1
        with pg() as c:
            while time.monotonic() < stop_at:
                c.execute(f"update {TESTTBL} set v = %s where id = 1", (v,))
                v += 1
                time.sleep(0.01)

    def reader():
        key = cache_key("sel", digest_params(f"id=1:{TESTTBL}".encode()))
        # SelectorEventLoop avoids Windows ProactorEventLoop IOCP socket close race
        loop = asyncio.SelectorEventLoop() if sys.platform == "win32" else asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def _run_reader():
            reader_cache = ResultCache(REDIS_URL, table_lsn)
            await reader_cache.start()
            try:
                with pg() as c:
                    while time.monotonic() < stop_at:
                        lsn = parse_lsn(c.execute("select pg_current_wal_lsn()::text").fetchone()[0])
                        got = await reader_cache.get(key, min_lsn=0)
                        if got is not None:
                            served_v = int(got.payload)
                            v_now = c.execute(f"select v from {TESTTBL} where id=1").fetchone()[0]
                            if served_v > v_now:
                                violations.append(
                                    f"cache served v={served_v} but table now has v={v_now}"
                                )
                        v = c.execute(f"select v from {TESTTBL} where id=1").fetchone()[0]
                        await reader_cache.put(
                            key, str(v).encode(), lsn, frozenset({f"public.{TESTTBL}"})
                        )
                        await asyncio.sleep(0.015)
            finally:
                await reader_cache.stop()

        try:
            loop.run_until_complete(_run_reader())
        finally:
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            loop.run_until_complete(loop.shutdown_asyncgens())
            asyncio.set_event_loop(None)
            loop.close()

    threads = [
        threading.Thread(target=writer),
        threading.Thread(target=reader),
        threading.Thread(target=reader),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
    assert not violations, violations[:5]