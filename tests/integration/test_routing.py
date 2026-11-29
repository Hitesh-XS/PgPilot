"""Routed proxy against a real primary and two streaming replicas.

Replication lag is injected with pg_wal_replay_pause() / pg_wal_replay_resume() on the
replicas, so the tests do not depend on how the Docker stack was configured. Every test
resumes replay when it finishes, even on failure.

Skipped automatically unless the primary AND both replicas are reachable.
"""
import asyncio
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest
from dotenv import load_dotenv

from proxy.config import ReplicaConfig, Settings
from proxy.server import ProxyServer

load_dotenv()
PW = os.getenv("PG_PASSWORD", "postgres")
PRIMARY_PORT = int(os.getenv("PRIMARY_PORT", 5433))
R1_PORT = int(os.getenv("REPLICA1_PORT", 5434))
R2_PORT = int(os.getenv("REPLICA2_PORT", 5435))
PORTS = {"primary": PRIMARY_PORT, "replica1": R1_PORT, "replica2": R2_PORT}


def direct(port, autocommit=True):
    return psycopg.connect(
        f"host=127.0.0.1 port={port} dbname=app user=postgres password={PW} connect_timeout=2",
        autocommit=autocommit)


def _stack_up():
    try:
        direct(PRIMARY_PORT).close()
        for port in (R1_PORT, R2_PORT):
            with direct(port) as c:
                if not c.execute("select pg_is_in_recovery()").fetchone()[0]:
                    return False
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not _stack_up(), reason="primary + 2 replicas not running")


# ------------------------------------------------------------------ helpers

def make_settings(replicas=None, **kw):
    if replicas is None:
        replicas = (ReplicaConfig("replica1", "127.0.0.1", R1_PORT),
                    ReplicaConfig("replica2", "127.0.0.1", R2_PORT))
    base = dict(listen_host="127.0.0.1", listen_port=0, client_password=PW,
                primary_host="127.0.0.1", primary_port=PRIMARY_PORT,
                backend_user="postgres", backend_password=PW, pool_max_size=12,
                replicas=tuple(replicas), max_lag_ms=60_000.0, poll_interval=0.05)
    base.update(kw)
    return Settings(**base)


class RoundRobin:
    """Deterministically rotates through the eligible candidates: maximum replica switching."""

    def __init__(self):
        self.i = 0

    def score(self, q, candidates, ctx):
        t = candidates[self.i % len(candidates)]
        self.i += 1
        return t


class Lag:
    """Injects replication lag. Always call resume_all()."""

    def __init__(self):
        self.conns = {n: direct(PORTS[n]) for n in ("replica1", "replica2")}
        self.primary = direct(PRIMARY_PORT)

    def pause(self, name):
        c = self.conns[name]
        c.execute("select pg_wal_replay_pause()")
        wait_until(lambda: c.execute("select pg_get_wal_replay_pause_state()").fetchone()[0]
                   == "paused", 5, f"{name} did not pause")

    def resume_all(self):
        for c in self.conns.values():
            c.execute("select pg_wal_replay_resume()")

    def primary_lsn(self):
        return self.primary.execute("select pg_current_wal_lsn()").fetchone()[0]

    def wait_caught_up(self, *names, timeout=10):
        lsn = self.primary_lsn()
        for n in names:
            c = self.conns[n]
            wait_until(lambda: c.execute("select pg_last_wal_replay_lsn() >= %s::pg_lsn",
                                         (lsn,)).fetchone()[0], timeout, f"{n} never caught up")

    def close(self):
        for c in (*self.conns.values(), self.primary):
            c.close()


def wait_until(pred, timeout, message="timed out"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return
        time.sleep(0.02)
    raise AssertionError(message)


@pytest.fixture
def lag():
    l = Lag()
    l.resume_all()
    l.wait_caught_up("replica1", "replica2")
    yield l
    l.resume_all()
    l.close()


async def make_server(settings=None, scorer=None):
    server = ProxyServer(settings or make_settings(), scorer=scorer)
    await server.start()
    return server


@pytest.fixture
async def routed():
    server = await make_server()
    yield server
    await server.stop()


@pytest.fixture
async def rr_server():
    server = await make_server(scorer=RoundRobin())
    yield server
    await server.stop()


def dsn(server, **extra):
    opts = " ".join(f"{k}={v}" for k, v in extra.items())
    return (f"host=127.0.0.1 port={server.port} dbname=app user=postgres "
            f"password={PW} connect_timeout=5 {opts}")


def client(server, autocommit=True, **kw):
    return psycopg.connect(dsn(server), autocommit=autocommit, **kw)


async def run(fn, *args):
    return await asyncio.to_thread(fn, *args)


def balance(c, account_id):
    return int(c.execute("select balance from accounts where id = %s", (account_id,)).fetchone()[0])


# -------------------------------------------------------------------- basics

async def test_idle_reads_are_served_by_replicas(routed):
    def work():
        with client(routed) as c:
            return [c.execute("select count(*) from accounts").fetchone()[0] for _ in range(20)]
    counts = await run(work)
    assert all(n >= 1000 for n in counts)
    # >= 20: after 5 identical queries psycopg adds a separate "prepare" cycle of its own
    assert routed.stats["replica1"] + routed.stats["replica2"] >= 20
    assert routed.stats["primary"] == 0


async def test_writes_go_to_the_primary_and_commit(routed):
    marker = f"routed_{time.time_ns()}"

    def work():
        with client(routed) as c:
            c.execute("insert into accounts(name) values (%s)", (marker,))
        with direct(PRIMARY_PORT) as d:
            return d.execute("select count(*) from accounts where name=%s", (marker,)).fetchone()[0]
    assert await run(work) == 1
    assert routed.stats["primary"] >= 1


async def test_transactions_stay_on_the_primary(routed):
    def work():
        with client(routed, autocommit=False) as c:      # psycopg's default: BEGIN first
            c.execute("select count(*) from accounts").fetchone()
            c.execute("select count(*) from accounts").fetchone()
            c.commit()
    await run(work)
    assert routed.stats["replica1"] == 0 and routed.stats["replica2"] == 0
    assert routed.stats["primary"] >= 3


async def test_session_state_pins_the_session_to_the_primary(routed):
    def work():
        with client(routed) as c:
            c.execute("set statement_timeout = 1234")
            seen = [c.execute("show statement_timeout").fetchone()[0]]
            seen += [c.execute("select count(*) from accounts").fetchone()[0] for _ in range(5)]
            return seen
    seen = await run(work)
    assert seen[0] == "1234ms"
    assert routed.stats["replica1"] == 0 and routed.stats["replica2"] == 0   # pinned


# ----------------------------------------------- the consistency guarantees

async def test_read_your_writes_while_replicas_lag(routed, lag):
    lag.pause("replica1")
    lag.pause("replica2")
    before_stats = {n: routed.stats[n] for n in ("replica1", "replica2", "primary")}

    def work():
        marker0 = random.randint(10**6, 10**7)
        with client(routed) as writer, client(routed) as other:
            old = balance(other, 1)                            # session B: no writes yet
            seen = []
            for i in range(30):
                marker = marker0 + i
                writer.execute("update accounts set balance = %s where id = 1", (marker,))
                seen.append((marker, balance(writer, 1)))
            return old, seen, balance(other, 1)
    old, seen, other_after = await run(work)

    assert all(got == want for want, got in seen), "read-your-writes violated"
    # The writer's 30 reads could only be served by the primary (replicas are paused)...
    assert routed.stats["primary"] - before_stats["primary"] >= 60
    # ...while another session, which never wrote, was happily served stale data by a replica.
    assert other_after == old
    assert routed.stats["replica1"] + routed.stats["replica2"] > before_stats["replica1"] + before_stats["replica2"]


async def test_replica_serves_the_writer_again_once_it_catches_up(routed, lag):
    def work():
        with client(routed) as c:
            c.execute("update accounts set balance = 555 where id = 4")
            assert balance(c, 4) == 555                         # right after the write
            lag.wait_caught_up("replica1", "replica2")
            time.sleep(0.4)                                      # let the tracker poll
            return [balance(c, 4) for _ in range(10)]
    start = routed.stats["replica1"] + routed.stats["replica2"]
    assert await run(work) == [555] * 10
    assert routed.stats["replica1"] + routed.stats["replica2"] - start >= 10


async def test_monotonic_reads_when_the_scorer_switches_replicas(rr_server, lag):
    def work():
        with direct(PRIMARY_PORT) as d:
            d.execute("update accounts set balance = 1 where id = 2")
            lag.wait_caught_up("replica1", "replica2")
            lag.pause("replica2")
            d.execute("update accounts set balance = 100 where id = 2")
        lag.wait_caught_up("replica1")
        time.sleep(0.4)                                          # tracker sees the new state
        with client(rr_server) as c:
            return [balance(c, 2) for _ in range(30)]
    seen = await run(work)
    assert seen == sorted(seen), f"reads went backwards: {seen}"
    assert seen[-1] == 100
    assert rr_server.stats["replica1"] >= 1


async def test_random_lag_chaos_has_zero_violations(rr_server, lag):
    """Writers check read-your-writes, readers check monotonic reads, while replicas are
    paused and resumed at random. Any violation fails the test."""
    stop = threading.Event()
    violations: list[str] = []
    ops = {"writes": 0, "reads": 0}

    def writer_session(i):
        account = 10 + i
        with client(rr_server) as c:
            while not stop.is_set():
                marker = random.randint(1, 10**9)
                c.execute("update accounts set balance = %s where id = %s", (marker, account))
                got = balance(c, account)
                ops["writes"] += 1
                if got != marker:
                    violations.append(f"RYW: account {account} wrote {marker}, read {got}")

    def counter_writer():
        with direct(PRIMARY_PORT) as d:
            while not stop.is_set():
                d.execute("update accounts set balance = balance + 1 where id = 3")
                time.sleep(0.01)

    def reader_session(i):
        last = -1
        with client(rr_server) as c:
            while not stop.is_set():
                v = balance(c, 3)
                ops["reads"] += 1
                if v < last:
                    violations.append(f"MONOTONIC: reader {i} saw {v} after {last}")
                last = max(last, v)

    def chaos():
        rng = random.Random(1234)
        while not stop.is_set():
            name = rng.choice(["replica1", "replica2"])
            lag.pause(name)
            time.sleep(rng.uniform(0.05, 0.3))
            lag.conns[name].execute("select pg_wal_replay_resume()")
            time.sleep(rng.uniform(0.02, 0.15))

    def work():
        # Reset the counter BEFORE any reader starts, and let every replica see the reset,
        # otherwise readers legitimately observe the previous run's final value first.
        with direct(PRIMARY_PORT) as d:
            d.execute("update accounts set balance = 0 where id = 3")
        lag.wait_caught_up("replica1", "replica2")
        time.sleep(0.3)
        with ThreadPoolExecutor(8) as ex:
            futures = [ex.submit(counter_writer), ex.submit(chaos)]
            futures += [ex.submit(writer_session, i) for i in range(3)]
            futures += [ex.submit(reader_session, i) for i in range(2)]
            time.sleep(5)
            stop.set()
            for f in futures:
                f.result(timeout=20)
    await run(work)
    assert not violations, violations[:5]
    assert ops["writes"] > 50 and ops["reads"] > 50, ops
    assert rr_server.stats["replica1"] + rr_server.stats["replica2"] > 0   # replicas really served reads


# ----------------------------------------------------- failures and fallbacks

async def test_unreachable_replica_is_ejected_and_reads_still_work():
    settings = make_settings(replicas=(ReplicaConfig("replica1", "127.0.0.1", R1_PORT),
                                       ReplicaConfig("dead", "127.0.0.1", 1)))
    server = await make_server(settings)
    try:
        def work():
            with client(server) as c:
                return [c.execute("select count(*) from accounts").fetchone()[0] for _ in range(10)]
        assert all(n >= 1000 for n in await run(work))
        assert server.stats["dead"] == 0
        assert server.stats["replica1"] >= 10           # (psycopg adds a prepare cycle after 5)
        assert server.stats["primary"] == 0
    finally:
        await server.stop()


async def test_replica_connection_failure_retries_elsewhere(routed):
    pool = routed.runtime.pools["replica1"]
    pool.port = 1                       # new connections to replica1 are refused from now on...
    await pool.close()                  # ...and idle ones are dropped; the tracker still thinks it is healthy

    def work():
        with client(routed) as c:
            return [c.execute("select count(*) from accounts").fetchone()[0] for _ in range(5)]
    assert all(n >= 1000 for n in await run(work))
    assert routed.stats["replica1"] == 0
    assert routed.stats["replica2"] + routed.stats["primary"] == 5


async def test_no_replicas_available_falls_back_to_primary():
    server = await make_server(make_settings(replicas=(ReplicaConfig("a", "127.0.0.1", 1),
                                                       ReplicaConfig("b", "127.0.0.1", 2))))
    try:
        def work():
            with client(server) as c:
                return c.execute("select count(*) from accounts").fetchone()[0]
        assert await run(work) >= 1000
        assert server.stats["primary"] == 1
    finally:
        await server.stop()


# ----------------------------------------- prepared statements across backends

async def test_prepared_statements_follow_the_session_across_backends(rr_server):
    def work():
        with client(rr_server, prepare_threshold=0) as c:        # prepare every statement
            return [int(c.execute("select balance from accounts where id = %s", (i,)).fetchone()[0] - c.execute(
                "select balance from accounts where id = %s", (i,)).fetchone()[0]) for i in range(1, 31)]
    assert await run(work) == [0] * 30
    s = rr_server.stats
    # The session's statements really moved between backends (which ones are eligible at any
    # instant depends on how recently the tracker polled, so only require movement).
    assert sum(1 for n in ("replica1", "replica2", "primary") if s[n] > 0) >= 2, dict(s)


async def test_colliding_statement_names_from_different_clients_do_not_clash(rr_server):
    def client_a():
        with client(rr_server, prepare_threshold=0) as c:
            return [int(c.execute("select id * 2 from accounts where id = %s", (i,)).fetchone()[0]) == i * 2
                    for i in range(1, 41)]

    def client_b():
        with client(rr_server, prepare_threshold=0) as c:
            return [c.execute("select name from accounts where id = %s", (i,)).fetchone()[0] == f"user_{i}"
                    for i in range(1, 41)]

    def work():
        with ThreadPoolExecutor(2) as ex:
            a, b = ex.submit(client_a), ex.submit(client_b)
            return a.result(30), b.result(30)
    a, b = await run(work)
    assert all(a) and all(b)       # both clients call their first statement "_pg3_0"


async def test_executemany_pipeline_switches_to_relay_mode_and_keeps_working(routed):
    """psycopg3's executemany uses libpq pipeline mode, which sends Flush messages."""
    def work():
        with client(routed) as c:
            for _ in range(8):      # after 5 runs psycopg prepares the statement ("_pg3_0")
                c.execute("select balance from accounts where id = %s", (1,)).fetchone()
            cur = c.cursor()
            cur.executemany("update accounts set balance = balance where id = %s",
                            [(i,) for i in range(1, 6)])
            # the statement prepared BEFORE the switch must still work after it
            after = [c.execute("select balance from accounts where id = %s", (1,)).fetchone()
                     for _ in range(3)]
            return cur.rowcount, len(after)
    rowcount, n_after = await run(work)
    assert rowcount >= 1 and n_after == 3


async def test_flush_gets_its_responses_without_a_sync(routed):
    """Speak the wire protocol by hand: Parse + Flush must produce ParseComplete immediately."""
    import struct
    from proxy.protocol import messages as pm
    from proxy.protocol.codec import read_message, send

    r, w = await asyncio.open_connection("127.0.0.1", routed.port)
    try:
        w.write(pm.startup_message({"user": "postgres", "database": "app"}))
        await w.drain()
        assert (await read_message(r)).payload[:4] == struct.pack("!I", pm.AUTH_CLEARTEXT)
        await send(w, pm.Message(b"p", PW.encode() + b"\0"))
        while (await read_message(r)).type != b"Z":
            pass

        await send(w, pm.Message(b"P", b"s1\0select 1\0\x00\x00"), pm.Message(b"H", b""))
        first = await asyncio.wait_for(read_message(r), 5)
        assert first.type == b"1"                                     # ParseComplete, no Sync sent

        await send(w, pm.Message(b"B", b"\0s1\0\x00\x00\x00\x00\x00\x00"),
                   pm.Message(b"E", b"\0\x00\x00\x00\x00"), pm.Message(b"S", b""))
        types = []
        while True:
            msg = await asyncio.wait_for(read_message(r), 5)
            types.append(msg.type)
            if msg.type == b"Z":
                break
        assert b"D" in types and types[0] == b"2"                      # BindComplete, DataRow ...
    finally:
        w.close()