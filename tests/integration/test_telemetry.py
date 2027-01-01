"""Telemetry end to end: real queries -> Redis Stream + /metrics + /stats.

Needs the primary, both replicas AND Redis. Each test uses its own stream name and deletes it.
"""
import asyncio
import json
import os
import time
import uuid

import psycopg
import pytest
import redis
from dotenv import load_dotenv
from prometheus_client.parser import text_string_to_metric_families

from proxy.server import ProxyServer
from proxy.telemetry.events import TelemetryEvent
from tests.integration.test_routing import _stack_up, client, make_settings, run

load_dotenv()
REDIS_URL = os.getenv("REDIS_URL", f"redis://127.0.0.1:{os.getenv('REDIS_PORT', 6379)}/0")


def _redis_up():
    try:
        redis.Redis.from_url(REDIS_URL, socket_connect_timeout=1).ping()
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(not (_stack_up() and _redis_up()),
                                reason="primary + replicas + redis not all running")


@pytest.fixture
def stream():
    name = f"pgp:test:{uuid.uuid4().hex[:8]}"
    yield name
    redis.Redis.from_url(REDIS_URL).delete(name)


async def start(stream, **kw):
    settings = make_settings(redis_url=REDIS_URL, telemetry_stream=stream, admin_port=0,
                             telemetry_flush_interval=0.05, **kw)
    server = ProxyServer(settings)
    await server.start()
    return server


async def http_get(server, path):
    r, w = await asyncio.open_connection("127.0.0.1", server.admin_port)
    w.write(f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
    await w.drain()
    data = await asyncio.wait_for(r.read(), 5)
    w.close()
    return data.partition(b"\r\n\r\n")[2].decode()


def metric_samples(text):
    return [s for fam in text_string_to_metric_families(text) for s in fam.samples]


def read_stream(stream):
    entries = redis.Redis.from_url(REDIS_URL, decode_responses=True).xrange(stream)
    return [TelemetryEvent.from_fields(fields) for _, fields in entries]


async def wait_for(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition not reached in time")


def total_served(server):
    return sum(server.stats.values())


async def test_every_cycle_becomes_one_event_in_the_stream(stream):
    server = await start(stream)
    try:
        def work():
            with client(server) as c:
                for _ in range(10):
                    assert len(c.execute("select id from accounts where id <= 5").fetchall()) == 5
        await run(work)
        await wait_for(lambda: len(read_stream(stream)) == total_served(server))
        events = read_stream(stream)
        assert len(events) == total_served(server) >= 10

        reads = [e for e in events if e.kind == "read"]
        assert len({e.fingerprint for e in reads}) == 1          # same query shape
        executed = [e for e in reads if e.executed]
        prepare_only = [e for e in reads if not e.executed]       # psycopg's own "prepare" cycle
        assert len(executed) == 10
        assert all(e.rows == 0 for e in prepare_only)
        for e in executed:
            assert e.target in {"primary", "replica1", "replica2"}
            assert e.rows == 5 and e.bytes > 0 and e.latency_us > 0 and e.overhead_us >= 0
            assert not e.error and not e.cache_hit
            assert e.policy_version == "static-1" and e.arm == "static"
        assert [e.ts for e in events] == sorted(e.ts for e in events)    # stream order = time order
    finally:
        await server.stop()


async def test_shadow_target_is_recorded_in_stream_and_metrics(stream):
    server = await start(stream)
    expected_targets = []

    class DisagreeingShadow:
        def score(self, q, candidates, ctx):
            actual = server.runtime.router.scorer.score(q, list(candidates), ctx)
            expected_targets.append(actual.name)
            return next(t for t in candidates if t.name != actual.name)

    try:
        server.runtime.router.shadow_scorer = DisagreeingShadow()

        def work():
            with client(server) as c:
                return c.execute("select id from accounts where id = 997").fetchone()

        await run(work)
        await wait_for(lambda: len(read_stream(stream)) == total_served(server))

        events = read_stream(stream)
        executed = [e for e in events if e.executed and e.kind == "read"]
        assert len(executed) == 1

        event = executed[0]
        assert expected_targets
        assert event.target in expected_targets
        assert event.shadow_target
        assert event.shadow_target != event.target

        samples = metric_samples(await http_get(server, "/metrics"))
        disagreements = [
            sample for sample in samples
            if sample.name == "pgpilot_shadow_predictions_total"
            and sample.labels.get("agree") == "no"
        ]
        assert disagreements and disagreements[0].value >= 1
    finally:
        await server.stop()


async def test_candidate_state_records_eligible_backends_and_load(stream):
    server = await start(stream)
    try:
        def work():
            with client(server) as c:
                return c.execute(
                    "select id from accounts where id = 997"
                ).fetchone()

        await run(work)
        await wait_for(lambda: len(read_stream(stream)) == total_served(server))

        events = read_stream(stream)
        reads = [
            e for e in events
            if e.kind == "read" and e.executed and not e.error
        ]
        assert len(reads) == 1

        event = reads[0]
        assert event.candidate_state
        candidates = json.loads(event.candidate_state)

        assert isinstance(candidates, list)
        assert len(candidates) >= 2
        assert event.target in {c["name"] for c in candidates}
        assert "primary" in {c["name"] for c in candidates}

        for candidate in candidates:
            assert set(candidate) == {
                "name", "is_primary", "inflight", "inflight_read",
                "inflight_write", "inflight_other", "pool_waiting",
                "replica_lag_ms", "latency_estimate_us",
                "latency_age_seconds", "latency_estimate_known",
                "latency_estimate_source", "latency_estimate_samples",
            }
            assert isinstance(candidate["is_primary"], bool)
            assert isinstance(candidate["inflight"], int)
            assert isinstance(candidate["pool_waiting"], int)
            assert candidate["inflight"] >= 0
            assert candidate["pool_waiting"] >= 0
            assert candidate["replica_lag_ms"] >= 0
    finally:
        await server.stop()


async def test_writes_errors_and_literals_are_recorded_correctly(stream):
    server = await start(stream)
    try:
        def work():
            with client(server) as c:
                c.execute("insert into accounts(name) values ('telemetry_probe')")
                with pytest.raises(psycopg.errors.UndefinedTable):
                    c.execute("select * from no_such_table")
                a = c.execute("select name from accounts where id = 1").fetchone()
                b = c.execute("select name from accounts where id = 2").fetchone()
                return a, b
        await run(work)
        await wait_for(lambda: len(read_stream(stream)) == total_served(server))
        events = read_stream(stream)

        writes = [e for e in events if e.kind == "write"]
        assert len(writes) == 1 and writes[0].target == "primary" and writes[0].reason == "primary_only"
        errors = [e for e in events if e.error]
        assert len(errors) == 1
        lookups = [e for e in events if e.kind == "read" and not e.error and e.rows == 1]
        assert len(lookups) == 2 and lookups[0].fingerprint == lookups[1].fingerprint   # id=1 vs id=2
    finally:
        await server.stop()


async def test_metrics_and_stats_agree_with_the_stream(stream):
    server = await start(stream)
    try:
        def work():
            with client(server) as c:
                for i in range(15):
                    c.execute("select count(*) from accounts").fetchone()
                c.execute("update accounts set balance = balance where id = 1")
        await run(work)
        await wait_for(lambda: len(read_stream(stream)) == total_served(server))
        n_events = len(read_stream(stream))

        samples = metric_samples(await http_get(server, "/metrics"))
        counted = sum(s.value for s in samples if s.name == "pgpilot_queries_total")
        assert counted == n_events == total_served(server)
        assert any(s.name == "pgpilot_query_duration_seconds_bucket" for s in samples)
        written = [s.value for s in samples if s.name == "pgpilot_telemetry_events_total"
                   and s.labels.get("result") == "written"]
        assert written == [n_events]
        decisions = {s.labels["reason"]: s.value for s in samples if s.name == "pgpilot_routing_decisions_total"}
        assert sum(decisions.values()) == n_events and "primary_only" in decisions

        stats = json.loads(await http_get(server, "/stats"))
        assert stats["mode"] == "routed" and sum(stats["served"].values()) == n_events
        assert {r["name"] for r in stats["replicas"]} == {"replica1", "replica2"}
        assert all(r["healthy"] for r in stats["replicas"])
        assert stats["telemetry"]["written"] == n_events and stats["telemetry"]["sink_healthy"] is True
        assert stats["pools"]["primary"]["total"] >= 1
    finally:
        await server.stop()


async def test_a_dead_redis_never_affects_queries(stream):
    settings = make_settings(redis_url="redis://127.0.0.1:1/0", admin_port=0,
                             telemetry_flush_interval=0.05, telemetry_ring=20)
    server = ProxyServer(settings)
    await server.start()
    try:
        def work():
            t0 = time.perf_counter()
            with client(server) as c:
                for _ in range(60):
                    assert c.execute("select count(*) from accounts").fetchone()[0] >= 1000
            return time.perf_counter() - t0
        elapsed = await run(work)
        assert elapsed < 10                                   # queries were not slowed by the outage

        await wait_for(lambda: server.runtime.telemetry.writer.write_errors >= 1)
        stats = json.loads(await http_get(server, "/stats"))
        assert stats["telemetry"]["sink_healthy"] is False
        assert stats["telemetry"]["ring_size"] <= 20 and stats["telemetry"]["dropped_overflow"] > 0
        samples = metric_samples(await http_get(server, "/metrics"))
        assert [s.value for s in samples if s.name == "pgpilot_telemetry_sink_healthy"] == [0.0]
        assert sum(s.value for s in samples if s.name == "pgpilot_queries_total") >= 60   # metrics unaffected
    finally:
        await server.stop()


async def test_events_survive_a_redis_outage_and_arrive_in_order(stream):
    server = await start(stream)
    sink = server.runtime.telemetry.sink
    real_write = sink.write

    async def broken(events):
        raise ConnectionError("redis went away")
    try:
        def run_queries(n):
            with client(server) as c:
                for i in range(n):
                    c.execute("select count(*) from accounts").fetchone()

        await run(run_queries, 5)
        await wait_for(lambda: len(read_stream(stream)) == total_served(server))

        sink.write = broken                                    # --- outage begins
        await run(run_queries, 20)
        await wait_for(lambda: server.runtime.telemetry.writer.write_errors >= 2)
        assert len(read_stream(stream)) < total_served(server)  # not delivered yet

        sink.write = real_write                                # --- redis is back
        await wait_for(
            lambda: (
                len(read_stream(stream)) == total_served(server)
                and server.runtime.telemetry.writer.healthy
            ),
            timeout=10,
        )
        events = read_stream(stream)
        assert len(events) == total_served(server)             # nothing lost
        assert [e.ts for e in events] == sorted(e.ts for e in events)   # nothing reordered
        assert server.runtime.telemetry.writer.healthy
    finally:
        sink.write = real_write
        await server.stop()


async def test_the_stream_is_trimmed_to_roughly_its_maxlen(stream):
    server = await start(stream, telemetry_maxlen=100)
    try:
        def work():
            with client(server) as c:
                for _ in range(700):
                    c.execute("select 1").fetchone()
        await run(work)
        await wait_for(lambda: server.runtime.telemetry.writer.written >= 700, timeout=10)
        length = redis.Redis.from_url(REDIS_URL).xlen(stream)
        assert 100 <= length <= 400          # approximate trimming works in whole nodes
    finally:
        await server.stop()


async def test_admin_endpoint_is_off_unless_asked_for(stream):
    server = ProxyServer(make_settings())
    await server.start()
    try:
        assert server.admin_port is None
    finally:
        await server.stop()


async def test_shadow_predictions_and_sources_are_recorded(stream):
    server = await start(stream)

    class PredictingShadow:
        last_predictions_us = {
            "replica1": 1200.5,
            "replica2": 1400.25,
            "primary": 2100.0,
        }
        last_prediction_sources = {
            "replica1": "model",
            "replica2": "empirical_missing_quantile",
            "primary": "model",
        }

        def score(self, q, candidates, ctx):
            return next(t for t in candidates if t.name == "replica1")

    try:
        server.runtime.router.shadow_scorer = PredictingShadow()

        def work():
            with client(server) as c:
                return c.execute(
                    "select id from accounts where id = 997"
                ).fetchone()

        await run(work)
        await wait_for(lambda: len(read_stream(stream)) == total_served(server))

        events = read_stream(stream)
        executed = [
            e for e in events
            if e.kind == "read" and e.executed and not e.error
        ]
        assert len(executed) == 1

        event = executed[0]
        assert json.loads(event.shadow_predictions_us) == (
            PredictingShadow.last_predictions_us
        )
        assert json.loads(event.shadow_prediction_sources) == (
            PredictingShadow.last_prediction_sources
        )
        assert event.shadow_target == "replica1"
    finally:
        await server.stop()