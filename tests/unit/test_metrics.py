from collections import Counter as Tally
from types import SimpleNamespace

import pytest
from prometheus_client.parser import text_string_to_metric_families

from proxy.classify.classifier import Classifier
from proxy.config import Settings
from proxy.metrics import Metrics, reason_category
from proxy.router.rules import ReplicaState
from proxy.telemetry.ring import RingBuffer


def samples(metrics):
    out = {}
    for fam in text_string_to_metric_families(metrics.render().decode()):
        for s in fam.samples:
            out[(s.name, tuple(sorted(s.labels.items())))] = s.value
    return out


def value(metrics, name, **labels):
    return samples(metrics).get((name, tuple(sorted(labels.items()))))


@pytest.mark.parametrize("reason, expected", [
    ("session pinned", "pinned"),
    ("in transaction", "in_txn"),
    ("primary-only: function:random (not allowlisted)", "primary_only"),
    ("primary-only: InsertStmt", "primary_only"),
    ("strong consistency", "strong"),
    ("no usable replica", "no_replica"),
    ("scored", "scored"),
    ("fallback: scorer error", "fallback"),
    ("fallback: primary LSN unavailable", "fallback"),
    ("something new", "other"),
    ("", "other"),
])
def test_reason_category(reason, expected):
    assert reason_category(reason) == expected


def test_observe_query_updates_counters_and_histograms():
    m = Metrics()
    m.observe_query("replica1", "read", False, 0.0004, 0.00005, rows=5, nbytes=300)
    m.observe_query("replica1", "read", False, 0.0004, 0.00005, rows=0, nbytes=50)
    m.observe_query("primary", "write", True, 0.002, 0.0001, rows=0, nbytes=10)
    assert value(m, "pgpilot_queries_total", target="replica1", kind="read", outcome="ok") == 2
    assert value(m, "pgpilot_queries_total", target="primary", kind="write", outcome="error") == 1
    assert value(m, "pgpilot_rows_returned_total", target="replica1") == 5
    assert value(m, "pgpilot_bytes_returned_total", target="replica1") == 350
    assert value(m, "pgpilot_query_duration_seconds_count", target="replica1") == 2
    assert value(m, "pgpilot_proxy_overhead_seconds_count") == 3


def test_other_counters():
    m = Metrics()
    m.routing_decision("scored")
    m.routing_decision("scored")
    m.lsn_fetch("primary", True)
    m.lsn_fetch("replica", False)
    m.retry("replica2")
    m.session_pin("session_state")
    m.relay_switch()
    m.auth_failure()
    assert value(m, "pgpilot_routing_decisions_total", reason="scored") == 2
    assert value(m, "pgpilot_lsn_fetches_total", type="primary", outcome="ok") == 1
    assert value(m, "pgpilot_lsn_fetches_total", type="replica", outcome="error") == 1
    assert value(m, "pgpilot_retries_total", target="replica2") == 1
    assert value(m, "pgpilot_session_pins_total", reason="session_state") == 1
    assert value(m, "pgpilot_relay_mode_switches_total") == 1
    assert value(m, "pgpilot_auth_failures_total") == 1


def test_client_connection_gauge():
    m = Metrics()
    m.client_connected()
    m.client_connected()
    m.client_disconnected()
    assert m.active_clients == 1
    assert value(m, "pgpilot_client_connections_active") == 1
    assert value(m, "pgpilot_client_connections_total") == 2


def test_instances_do_not_share_state():
    a, b = Metrics(), Metrics()
    a.auth_failure()
    assert value(a, "pgpilot_auth_failures_total") == 1
    assert value(b, "pgpilot_auth_failures_total") == 0


def test_no_label_can_explode_cardinality():
    """Labels must come from small fixed sets: never a fingerprint, SQL text or session id."""
    m = Metrics()
    names = {label for fam in m.registry.collect() for s in fam.samples for label in s.labels}
    m.observe_query("primary", "read", False, 0.001, 0.0, 0, 0)
    names |= {label for fam in m.registry.collect() for s in fam.samples for label in s.labels}
    assert not names & {"fingerprint", "sql", "query", "session", "user", "pid"}


class FakePool:
    def __init__(self, **stats):
        self._s = stats

    def stats(self):
        return self._s


def fake_runtime(*, replicas=(), routed=True, writer=None):
    tracker = SimpleNamespace(replica_states=lambda: list(replicas)) if routed else None
    ring = RingBuffer(10)
    telemetry = SimpleNamespace(ring=ring, writer=writer)
    clf = Classifier()
    clf.classify("select 1")
    clf.classify("select 1")
    return SimpleNamespace(
        settings=Settings(), routed=routed, tracker=tracker, classifier=clf, telemetry=telemetry,
        pools={
            "primary": FakePool(total=3, idle=1, leased=2, waiting=1,
                                wait_events=7, wait_seconds=1.25, peak_waiting=3),
            "replica1": FakePool(total=1, idle=1, leased=0, waiting=0,
                                 wait_events=2, wait_seconds=0.5, peak_waiting=1),
        },
    )


def test_scrape_time_collector_reports_live_state():
    m = Metrics()
    m.attach(fake_runtime(replicas=[
        ReplicaState("replica1", 1000, 250.0, True),
        ReplicaState("replica2", 0, float("inf"), False),
    ]))
    assert value(m, "pgpilot_replica_lag_seconds", replica="replica1") == pytest.approx(0.25)
    assert value(m, "pgpilot_replica_lag_seconds", replica="replica2") is None   # never polled
    assert value(m, "pgpilot_replica_healthy", replica="replica1") == 1
    assert value(m, "pgpilot_replica_healthy", replica="replica2") == 0
    assert value(m, "pgpilot_replica_replay_lsn_bytes", replica="replica1") == 1000
    assert value(m, "pgpilot_pool_connections", target="primary", state="leased") == 2
    assert value(m, "pgpilot_pool_connections", target="primary", state="waiting") == 1
    assert value(m, "pgpilot_pool_wait_events_total", target="primary") == 7
    assert value(m, "pgpilot_pool_wait_seconds_total", target="primary") == pytest.approx(1.25)
    assert value(m, "pgpilot_pool_waiting_peak", target="primary") == 3
    assert value(m, "pgpilot_classifier_cache_hits_total") == 1
    assert value(m, "pgpilot_classifier_cache_misses_total") == 1
    assert value(m, "pgpilot_info", mode="routed", policy_version="static-1") == 1
    assert value(m, "pgpilot_uptime_seconds") >= 0


def test_collector_in_passthrough_mode_has_no_replica_metrics():
    m = Metrics()
    m.attach(fake_runtime(routed=False))
    assert not any(name.startswith("pgpilot_replica_") for name, _ in samples(m))
    assert value(m, "pgpilot_info", mode="pass-through", policy_version="static-1") == 1


def test_telemetry_fates_are_exposed():
    m = Metrics()
    writer = SimpleNamespace(written=40, dropped_on_error=3, write_errors=2, healthy=False)
    rt = fake_runtime(writer=writer)
    rt.telemetry.ring.dropped = 7
    m.attach(rt)
    assert value(m, "pgpilot_telemetry_events_total", result="written") == 40
    assert value(m, "pgpilot_telemetry_events_total", result="dropped_error") == 3
    assert value(m, "pgpilot_telemetry_events_total", result="dropped_overflow") == 7
    assert value(m, "pgpilot_telemetry_write_errors_total") == 2
    assert value(m, "pgpilot_telemetry_sink_healthy") == 0