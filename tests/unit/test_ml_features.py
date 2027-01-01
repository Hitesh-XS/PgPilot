from ml.features.extract import event_to_row, events_to_rows
from proxy.telemetry.events import TelemetryEvent


def ev(**kw):
    base = dict(ts=1700000000.0, fingerprint="f1", kind="read", target="replica1",
                latency_us=300, overhead_us=10, rows=1, bytes=50, cache_hit=False,
                replica_lag_ms=5, inflight=2, policy_version="v", arm="static", error=False,
                reason="scored", executed=True)
    base.update(kw)
    return TelemetryEvent(**base)


def test_normal_event_becomes_a_row():
    r = event_to_row(ev())
    assert r is not None
    assert r.fingerprint == "f1" and r.target == "replica1" and r.latency_us == 300
    assert r.is_replica == 1 and 0 <= r.hour <= 23


def test_primary_is_not_a_replica():
    r = event_to_row(ev(target="primary"))
    assert r.is_replica == 0


def test_errors_are_excluded():
    assert event_to_row(ev(error=True)) is None


def test_unexecuted_prepare_only_cycles_are_excluded():
    assert event_to_row(ev(executed=False)) is None


def test_cache_hits_are_excluded():
    assert event_to_row(ev(target="cache")) is None


def test_zero_latency_is_excluded():
    assert event_to_row(ev(latency_us=0)) is None


def test_events_to_rows_filters_and_keeps_order():
    events = [ev(latency_us=100), ev(error=True), ev(latency_us=200), ev(executed=False)]
    rows = events_to_rows(events)
    assert [r.latency_us for r in rows] == [100, 200]

def test_extracts_live_routing_snapshot_features():
    snapshot = [{
        "name": "replica1",
        "latency_estimate_us": 24000.0,
        "latency_age_seconds": 0.35,
        "latency_estimate_known": 1,
    }]
    r = event_to_row(ev(candidate_state=__import__("json").dumps(snapshot)),
                     require_routing_snapshot=True)

    assert r is not None
    assert r.latency_estimate_us == 24000.0
    assert r.latency_age_seconds == 0.35
    assert r.latency_estimate_known == 1


def test_unknown_latency_snapshot_uses_explicit_unknown_values():
    snapshot = [{
        "name": "replica1",
        "latency_estimate_us": None,
        "latency_age_seconds": None,
        "latency_estimate_known": 0,
    }]
    r = event_to_row(ev(candidate_state=__import__("json").dumps(snapshot)),
                     require_routing_snapshot=True)

    assert r is not None
    assert r.latency_estimate_us == 0.0
    assert r.latency_age_seconds == -1.0
    assert r.latency_estimate_known == 0


def test_strict_extraction_excludes_missing_routing_snapshot():
    assert event_to_row(ev(), require_routing_snapshot=True) is None


def test_strict_extraction_preserves_policy_and_query_kind():
    snapshot = [{
        "name": "replica1",
        "latency_estimate_us": 10000.0,
        "latency_age_seconds": 0.2,
        "latency_estimate_known": 1,
    }]
    r = event_to_row(
        ev(candidate_state=__import__("json").dumps(snapshot),
           policy_version="collection-run-1", kind="read"),
        require_routing_snapshot=True,
    )

    assert r is not None
    assert r.policy_version == "collection-run-1"
    assert r.kind == "read"

def test_extracts_collection_run_id_separately_from_policy_version():
    r = event_to_row(
        ev(
            collection_run_id="collect-20261231-a",
            policy_version="static-1",
        )
    )

    assert r is not None
    assert r.collection_run_id == "collect-20261231-a"
    assert r.policy_version == "static-1"
