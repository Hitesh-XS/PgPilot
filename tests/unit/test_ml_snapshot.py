import json

import pytest

from ml.features.snapshot import export_snapshot, valid_collection_event
from proxy.telemetry.events import TelemetryEvent


def make_event(**overrides):
    values = dict(
        ts=1700000000.0,
        fingerprint="fp1",
        kind="read",
        target="replica1",
        latency_us=1000,
        overhead_us=20,
        rows=1,
        bytes=50,
        cache_hit=False,
        replica_lag_ms=0,
        inflight=1,
        policy_version="static-1",
        collection_run_id="collect-run-1",
        arm="explore",
        error=False,
        reason="scored",
        executed=True,
        candidate_state=json.dumps([
            {"name": "primary", "latency_estimate_us": 10000},
            {"name": "replica1", "latency_estimate_us": 12000},
        ]),
    )
    values.update(overrides)
    return TelemetryEvent(**values)


def test_valid_collection_event_is_accepted():
    assert valid_collection_event(make_event(), "collect-run-1")


def test_other_run_is_excluded():
    assert not valid_collection_event(make_event(), "collect-run-2")


def test_missing_chosen_candidate_is_excluded():
    event = make_event(target="replica2")
    assert not valid_collection_event(event, "collect-run-1")


def test_invalid_snapshot_is_excluded():
    event = make_event(candidate_state="not-json")
    assert not valid_collection_event(event, "collect-run-1")


def test_snapshot_preserves_complete_candidate_state(tmp_path):
    output = tmp_path / "run.jsonl"
    event = make_event()

    count = export_snapshot([event], "collect-run-1", output)

    assert count == 1
    record = json.loads(output.read_text(encoding="utf-8"))
    assert record["run_id"] == "collect-run-1"
    assert record["event"]["candidate_state"] == event.candidate_state
    assert record["event"]["arm"] == "explore"
    assert record["event"]["policy_version"] == "static-1"
    assert record["event"]["collection_run_id"] == "collect-run-1"


def test_snapshot_refuses_to_overwrite(tmp_path):
    output = tmp_path / "run.jsonl"
    output.write_text("preserve me", encoding="utf-8")

    with pytest.raises(FileExistsError):
        export_snapshot([make_event()], "collect-run-1", output)

    assert output.read_text(encoding="utf-8") == "preserve me"


def test_failed_events_are_excluded(tmp_path):
    output = tmp_path / "run.jsonl"
    events = [
        make_event(error=True),
        make_event(executed=False),
        make_event(latency_us=0),
        make_event(arm="static"),
    ]

    assert export_snapshot(events, "collect-run-1", output) == 0
