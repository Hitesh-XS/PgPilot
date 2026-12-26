from hypothesis import given, strategies as st

from proxy.telemetry.events import TelemetryEvent


def make(**kw):
    base = dict(ts=1700000000.123456, fingerprint="abc123", kind="read", target="replica1",
                latency_us=412, overhead_us=37, rows=5, bytes=1024, cache_hit=False,
                replica_lag_ms=12, inflight=3, policy_version="static-1", arm="static",
                error=False, reason="scored", executed=True)
    base.update(kw)
    return TelemetryEvent(**base)


def test_fields_are_all_strings():
    fields = make().to_fields()
    assert all(isinstance(k, str) and isinstance(v, str) for k, v in fields.items())
    assert fields["cache_hit"] == "0" and fields["error"] == "0" and fields["rows"] == "5"


def test_executed_defaults_to_true_for_older_entries():
    fields = make().to_fields()
    del fields["executed"]
    assert TelemetryEvent.from_fields(fields).executed is True


def test_roundtrip():
    e = make(cache_hit=True, error=True, executed=False)
    assert TelemetryEvent.from_fields(e.to_fields()) == e


def test_from_fields_accepts_bytes_as_returned_by_redis_without_decoding():
    raw = {k.encode(): v.encode() for k, v in make().to_fields().items()}
    assert TelemetryEvent.from_fields(raw) == make()


@given(
    ts=st.floats(0, 4e9, allow_nan=False),
    fp=st.text(min_size=1, max_size=40),
    lat=st.integers(0, 10**9), rows=st.integers(0, 10**9), nbytes=st.integers(0, 10**12),
    flag=st.booleans(),
)
def test_roundtrip_property(ts, fp, lat, rows, nbytes, flag):
    e = make(ts=round(ts, 6), fingerprint=fp, latency_us=lat, rows=rows, bytes=nbytes,
             cache_hit=flag, error=not flag)
    assert TelemetryEvent.from_fields(e.to_fields()) == e

def test_candidate_state_roundtrip():
    snapshot = '[{"name":"replica1","is_primary":false,"inflight":2,"pool_waiting":1,"replica_lag_ms":5.0}]'
    event = make(candidate_state=snapshot)
    assert TelemetryEvent.from_fields(event.to_fields()) == event


def test_candidate_state_defaults_for_older_entries():
    fields = make().to_fields()
    fields.pop("candidate_state")
    assert TelemetryEvent.from_fields(fields).candidate_state == ""

def test_live_predictions_roundtrip():
    event = make(
        live_predictions_us='{"primary":120.5,"replica1":90.2}',
        live_prediction_sources='{"primary":"model","replica1":"model"}',
    )
    assert TelemetryEvent.from_fields(event.to_fields()) == event


def test_live_predictions_default_for_older_entries():
    fields = make().to_fields()
    fields.pop("live_predictions_us")
    fields.pop("live_prediction_sources")
    event = TelemetryEvent.from_fields(fields)
    assert event.live_predictions_us == ""
    assert event.live_prediction_sources == ""
