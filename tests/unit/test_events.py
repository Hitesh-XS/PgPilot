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


def test_stage_timings_roundtrip():
    event = make(
        send_us=120,
        backend_read_us=3400,
        client_drain_us=560,
        relay_us=4100,
    )
    restored = TelemetryEvent.from_fields(event.to_fields())
    assert restored == event


def test_stage_timings_default_for_older_entries():
    fields = make().to_fields()
    fields.pop("send_us")
    fields.pop("backend_read_us")
    fields.pop("client_drain_us")
    fields.pop("relay_us")
    event = TelemetryEvent.from_fields(fields)
    assert event.send_us == 0
    assert event.backend_read_us == 0
    assert event.client_drain_us == 0
    assert event.relay_us == 0

def test_eligibility_state_roundtrip():
    snapshot = (
        '{"consistency_level":"session","min_lsn":1234,'
        '"max_lag_ms":500.0,"replicas":['
        '{"name":"replica1","eligible":true,"reason":"eligible"},'
        '{"name":"replica2","eligible":false,"reason":"below_session_lsn"}]}'
    )
    event = make(eligibility_state=snapshot)
    assert TelemetryEvent.from_fields(event.to_fields()) == event


def test_collection_run_id_defaults_for_older_entries():
    fields = make().to_fields()
    fields.pop("collection_run_id")
    event = TelemetryEvent.from_fields(fields)
    assert event.collection_run_id == ""

def test_eligibility_state_defaults_for_older_entries():
    fields = make().to_fields()
    fields.pop("eligibility_state")
    event = TelemetryEvent.from_fields(fields)
    assert event.eligibility_state == ""


def test_lsn_counters_roundtrip():
    event = make(primary_lsn_fetches=2, replica_lsn_refreshes=3)
    restored = TelemetryEvent.from_fields(event.to_fields())
    assert restored.primary_lsn_fetches == 2
    assert restored.replica_lsn_refreshes == 3


def test_lsn_counters_default_for_older_entries():
    fields = make().to_fields()
    fields.pop("primary_lsn_fetches")
    fields.pop("replica_lsn_refreshes")
    event = TelemetryEvent.from_fields(fields)
    assert event.primary_lsn_fetches == 0
    assert event.replica_lsn_refreshes == 0


def test_request_diagnostic_timings_roundtrip():
    event = make(
        primary_lsn_fetch_us=123,
        replica_lsn_refresh_us=456,
        pool_acquire_us=78,
        connection_switch_us=90,
        connection_switched=True,
    )
    assert TelemetryEvent.from_fields(event.to_fields()) == event


def test_request_diagnostic_timings_default_for_older_entries():
    fields = make().to_fields()
    for key in (
        "primary_lsn_fetch_us", "replica_lsn_refresh_us",
        "pool_acquire_us", "connection_switch_us", "connection_switched",
    ):
        fields.pop(key)
    event = TelemetryEvent.from_fields(fields)
    assert event.primary_lsn_fetch_us == 0
    assert event.replica_lsn_refresh_us == 0
    assert event.pool_acquire_us == 0
    assert event.connection_switch_us == 0
    assert event.connection_switched is False


def test_routing_probabilities_roundtrip():
    event = make(
        arm_conditional_probability=1 / 3,
        exploration_probability=0.10,
    )
    restored = TelemetryEvent.from_fields(event.to_fields())

    assert restored.arm_conditional_probability == 1 / 3
    assert restored.exploration_probability == 0.10


def test_routing_probabilities_are_serialized_as_strings():
    fields = make(
        arm_conditional_probability=1 / 3,
        exploration_probability=0.10,
    ).to_fields()

    assert fields["arm_conditional_probability"] == str(1 / 3)
    assert fields["exploration_probability"] == str(0.10)


def test_routing_probabilities_default_for_older_entries():
    fields = make().to_fields()
    fields.pop("arm_conditional_probability")
    fields.pop("exploration_probability")

    event = TelemetryEvent.from_fields(fields)

    assert event.arm_conditional_probability is None
    assert event.exploration_probability is None


def test_routing_probabilities_accept_redis_bytes():
    event = make(
        arm_conditional_probability=0.5,
        exploration_probability=0.10,
    )
    raw = {k.encode(): v.encode() for k, v in event.to_fields().items()}

    assert TelemetryEvent.from_fields(raw) == event