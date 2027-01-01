from proxy.profiling import StageProfiler


def test_stage_profiler_aggregates_count_mean_and_percentiles():
    profiler = StageProfiler()
    for value in (1_000_000, 2_000_000, 3_000_000, 4_000_000):
        profiler.observe_ns("classify", value, kind="inclusive")

    stage = profiler.snapshot()["stages"]["classify"]
    assert stage["count"] == 4
    assert stage["mean_ms"] == 2.5
    assert stage["p50_ms"] == 2.0
    assert stage["p95_ms"] == 3.0
    assert stage["kind"] == "inclusive"


def test_stage_profiler_bounds_samples():
    profiler = StageProfiler(max_samples=3)
    for value in (1_000_000, 2_000_000, 3_000_000, 4_000_000):
        profiler.observe_ns("pool_wait", value)

    stage = profiler.snapshot()["stages"]["pool_wait"]
    assert stage["count"] == 3
    assert stage["mean_ms"] == 3.0
    assert stage["max_ms"] == 4.0
    assert stage["sample_limit"] == 3


def test_stage_profiler_preserves_overlap_metadata():
    profiler = StageProfiler()
    profiler.observe_ns(
        "connection_switch",
        5_000_000,
        kind="inclusive",
        parent="pool_lease",
    )

    stage = profiler.snapshot()["stages"]["connection_switch"]
    assert stage["kind"] == "inclusive"
    assert stage["parent"] == "pool_lease"


def test_stage_profiler_ignores_negative_durations():
    profiler = StageProfiler()
    profiler.observe_ns("classify", -1)

    snapshot = profiler.snapshot()
    assert snapshot["enabled"] is True
    assert snapshot["stages"] == {}
