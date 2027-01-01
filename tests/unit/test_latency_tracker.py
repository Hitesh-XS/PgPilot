import pytest

from proxy.router.latency import LatencyTracker


def test_fingerprint_latency_uses_ewma():
    tracker = LatencyTracker(alpha=0.5)

    tracker.observe("replica1", "query-a", 1000, now=10)
    tracker.observe("replica1", "query-a", 2000, now=11)

    estimate = tracker.get("replica1", "query-a", now=12)

    assert estimate is not None
    assert estimate.latency_us == 1500
    assert estimate.samples == 2
    assert estimate.source == "fingerprint"


def test_unseen_fingerprint_falls_back_to_target_latency():
    tracker = LatencyTracker(alpha=0.5)

    tracker.observe("replica1", "query-a", 1000, now=10)
    tracker.observe("replica1", "query-b", 3000, now=11)

    estimate = tracker.get("replica1", "query-c", now=12)

    assert estimate is not None
    assert estimate.latency_us == 2000
    assert estimate.samples == 2
    assert estimate.source == "target_fallback"


def test_stale_fingerprint_and_target_samples_expire():
    tracker = LatencyTracker(max_age_seconds=5)

    tracker.observe("replica1", "query-a", 1000, now=10)

    assert tracker.get("replica1", "query-a", now=14) is not None
    assert tracker.get("replica1", "query-a", now=16) is None


def test_new_observation_replaces_expired_sample():
    tracker = LatencyTracker(alpha=0.2, max_age_seconds=5)

    tracker.observe("replica1", "query-a", 1000, now=10)
    tracker.observe("replica1", "query-a", 5000, now=20)

    estimate = tracker.get("replica1", "query-a", now=20)

    assert estimate is not None
    assert estimate.latency_us == 5000
    assert estimate.samples == 1


@pytest.mark.parametrize(
    "target,fingerprint,latency",
    [
        ("", "query-a", 1000),
        ("replica1", "", 1000),
        ("replica1", "query-a", 0),
        ("replica1", "query-a", -100),
    ],
)
def test_invalid_observations_are_ignored(target, fingerprint, latency):
    tracker = LatencyTracker()

    tracker.observe(target, fingerprint, latency, now=10)

    assert tracker.get("replica1", "query-a", now=10) is None

from proxy.router.quantile_latency import QuantileLatencyTracker


def test_quantile_tracker_returns_p90_after_minimum_samples():
    tracker = QuantileLatencyTracker(
        quantile=0.90, window_size=10, min_samples=5
    )

    for i, value in enumerate([10, 20, 30, 40, 50], start=1):
        tracker.observe("replica1", "query-a", value, now=i)

    estimate = tracker.get("replica1", "query-a", now=6)

    assert estimate is not None
    assert estimate.latency_us == 50
    assert estimate.samples == 5
    assert estimate.source == "fingerprint_quantile"


def test_quantile_tracker_waits_for_minimum_samples():
    tracker = QuantileLatencyTracker(min_samples=3)

    tracker.observe("replica1", "query-a", 100, now=1)
    tracker.observe("replica1", "query-a", 200, now=2)

    assert tracker.get("replica1", "query-a", now=3) is None


def test_quantile_tracker_uses_bounded_rolling_window():
    tracker = QuantileLatencyTracker(
        quantile=0.90, window_size=4, min_samples=4
    )

    for i, value in enumerate([10, 20, 30, 40, 500], start=1):
        tracker.observe("replica1", "query-a", value, now=i)

    estimate = tracker.get("replica1", "query-a", now=6)

    assert estimate is not None
    assert estimate.samples == 4
    assert estimate.latency_us == 500


def test_quantile_tracker_expires_stale_samples():
    tracker = QuantileLatencyTracker(
        max_age_seconds=5, min_samples=2
    )

    tracker.observe("replica1", "query-a", 100, now=1)
    tracker.observe("replica1", "query-a", 200, now=2)

    assert tracker.get("replica1", "query-a", now=6) is not None
    assert tracker.get("replica1", "query-a", now=8) is None


def test_quantile_tracker_keeps_targets_and_fingerprints_separate():
    tracker = QuantileLatencyTracker(min_samples=2)

    tracker.observe("replica1", "query-a", 100, now=1)
    tracker.observe("replica1", "query-a", 200, now=2)
    tracker.observe("replica2", "query-a", 900, now=1)
    tracker.observe("replica2", "query-a", 1000, now=2)

    first = tracker.get("replica1", "query-a", now=3)
    second = tracker.get("replica2", "query-a", now=3)

    assert first is not None and first.latency_us == 200
    assert second is not None and second.latency_us == 1000
