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


def test_unseen_fingerprint_falls_back_to_target_latency():
    tracker = LatencyTracker(alpha=0.5)

    tracker.observe("replica1", "query-a", 1000, now=10)
    tracker.observe("replica1", "query-b", 3000, now=11)

    estimate = tracker.get("replica1", "query-c", now=12)

    assert estimate is not None
    assert estimate.latency_us == 2000
    assert estimate.samples == 2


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
