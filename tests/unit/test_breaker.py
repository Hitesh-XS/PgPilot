import pytest

from proxy.lag.breaker import BreakerState, CircuitBreaker


class Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def breaker(clock):
    return CircuitBreaker(failure_threshold=3, reset_timeout=5.0, clock=clock)


def test_starts_closed(breaker):
    assert breaker.state is BreakerState.CLOSED and breaker.is_closed
    assert breaker.allow_probe()


def test_opens_after_threshold_failures(breaker):
    breaker.record_failure()
    breaker.record_failure()
    assert breaker.is_closed
    breaker.record_failure()
    assert breaker.state is BreakerState.OPEN and not breaker.is_closed


def test_success_resets_failure_count(breaker):
    breaker.record_failure()
    breaker.record_failure()
    breaker.record_success()
    breaker.record_failure()
    breaker.record_failure()
    assert breaker.is_closed


def test_open_blocks_probes_until_timeout(breaker, clock):
    for _ in range(3):
        breaker.record_failure()
    assert not breaker.allow_probe()
    clock.now += 4.9
    assert breaker.state is BreakerState.OPEN and not breaker.allow_probe()
    clock.now += 0.2
    assert breaker.state is BreakerState.HALF_OPEN


def test_half_open_allows_exactly_one_probe(breaker, clock):
    for _ in range(3):
        breaker.record_failure()
    clock.now += 5
    assert breaker.allow_probe() is True
    assert breaker.allow_probe() is False
    assert not breaker.is_closed          # clients still don't get traffic


def test_probe_success_closes(breaker, clock):
    for _ in range(3):
        breaker.record_failure()
    clock.now += 5
    breaker.allow_probe()
    breaker.record_success()
    assert breaker.is_closed and breaker.allow_probe()


def test_probe_failure_reopens_and_restarts_timer(breaker, clock):
    for _ in range(3):
        breaker.record_failure()
    clock.now += 5
    breaker.allow_probe()
    breaker.record_failure()
    assert breaker.state is BreakerState.OPEN
    clock.now += 4
    assert breaker.state is BreakerState.OPEN      # timer restarted
    clock.now += 1.1
    assert breaker.state is BreakerState.HALF_OPEN


def test_threshold_validation():
    with pytest.raises(ValueError):
        CircuitBreaker(failure_threshold=0)