import pytest
from hypothesis import given, strategies as st

from proxy.telemetry.ring import RingBuffer


def test_push_and_drain_keep_order():
    r = RingBuffer(10)
    for i in range(5):
        r.push(i)
    assert r.drain(3) == [0, 1, 2]
    assert r.drain(10) == [3, 4]
    assert r.drain(10) == [] and len(r) == 0


def test_full_buffer_drops_the_oldest_and_counts():
    r = RingBuffer(3)
    for i in range(7):
        r.push(i)
    assert r.drain(10) == [4, 5, 6] and r.dropped == 4


def test_push_never_raises_or_blocks_when_full():
    r = RingBuffer(1)
    for i in range(10_000):
        r.push(i)
    assert len(r) == 1 and r.dropped == 9_999


def test_requeue_front_restores_order_before_newer_items():
    r = RingBuffer(10)
    for i in range(6):
        r.push(i)
    batch = r.drain(3)                 # [0, 1, 2] taken, sink fails
    r.push(6)
    r.requeue_front(batch)
    assert r.drain(10) == [0, 1, 2, 3, 4, 5, 6] and r.dropped == 0


def test_requeue_front_drops_the_oldest_when_there_is_no_room():
    r = RingBuffer(4)
    for i in range(4):
        r.push(i)
    batch = r.drain(2)                 # [0, 1]
    r.push(4)
    r.push(5)                          # buffer: [2, 3, 4, 5], full
    assert r.requeue_front(batch) == 2
    assert r.drain(10) == [2, 3, 4, 5] and r.dropped == 2


def test_requeue_partially_fits_and_keeps_the_newest_part_of_the_batch():
    r = RingBuffer(4)
    for i in range(4):
        r.push(i)
    batch = r.drain(3)                 # [0, 1, 2] taken; buffer is [3]
    r.push(4)                          # buffer [3, 4]: room for only two more
    assert r.requeue_front(batch) == 1             # the OLDEST item (0) is the one dropped
    assert r.drain(10) == [1, 2, 3, 4] and r.dropped == 1


def test_capacity_must_be_positive():
    with pytest.raises(ValueError):
        RingBuffer(0)


OPS = st.one_of(
    st.tuples(st.just("push"), st.integers()),
    st.tuples(st.just("drain"), st.integers(0, 6)),
    st.tuples(st.just("requeue"), st.just(0)),
)


@given(st.integers(1, 8), st.lists(OPS, max_size=80))
def test_matches_a_simple_list_model(capacity, ops):
    ring = RingBuffer(capacity)
    model: list[int] = []
    dropped = 0
    last_batch: list[int] = []
    for op, arg in ops:
        if op == "push":
            if len(model) >= capacity:
                model.pop(0)
                dropped += 1
            model.append(arg)
            ring.push(arg)
        elif op == "drain":
            last_batch = model[:arg]
            model = model[arg:]
            assert ring.drain(arg) == last_batch
        else:
            for item in reversed(last_batch):
                if len(model) >= capacity:
                    dropped += 1
                else:
                    model.insert(0, item)
            ring.requeue_front(last_batch)
            last_batch = []
        assert list(ring._d) == model
        assert ring.dropped == dropped
        assert len(ring) <= capacity