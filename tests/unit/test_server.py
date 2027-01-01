from proxy.config import ReplicaConfig, Settings
from proxy.router.scorers import (
    EpsilonScorer,
    LeastInFlightScorer,
    StickyReplicaScorer,
)
from ml.serve.scorer import ModelScorer
from proxy.server import ProxyServer


REPLICAS = (
    ReplicaConfig("replica1", "127.0.0.1", 5434),
    ReplicaConfig("replica2", "127.0.0.1", 5435),
)


async def test_stop_cancels_event_loop_monitor():
    server = ProxyServer(Settings(listen_host="127.0.0.1", listen_port=0))

    await server.start()
    monitor = server._loop_monitor_task

    assert monitor is not None
    assert not monitor.done()

    await server.stop()

    assert monitor.done(), "event-loop monitor survived server.stop()"
    assert monitor.cancelled()



def test_sticky_routing_is_off_by_default():
    server = ProxyServer(Settings(replicas=REPLICAS))

    assert isinstance(server.runtime.router.scorer, LeastInFlightScorer)
    assert not isinstance(server.runtime.router.scorer, StickyReplicaScorer)


def test_static_mode_wraps_scorer_only_when_sticky_enabled():
    server = ProxyServer(
        Settings(
            replicas=REPLICAS,
            routing_mode="static",
            sticky_routing_enabled=True,
            sticky_max_inflight_delta=3,
            sticky_latency_tolerance_pct=7.5,
        )
    )

    scorer = server.runtime.router.scorer
    assert isinstance(scorer, StickyReplicaScorer)
    assert scorer.strategy == "static"
    assert scorer.max_inflight_delta == 3
    assert scorer.latency_tolerance_pct == 7.5
    assert isinstance(scorer.inner, LeastInFlightScorer)


def test_latency_mode_keeps_epsilon_outside_sticky_wrapper():
    server = ProxyServer(
        Settings(
            replicas=REPLICAS,
            routing_mode="latency",
            sticky_routing_enabled=True,
        )
    )

    scorer = server.runtime.router.scorer
    assert isinstance(scorer, EpsilonScorer)
    assert scorer.epsilon == 0.02
    assert isinstance(scorer.inner, StickyReplicaScorer)
    assert scorer.inner.strategy == "latency"


def test_ml_mode_wraps_live_scorer_but_not_shadow_scorer():
    server = ProxyServer(
        Settings(
            replicas=REPLICAS,
            routing_mode="ml",
            model_path="unused-test-model.json",
            model_shadow_quantile="p95",
            sticky_routing_enabled=True,
        )
    )

    live = server.runtime.router.scorer
    shadow = server.runtime.router.shadow_scorer

    assert isinstance(live, EpsilonScorer)
    assert live.epsilon == 0.02
    assert isinstance(live.inner, StickyReplicaScorer)
    assert live.inner.strategy == "ml"
    assert isinstance(live.inner.inner, ModelScorer)

    assert isinstance(shadow, ModelScorer)
    assert not isinstance(shadow, StickyReplicaScorer)
