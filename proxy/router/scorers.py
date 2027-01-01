"""Scorers pick among candidates that are already safe. Cold-start/failure fallback lives here."""
from __future__ import annotations

import random

from proxy.router.types import QueryInfo, RoutingContext, Scorer, Target


class LeastInFlightScorer:
    """Fewest running and pool-waiting queries wins; ties prefer replicas, then name."""

    def score(self, q: QueryInfo, candidates: list[Target], ctx: RoutingContext) -> Target:
        return min(candidates, key=lambda t: (ctx.inflight.get(t.name, 0) + ctx.pool_waiting.get(t.name, 0), t.is_primary, t.name))


class EpsilonScorer:
    """Exploration wrapper: with probability epsilon pick a random ELIGIBLE candidate."""

    MAX_EPSILON = 0.02

    def __init__(self, inner: Scorer, epsilon: float = 0.02, rng: random.Random | None = None):
        if not 0.0 <= epsilon <= self.MAX_EPSILON:
            raise ValueError(f"epsilon must be within [0, {self.MAX_EPSILON}]")
        self.inner = inner
        self.epsilon = epsilon
        self.rng = rng or random.Random()
        self.last_arm = "scored"

    def score(self, q: QueryInfo, candidates: list[Target], ctx: RoutingContext) -> Target:
        if len(candidates) > 1 and self.rng.random() < self.epsilon:
            self.last_arm = "explore"
            return self.rng.choice(candidates)

        self.last_arm = (
            "model" if hasattr(self.inner, "last_predictions_us") else "scored"
        )
        return self.inner.score(q, candidates, ctx)

class LatencyAwareScorer:
    """Choose the lowest EWMA-latency estimate adjusted for current load."""

    def __init__(self) -> None:
        self.fallback = LeastInFlightScorer()

    def score(self, q: QueryInfo, candidates: list[Target], ctx: RoutingContext) -> Target:
        known = [
            ctx.latency_us[t.name]
            for t in candidates
            if t.name in ctx.latency_us and ctx.latency_us[t.name] > 0
        ]

        if not known:
            return self.fallback.score(q, candidates, ctx)

        unknown_penalty = max(known)

        def key(target: Target) -> tuple[float, bool, str]:
            latency = ctx.latency_us.get(target.name, unknown_penalty)
            load = (
                ctx.inflight.get(target.name, 0)
                + ctx.pool_waiting.get(target.name, 0)
            )
            return (
                latency * (1 + load),
                target.is_primary,
                target.name,
            )

        return min(candidates, key=key)



class StickyReplicaScorer:
    """Apply replica affinity only among candidates already deemed eligible."""

    def __init__(
        self,
        inner: Scorer,
        *,
        strategy: str,
        max_inflight_delta: int = 1,
        latency_tolerance_pct: float = 5.0,
    ):
        import math

        if strategy not in {"static", "latency", "ml"}:
            raise ValueError("strategy must be static, latency, or ml")
        if (
            isinstance(max_inflight_delta, bool)
            or not isinstance(max_inflight_delta, int)
            or max_inflight_delta < 0
        ):
            raise ValueError("max_inflight_delta must be a non-negative integer")
        if not math.isfinite(latency_tolerance_pct) or latency_tolerance_pct < 0:
            raise ValueError("latency_tolerance_pct must be finite and non-negative")

        self.inner = inner
        self.strategy = strategy
        self.max_inflight_delta = max_inflight_delta
        self.latency_tolerance_pct = latency_tolerance_pct

    def __getattr__(self, name):
        # Forward ML prediction metadata and other scorer attributes.
        return getattr(self.inner, name)

    def _metric(
        self,
        target: Target,
        candidates: list[Target],
        ctx: RoutingContext,
    ):
        if self.strategy == "static":
            return (
                ctx.inflight.get(target.name, 0)
                + ctx.pool_waiting.get(target.name, 0)
            )

        if self.strategy == "latency":
            known = [
                ctx.latency_us[t.name]
                for t in candidates
                if t.name in ctx.latency_us and ctx.latency_us[t.name] > 0
            ]
            if not known:
                return None

            latency = ctx.latency_us.get(target.name, max(known))
            load = (
                ctx.inflight.get(target.name, 0)
                + ctx.pool_waiting.get(target.name, 0)
            )
            return latency * (1 + load)

        return getattr(self.inner, "last_predictions_us", {}).get(target.name)

    def _within_tolerance(self, value, best_value) -> bool:
        if value is None or best_value is None:
            return False

        if self.strategy == "static":
            return value <= best_value + self.max_inflight_delta

        return value <= best_value * (
            1.0 + self.latency_tolerance_pct / 100.0
        )

    def score(
        self,
        q: QueryInfo,
        candidates: list[Target],
        ctx: RoutingContext,
    ) -> Target:
        best = self.inner.score(q, candidates, ctx)

        if len(candidates) < 2 or best not in candidates:
            return best

        best_metric = self._metric(best, candidates, ctx)
        if best_metric is None:
            return best

        replicas = [target for target in candidates if not target.is_primary]
        measured_replicas = [
            (self._metric(target, candidates, ctx), target)
            for target in replicas
        ]
        measured_replicas = [
            (metric, target)
            for metric, target in measured_replicas
            if metric is not None
        ]

        chosen = best
        if measured_replicas:
            replica_metric, replica_best = min(
                measured_replicas,
                key=lambda item: (item[0], item[1].name),
            )
            # Prefer a replica when it is close to the best overall candidate.
            if self._within_tolerance(replica_metric, best_metric):
                chosen = replica_best

        # Retain the previous replica only if it is in this eligible candidate list.
        previous = next(
            (
                target for target in replicas
                if target.name == ctx.previous_replica
            ),
            None,
        )
        if previous is not None:
            previous_metric = self._metric(previous, candidates, ctx)
            if self._within_tolerance(previous_metric, best_metric):
                return previous

        return chosen


class CollectionScorer:
    """Uniform exploration wrapper for collecting routing observations."""

    def __init__(
        self,
        inner: Scorer,
        epsilon: float = 0.10,
        rng: random.Random | None = None,
    ):
        if not 0.0 <= epsilon <= 0.10:
            raise ValueError("collection epsilon must be within [0, 0.1]")
        self.inner = inner
        self.epsilon = epsilon
        self.rng = rng or random.Random()
        self.last_arm = "exploit"
        self.last_arm_conditional_probability = 1.0
        self.last_exploration_probability = epsilon
        self.last_candidate_count = 0
        self.score_calls = 0
        self.exploration_calls = 0
        self.exploration_targets: dict[str, int] = {}

    def score(
        self,
        q: QueryInfo,
        candidates: list[Target],
        ctx: RoutingContext,
    ) -> Target:
        self.score_calls += 1
        self.last_candidate_count = len(candidates)
        self.last_exploration_probability = (
            self.epsilon if len(candidates) > 1 else 0.0
        )

        if len(candidates) > 1 and self.rng.random() < self.epsilon:
            self.last_arm = "explore"
            self.last_arm_conditional_probability = 1.0 / len(candidates)
            picked = self.rng.choice(candidates)
            self.exploration_calls += 1
            self.exploration_targets[picked.name] = (
                self.exploration_targets.get(picked.name, 0) + 1
            )
            return picked

        self.last_arm = "exploit"
        self.last_arm_conditional_probability = 1.0
        return self.inner.score(q, candidates, ctx)
