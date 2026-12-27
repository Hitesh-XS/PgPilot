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



class CollectionScorer:
    """10% uniform exploration for collecting unbiased routing observations."""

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

    def score(
        self,
        q: QueryInfo,
        candidates: list[Target],
        ctx: RoutingContext,
    ) -> Target:
        if len(candidates) > 1 and self.rng.random() < self.epsilon:
            self.last_arm = "explore"
            return self.rng.choice(candidates)

        self.last_arm = "exploit"
        return self.inner.score(q, candidates, ctx)
