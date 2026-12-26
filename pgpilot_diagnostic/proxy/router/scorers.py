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

    MAX_EPSILON = 0.02   # README: exploration budget <= 2%

    def __init__(self, inner: Scorer, epsilon: float = 0.02, rng: random.Random | None = None):
        if not 0.0 <= epsilon <= self.MAX_EPSILON:
            raise ValueError(f"epsilon must be within [0, {self.MAX_EPSILON}]")
        self.inner = inner
        self.epsilon = epsilon
        self.rng = rng or random.Random()

    def score(self, q: QueryInfo, candidates: list[Target], ctx: RoutingContext) -> Target:
        if len(candidates) > 1 and self.rng.random() < self.epsilon:
            return self.rng.choice(candidates)
        return self.inner.score(q, candidates, ctx)