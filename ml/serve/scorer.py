
"""ModelScorer: picks the candidate with the lowest predicted p50 latency."""
from __future__ import annotations

import time

from ml.serve.model import LatencyModel
from proxy.router.scorers import LeastInFlightScorer
from proxy.router.types import QueryInfo, RoutingContext, Target


class ModelScorer:
    def __init__(self, model: LatencyModel, quantile: str = "p50"):
        self.model = model
        self.quantile = quantile
        self._fallback = LeastInFlightScorer()

    def score(self, q: QueryInfo, candidates: list[Target], ctx: RoutingContext) -> Target:
        if not self.model.ready:
            return self._fallback.score(q, candidates, ctx)

        hour = time.localtime().tm_hour
        best, best_us = None, float("inf")

        for t in candidates:
            counts = ctx.inflight_by_kind.get(t.name, {})

            pred = self.model.predict_us(
                q.fingerprint,
                t.name,
                hour,
                ctx.inflight.get(t.name, 0),
                0,
                self.quantile,
                counts.get("read", 0),
                counts.get("write", 0),
                counts.get("other", 0),
            )

            if pred < best_us:
                best, best_us = t, pred

        return best if best is not None else self._fallback.score(q, candidates, ctx)
