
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
        self.last_prediction_sources: dict[str, str] = {}
        self.last_predictions_us: dict[str, float] = {}

    def score(self, q: QueryInfo, candidates: list[Target], ctx: RoutingContext) -> Target:
        self.last_prediction_sources = {}
        self.last_predictions_us = {}

        if not self.model.ready:
            return self._fallback.score(q, candidates, ctx)

        hour = time.localtime().tm_hour
        model_candidates = []

        for t in candidates:
            counts = ctx.inflight_by_kind.get(t.name, {})
            model_candidates.append((
                t.name,
                ctx.inflight.get(t.name, 0),
                ctx.replica_lag_ms.get(t.name, 0.0),
                counts.get("read", 0),
                counts.get("write", 0),
                counts.get("other", 0),
            ))

        predictions = self.model.predict_many_with_source(
            q.fingerprint,
            model_candidates,
            hour,
            self.quantile,
        )

        best, best_key = None, None

        for t in candidates:
            pred, source = predictions[t.name]
            self.last_predictions_us[t.name] = pred
            self.last_prediction_sources[t.name] = source

            load = ctx.inflight.get(t.name, 0) + ctx.pool_waiting.get(t.name, 0)
            key = (pred, load, t.is_primary, t.name)

            if best_key is None or key < best_key:
                best, best_key = t, key

        return best if best is not None else self._fallback.score(q, candidates, ctx)
