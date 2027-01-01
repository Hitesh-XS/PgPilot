"""ModelScorer: picks the candidate with the lowest predicted p50 latency."""
from __future__ import annotations

import time

from ml.serve.model import LatencyModel
from proxy.router.scorers import LeastInFlightScorer
from proxy.router.types import QueryInfo, RoutingContext, Target


class ModelScorer:
    def __init__(
        self,
        model: LatencyModel,
        quantile: str = "p50",
    ):
        self.model = model
        self.quantile = quantile
        self._fallback = LeastInFlightScorer()
        self.last_prediction_sources: dict[str, str] = {}
        self.last_predictions_us: dict[str, float] = {}

    def score(
        self,
        q: QueryInfo,
        candidates: list[Target],
        ctx: RoutingContext,
    ) -> Target:
        self.last_prediction_sources = {}
        self.last_predictions_us = {}

        if not self.model.ready:
            return self._fallback.score(q, candidates, ctx)

        hour = time.localtime().tm_hour
        model_candidates = []

        for target in candidates:
            name = target.name
            counts = ctx.inflight_by_kind.get(name, {})
            latency_known = name in ctx.latency_us

            model_candidates.append((
                name,
                ctx.inflight.get(name, 0),
                ctx.replica_lag_ms.get(name, 0.0),
                counts.get("read", 0),
                counts.get("write", 0),
                counts.get("other", 0),
                ctx.latency_us.get(name, 0.0),
                ctx.latency_age_seconds.get(name, -1.0),
                int(latency_known),
            ))

        predictions = self.model.predict_many_with_source(
            q.fingerprint,
            model_candidates,
            hour,
            self.quantile,
        )

        best, best_key = None, None

        for target in candidates:
            pred, source = predictions[target.name]
            self.last_predictions_us[target.name] = pred
            self.last_prediction_sources[target.name] = source

            load = (
                ctx.inflight.get(target.name, 0)
                + ctx.pool_waiting.get(target.name, 0)
            )
            key = (pred, load, target.is_primary, target.name)

            if best_key is None or key < best_key:
                best, best_key = target, key

        if best is None:
            return self._fallback.score(q, candidates, ctx)

        return best
