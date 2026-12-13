"""ModelScorer: picks the candidate with the lowest predicted p50 latency.

Implements the same Scorer protocol as LeastInFlightScorer (Phase 4), so it is a drop-in:
Router already never trusts a scorer's answer blindly (Rule 1 -- see router.py's _choose),
and EpsilonScorer can wrap this one exactly as it wraps any other scorer.

In SHADOW mode (the only mode this phase wires in), a ModelScorer never actually picks for
real -- see Router.shadow_scorer in router.py. This class is scorer-shaped and already
tested standalone so that promoting it to the real scorer later (canary rollout) is a small,
low-risk change.
"""
from __future__ import annotations

import time

from ml.serve.model import LatencyModel
from proxy.router.scorers import LeastInFlightScorer
from proxy.router.types import QueryInfo, RoutingContext, Target
from proxy.control_client import ControlPlaneClient
from proxy.router.canary import CanaryScorer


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
            pred = self.model.predict_us(q.fingerprint, t.name, hour,
                                         ctx.inflight.get(t.name, 0), 0, self.quantile)
            if pred < best_us:
                best, best_us = t, pred
        return best if best is not None else self._fallback.score(q, candidates, ctx)