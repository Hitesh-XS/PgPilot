"""CanaryScorer: the "canary" stage of shadow -> canary -> full (README rollout stages).

Routes a fixed PERCENTAGE of eligible cycles through the model scorer for real, and the rest
through the static scorer, exactly like the control plane's Rollout.canary_percent. Unlike
Phase 7's shadow mode, a canary's pick is the REAL routing decision -- Router's own Rule-1
safety net (an ineligible pick is discarded) still applies on top, same as any scorer.

Assignment is per-SESSION (via a stable id each RoutedSession already has, see routed.py),
not per-query: flip-flopping between static and model routing within one session would be a
confusing, hard-to-reproduce experience and makes before/after comparisons noisier than they
need to be. A session's arm is decided once, the first time it's asked, and stays fixed.
"""
from __future__ import annotations

import hashlib
import random

from proxy.router.types import RoutingContext, Scorer, Target

MAX_CANARY_PERCENT = 100.0


class CanaryScorer:
    def __init__(self, static_scorer: Scorer, model_scorer: Scorer, percent: float = 0.0,
                 rng: random.Random | None = None):
        self.set_percent(percent)
        self.static_scorer = static_scorer
        self.model_scorer = model_scorer
        self._rng = rng or random.Random()
        self._session_arms: dict[int, str] = {}
        self.last_arm = "static"

    def set_percent(self, percent: float) -> None:
        if not 0.0 <= percent <= MAX_CANARY_PERCENT:
            raise ValueError(f"percent must be within [0, {MAX_CANARY_PERCENT}]")
        self.percent = percent

    def arm_for_session(self, session_id: int) -> str:
        """Deterministic once assigned: hash the session id into [0, 100) and compare to the
        percentage, so a session's arm never changes mid-flight even if percent is tuned while
        it is connected, and no RNG state has to be carried alongside the session."""
        arm = self._session_arms.get(session_id)
        if arm is not None:
            return arm
        bucket = int(hashlib.sha1(str(session_id).encode()).hexdigest(), 16) % 10_000 / 100.0
        arm = "model" if bucket < self.percent else "static"
        self._session_arms[session_id] = arm
        return arm

    def forget_session(self, session_id: int) -> None:
        self._session_arms.pop(session_id, None)

    def score(self, q, candidates: list[Target], ctx: RoutingContext) -> Target:
        arm = (self.arm_for_session(ctx.session_id) if ctx.session_id
               else ("model" if self._rng.random() * 100 < self.percent else "static"))
        self.last_arm = arm
        scorer = self.model_scorer if arm == "model" else self.static_scorer
        return scorer.score(q, candidates, ctx)