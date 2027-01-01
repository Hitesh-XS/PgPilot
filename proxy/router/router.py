"""Router: decides what to do next for one read. Pure: returns a Plan, performs no I/O.

The caller (the proxy handler) executes the plan's step and asks again:

    FETCH_PRIMARY_LSN -> run `select pg_current_wal_lsn()` on the primary,
                         then session.apply_primary_lsn(lsn)
    REFRESH_REPLICA   -> ask that replica for its CURRENT replay LSN,
                         then session.apply_replica_refresh(name, lsn_or_None)
    USE               -> run the query on plan.target

Each effect fires at most once per read, so a read needs at most 3 calls to plan().
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Mapping, Sequence
import time

from proxy.router.rules import ConsistencyLevel, ReplicaState, eligible_replicas, usable_replicas
from proxy.profiling import StageProfiler
from proxy.router.scorers import LeastInFlightScorer
from proxy.router.types import QueryInfo, RoutingContext, Scorer, Target
from proxy.session.session import Session


class Step(str, Enum):
    USE = "use"
    FETCH_PRIMARY_LSN = "fetch_primary_lsn"
    REFRESH_REPLICA = "refresh_replica"


@dataclass(frozen=True, slots=True)
class Plan:
    step: Step
    target: Target | None = None      # set when step is USE
    replica: str | None = None        # set when step is REFRESH_REPLICA
    reason: str = ""
    candidates: tuple[str, ...] = ()  # names the scorer chose from (for logs/telemetry)
    shadow_target: str = ""           # what the shadow scorer would have picked (Phase 7); "" = none
    shadow_predictions_us: str = ""
    shadow_prediction_sources: str = ""
    live_predictions_us: str = ""
    live_prediction_sources: str = ""
    arm: str = "static"
    arm_conditional_probability: float | None = None
    exploration_probability: float | None = None

class Router:
    def __init__(self, primary: Target, scorer: Scorer, max_lag_ms: float = 500.0,
                 default_level: ConsistencyLevel = ConsistencyLevel.SESSION,
                 level_overrides: Mapping[str, ConsistencyLevel] | None = None,
                 shadow_scorer: Scorer | None = None,
                 profiler: StageProfiler | None = None):
        if not primary.is_primary:
            raise ValueError("primary target must have is_primary=True")
        self.primary = primary
        self.scorer = scorer
        self.max_lag_ms = max_lag_ms
        self.default_level = default_level
        self.level_overrides = dict(level_overrides or {})
        self._fallback_scorer = LeastInFlightScorer()
        self.shadow_scorer = shadow_scorer   # Phase 7: observes only, never affects routing
        self.profiler = profiler
        self.score_count = 0
        self.score_total_seconds = 0.0
        self.score_max_seconds = 0.0
        self.stage_timings = {}

    def _observe_stage(self, name: str, elapsed: float) -> None:
        count, total, maximum = self.stage_timings.get(name, (0, 0.0, 0.0))
        self.stage_timings[name] = (
            count + 1, total + elapsed, max(maximum, elapsed)
        )

    def stage_timings_snapshot(self) -> dict:
        return {
            name: {
                "count": count,
                "total_ms": round(total * 1000, 2),
                "avg_ms": round(total * 1000 / count, 3),
                "max_ms": round(maximum * 1000, 2),
            }
            for name, (count, total, maximum) in self.stage_timings.items()
        }

    def level_for(self, q: QueryInfo) -> ConsistencyLevel:
        return self.level_overrides.get(q.fingerprint, self.default_level)

    def plan(self, session: Session, q: QueryInfo, replicas: Sequence[ReplicaState],
             ctx: RoutingContext) -> Plan:
        primary = self.primary

        # 1. Anything tied to one backend session or transaction stays on the primary.
        if session.pinned:
            return Plan(Step.USE, primary, reason="session pinned")
        if session.in_txn:
            return Plan(Step.USE, primary, reason="in transaction")
        # 2. Writes, locking reads, unknown functions, DDL, unparsable SQL ...
        if not q.replica_eligible:
            return Plan(Step.USE, primary, reason=f"primary-only: {q.reason or q.kind.value}")

        level = self.level_for(q)
        if level is ConsistencyLevel.STRONG:
            return Plan(Step.USE, primary, reason="strong consistency")

        # 3. Make the session floor current BEFORE anything else (including a cache validity
        #    check the caller may do using this same session.min_lsn) relies on it -- this must
        #    happen regardless of whether any replica currently looks usable, or a dirty
        #    session's floor can go un-raised whenever replicas are momentarily all ineligible.
        if level is ConsistencyLevel.SESSION and session.dirty:
            return Plan(Step.FETCH_PRIMARY_LSN, reason="floor is stale")

        if self.profiler is None:
            if not usable_replicas(replicas, self.max_lag_ms):
                return Plan(Step.USE, primary, reason="no usable replica")
            eligible = eligible_replicas(
                replicas, session.min_lsn, self.max_lag_ms, level
            )
        else:
            eligibility_started = self.profiler.start()
            try:
                if not usable_replicas(replicas, self.max_lag_ms):
                    return Plan(Step.USE, primary, reason="no usable replica")
                eligible = eligible_replicas(
                    replicas, session.min_lsn, self.max_lag_ms, level
                )
            finally:
                self.profiler.observe_since(
                    "eligibility", eligibility_started, kind="exclusive"
                )
        candidates = [Target(r.name, False) for r in eligible] + [primary]
        score_started = time.perf_counter()
        chosen, how, arm = self._choose(q, candidates, ctx)
        arm_conditional_probability = None
        exploration_probability = None

        if arm != "fallback":
            arm_conditional_probability = getattr(
                self.scorer, "last_arm_conditional_probability", None
            )
            exploration_probability = getattr(
                self.scorer, "last_exploration_probability", None
            )
        score_elapsed = time.perf_counter() - score_started
        self.score_count += 1
        self.score_total_seconds += score_elapsed
        self.score_max_seconds = max(self.score_max_seconds, score_elapsed)
        self.last_score_seconds = time.perf_counter() - score_started
        names = tuple(t.name for t in candidates)
        prediction_started = time.perf_counter()
        live_predictions_us, live_prediction_sources = self._live_predictions()
        self._observe_stage(
            "prediction_serialization", time.perf_counter() - prediction_started
        )
        shadow_target, shadow_predictions_us, shadow_prediction_sources = (
            self._shadow_choice(q, candidates, ctx) if len(candidates) > 1 else ("", "", "")
        )

        # 4. Monotonic reads: leaving the replica that served our last read requires knowing
        #    how far it had gotten. Its current replay LSN bounds everything it showed us.
        if (level is ConsistencyLevel.SESSION and session.last_replica is not None
                and not chosen.is_primary and chosen.name != session.last_replica):
            return Plan(
                Step.REFRESH_REPLICA,
                replica=session.last_replica,
                reason="switching replica",
                candidates=names,
                arm=arm,
                arm_conditional_probability=arm_conditional_probability,
                exploration_probability=exploration_probability,
            )

        return Plan(
            Step.USE, chosen, reason=how, candidates=names,
            shadow_target=shadow_target,
            shadow_predictions_us=shadow_predictions_us,
            shadow_prediction_sources=shadow_prediction_sources,
            live_predictions_us=live_predictions_us,
            live_prediction_sources=live_prediction_sources,
            arm=arm,
            arm_conditional_probability=arm_conditional_probability,
            exploration_probability=exploration_probability,
        )

    # ---------------------------------------------------------------- internals

    def _live_predictions(self) -> tuple[str, str]:
        """Capture predictions from the scorer responsible for the live decision."""
        import json

        scorer = self.scorer
        arm = getattr(scorer, "last_arm", "")

        if arm == "explore":
            return "", ""

        if arm in ("static", "model") and hasattr(scorer, "static_scorer"):
            scorer = getattr(scorer, f"{arm}_scorer", scorer)
        elif arm == "model" and hasattr(scorer, "inner"):
            scorer = scorer.inner

        predictions = getattr(scorer, "last_predictions_us", {})
        sources = getattr(scorer, "last_prediction_sources", {})

        return (
            json.dumps(predictions, separators=(",", ":"), sort_keys=True),
            json.dumps(sources, separators=(",", ":"), sort_keys=True),
        )

    def _shadow_choice(self, q: QueryInfo, candidates: list[Target],
                       ctx: RoutingContext) -> tuple[str, str, str]:
        if self.shadow_scorer is None:
            return "", "", ""
        started = time.perf_counter()
        try:
            pick = self.shadow_scorer.score(q, list(candidates), ctx)
            target = pick.name if pick in candidates else ""
            predictions = getattr(self.shadow_scorer, "last_predictions_us", {})
            sources = getattr(self.shadow_scorer, "last_prediction_sources", {})
            import json
            return (
                target,
                json.dumps(predictions, separators=(",", ":"), sort_keys=True),
                json.dumps(sources, separators=(",", ":"), sort_keys=True),
            )
        except Exception:
            return "", "", ""
        finally:
            self._observe_stage("shadow_scoring", time.perf_counter() - started)

    def _choose(self, q: QueryInfo, candidates: list[Target], ctx: RoutingContext):
        """The scorer picks, but its answer is never trusted blindly (Rule 1)."""
        try:
            pick = self.scorer.score(q, list(candidates), ctx)
            if pick in candidates:
                return pick, "scored", getattr(self.scorer, "last_arm", "static")
            how = "fallback: scorer returned an ineligible target"
        except Exception:
            how = "fallback: scorer error"
        try:
            pick = self._fallback_scorer.score(q, list(candidates), ctx)
            if pick in candidates:
                return pick, how, "fallback"
        except Exception:
            pass
        return self.primary, how + ", primary", "fallback"
