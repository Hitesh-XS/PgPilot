"""Routed session: a backend is leased per protocol cycle and chosen by the router.

A "cycle" is one simple Query, or the extended-protocol messages up to and including Sync.
The client's statements are tracked so they can be re-prepared on whichever backend serves a
later cycle ("lazy re-prepare"); backend-side statement names are content-addressed so that
different clients can never collide on a shared backend.

Flush ('H') and FunctionCall ('F') cannot be buffered until Sync (the client waits for output
before it sends Sync, as psycopg3's pipeline mode / executemany does). The first time one is seen,
the session is pinned to the primary: its prepared statements are re-created there under the
client's own names and the rest of the session is relayed message-for-message.

Result cache (Phase 6): a cache-eligible read checks the cache AFTER _route() runs, never
before -- _route() is what brings a dirty session's floor current (Rule 2), and that floor is
exactly what the cache's validity check relies on. A cache fill is tagged with the LSN known
BEFORE the query executed (captured in _route()), never one fetched afterward: the query's
result reflects an MVCC snapshot taken when execution started, so any LSN read afterward could
already include a concurrent write the payload does not reflect, which would overstate
freshness. This makes tagging safe but means a cache entry is sometimes a little behind what
the CDC consumer already knows -- the cache may need a read or two to notice it's actually
still valid.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import deque, Counter
from dataclasses import dataclass

from proxy.cache.result_cache import cache_key, digest_params
from proxy.classify.classifier import combine, decode_sql
from proxy.metrics import reason_category
from proxy.pool.backend import BackendConn, BackendError
from proxy.pool.pool import Pool, PoolTimeout
from proxy.protocol import messages as m
from proxy.protocol.codec import read_message, send
from proxy.protocol.extended import (
    ParseSpec, backend_statement_name, bind_names, build_parse, parse_parse,
    rewrite_bind_statement, rewrite_target, target_of,
)
from proxy.protocol.messages import BE, FE, Message, ProtocolError
from proxy.protocol.scram import ScramError
from proxy.router.router import Step
from proxy.router.rules import ConsistencyLevel
from proxy.router.types import QueryInfo, QueryKind, RoutingContext, Target
from proxy.session.session import Session
from proxy.telemetry.telemetry import pin_reason
from proxy.router.diagnostics import replica_eligibility_reason

log = logging.getLogger("pgpilot.routed")

_BACKEND_ERRORS = (OSError, asyncio.IncompleteReadError, ProtocolError, TimeoutError,
                   PoolTimeout, BackendError, ScramError)
_MAX_RETRIES = 2


class _Fail(Exception):
    """The session cannot continue; tell the client (if nothing was sent yet) and close."""

    def __init__(self, code: str, text: str):
        self.code, self.text = code, text
        super().__init__(text)


def _to_fail(e: BaseException) -> _Fail:
    if isinstance(e, PoolTimeout):
        return _Fail("53300", str(e))
    if isinstance(e, BackendError):
        return _Fail(e.fields.get("C", "08006"), e.fields.get("M", "backend error"))
    return _Fail("08006", f"connection to backend lost: {e!r}")


class _Passthrough(Exception):
    """A message arrived that needs the session to switch to pinned relay mode."""

    def __init__(self, msgs: list[Message]):
        self.msgs = msgs                    # everything read so far, including the trigger
        super().__init__("passthrough")


@dataclass
class _Cycle:
    extended: bool
    msgs: list[Message]


@dataclass
class _Step:
    msg: Message
    kind: bytes                 # b"P" Parse, b"B" Bind, b"D" Describe, b"C" Close, other: pass
    spec: ParseSpec | None = None
    pname: bytes | None = None  # content-addressed backend name; None = unnamed / not a statement


class RoutedSession:
    def __init__(self, handler, database: str, params: dict[str, str]):
        self.h = handler
        self.rt = handler.runtime
        self.database = database
        self.params = params
        self.session = Session()
        self.telemetry_session_id = next(self.rt.telemetry_session_ids)
        self._arm = "static"
        self.prepared: dict[bytes, ParseSpec] = {}   # client statement name -> what it means
        self.leased: BackendConn | None = None
        self.leased_target: Target | None = None
        self.leased_pool: Pool | None = None
        self.bytes_sent = False                      # anything of this cycle reached the client?
        self._capture: list[bytes] | None = None      # set while a cache-candidate cycle runs
        self._cache_lsn_floor = 0                      # set by _route(): a safe tag for a cache PUT
        # per-cycle measurements (reset in _run_cycle)
        self._rows = 0
        self._bytes = 0
        self._error = False
        self._reason = ""
        self._lag: dict[str, float] = {}
        self._inflight_seen = 0
        self._t_exec = 0.0
        self._exec_s = 0.0
        self._shadow_target = ""
        self._candidate_state = ""
        self._eligibility_state = ""
        self._shadow_target = ""
        self._candidate_state = ""
        # Diagnostic timing defaults also cover passthrough leases.
        self._primary_lsn_fetch_us = 0
        self._replica_lsn_refresh_us = 0
        self._pool_acquire_us = 0
        self._connection_switch_us = 0
        self._connection_switched = False


    # ------------------------------------------------------------------ life
    async def serve(self) -> None:
        rt = self.rt
        conn = await self.h._acquire(rt.primary_pool, self.database, self.params)
        if conn is None:
            return
        key = rt.registry.register(self.h)
        try:
            await send(self.h.writer, m.auth_ok(), *conn.param_status,
                       m.backend_key_data(*key), m.ready_for_query(b"I"))
        except BaseException:
            rt.registry.unregister(key)
            await rt.primary_pool.release(conn, reusable=False)
            raise
        # Greeting done. The connection carries no session state: back to the pool, no reset.
        await rt.primary_pool.release(conn, reusable=True, reset=False)
        try:
            await self._loop()
        except _Fail as f:
            if not self.bytes_sent:
                await self.h._fatal(f.text, f.code)
        finally:
            rt.registry.unregister(key)
            await self._end()

    async def _loop(self) -> None:
        while True:
            try:
                cycle = await self._read_cycle()
            except _Passthrough as p:
                await self._run_passthrough(p.msgs)
                return
            if cycle is None:
                self.h.clean_terminate = True
                return
            await self._run_cycle(cycle)

    async def _end(self) -> None:
        if self.leased is not None:
            clean = (self.h.clean_terminate and self.h.pending_cycles == 0
                     and self.leased.status == b"I")
            await self._release(reset=True, reusable=clean)

    # --------------------------------------------------------- reading cycles
    async def _read_cycle(self) -> _Cycle | None:
        msgs: list[Message] = []
        while True:
            msg = await read_message(self.h.reader)
            t = msg.type
            if t == FE.TERMINATE:
                return None
            if t == FE.QUERY:
                if msgs:
                    raise ProtocolError("Query received inside an extended-protocol cycle")
                return _Cycle(False, [msg])
            if t == FE.SYNC:
                msgs.append(msg)
                return _Cycle(True, msgs)
            if t in (FE.PARSE, FE.BIND, FE.DESCRIBE, FE.EXECUTE, FE.CLOSE):
                msgs.append(msg)
                continue
            if t in (FE.FLUSH, b"F"):
                raise _Passthrough(msgs + [msg])
            raise ProtocolError(f"unexpected client message {t!r}")

    # ------------------------------------------------------------ pinned relay
    async def _run_passthrough(self, msgs: list[Message]) -> None:
        log.info("Flush/FunctionCall seen: pinning session to the primary (relay mode)")
        self.rt.telemetry.metrics.relay_switch()
        self.session.pinned = True
        try:
            backend = await self._lease(self.rt.primary)
            await self._restore_statements(backend)
            for msg in msgs:
                backend.writer.write(msg.raw)
            await backend.writer.drain()
        except _BACKEND_ERRORS as e:
            await self._discard()
            raise _to_fail(e) from e
        self.h.pending_cycles = sum(1 for x in msgs if x.type in (FE.QUERY, FE.SYNC))
        await self.h._pump(backend)

    async def _restore_statements(self, backend: BackendConn) -> None:
        """Re-create the client's prepared statements under the CLIENT's names, one
        Parse+Sync per statement so one failure cannot abort the others."""
        for spec in self.prepared.values():
            backend.writer.write(build_parse(spec.name, spec.sql, spec.param_oids).raw)
            backend.writer.write(Message(FE.SYNC, b"").raw)
        await backend.writer.drain()
        for _ in self.prepared:
            while True:
                msg = await read_message(backend.reader)
                if msg.type == BE.READY_FOR_QUERY:
                    backend.status = msg.payload
                    break

    # --------------------------------------------------------- running a cycle
    async def _run_cycle(self, cycle: _Cycle) -> None:
        rt, session = self.rt, self.session
        t0 = time.perf_counter()
        self._arm = "static"
        self._shadow_target = ""
        self._candidate_state = ""
        self._eligibility_state = ""
        self._shadow_predictions_us = ""
        self._shadow_prediction_sources = ""
        self._live_predictions_us = ""
        self._live_prediction_sources = ""
        self._quantile_predictions_us = ""
        self._arm_conditional_probability = None
        self._exploration_probability = None
        classify_started = time.perf_counter()
        if cycle.extended:
            steps = self._analyze(cycle.msgs)
            specs = {(s.spec.sql, s.spec.param_oids): s.spec for s in steps if s.spec and s.kind != b"C"}
            infos = [rt.classifier.classify(sp.sql.decode("utf-8", "replace")) for sp in specs.values()]
        else:
            steps = []
            infos = [rt.classifier.classify(decode_sql(cycle.msgs[0].payload))]
        info = combine(infos)
        rt.timings.observe("classify", time.perf_counter() - classify_started)

        cache_eligible = (
            rt.result_cache is not None and info.kind is QueryKind.READ
            and info.cache_safe and not session.in_txn and not session.pinned
        )
        cache_entry_key = None
        if cache_eligible:
            if cycle.extended:
                # Only a single Bind+Execute per cycle (no pipelining): a cache hit must be
                # replayed into a client expecting EXACTLY this message shape, so the shape
                # itself (which messages, in which order) is part of the key. Most real
                # clients (psycopg3, asyncpg, ...) always send the same shape for the same
                # kind of call, so this still hits well in practice.
                binds = [st for st in steps if st.kind == b"B"]
                n_execs = sum(1 for st in steps if st.msg.type == FE.EXECUTE)
                if len(binds) == 1 and n_execs == 1:
                    shape = ",".join(
                        (st.kind if st.kind != b"-" else st.msg.type).decode() for st in steps)
                    cache_entry_key = cache_key(f"{info.fingerprint}|{shape}",
                                                digest_params(binds[0].msg.payload))
            else:
                cache_entry_key = cache_key(f"{info.fingerprint}|Q",
                                            digest_params(cycle.msgs[0].payload))

        avoid: set[str] = set()
        attempts = 0
        self.bytes_sent = False
        self._rows = self._bytes = 0
        self._error = False
        self._primary_lsn_fetches = 0
        self._replica_lsn_refreshes = 0
        self._replica_refresh_targets = []
        self._primary_lsn_fetch_us = 0
        self._replica_lsn_refresh_us = 0
        self._pool_acquire_us = 0
        self._connection_switch_us = 0
        self._connection_switched = False
        while True:
            # _route() runs even for a cache-candidate read, because it (not the cache path)
            # is what brings session.min_lsn current for a dirty session (Rule 2): a write
            # followed by a read must raise the floor BEFORE anything, cached or not, is
            # allowed to answer it, or a just-written value could be served stale.
            route_started = time.perf_counter()
            target = await self._route(info, avoid)
            rt.timings.observe("route", time.perf_counter() - route_started)
            if cache_entry_key is not None:
                cache_started = time.perf_counter()
                entry = await rt.result_cache.get(cache_entry_key, session.min_lsn)
                rt.timings.observe("cache_lookup", time.perf_counter() - cache_started)
                if entry is not None:
                    self.h.writer.write(entry.payload)
                    await self.h.writer.drain()
                    session.apply_cache_hit(entry.lsn)
                    rt.served["cache"] += 1
                    rt.telemetry.metrics.observe_query(
                        "cache", info.kind.value, False, 0.0, 0.0,
                        entry.payload.count(BE.DATA_ROW), len(entry.payload))
                    rt.telemetry.metrics.routing_decision("cache_hit")
                    return
            try:
                lease_started = time.perf_counter()
                backend = await self._lease(target)
                rt.timings.observe("pool_lease", time.perf_counter() - lease_started)
                self._capture = [] if cache_entry_key else None
                status = await self._execute(cycle, steps, backend, target, info.kind)
                break
            except _BACKEND_ERRORS as e:
                await self._discard()
                if not target.is_primary and not self.bytes_sent and attempts < _MAX_RETRIES:
                    attempts += 1
                    avoid.add(target.name)
                    rt.tracker.report_failure(target.name)
                    rt.telemetry.metrics.retry(target.name)
                    log.info("replica %s failed (%r); retrying elsewhere", target.name, e)
                    continue
                raise _to_fail(e) from e

        was_pinned = session.pinned
        for i in infos:
            session.note_statement(i)
        if session.pinned and not was_pinned:
            rt.telemetry.metrics.session_pin(pin_reason(infos))
        session.on_ready_for_query(status)
        session.observe_read(target)
        rt.served[target.name] += 1
        if not self._error and self._exec_s > 0 and info.fingerprint:
            rt.latency.observe(target.name, info.fingerprint, self._exec_s * 1_000_000)
            rt.shadow_latency.observe(target.name, info.fingerprint, self._exec_s * 1_000_000)
        category = reason_category(self._reason)
        rt.telemetry.metrics.routing_decision(category)
        rt.telemetry.record_cycle(
            info, target.name, self._exec_s, max(self._t_exec - t0, 0.0), self._rows,
            self._bytes, self._lag.get(target.name, 0.0), self._inflight_seen, self._error,
            category,
            shadow_predictions_us=self._shadow_predictions_us,
            shadow_prediction_sources=self._shadow_prediction_sources,
            live_predictions_us=self._live_predictions_us,
            live_prediction_sources=self._live_prediction_sources,
            quantile_predictions_us=self._quantile_predictions_us,
            executed=(not cycle.extended
                      or any(x.type == FE.EXECUTE for x in cycle.msgs)),
            inflight_read=self._inflight_read_seen,
            inflight_write=self._inflight_write_seen,
            inflight_other=self._inflight_other_seen,
            shadow_target=self._shadow_target,
            candidate_state=self._candidate_state,
            eligibility_state=self._eligibility_state,
            primary_lsn_fetches=self._primary_lsn_fetches,
            replica_lsn_refreshes=self._replica_lsn_refreshes,
            telemetry_session_id=self.telemetry_session_id,
            replica_refresh_targets=",".join(self._replica_refresh_targets),
            primary_lsn_fetch_us=self._primary_lsn_fetch_us,
            replica_lsn_refresh_us=self._replica_lsn_refresh_us,
            pool_acquire_us=self._pool_acquire_us,
            connection_switch_us=self._connection_switch_us,
            connection_switched=self._connection_switched,
            arm=self._arm,
            arm_conditional_probability=self._arm_conditional_probability,
            exploration_probability=self._exploration_probability,
            send_us=int(self._stage_send_s * 1e6),
            backend_read_us=int(self._stage_backend_read_s * 1e6),
            client_drain_us=int(self._stage_client_drain_s * 1e6),
            relay_us=int(self._stage_relay_s * 1e6),
        )
        if cache_entry_key and not self._error and self._capture is not None:
            payload = b"".join(self._capture)
            if payload and len(payload) <= 256 * 1024:
                # Tag with the LSN known BEFORE the query ran (captured in _route(), before
                # _lease/_execute), never one fetched after: the query's result reflects an
                # MVCC snapshot taken when the backend started executing it, so any LSN
                # observed afterward could already include a concurrent write that is NOT
                # reflected in this payload -- tagging with it would overstate freshness and
                # let a later reader see this stale result as valid. A before-the-fact bound is
                # always safe, if occasionally more conservative than necessary.
                await rt.result_cache.put(cache_entry_key, payload, self._cache_lsn_floor,
                                          info.tables)
        self._capture = None
        if status == b"I" and not session.pinned:
            await self._release(reset=False)      # idle and stateless: back to the pool

    # ---------------------------------------------------------------- routing


    async def _route(self, info: QueryInfo, avoid: set[str]) -> Target:
        rt = self.rt
        for _ in range(4):
            state_started = time.perf_counter()
            all_states = rt.tracker.replica_states()
            states = [s for s in all_states if s.name not in avoid]
            self._lag = {s.name: s.lag_ms for s in states}
            estimates = {
                name: estimate
                for name in rt.pools
                if (estimate := rt.latency.get(name, info.fingerprint)) is not None
            }
            ctx = RoutingContext(
                inflight=rt.inflight,
                pool_waiting={name: pool.waiting for name, pool in rt.pools.items()},
                inflight_by_kind=rt.inflight_by_kind,
                session_id=id(self.session),
                previous_replica=self.session.last_replica,
                replica_lag_ms=self._lag,
                latency_us={
                    name: estimate.latency_us
                    for name, estimate in estimates.items()
                },
                latency_age_seconds={
                    name: estimate.age_seconds
                    for name, estimate in estimates.items()
                },
                latency_source={
                    name: estimate.source
                    for name, estimate in estimates.items()
                },
                latency_samples={
                    name: estimate.samples
                    for name, estimate in estimates.items()
                },
            )
            rt.timings.observe("route_context", time.perf_counter() - state_started)

            plan_started = time.perf_counter()
            plan = rt.router.plan(self.session, info, states, ctx)
            rt.timings.observe("router_plan", time.perf_counter() - plan_started)

            if plan.step is Step.USE:
                self._reason = plan.reason
                self._arm = plan.arm
                self._arm_conditional_probability = plan.arm_conditional_probability
                self._exploration_probability = plan.exploration_probability
                self._shadow_target = plan.shadow_target
                self._shadow_predictions_us = plan.shadow_predictions_us
                self._shadow_prediction_sources = plan.shadow_prediction_sources
                self._live_predictions_us = plan.live_predictions_us
                self._live_prediction_sources = plan.live_prediction_sources
                # Optional diagnostic snapshot; avoid repeating eligibility work
                # on the normal profiling-off request path.
                if rt.profiler is not None:
                    eligibility_started = rt.profiler.start()
                    try:
                        level = rt.router.level_for(info)
                        eligibility_rows = []

                        for replica in all_states:
                            status = replica_eligibility_reason(
                                replica,
                                pinned=self.session.pinned,
                                in_txn=self.session.in_txn,
                                replica_eligible=info.replica_eligible,
                                level=level,
                                avoid=avoid,
                                max_lag_ms=rt.router.max_lag_ms,
                                min_lsn=self.session.min_lsn,
                            )

                            eligibility_rows.append({
                                "name": replica.name,
                                "healthy": replica.healthy,
                                "lag_ms": replica.lag_ms,
                                "replay_lsn": replica.replay_lsn,
                                "eligible": status == "eligible",
                                "reason": status,
                            })

                        self._eligibility_state = json.dumps({
                            "consistency_level": level.value,
                            "min_lsn": self.session.min_lsn,
                            "max_lag_ms": rt.router.max_lag_ms,
                            "replicas": eligibility_rows,
                        }, separators=(",", ":"), sort_keys=True)

                    finally:
                        rt.profiler.observe_since(
                            "eligibility_diagnostics",
                            eligibility_started,
                            kind="exclusive",
                            parent="route",
                        )

                candidate_started = time.perf_counter()
                candidate_rows = []
                for name in plan.candidates:
                    kind_counts = ctx.inflight_by_kind.get(name, {})
                    candidate_rows.append({
                        "name": name,
                        "is_primary": name == rt.primary.name,
                        "inflight": ctx.inflight.get(name, 0),
                        "inflight_read": kind_counts.get("read", 0),
                        "inflight_write": kind_counts.get("write", 0),
                        "inflight_other": kind_counts.get("other", 0),
                        "pool_waiting": ctx.pool_waiting.get(name, 0),
                        "replica_lag_ms": ctx.replica_lag_ms.get(name, 0.0),
                        "latency_estimate_us": ctx.latency_us.get(name),
                        "latency_age_seconds": ctx.latency_age_seconds.get(name),
                        "latency_estimate_known": int(name in ctx.latency_us),
                        "latency_estimate_source": ctx.latency_source.get(name, "unknown"),
                        "latency_estimate_samples": ctx.latency_samples.get(name, 0),
                    })
                candidate_profile_started = (
                    rt.profiler.start() if rt.profiler is not None else None
                )
                self._candidate_state = (
                    json.dumps(candidate_rows, separators=(",", ":"), sort_keys=True)
                    if candidate_rows else ""
                )
                if candidate_profile_started is not None:
                    rt.profiler.observe_since(
                        "candidate_state_serialize",
                        candidate_profile_started,
                        kind="exclusive",
                        parent="candidate_telemetry",
                    )

                quantile_rows = []
                for name in plan.candidates:
                    estimate = rt.shadow_latency.get(name, info.fingerprint)
                    quantile_rows.append({
                        "name": name,
                        "prediction_us": estimate.latency_us if estimate else None,
                        "samples": estimate.samples if estimate else 0,
                        "age_seconds": estimate.age_seconds if estimate else None,
                        "source": estimate.source if estimate else "unknown",
                    })
                self._quantile_predictions_us = (
                    json.dumps(quantile_rows, separators=(",", ":"), sort_keys=True)
                    if quantile_rows else ""
                )

                rt.timings.observe("candidate_telemetry", time.perf_counter() - candidate_started)

                if plan.target.is_primary:
                    self._cache_lsn_floor = rt.tracker.last_known_primary_lsn
                else:
                    self._cache_lsn_floor = next(
                        (s.replay_lsn for s in states if s.name == plan.target.name), 0)
                return plan.target

            if plan.step is Step.FETCH_PRIMARY_LSN:
                self._primary_lsn_fetches += 1
                fetch_started = time.perf_counter()
                try:
                    lsn = await rt.tracker.primary_lsn()
                finally:
                    elapsed = time.perf_counter() - fetch_started
                    self._primary_lsn_fetch_us += int(elapsed * 1e6)
                    rt.timings.observe("fetch_primary_lsn", elapsed)
                rt.telemetry.metrics.lsn_fetch("primary", lsn is not None)
                if lsn is None:
                    self._reason = "fallback: primary LSN unavailable"
                    self._cache_lsn_floor = 0
                    return rt.primary
                self.session.apply_primary_lsn(lsn)
            else:
                self._replica_lsn_refreshes += 1
                self._replica_refresh_targets.append(plan.replica)
                refresh_started = time.perf_counter()
                try:
                    lsn = await rt.tracker.fresh_replay_lsn(plan.replica)
                finally:
                    elapsed = time.perf_counter() - refresh_started
                    self._replica_lsn_refresh_us += int(elapsed * 1e6)
                    rt.timings.observe("refresh_replica_lsn", elapsed)
                rt.telemetry.metrics.lsn_fetch("replica", lsn is not None)
                self.session.apply_replica_refresh(plan.replica, lsn)

        self._reason = "fallback: routing did not settle"
        self._cache_lsn_floor = 0
        self._shadow_target = ""
        return rt.primary



    # ----------------------------------------------------------------- leasing
    async def _lease(self, target: Target) -> BackendConn:
        rt = self.rt
        switching = self.leased is not None and self.leased_target != target
        switch_started = (
            rt.profiler.start()
            if switching and rt.profiler is not None
            else None
        )
        diagnostic_switch_started = time.perf_counter() if switching else None
        if switching:
            self._connection_switched = True
        try:
            if self.leased is not None:
                if self.leased_target == target:
                    return self.leased
                await self._release(reset=False)
            pool = rt.pools[target.name]
            acquire_started = time.perf_counter()
            try:
                conn = await pool.acquire(self.database, self.params)
            finally:
                self._pool_acquire_us += int(
                    (time.perf_counter() - acquire_started) * 1e6
                )
            self.leased, self.leased_target, self.leased_pool = conn, target, pool
            self.h.backend = conn
            return conn
        finally:
            if diagnostic_switch_started is not None:
                self._connection_switch_us += int(
                    (time.perf_counter() - diagnostic_switch_started) * 1e6
                )
            if switch_started is not None:
                rt.profiler.observe_since(
                    "connection_switch",
                    switch_started,
                    kind="inclusive",
                    parent="pool_lease",
                )

    async def _release(self, reset: bool, reusable: bool = True) -> None:
        conn, pool = self.leased, self.leased_pool
        self.leased = self.leased_target = self.leased_pool = None
        self.h.backend = None                      # before any await: cancel must not hit it
        if conn is not None:
            await pool.release(conn, reusable and not conn.too_many_prepared, reset)

    async def _discard(self) -> None:
        await self._release(reset=False, reusable=False)

    # --------------------------------------------------------------- execution

    async def _execute(self, cycle: _Cycle, steps: list[_Step], backend: BackendConn,
                       target: Target, kind: QueryKind) -> bytes:
        rt = self.rt
        self._inflight_seen = rt.inflight.get(target.name, 0)
        rt.inflight[target.name] = self._inflight_seen + 1

        category = (
            "read" if kind is QueryKind.READ
            else "write" if kind is QueryKind.WRITE
            else "other"
        )
        kind_counts = rt.inflight_by_kind.setdefault(target.name, Counter())
        self._inflight_read_seen = kind_counts["read"]
        self._inflight_write_seen = kind_counts["write"]
        self._inflight_other_seen = kind_counts["other"]
        kind_counts[category] += 1

        self._t_exec = time.perf_counter()

        self._stage_send_s = 0.0
        self._stage_backend_read_s = 0.0
        self._stage_client_drain_s = 0.0
        self._stage_relay_s = 0.0
        self._stage_messages = 0

        try:
            if cycle.extended:
                out, parse_q, close_q = self._build_extended(steps, backend)
            else:
                out, parse_q, close_q = cycle.msgs, deque(), deque()

            for msg in out:
                backend.writer.write(msg.raw)

            send_started = time.perf_counter()
            await backend.writer.drain()
            send_s = time.perf_counter() - send_started
            self._stage_send_s = send_s

            relay_started = time.perf_counter()
            status = await self._relay(backend, parse_q, close_q)
            relay_s = time.perf_counter() - relay_started
            self._stage_relay_s = relay_s

            backend.status = status
            self._exec_s = time.perf_counter() - self._t_exec

            rt.telemetry.metrics.observe_stages(
                target.name,
                send_s,
                self._stage_backend_read_s,
                self._stage_client_drain_s,
                relay_s,
                self._stage_messages,
            )

            return status
        finally:
            rt.inflight[target.name] -= 1
            kind_counts[category] -= 1



    async def _relay(self, backend: BackendConn, parse_q: deque, close_q: deque) -> bytes:
        w = self.h.writer
        rows = nbytes = 0

        while True:
            read_started = time.perf_counter()
            msg = await read_message(backend.reader)
            self._stage_backend_read_s += time.perf_counter() - read_started
            self._stage_messages += 1

            t = msg.type

            if t == b"1" and parse_q:
                swallow, pname = parse_q.popleft()
                if pname:
                    backend.prepared.add(pname)
                if swallow:
                    continue
            elif t == b"3" and close_q:
                swallow, pname = close_q.popleft()
                if pname:
                    backend.prepared.discard(pname)
                if swallow:
                    continue
            elif t == BE.ERROR:
                self._error = True
                parse_q.clear()
                close_q.clear()

            w.write(msg.raw)
            self.bytes_sent = True
            nbytes += len(msg.payload) + 5

            if self._capture is not None:
                self._capture.append(msg.raw)

            if t == BE.DATA_ROW:
                rows += 1

            if t == b"G":
                await self._copy_in(backend)

            if t == BE.READY_FOR_QUERY:
                drain_started = time.perf_counter()
                await w.drain()
                self._stage_client_drain_s += time.perf_counter() - drain_started

                self._rows, self._bytes = rows, nbytes
                return msg.payload

            if w.transport.get_write_buffer_size() > 65536:
                drain_started = time.perf_counter()
                await w.drain()
                self._stage_client_drain_s += time.perf_counter() - drain_started


    async def _copy_in(self, backend: BackendConn) -> None:
        while True:
            msg = await read_message(self.h.reader)
            backend.writer.write(msg.raw)
            await backend.writer.drain()
            if msg.type in (FE.COPY_DONE, FE.COPY_FAIL):
                return

    # ------------------------------------------- extended protocol bookkeeping
    def _analyze(self, msgs: list[Message]) -> list[_Step]:
        """Walk the cycle in order, updating what the client's statement names mean."""
        steps: list[_Step] = []
        for msg in msgs:
            t = msg.type
            if t == FE.PARSE:
                spec = parse_parse(msg.payload)
                self.prepared[spec.name] = spec
                pname = backend_statement_name(spec) if spec.name else None
                steps.append(_Step(msg, b"P", spec, pname))
            elif t == FE.BIND:
                _, stmt = bind_names(msg.payload)
                spec = self.prepared.get(stmt)
                steps.append(_Step(msg, b"B", spec,
                                   backend_statement_name(spec) if spec and stmt else None))
            elif t in (FE.DESCRIBE, FE.CLOSE):
                kind, name = target_of(msg.payload)
                spec = self.prepared.get(name) if kind == b"S" else None
                steps.append(_Step(msg, t, spec,
                                   backend_statement_name(spec) if spec and name else None))
                if t == FE.CLOSE and kind == b"S":
                    self.prepared.pop(name, None)
            else:
                steps.append(_Step(msg, b"-"))
        return steps

    @staticmethod
    def _build_extended(steps: list[_Step], backend: BackendConn):
        """Rewrite the cycle for this backend; inject Parse where the statement is missing.

        Returns (messages to send, ParseComplete bookkeeping, CloseComplete bookkeeping).
        Each queue entry is (swallow, name): swallow=True marks responses to messages WE added,
        which must not reach the client.
        """
        out: list[Message] = []
        parse_q: deque = deque()
        close_q: deque = deque()
        in_cycle: set[bytes] = set()     # backend names parsed earlier in this cycle
        unnamed_in_cycle = False

        def ensure(step: _Step) -> None:
            nonlocal unnamed_in_cycle
            spec = step.spec
            if step.pname is None:                   # unnamed statement: re-send unless this cycle did
                if not unnamed_in_cycle:
                    out.append(build_parse(b"", spec.sql, spec.param_oids))
                    parse_q.append((True, None))
                    unnamed_in_cycle = True
            elif step.pname not in backend.prepared and step.pname not in in_cycle:
                out.append(build_parse(step.pname, spec.sql, spec.param_oids))
                parse_q.append((True, step.pname))
                in_cycle.add(step.pname)

        for st in steps:
            if st.kind == b"P":
                if st.pname is None:
                    out.append(st.msg)
                    parse_q.append((False, None))
                    unnamed_in_cycle = True
                else:
                    if st.pname in backend.prepared or st.pname in in_cycle:
                        # Postgres rejects a duplicate name; drop our copy first (same SQL).
                        out.append(Message(b"C", b"S" + st.pname + b"\0"))
                        close_q.append((True, st.pname))
                    out.append(build_parse(st.pname, st.spec.sql, st.spec.param_oids))
                    parse_q.append((False, st.pname))
                    in_cycle.add(st.pname)
            elif st.kind in (b"B", b"D") and st.spec is not None:
                ensure(st)
                if st.pname is None:
                    out.append(st.msg)
                elif st.kind == b"B":
                    out.append(Message(b"B", rewrite_bind_statement(st.msg.payload, st.pname)))
                else:
                    out.append(Message(b"D", rewrite_target(st.msg.payload, st.pname)))
            elif st.kind == b"C":
                if st.pname is not None:
                    out.append(Message(b"C", rewrite_target(st.msg.payload, st.pname)))
                    close_q.append((False, st.pname))
                    in_cycle.discard(st.pname)
                else:
                    out.append(st.msg)
                    close_q.append((False, None))
            else:
                out.append(st.msg)
        return out, parse_q, close_q