"""Model-based proof of the session guarantees.

A tiny simulated world (a primary and three replicas whose WAL replay advances at random
times, whose health information is stale, and which can crash) is driven by random
sequences of writes, reads, polls and crashes. After EVERY read we assert:

  read-your-writes : the data the read saw includes this session's latest write
  monotonic reads  : the data the read saw is at least as fresh as what the session's
                     previous read saw

`polled` is what the tracker last measured (a LOWER bound); `actual` is the truth, which
the router cannot see and which keeps moving between a poll and the query.
"""
import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, rule, run_state_machine_as_test

from proxy.classify.classifier import Classifier
from proxy.router.router import Router, Step
from proxy.router.rules import ReplicaState
from proxy.router.types import RoutingContext, Target
from proxy.session.session import Session

clf = Classifier()
WRITE = clf.classify("update accounts set balance = 1")
READ = clf.classify("select * from accounts")
PRIMARY = Target("primary", True)
NAMES = ["r1", "r2", "r3"]
MAX_LAG = 50.0


class SeededScorer:
    """Picks any candidate, as chosen by Hypothesis. Worst case for the guarantees."""
    seed = 0

    def score(self, q, candidates, ctx):
        return candidates[self.seed % len(candidates)]


class ConsistencyModel(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        self.primary_lsn = 1000
        self.actual = {n: 1000 for n in NAMES}     # truth
        self.polled = dict(self.actual)            # what the router sees (stale)
        self.up = {n: True for n in NAMES}
        self.seen_healthy = {n: True for n in NAMES}
        self.sessions = [Session() for _ in range(3)]
        self.last_write = [0, 0, 0]
        self.last_seen = [0, 0, 0]
        self.scorer = SeededScorer()
        self.router = Router(PRIMARY, self.scorer, max_lag_ms=MAX_LAG)

    # ------------------------------------------------------------ the world
    @rule(sid=st.integers(0, 2), n=st.integers(1, 5))
    def write(self, sid, n):
        self.primary_lsn += n
        s = self.sessions[sid]
        s.note_statement(WRITE)
        s.on_ready_for_query(b"I")
        self.last_write[sid] = self.primary_lsn

    @rule(name=st.sampled_from(NAMES), n=st.integers(0, 30))
    def replay_advances(self, name, n):
        if self.up[name]:
            self.actual[name] = min(self.primary_lsn, self.actual[name] + n)

    @rule()
    def tracker_polls(self):
        for n in NAMES:
            self.seen_healthy[n] = self.up[n]
            if self.up[n]:
                self.polled[n] = self.actual[n]

    @rule(name=st.sampled_from(NAMES))
    def replica_crashes_or_recovers(self, name):
        self.up[name] = not self.up[name]

    # ------------------------------------------------------------- the read
    def replica_states(self):
        return [ReplicaState(n, self.polled[n], float(self.primary_lsn - self.polled[n]),
                             self.seen_healthy[n]) for n in NAMES]

    def resolve(self, session):
        """What the proxy handler will do: execute plan steps until it says USE."""
        for _ in range(4):
            plan = self.router.plan(session, READ, self.replica_states(), RoutingContext())
            if plan.step is Step.USE:
                return plan.target
            if plan.step is Step.FETCH_PRIMARY_LSN:
                session.apply_primary_lsn(self.primary_lsn)
            else:
                name = plan.replica
                session.apply_replica_refresh(name, self.actual[name] if self.up[name] else None)
        return PRIMARY

    def after_read(self, session, target, polled_before):
        session.observe_read(target)

    @rule(sid=st.integers(0, 2), seed=st.integers(0, 10**6), extra=st.integers(0, 40))
    def read(self, sid, seed, extra):
        s = self.sessions[sid]
        self.scorer.seed = seed
        target = self.resolve(s)

        polled_before = self.polled.get(target.name, 0)
        if not target.is_primary and not self.up[target.name]:
            target = PRIMARY                       # connection failed before any byte: retry
        if target.is_primary:
            seen = self.primary_lsn
        else:
            # the replica kept replaying between the last poll and the query's snapshot
            self.actual[target.name] = min(self.primary_lsn, self.actual[target.name] + extra)
            seen = self.actual[target.name]

        assert seen >= self.last_write[sid], (
            f"READ-YOUR-WRITES violated: read saw {seen} but session wrote at "
            f"{self.last_write[sid]} (served by {target.name})")
        assert seen >= self.last_seen[sid], (
            f"MONOTONIC READS violated: read saw {seen} but the previous read saw "
            f"{self.last_seen[sid]} (served by {target.name})")
        self.last_seen[sid] = seen
        self.after_read(s, target, polled_before)


class NaiveModel(ConsistencyModel):
    """The flawed design: floor = the replica's polled replay LSN from BEFORE the query."""

    def after_read(self, session, target, polled_before):
        if target.is_primary:
            session.observe_read(target)
        else:
            session.min_lsn = max(session.min_lsn, polled_before)
            session.last_replica = None            # and no refresh when switching


CONFIG = settings(max_examples=300, stateful_step_count=60, deadline=None,
                  derandomize=True, database=None)


def test_session_guarantees_hold_in_every_simulated_history():
    run_state_machine_as_test(ConsistencyModel, settings=CONFIG)


# ---------------------------------------------------------------------------------------
# A scripted scenario for the flaw in the original design. Random search only finds it
# sometimes (about 1 run in 3), so it is pinned down deterministically here.
#
#   - the primary is at 1020; both replicas were last polled at 1000
#   - session 0 reads from r1 (index 0): r1 has actually replayed up to 1010 by then
#   - session 0 reads again and the scorer picks r2 (index 1), which is really still at 1000
#
# The second read goes backwards in time unless the router first asks r1 how far it got.
# ---------------------------------------------------------------------------------------

def run_scenario(machine):
    machine.write(sid=1, n=20)                    # primary -> 1020; session 1 wrote
    machine.read(sid=0, seed=0, extra=10)         # served by r1, which silently reached 1010
    machine.read(sid=0, seed=1, extra=0)          # scorer wants r2, truly at 1000


def test_naive_before_query_floor_goes_backwards_in_the_scripted_scenario():
    with pytest.raises(AssertionError, match="MONOTONIC READS violated"):
        run_scenario(NaiveModel())


def test_real_protocol_survives_the_scripted_scenario():
    model = ConsistencyModel()
    run_scenario(model)                           # must not raise
    assert model.last_seen[0] >= 1010             # the second read did not go backwards