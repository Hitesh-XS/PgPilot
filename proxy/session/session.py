"""Per-client consistency state. Pure: no I/O, no clock, no randomness.

What the session must remember so replicas never serve it stale or backwards data:

  min_lsn       floor: a replica may serve this session only if it has replayed at least this
  dirty         the floor is out of date; fetch pg_current_wal_lsn() from the primary before
                the next replica read (set after writes and after reads served by the primary)
  last_replica  the replica that served the previous read. Everything that replica showed us is
                bounded by its CURRENT replay LSN, so before using a different target we ask
                it for that LSN once (see Router.plan, step REFRESH_REPLICA)
"""
from __future__ import annotations

from dataclasses import dataclass

from proxy.router.types import QueryInfo, QueryKind, Target

# SESSION-kind statements that cannot change data (reason = pglast node name).
_NON_WRITING_SESSION = {
    "VariableSetStmt", "VariableShowStmt", "ListenStmt", "UnlistenStmt",
    "DiscardStmt", "DeallocateStmt", "ClosePortalStmt",
}


def may_write(q: QueryInfo) -> bool:
    """Conservative: could this statement have changed data on the primary?"""
    if q.kind in (QueryKind.TXN, QueryKind.EMPTY):
        return False
    if q.kind is QueryKind.READ:
        return q.primary_only            # plain replica-eligible reads never write
    if q.kind is QueryKind.SESSION:
        return q.reason not in _NON_WRITING_SESSION   # EXECUTE / FETCH may run DML
    return True                          # WRITE, DDL, COPY, OTHER, UNPARSED


@dataclass
class Session:
    min_lsn: int = 0
    dirty: bool = False
    last_replica: str | None = None
    in_txn: bool = False
    pinned: bool = False
    wrote_pending: bool = False

    # ------------------------------------------------------------- events
    def note_statement(self, q: QueryInfo) -> None:
        """Call when a statement is about to be sent to the primary."""
        if may_write(q):
            self.wrote_pending = True
        if q.pins_session:
            self.pinned = True

    def on_ready_for_query(self, status: bytes) -> None:
        """Call with the backend's ReadyForQuery status byte (b'I', b'T' or b'E')."""
        if status == b"I":
            self.in_txn = False
            if self.wrote_pending:
                self.dirty = True        # something may have committed: floor is stale
                self.wrote_pending = False
        else:
            self.in_txn = True

    def apply_primary_lsn(self, lsn: int) -> None:
        """The primary's current LSN bounds every write this session has made."""
        self.min_lsn = max(self.min_lsn, lsn)
        self.dirty = False

    def apply_replica_refresh(self, replica: str, lsn: int | None) -> None:
        """Fold in a fresh replay LSN of the replica that served earlier reads.

        lsn=None means the replica could not be asked. Fall back to the primary's LSN, which
        is at least as high as anything any replica ever replayed.
        """
        if lsn is None:
            self.dirty = True
        else:
            self.min_lsn = max(self.min_lsn, lsn)
        if self.last_replica == replica:
            self.last_replica = None

    def observe_read(self, served_by: Target) -> None:
        """Call after a read completed on `served_by`."""
        if served_by.is_primary:
            # The primary showed us its latest state; the floor must reach it before any
            # later replica read.
            self.dirty = True
            self.last_replica = None
        else:
            self.last_replica = served_by.name