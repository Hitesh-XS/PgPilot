"""SQL classifier: fingerprint, kind, tables, and routing flags, using pglast (libpg_query).

Rule: when in doubt, the answer is "primary". Parse errors, unknown statements, unknown
functions, locking clauses and anything that leaves session state all force the primary.
"""
from __future__ import annotations

import hashlib

import pglast

from proxy.profiling import StageProfiler
from pglast.visitors import Visitor

from proxy.classify import functions
from proxy.classify.parse_cache import LRUCache
from proxy.router.types import QueryInfo, QueryKind

_WRITE_TYPES = {"InsertStmt", "UpdateStmt", "DeleteStmt", "MergeStmt", "TruncateStmt"}
_SESSION_TYPES = {
    "VariableSetStmt", "VariableShowStmt", "ListenStmt", "UnlistenStmt", "NotifyStmt",
    "PrepareStmt", "ExecuteStmt", "DeallocateStmt", "DeclareCursorStmt", "FetchStmt",
    "ClosePortalStmt", "DiscardStmt",
}
_DDL_TYPES = {
    "CreateStmt", "AlterTableStmt", "DropStmt", "IndexStmt", "ViewStmt", "CreateTableAsStmt",
    "CreateSeqStmt", "AlterSeqStmt", "CreateFunctionStmt", "RenameStmt", "CommentStmt",
    "GrantStmt", "CreateSchemaStmt", "CreateExtensionStmt", "CreateTrigStmt",
    "CreateEnumStmt", "CompositeTypeStmt", "AlterOwnerStmt",
}

# Functions that are fine on a replica but whose RESULT depends on the clock, not just on data.
_TIME_DEPENDENT_FUNCTIONS = {"now", "transaction_timestamp", "statement_timestamp", "age",
                             "timeofday", "clock_timestamp"}
# Typed string constants such as 'now'::timestamptz are evaluated when the query is parsed.
_TIME_WORDS = {"now", "today", "tomorrow", "yesterday", "allballs"}
_SYSTEM_COLUMNS = {"ctid", "xmin", "xmax", "cmin", "cmax"}   # physical, change without data changes
_SYSTEM_SCHEMAS = {"pg_catalog", "information_schema", "pg_toast"}


# SESSION-kind statements that cannot change data (reason = pglast node name).
_NON_WRITING_SESSION = {
    "VariableSetStmt", "VariableShowStmt", "ListenStmt", "UnlistenStmt",
    "DiscardStmt", "DeallocateStmt", "ClosePortalStmt",
}


def _stmt_may_write(kind: QueryKind, primary_only: bool, reason: str) -> bool:
    """Conservative: could this statement have changed data on the primary?"""
    if kind in (QueryKind.TXN, QueryKind.EMPTY):
        return False
    if kind is QueryKind.READ:
        return primary_only              # plain replica-eligible reads never write
    if kind is QueryKind.SESSION:
        return reason not in _NON_WRITING_SESSION   # EXECUTE / FETCH may run DML
    return True                          # WRITE, DDL, COPY, OTHER, UNPARSED


def _stmt_pins(kind: QueryKind, primary_only: bool, reason: str, pins: bool) -> bool:
    """Statements that may leave state on the backend connection must keep the session on it."""
    if pins or kind in (QueryKind.OTHER, QueryKind.UNPARSED):   # DO, CALL, EXPLAIN ANALYZE, ...
        return True
    return kind is QueryKind.READ and primary_only and reason.startswith("function:")


def combine(infos: list[QueryInfo]) -> QueryInfo:
    """Merge the statements of one protocol cycle into a single routing decision."""
    if not infos:
        return QueryInfo("empty", QueryKind.EMPTY, frozenset(), primary_only=True,
                         reason="empty query")
    chosen = next((i for i in infos if not i.replica_eligible), infos[0])
    return QueryInfo(
        chosen.fingerprint, chosen.kind,
        frozenset().union(*(i.tables for i in infos)),
        primary_only=any(i.primary_only for i in infos),
        pins_session=any(i.pins_session for i in infos),
        reason=chosen.reason,
        may_write=any(i.may_write for i in infos),
        cache_safe=all(i.cache_safe for i in infos),
    )


def decode_sql(raw: bytes) -> str:
    """Turn a Query-message payload (NUL-terminated bytes) into text."""
    return raw.split(b"\0", 1)[0].decode("utf-8", errors="replace")


class _Collector(Visitor):
    """Walks an AST once and records what the classifier needs."""

    def __init__(self) -> None:
        super().__init__()
        self.relations: list[tuple[str | None, str]] = []
        self.cte_names: set[str] = set()
        self.functions: list[tuple[str | None, str]] = []
        self.has_locking = False
        self.has_dml = False
        self.cache_unsafe = False        # result could differ without any table data changing

    def visit_SQLValueFunction(self, ancestors, node):
        self.cache_unsafe = True         # CURRENT_DATE, CURRENT_USER, LOCALTIMESTAMP, ...

    def visit_ColumnRef(self, ancestors, node):
        last = node.fields[-1] if node.fields else None
        if getattr(last, "sval", "").lower() in _SYSTEM_COLUMNS:
            self.cache_unsafe = True

    def visit_A_Const(self, ancestors, node):
        if str(getattr(getattr(node, "val", None), "sval", "")).lower() in _TIME_WORDS:
            self.cache_unsafe = True

    def visit_RangeVar(self, ancestors, node):
        self.relations.append((node.schemaname, node.relname))

    def visit_CommonTableExpr(self, ancestors, node):
        self.cte_names.add(node.ctename)

    def visit_FuncCall(self, ancestors, node):
        parts = [n.sval for n in node.funcname]
        schema = parts[-2].lower() if len(parts) > 1 else None
        self.functions.append((schema, parts[-1].lower()))
        if parts[-1].lower() in _TIME_DEPENDENT_FUNCTIONS:
            self.cache_unsafe = True

    def visit_LockingClause(self, ancestors, node):
        self.has_locking = True

    def visit_InsertStmt(self, ancestors, node):
        self.has_dml = True

    def visit_UpdateStmt(self, ancestors, node):
        self.has_dml = True

    def visit_DeleteStmt(self, ancestors, node):
        self.has_dml = True

    def visit_MergeStmt(self, ancestors, node):
        self.has_dml = True


class Classifier:
    def __init__(
        self,
        default_schema: str = "public",
        cache_size: int = 4096,
        profiler: StageProfiler | None = None,
    ):
        # Unqualified table names are qualified with this schema so they line up with
        # the schema-qualified names the CDC consumer reports later.
        self.default_schema = default_schema
        self.cache: LRUCache[QueryInfo] = LRUCache(cache_size)
        self.profiler = profiler

    def classify(self, sql: str) -> QueryInfo:
        if self.profiler is None:
            info = self.cache.get(sql)
            if info is None:
                info = self._classify_uncached(sql)
                self.cache.put(sql, info)
            return info

        started = self.profiler.start()
        try:
            info = self.cache.get(sql)
            if info is None:
                info = self._classify_uncached(sql)
                self.cache.put(sql, info)
            return info
        finally:
            self.profiler.observe_since("classify", started, kind="inclusive")

    # ------------------------------------------------------------ internals
    def _classify_uncached(self, sql: str) -> QueryInfo:
        try:
            tree = pglast.parse_sql(sql)
        except Exception as e:   # pglast.parser.ParseError and anything unexpected
            digest = hashlib.sha1(sql.encode("utf-8", "replace")).hexdigest()[:16]
            return QueryInfo(f"unparsed:{digest}", QueryKind.UNPARSED, frozenset(),
                             primary_only=True, pins_session=True, may_write=True,
                             reason=f"parse_error: {e}")
        if len(tree) == 0:
            return QueryInfo("empty", QueryKind.EMPTY, frozenset(), primary_only=True,
                             reason="empty query")
        try:
            fingerprint = pglast.fingerprint(sql)
        except Exception:
            fingerprint = "nofp:" + hashlib.sha1(sql.encode("utf-8", "replace")).hexdigest()[:16]

        results = [self._classify_stmt(raw.stmt) for raw in tree]
        tables = frozenset().union(*(r[4] for r in results))
        pins = any(_stmt_pins(r[0], r[1], r[3], r[2]) for r in results)
        writes = any(_stmt_may_write(r[0], r[1], r[3]) for r in results)
        cache_safe = all(r[5] for r in results)

        # The strictest statement decides. First non-READ statement wins; else it's a READ.
        chosen = next((r for r in results if r[0] is not QueryKind.READ or r[1]), results[0])
        kind, primary_only, _, reason, _, _ = chosen
        return QueryInfo(fingerprint, kind, tables, primary_only, pins, reason, writes,
                         cache_safe=cache_safe)

    def _qualify(self, schema: str | None, name: str) -> str:
        return f"{schema or self.default_schema}.{name}"

    def _tables_of(self, collector: _Collector) -> frozenset[str]:
        return frozenset(
            self._qualify(schema, name)
            for schema, name in collector.relations
            if not (schema is None and name in collector.cte_names)
        )

    def _classify_stmt(self, stmt):
        """Returns (kind, primary_only, pins_session, reason, tables, cache_safe)."""
        t = type(stmt).__name__
        collector = _Collector()
        collector(stmt)
        tables = self._tables_of(collector)

        if t == "SelectStmt":
            return self._classify_select(stmt, collector, tables)
        if t in _WRITE_TYPES:
            return QueryKind.WRITE, True, False, t, tables, False
        if t == "TransactionStmt":
            return QueryKind.TXN, True, False, "transaction control", tables, False
        if t in _SESSION_TYPES:
            return QueryKind.SESSION, True, True, t, tables, False
        if t == "CopyStmt":
            return QueryKind.COPY, True, True, "copy", tables, False
        if t in _DDL_TYPES:
            return QueryKind.DDL, True, self._is_temp(stmt), t, tables, False
        if t == "ExplainStmt":
            return QueryKind.OTHER, True, False, "explain", tables, False
        return QueryKind.OTHER, True, False, f"statement:{t}", tables, False

    def _classify_select(self, stmt, c: _Collector, tables):
        if stmt.intoClause is not None:
            return QueryKind.WRITE, True, False, "select into", tables, False
        if c.has_dml:
            return QueryKind.WRITE, True, False, "data-modifying CTE", tables, False
        pins = False
        reason = ""
        primary_only = False
        if c.has_locking:
            primary_only, reason = True, "locking clause (FOR UPDATE/SHARE)"
        for schema, name in c.functions:
            if functions.pins_session(name):
                primary_only, pins = True, True
                reason = reason or f"function:{name} (session state)"
            elif not functions.is_safe(schema, name):
                primary_only = True
                reason = reason or f"function:{(schema + '.') if schema else ''}{name} (not allowlisted)"
        system_table = any(sch in _SYSTEM_SCHEMAS or name.startswith("pg_")
                           for sch, name in c.relations)
        cache_safe = not (primary_only or pins or c.cache_unsafe or system_table)
        return QueryKind.READ, primary_only, pins, reason, tables, cache_safe

    @staticmethod
    def _is_temp(stmt) -> bool:
        t = type(stmt).__name__
        if t == "CreateStmt":
            return stmt.relation is not None and stmt.relation.relpersistence == "t"
        if t == "CreateTableAsStmt":
            into = stmt.into
            return into is not None and into.rel is not None and into.rel.relpersistence == "t"
        if t == "ViewStmt":
            return stmt.view is not None and stmt.view.relpersistence == "t"
        return False