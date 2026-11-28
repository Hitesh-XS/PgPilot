"""SQL classifier: fingerprint, kind, tables, and routing flags, using pglast (libpg_query).

Rule: when in doubt, the answer is "primary". Parse errors, unknown statements, unknown
functions, locking clauses and anything that leaves session state all force the primary.
"""
from __future__ import annotations

import hashlib

import pglast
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

    def visit_RangeVar(self, ancestors, node):
        self.relations.append((node.schemaname, node.relname))

    def visit_CommonTableExpr(self, ancestors, node):
        self.cte_names.add(node.ctename)

    def visit_FuncCall(self, ancestors, node):
        parts = [n.sval for n in node.funcname]
        schema = parts[-2].lower() if len(parts) > 1 else None
        self.functions.append((schema, parts[-1].lower()))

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
    def __init__(self, default_schema: str = "public", cache_size: int = 4096):
        # Unqualified table names are qualified with this schema so they line up with
        # the schema-qualified names the CDC consumer reports later.
        self.default_schema = default_schema
        self.cache: LRUCache[QueryInfo] = LRUCache(cache_size)

    def classify(self, sql: str) -> QueryInfo:
        info = self.cache.get(sql)
        if info is None:
            info = self._classify_uncached(sql)
            self.cache.put(sql, info)
        return info

    # ------------------------------------------------------------ internals
    def _classify_uncached(self, sql: str) -> QueryInfo:
        try:
            tree = pglast.parse_sql(sql)
        except Exception as e:   # pglast.parser.ParseError and anything unexpected
            digest = hashlib.sha1(sql.encode("utf-8", "replace")).hexdigest()[:16]
            return QueryInfo(f"unparsed:{digest}", QueryKind.UNPARSED, frozenset(),
                             primary_only=True, reason=f"parse_error: {e}")
        if len(tree) == 0:
            return QueryInfo("empty", QueryKind.EMPTY, frozenset(), primary_only=True,
                             reason="empty query")
        try:
            fingerprint = pglast.fingerprint(sql)
        except Exception:
            fingerprint = "nofp:" + hashlib.sha1(sql.encode("utf-8", "replace")).hexdigest()[:16]

        results = [self._classify_stmt(raw.stmt) for raw in tree]
        tables = frozenset().union(*(r[4] for r in results))
        pins = any(r[2] for r in results)

        # The strictest statement decides. First non-READ statement wins; else it's a READ.
        chosen = next((r for r in results if r[0] is not QueryKind.READ or r[1]), results[0])
        kind, primary_only, _, reason, _ = chosen
        return QueryInfo(fingerprint, kind, tables, primary_only, pins, reason)

    def _qualify(self, schema: str | None, name: str) -> str:
        return f"{schema or self.default_schema}.{name}"

    def _tables_of(self, collector: _Collector) -> frozenset[str]:
        return frozenset(
            self._qualify(schema, name)
            for schema, name in collector.relations
            if not (schema is None and name in collector.cte_names)
        )

    def _classify_stmt(self, stmt):
        """Returns (kind, primary_only, pins_session, reason, tables)."""
        t = type(stmt).__name__
        collector = _Collector()
        collector(stmt)
        tables = self._tables_of(collector)

        if t == "SelectStmt":
            return self._classify_select(stmt, collector, tables)
        if t in _WRITE_TYPES:
            return QueryKind.WRITE, True, False, t, tables
        if t == "TransactionStmt":
            return QueryKind.TXN, True, False, "transaction control", tables
        if t in _SESSION_TYPES:
            return QueryKind.SESSION, True, True, t, tables
        if t == "CopyStmt":
            return QueryKind.COPY, True, True, "copy", tables
        if t in _DDL_TYPES:
            return QueryKind.DDL, True, self._is_temp(stmt), t, tables
        if t == "ExplainStmt":
            return QueryKind.OTHER, True, False, "explain", tables
        return QueryKind.OTHER, True, False, f"statement:{t}", tables

    def _classify_select(self, stmt, c: _Collector, tables):
        if stmt.intoClause is not None:
            return QueryKind.WRITE, True, False, "select into", tables
        if c.has_dml:
            return QueryKind.WRITE, True, False, "data-modifying CTE", tables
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
        return QueryKind.READ, primary_only, pins, reason, tables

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