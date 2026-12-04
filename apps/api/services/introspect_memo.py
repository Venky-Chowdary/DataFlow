"""Share one catalog read between the steps of a single read-only plan.

``plan_transfer`` introspects the same source and destination table from
several steps (Map, destination probe, FK/CHECK/index catalogs, preflight,
sample resolution) — seven separate ``introspect_schema`` calls for one
PostgreSQL pair. On PostgreSQL that costs milliseconds each; on Oracle every
call walks ``ALL_*`` dictionary views for columns, constraints, indexes and
partitions, so the plan outlasted the MCP client's request timeout and
``start_transfer`` died with JSON-RPC -32001 (D145).

A plan never changes a catalog, so within the scope the identical request can
share its answer. Outside a scope nothing is memoised: Execute and writers
always read the live catalog.
"""

from __future__ import annotations

import contextlib
import contextvars
import copy
from collections.abc import Callable, Iterator
from typing import Any

_memo: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "introspect_memo", default=None
)


@contextlib.contextmanager
def introspect_memo_scope() -> Iterator[None]:
    """Memoise catalog reads for the duration of one read-only plan."""
    if _memo.get() is not None:
        yield
        return
    token = _memo.set({})
    try:
        yield
    finally:
        _memo.reset(token)


def introspection_request_key(db_type: str, kwargs: dict[str, Any]) -> str:
    """One key per catalog request, whichever caller spelled it.

    An argument left empty is the introspector's default, so ``api_key=''`` and
    an omitted ``api_key`` are the same request. Keying on the raw spelling made
    three destination reads of one SQL Server table miss each other (D244).
    """
    return repr(
        (
            db_type,
            sorted(
                (str(k), repr(v))
                for k, v in _answer_shaping_kwargs(db_type, kwargs).items()
                if v is not None and v != "" and v != {}
            ),
        )
    )


#: SQL catalogs answer from the database's own dictionary: they never read
#: ``reader_cfg`` (the reader config a document store, object store or SFTP
#: file is profiled with), so it cannot change their answer.
_READER_CFG_UNREAD = frozenset(
    {"postgresql", "redshift", "mysql", "oracle", "sqlserver", "snowflake", "bigquery"}
)


def _answer_shaping_kwargs(db_type: str, kwargs: dict[str, Any]) -> dict[str, Any]:
    """The arguments that can change the introspector's answer (D308).

    A MySQL-source plan read the same table three times, once per spelling:
    the plan passed ``introspect_purpose='source'`` and its reader config,
    the sample passed neither, the row count only the purpose. Every
    introspector tests the purpose only for ``'destination'``, so ``'source'``
    and no purpose are one request; a SQL catalog never reads ``reader_cfg``.
    """
    from src.transfer.engine_family import family_or_kind

    shaped = dict(kwargs)
    if str(shaped.get("introspect_purpose") or "") == "source":
        shaped.pop("introspect_purpose")
    if family_or_kind(str(db_type or "").strip().lower()) in _READER_CFG_UNREAD:
        shaped.pop("reader_cfg", None)
    return shaped


def memoized_introspection(
    db_type: str, kwargs: dict[str, Any], read: Callable[[], dict[str, Any]]
) -> dict[str, Any]:
    """``read()`` once per identical request inside a scope; a copy each time."""
    memo = _memo.get()
    if memo is None:
        return read()
    key = introspection_request_key(db_type, kwargs)
    if key not in memo:
        memo[key] = read()
    return copy.deepcopy(memo[key])


def memoized_plan_read(key: Any, read: Callable[[], Any]) -> Any:
    """``read()`` once per ``key`` inside a plan scope; outside one, always live.

    For catalog facts other than ``introspect_schema`` (an object's stored
    spelling and column names, D423): a plan asks them once per check, and on a
    tunnelled host every repeat costs round trips the 45 s plan budget does not
    have. The value checks themselves are never memoised.
    """
    memo = _memo.get()
    if memo is None:
        return read()
    full = ("plan_read", repr(key))
    if full not in memo:
        memo[full] = read()
    return copy.deepcopy(memo[full])
