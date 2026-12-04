"""Per-call memo for the pure per-pair work inside one ``map_columns`` call.

``map_columns`` scores every source column against every target column, so a
60-column table runs ~3,600 pair scores. Each one re-derived the same type
facts (lossy coercion, type boost, sample parse rate) and the same name forms
from scratch: 6,852 ``is_lossy_coercion`` calls for 60 distinct type pairs.
That quadratic recomputation ate the plan's "mapping the source columns" step
on wide tables (D444).

The helpers memoized here are pure functions of their arguments plus the
source engine bound for the call, so a cached answer is the answer the helper
would compute again. The memo lives only for one ``map_columns`` call
(``scoped``); outside a scope every helper runs exactly as before, so callers
and tests that use the helpers directly see no change.
"""

from __future__ import annotations

import functools
from contextvars import ContextVar
from typing import Any, Callable, TypeVar

F = TypeVar("F", bound=Callable[..., Any])

_MEMO: ContextVar[dict | None] = ContextVar("df_pair_score_memo", default=None)


def _frozen(value: Any) -> Any:
    if isinstance(value, (list, tuple)):
        return tuple(_frozen(v) for v in value)
    if isinstance(value, dict):
        return tuple(sorted((k, _frozen(v)) for k, v in value.items()))
    return value


def _engine() -> str:
    from services.source_engine_scope import active_source_engine

    return str(active_source_engine() or "")


def scoped(fn: F) -> F:
    """Run ``fn`` with a fresh pair memo, unless one is already open."""

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        if _MEMO.get() is not None:
            return fn(*args, **kwargs)
        token = _MEMO.set({})
        try:
            return fn(*args, **kwargs)
        finally:
            _MEMO.reset(token)

    return wrapper  # type: ignore[return-value]


def memoized(fn: F) -> F:
    """Cache ``fn``'s answer inside an open scope; pass through outside one."""
    name = f"{fn.__module__}.{fn.__qualname__}"

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        memo = _MEMO.get()
        if memo is None:
            return fn(*args, **kwargs)
        try:
            key = (name, _engine(), _frozen(args), _frozen(kwargs))
            hash(key)
        except TypeError:
            return fn(*args, **kwargs)
        if key in memo:
            return memo[key]
        value = fn(*args, **kwargs)
        memo[key] = value
        return value

    wrapper.__wrapped__ = fn  # type: ignore[attr-defined]
    return wrapper  # type: ignore[return-value]


def memo_size() -> int:
    """Entries in the open memo (0 outside a scope); for tests."""
    memo = _MEMO.get()
    return len(memo) if memo is not None else 0
