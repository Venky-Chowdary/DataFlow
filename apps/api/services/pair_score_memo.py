"""Per-call memo for the pure per-pair work inside one ``map_columns`` call.

``map_columns`` scores every source column against every target column, so a
60-column table runs ~3,600 pair scores. Each one re-derived the same type
facts (lossy coercion, type boost, sample parse rate) and the same name forms
from scratch: 6,852 ``is_lossy_coercion`` calls for 60 distinct type pairs.
That quadratic recomputation ate the plan's "mapping the source columns" step
on wide tables (D444).

Only two kinds of helper are memoised, so the memo stays small (it grows
with columns plus type pairs, not with column pairs):

* ``pure``: a function of one name (``_normalize``, ``_semantic_form``,
  ``_light_stem``). Keyed on its arguments.
* ``memoized``: a function of the (source type, destination type) pair, which
  also reads the run's context. Keyed on its arguments *and* that context:
  the bound source engine, the Oracle destination's UTC pin and server-side
  copy, the date and number locales, strict-number mode and the legacy-rules
  switch, so a cached answer is the answer the helper would compute again.

The memo lives only for one ``map_columns`` call (``scoped``); outside a
scope every helper runs exactly as before.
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


def _context() -> tuple:
    """Everything outside its arguments that a type-pair helper reads."""
    from services.decision_kernel.legacy_rules import legacy_rules_active
    from services.oracle_session_scope import oracle_same_instance, oracle_utc_pin
    from services.source_engine_scope import active_source_engine
    from services.transform_engine import (
        _STRICT_NUMBER_VAR,
        _active_date_locale,
        _active_number_locale,
    )

    return (
        str(active_source_engine() or ""), oracle_utc_pin(), oracle_same_instance(),
        _active_date_locale(), _active_number_locale(), bool(_STRICT_NUMBER_VAR.get()),
        legacy_rules_active(),
    )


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


def pure(fn: F) -> F:
    """Cache a function of its arguments alone (one name) inside an open scope."""
    return _cached(fn, contextual=False)


def memoized(fn: F) -> F:
    """Cache a type-pair helper on its arguments and the run's context."""
    return _cached(fn, contextual=True)


def _cached(fn: F, *, contextual: bool) -> F:
    name = f"{fn.__module__}.{fn.__qualname__}"

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        memo = _MEMO.get()
        if memo is None:
            return fn(*args, **kwargs)
        try:
            key = (name, _context() if contextual else (), _frozen(args), _frozen(kwargs))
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
