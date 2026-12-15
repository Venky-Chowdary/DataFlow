"""Least-upper-bound resolution for columns whose type is observed, not declared.

Schemaless sources — DynamoDB, MongoDB, Redis, object payloads — have no catalog
to declare a column's type, so the type is whatever the values happen to be.
Every one of those connectors had its own answer to "given these observations,
what is the column?", and each answered by **majority vote**: a column of 999
integers and one ``2000.50`` resolved to INTEGER, and the write then failed that
row with "Invalid integer". The larger the table, the more certain it was that
the minority value would be mistyped — a defect that scales the wrong way.

A column type must therefore be a **join**, never a vote: the narrowest carrier
that holds *every* value observed. This module owns that lattice so the answer
is one answer, and so a new source only has to describe what it saw.

The lattice
-----------
``BOOLEAN < INTEGER < DECIMAL < FLOAT``
    Booleans are 0/1; integers are exact decimals. FLOAT sits above DECIMAL
    rather than beside it because an observed IEEE value means the field's
    domain is already approximate — declaring DECIMAL there would promise an
    exactness the data does not have. (Above 2^53 an integer no longer round
    trips through a float; that is a genuine conflict, not something a wider
    carrier can fix, and it is left to the write-time quarantine to catch.)

``DATE < TIMESTAMP < TIMESTAMPTZ``
    A date is a timestamp at midnight. Naive and aware timestamps do not
    strictly order, but the aware carrier is chosen because stamping a zone on
    a naive value is recoverable under a documented convention while dropping a
    zone is not — ``services.timezone_policy`` names that policy and requires a
    contract for it.

``ARRAY, OBJECT < JSON``
    A document carrier holds either shape. ``ARRAY`` and ``OBJECT`` are
    siblings rather than ordered, so their join is the carrier above both.

``TEXT`` is the top
    Two carriers from different families (a number and a timestamp, say) have
    no common type but text, which holds every serialization without loss. That
    is a widening, never a narrowing. JSON is deliberately *not* treated as an
    upper bound of scalars even though a number is valid JSON: landing a
    numeric field in a JSON column changes how it is queried, while text does
    not pretend to be structured.

Why the shape matters
---------------------
Families are disjoint chains under one top, which makes the join commutative,
idempotent **and associative**. Associativity is not decoration here: a source
is read in pages, so the type is folded across batches, and an operation that
depended on fold order would give one answer for a table read in one page and
another for the same table read in three.

What this module deliberately does not decide
---------------------------------------------
Whether a textual value among typed ones is a *sentinel* (``"N/A"`` in a numeric
field, which should be quarantined rather than widen the whole column to text)
is a per-source policy question about data quality, not a question about how
carriers combine. Callers apply that policy first and hand the typed remainder
here — see ``schema_introspect._finalize_mongodb_type_with_note``.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from decimal import Decimal, InvalidOperation, Overflow
from typing import Any, Final

#: Carriers that hold any value once serialized — the top of the lattice.
TEXTUAL_TYPES: Final[frozenset[str]] = frozenset({"TEXT", "VARCHAR", "STRING"})

#: Document carriers. ``JSON`` is their join and also absorbs scalars.
STRUCTURAL_TYPES: Final[frozenset[str]] = frozenset({"OBJECT", "ARRAY", "JSON", "MAP", "STRUCT"})

#: ``carrier -> (family, rank)``. Within a family a higher rank holds every
#: value of a lower one. Two distinct carriers at the *same* rank are siblings
#: (``ARRAY`` and ``OBJECT``), and join to their family's top.
_FAMILIES: Final[dict[str, tuple[str, int]]] = {
    "BOOLEAN": ("numeric", 0),
    "INTEGER": ("numeric", 1),
    "DECIMAL": ("numeric", 2),
    "FLOAT": ("numeric", 3),
    "DATE": ("temporal", 0),
    "TIMESTAMP": ("temporal", 1),
    "TIMESTAMPTZ": ("temporal", 2),
    "ARRAY": ("structural", 0),
    "OBJECT": ("structural", 0),
    "MAP": ("structural", 0),
    "STRUCT": ("structural", 0),
    "JSON": ("structural", 1),
    "VARCHAR": ("textual", 0),
    "STRING": ("textual", 0),
    "TEXT": ("textual", 1),
}

#: The carrier that sits above every member of a family. Numeric and temporal
#: families are total chains, so they never need one.
_FAMILY_TOP: Final[dict[str, str]] = {"structural": "JSON", "textual": "TEXT"}

#: Spellings that mean the same carrier to this lattice. Keeping them here means
#: a connector can report its own dialect's word without every caller
#: normalizing first.
_ALIASES: Final[dict[str, str]] = {
    "BOOL": "BOOLEAN",
    "INT": "INTEGER",
    "BIGINT": "INTEGER",
    "SMALLINT": "INTEGER",
    "LONG": "INTEGER",
    "NUMERIC": "DECIMAL",
    "DOUBLE": "FLOAT",
    "REAL": "FLOAT",
    "TIMESTAMP_NTZ": "TIMESTAMP",
    "DATETIME": "TIMESTAMP",
    "TIMESTAMP_TZ": "TIMESTAMPTZ",
    "TIMESTAMP_LTZ": "TIMESTAMPTZ",
    "BYTES": "BINARY",
    "BLOB": "BINARY",
}

_TOP: Final[str] = "TEXT"


def canonical_logical(carrier: str | None) -> str:
    """Normalize a carrier spelling to the name this lattice reasons about."""
    token = str(carrier or "").strip().upper()
    if not token:
        return ""
    return _ALIASES.get(token, token)


def join_logical_types(left: str | None, right: str | None) -> str:
    """Narrowest carrier that holds every value of both — never a narrowing.

    Unknown carriers are not guessed at: an unrecognised name joined with
    anything but itself lands on text rather than being assumed compatible.
    """
    a = canonical_logical(left)
    b = canonical_logical(right)
    if not a:
        return b or ""
    if not b:
        return a
    if a == b:
        return a

    left_family = _FAMILIES.get(a)
    right_family = _FAMILIES.get(b)
    if left_family is None or right_family is None:
        # At least one carrier this lattice does not model (BINARY, UUID, a
        # dialect type nobody has mapped yet). Only text is safe.
        return _TOP
    family, left_rank = left_family
    if family != right_family[0]:
        return _TOP

    right_rank = right_family[1]
    if left_rank == right_rank:
        # Siblings: ARRAY and OBJECT are both documents, neither holds the
        # other, so the answer is the carrier above both.
        return _FAMILY_TOP.get(family, _TOP)
    return a if left_rank > right_rank else b


def resolve_observed_types(observed: Mapping[str, int] | Iterable[str]) -> str:
    """Join every carrier observed for one column into a single type.

    Accepts either the vote counts a connector accumulated or a bare iterable of
    carriers; the counts are ignored on purpose, because *how often* a value
    appeared has no bearing on whether the column must hold it.

    Returns ``""`` when nothing was observed, so a null-only column stays
    unknown instead of inventing a carrier.
    """
    if isinstance(observed, Mapping):
        names = [str(k) for k, count in observed.items() if k and count]
    else:
        names = [str(k) for k in observed if k]
    resolved = ""
    for name in names:
        resolved = join_logical_types(resolved, name)
    return resolved


# Signed 64-bit bound. A wider integral value is an exact decimal, not a float.
_BIGINT_MAX = 9223372036854775807

#: Families a document number vote may replace a string-inferred carrier with.
_NUMBER_FAMILIES: Final[frozenset[str]] = frozenset({"INTEGER", "DECIMAL", "FLOAT"})


def _float_spells_decimal(value: Decimal) -> bool:
    """True when ``float(value)``'s shortest spelling is ``value`` itself.

    The same test ``json_loads_exact`` uses before it demotes a JSON number
    to a float. ``1.5`` and ``0.14285714285714285`` pass. ``99999999999.999999``
    does not — that number is an exact decimal, and a double would change it.
    """
    try:
        as_float = float(value)
    except (OverflowError, ValueError):
        return False
    if not math.isfinite(as_float):
        return False
    try:
        return Decimal(repr(as_float)) == value
    except (InvalidOperation, Overflow, ValueError):
        return False


def observed_number_carrier(value: Any) -> str | None:
    """Carrier of one document or key-value number, or ``None`` if it is not one.

    A non-integral JSON number, and a DynamoDB ``N`` whose shortest float
    spelling is the number itself, is ``FLOAT``. A fixed-scale ``DECIMAL``
    cannot hold the decimal expansion of that binary64 value, so the writer
    quarantines a row ``DOUBLE`` would have kept (DW-D451).

    An integral value that was written with a scale (``1000.00``) stays
    ``DECIMAL``: calling it an integer or a float drops the scale. A fraction
    binary64 cannot spell stays ``DECIMAL`` too, so the existing scale-loss
    rule can quarantine it with a reason instead of rounding it through float.
    Booleans are not numbers here — callers classify them themselves.
    """
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        if abs(value) <= _BIGINT_MAX:
            return "INTEGER"
        return "DECIMAL"
    if isinstance(value, float):
        if not math.isfinite(value):
            return "FLOAT"
        if value.is_integer() and abs(int(value)) <= _BIGINT_MAX:
            return "INTEGER"
        return "FLOAT"
    if isinstance(value, Decimal):
        if not value.is_finite():
            return None
        exponent = value.as_tuple().exponent
        scaled = isinstance(exponent, int) and exponent < 0
        try:
            integral = value == value.to_integral_value()
        except (InvalidOperation, Overflow, ValueError):
            return "DECIMAL"
        if integral and not scaled:
            if abs(value) <= Decimal(_BIGINT_MAX):
                return "INTEGER"
            return "DECIMAL"
        if integral and scaled:
            return "DECIMAL"
        if _float_spells_decimal(value):
            return "FLOAT"
        return "DECIMAL"
    return None


def document_field_carriers(records: list[Any]) -> dict[str, str]:
    """Join the numeric carriers actually present on each field.

    A field that also holds a non-number is left out: string inference owns
    mixed columns. Nulls do not vote.
    """
    votes: dict[str, dict[str, int]] = {}
    blocked: set[str] = set()
    for record in records:
        if not isinstance(record, dict):
            continue
        for key, value in record.items():
            name = str(key)
            if value is None or name in blocked:
                continue
            carrier = observed_number_carrier(value)
            if carrier is None:
                blocked.add(name)
                votes.pop(name, None)
                continue
            bucket = votes.setdefault(name, {})
            bucket[carrier] = bucket.get(carrier, 0) + 1
    out: dict[str, str] = {}
    for name, counts in votes.items():
        resolved = resolve_observed_types(counts)
        if resolved:
            out[name] = resolved
    return out


def apply_document_number_carriers(
    schema: Mapping[str, str] | None,
    native: Mapping[str, str] | None,
) -> dict[str, str]:
    """Prefer an observed number over the carrier its decimal text inferred.

    String inference reads ``0.14285714285714285`` as a fixed decimal. The
    value was a float. ``FLOAT`` replaces that decimal; an observed integer
    or exact decimal replaces it too. Text, dates and JSON are left alone.
    """
    out = {str(k): str(v) for k, v in (schema or {}).items()}
    for name, carrier in (native or {}).items():
        token = canonical_logical(str(carrier).split("(", 1)[0])
        if token not in _NUMBER_FAMILIES:
            continue
        out[str(name)] = "FLOAT" if token == "FLOAT" else str(carrier)
    return out
