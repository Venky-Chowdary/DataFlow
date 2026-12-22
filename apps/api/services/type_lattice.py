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
``BOOLEAN < INTEGER < FLOAT``, and ``DECIMAL`` does not widen to ``FLOAT``.
    Booleans are 0/1. An integer inside ±2^53 fits in a double, so a float
    beside it is FLOAT. An exact decimal (a written scale, a fraction a
    double cannot spell, an integer past ±2^53) does not: joining it with a
    float stays DECIMAL, sized to the exact literals and to each float's
    shortest round-trip spelling (BR-05, BR-06). If that does not fit a
    portable DECIMAL the column is TEXT and the cells keep the source
    spelling. A float that can be spelled that way is never quarantined.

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

    # BR-05 / BR-06: an exact DECIMAL is not widened to FLOAT. A double would
    # round 1000.00, 1.10, or an integer past ±2^53.
    if {a, b} == {"DECIMAL", "FLOAT"}:
        return "DECIMAL"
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


# IEEE-754 binary64 is exact for integers in this closed range. Past it, a
# float silently rounds (BR-05).
_FLOAT_EXACT_INT = 1 << 53
# Every bounded SQL decimal Datawrap creates accepts this much. Past it the
# column is text, not a float (BR-05).
_PORTABLE_DECIMAL_PRECISION = 38
_PORTABLE_DECIMAL_SCALE = 30


def _written_decimal(value: Any) -> Decimal | None:
    """The decimal the source wrote, including a JSON literal's trailing zeros."""
    literal = getattr(value, "literal", None)
    if isinstance(literal, str):
        try:
            return Decimal(literal)
        except (InvalidOperation, ValueError):
            return None
    if type(value).__name__ == "Decimal128":
        try:
            dec = value.to_decimal()
        except (InvalidOperation, ValueError, AttributeError):
            return None
        return dec if isinstance(dec, Decimal) and dec.is_finite() else None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float) and math.isfinite(value):
        return Decimal(repr(value))
    return None


def _fixed_scale(value: Decimal) -> bool:
    """True when the source wrote a scale that a double would drop (BR-06).

    ``1.10`` and ``2000.50`` and ``1000.00`` count. ``0.0`` and ``3.0`` do
    not: that is how JSON spells a whole float, and a later ``2.5`` must
    still land.
    """
    exponent = value.as_tuple().exponent
    digits = value.as_tuple().digits
    if not (isinstance(exponent, int) and exponent < 0 and digits and digits[-1] == 0):
        return False
    if _fractional(value):
        return True
    return -exponent >= 2


def _fractional(value: Decimal) -> bool:
    try:
        return value != value.to_integral_value()
    except (InvalidOperation, Overflow, ValueError):
        return True


def decimal_is_exact_only(value: Decimal) -> bool:
    """True when putting this decimal through a double would drop digits or scale.

    BR-05 / BR-06. A written scale (``1000.00``, ``1.10``, ``2000.50``), a
    fraction a double cannot spell, and an integer past ±2^53 are exact.
    ``1.5`` and ``0.14285714285714285`` are not: a double spells them back.
    """
    if not value.is_finite():
        return False
    if _fixed_scale(value):
        return True
    exponent = value.as_tuple().exponent
    if isinstance(exponent, int) and exponent >= 0:
        return abs(value) > Decimal(_FLOAT_EXACT_INT)
    return not _float_spells_decimal(value)


def observed_number_carrier(value: Any) -> str | None:
    """Carrier of one document or key-value number, or ``None`` if it is not one.

    A Python float votes FLOAT even when it is whole (``3.0``). A sample of
    whole floats must not become BIGINT and then refuse ``2.5`` (BR-05).
    A DynamoDB ``N`` or JSON literal with a written scale stays DECIMAL.
    Booleans are not numbers here — callers classify them themselves.
    """
    if isinstance(value, bool) or value is None:
        return None
    if type(value).__name__ in {"Decimal128", "DynamoN"}:
        # Declared exact decimals. ``1.5`` is not a float because a double
        # can spell it (BR-05). This check is before ``.literal`` recursion,
        # which would otherwise classify the token as a plain Decimal.
        return "DECIMAL" if _written_decimal(value) is not None else None
    literal = getattr(value, "literal", None)
    if isinstance(literal, str):
        try:
            return observed_number_carrier(Decimal(literal))
        except (InvalidOperation, ValueError):
            return None
    if isinstance(value, float):
        # NaN and Infinity are float values. The write path quarantines them
        # on engines whose binary float cannot store them.
        return "FLOAT"
    if isinstance(value, int):
        if abs(value) <= _FLOAT_EXACT_INT:
            return "INTEGER"
        return "DECIMAL"
    if isinstance(value, Decimal):
        if not value.is_finite():
            return "FLOAT"
        if decimal_is_exact_only(value):
            return "DECIMAL"
        if _fractional(value):
            return "FLOAT"
        if abs(value) <= Decimal(_FLOAT_EXACT_INT):
            return "INTEGER"
        return "DECIMAL"
    return None


TEXT_OVERFLOW_NOTE = (
    "exact numbers do not fit a portable DECIMAL — TEXT, not a silent float (BR-05)"
)
# Same majority Mongo uses for a typed field with outliers (_MONGO_TYPED_MAJORITY).
BOOL_NUMBER_MAJORITY = 0.85
BOOL_QUARANTINE_NOTE = (
    "boolean cells beside numbers — sized DECIMAL; boolean rows quarantine (BR-05)"
)
BOOL_TEXT_NOTE = (
    "boolean cells are below the 85% number majority — TEXT, so every value "
    "is held rather than quarantined (BR-05)"
)


def bool_mix_decision(number_count: int, bool_count: int) -> tuple[str, str] | None:
    """How a numbers-plus-booleans column is typed. ``None`` if there are no booleans.

    Numbers at least 85% of the non-null cells keep the sized DECIMAL and the
    booleans quarantine. Below that, TEXT holds both.
    """
    if bool_count <= 0 or number_count <= 0:
        return None
    share = number_count / (number_count + bool_count)
    if share >= BOOL_NUMBER_MAJORITY:
        return "DECIMAL", BOOL_QUARANTINE_NOTE
    return "TEXT", BOOL_TEXT_NOTE


class NumericEnvelope:
    """The one place a mixed exact-decimal and float column is sized.

    The DECIMAL has to hold every exact literal and every float's shortest
    round-trip spelling. Past precision 38 or scale 30 the column is TEXT
    and the cells keep the source spelling (BR-05, BR-06).
    """

    def __init__(self) -> None:
        self.max_int = 0
        self.max_scale = 0
        self.exact = False
        self.floatish = False
        self.integer = False
        self.seen = False

    def absorb(self, value: Any, *, json_numbers: bool = True) -> None:
        if value is None or isinstance(value, bool):
            return
        if isinstance(value, float) and not isinstance(getattr(value, "literal", None), str):
            if not math.isfinite(value):
                return
            self.seen = True
            self.floatish = True
            self._grow(_written_decimal(value))
            return
        dec = _written_decimal(value)
        if dec is None:
            return
        self.seen = True
        self._grow(dec)
        # Decimal128, and a Decimal that still carries the source token, are
        # exact even when a double spells the same digits. A Python float and
        # a float-spellable plain Decimal are not.
        if type(value).__name__ in {"Decimal128", "DynamoN"} or (
            isinstance(value, Decimal) and isinstance(getattr(value, "literal", None), str)
            and not isinstance(value, float)
        ):
            self.exact = True
            return
        if decimal_is_exact_only(dec) or (not json_numbers and not _long_float_spelling(dec)):
            if _fractional(dec) or _fixed_scale(dec) or abs(dec) > Decimal(_FLOAT_EXACT_INT):
                self.exact = True
            else:
                self.integer = True
            return
        if _fractional(dec):
            self.floatish = True
        else:
            self.integer = True

    def merge(self, other: "NumericEnvelope") -> "NumericEnvelope":
        self.max_int = max(self.max_int, other.max_int)
        self.max_scale = max(self.max_scale, other.max_scale)
        self.exact = self.exact or other.exact
        self.floatish = self.floatish or other.floatish
        self.integer = self.integer or other.integer
        self.seen = self.seen or other.seen
        return self

    def _grow(self, dec: Decimal | None) -> None:
        if dec is None:
            return
        from services.decimal_observe import cell_int_digits_and_scale

        digits, scale = cell_int_digits_and_scale(dec)
        self.max_int = max(self.max_int, digits)
        self.max_scale = max(self.max_scale, scale)

    def overflows(self) -> bool:
        return (
            self.max_scale > _PORTABLE_DECIMAL_SCALE
            or self.max_int + self.max_scale > _PORTABLE_DECIMAL_PRECISION
        )

    def carrier(self) -> str:
        if not self.seen:
            return ""
        if self.exact and self.overflows():
            return "TEXT"
        if self.exact:
            precision = max(1, self.max_int + self.max_scale)
            return f"DECIMAL({precision},{self.max_scale})"
        if self.floatish:
            return "FLOAT"
        if self.integer:
            return "INTEGER"
        return ""

    def note(self) -> str | None:
        if self.carrier() == "TEXT":
            return TEXT_OVERFLOW_NOTE
        return None

    def to_dict(self) -> dict[str, Any]:
        return {
            "max_int": self.max_int,
            "max_scale": self.max_scale,
            "exact": self.exact,
            "floatish": self.floatish,
            "integer": self.integer,
            "seen": self.seen,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any] | None) -> "NumericEnvelope":
        env = cls()
        if not raw:
            return env
        env.max_int = int(raw.get("max_int") or 0)
        env.max_scale = int(raw.get("max_scale") or 0)
        env.exact = bool(raw.get("exact"))
        env.floatish = bool(raw.get("floatish"))
        env.integer = bool(raw.get("integer"))
        env.seen = bool(raw.get("seen"))
        return env


def envelope_for(values: list[Any], *, json_numbers: bool = True) -> NumericEnvelope:
    env = NumericEnvelope()
    for value in values:
        env.absorb(value, json_numbers=json_numbers)
    return env


def decimal_envelope(values: list[Any]) -> str:
    """``DECIMAL(p,s)`` holding every finite value, or ``TEXT`` when none fits."""
    env = envelope_for(values)
    if not env.exact:
        # Callers that only want the sized decimal still see TEXT past the cap.
        if env.overflows() and env.seen:
            return "TEXT"
        if not env.seen:
            return "DECIMAL"
    return env.carrier() or "DECIMAL"


def resolve_document_numbers(values: list[Any], *, json_numbers: bool = True) -> str:
    """One carrier for every number in ``values``.

    Any exact-only value (written scale, a fraction a double cannot spell, an
    integer past ±2^53) keeps the column DECIMAL sized to those values.
    Otherwise a float — including a whole Python ``3.0`` — is FLOAT.
    ``json_numbers=False`` is CSV text: a short decimal such as ``1.5`` stays
    exact, and only a 15-digit float spelling is FLOAT (D161).
    """
    return envelope_for(values, json_numbers=json_numbers).carrier()


def _long_float_spelling(value: Decimal) -> bool:
    """A decimal text long enough to be a double's spelling, not a short price."""
    if not _float_spells_decimal(value) or _fixed_scale(value):
        return False
    from services.decimal_observe import significant_digit_count

    return significant_digit_count(value) >= 15


def classify_numeric_texts(samples: list[str], *, json_numbers: bool = False) -> str:
    """``resolve_document_numbers`` for decimal text. One helper for both paths."""
    values: list[Decimal] = []
    for sample in samples:
        text = str(sample).strip()
        if not text:
            continue
        try:
            values.append(Decimal(text))
        except (InvalidOperation, ValueError):
            return ""
    if not values:
        return ""
    return resolve_document_numbers(values, json_numbers=json_numbers)


def document_field_carriers(records: list[Any]) -> dict[str, str]:
    """Join the numeric carriers actually present on each field.

    A field that also holds a non-number is left out: string inference owns
    mixed columns. Nulls do not vote. An exact-only value keeps DECIMAL
    (BR-05, BR-06); it is not joined up to FLOAT.
    """
    seen: dict[str, list[Any]] = {}
    blocked: set[str] = set()
    for record in records:
        if not isinstance(record, dict):
            continue
        for key, value in record.items():
            name = str(key)
            if value is None or name in blocked:
                continue
            if observed_number_carrier(value) is None:
                blocked.add(name)
                seen.pop(name, None)
                continue
            seen.setdefault(name, []).append(value)
    out: dict[str, str] = {}
    for name, values in seen.items():
        resolved = resolve_document_numbers(values)
        if resolved:
            out[name] = resolved
    return out


def document_field_notes(records: list[Any]) -> dict[str, str]:
    """Warning when a field is TEXT because no portable DECIMAL holds it.

    Same sentence ``infer_column`` records. Qdrant, DynamoDB and Redis attach
    it to the batch so the plan can show it.
    """
    notes: dict[str, str] = {}
    seen: dict[str, list[Any]] = {}
    for record in records:
        if not isinstance(record, dict):
            continue
        for key, value in record.items():
            if value is None or observed_number_carrier(value) is None:
                continue
            seen.setdefault(str(key), []).append(value)
    for name, values in seen.items():
        note = envelope_for(values).note()
        if note:
            notes[name] = note
    return notes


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
