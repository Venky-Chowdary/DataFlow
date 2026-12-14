"""Execute Decision Artifact gate (Phase C11).

Refuse write when an operator-supplied artifact hash does not match the
kernel-stamped artifact for the current Map/DDL. Programmatic
``skip_preflight`` callers may omit a prior Validate stamp — the gate builds
an inline artifact (same pattern as DDL identity inline stamp).
"""

from __future__ import annotations

import logging
import re
from collections import Counter
from typing import Any, Callable, Mapping

from services.decision_kernel.ddl import approved_mapping_ddl_fingerprint
from contextlib import nullcontext

from services.decision_kernel.additive_source import (
    additive_source_candidates,
    dest_fingerprint_before_propagation,
    propagated_dest_columns,
)
from services.decision_kernel.legacy_rules import legacy_plan_rules
from services.decision_kernel.mapping_value_contract import mapping_value_hash
from services.decision_kernel.models import (
    AssignmentStrategy,
    CanonicalType,
    ColumnSpec,
    ConversionDecision,
    DecisionArtifact,
    DdlPlan,
    MappingDecision,
    ProofPlan,
    build_decision_artifact,
    decision_artifact_from_dict,
    decision_key_columns,
    decision_stamps_match,
    same_structural_decision,
    stamp_format,
    stamp_is_previous_release_format,
    stamp_key_refusal,
    stamp_refusal,
)
from services.decision_kernel.conversion import ConversionClass, classify_mapping
from services.decision_kernel.risk import risk_level_for_conversion
from services.mapping_constraints import is_intentional_omit, write_mappings
from services.shape_contract import (
    SHAPE_CREATE_NEW,
    SHAPE_PENDING,
    SHAPE_UNKNOWN,
    classify_dest_exists_shape,
)

logger = logging.getLogger(__name__)


def _norm_col(name: str) -> str:
    return re.sub(r"[\s-]+", "_", str(name or "").strip().lower())


def _canonical_from_type_stamp(stamp: str) -> CanonicalType:
    from services.decision_kernel.types import normalize_logical_type
    from services.type_system import integer_bit_width

    logical = normalize_logical_type(stamp) or "string"
    width = integer_bit_width(stamp)
    return CanonicalType(logical=logical, native=str(stamp or ""), bit_width=width)


def build_artifact_from_mappings(
    mappings: list[dict[str, Any]] | None,
    *,
    dest_db: str = "",
    source_db: str = "",
    tenant_id: str = "",
    route_id: str = "",
    source_fingerprint: str = "",
    dest_fingerprint: str = "",
    sync_mode: str = "full_refresh_overwrite",
    error_policy: str = "quarantine",
    artifact_id: str | None = None,
    created_at: str | None = None,
) -> DecisionArtifact:
    """Build a DecisionArtifact from Map rows (kernel invent + ConversionClass)."""
    from services.connector_capability_registry import capability_profile_hash
    from services.decision_kernel.types import materialize_dest_ddl

    maps = [m for m in (mappings or []) if isinstance(m, dict)]
    src_cols: list[ColumnSpec] = []
    dst_cols: list[ColumnSpec] = []
    map_decisions: list[MappingDecision] = []
    column_ddl: dict[str, str] = {}

    for m in maps:
        if is_intentional_omit(m):
            continue
        src = str(m.get("source") or "").strip()
        tgt = str(m.get("target") or "").strip()
        if not src:
            continue
        src_type = str(
            m.get("source_type") or m.get("inferred_type") or m.get("type") or ""
        )
        tgt_type = str(m.get("target_type") or m.get("dest_type") or "")
        if src_type:
            src_cols.append(ColumnSpec(name=src, canonical=_canonical_from_type_stamp(src_type)))
        wire = ""
        if tgt and tgt_type:
            wire = str(
                materialize_dest_ddl(dest_db, tgt_type, source_type=src_type) or tgt_type
            )
            column_ddl[tgt] = wire
            dst_cols.append(
                ColumnSpec(name=tgt, canonical=_canonical_from_type_stamp(wire or tgt_type))
            )
        conv = classify_mapping(
            m,
            declared_source_type=src_type,
            declared_target_type=tgt_type,
            destination_db_type=dest_db,
        )
        try:
            cclass = ConversionClass(str(conv["conversion_class"]))
        except ValueError:
            cclass = ConversionClass.NEEDS_MANUAL_MAPPING
        create_new = bool(m.get("create_new") or m.get("createNew"))
        strategy = AssignmentStrategy.OPERATOR_SUPPLIED
        if create_new:
            strategy = AssignmentStrategy.CREATE_NEW
        elif not tgt:
            strategy = AssignmentStrategy.UNASSIGNED
        map_decisions.append(
            MappingDecision(
                source=src,
                target=tgt or None,
                confidence=float(m.get("confidence") or 0.0),
                assignment_strategy=strategy,
                conversion=ConversionDecision(
                    conversion_class=cclass,
                    risk_level=risk_level_for_conversion(conv),
                    lossy=bool(conv.get("lossy")),
                    recommended_action=(
                        "mint_risk_contract"
                        if conv.get("requires_risk_contract")
                        else "proceed"
                    ),
                    reason=str(conv.get("reason") or ""),
                ),
                create_new=create_new,
                omitted=False,
                is_primary_key=bool(
                    m.get("is_primary_key")
                    or m.get("primary_key")
                    or m.get("identity")
                    or m.get("is_identity")
                ),
            )
        )

    from services.conversion_contract import carry_stream_maps

    ddl_hash = approved_mapping_ddl_fingerprint(  # each stream's own rows too (F1c)
        carry_stream_maps(maps, mappings), dest_db=dest_db)
    src_engine = (source_db or "").strip().lower()
    dst_engine = (dest_db or "").strip().lower()
    return build_decision_artifact(
        tenant_id=tenant_id or "anonymous",
        route_id=route_id or f"execute:{dst_engine or 'unknown'}",
        # Empty is honest (file inference / unprobed). Do not substitute
        # the literal "map" — that hid source DDL drift after Validate.
        source_fingerprint=(source_fingerprint or "").strip(),
        # Empty is honest (create-new / overwrite / unprobed). Do not
        # substitute the engine name — that hid dest-exists DDL drift.
        dest_fingerprint=(dest_fingerprint or "").strip(),
        source_columns=src_cols,
        dest_columns=dst_cols,
        mappings=map_decisions,
        ddl=DdlPlan(
            ddl_identity_hash=ddl_hash,
            column_ddl=column_ddl,
            dialect=dst_engine,
        ),
        proof=ProofPlan(),
        sync_mode=sync_mode,
        error_policy=error_policy,
        # Phase F7 — Decision Artifact consumes capability profile hashes (SSOT).
        capability_source_hash=capability_profile_hash(src_engine) if src_engine else "",
        capability_dest_hash=capability_profile_hash(dst_engine) if dst_engine else "",
        mapping_value_hash=mapping_value_hash(mappings),
        artifact_id=artifact_id,
        created_at=created_at,
    )


_INT_DISPLAY_WIDTH = re.compile(
    r"^(TINYINT|SMALLINT|MEDIUMINT|INT|INTEGER|BIGINT)\s*\(\s*\d+\s*\)$",
    re.I,
)


def _ddl_compare_token(type_sql: str) -> str:
    """Physical DDL token for planned-vs-live equality.

    Case, charset, and MySQL integer display widths are spelling. Width and
    scale of character and decimal types stay, so VARCHAR(40) is not VARCHAR(80).
    """
    text = re.sub(r"\s+", " ", str(type_sql or "").strip())
    text = re.sub(
        r"\s+(?:CHARACTER\s+SET|CHARSET|COLLATE)\s+\S+",
        "",
        text,
        flags=re.I,
    )
    text = text.upper().strip()
    # UNSIGNED is a different carrier. bigint(20) unsigned is not BIGINT.
    unsigned = bool(re.search(r"\bUNSIGNED\b", text))
    text = re.sub(r"\bUNSIGNED\b", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    # MySQL's BOOLEAN is tinyint(1) (the same column). BIT(1) is a different
    # column, and PostgreSQL's json is not jsonb: neither is folded (review 2
    # item 9). tinyint(1) unsigned is not that boolean spelling.
    if not unsigned and (
        re.fullmatch(r"TINYINT\s*\(\s*1\s*\)", text) or text in {"BOOLEAN", "BOOL"}
    ):
        return "BOOLEAN"
    shown = _INT_DISPLAY_WIDTH.match(text)
    if shown:
        base = shown.group(1).upper()
        token = "INT" if base in {"INTEGER", "INT4"} else ("BIGINT" if base == "INT8" else base)
        return f"{token} UNSIGNED" if unsigned else token
    head, sep, rest = text.partition("(")
    head = {
        "NUMERIC": "DECIMAL",
        "NUMBER": "DECIMAL",
        "CHARACTER VARYING": "VARCHAR",
        "CHAR VARYING": "VARCHAR",
        "INTEGER": "INT",
        "INT4": "INT",
        "INT8": "BIGINT",
        "BOOL": "BOOLEAN",
        "CHARACTER": "CHAR",
    }.get(head.strip(), head.strip())
    if head in {"TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT"}:
        token = head
    else:
        token = f"{head}({rest}" if sep else head
    return f"{token} UNSIGNED" if unsigned else token


def _legacy_plan_holds(
    legacy: DecisionArtifact,
    current: DecisionArtifact,
    live_column_types: Mapping[str, str] | None,
    destination_table_exists: bool | None,
) -> bool:
    """A previous-release stamp still runs unless the live table really drifted.

    Where the two releases plan a different DDL for the same mapping, an
    existing destination keeps the type it has (no ALTER, no refusal) when
    that type is either release's plan. A column holding neither is drift.
    Without a live table (create-new) the new release's DDL is created.
    """
    if destination_table_exists is not True or not live_column_types:
        return True
    live = {str(k).strip().lower(): _ddl_compare_token(v) for k, v in live_column_types.items()}
    now = dict(current.ddl.column_ddl or {})
    for name, old_type in dict(legacy.ddl.column_ddl or {}).items():
        new_type = now.get(name, old_type)
        if str(old_type).strip().upper() == str(new_type).strip().upper():
            continue
        have = live.get(str(name).strip().lower())
        if have is not None and have not in {_ddl_compare_token(old_type), _ddl_compare_token(new_type)}:
            return False
    return True


def _datawrap_owned_columns(sync_mode: str = "", *, surrogate_approved: bool = False) -> frozenset[str]:
    """Columns Datawrap itself adds to a table this plan writes (never a Map target).

    Only the ones the plan's own mode adds (review 2 item 9): the SCD2 history
    columns for scd2, the soft-delete columns for mirror, the ``_dw_row_id``
    surrogate only when this run's DDL approval let the writer add it.
    """
    from services.dest_require_primary_key import SURROGATE_KEY_COLUMN
    from services.mirror_engine import SOFT_DELETE_AT_COLUMN, SOFT_DELETE_COLUMN
    from services.scd2_engine import SCD2_COLUMNS
    from services.sync_cursor import normalize_sync_mode

    mode = normalize_sync_mode(str(sync_mode or ""), default="")
    owned: list[str] = []
    if mode == "scd2":
        owned.extend(SCD2_COLUMNS)
    if mode == "mirror":
        owned.extend((SOFT_DELETE_COLUMN, SOFT_DELETE_AT_COLUMN))
    if surrogate_approved:
        owned.append(SURROGATE_KEY_COLUMN)
    return frozenset(c.lower() for c in owned)


def _carrier_tokens(planned: str, dest_db: str) -> frozenset[str]:
    """Every token the column ``planned`` (destination DDL) introspects as.

    ``catalog_read_backs`` is the dialect's own canonicaliser: introspection
    reports a logical spelling, not the CREATE spelling (``DATETIME(6)`` reads
    back as ``TIMESTAMP_NTZ(6)``, ``decimal(10, 2)`` as ``DECIMAL(10,2)``,
    ``tinyint(1)`` as ``BOOLEAN``); widths and scales stay. The
    CHARACTER SET and COLLATE clauses are taken off here and judged by
    :func:`_same_carrier` (``carrier_equality``): MySQL read a collated
    ``VARCHAR(10) COLLATE utf8mb4_bin`` back as ``TEXT``, so Datawrap's own
    column looked like dest drift (DW-D344), and dropping the clause outright
    let a latin1 or case-folding column pass as the plan (PR #448 review).
    """
    from services.decision_kernel.carrier_equality import split_text_attributes

    base = split_text_attributes(planned).base
    raw = _ddl_compare_token(base)
    if not dest_db or not base.strip():
        return frozenset({raw})
    tokens = {
        _ddl_compare_token(split_text_attributes(back).base)
        for back in _introspected_spellings(dest_db, base, catalog_defaults=True)
    }
    # The planned spelling counts as itself only where the catalog reads it
    # back unchanged. Elsewhere introspection spells another column so
    # (Oracle's DATE introspects as ``TIMESTAMP``, the plan's TIMESTAMP as
    # ``TIMESTAMP_NTZ``): matching the raw spelling would pass that one.
    if not tokens or raw in tokens:
        tokens.add(raw)
    return frozenset(tokens)


def _same_carrier(planned: str, live: str, dest_db: str) -> bool:
    """Same base type, and the live column keeps the plan's charset and equality.

    An introspected ``live`` spelling is never read back through the catalog
    a second time (:func:`_live_tokens`): the read-back is not idempotent
    (MySQL reads its own ``TIMESTAMP_NTZ(6)`` as ``TIMESTAMPTZ``), so a
    re-read refused Datawrap's own ``DATETIME(6)`` and could match an
    outsider's column to the plan (PR #448 round-3 review HIGH 1, MED 3).
    """
    from services.decision_kernel.carrier_equality import text_attributes_match

    return bool(_live_tokens(live, dest_db) & _carrier_tokens(planned, dest_db)) and (
        text_attributes_match(planned, live, dest_db)
    )


def _live_tokens(live: str, dest_db: str) -> frozenset[str]:
    """The tokens a live column map entry can stand for.

    A live map speaks either introspection's logical spelling (compared as
    spelled) or the catalog's own DDL spelling (``timestamp with time zone``,
    ``numeric(10, 2)``), which reads back once. Only a spelling the engine
    itself can declare is read back: MySQL has no ``TIMESTAMP_NTZ``, so its
    introspected ``TIMESTAMP_NTZ(6)`` is never re-read as ``TIMESTAMPTZ``.
    """
    from services.decision_kernel.carrier_equality import split_text_attributes

    base = split_text_attributes(live).base
    tokens = {_ddl_compare_token(base)}
    if dest_db and base.strip():
        from connectors.schema_drift import _dialect_type_vocabulary

        name = re.split(r"\(", base, maxsplit=1)[0].strip().upper()
        vocabulary = _dialect_type_vocabulary((dest_db or "").strip().lower())
        if (name in vocabulary or name.split(" ", 1)[0] in vocabulary) and not (
            _bare_oracle_timestamp(base, dest_db)
        ):
            tokens.update(
                _ddl_compare_token(split_text_attributes(back).base)
                for back in _introspected_spellings(dest_db, base, catalog_defaults=False)
            )
    return frozenset(tokens)


def _bare_oracle_timestamp(type_sql: str, dest_db: str) -> bool:
    """An Oracle ``TIMESTAMP`` with no scale: only a DATE introspects so.

    Oracle introspection always stitches DATA_SCALE onto a TIMESTAMP column
    (``TIMESTAMP_NTZ(6)``), so a bare live ``TIMESTAMP`` is a DATE, which
    drops fractional seconds (PR #448 round-4 review MED 2).
    """
    from services.dest_dialect_facts import _normalize_dest_db

    return _normalize_dest_db(dest_db) == "oracle" and (
        re.sub(r"\s+", " ", str(type_sql or "")).strip().upper() == "TIMESTAMP"
    )


def _introspected_spellings(
    dest_db: str, ddl: str, *, catalog_defaults: bool,
) -> tuple[str, ...]:
    """How introspection reports a column declared ``ddl`` on ``dest_db``.

    The catalog states what a bare declaration leaves implicit, and the
    introspection reader stitches it on, so that is what a live column reads
    as (PR #448 round-4 review): Oracle NUMBER(p) is NUMBER(p,0) and a bare
    TIMESTAMP carries scale 6; SQL Server's bare DATETIME2 / DATETIMEOFFSET /
    TIME are precision 7; Snowflake's bare TIMESTAMP_* are precision 9.
    ``catalog_defaults`` applies those defaults (a planned declaration); a
    live spelling is read as given. Snowflake keeps the precision the plain
    read-back drops, as its reader does with DATETIME_PRECISION.
    """
    from services.dest_dialect_facts import _normalize_dest_db
    from services.schema_introspect import catalog_read_backs

    db = _normalize_dest_db(dest_db)
    text = re.sub(r"\s+", " ", str(ddl or "")).strip()
    spellings: list[str] = []
    for declared in _with_catalog_defaults(db, text) if catalog_defaults else (text,):
        m = re.fullmatch(r"(?i)(TIMESTAMP(?:_NTZ|_LTZ|_TZ)?)\s*\(\s*(\d)\s*\)", declared)
        if db == "snowflake" and m:
            from services.schema_introspect import _sf_to_logical

            spellings.append(_sf_to_logical(m.group(1).upper(), datetime_precision=int(m.group(2))))
            continue
        spellings.extend(b for b in catalog_read_backs(dest_db, declared) if str(b or "").strip())
    return tuple(spellings)


def _with_catalog_defaults(db: str, text: str) -> tuple[str, ...]:
    """``text`` with the precision, scale or unit its engine's catalog reports for it."""
    if db == "oracle":
        from services.schema_introspect_enterprise import _oracle_apply_timestamp_scale

        m = re.fullmatch(r"(?i)NUMBER\s*\(\s*(\d+)\s*\)", text)
        if m:
            return (f"NUMBER({m.group(1)},0)",)
        m = re.fullmatch(r"(?i)(N?VARCHAR2|N?CHAR)\s*\(\s*(\d+)\s*\)", text)
        if m:
            # The length unit follows NLS_LENGTH_SEMANTICS, which the reader
            # then states (``VARCHAR(32 BYTE)``); either is the declared column.
            return (text, *(f"{m.group(1)}({m.group(2)} {unit})" for unit in ("BYTE", "CHAR")))
        return (_oracle_apply_timestamp_scale(text, 6),)
    if db == "sqlserver" and re.fullmatch(r"(?i)DATETIME2|DATETIMEOFFSET|TIME", text):
        return (f"{text}(7)",)
    if db == "snowflake" and re.fullmatch(r"(?i)TIMESTAMP(?:_NTZ|_LTZ|_TZ)?", text):
        return (f"{text}(9)",)
    return (text,)


#: Fractional-second precision and time-zone handling ride on the spelling's
#: engine, so a temporal source spelling never matches by its neutral token.
_TEMPORAL_TOKEN = re.compile(r"^(?:TIME|DATETIME|SMALLDATETIME)")


def _propagated_carrier_holds(
    source_type: str, live_type: str, dest_db: str, source_db: str = "",
) -> bool:
    """True when ``live_type`` is the column propagate creates for ``source_type``.

    Either spelling the add can take, in the same charset and equality
    (``carrier_equality``): the source's own type emitted verbatim, matched
    only by its dialect-neutral token (``INT4`` lands as ``INT``), or the
    create-new carrier Map invents for it, which is real destination DDL and
    so is read through the destination catalog (and may be widened). The
    source spelling is never read through the destination's catalog: its
    mappers do not know source spellings and fall back to TEXT (PR #448
    delta review D-1). A column of that name an outsider created, or retyped
    after the add, is not Datawrap's (PR #448 re-review MED 1).
    """
    if not str(source_type or "").strip() or not str(live_type or "").strip():
        return False
    from services.create_width_adopt import _decimal_digits, _is_widening
    from services.decision_kernel.carrier_equality import (
        split_text_attributes,
        text_attributes_match,
    )
    from services.decision_kernel.type_invent import create_new_mapping_target_type

    source_type, live_type = str(source_type), str(live_type)
    source_base = split_text_attributes(source_type).base
    have = _ddl_compare_token(split_text_attributes(live_type).base)
    # A bare NUMERIC means something different on each engine (unbounded on
    # PostgreSQL, DECIMAL(10,0) on MySQL): only the invented carrier speaks.
    # A bare TIMESTAMP_NTZ is DATETIME(6) as propagate creates it, not an
    # outsider's DATETIME (fsp 0) or a session-zone MySQL TIMESTAMP (round-3
    # review MED 2): temporal types match only through the carrier below.
    source_token = _ddl_compare_token(source_base)
    bare_decimal = _decimal_digits(source_base, "") is None
    if not bare_decimal and not _TEMPORAL_TOKEN.match(source_token) and (
        source_token == have
    ) and text_attributes_match(source_type, live_type, dest_db):
        return True
    invented = create_new_mapping_target_type(source_type, dest_db, source_db=source_db)
    if not invented:
        return False
    if _same_carrier(invented, live_type, dest_db):
        return True
    if not text_attributes_match(invented, live_type, dest_db):
        return False
    spellings = (invented, *_introspected_spellings(
        dest_db, split_text_attributes(invented).base, catalog_defaults=True,
    ))
    return any(_is_widening(want, live_type, dest_db) for want in spellings if want)


def planned_ddl_matches_live(
    planned: Mapping[str, str] | None,
    live: Mapping[str, str] | None,
    *,
    dest_db: str = "",
    owned_columns: frozenset[str] = frozenset(),
) -> bool:
    """True when the live table is exactly the DDL this plan would create.

    Same column set, same carrier. An added column or a widened VARCHAR is
    drift. A column Datawrap adds itself for this plan (``owned_columns``,
    from :func:`_datawrap_owned_columns`) is not, unless the plan maps it.
    Empty on either side is not a match.
    """
    if not planned or not live:
        return False
    want = {
        str(name).strip().lower(): str(typ)
        for name, typ in planned.items()
        if str(name).strip()
    }
    owned = owned_columns
    have = {
        str(name).strip().lower(): str(typ)
        for name, typ in live.items()
        if str(name).strip() and (str(name).strip().lower() not in owned
                                  or str(name).strip().lower() in want)
    }
    if not want or set(want) != set(have):
        return False
    return all(_same_carrier(want[name], have[name], dest_db) for name in want)


def live_widened_columns(
    planned: Mapping[str, str] | None,
    live: Mapping[str, str] | None,
    *,
    dest_db: str = "",
    owned_columns: frozenset[str] = frozenset(),
) -> set[str] | None:
    """The planned columns the live table holds wider, or None if it differs otherwise.

    Same column set as :func:`planned_ddl_matches_live`; each column is the
    planned type or a lossless widening of it in the same type family
    (``VARCHAR(40)`` live ``VARCHAR(80)``). A narrowing, another type or an
    extra column is None.
    """
    if not planned or not live:
        return None
    want = {str(n).strip().lower(): str(t) for n, t in planned.items() if str(n).strip()}
    have = {
        str(n).strip().lower(): str(t) for n, t in live.items()
        if str(n).strip() and (str(n).strip().lower() not in owned_columns
                               or str(n).strip().lower() in want)
    }
    if not want or set(want) != set(have):
        return None
    from services.create_width_adopt import _is_widening

    widened: set[str] = set()
    from services.decision_kernel.carrier_equality import text_attributes_match

    for name, typ in want.items():
        if _same_carrier(typ, have[name], dest_db):
            continue
        # A wider column in another charset or collation is not this plan.
        if not text_attributes_match(typ, have[name], dest_db):
            return None
        if not _is_widening(typ, have[name], dest_db):
            return None
        widened.add(name)
    return widened


def _planned_create_still_holds(
    *,
    planned: dict[str, str],
    live_column_types: dict[str, str] | None,
    destination_table_exists: bool | None,
    mappings: list[dict[str, Any]] | None,
    dest_column_names: list[str] | None,
    source_column_names: list[str] | None,
    column_nullability: dict[str, bool] | None,
    column_defaults: dict[str, str] | None,
    identity_columns: list[str] | None,
    generated_columns: list[str] | None,
    schema_policy: str,
    dest_db: str = "",
    owned_columns: frozenset[str] = frozenset(),
) -> tuple[bool, str]:
    """(holds, shape_error). Shape error is a real contract break.

    Holds only when the destination exists and its columns are exactly the
    planned DDL. A type or column someone else changed does not hold.
    """
    if destination_table_exists is not True:
        return False, ""
    if not planned_ddl_matches_live(planned, live_column_types, dest_db=dest_db,
                                    owned_columns=owned_columns):
        return False, ""
    shape_err = dest_exists_shape_error(
        mappings=mappings,
        dest_column_names=dest_column_names or list((live_column_types or {}).keys()),
        source_column_names=source_column_names,
        column_nullability=column_nullability,
        column_defaults=column_defaults,
        identity_columns=identity_columns,
        generated_columns=generated_columns,
        schema_policy=schema_policy,
    )
    if shape_err:
        return False, shape_err
    return True, ""


def _sync_modes_same(left: str | None, right: str | None) -> bool:
    from services.sync_cursor import sync_modes_same_decision

    return bool(sync_modes_same_decision(left, right))


def _policy_propagates(schema_policy: str | None) -> bool:
    return str(schema_policy or "").strip().lower() in {"propagate_columns", "propagate_all"}


def dest_exists_shape_error(
    *,
    mappings: list[dict[str, Any]] | None,
    dest_column_names: list[str] | None,
    source_column_names: list[str] | None,
    column_nullability: dict[str, bool] | None = None,
    column_defaults: dict[str, str] | None = None,
    identity_columns: list[str] | None = None,
    generated_columns: list[str] | None = None,
    schema_policy: str = "",
) -> str:
    """Shape refusals after dest exists. Empty string means the Map still holds.

    ``propagate_columns`` adopts a new source column instead of parking the
    run on "extra source column(s) unaccounted" (DW-D344). Propagation off
    still parks. NOT NULL holes and false friends stay refusals either way.
    """
    maps = [m for m in (mappings or []) if isinstance(m, dict)]
    dests = [str(c) for c in (dest_column_names or []) if str(c).strip()]
    dest_l = {_norm_col(c) for c in dests}
    for m in write_mappings(maps):
        tgt = str(m.get("target") or "").strip()
        if tgt and _norm_col(tgt) not in dest_l:
            return (
                "Decision Artifact dest schema drifted since Validate — "
                "mapped column missing after dest exists. Re-run Validate before Execute."
            )
    sources = [str(c) for c in (source_column_names or []) if str(c).strip()] or [
        str(m.get("source") or "").strip()
        for m in maps
        if str(m.get("source") or "").strip()
    ]
    verdict = classify_dest_exists_shape(
        destination_table_exists=True,
        source_columns=sources,
        dest_columns=dests,
        mappings=maps,
        column_nullability=column_nullability,
        column_defaults=column_defaults,
        identity_columns=identity_columns,
        generated_columns=generated_columns,
    )
    shape = str(verdict.get("shape") or "")
    if shape in {SHAPE_CREATE_NEW, SHAPE_UNKNOWN, SHAPE_PENDING}:
        return (
            "Destination existence unproven — not treating as create-new. "
            "Reload destination schema before Execute."
        )
    unfilled = list(verdict.get("unfilled_required") or [])
    if unfilled:
        return (
            "Decision Artifact dest schema drifted since Validate — dest-only "
            f"NOT NULL without a mapping: {', '.join(unfilled[:6])}. Re-run Validate."
        )
    unaccounted = list(verdict.get("unaccounted_sources") or [])
    if unaccounted and not _policy_propagates(schema_policy):
        return (
            "Decision Artifact dest schema drifted since Validate — extra source "
            f"column(s) unaccounted: {', '.join(unaccounted[:6])}. Re-run Validate."
        )
    false_friends = list(verdict.get("false_friend_sources") or [])
    if false_friends:
        return (
            "Decision Artifact dest schema drifted since Validate — false-friend "
            f"column(s): {', '.join(false_friends[:6])}. Re-run Validate."
        )
    return ""


def create_new_validate_holds_after_dest_exists(
    *,
    mappings: list[dict[str, Any]] | None,
    dest_db: str,
    approved_content_hash: str,
    live_dest_fingerprint: str,
    source_fingerprint: str = "",
    source_db: str = "",
    source_connector_id: str = "",
    sync_mode: str = "",
    error_policy: str = "quarantine",
    destination_table_exists: bool | None = None,
    dest_column_names: list[str] | None = None,
    source_column_names: list[str] | None = None,
    column_nullability: dict[str, bool] | None = None,
    column_defaults: dict[str, str] | None = None,
    identity_columns: list[str] | None = None,
    generated_columns: list[str] | None = None,
    tenant_id: str = "",
    route_id: str = "",
    schema_policy: str = "",
    reference: DecisionArtifact | None = None,
    recorded_keys: Any = None,
    require_record: bool = False,
    additive_source_fingerprints: tuple[str, ...] = (),
) -> tuple[bool, str]:
    """True when a create-new Validate stamp remains the Map contract after dest exists.

    ``additive_source_fingerprints``: the source as it was before columns
    propagate adds (``additive_source``), proven by the caller.

    Dest appearing after the operator's first write is not dest schema drift and
    must not invent create-new. G13 (unaccounted source) and G14 (dest-only
    NOT NULL) still refuse. A real Map/DDL edit still refuses.
    """
    approved = (approved_content_hash or "").strip().lower()
    dest_fp = (live_dest_fingerprint or "").strip()
    dests = [str(c) for c in (dest_column_names or []) if str(c).strip()]
    if not approved or not dest_fp or destination_table_exists is not True or not dests:
        return False, ""
    maps = [m for m in (mappings or []) if isinstance(m, dict)]
    dest_engine = (dest_db or "").strip().lower()
    src_engine = (source_db or "").strip().lower()
    routes: list[str] = []
    for rid in (
        route_id,
        f"validate:{dest_engine or 'unknown'}",
        f"execute:{dest_engine or 'unknown'}",
    ):
        rid = str(rid or "").strip()
        if rid and rid not in routes:
            routes.append(rid)
    source_dbs = [src_engine]
    connector_id = (source_connector_id or "").strip().lower()
    if connector_id and connector_id not in source_dbs:
        # A prior Validate bug hashed source_db as the saved connector UUID.
        # Dest-exists hold must still rematch those stamps.
        source_dbs.append(connector_id)
    if "" not in source_dbs:
        source_dbs.append("")
    # Validate often stamps an empty source fingerprint (file inference, or
    # types that were not authoritative yet). Execute then hashes the live
    # catalog. Those are the same Map. A stamp taken on a real source
    # fingerprint still has to match that fingerprint — "" is an extra
    # candidate, not a substitute for a drifted one.
    source_fps: list[str] = []
    for fp in ((source_fingerprint or "").strip(), "", *additive_source_fingerprints):
        if fp not in source_fps:
            source_fps.append(fp)
    matched = False
    # Review Q1: a stamp the previous release minted for this unchanged Map is
    # matched under that release's type rules too.
    for legacy in (False, True):
        with legacy_plan_rules() if legacy else nullcontext():
            for rid in routes:
                for src in source_dbs:
                    for sfp in source_fps:
                        create_new = build_artifact_from_mappings(
                            maps,
                            dest_db=dest_engine,
                            source_db=src,
                            tenant_id=tenant_id or "anonymous",
                            route_id=rid,
                            source_fingerprint=sfp,
                            dest_fingerprint="",
                            sync_mode=sync_mode,
                            error_policy=error_policy,
                            artifact_id="da_inline",
                            created_at="1970-01-01T00:00:00+00:00",
                        )
                        if decision_stamps_match(
                            approved, create_new, previous_formats_only=legacy,
                            recorded_keys=recorded_keys, require_record=require_record,
                        ) or (
                            not legacy and reference is not None
                            and same_structural_decision(reference, create_new)
                        ):
                            matched = True
                            break
                    if matched:
                        break
                if matched:
                    break
        if matched:
            break
    if not matched:
        return False, ""
    shape_err = dest_exists_shape_error(
        mappings=maps,
        dest_column_names=dests,
        source_column_names=source_column_names,
        column_nullability=column_nullability,
        column_defaults=column_defaults,
        identity_columns=identity_columns,
        generated_columns=generated_columns,
        schema_policy=schema_policy,
    )
    if shape_err:
        return False, shape_err
    return True, ""


def enforce_decision_artifact(
    *,
    mappings: list[dict[str, Any]] | None,
    dest_db: str = "",
    approved_content_hash: str = "",
    artifact_payload: Mapping[str, Any] | None = None,
    skip_preflight: bool = False,
    sync_mode: str = "full_refresh_overwrite",
    error_policy: str = "quarantine",
    tenant_id: str = "",
    route_id: str = "",
    dest_fingerprint: str = "",
    source_fingerprint: str = "",
    source_db: str = "",
    source_connector_id: str = "",
    destination_table_exists: bool | None = None,
    dest_column_names: list[str] | None = None,
    source_column_names: list[str] | None = None,
    source_column_types: Mapping[str, str] | None = None,
    column_nullability: dict[str, bool] | None = None,
    column_defaults: dict[str, str] | None = None,
    identity_columns: list[str] | None = None,
    generated_columns: list[str] | None = None,
    approved_ddl_identity_hash: str = "",
    schema_policy: str = "",
    live_column_types: dict[str, str] | None = None,
    plan_created_destination: bool = False,
    surrogate_approved: bool = False,
    stamp_key_record: Callable[[str], frozenset[str] | None] | None = None,
) -> tuple[str | None, DecisionArtifact | None]:
    """Fail closed when Execute artifact authority is missing or drifts.

    Returns ``(error_message, artifact)``. ``artifact`` is set when the gate
    allows the write (inline stamp or verified match).

    A create-new Validate stamp (empty dest fingerprint) remains valid after
    dest exists when the Map contract still holds — dest appearing after the
    first write is not dest schema drift.
    """
    has_maps = bool(mappings)
    approved = (approved_content_hash or "").strip().lower()
    owned = _datawrap_owned_columns(sync_mode, surrogate_approved=surrogate_approved)

    # Execute always says where the key a key-blind stamp was taken over is
    # recorded; with no record such a stamp approves nothing (review 3, r2 item 2).
    require = stamp_key_record is not None
    looked_up: dict[str, frozenset[str] | None] = {}

    def _recorded(stamp: str) -> Callable[[], frozenset[str] | None]:
        """The key set recorded with ``stamp`` (review 3 item 1), read only when needed."""
        def read() -> frozenset[str] | None:
            if stamp_key_record is None or not stamp:
                return None
            if stamp not in looked_up:
                looked_up[stamp] = stamp_key_record(stamp)
            return looked_up[stamp]
        return read

    def _live_drifted(
        planned: Mapping[str, str] | None,
        *,
        allow_widening: bool = False,
        also_owned: frozenset[str] = frozenset(),
    ) -> bool:
        """The live table is not the DDL this create-new plan would make (review 3 item 2).

        Datawrap's own bookkeeping columns for this plan and the catalog's
        spelling of a planned type are not drift; a narrowed or changed type
        and any other extra column are. ``allow_widening`` (the stamp-only
        path, as before review 3): a live column wider in the same type family
        passes and is logged. ``also_owned``: source columns propagate already
        added to the destination (DW-D344).
        """
        if not (destination_table_exists is True and live_column_types and planned):
            return False
        mine = owned | also_owned
        if planned_ddl_matches_live(planned, live_column_types, dest_db=dest_db,
                                    owned_columns=mine):
            return False
        if not allow_widening:
            return True
        widened = live_widened_columns(planned, live_column_types, dest_db=dest_db,
                                       owned_columns=mine)
        if widened is None:
            return True
        logger.info("Decision Artifact: live columns wider than planned, in the same "
                    "type family (not drift): %s", ", ".join(sorted(widened)))
        return False

    drift_msg = ("Decision Artifact dest schema drifted since Validate — "
                 "re-run Validate before Execute.")

    def _dest_exists_hold(
        stamp: str,
        reference: DecisionArtifact | None = None,
        additive_fps: tuple[str, ...] = (),
    ) -> tuple[bool, str]:
        return create_new_validate_holds_after_dest_exists(
            mappings=mappings,
            dest_db=dest_db,
            approved_content_hash=stamp,
            reference=reference,
            live_dest_fingerprint=dest_fingerprint,
            source_fingerprint=source_fingerprint,
            source_db=source_db,
            source_connector_id=source_connector_id,
            sync_mode=sync_mode,
            error_policy=error_policy,
            destination_table_exists=destination_table_exists,
            dest_column_names=dest_column_names,
            source_column_names=source_column_names,
            column_nullability=column_nullability,
            column_defaults=column_defaults,
            identity_columns=identity_columns,
            generated_columns=generated_columns,
            tenant_id=tenant_id,
            route_id=route_id,
            schema_policy=schema_policy,
            recorded_keys=_recorded(stamp),
            require_record=require,
            additive_source_fingerprints=additive_fps,
        )

    additive_memo: list[list[tuple[str, frozenset[str]]]] = []

    def _additive() -> list[tuple[str, frozenset[str]]]:
        """The source before propagate's add, when that is the only source change (D344).

        Never without the live destination: the add is judged against the
        table it lands in (PR #448 review MED 3).
        """
        if not additive_memo:
            known = destination_table_exists is True and bool(live_column_types)
            additive_memo.append(additive_source_candidates(
                mappings=mappings,
                source_column_types=source_column_types,
                source_fingerprint=source_fingerprint,
                schema_policy=schema_policy,
                source_db=source_db,
            ) if known else [])
        return additive_memo[0]

    def _propagated(added: frozenset[str]) -> frozenset[str] | None:
        """The added columns already on the destination, each as propagate made it.

        None when one is not: a column of that name someone else created, or
        retyped after the add. Checked on every run, not only the first.
        """
        present = propagated_dest_columns(added, live_column_types)
        live = {str(k).strip().casefold(): str(v) for k, v in (live_column_types or {}).items()}
        src = {str(k).strip().casefold(): str(v) for k, v in (source_column_types or {}).items()}
        for col in present:
            if not _propagated_carrier_holds(src.get(col, ""), live.get(col, ""), dest_db,
                                             (source_db or "").strip().lower()):
                return None
        return present

    def _additive_refusal(planned: Mapping[str, str], propagated: frozenset[str]) -> str:
        """'' when the destination is still the plan, plus what propagate added."""
        if _live_drifted(planned, allow_widening=True, also_owned=propagated):
            return drift_msg
        return dest_exists_shape_error(
            mappings=mappings,
            dest_column_names=dest_column_names,
            source_column_names=source_column_names,
            column_nullability=column_nullability,
            column_defaults=column_defaults,
            identity_columns=identity_columns,
            generated_columns=generated_columns,
            schema_policy=schema_policy,
        )

    if artifact_payload:
        try:
            supplied = decision_artifact_from_dict(artifact_payload)
        except ValueError as exc:
            return (f"Decision Artifact refused: {exc}", None)
        dest_fp = (dest_fingerprint or "").strip()
        src_fp = (source_fingerprint or "").strip()
        current = build_artifact_from_mappings(
            mappings,
            dest_db=dest_db,
            tenant_id=tenant_id or supplied.tenant_id,
            route_id=route_id or supplied.route_id,
            source_fingerprint=src_fp,
            dest_fingerprint=dest_fp,
            sync_mode=sync_mode or supplied.sync_mode,
            error_policy=error_policy or supplied.error_policy,
            # Deterministic compare: rebuild without volatile ids
            artifact_id="da_compare",
            created_at="1970-01-01T00:00:00+00:00",
        )
        # Compare decision body (ddl + mappings conversion), not volatile ids.
        # Prefer explicit content_hash on the supplied artifact.
        if supplied.content_hash:
            # Recompute expected from supplied body (tamper check already in from_dict)
            # and require ddl identity + mapping conversion alignment with live maps.
            if (
                supplied.ddl.ddl_identity_hash != current.ddl.ddl_identity_hash
                and stamp_is_previous_release_format(supplied)
            ):
                # Review 2 item 7: a payload the previous release stamped is
                # rebuilt under its type rules (a stored Studio request
                # retried after the upgrade), like a schedule's stamp.
                with legacy_plan_rules():
                    legacy_current = build_artifact_from_mappings(
                        mappings, dest_db=dest_db, tenant_id=tenant_id or supplied.tenant_id,
                        route_id=route_id or supplied.route_id, source_fingerprint=src_fp,
                        dest_fingerprint=dest_fp, sync_mode=sync_mode or supplied.sync_mode,
                        error_policy=error_policy or supplied.error_policy,
                        artifact_id="da_compare", created_at="1970-01-01T00:00:00+00:00",
                    )
                if supplied.ddl.ddl_identity_hash == legacy_current.ddl.ddl_identity_hash and (
                    _legacy_plan_holds(legacy_current, current, live_column_types,
                                       destination_table_exists)
                ):
                    current = legacy_current
            if supplied.ddl.ddl_identity_hash != current.ddl.ddl_identity_hash:
                return (
                    "Decision Artifact DDL identity diverged from current Map — "
                    "re-run Validate before Execute.",
                    None,
                )
            if not supplied.mapping_value_hash or supplied.mapping_value_hash != current.mapping_value_hash:
                return (
                    "Decision Artifact mapping value contract missing or changed since Validate — "
                    "re-run Validate before Execute.",
                    None,
                )
            approved_source_types = Counter(
                (column.name, column.canonical.logical, column.canonical.native,
                 column.canonical.bit_width)
                for column in supplied.source_columns
            )
            current_source_types = Counter(
                (column.name, column.canonical.logical, column.canonical.native,
                 column.canonical.bit_width)
                for column in current.source_columns
            )
            if approved_source_types != current_source_types:
                return (
                    "Decision Artifact mapped source types changed since Validate — "
                    "re-run Validate before Execute.",
                    None,
                )
            approved_conversions = Counter(
                (row.source, row.target, row.conversion.conversion_class)
                for row in supplied.mappings
            )
            current_conversions = Counter(
                (row.source, row.target, row.conversion.conversion_class)
                for row in current.mappings
            )
            if approved_conversions != current_conversions:
                return (
                    "Decision Artifact mapping conversion changed since Validate — "
                    "re-run Validate before Execute.",
                    None,
                )
            # Review 3 item 1: the run's key is the current Map's; a stamp
            # that does not cover key flags approves no key change.
            key_reason = stamp_key_refusal(
                stamp_format(supplied.content_hash, supplied), supplied,
                decision_key_columns(current), _recorded(supplied.content_hash),
                require_record=require,
            )
            if key_reason:
                return (f"Decision Artifact refused: {key_reason}", None)
            planned_ddl = dict(supplied.ddl.column_ddl or {})
            # DW-D344: the only source change is columns propagate adds, proven
            # against the stamp's own source fingerprint (PR #448 review HIGH 2).
            added: frozenset[str] | None = None
            if (
                supplied.source_fingerprint
                and src_fp
                and supplied.source_fingerprint != src_fp
            ):
                added = next(
                    (cols for fp, cols in _additive() if fp == supplied.source_fingerprint),
                    None,
                )
            propagated: frozenset[str] = frozenset()
            if added:
                on_carrier = _propagated(added)
                if on_carrier is None:
                    return (drift_msg, None)
                propagated = on_carrier
            dest_fp_cmp: str | None = dest_fp
            if propagated:
                # A previous run already added them to the destination.
                dest_fp_cmp = dest_fingerprint_before_propagation(
                    dest_fingerprint=dest_fp, live_column_types=live_column_types,
                    propagated=propagated, sync_mode=sync_mode,
                )
                if dest_fp_cmp is None:
                    added, propagated, dest_fp_cmp = None, frozenset(), dest_fp
            if dest_fp_cmp and supplied.dest_fingerprint != dest_fp_cmp:
                if _live_drifted(planned_ddl, also_owned=propagated):
                    return (drift_msg, None)
                if not supplied.dest_fingerprint:
                    holds, hold_err = _dest_exists_hold(
                        supplied.content_hash, supplied,
                        (supplied.source_fingerprint,) if added is not None else (),
                    )
                    if holds:
                        return (None, supplied)
                    if hold_err:
                        return (hold_err, None)
                # These checks run before any create-new exception. A changed
                # source fingerprint, sync mode, error policy, or approved
                # hash is drift even when the live columns still match.
                if (
                    src_fp
                    and supplied.source_fingerprint
                    and supplied.source_fingerprint != src_fp
                    and added is None
                ):
                    return (
                        "Decision Artifact source schema drifted since Validate — "
                        "re-run Validate before Execute.",
                        None,
                    )
                if (
                    sync_mode
                    and supplied.sync_mode
                    and not _sync_modes_same(sync_mode, supplied.sync_mode)
                ):
                    return (
                        "Decision Artifact sync_mode changed since Validate — "
                        "re-run Validate before Execute.",
                        None,
                    )
                if (
                    error_policy
                    and supplied.error_policy
                    and error_policy != supplied.error_policy
                ):
                    return (
                        "Decision Artifact error_policy changed since Validate — "
                        "re-run Validate before Execute.",
                        None,
                    )
                if approved and not decision_stamps_match(
                    approved, supplied, recorded_keys=_recorded(approved), require_record=require,
                ):
                    return (
                        "Decision Artifact content_hash does not match approved hash — "
                        "refuse write.",
                        None,
                    )
                source_same = (supplied.source_fingerprint or "") == (src_fp or "") or (
                    added is not None
                )
                mode_same = (not sync_mode) or _sync_modes_same(
                    sync_mode, supplied.sync_mode or sync_mode
                )
                policy_same = (not error_policy) or error_policy == (
                    supplied.error_policy or error_policy
                )
                hash_same = (not approved) or decision_stamps_match(
                    approved, supplied, recorded_keys=_recorded(approved), require_record=require,
                )
                # DW-D407: only a create-new plan (empty dest fingerprint) whose
                # table this job created, and only after the checks above.
                if (
                    not supplied.dest_fingerprint
                    and plan_created_destination
                    and source_same
                    and mode_same
                    and policy_same
                    and hash_same
                ):
                    held, shape_err = _planned_create_still_holds(
                        planned=dict(supplied.ddl.column_ddl or {}),
                        live_column_types=live_column_types,
                        destination_table_exists=destination_table_exists,
                        mappings=mappings,
                        dest_column_names=dest_column_names,
                        source_column_names=source_column_names,
                        column_nullability=column_nullability,
                        column_defaults=column_defaults,
                        identity_columns=identity_columns,
                        generated_columns=generated_columns,
                        schema_policy=schema_policy,
                        dest_db=dest_db,
                        owned_columns=owned | propagated,
                    )
                    if shape_err:
                        return (shape_err, None)
                    if held:
                        return (None, supplied)
                return (
                    "Decision Artifact dest schema drifted since Validate — "
                    "re-run Validate before Execute.",
                    None,
                )
            if src_fp and supplied.source_fingerprint != src_fp:
                if added is None:
                    return (
                        "Decision Artifact source schema drifted since Validate — "
                        "re-run Validate before Execute.",
                        None,
                    )
                refusal = _additive_refusal(planned_ddl, propagated)
                if refusal:
                    return (refusal, None)
            if approved and not decision_stamps_match(
                approved, supplied, recorded_keys=_recorded(approved), require_record=require,
            ):
                return (
                    "Decision Artifact content_hash does not match approved hash — "
                    "refuse write.",
                    None,
                )
            return (None, supplied)
        return (
            "Decision Artifact missing content_hash — refuse write.",
            None,
        )

    if not has_maps:
        return (None, None)

    dest_engine = (dest_db or "").strip().lower()
    src_fp = (source_fingerprint or "").strip()
    dest_fp_now = (dest_fingerprint or "").strip()
    route_candidates: list[str] = []
    for rid in (
        route_id,
        f"validate:{dest_engine or 'unknown'}",
        f"execute:{dest_engine or 'unknown'}",
    ):
        rid = str(rid or "").strip()
        if rid and rid not in route_candidates:
            route_candidates.append(rid)

    def _rebuild(rid: str, dest_fp: str, source_fp: str | None = None) -> DecisionArtifact:
        return build_artifact_from_mappings(
            mappings,
            dest_db=dest_engine,
            source_db=(source_db or "").strip().lower(),
            tenant_id=tenant_id or "anonymous",
            route_id=rid,
            source_fingerprint=src_fp if source_fp is None else source_fp,
            dest_fingerprint=dest_fp,
            sync_mode=sync_mode,
            error_policy=error_policy,
            artifact_id="da_inline",
            created_at="1970-01-01T00:00:00+00:00",
        )

    current = _rebuild(route_candidates[0], dest_fp_now)

    if approved:
        recorded = _recorded(approved)
        key_reason = ""
        for rid in route_candidates:
            candidate = _rebuild(rid, dest_fp_now)
            why = stamp_refusal(approved, candidate, recorded_keys=recorded,
                                require_record=require)
            if not why:
                return (None, candidate)
            if why != "mismatch":
                key_reason = key_reason or why
        for rid in route_candidates:
            # Review Q1: the same Map stamped by the previous release, whose
            # type rules graded or spelled a few pairs differently.
            with legacy_plan_rules():
                legacy = _rebuild(rid, dest_fp_now)
            why = stamp_refusal(approved, legacy, recorded_keys=recorded,
                                previous_formats_only=True, require_record=require)
            if not why and _legacy_plan_holds(
                legacy, current, live_column_types, destination_table_exists
            ):
                return (None, current)
            if why not in ("", "mismatch"):
                key_reason = key_reason or why
        if key_reason:
            return (f"Decision Artifact refused: {key_reason}", None)
        planned_now = dict(current.ddl.column_ddl or {})
        # DW-D344: a schedule beat sends the hash alone. The approval was taken
        # over the source before propagate's add (and, once a run added them,
        # the destination without those columns).
        for pre_fp, added in _additive():
            on_carrier = _propagated(added)
            if on_carrier is None:
                continue
            propagated = on_carrier
            pre_dest = dest_fingerprint_before_propagation(
                dest_fingerprint=dest_fp_now, live_column_types=live_column_types,
                propagated=propagated, sync_mode=sync_mode,
            )
            if pre_dest is None:
                continue
            for rid in route_candidates:
                candidate = _rebuild(rid, pre_dest, pre_fp)
                if not stamp_refusal(approved, candidate, recorded_keys=recorded,
                                     require_record=require):
                    refusal = _additive_refusal(planned_now, propagated)
                    return (refusal, None) if refusal else (None, candidate)
            if _live_drifted(planned_now, allow_widening=True, also_owned=propagated):
                continue
            holds, hold_err = _dest_exists_hold(approved, additive_fps=(pre_fp,))
            if holds:
                return (None, current)
            if hold_err:
                return (hold_err, None)
        if _live_drifted(planned_now, allow_widening=True):
            # Review 3 item 2: the create-new hold below judges the mapped
            # shape only; a live table that is not the planned DDL is drift.
            return (drift_msg, None)
        holds, hold_err = _dest_exists_hold(approved)
        if holds:
            return (None, current)
        if hold_err:
            return (hold_err, None)
        return (
            "Decision Artifact content_hash mismatch — Map/DDL drifted "
            "since Validate. Re-run Validate before Execute.",
            None,
        )

    if skip_preflight:
        # Inline stamp — same honesty as DDL identity for API/CLI/scheduler.
        if not current.content_hash:
            return (
                "Decision Artifact inline stamp produced an empty content_hash — "
                "refuse write.",
                None,
            )
        return (None, current)

    return (
        "Decision Artifact requires Validate preflight before Execute — "
        "refuse write without content_hash (re-run Validate).",
        None,
    )


__all__ = [
    "build_artifact_from_mappings",
    "create_new_validate_holds_after_dest_exists",
    "enforce_decision_artifact",
]
