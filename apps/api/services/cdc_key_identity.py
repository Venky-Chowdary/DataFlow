"""CDC delete identity versus the write-path numeric wire cast (DW-D464).

Deletes are applied with the source key, not the mapped value. A transform
that changes that value (``upper``, ``hash_pii``, ``trim``, a text→integer
parse of ``00042``, ``datetime``, ``uuid``) is refused. The write path may
still stamp ``integer`` or ``decimal`` on a numeric key whose operator
transform is identity, so one bad cell quarantines. That stamp is not a
configured key transform.

``declared_transform`` is recomputed on every write-path pass. The previous
value is kept only when the current transform is exactly that integer/decimal
swap of an identity declaration. The mapping screen (``for_write=False``)
does not emit the field, and a saved schedule strips it, so a client edit
``{...row, transform: "upper"}`` cannot hide behind a stale empty stamp.
"""

from __future__ import annotations

import logging
import re
from typing import Any

logger = logging.getLogger(__name__)

# Operator spellings that do not change a delete identity.
CDC_IDENTITY_TRANSFORMS = frozenset(
    {"", "none", "null", "direct", "identity", "passthrough"}
)
# The only wire-guard swaps that may stand in for an identity key.
_WIRE_NUMERIC_SWAPS = frozenset({"integer", "decimal"})
_NUMERIC_LOGICAL = frozenset({"integer", "decimal", "float"})


def _norm(value: Any) -> str:
    return str(value or "").strip().lower()


def _logical(token: Any) -> str:
    if token in (None, ""):
        return ""
    try:
        from services.type_system import normalize_logical_type

        return _norm(normalize_logical_type(str(token)))
    except (TypeError, ValueError, re.error) as exc:
        logger.warning("logical type %r was not normalized: %s", token, exc)
        return _norm(token)


def _first_logical(mapping: dict[str, Any], *keys: str) -> str:
    for key in keys:
        logical = _logical(mapping.get(key))
        if logical:
            return logical
    return ""


def _numeric_ends(
    mapping: dict[str, Any],
    *,
    column_types: dict[str, str] | None = None,
    dest_types: dict[str, str] | None = None,
) -> bool:
    """True when both carriers are numeric, so an integer/decimal cast is identity.

    A text source (``00042``) is not numeric: the integer cast changes the
    delete identity. A missing source type fails closed.
    """
    source_name = str(mapping.get("source") or "")
    target_name = str(mapping.get("target") or source_name)
    column_types = column_types or {}
    dest_types = dest_types or {}
    source = _logical(column_types.get(source_name)) or _first_logical(
        mapping, "source_type", "sourceType"
    )
    target = (
        _logical(dest_types.get(target_name))
        or _logical(dest_types.get(target_name.lower()))
        or _logical(dest_types.get(target_name.upper()))
        or _first_logical(mapping, "target_type", "targetType")
    )
    return source in _NUMERIC_LOGICAL and target in _NUMERIC_LOGICAL


def recompute_declared_transform(
    mapping: dict[str, Any],
    resolved: str,
    *,
    column_types: dict[str, str] | None = None,
    dest_types: dict[str, str] | None = None,
) -> str:
    """The operator declaration after this resolve pass.

    ``mapping['transform']`` is the value before ``resolve_transform``
    replaced it. A previous ``declared_transform`` is kept only when this
    pass's transform is the integer/decimal swap of an identity value on a
    numeric source and target.
    """
    incoming = _norm(mapping.get("transform"))
    resolved_norm = _norm(resolved)
    has_prior = "declared_transform" in mapping
    prior = _norm(mapping.get("declared_transform")) if has_prior else ""
    numeric = _numeric_ends(mapping, column_types=column_types, dest_types=dest_types)
    identity_prior = has_prior and prior in CDC_IDENTITY_TRANSFORMS
    if numeric and resolved_norm in _WIRE_NUMERIC_SWAPS and (
        (identity_prior and incoming in _WIRE_NUMERIC_SWAPS)
        or incoming in CDC_IDENTITY_TRANSFORMS
    ):
        if identity_prior:
            return prior or "none"
        return incoming or "none"
    if incoming in CDC_IDENTITY_TRANSFORMS and resolved_norm not in CDC_IDENTITY_TRANSFORMS:
        # The engine replaced identity with a cast that can change a key
        # (datetime, uuid, text→integer). That cast is what the guard judges.
        return resolved_norm or incoming or "none"
    return incoming


def stamp_declared_transform(
    mapping: dict[str, Any],
    resolved: str,
    *,
    for_write: bool,
    column_types: dict[str, str] | None = None,
    dest_types: dict[str, str] | None = None,
) -> None:
    """Record the declaration on the write path. Map rendering omits the field."""
    if not for_write:
        mapping.pop("declared_transform", None)
        return
    mapping["declared_transform"] = recompute_declared_transform(
        mapping,
        resolved,
        column_types=column_types,
        dest_types=dest_types,
    )


def strip_declared_transforms(mappings: Any) -> Any:
    """Drop ``declared_transform`` before a schedule is stored.

    The field is a write-path note. Persisting it let a Map row copied as
    ``{...row, transform: "upper"}`` keep an empty declaration and skip the
    key guard.
    """
    if not isinstance(mappings, list):
        return mappings
    out: list[Any] = []
    for row in mappings:
        if isinstance(row, dict) and "declared_transform" in row:
            row = {k: v for k, v in row.items() if k != "declared_transform"}
        out.append(row)
    return out


def operator_key_transform(mapping: dict[str, Any]) -> str:
    """The transform a CDC key guard must judge. Empty means identity.

    Exempt only ``integer`` / ``decimal`` when the declaration is identity
    and both carriers are numeric. Every other transform is refused, including
    a stale empty ``declared_transform`` sitting next to ``upper`` or
    ``hash_pii``.
    """
    resolved = _norm(mapping.get("transform"))
    has_prior = "declared_transform" in mapping
    prior = _norm(mapping.get("declared_transform")) if has_prior else ""
    if (
        resolved in _WIRE_NUMERIC_SWAPS
        and _numeric_ends(mapping)
        and has_prior
        and prior in CDC_IDENTITY_TRANSFORMS
    ):
        return ""
    if has_prior and prior not in CDC_IDENTITY_TRANSFORMS:
        return prior
    if has_prior and prior in CDC_IDENTITY_TRANSFORMS and resolved not in _WIRE_NUMERIC_SWAPS:
        # Stale identity stamp must not hide upper / hash_pii / datetime / uuid.
        return resolved
    if not has_prior and resolved in CDC_IDENTITY_TRANSFORMS:
        return ""
    return resolved


def refuse_cdc_key_transforms(
    mappings: list[dict[str, Any]],
    source_keys: list[str],
    target_keys: list[str],
) -> None:
    """Refuse key rules that delete identities cannot currently follow."""
    from services.mapping_constraints import is_intentional_omit
    from src.transfer.cdc_transfer import CdcKeyTransformUnsupported

    source_names = {str(key).strip().lower() for key in source_keys}
    target_names = {str(key).strip().lower() for key in target_keys}
    if len(target_names) != len(target_keys):
        raise CdcKeyTransformUnsupported(
            "CDC primary-key parts must map to distinct destination columns. "
            "Correct the mapping before running CDC."
        )
    target_sources: dict[str, set[str]] = {}
    for mapping in mappings:
        if is_intentional_omit(mapping):
            continue
        source = str(mapping.get("source") or "").strip().lower()
        target = str(mapping.get("target") or mapping.get("source") or "").strip().lower()
        if target in target_names:
            target_sources.setdefault(target, set()).add(source)
    if any(len(sources) > 1 for sources in target_sources.values()):
        raise CdcKeyTransformUnsupported(
            "CDC primary-key target cannot map from multiple source columns. "
            "Correct the mapping before running CDC."
        )
    for mapping in mappings:
        source = str(mapping.get("source") or "").strip().lower()
        target = str(mapping.get("target") or mapping.get("source") or "").strip().lower()
        if source not in source_names and target not in target_names:
            continue
        if source not in source_names and is_intentional_omit(mapping):
            continue
        if source_names and target in target_names and source not in source_names:
            raise CdcKeyTransformUnsupported(
                f"CDC primary-key target {target!r} cannot also map from "
                f"non-key source {source!r}. Correct the mapping before running CDC."
            )
        if is_intentional_omit(mapping):
            raise CdcKeyTransformUnsupported(
                f"CDC primary-key mapping for {source!r} cannot be omitted. "
                "The run was refused before applying this batch."
            )
        if mapping.get("code_crosswalk") is not None:
            raise CdcKeyTransformUnsupported(
                f"CDC primary-key code crosswalk on {source!r} cannot be safely "
                "applied to delete identities. Use an untransformed key; "
                "the run was refused before applying this batch."
            )
        transform = operator_key_transform(mapping)
        if transform not in CDC_IDENTITY_TRANSFORMS:
            raise CdcKeyTransformUnsupported(
                f"CDC primary-key transform {transform!r} on {source!r} cannot "
                "be safely applied to delete identities. Use an untransformed key; "
                "the run was refused before applying this batch."
            )


def cdc_key_transform_refusal(
    mappings: list[dict[str, Any]] | None,
    source_keys: list[str],
) -> str:
    """The CDC key-transform refusal for these rows, or ``""``.

    Schedule save and the run ask this same function (R8).
    """
    keys = [str(key).strip() for key in source_keys if str(key).strip()]
    if not keys:
        return ""
    rows = [dict(m) for m in (mappings or []) if isinstance(m, dict)]
    from services.primary_key import mapped_catalog_upsert_key

    _sources, targets = mapped_catalog_upsert_key(keys, rows)
    if not targets:
        targets = list(keys)
    from src.transfer.cdc_transfer import CdcKeyTransformUnsupported

    try:
        refuse_cdc_key_transforms(rows, keys, list(targets))
    except CdcKeyTransformUnsupported as exc:
        return str(exc)
    return ""
