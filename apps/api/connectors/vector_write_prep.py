"""Vector-destination record preparation (re-exported by connectors.writer_common)."""

from __future__ import annotations

from typing import Any


def prepare_records_for_vector_write(
    *,
    headers: list[str],
    data_rows: list[list[str]],
    mappings: list[dict],
    column_types: dict[str, str] | None = None,
    error_policy: str | None = None,
    dest_kind: str = "",
    destination_pk_columns: list[str] | None = None,
    stream_contracts: list[dict[str, Any]] | None = None,
    contract_primary_key: str | None = None,
    label: str = "vector",
    destination_column_nullability: dict[str, bool] | None = None,
    destination_column_types: dict[str, str] | None = None,
    keep_null: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str | None]:
    """Apply Map transforms + Risk Contracts before embedding/upsert.

    Records stay **source-header keyed** (legacy ``zip(headers, row)``) so
    ``content_column`` / ``metadata_columns`` from Studio ``extra`` still resolve,
    while mapped transforms overlay source+target keys. Unmapped headers pass through,
    except sources explicitly declared omitted.
    Returns ``(records, rejected_details, abort_message)``.
    """
    from connectors.writer_common import (
        _sql_null_cell,
        apply_write_quarantine_matrix,
        build_mapped_rows_with_details,
        reject_on_strict_policy,
        resolve_studio_or_map_dest_types,
        transform_error_policy,
        vector_payload_declared_type,
        vector_payload_number,
    )
    from services.mapping_constraints import is_intentional_omit

    omitted = {
        str(m.get("source") or "").strip().casefold()
        for m in mappings or []
        if is_intentional_omit(m) and str(m.get("source") or "").strip()
    }

    def is_omitted(name: str) -> bool:
        folded = name.strip().casefold()
        return any(folded == field or folded.startswith(field + ".") for field in omitted)

    target_cols: list[str] = []
    source_for_target: list[str] = []
    for m in mappings or []:
        if is_intentional_omit(m):
            continue
        if str(m.get("assignment_strategy") or "") == "pending_dest_schema":
            continue
        src = str(m.get("source") or "").strip()
        tgt = str(m.get("target") or src).strip()
        if not tgt:
            continue
        if is_omitted(src) or is_omitted(tgt):
            return [], [], (
                "Vector mapping conflicts with an explicitly omitted source column; "
                "remove the conflicting mapping before writing."
            )
        if tgt not in target_cols:
            target_cols.append(tgt)
            source_for_target.append(src or tgt)
    if not target_cols:
        if omitted:
            return [], [], "Vector write has no mapped columns after explicit omissions."
        target_cols = list(headers)
        source_for_target = list(headers)

    for header in headers:
        name = str(header).strip().casefold()
        if any(field.startswith(name + ".") for field in omitted if name):
            return [], [], (
                "A nested omitted field is contained in a source document column; "
                "map a flattened source or omit the containing column before writing."
            )

    live = destination_column_types or {}
    # Studio/live present → fail-closed coverage (never Map VARCHAR gap-fill).
    # Create-new with no Studio → Map stamps only.
    dest_types, cov_err = resolve_studio_or_map_dest_types(
        list(target_cols or []),
        list(mappings or []),
        column_types or {},
        studio_types=live if isinstance(live, dict) and live else None,
        product=(label or dest_kind or "vector").strip() or "vector",
    )
    if cov_err:
        return [], [], cov_err
    # Map path may use VARCHAR default — vector quarantine treats unbounded
    # string carriers as no-op unless VECTOR(n) specialty is stamped.

    mapped, _errors, rejected = build_mapped_rows_with_details(
        headers=headers,
        data_rows=data_rows,
        mappings=list(mappings or []),
        target_cols=target_cols,
        column_types=column_types or {},
        dest_types=dest_types,
        error_policy=error_policy,
        dest_kind=dest_kind,
        destination_pk_columns=destination_pk_columns,
        stream_contracts=stream_contracts,
        contract_primary_key=contract_primary_key,
        destination_column_nullability=destination_column_nullability,
    )
    # Typed specialty holdout (VECTOR(n) length) before embed/upsert — same bar
    # as SQL writers. No-op when dest_types are unbounded strings.
    if mapped and target_cols and any(
        "vector" in str(dest_types.get(c) or "").lower() for c in target_cols
    ):
        policy = transform_error_policy(error_policy)
        target_types = [str(dest_types.get(c) or "") for c in target_cols]
        mapped = apply_write_quarantine_matrix(
            mapped,
            target_cols,
            target_types,
            rejected,
            policy,
            dialect_label=(dest_kind or label or "vector").strip() or "vector",
            mappings=list(mappings or []) or None,
        )
    abort = reject_on_strict_policy(error_policy, rejected, label)
    if abort:
        return [], list(rejected), abort

    # Rows held out of primary write (same set as build_mapped_rows continue).
    holdout_policies = {
        "fail",
        "stop_table",
        "abort_transaction",
        "quarantine",
        "skip_row",
    }
    held_out_rows = {
        int(d["row"])
        for d in rejected
        if d.get("row") is not None
        and str(d.get("policy") or "").lower() in holdout_policies
    }

    records: list[dict[str, Any]] = []
    mapped_i = 0
    identity_indexes = {
        key: target_cols.index(key) if key in target_cols else None
        for key in destination_pk_columns or []
    }
    from services.cdc_identity import is_present_cdc_row_key
    from services.vector_sync import vector_identity_issue

    for row_number, raw in enumerate(data_rows, start=1):
        if row_number in held_out_rows:
            continue
        if mapped_i >= len(mapped):
            break
        tup = mapped[mapped_i]
        mapped_i += 1
        # Preserve unmapped source headers for metadata_columns / content_column.
        source_types = {
            str(k).lower(): str(v)
            for k, v in (column_types or {}).items()
            if k and v
        }
        dest_type_map = {
            str(k).lower(): str(v) for k, v in (dest_types or {}).items() if k
        }
        row: dict[str, Any] = {}
        for i, h in enumerate(headers):
            if is_omitted(str(h)):
                continue
            declared = vector_payload_declared_type("", source_types.get(h.lower(), ""))
            raw_cell = raw[i] if i < len(raw) else None
            cell = vector_payload_number(raw_cell, declared)
            if cell is not None:
                row[h] = cell
            elif keep_null and i < len(raw) and _sql_null_cell(raw_cell):
                row[h] = None
        for i, tgt in enumerate(target_cols):
            src = source_for_target[i] if i < len(source_for_target) else ""
            declared = vector_payload_declared_type(
                dest_type_map.get(tgt.lower(), ""),
                source_types.get((src or tgt).lower(), ""),
            )
            val = vector_payload_number(tup[i] if i < len(tup) else None, declared)
            if val is None:
                # Omit DF_MISSING / null overlay — do not invent "" into metadata.
                # A SQL NULL is kept as None when asked (pgvector JSONB, D209).
                if keep_null and i < len(tup) and _sql_null_cell(tup[i]):
                    # Never blank a value the header pass already carried.
                    for name in (tgt, src):
                        if name and row.get(name) is None:
                            row[name] = None
                continue
            row[tgt] = val
            if src:
                row[src] = val
        identity_values = [
            (tup[index] if index is not None and index < len(tup) else None)
            if mappings else row.get(key)
            for key, index in identity_indexes.items()
        ]
        missing_identity = [
            key for key, value in zip(identity_indexes, identity_values)
            if not is_present_cdc_row_key(value)
        ]
        if missing_identity:
            return [], list(rejected), (
                f"Vector identity is missing or blank for column(s): "
                f"{', '.join(missing_identity)} (row {row_number}); "
                "refusing the batch before writing."
            )
        issue = vector_identity_issue(identity_values)
        if issue:
            return [], list(rejected), (
                f"Vector identity refused: {issue} (row {row_number}); "
                "refusing the batch before writing."
            )
        records.append(row)
    return records, list(rejected), None
