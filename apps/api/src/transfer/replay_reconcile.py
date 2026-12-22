"""Gate-8 inputs for a quarantine replay.

The writer binds against the destination as it is now. The parent job's
mappings still carry the plan types from the run that quarantined the rows.
When those stamps stay on the replay, Gate-8 remaps every landed row out of
the source digest (SHA-256 of empty input) and the ladder compares the
replayed keys with every row the destination already held.
"""

from __future__ import annotations

from typing import Any


def stamp_live_replay_types(
    dest_summary: dict[str, Any],
    mappings: list[dict[str, Any]],
    db_type: str,
    cfg: dict[str, Any],
    *,
    table: str,
) -> list[dict[str, Any]]:
    """Judge the replay against the live destination carriers.

    ``column_types`` on the destination summary is what Gate-8 overlays onto
    the digest basis. Mapping ``target_type`` is what the verification ladder
    remaps with. Both have to name the column that accepted the write, or a
    widened DOUBLE still looks like the INTEGER that quarantined the parent.
    """
    if not table or not db_type or not isinstance(dest_summary, dict):
        return mappings
    from services.dest_physical_types import physical_column_types
    from services.reconciliation import overlay_physical_dest_types

    live = physical_column_types(db_type, cfg, table=table)
    if not live:
        return mappings
    dest_summary["column_types"] = {str(k): str(v) for k, v in live.items() if v}
    declared = {
        str(m.get("target") or ""): str(m.get("target_type") or "")
        for m in mappings
        if m.get("target")
    }
    lowered = {name.lower(): name for name in declared if name}
    overlay = {
        lowered[name.lower()]: ddl
        for name, ddl in dest_summary["column_types"].items()
        if name.lower() in lowered
    }
    refreshed = overlay_physical_dest_types(declared, overlay)
    out: list[dict[str, Any]] = []
    for mapping in mappings:
        target = str(mapping.get("target") or "")
        live_type = refreshed.get(target) or ""
        if target and live_type and live_type != mapping.get("target_type"):
            out.append({**mapping, "target_type": live_type})
        else:
            out.append(mapping)
    return out
