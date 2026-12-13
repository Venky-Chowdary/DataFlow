"""Oracle flashback CDC — full initial snapshot + SCN-versioned incremental.

Uses ``FLASHBACK VERSION QUERY`` for incremental changes after a consistent
table dump. This reader requires FLASHBACK privileges and sufficient undo
retention; it does not support composite-key streaming identities.

Apply semantics: **at-least-once** upsert (watermark advances only after apply).
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Iterator

from connectors.sql_identifiers import quote_sql_identifier
from services.cdc_engine import ChangeBatch
from services.value_serializer import wire_cell

logger = logging.getLogger(__name__)


def encode_oracle_resume_token(
    scn: int,
    *,
    table: str,
    phase: str = "streaming",
    offset: int = 0,
    last_pk: str = "",
    snapshot_pinned: bool = False,
    schema: str | None = None,
    primary_key: str | None = None,
) -> str:
    payload: dict[str, Any] = {
        "kind": "oracle-scn",
        "table": table,
        "scn": int(scn),
        "phase": phase,
        "offset": int(offset),
    }
    if schema is not None:
        payload["schema"] = schema
    if primary_key is not None:
        payload["primary_key"] = primary_key
    if last_pk and phase == "snapshot":
        payload["last_pk"] = str(last_pk)
    if phase == "snapshot" and snapshot_pinned:
        payload["snapshot_pinned"] = True
    return json.dumps(payload, separators=(",", ":"))


class OracleFlashbackResumeTokenInvalid(ValueError):
    """A stored Flashback watermark cannot safely identify a resume position."""


def decode_oracle_resume_token(token: str | None) -> dict[str, Any]:
    if token is None or token == "":
        return {"scn": 0, "phase": "initial", "offset": 0, "table": ""}
    from services.cdc_resume_tokens import unwrap_resume_token

    raw = str(token).strip()
    value = unwrap_resume_token(raw)
    if isinstance(value, dict):
        data = value
        if data.get("kind") != "oracle-scn":
            raise OracleFlashbackResumeTokenInvalid("Invalid Oracle Flashback resume token kind.")
        for field in ("table", "last_pk", "schema", "primary_key"):
            if field in data and not isinstance(data[field], str):
                raise OracleFlashbackResumeTokenInvalid(
                    f"Invalid Oracle Flashback resume token field: {field}."
                )
        if "snapshot_pinned" in data and not isinstance(data["snapshot_pinned"], bool):
            raise OracleFlashbackResumeTokenInvalid(
                "Invalid Oracle Flashback resume token field: snapshot_pinned."
            )
        phase = data.get("phase", "streaming")
        scn_value = data.get("scn", 0)
        offset_value = data.get("offset", 0)
        if any(
            isinstance(item, bool)
            or not (isinstance(item, int) or (isinstance(item, str) and item.isdecimal()))
            for item in (scn_value, offset_value)
        ):
            raise OracleFlashbackResumeTokenInvalid("Invalid Oracle Flashback resume position.")
        try:
            scn = int(scn_value)
            offset = int(offset_value)
        except (TypeError, ValueError, OverflowError) as exc:
            raise OracleFlashbackResumeTokenInvalid("Invalid Oracle Flashback resume position.") from exc
        if (
            not isinstance(phase, str)
            or phase not in {"snapshot", "streaming"}
            or offset < 0
            or scn < 0
            or (phase == "streaming" and scn == 0)
        ):
            raise OracleFlashbackResumeTokenInvalid("Invalid Oracle Flashback resume position.")
        state: dict[str, Any] = {
            "scn": scn,
            "phase": phase,
            "offset": offset,
            "table": str(data.get("table") or ""),
            "last_pk": str(data.get("last_pk") or ""),
            "snapshot_pinned": data.get("snapshot_pinned") is True,
        }
        for field in ("schema", "primary_key"):
            if field in data:
                state[field] = data[field]
        return state
    text = value if isinstance(value, str) else raw
    table = ""
    if text.startswith("oracle-scn:"):
        parts = text.split(":")
        if len(parts) == 3 and parts[1]:
            table, text = parts[1], parts[2]
        elif len(parts) == 2:
            text = parts[1]
        else:
            raise OracleFlashbackResumeTokenInvalid("Invalid Oracle Flashback resume token.")
    try:
        scn = int(text)
    except ValueError as exc:
        raise OracleFlashbackResumeTokenInvalid("Invalid Oracle Flashback resume token.") from exc
    if scn <= 0:
        raise OracleFlashbackResumeTokenInvalid("Invalid Oracle Flashback resume position.")
    return {"scn": scn, "phase": "streaming", "offset": 0, "table": table}


class OracleFlashbackCompositeKeyUnsupported(ValueError):
    """Flashback does not yet preserve composite identities for streaming deletes."""


def _read_scn(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("SCN must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, Decimal) and value.is_finite() and value == value.to_integral_value():
        return int(value)
    if isinstance(value, str) and value.isdecimal():
        return int(value)
    raise ValueError("SCN must be an exact integer")


def _current_scn(cur: Any) -> int:
    cur.execute("SELECT current_scn FROM v$database")
    head = cur.fetchone()
    try:
        scn = _read_scn(head[0]) if head else 0
    except (ValueError, OverflowError) as exc:
        raise RuntimeError(
            "Oracle Flashback CDC could not read a valid current SCN; "
            "refusing to continue without a safe watermark."
        ) from exc
    if scn <= 0:
        raise RuntimeError(
            "Oracle Flashback CDC could not read a valid current SCN; "
            "refusing to continue without a safe watermark."
        )
    return scn


class OracleFlashbackCdc:
    """SCN-watermarked change capture with real initial table dump."""

    def __init__(
        self,
        cfg: dict[str, Any],
        *,
        table: str,
        primary_key: str | list[str] | tuple[str, ...],
        schema: str = "",
        batch_size: int = 500,
        resume_token: str | None = None,
        columns: list[str] | None = None,
        cursor_key: str = "",
    ) -> None:
        from services.cdc_table_name import split_cdc_table

        self.cfg = cfg
        # D223: a qualified name carries its own schema, joined once.
        resolved_schema, table = split_cdc_table(
            table, schema or cfg.get("schema") or cfg.get("username") or "", dialect="oracle"
        )
        self.table = table
        self.schema = (resolved_schema or "").upper()
        from services.cdc_identity import require_cdc_primary_key

        resolved_key = require_cdc_primary_key(primary_key, table=table)
        if isinstance(resolved_key, list):
            raise OracleFlashbackCompositeKeyUnsupported(
                "Oracle Flashback CDC cannot safely capture a composite primary key; "
                "enable LogMiner or use a supported single-column primary key."
            )
        self.primary_key = resolved_key.upper()
        self.batch_size = max(1, int(batch_size or 500))
        self.columns = columns
        state = decode_oracle_resume_token(resume_token)
        self._validate_checkpoint_identity(state)
        self.scn = int(state.get("scn") or 0)
        self.phase = str(state.get("phase") or "initial")
        self.snapshot_offset = int(state.get("offset") or 0)
        self.snapshot_last_pk = str(state.get("last_pk") or "")
        self.snapshot_pinned = state.get("snapshot_pinned") is True
        self._last_event_at: datetime | None = None
        self.cursor_key = (
            cursor_key or f"oracle-flashback:{self.schema}.{self.table.upper()}"
        )
        from services.cdc_lease import CdcLeaseGuard, oracle_cdc_resource

        self._lease = CdcLeaseGuard(
            cursor_key=self.cursor_key,
            resource=oracle_cdc_resource(
                self.schema,
                self.table.upper(),
                mode="flashback",
                host=str(cfg.get("host") or ""),
            ),
            holder_id=str(cfg.get("lease_holder_id") or ""),
            job_id=str(cfg.get("job_id") or ""),
            meta={"engine": "oracle_flashback", "table": self.table},
        )

    def _validate_checkpoint_identity(self, state: dict[str, Any]) -> None:
        table = state.get("table", "")
        if table and table.upper() != self.table.upper():
            raise OracleFlashbackResumeTokenInvalid(
                "Oracle Flashback checkpoint source identity does not match the table."
            )
        for field, expected in (("schema", self.schema), ("primary_key", self.primary_key)):
            if field in state and state[field].upper() != expected:
                raise OracleFlashbackResumeTokenInvalid(
                    f"Oracle Flashback checkpoint source identity does not match the {field}."
                )

    def _acquire_cdc_lease(self) -> None:
        self._lease.ensure()

    def close(self) -> None:
        self._lease.release()

    def cdc_metadata(self) -> dict[str, Any]:
        return {
            "plugin": "oracle_flashback",
            "phase": self.phase,
            "delivery": "at-least-once",
            **self._lease.theater_fields(),
        }

    def _conn(self):
        from connectors.generic_sql import get_connection

        return get_connection(
            host=self.cfg.get("host") or "localhost",
            port=self.cfg.get("port") or 1521,
            database=self.cfg.get("database") or self.cfg.get("service_name") or "ORCL",
            username=self.cfg.get("username") or "",
            password=self.cfg.get("password") or "",
            connection_string=self.cfg.get("connection_string") or "",
            ssl=bool(self.cfg.get("ssl")),
            db_type="oracle",
        )

    def _qualified(self) -> str:
        tbl = quote_sql_identifier(self.table.upper())
        if self.schema:
            return f"{quote_sql_identifier(self.schema)}.{tbl}"
        return tbl

    def is_available(self) -> bool:
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT current_scn FROM v$database")
                    row = cur.fetchone()
                    if not row:
                        return False
                    # _qualified() double-quotes identifiers; the f-string only contains that quoted table reference.
                    cur.execute(  # nosec B608
                        f"SELECT COUNT(*) FROM {self._qualified()} VERSIONS BETWEEN SCN MINVALUE AND MAXVALUE "  # nosec B608
                        f"WHERE ROWNUM <= 1"
                    )
                    cur.fetchone()
                    return True
        except Exception as exc:
            logger.debug("Oracle flashback CDC unavailable for %s: %s", self.table, exc)
            return False

    def _row_to_record(self, cols: list[str], row: tuple) -> dict[str, str]:
        return {str(cols[i]).upper(): wire_cell(row[i]) for i in range(len(cols))}

    def snapshot(self) -> Iterator[ChangeBatch]:
        """Full table dump at current SCN, then hand off to flashback versions."""
        if self.phase == "snapshot" and self.scn <= 0:
            raise RuntimeError(
                "Oracle Flashback CDC snapshot resume has no original SCN; "
                "refusing to resume without its original handoff watermark."
            )
        if self.phase == "snapshot" and not self.snapshot_pinned:
            raise RuntimeError(
                "Oracle Flashback CDC cannot safely resume an unpinned snapshot; "
                "restart the snapshot with a recovery plan for previously written rows."
            )
        self._acquire_cdc_lease()
        from connectors.sql_snapshot_scan import fetch_scan_page
        from services.cdc_snapshot_resume import (
            classify_snapshot_resume,
            last_pk_from_ordered_records,
            quoted_pk_columns,
            snapshot_keyset_sql,
        )
        from services.cdc_snapshot_window import _pk_columns

        qualified = self._qualified()
        pk_cols = _pk_columns(self.primary_key)
        quoted = quoted_pk_columns(pk_cols, '"')
        order_sql = ", ".join(quoted)
        offset = self.snapshot_offset if self.phase == "snapshot" else 0
        last_pk = self.snapshot_last_pk if self.phase == "snapshot" else ""
        mode = classify_snapshot_resume(last_pk=last_pk, offset=offset)
        # Mid-dump resume keeps the original SCN (not a new tip).
        handoff_scn = self.scn if (self.phase == "snapshot" and self.scn) else 0
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    if not handoff_scn:
                        handoff_scn = _current_scn(cur)
                    if mode == "scan":
                        # Held scan: one ordered SELECT paged with fetchmany.
                        # ROW_NUMBER() here would rank every row of the table
                        # before the first page returns, and the rank itself is
                        # unused — resume seeks on the last PK.
                        cur.execute(
                            f"SELECT t.* FROM {qualified} AS OF SCN :snapshot_scn t "  # nosec B608
                            f"ORDER BY {order_sql}",
                            {"snapshot_scn": handoff_scn},
                        )
                    while True:
                        if mode == "scan":
                            rows = fetch_scan_page(cur, self.batch_size)
                        elif mode == "keyset":
                            sql, params = snapshot_keyset_sql(
                                table_ref=f"{qualified} AS OF SCN :snapshot_scn",
                                quoted_pk_columns=quoted,
                                last_pk=last_pk,
                                limit=self.batch_size,
                                dialect="oracle",
                            )
                            if not isinstance(params, dict):
                                raise TypeError("Oracle snapshot keyset parameters must use named binds")
                            cur.execute(sql, {**params, "snapshot_scn": handoff_scn})
                            rows = cur.fetchall() or []
                        else:
                            cur.execute(
                                f"""
                                SELECT * FROM (
                                  SELECT t.*, ROW_NUMBER() OVER (ORDER BY {order_sql}) AS df_rn
                                  FROM {qualified} AS OF SCN :snapshot_scn t
                                )
                                WHERE df_rn > :off AND df_rn <= :lim
                                """,  # nosec B608
                                {"off": offset, "lim": offset + self.batch_size,
                                 "snapshot_scn": handoff_scn},
                            )
                            rows = cur.fetchall() or []
                        cols = [d[0] for d in (cur.description or [])]
                        if not rows:
                            break
                        if mode == "offset":
                            if not cols or str(cols[-1]).upper() != "DF_RN":
                                raise RuntimeError("Oracle Flashback snapshot row-number metadata is missing.")
                            clean_cols = cols[:-1]
                        else:
                            clean_cols = cols
                        records = []
                        for row in rows:
                            if len(row) != len(cols):
                                raise RuntimeError("Oracle Flashback snapshot row shape is invalid.")
                            values = row[:-1] if mode == "offset" else row
                            records.append(self._row_to_record(clean_cols, tuple(values)))
                        offset += len(rows)
                        last_pk = last_pk_from_ordered_records(records, pk_cols)
                        self._last_event_at = datetime.now(timezone.utc)
                        yield ChangeBatch(
                            inserts=records,
                            resume_token=encode_oracle_resume_token(
                                handoff_scn,
                                table=self.table,
                                phase="snapshot",
                                offset=offset,
                                last_pk=last_pk,
                                snapshot_pinned=True,
                                schema=self.schema,
                                primary_key=self.primary_key,
                            ),
                        )
                        if len(rows) < self.batch_size:
                            break
        except Exception as exc:
            logger.warning("Oracle flashback snapshot failed for %s: %s", qualified, exc)
            raise

        yield ChangeBatch(
            resume_token=encode_oracle_resume_token(
                handoff_scn, table=self.table, phase="streaming", offset=0,
                schema=self.schema, primary_key=self.primary_key,
            ),
        )

    def poll(self) -> Iterator[ChangeBatch]:
        self._acquire_cdc_lease()
        if self.phase == "snapshot" or (self.scn <= 0 and self.phase != "streaming"):
            yield from self.snapshot()
            return

        inserts: list[dict[str, Any]] = []
        updates: list[dict[str, Any]] = []
        deletes: list[str] = []
        next_scn = self.scn
        pk = self.primary_key
        seen_keys: set[str] = set()
        try:
            with self._conn() as conn:
                with conn.cursor() as cur:
                    head_scn = _current_scn(cur)
                    if head_scn < self.scn:
                        raise RuntimeError(
                            "Oracle Flashback CDC current SCN is behind the stored watermark; "
                            "refusing to continue against a different or restored source."
                        )
                    if head_scn == self.scn:
                        yield ChangeBatch(
                            resume_token=encode_oracle_resume_token(
                                self.scn, table=self.table, phase="streaming",
                                schema=self.schema, primary_key=self.primary_key,
                            ),
                        )
                        return
                    cur.execute(
                        f"""
                        SELECT * FROM (
                          SELECT t.*, VERSIONS_OPERATION AS df_op, VERSIONS_STARTSCN AS df_scn
                          FROM {self._qualified()} t
                          VERSIONS BETWEEN SCN :start_scn AND :end_scn
                          WHERE VERSIONS_STARTSCN IS NOT NULL OR VERSIONS_OPERATION IS NOT NULL
                          ORDER BY VERSIONS_STARTSCN
                        ) WHERE ROWNUM <= :lim
                        """,  # nosec B608
                        {"start_scn": self.scn + 1, "end_scn": head_scn, "lim": self.batch_size},
                    )
                    cols = [d[0] for d in (cur.description or [])]
                    rows = cur.fetchall() or []
                    if len(cols) < 2 or [str(c).upper() for c in cols[-2:]] != ["DF_OP", "DF_SCN"]:
                        raise RuntimeError("Oracle Flashback CDC version metadata columns are missing.")
                    # Full page without compound SCN+PK continuation would advance
                    # the watermark to head_scn and silently skip remaining changes.
                    if len(rows) >= self.batch_size:
                        raise RuntimeError(
                            "Oracle Flashback CDC page reached batch_size; refusing to "
                            "advance the SCN watermark because remaining changes could "
                            "be skipped. Use a smaller change window or enable compound "
                            "SCN+PK continuation."
                        )
                    for row in rows:
                        if len(row) != len(cols):
                            raise RuntimeError("Oracle Flashback CDC version row shape is invalid.")
                        rec = {cols[i]: row[i] for i in range(len(cols) - 2)}
                        op, scn_val = row[-2:]
                        try:
                            version_scn = _read_scn(scn_val)
                        except (TypeError, ValueError, OverflowError) as exc:
                            raise RuntimeError(
                                "Oracle Flashback CDC returned invalid version metadata; "
                                "refusing to advance the SCN watermark."
                            ) from exc
                        op = str(op or "").upper()
                        if op not in {"I", "U", "D"} or not self.scn < version_scn <= head_scn:
                            raise RuntimeError(
                                "Oracle Flashback CDC returned invalid version metadata; "
                                "refusing to advance the SCN watermark."
                            )
                        next_scn = max(next_scn, version_scn)
                        self._last_event_at = datetime.now(timezone.utc)
                        clean = {str(k).upper(): wire_cell(v) for k, v in rec.items()}
                        key = clean.get(pk, "")
                        from services.cdc_identity import is_present_cdc_row_key

                        if not is_present_cdc_row_key(key):
                            raise RuntimeError(
                                f"Oracle Flashback CDC {str(op).upper()} event has no usable primary key; "
                                "refusing to advance the SCN watermark."
                            )
                        if key in seen_keys:
                            raise RuntimeError(
                                "Oracle Flashback CDC found multiple versions of the same primary key "
                                "in one poll; refusing to apply reordered changes or advance the SCN. "
                                "Use LogMiner or recover with a consistent resnapshot."
                            )
                        seen_keys.add(key)
                        if str(op).upper() == "D":
                            deletes.append(key)
                        elif str(op).upper() == "I":
                            inserts.append(clean)
                        else:
                            updates.append(clean)
                    # Incomplete page means the SCN window was fully drained.
                    next_scn = max(next_scn, head_scn)
        except RuntimeError:
            raise
        except Exception as exc:
            logger.warning("Oracle flashback poll failed for %s: %s", self.table, exc)
            raise

        self.phase = "streaming"
        token = encode_oracle_resume_token(
            next_scn, table=self.table, phase="streaming",
            schema=self.schema, primary_key=self.primary_key,
        )
        if inserts or updates or deletes:
            yield ChangeBatch(inserts=inserts, updates=updates, deletes=deletes, resume_token=token)
        else:
            yield ChangeBatch(resume_token=token)

    def ack(self, resume_token: Any = None) -> None:
        if resume_token:
            state = decode_oracle_resume_token(str(resume_token))
            self._validate_checkpoint_identity(state)
            self.scn = int(state.get("scn") or self.scn)
            self.phase = str(state.get("phase") or self.phase)
            self.snapshot_offset = int(state.get("offset") or 0)
            self.snapshot_last_pk = str(state.get("last_pk") or "")
            self.snapshot_pinned = state.get("snapshot_pinned") is True

    def lag_seconds(self) -> float | None:
        if self._last_event_at is None:
            return None
        return max(0.0, (datetime.now(timezone.utc) - self._last_event_at).total_seconds())

    def replication_lag_seconds(self) -> float | None:
        return self.lag_seconds()
