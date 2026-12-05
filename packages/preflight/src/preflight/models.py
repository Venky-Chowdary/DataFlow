from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class GateStatus(str, Enum):
    PASS = "pass"
    BLOCK = "block"
    SKIP = "skip"
    WARN = "warn"


class GateId(str, Enum):
    G1_SOURCE = "g1_source"
    G2_DESTINATION = "g2_destination"
    G3_SCHEMA_CONTRACT = "g3_schema_contract"
    G4_MAPPING_CONFIDENCE = "g4_mapping_confidence"
    G5_DRY_RUN = "g5_dry_run"
    G6_TARGET_DDL = "g6_target_ddl"
    G7_CAPACITY = "g7_capacity"
    G8_RECONCILIATION = "g8_reconciliation"
    G9_DATA_INTEGRITY = "g9_data_integrity"
    G9_SYNC_CONTRACT = "g9_sync_contract"
    G13_SOURCE_COVERAGE = "g13_source_coverage"
    G14_DESTINATION_REQUIREMENTS = "g14_destination_requirements"
    G15_DEST_EXISTS_SHAPE = "g15_dest_exists_shape"


@dataclass
class GateResult:
    gate_id: GateId
    status: GateStatus
    message: str
    details: dict[str, Any] = field(default_factory=dict)
    duration_ms: float = 0.0


@dataclass
class PreflightResult:
    passed: bool
    gates: list[GateResult]
    blockers: list[GateResult]

    @property
    def passed_count(self) -> int:
        return sum(1 for g in self.gates if g.status == GateStatus.PASS)

    @property
    def total_gates(self) -> int:
        return len(self.gates)


@dataclass
class ColumnSchema:
    name: str
    inferred_type: str
    nullable: bool = True
    samples: list[str] = field(default_factory=list)


@dataclass
class ColumnMapping:
    source: str
    target: str
    confidence: float
    transform: str | None = None
    user_override: bool = False
    reasoning: str = ""
    requires_review: bool = False
    score_gap: float = 1.0
    # Create-new / remap stamp — must survive Validate→probe→integrity.
    target_type: str | None = None
    create_new: bool = False
    # STRUCT/JSON Map policy — optional; gates may surface but write owns materialize.
    struct_policy: str | None = None
    struct_derived: bool = False
    struct_parent: str | None = None
    # Array structural class + operator-approved child table (normalize/hybrid).
    structural_class: str | None = None
    child_table_spec: dict[str, Any] | None = None
    # Fidelity stamps from Map / mapping_fidelity — G4 fail-closed on lossy.
    fidelity: str | None = None
    type_narrowing: bool = False
    # Explicit operator acknowledgment of lossy / narrowing risk (not bare Approve).
    risk_acknowledged: bool = False
    intentional_omit: bool = False
    # Migration Risk Contract (signed dict) — boolean ack alone is incomplete.
    risk_contract: dict[str, Any] | None = None
    # Dest-exists / Map stamps — G15 must see pending extras and false-friends.
    assignment_strategy: str | None = None
    review_kind: str | None = None


@dataclass
class SourceConfig:
    kind: str  # file | database | api
    db_type: str = ""  # connector format, e.g. mongodb, postgresql
    connected: bool = False
    parseable: bool = False
    encoding: str = "utf-8"
    columns: list[ColumnSchema] = field(default_factory=list)
    row_count_estimate: int = 0
    error: str | None = None
    # table | query | procedure — CDC / SCD2 / mirror + callable is refuse-closed.
    source_read_mode: str = ""


@dataclass
class DestinationConfig:
    kind: str
    db_type: str = ""  # connector format, e.g. mongodb, postgresql
    connected: bool = False
    can_create_table: bool = False
    can_write: bool = False
    target_columns: list[ColumnSchema] = field(default_factory=list)
    # Tri-state: True / False / None (probe unknown — never treat as create-new).
    # Default None so omitted fields do not inherit false create-new semantics.
    table_exists: bool | None = None
    error: str | None = None
    # Optional G2 privilege probe metadata (method/status/detail) for UI honesty.
    privilege_probe: dict[str, Any] | None = None
    # Redshift COPY FROM S3 staging-bucket probe. Missing config is not a block
    # (PostgreSQL-wire insert remains valid). Denied is a G2 block.
    redshift_staging_probe: dict[str, Any] | None = None
    # Dest-exists contract inputs (G14/G15). Empty when the host did not introspect.
    column_nullability: dict[str, bool] = field(default_factory=dict)
    column_defaults: dict[str, str] = field(default_factory=dict)
    identity_columns: list[str] = field(default_factory=list)
    generated_columns: list[str] = field(default_factory=list)
    # Live dest column → type. Keys are the dest name list for G14/G15
    # dest-exists honesty. target_columns may be mapping targets only —
    # do not treat them as the full dest when this map is populated.
    column_types: dict[str, str] = field(default_factory=dict)


@dataclass
class TransferPlan:
    source: SourceConfig
    destination: DestinationConfig
    mappings: list[ColumnMapping] = field(default_factory=list)
    required_targets: list[str] = field(default_factory=list)
    dry_run_passed: bool = False
    dry_run_errors: list[str] = field(default_factory=list)
    ddl_compatible: bool = True
    ddl_issues: list[str] = field(default_factory=list)
    estimated_bytes: int = 0
    available_staging_bytes: int = 0
    confidence_threshold: float = 0.85
    validation_mode: str = "strict"
    # Write semantics — uniqueness gates only hard-block when identity is required.
    sync_mode: str = ""
    # Operator identity from stream_contracts (source column name). Empty = infer.
    contract_primary_key: str = ""
    # Live source-catalog PK columns for keyed sync modes whose contract
    # declared none (a CDC schedule created via the bare API carries
    # ``primary_key: ""``). The same fallback Validate/Execute policy gates
    # apply via ``_catalog_pk_for_policy`` — empty means the source had no
    # catalog key or could not be read, and G9 still blocks and names the
    # missing declaration. A contract-declared key is never replaced.
    source_primary_key_columns: list[str] = field(default_factory=list)
    # Introspected destination PK column names (when table exists).
    destination_pk_columns: list[str] = field(default_factory=list)
    destination_table: str = ""
    # Introspected UNIQUE indexes/constraints (columns + optional expression CI flags).
    destination_unique_keys: list[dict[str, Any]] = field(default_factory=list)
    # Optional FK metadata for constraint findings (not a GateId).
    # Shape: {columns, referenced_table, referenced_columns}.
    # Unmapped FK columns block in strict/maximum unless fk_risk_acknowledged —
    # schema coverage only; never invents population orphan proof.
    destination_foreign_keys: list[dict[str, Any]] = field(default_factory=list)
    # Operator acknowledged destination FK mapping risk for this Validate run.
    fk_risk_acknowledged: bool = False
    # Studio stream contracts carried into G9 so composite identity keys
    # (``primary_key: [region, id]``) dedupe on the whole tuple — ACC-03.
    stream_contracts: list[dict[str, Any]] = field(default_factory=list)
    # In-file duplicate policy. ``keep_last`` collapses the sample before
    # uniqueness gates; ``block`` refuses a repeated key.
    in_file_dedupe: str = ""
    # ``exact`` / ``destination``: the key equality keep_last collapses under
    # when the destination would merge distinct key texts (D402). Empty refuses.
    dedupe_key_equality: str = ""
    # The declared dedupe key (source column names, comma separated): keep_last
    # collapses on it, so the dry run checks destination keys on its survivors.
    dedupe_key: str = ""
    # Operator duplicate policy (upsert / dedupe_skip / append). Empty means
    # the sync mode owns uniqueness. Explicit append allows duplicate keys,
    # including on full_refresh_overwrite.
    duplicate_policy: str = ""
    # Native DynamoDB HASH/RANGE and secondary-index scalar constraints.
    destination_dynamo_key_schema: list[dict[str, Any]] = field(default_factory=list)
    destination_dynamo_index_attributes: dict[str, str] = field(default_factory=dict)


@dataclass
class PreflightContext:
    """Runtime adapters injected by connectors (DB probes, parsers)."""

    plan: TransferPlan
    # Validate / Studio sample rows for Gate-5/8/9 dry-run proof (host may override).
    sample_rows: list[dict[str, Any]] = field(default_factory=list)
    # Why the host could not read a sample (named on Gate-8), empty when it did.
    sample_unavailable_reason: str = ""
    # The source was read and holds no row: Gate-5/8/9 prove 0 = 0, not "no sample".
    source_measured_empty: bool = False
    proven_width_narrowings: Any = field(default_factory=dict)
    population_fit_report: Any = None

    def probe_unique_constraint(self, columns: list[str]) -> list[dict[str, Any]]:
        return []

    def run_dry_run(self, sample_size: int = 1000) -> tuple[bool, list[str]]:
        return self.plan.dry_run_passed, self.plan.dry_run_errors

    def run_integrity_audit(self, sample_size: int = 1000) -> dict[str, Any]:
        return {
            "blocks_transfer": True,
            "checks_passed": 0,
            "checks_failed": 0,
            "issues": ["Integrity audit not configured"],
            "summary": "Integrity audit not configured",
            "unproven": True,
        }

    def coercion_report(self) -> dict[str, Any]:
        """Value-level coercion analysis, injected by the host application.

        The base context has no sample rows, so it returns an empty report and
        gates fall back to the declared-type check. Hosts that carry sample rows
        (e.g. DataFlow's ``FilePreflightContext``) override this to predict the
        real write outcome per column and per value.
        """
        return {}
