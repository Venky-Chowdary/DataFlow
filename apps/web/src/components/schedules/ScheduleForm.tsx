import { FormEvent, useEffect, useMemo, useRef, useState } from "react";
import { fetchWorkspaceSettings, introspectTransferEndpoints } from "../../lib/api";
import { resolveDriverType } from "../../lib/connectorTypes";
import { ObjectNameCombobox } from "../transfer/ObjectNameCombobox";
import { sourceTableMissingFromCatalog } from "../../lib/sourceObjectPick";
import { DtIcon } from "../DtIcon";
import { Button } from "../ui/Button";
import { ConnectorSelect } from "../ui/ConnectorSelect";
import { SqlEditor } from "../ui/SqlEditor";
import { CadenceTiles } from "../ui/CadenceTiles";
import { NextRunsPreview } from "./NextRunsPreview";
import { ContractBindField } from "../contracts/ContractBindField";
import { CURSOR_SEMANTICS, CURSOR_SEMANTICS_LABELS } from "../../lib/cursorSemantics";
import {
  scheduleCreatePlanFields,
  scheduleCursorRequired,
  scheduleFormDuplicatePolicy,
  scheduleModeDefaultPolicyLabel,
  schedulePrimaryKeyRequired,
  scheduleSaveBlockedReason,
  scheduleSaveBlockers,
} from "../../lib/scheduleFormReadiness";
import {
  DATE_LOCALES,
  DEFAULT_SYNC_MODE_IDS,
  NUMBER_LOCALES,
  SCHEMA_POLICIES,
  SYNC_MODE_META,
  VALIDATION_MODES,
  availableSyncModes,
  schemaPolicyHonestyLine,
  type DateLocaleId,
  type NumberLocaleId,
} from "../../lib/transferConstants";
import {
  isSqlServerCdcSource,
  namedCdcRowFilter,
  namedStudioDateLocale,
  namedStudioNumberLocale,
  schemaPolicyBackfills,
  scheduleCreateMustPauseWithoutMappings,
  studioScheduleCdcExtras,
  studioSchedulePolicies,
  writeViaStagingSupported,
  type CdcRowFilterId,
} from "../../lib/studioDataRules";
import type {
  Connector,
  PipelineSchedule,
  ScheduleInput,
  ScheduleIntervals,
} from "../../lib/types";
import { storedSchedulePreset } from "../../lib/scheduleCadence";
import { contractsDeleteMode, mirrorDeleteText } from "../../lib/mirrorDeleteMode";
import {
  CDC_DELIVERY_AT_LEAST_ONCE,
  exactlyOnceWiredDest,
  namedCdcDeliveryGuarantee,
  studioDeliveryGuarantee,
  type CdcDeliveryGuarantee,
} from "../../lib/cdcExactlyOnce";
import {
  formatValidateIdentitySummary,
  shortHash,
} from "../../lib/studioValidateIdentity";

interface ScheduleFormProps {
  connectors: Connector[];
  intervals: ScheduleIntervals | null;
  /** When present the form edits an existing schedule; otherwise it creates one. */
  initial?: PipelineSchedule | null;
  saving?: boolean;
  onSubmit: (input: Partial<ScheduleInput>) => void;
  onCancel: () => void;
  onOpenStudio?: () => void;
  /** Edit of a mapping-less schedule: plan it server-side (mapping + Validate). */
  onPlanMappings?: () => void;
}

const COMMON_TIMEZONES = [
  "UTC",
  "America/New_York",
  "America/Chicago",
  "America/Denver",
  "America/Los_Angeles",
  "America/Sao_Paulo",
  "Europe/London",
  "Europe/Paris",
  "Europe/Berlin",
  "Asia/Kolkata",
  "Asia/Singapore",
  "Asia/Tokyo",
  "Australia/Sydney",
];

export function ScheduleForm({ connectors, intervals, initial, saving, onSubmit, onCancel, onOpenStudio, onPlanMappings }: ScheduleFormProps) {
  const isEdit = Boolean(initial);
  const mappingCount = initial?.mapping_count ?? (Array.isArray(initial?.mappings) ? initial.mappings.length : 0);
  const missingValidateMappings = scheduleCreateMustPauseWithoutMappings(mappingCount);
  const [name, setName] = useState(initial?.name ?? "");
  const [sourceId, setSourceId] = useState(initial?.source_connector_id ?? connectors[0]?.id ?? "");
  const [sourceTable, setSourceTable] = useState(initial?.source_table ?? "");
  const [destId, setDestId] = useState(initial?.dest_connector_id ?? connectors[1]?.id ?? connectors[0]?.id ?? "");
  const [destTable, setDestTable] = useState(initial?.dest_table ?? "");

  // Cadence
  const [cadenceMode, setCadenceMode] = useState<"preset" | "cron">(initial?.cron ? "cron" : "preset");
  const [interval, setIntervalValue] = useState<"hourly" | "daily" | "weekly">(
    storedSchedulePreset(initial),
  );
  const [cron, setCron] = useState(initial?.cron ?? "");
  const [timezone, setTimezoneValue] = useState(initial?.timezone ?? "UTC");
  const timezoneTouched = useRef(Boolean(initial));
  const setTimezone = (next: string) => {
    timezoneTouched.current = true;
    setTimezoneValue(next);
  };
  // A new schedule starts in the workspace's time zone (Settings), not UTC.
  useEffect(() => {
    if (timezoneTouched.current) return;
    let live = true;
    fetchWorkspaceSettings()
      .then((settings) => {
        const zone = String(settings?.timezone || "").trim();
        if (live && zone && !timezoneTouched.current) setTimezoneValue(zone);
      })
      .catch(() => {
        /* keep UTC: the form says which zone it uses */
      });
    return () => {
      live = false;
    };
  }, []);

  // Sync
  const [syncMode, setSyncMode] = useState(initial?.sync_mode ?? "full_refresh_overwrite");
  const [cursorColumn, setCursorColumn] = useState(initial?.cursor_column ?? "");
  const [cursorSemantics, setCursorSemantics] = useState(initial?.cursor_semantics ?? "");
  const [primaryKey, setPrimaryKey] = useState(initial?.primary_key ?? "");
  // An empty stored policy stays empty (the mode's own default, R6) until the
  // operator picks one: turning it into "upsert" on save changed a keyed
  // incremental_append schedule from keeping every version to merging.
  const [duplicatePolicy, setDuplicatePolicy] = useState(
    scheduleFormDuplicatePolicy(initial?.duplicate_policy),
  );
  const [inFileDedupe, setInFileDedupe] = useState(
    (initial?.in_file_dedupe || "block").replace(/-/g, "_") === "keep_last" ? "keep_last" : "block",
  );
  const [fileWaitSeconds, setFileWaitSeconds] = useState(
    Math.max(0, Number(initial?.file_wait_seconds || 0) || 0),
  );
  const [sourceReadMode, setSourceReadMode] = useState(initial?.source_read_mode || "table");
  const [procedureText, setProcedureText] = useState(
    initial?.procedure_call || initial?.source_query || "",
  );
  const [validationMode, setValidationMode] = useState(initial?.validation_mode ?? "balanced");
  const [schemaPolicy, setSchemaPolicy] = useState(initial?.schema_policy ?? "propagate_columns");
  const [backfill, setBackfill] = useState(initial?.backfill_new_fields ?? false);
  const [deliveryGuarantee, setDeliveryGuarantee] = useState<CdcDeliveryGuarantee>(
    namedCdcDeliveryGuarantee(initial?.delivery_guarantee),
  );
  const [snapshotMode, setSnapshotMode] = useState(initial?.snapshot_mode || "initial");
  const [allowAppendOnly, setAllowAppendOnly] = useState(Boolean(initial?.allow_append_only));
  const [cdcRowFilter, setCdcRowFilter] = useState<CdcRowFilterId>(
    namedCdcRowFilter(initial?.cdc_row_filter),
  );
  const [multiSubnetFailover, setMultiSubnetFailover] = useState(
    Boolean(initial?.multi_subnet_failover),
  );
  const [writeViaStaging, setWriteViaStaging] = useState(Boolean(initial?.write_via_staging));
  const [priorityColumn, setPriorityColumn] = useState(initial?.priority_column ?? "");
  const [priorityDirection, setPriorityDirection] = useState<"asc" | "desc">(
    initial?.priority_direction === "asc" ? "asc" : "desc",
  );
  const [rowLimit, setRowLimit] = useState(Math.max(0, Number(initial?.row_limit || 0) || 0));
  const [dateLocale, setDateLocale] = useState<DateLocaleId>(namedStudioDateLocale(initial?.date_locale));
  const [numberLocale, setNumberLocale] = useState<NumberLocaleId>(
    namedStudioNumberLocale(initial?.number_locale),
  );

  // Retry & notifications
  const [maxRetries, setMaxRetries] = useState(initial?.max_retries ?? 2);
  const [retryBackoff, setRetryBackoff] = useState(initial?.retry_backoff_seconds ?? 30);
  const [notifyFailure, setNotifyFailure] = useState(initial?.notify_on_failure ?? true);
  const [notifySuccess, setNotifySuccess] = useState(initial?.notify_on_success ?? false);

  // Data contract (governance)
  const [contractId, setContractId] = useState(initial?.contract_id ?? "");
  const [requireSigned, setRequireSigned] = useState(
    initial?.require_signed_contract ?? Boolean(initial?.contract_id),
  );
  const [requireReversibility, setRequireReversibility] = useState(Boolean(initial?.require_reversibility));

  const [sourceObjectNames, setSourceObjectNames] = useState<string[]>([]);
  const [destObjectNames, setDestObjectNames] = useState<string[]>([]);
  const [listingSourceObjects, setListingSourceObjects] = useState(false);

  const sourceConnector = connectors.find((c) => c.id === sourceId);
  const destConnector = connectors.find((c) => c.id === destId);
  const stagingSupported = writeViaStagingSupported(destConnector?.type);
  const callable = sourceReadMode === "procedure" || sourceReadMode === "query";
  const syncModes = useMemo(() => {
    const offered = availableSyncModes({
      // The capabilities sync-mode table is keyed by driver type (CLM-8).
      destDriver: resolveDriverType(destConnector?.type || "") || destConnector?.type || "",
      sourceDriver: sourceConnector?.type || "",
      sourceKind: "database",
      isMultiStream: false,
      sourceReadMode,
    });
    const offeredIds = new Set<string>(offered.map((m) => m.id));
    return (intervals?.sync_modes?.length ? intervals.sync_modes : DEFAULT_SYNC_MODE_IDS).filter((mode) => {
      if (mode === "incremental") {
        return offeredIds.has("incremental_append") || offeredIds.has("incremental_deduped");
      }
      return offeredIds.has(mode);
    });
  }, [destConnector?.type, intervals?.sync_modes, sourceConnector?.type, sourceReadMode]);
  const showCursor =
    syncMode === "incremental_append" ||
    syncMode === "incremental_deduped" ||
    syncMode === "incremental" || // legacy schedules
    syncMode === "cdc";
  const showPrimaryKey =
    showCursor ||
    syncMode === "incremental_deduped" ||
    syncMode === "scd2" ||
    syncMode === "mirror" ||
    duplicatePolicy === "" ||
    duplicatePolicy === "upsert" ||
    duplicatePolicy === "skip_duplicates";

  useEffect(() => {
    if (!syncModes.includes(syncMode as typeof syncModes[number])) {
      setSyncMode("full_refresh_overwrite");
    }
  }, [syncMode, syncModes]);

  useEffect(() => {
    if (!stagingSupported && writeViaStaging) {
      setWriteViaStaging(false);
    }
  }, [stagingSupported, writeViaStaging]);

  useEffect(() => {
    if (!sourceId || !sourceConnector || callable) {
      setSourceObjectNames([]);
      return;
    }
    let cancelled = false;
    setListingSourceObjects(true);
    void introspectTransferEndpoints({
      source: {
        kind: "database",
        format: sourceConnector.type,
        connector_id: sourceId,
        database: sourceConnector.database,
      },
      destination: { kind: "file_export", format: "json" },
    })
      .then(({ source: intro }) => {
        if (cancelled) return;
        setSourceObjectNames(
          (intro.objects ?? []).map((o) => (o.name || "").trim()).filter(Boolean),
        );
      })
      .catch(() => {
        if (!cancelled) setSourceObjectNames([]);
      })
      .finally(() => {
        if (!cancelled) setListingSourceObjects(false);
      });
    return () => {
      cancelled = true;
    };
  }, [sourceId, sourceConnector, callable]);

  useEffect(() => {
    if (!destId || !destConnector) {
      setDestObjectNames([]);
      return;
    }
    let cancelled = false;
    void introspectTransferEndpoints({
      source: { kind: "file_export", format: "json" },
      destination: {
        kind: "database",
        format: destConnector.type,
        connector_id: destId,
        database: destConnector.database,
      },
    })
      .then(({ destination: intro }) => {
        if (cancelled) return;
        setDestObjectNames(
          (intro.objects ?? []).map((o) => (o.name || "").trim()).filter(Boolean),
        );
      })
      .catch(() => {
        if (!cancelled) setDestObjectNames([]);
      });
    return () => {
      cancelled = true;
    };
  }, [destId, destConnector]);

  const [contractBlock, setContractBlock] = useState("");

  const sourceStreamLabel = callable
    ? (sourceReadMode === "procedure" ? "procedure stream" : "query stream")
    : sourceConnector?.type === "mongodb" ? "collection" : "table";
  const destStreamLabel = destConnector?.type === "mongodb" ? "collection" : "table";

  const timezoneOptions = useMemo(() => {
    const set = new Set(COMMON_TIMEZONES);
    if (timezone) set.add(timezone);
    return [...set];
  }, [timezone]);

  const backoffPreview = useMemo(() => {
    if (maxRetries <= 0) return "No retries — the run fails immediately on error.";
    const delays = Array.from({ length: Math.min(maxRetries, 3) }, (_, i) => `${retryBackoff * (i + 1)}s`);
    const suffix = maxRetries > 3 ? ", …" : "";
    return `Up to ${maxRetries} retr${maxRetries === 1 ? "y" : "ies"} — linear backoff before attempts: ${delays.join(", ")}${suffix}.`;
  }, [maxRetries, retryBackoff]);

  // One answer for "can this be saved?" and "what is missing?" (QA D344,
  // PR 435): the disabled Save button says why, and the field it needs is
  // marked. The rules mirror the API (lib/scheduleFormReadiness.ts).
  const serverPlans = !isEdit || mappingCount <= 0;
  const saveBlockers = scheduleSaveBlockers({
    name,
    sourceId,
    destId,
    sourceTable,
    destTable,
    callable,
    procedureText,
    cadenceMode,
    cron,
    syncMode,
    duplicatePolicy,
    primaryKey,
    contractBlock,
    cursorColumn: showCursor ? cursorColumn : "",
    sourceType: String(sourceConnector?.type ?? ""),
    serverPlans,
  });
  const canSubmit = saveBlockers.length === 0;
  const saveBlockedReason = connectors.length < 2
    ? "To save: add a source and a destination connection first."
    : scheduleSaveBlockedReason(saveBlockers);
  const missingField = new Set(saveBlockers.map((b) => b.field));
  const primaryKeyRequired = schedulePrimaryKeyRequired(duplicatePolicy);
  const cursorRequired = showCursor && scheduleCursorRequired({
    syncMode,
    sourceType: String(sourceConnector?.type ?? ""),
    serverPlans,
  });

  const submit = (e: FormEvent) => {
    e.preventDefault();
    if (!canSubmit) return;
    const writeKnobs = studioSchedulePolicies({
      validationMode,
      schemaPolicy,
      backfillNewFields: backfill,
      writeViaStaging: writeViaStaging && stagingSupported,
      priorityColumn,
      priorityDirection,
      rowLimit,
      dateLocale,
      numberLocale,
      syncMode,
      snapshotMode,
    });
    onSubmit({
      name: name.trim(),
      source_connector_id: sourceId,
      source_table: sourceTable.trim(),
      dest_connector_id: destId,
      dest_table: destTable.trim(),
      interval,
      interval_preset: interval,
      cron: cadenceMode === "cron" ? cron.trim() : "",
      timezone,
      sync_mode: syncMode,
      validation_mode: writeKnobs.validation_mode || validationMode,
      schema_policy: writeKnobs.schema_policy || schemaPolicy,
      backfill_new_fields: writeKnobs.backfill_new_fields,
      write_via_staging: writeKnobs.write_via_staging,
      priority_column: writeKnobs.priority_column,
      priority_direction: writeKnobs.priority_direction,
      row_limit: writeKnobs.row_limit,
      date_locale: writeKnobs.date_locale,
      number_locale: writeKnobs.number_locale,
      delivery_guarantee: studioDeliveryGuarantee({
        syncMode,
        deliveryGuarantee,
        callableSource: callable,
      }),
      snapshot_mode: writeKnobs.snapshot_mode ?? "",
      ...studioScheduleCdcExtras({
        syncMode,
        allowAppendOnly,
        cdcRowFilter,
        multiSubnetFailover,
      }),
      cursor_column: showCursor ? cursorColumn.trim() : "",
      cursor_semantics: showCursor ? cursorSemantics : "",
      primary_key: showPrimaryKey ? primaryKey.trim() : "",
      duplicate_policy: duplicatePolicy,
      in_file_dedupe: inFileDedupe,
      file_wait_seconds: Math.max(0, Math.floor(fileWaitSeconds) || 0),
      source_read_mode: sourceReadMode,
      procedure_call: sourceReadMode === "procedure" ? procedureText.trim() : "",
      source_query: sourceReadMode === "query" ? procedureText.trim() : "",
      procedure_params: initial?.procedure_params || {},
      max_retries: maxRetries,
      retry_backoff_seconds: retryBackoff,
      notify_on_failure: notifyFailure,
      notify_on_success: notifySuccess,
      contract_id: contractId.trim(),
      require_signed_contract: requireSigned && Boolean(contractId.trim()),
      require_reversibility: requireReversibility,
      // A new schedule with no mapping contract is planned server-side (the
      // Studio plan: mapping + Validate) and saved only when it would run.
      ...scheduleCreatePlanFields(isEdit, mappingCount),
      // Never PATCH empty Validate hashes — "" is not None and wipes Studio stamps.
    });
  };

  const validateIdentity = formatValidateIdentitySummary(initial);

  return (
    <form className="df2-sched-form" onSubmit={submit}>
      <div className="df2-field">
        <label className="df2-label" htmlFor="sched-name">Schedule name</label>
        <input id="sched-name" className="df2-input" value={name} onChange={(e) => setName(e.target.value)} placeholder="Nightly orders sync" required />
      </div>
      {missingValidateMappings && (
        <div className="df2-sched-mapping-gap" role="status">
          <p className="df2-field-hint">
            {isEdit
              ? "This pipeline has no persisted Validate mappings, so Run now cannot start it. Plan mappings maps the columns and runs Validate for this source and destination; enable the schedule to resume its cadence. Or map it yourself in Transfer Studio."
              : "Save plans this schedule the way Transfer Studio does: Datawrap reads both schemas, maps the columns and runs Validate, and saves the schedule only if that plan would run. To review the mapping yourself first, open Transfer Studio."}
          </p>
          {isEdit && onPlanMappings && (
            <Button type="button" size="sm" variant="primary" onClick={onPlanMappings}>
              Plan mappings
            </Button>
          )}
          {onOpenStudio && (
            <Button type="button" size="sm" variant={isEdit && onPlanMappings ? "secondary" : "primary"} onClick={onOpenStudio}>
              Open Transfer Studio
            </Button>
          )}
        </div>
      )}
      {isEdit && (
        <p className="df2-field-hint df2-sched-validate-identity" role="status">
          Validate identity{" "}
          {validateIdentity.pinned ? (
            <>
              <code title={validateIdentity.shapeHash || undefined}>
                shape {validateIdentity.shapeHash ? shortHash(validateIdentity.shapeHash) : "—"}
              </code>
              {" · "}
              <code title={validateIdentity.decisionHash || undefined}>
                decision {validateIdentity.decisionHash ? shortHash(validateIdentity.decisionHash) : "—"}
              </code>
              {" · "}
              <code title={validateIdentity.ddlHash || undefined}>
                ddl {validateIdentity.ddlHash ? shortHash(validateIdentity.ddlHash) : "—"}
              </code>
              . Save does not resubmit these hashes.
            </>
          ) : (
            <>not stamped — create from Transfer Studio after Validate. Save does not invent hashes.</>
          )}
        </p>
      )}

      <div className="df2-form-row">
        <ConnectorSelect
          id="sched-src"
          label="Source connector"
          value={sourceId}
          onChange={setSourceId}
          connectors={connectors}
          placeholder={connectors.length ? "Choose the source connection" : "Add a connection first"}
          required
          disabled={connectors.length === 0}
        />
        <div className="df2-field">
          <ObjectNameCombobox
            id="sched-src-table"
            label={`Source ${sourceStreamLabel}`}
            value={sourceTable}
            onChange={setSourceTable}
            options={sourceObjectNames}
            loading={listingSourceObjects}
            allowCreate={false}
            objectNoun={sourceStreamLabel}
            placeholder="Pick a table that exists"
            emptyHint="Studio will not map a table that does not exist."
          />
          {sourceTableMissingFromCatalog(sourceTable, sourceObjectNames) && (
            <p className="df2-field-hint" role="status">
              <code>{sourceTable}</code> is not in the discovered catalog. Save still
              creates a paused draft — Transfer Studio will refuse Map until you pick
              a table that exists.
            </p>
          )}
          <div className="df2-sched-seg" role="radiogroup" aria-label="Source read mode">
            {(["table", "query", "procedure"] as const).map((mode) => (
              <button
                key={mode}
                type="button"
                role="radio"
                aria-checked={sourceReadMode === mode}
                className={sourceReadMode === mode ? "active" : ""}
                onClick={() => setSourceReadMode(mode)}
              >
                {mode === "table" ? "Table" : mode === "query" ? "SQL query" : "Procedure"}
              </button>
            ))}
          </div>
        </div>
        <ConnectorSelect
          id="sched-dst"
          label="Destination connector"
          value={destId}
          onChange={setDestId}
          connectors={connectors}
          placeholder={connectors.length ? "Choose the destination connection" : "Add a connection first"}
          required
          disabled={connectors.length === 0}
        />
        <div className="df2-field">
          <ObjectNameCombobox
            id="sched-dst-table"
            label={`Destination ${destStreamLabel}`}
            value={destTable}
            onChange={setDestTable}
            options={destObjectNames}
            objectNoun={destStreamLabel}
            placeholder="Pick existing or type a new name"
          />
        </div>
      </div>

      {callable && (
        <SqlEditor
          id="sched-callable-sql"
          label={sourceReadMode === "procedure" ? "CALL / EXEC" : "Read-only SELECT"}
          value={procedureText}
          onChange={setProcedureText}
          mode={sourceReadMode === "procedure" ? "procedure" : "query"}
          dialect={sourceConnector?.type}
          placeholder={sourceReadMode === "procedure" ? "CALL get_orders(:since)" : "SELECT id, updated_at FROM orders"}
          hint="Result-set snapshot — one CALL/SELECT, then page the spool. CDC, SCD2, and mirror are refused. Incremental filters cursor > watermark (at-least-once)."
          rows={6}
          required
        />
      )}

      {/* Panel: Cadence */}
      <section className="df2-sched-panel">
        <div className="df2-sched-panel-head">
          <DtIcon name="clock" size={15} />
          <div>
            <strong>Cadence</strong>
            <span>How often this schedule runs. Use a preset or a cron expression.</span>
          </div>
          <div className="df2-sched-toggle" role="tablist" aria-label="Cadence type">
            <button type="button" role="tab" aria-selected={cadenceMode === "preset"} className={cadenceMode === "preset" ? "active" : ""} onClick={() => setCadenceMode("preset")}>Preset</button>
            <button type="button" role="tab" aria-selected={cadenceMode === "cron"} className={cadenceMode === "cron" ? "active" : ""} onClick={() => setCadenceMode("cron")}>Cron</button>
          </div>
        </div>

        {cadenceMode === "preset" ? (
          <>
            <CadenceTiles value={interval} onChange={setIntervalValue} />
            <p className="df2-field-hint df2-sched-preset-hint">
              Presets are rolling intervals from the last run (or create) — Daily means ~24 hours later, not a fixed clock time.
              Use <strong>Cron</strong> for “every day at 10:10” (example: <code>10 10 * * *</code>).
            </p>
          </>
        ) : (
          <div className="df2-form-row df2-sched-cron-row">
            <div className="df2-field">
              <label className="df2-label" htmlFor="sched-cron">Cron expression</label>
              <input
                id="sched-cron"
                className="df2-input df2-input-mono"
                value={cron}
                onChange={(e) => setCron(e.target.value)}
                placeholder="10 10 * * *"
                spellCheck={false}
                required
              />
              <span className="df2-field-hint">5-field cron (min hour day month weekday). Example: <code>10 10 * * *</code> = 10:10 every day.</span>
            </div>
            <div className="df2-field">
              <label className="df2-label" htmlFor="sched-tz">Timezone</label>
              <select id="sched-tz" className="df2-input" value={timezone} onChange={(e) => setTimezone(e.target.value)}>
                {timezoneOptions.map((tz) => <option key={tz} value={tz}>{tz}</option>)}
              </select>
              <span className="df2-field-hint">IANA timezone for the cron wall clock (e.g. America/New_York).</span>
            </div>
          </div>
        )}

        <NextRunsPreview
          mode={cadenceMode}
          preset={interval}
          cron={cron}
          timeZone={timezone}
          storedNextRunAt={initial?.next_run_at}
          cadenceChanged={
            !initial
            || cadenceMode !== (initial.cron ? "cron" : "preset")
            || (cadenceMode === "cron" ? cron.trim() !== (initial.cron ?? "").trim() : interval !== storedSchedulePreset(initial))
            || timezone !== (initial.timezone ?? "UTC")
          }
          paused={isEdit ? initial?.enabled === false : missingValidateMappings}
        />
      </section>

      {/* Panel: Sync mode */}
      <section className="df2-sched-panel">
        <div className="df2-sched-panel-head">
          <DtIcon name="transfer" size={15} />
          <div>
            <strong>Sync mode</strong>
            <span>How rows are read from the source and written to the destination.</span>
          </div>
        </div>
        <div className="df2-policy-options df2-sched-sync-options">
          {syncModes.map((mode) => {
            const meta = SYNC_MODE_META[mode] ?? { label: mode, detail: "" };
            return (
              <button
                key={mode}
                type="button"
                className={`df2-policy-option ${syncMode === mode ? "active" : ""}`}
                onClick={() => setSyncMode(mode)}
                aria-pressed={syncMode === mode}
              >
                <strong>{meta.label}</strong>
                <span>{meta.detail}</span>
              </button>
            );
          })}
        </div>

        {(showCursor || showPrimaryKey) && (
          <div className="df2-form-row df2-sched-cursor-row">
            {showCursor && (
              <div className="df2-field">
                <label className="df2-label" htmlFor="sched-cursor">
                  Cursor column{cursorRequired ? " (required)" : ""}
                </label>
                <input
                  id="sched-cursor"
                  className="df2-input"
                  value={cursorColumn}
                  onChange={(e) => setCursorColumn(e.target.value)}
                  placeholder="updated_at"
                  required={cursorRequired}
                  aria-required={cursorRequired}
                  aria-invalid={missingField.has("sched-cursor") || undefined}
                />
                <span className="df2-field-hint">
                  {syncMode === "cdc"
                    ? "Optional for CDC: the change log is the position, so Validate does not need a column."
                    : cursorRequired
                      ? "Watermark column tracked between runs. Required: this schedule replays its saved plan, and Validate refuses incremental without one."
                      : "Watermark column tracked between runs for incremental sync. Optional here: when it is empty, planning picks the table's single change-time column or tells you to name one."}
                </span>
              </div>
            )}
            {showCursor && (
              <div className="df2-field">
                <label className="df2-label" htmlFor="sched-cursor-semantics">Cursor meaning</label>
                <select
                  id="sched-cursor-semantics"
                  className="df2-input"
                  value={cursorSemantics}
                  onChange={(e) => setCursorSemantics(e.target.value)}
                >
                  <option value="">Not declared</option>
                  {CURSOR_SEMANTICS.map((value) => (
                    <option key={value} value={value}>{CURSOR_SEMANTICS_LABELS[value]}</option>
                  ))}
                </select>
                <span className="df2-field-hint">
                  What the source does to this column. Strict validation refuses an undeclared cursor on
                  a mode that promises update capture, so an unattended run cannot silently miss changed rows.
                </span>
              </div>
            )}
            {showPrimaryKey && (
              <div className="df2-field">
                <label className="df2-label" htmlFor="sched-pk">Primary key{primaryKeyRequired ? " (required)" : ""}</label>
                <input
                  id="sched-pk"
                  className="df2-input"
                  value={primaryKey}
                  onChange={(e) => setPrimaryKey(e.target.value)}
                  placeholder="id"
                  required={primaryKeyRequired}
                  aria-required={primaryKeyRequired}
                  aria-invalid={missingField.has("sched-pk") || undefined}
                />
                <span className="df2-field-hint">
                  {(syncMode === "scd2"
                    ? "SCD2 versions by this business key."
                    : syncMode === "mirror"
                      ? `Mirror matches rows by this key. ${mirrorDeleteText(contractsDeleteMode(initial?.stream_contracts))}`
                      : "Enables dedupe / upsert into the destination.")
                    + (primaryKeyRequired
                      ? " Required unless Duplicate policy is Append."
                      : syncMode === "scd2" || syncMode === "mirror"
                        ? " Empty uses the source table's primary key; Validate refuses when there is none."
                        : "")}
                </span>
              </div>
            )}
          </div>
        )}

        <div className="df2-form-row">
          <div className="df2-field">
            <label className="df2-label" htmlFor="sched-duplicate-policy">Duplicate policy</label>
            <select
              id="sched-duplicate-policy"
              className="df2-input"
              value={duplicatePolicy}
              onChange={(e) => setDuplicatePolicy(e.target.value)}
            >
              <option value="">{scheduleModeDefaultPolicyLabel(syncMode)}</option>
              <option value="upsert">Upsert — update existing keys</option>
              <option value="skip_duplicates">Skip duplicates — insert only new keys</option>
              <option value="append">Append — keep duplicate rows</option>
            </select>
            <span className="df2-field-hint">
              {syncMode === "incremental_append"
                ? "Mode default keeps every version of a key. Choose Upsert to keep one row per key."
                : "Mode default upserts on the key when one is set. Append keeps duplicate rows."}
            </span>
          </div>
          <div className="df2-field">
            <label className="df2-label" htmlFor="sched-in-file-dedupe">In-file duplicates</label>
            <select
              id="sched-in-file-dedupe"
              className="df2-input"
              value={inFileDedupe}
              onChange={(e) => setInFileDedupe(e.target.value)}
            >
              <option value="block">Block the file</option>
              <option value="keep_last">Keep the last row for each key</option>
            </select>
          </div>
          <div className="df2-field">
            <label className="df2-label" htmlFor="sched-file-wait">Wait for file (seconds)</label>
            <input
              id="sched-file-wait"
              className="df2-input"
              type="number"
              min={0}
              max={86400}
              value={fileWaitSeconds}
              onChange={(e) => setFileWaitSeconds(Number(e.target.value) || 0)}
            />
            <span className="df2-field-hint">
              How long a glob pickup waits before expected file not arrived.
            </span>
          </div>
        </div>

        {syncMode === "cdc" && (
          <div className="df2-field">
            <label className="df2-label" htmlFor="sched-delivery">CDC delivery guarantee</label>
            <select
              id="sched-delivery"
              className="df2-input"
              value={deliveryGuarantee}
              onChange={(e) => setDeliveryGuarantee(
                e.target.value === "exactly_once" && exactlyOnceWiredDest(destConnector?.type) && !callable
                  ? "exactly_once"
                  : CDC_DELIVERY_AT_LEAST_ONCE,
              )}
            >
              <option value="at_least_once">at_least_once — default PK upsert</option>
              <option value="exactly_once" disabled={callable || !exactlyOnceWiredDest(destConnector?.type)}>
                {exactlyOnceWiredDest(destConnector?.type) && !callable
                  ? "exactly_once — dest-owned watermark transaction"
                  : "exactly_once — not available (this destination is not transactional)"}
              </option>
            </select>
            <span className="df2-field-hint">
              {callable
                ? "Procedure/query sources stay at-least-once — CALL is not a dest-owned watermark log."
                : exactlyOnceWiredDest(destConnector?.type)
                  ? "Default stays at-least-once. Exactly-once commits apply and a dest watermark in one transaction."
                  : "Default stays at-least-once. Exactly-once fails closed on this destination."}
            </span>
            <label className="df2-label" htmlFor="sched-snapshot" style={{ marginTop: "0.75rem" }}>
              CDC snapshot mode
            </label>
            <select
              id="sched-snapshot"
              className="df2-input"
              value={snapshotMode}
              onChange={(e) => setSnapshotMode(e.target.value)}
            >
              <option value="initial">initial — snapshot if no watermark (Debezium default)</option>
              <option value="always">always — snapshot every run, then stream</option>
              <option value="never">never — stream only (requires existing watermark)</option>
              <option value="initial_only">initial_only — snapshot then stop</option>
              <option value="when_needed">when_needed — snapshot if resume missing/broken</option>
            </select>
            <span className="df2-field-hint">
              Same Debezium modes as Destination Advanced. The hourly beat replays this —
              it does not silently fall back to initial.
            </span>
            <label className="df2-sched-check" style={{ marginTop: "0.75rem" }}>
              <input
                type="checkbox"
                checked={allowAppendOnly && deliveryGuarantee !== "exactly_once"}
                disabled={deliveryGuarantee === "exactly_once"}
                onChange={(e) => setAllowAppendOnly(e.target.checked)}
              />
              Allow append-only CDC
            </label>
            <span className="df2-field-hint">
              Same as Destination Advanced. Redelivery will duplicate rows — not idempotent.
              Prefer a PK upsert sink. The hourly beat must replay this or CDC refuses.
            </span>
            {isSqlServerCdcSource(sourceConnector?.type) && (
              <>
                <label className="df2-sched-check">
                  <input
                    type="checkbox"
                    checked={multiSubnetFailover}
                    onChange={(e) => setMultiSubnetFailover(e.target.checked)}
                  />
                  SQL Server MultiSubnetFailover
                </label>
                <span className="df2-field-hint">
                  Always On AG listener reconnect. Does not invent continuous CDC across a retention gap.
                </span>
                <label className="df2-label" htmlFor="sched-cdc-filter">SQL Server CDC row filter</label>
                <select
                  id="sched-cdc-filter"
                  className="df2-input"
                  value={cdcRowFilter}
                  onChange={(e) => setCdcRowFilter(namedCdcRowFilter(e.target.value))}
                >
                  <option value="all">all — every change row</option>
                  <option value="all update old">all update old — pair before-image on updates</option>
                  <option value="net">net — net changes TVF</option>
                </select>
              </>
            )}
          </div>
        )}

        <div className="df2-form-row">
          <div className="df2-field">
            <label className="df2-label">Validation mode</label>
            <div className="df2-sched-seg" role="radiogroup" aria-label="Validation mode">
              {VALIDATION_MODES.map((v) => (
                <button
                  key={v.id}
                  type="button"
                  role="radio"
                  aria-checked={validationMode === v.id}
                  className={validationMode === v.id ? "active" : ""}
                  onClick={() => setValidationMode(v.id)}
                >
                  {v.label}
                </button>
              ))}
            </div>
          </div>
          <div className="df2-field">
            <label className="df2-label" htmlFor="sched-schema">Schema change policy</label>
            <select id="sched-schema" className="df2-input" value={schemaPolicy} onChange={(e) => setSchemaPolicy(e.target.value)}>
              {SCHEMA_POLICIES.map((p) => <option key={p.id} value={p.id}>{p.label}</option>)}
            </select>
            <span className="df2-field-hint">{schemaPolicyHonestyLine(schemaPolicy)}</span>
            <label className="df2-sched-check">
              <input
                type="checkbox"
                checked={backfill && schemaPolicyBackfills(schemaPolicy)}
                disabled={!schemaPolicyBackfills(schemaPolicy)}
                onChange={(e) => setBackfill(e.target.checked)}
              />
              Backfill new fields on schema change
            </label>
            <label className={`df2-sched-check${stagingSupported ? "" : " is-disabled"}`}>
              <input
                type="checkbox"
                checked={writeViaStaging && stagingSupported}
                disabled={!stagingSupported}
                onChange={(e) => setWriteViaStaging(e.target.checked)}
              />
              Write via staging
            </label>
            <span className="df2-field-hint">
              {stagingSupported
                ? "Load into a staging table next to the destination first, then promote only clean rows. Same as Destination Advanced. Promote is at-least-once."
                : "Unavailable for this destination — SQL table engines only (PostgreSQL, MySQL, Snowflake, BigQuery, …)."}
            </span>
          </div>
        </div>

        <div className="df2-adv-load-controls">
          <h4 className="df2-adv-section-title">Load controls</h4>
          <p className="df2-field-hint">
            Same knobs as Destination Advanced. The hourly beat replays them — an edit must send them or they vanish.
          </p>
          <div className="df2-adv-load-grid">
            <div className="df2-field">
              <label className="df2-label" htmlFor="sched-priority-col">Priority column</label>
              <input
                id="sched-priority-col"
                className="df2-input"
                value={priorityColumn}
                onChange={(e) => setPriorityColumn(e.target.value)}
                placeholder="updated_at"
              />
              <span className="df2-field-hint">Sort source rows by this column before write. Empty = source order.</span>
            </div>
            <div className="df2-field">
              <label className="df2-label" htmlFor="sched-priority-dir">Direction</label>
              <select
                id="sched-priority-dir"
                className="df2-input"
                value={priorityDirection}
                disabled={!priorityColumn.trim()}
                onChange={(e) => setPriorityDirection(e.target.value === "asc" ? "asc" : "desc")}
              >
                <option value="desc">Highest first</option>
                <option value="asc">Lowest first</option>
              </select>
            </div>
            <div className="df2-field">
              <label className="df2-label" htmlFor="sched-row-limit">Row limit</label>
              <input
                id="sched-row-limit"
                className="df2-input"
                type="number"
                min={0}
                step={1000}
                value={rowLimit || ""}
                placeholder="0 = no limit"
                onChange={(e) => setRowLimit(Math.max(0, Number(e.target.value) || 0))}
              />
              <span className="df2-field-hint">0 means all rows. Validate names this cap as G17 — it is not silent truncation.</span>
            </div>
          </div>
          <div className="df2-form-row">
            <div className="df2-field">
              <label className="df2-label" htmlFor="sched-date-locale">Date locale</label>
              <select
                id="sched-date-locale"
                className="df2-input"
                value={dateLocale}
                onChange={(e) => setDateLocale(namedStudioDateLocale(e.target.value))}
              >
                {DATE_LOCALES.map((loc) => (
                  <option key={loc.id || "auto"} value={loc.id}>{loc.label}</option>
                ))}
              </select>
              <span className="df2-field-hint">
                Same as Destination Advanced. Auto infers from unambiguous rows. Set DMY or MDY when 5/8/1967 is all-ambiguous.
              </span>
            </div>
            <div className="df2-field">
              <label className="df2-label" htmlFor="sched-number-locale">Number locale</label>
              <select
                id="sched-number-locale"
                className="df2-input"
                value={numberLocale}
                onChange={(e) => setNumberLocale(namedStudioNumberLocale(e.target.value))}
              >
                {NUMBER_LOCALES.map((loc) => (
                  <option key={loc.id || "auto"} value={loc.id}>{loc.label}</option>
                ))}
              </select>
              <span className="df2-field-hint">
                Auto will not guess a lone 1,234. Set US or EU so the hourly beat parses the same way as Validate.
              </span>
            </div>
          </div>
        </div>
      </section>

      {/* Panel: Data contract */}
      <section className="df2-sched-panel">
        <div className="df2-sched-panel-head">
          <DtIcon name="shield" size={15} />
          <div>
            <strong>Data contract &amp; reversibility</strong>
            <span>Fail-closed requirements for unattended runs: a signed schema agreement, and a reversible write.</span>
          </div>
        </div>
        <ContractBindField
          idPrefix="sched"
          contractId={contractId}
          requireSigned={requireSigned}
          onContractIdChange={setContractId}
          onRequireSignedChange={setRequireSigned}
          onBlockReasonChange={setContractBlock}
        />
        <label className="df2-sched-check">
          <input
            type="checkbox"
            checked={requireReversibility}
            onChange={(e) => setRequireReversibility(e.target.checked)}
            aria-describedby="sched-require-reversibility-hint"
          />
          Require reversibility before each run (fail-closed)
        </label>
        <span id="sched-require-reversibility-hint" className="df2-field-hint">
          Blocks a scheduled run unless every table it writes can give the source data back (gate G24R). A lossy
          mapping, a row cap, a source filter or a recipe step that changes rows blocks it.
        </span>
      </section>

      {/* Panel: Retry & notifications */}
      <section className="df2-sched-panel">
        <div className="df2-sched-panel-head">
          <DtIcon name="shield" size={15} />
          <div>
            <strong>Retry &amp; notifications</strong>
            <span>Resilience on failure and who gets told about run outcomes.</span>
          </div>
        </div>
        <div className="df2-form-row">
          <div className="df2-field">
            <label className="df2-label" htmlFor="sched-retries">Max retries</label>
            <input
              id="sched-retries"
              type="number"
              min={0}
              max={10}
              className="df2-input"
              value={maxRetries}
              onChange={(e) => setMaxRetries(Math.max(0, Math.min(10, Number(e.target.value) || 0)))}
            />
          </div>
          <div className="df2-field">
            <label className="df2-label" htmlFor="sched-backoff">Retry backoff (seconds)</label>
            <input
              id="sched-backoff"
              type="number"
              min={0}
              max={3600}
              className="df2-input"
              value={retryBackoff}
              onChange={(e) => setRetryBackoff(Math.max(0, Math.min(3600, Number(e.target.value) || 0)))}
            />
          </div>
        </div>
        <p className="df2-field-hint df2-sched-backoff-hint">{backoffPreview}</p>

        <div className="df2-sched-switches">
          <label className="df2-sched-switch-row">
            <span>
              <strong>Notify on failure</strong>
              <small>Alert configured channels when a run fails.</small>
            </span>
            <button type="button" role="switch" aria-checked={notifyFailure} className={`df2-switch ${notifyFailure ? "on" : ""}`} onClick={() => setNotifyFailure((v) => !v)}>
              <span className="df2-switch-thumb" />
            </button>
          </label>
          <label className="df2-sched-switch-row">
            <span>
              <strong>Notify on success</strong>
              <small>Also alert when a run completes cleanly.</small>
            </span>
            <button type="button" role="switch" aria-checked={notifySuccess} className={`df2-switch ${notifySuccess ? "on" : ""}`} onClick={() => setNotifySuccess((v) => !v)}>
              <span className="df2-switch-thumb" />
            </button>
          </label>
        </div>
      </section>

      <div className="df2-card-footer df2-card-footer--form">
        <button type="button" className="df2-btn df2-btn-ghost" onClick={onCancel}>Cancel</button>
        {!saving && saveBlockedReason && (
          <p id="sched-save-why" className="df2-field-hint df2-sched-save-why" role="status">
            {saveBlockedReason}
          </p>
        )}
        <Button
          type="submit"
          variant="primary"
          loading={saving}
          loadingLabel="Saving…"
          disabled={saving || !canSubmit || connectors.length < 2}
          title={saveBlockedReason || undefined}
          aria-describedby={saveBlockedReason ? "sched-save-why" : undefined}
        >
          {isEdit ? "Save changes" : "Save schedule"}
        </Button>
      </div>
    </form>
  );
}
