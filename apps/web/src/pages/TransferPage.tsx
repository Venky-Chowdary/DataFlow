import { useCallback, useEffect, useMemo, useReducer, useRef, useState } from "react";
import { useShellLayoutClass } from "../lib/useShellLayoutClass";
import { routeMessageText, routeOperationLabel, routePlanItemText } from "../lib/routeLabels";
import { searchCatalogNames } from "../lib/schemaBrowse";
import {
  studioReplayExecuteFilter,
  studioReplayFilterConfig,
  studioReplayFilterLine,
  type ScheduleRowFilter,
} from "../lib/scheduleRowFilter";
import { StudioScheduleDialog } from "../components/transfer/StudioScheduleDialog";
import { defaultStudioScheduleDraft, studioScheduleCreatedToast, type StudioScheduleDraft } from "../lib/studioScheduleDraft";
import { JobTheater } from "../components/JobTheater";
import { DtIcon } from "../components/DtIcon";
import { EmptyState } from "../components/ui/EmptyState";
import { ConnectorIcon } from "../app/brand-icons";
import { ConnectorSelect } from "../components/ui/ConnectorSelect";
import { ConnectorListStatus } from "../components/ConnectorListStatus";
import { NO_DEST_KEYS, destKeyColumnsFor, destKeyColumnsFromProbe, type DestKeyColumns } from "../lib/destinationKeyColumns";
import { FilterTabs } from "../components/ui/FilterTabs";
import { SourceKindTiles, type SourceKind } from "../components/ui/SourceKindTiles";
import { StructurePreview } from "../components/ui/StructurePreview";
import { PageFrame } from "../components/ui/PageFrame";
import { PageShell } from "../components/ui/PageShell";
import { WizardSteps } from "../components/ui/WizardSteps";
import { LoadingBlock, Spinner } from "../components/LoadingState";
import { isDevRuntime } from "../lib/runtimeEnv";
import { presentRunVerification } from "../lib/runResult";
import { useToast } from "../components/Toast";
import { useConfirm } from "../components/ui/ConfirmDialog";
import { performOracleEmptyAction, STUDIO_ORACLE_EMPTY_KINDS } from "../lib/oracleEmptyActions";
import { CONTINUITY_GATE_ID } from "../components/transfer/ContinuityRecoveryForm";
import { PERMISSIONS, useWriteGate } from "../lib/PermissionsContext";
import { MAPPING_TIMEOUT_MS, mappingErrorSummary, mappingTimeoutCopy, withEgressHint } from "../lib/mappingError";
import { mapProbeFallbackNotes } from "../lib/errorCopy";
import { PermissionNotice } from "../components/PermissionNotice";
import { PlanConflictDialog } from "../components/transfer/PlanConflictDialog";
import {
  headAfterOwnMap,
  headIfOurs,
  headVersion,
  isClientSideFailure,
  isPlanVersionConflict,
  newMapRequestId,
  type PlanMappingRow,
} from "../lib/planConcurrency";
import { usePlanConflict } from "../lib/usePlanConflict";
import {
  approveAfterConflict,
  approveDecision,
  conflictMineFromEditor,
  editorFromLatestRevision,
  planConflictNoteReducer,
  type PlanConflictNoteEvent,
} from "../lib/studioPlanConflict";
import { TransferMapStep } from "./transfer/TransferMapStep";
import { DestinationPicker } from "../components/transfer/DestinationPicker";
import {
  fileExportUnavailableFromCapabilities,
  localVariantNoteFor,
  localVariantNotesFromCapabilities,
  unavailableDestTypesFromCapabilities,
  type FileExportAvailability,
  type LocalVariantNote,
  type UnavailableDestType,
} from "../lib/destinationAvailability";
import { DestProcedurePanel, type DestWriteMode } from "../components/transfer/DestProcedurePanel";
import { SqlEditor } from "../components/ui/SqlEditor";
import { DestinationAdvancedDrawer } from "../components/transfer/DestinationAdvancedDrawer";
import { ObjectNameCombobox } from "../components/transfer/ObjectNameCombobox";
import {
  TransferSourceSchemaPanel,
  useSqlInsertTarget,
} from "../components/transfer/TransferSourceSchemaPanel";
import { useStudioFlags } from "../lib/useStudioFlags";
import { StudioFlagBanner } from "../components/transfer/StudioFlagBanner";
import { Button } from "../components/ui/Button";
import { Callout } from "../components/ui/Callout";
import {
  StepBackButton,
  StepFooterReason,
  StepPrimaryButton,
  useStepFooterToastClearance,
} from "../components/transfer/StudioStepFooter";
import { ButtonGroup } from "../components/ui/ButtonGroup";
import { HiddenFileInput } from "../components/ui/HiddenFileInput";
import { SourceStepAside } from "../components/transfer/SourceStepAside";
import { ValidateActionsRail } from "../components/transfer/ValidateActionsRail";
import { ContractBindField } from "../components/contracts/ContractBindField";
import { contractBindFromPolicies } from "../lib/contractBind";
import { destExistsPrimaryCta, shapeContractFromPreflight } from "../lib/destExistsShape";
import { jobDestinationPath, jobEndpointLabels } from "../lib/jobEvidence";
import { launchStageState, stagePercent } from "../lib/progressRing";
import { ValidateDashboard, type RemediationOpResult } from "../components/transfer/ValidateDashboard";
import { PlanReversibilityCard } from "../components/reversibility/ReversibilityPanels";
import { reversibilityFromPreflight } from "../lib/reversibility";
import { TransferResultDashboard } from "../components/transfer/TransferResultDashboard";
import { TransferRouteBar } from "../components/transfer/TransferRouteBar";
import {
  MappingProofDrawer,
  mergeMappingProof,
} from "../components/MappingProofDrawer";
import { useActiveData } from "../lib/DataContext";
import { useStudioActions, type StudioAction } from "../lib/StudioActionsContext";
import { readSession } from "../lib/session";
import {
  analyzeDbTransfer,
  analyzeFileTransfer,
  analyzeTransferRoute,
  analyzeSchemaEnhanced,
  approveTransferPlan,
  buildColumnSamples,
  createContractFromTransfer,
  createSchedule,
  updateSchedule,
  createTransferPlan,
  getTransferPlan,
  fetchJob,
  fetchSchedule,
  fetchTransferCapabilities,
  introspectTransferEndpoints,
  mapTransferColumns,
  mapTransferPlan,
  preflightTransferPlan,
  isTransportFailure,
  fetchParityReport,
  validateTransportMessage,
  previewQuarantineCells,
  resumeJob,
  runPreflight,
  runUniversalTransfer,
  syncTransferPlanMappings,
  updateTransferPlan,
  uploadFile,
  fetchShapeDraft,
  saveShapeDraft,
  deleteShapeDraft,
  fetchVectorRouting,
  fetchEmbeddingCacheStats,
  clearEmbeddingCache,
  type CellPreviewResult,
  type EmbeddingCacheStats,
  type VectorFieldRouting,
  type VectorRoutingPlan,
  rebaselineContinuity,
  openJournal,
  profileStoredUpload,
  signOracleEmptyAction,
} from "../lib/api";
import { planJobStudioRoute } from "../lib/jobStudioRoute";
import type { ValidateProgress } from "../lib/engineProgress";
import { CdcRetentionPanel } from "../components/transfer/CdcRetentionPanel";
import {
  defaultSchemaForDriver,
  foldSchemaForDriver,
} from "../lib/dialectDefaults";
import { connectorDisplayName, defaultPortForType, getConnectorDefaults, getGenericSqlGroup, getGenericSqlPlaceholder, isGenericSql, isTransferLiveType, resolveDriverType, setTransferLiveDrivers } from "../lib/connectorTypes";
import { icebergDestExtra, inferIcebergCatalogKind, type IcebergCatalogKind } from "../lib/icebergDestCatalog";
import {
  bindNamesFromSql,
  callableSourceExtra,
  dialectOffersProcedures,
  dialectOffersQuery,
  dialectOffersSqlExtract,
  destWriteReady,
  isCallableDestMode,
  isCallableSourceMode,
  destStreamPlaceholder,
  procedureHint,
  procedureStreamName,
  queryHint,
  sourceExtractReady,
  statementKind,
  streamExtractPlaceholder,
  type SourceReadMode,
} from "../lib/sourceReadMode";
import { witnessSourceRef } from "../lib/mappingWitness";
import {
  describeDestRoute,
  destRouteKey,
  launchDescribesCurrentVerdict,
  runResultDescribesRoute,
} from "../lib/runRouteScope";
import { theaterReturnToValidate } from "../lib/theaterReturn";
import { diagnoseSql } from "../lib/sqlEditorModel";
import {
  availableSyncModes,
  setDestinationSyncModes,
  DATE_LOCALES,
  NUMBER_LOCALES,
  DEFAULT_SCHEMA_POLICY,
  PREFLIGHT_SAMPLE_LIMIT,
  SCHEMA_POLICIES,
  SYNC_MODES,
  VALIDATION_MODES,
  type DateLocaleId,
  type NumberLocaleId,
  type SchemaPolicyId,
  type SyncModeId,
  type ValidationModeId,
  schemaPolicyHonestyLine,
  syncModeHonestyLine,
} from "../lib/transferConstants";
import {
  jobStudioDataRules,
  namedStudioSchemaPolicy,
  namedStudioValidationMode,
  schemaPolicyBackfills,
  studioScheduleCdcExtras,
  studioSchedulePolicies,
  writeViaStagingSupported as destSupportsWriteViaStaging,
} from "../lib/studioDataRules";
import {
  buildValidateContractKey as composeValidateContractKey,
  studioScheduleValidateIdentity,
} from "../lib/studioValidateIdentity";
import {
  CDC_DELIVERY_AT_LEAST_ONCE,
  exactlyOnceWiredDest,
  jobStudioDeliveryGuarantee,
  namedCdcDeliveryGuarantee,
  studioDeliveryGuarantee,
  type CdcDeliveryGuarantee,
} from "../lib/cdcExactlyOnce";
import { isJobSuccess } from "../lib/uiUtils";
import {
  parseStreamNames,
  primaryStreamName,
  summarizeStreamReadFailures,
  type StreamSchemaPreview,
} from "../lib/sourceStreams";
import {
  approveMappingsHonestly,
  confirmFalseFriendsBySource,
  buildPreflightMappings,
  confidenceThresholdForMode,
  editableFromPipelineMappings,
  markMappingDestUnread,
  ENGINE_TO_UI_TRANSFORM,
  engineTransformToUi,
  isEnumToBooleanConflict,
  mappingRequiresRiskAck,
  mergeSignedRiskContracts,
  mergeStampedTargetTypes,
  uiTransformToEngine,
  widenMappingToVarchar,
  mappingsFromAnalysis,
  type EditableMapping,
  type MappingTransform,
  reconcileLiveSourceTypes,
} from "../lib/mapping";
import {
  liveCarrierIsDoomedOnThisRun,
  stampLiveCarrierDoomed,
} from "../lib/destSchemaRecreate";
import {
  carryOperatorDecisions,
  reapplySeededTargets,
  holdOutRowsAndContinue,
} from "../lib/mappingDecisions";
import {
  Connector,
  EnhancedAnalysis,
  OpenedJournal,
  ParsedUpload,
  PreflightResult,
  SourceReadOptions,
  TransferPlan,
  TransferResult,
  JobProgress,
  ValidationSuggestedAction,
} from "../lib/types";
import { standingAcknowledgmentReason } from "../lib/acknowledgments";
import {
  DEST_PROBE_FAILURE_COOLDOWN_MS,
  DEST_PROBE_TIMEOUT_MS,
  destProbeSpeedClass,
  shouldSkipAutoDestProbe,
} from "../lib/destProbeTimeout";
import {
  destCatalogExists,
  destProbeSettled,
  sameColumnList,
  sameSchemaMap,
} from "../lib/destSchemaIdentity";
import {
  createDestinationSchemaProbe,
  destinationSchemaProbeKey,
  INLINE_DESTINATION_PROBE_DEBOUNCE_MS,
  isInlineDestinationConfigured,
  type DestinationProbeEndpoint,
  type DestinationSchemaProbeController,
} from "../lib/destinationSchemaProbe";
import {
  SourceReadWindowPanel,
  offersReadWindow,
} from "../components/transfer/SourceReadWindowPanel";
import { parseCsvTextForPreview } from "../lib/csvPreview";
import { runLocalFileExport } from "../lib/localFileExport";
import { formulaGuardApplies } from "../lib/csvSafety";
import { FILE_EXPORT_FORMULA_PROTECTION_HELP, tsvNullApplies } from "../lib/fileExportDestination";
import { useFileExportOptions } from "../lib/exportOptions";
import { FormulaProtectionToggle } from "../components/export/FormulaProtectionToggle";
import { TsvNullMarkerField } from "../components/transfer/TsvNullMarkerField";
import { isApiPreflight, runLocalPreflight } from "../lib/localPreflight";
import { localizeServerEventLog, readJobEventLog } from "../lib/jobEventLog";
import {
  canPersistStudioSchedule,
  keepTheaterMountedOnStatus,
  routeBarLiveWhileWriting,
  showStudioResultDashboard,
  terminalTheaterHandlers,
} from "../lib/theaterMount";
import { destHeadline } from "../lib/conservationLedger";
import { schemaIntrospectionFailureMessage } from "../lib/preflightMessages";
import {
  buildDisplayBlockers,
  checksPassedLine,
  findDuplicateKeyRoot,
  isEncodingIntegritySignal,
  rankAndDedupeSuggestedActions,
} from "../lib/validateIssueGrouping";
import { schemaDriftAckRecorded, schemaDriftRequiresRemap } from "../lib/validateHonestyControls";
import {
  promoteBlockedPrimaryFix,
  resolveValidateStudioPrimary,
  type PromotedPrimaryFix,
  ddlApprovalRecorded,
  pendingDdlApproval,
} from "../lib/validateStudioPrimary";
import { planFkOrphanSuggestedAction, resolvePopulationOrphanScanFlag } from "../lib/fkOrphanCta";
import { createNewFitWidenActions, createNewFitWidenLabel } from "../lib/populationFit";
import { suggestUniqueKeyCandidates, suggestCompositeUniqueKeyCandidates } from "../lib/uniqueKeySuggestions";
import { needsMappingReview } from "../lib/columnWorkbench";
import {
  buildStreamContracts,
  firstStreamContractIssue,
  resolveStreamFields,
  applyDeclaredStreamFields,
  type StreamFieldContract,
} from "../lib/streamContracts";
import type { MirrorDeleteMode } from "../lib/mirrorDeleteMode";
import { fileSourceIssueHold, isCalendarHoldoutFinding, type FileSourceIssueHold } from "../lib/fileSourceIssueHold";
import { FileSourceIssuePanel } from "../components/transfer/FileSourceIssuePanel";
import { foreignKeysDestExtra, type ForeignKeysMode } from "../lib/foreignKeysMode";
import {
  appendKeyCollisionBlocked,
  duplicateRowsDestExtra,
  type DuplicateRowsMode,
} from "../lib/duplicatePolicy";
import type { TransferPageProps } from "./transfer/TransferPageProps";
import {
  ACCEPTED_UPLOAD_EXTENSIONS,
  CLOUD_SOURCE_TYPES,
  FALLBACK_DEST_TYPES,
  FALLBACK_EXPORT_FORMATS,
  FILE_FORMAT_SOURCE_TYPES,
  MAX_UPLOAD_BYTES,
  RUN_LAUNCH_STAGES,
  STEP_DESTINATION,
  STEP_MAP,
  STEP_RUN,
  STEP_SHAPE,
  STEP_SOURCE,
  STEP_VALIDATE,
  STEPS,
  UPLOAD_FORMATS,
} from "./transfer/studioConstants";
import { transferWizardReducer, WIZARD_START } from "./transfer/transferWizard";
import { TransferTransformStep } from "./transfer/TransferTransformStep";
import type { TransformRecipeBinding } from "../components/transfer/TransformLibraryPicker";
import {
  acceptRuleAsDirect,
  mergeBusinessRules,
  mergeCompiledShapeSteps,
  ruleReportSummary,
  type RuleCompileReport,
} from "../lib/businessRules";
import { recipePayload, type ShapeStepWire, type TransformImage } from "../lib/shape";
import { recipeBindingWire } from "../lib/recipeBindingWire";
import { mergeComputedSteps } from "../lib/mappingCode";
import { mapApprovalPendingCount, mapBlockerSummary, mapCanContinueToValidate } from "../lib/mapBlockers";
import { persistedMappingRows, studioIntentConnectorsReady } from "../lib/scheduleApprovalCta";
import {
  applyRecoveryIntent,
  applyStudioRecovery,
  clearStudioRecovery,
  decideStudioRecovery,
  destinationEnginePaint,
  emptyStudioRoute,
  keepDeclaredCursorKey,
  persistStudioRecovery,
  type StudioRouteSnapshot,
} from "../lib/studioRecovery";
import { getActiveWorkspaceId } from "../lib/workspace";
import {
  analysisFromPipeline,
  destinationCatalogLoadsOnStep,
  destinationCatalogRetriesOnStep,
  fileExtension,
  findColumn,
  formatFileSize,
  sealRemediationApproval,
  studioSourceLabel,
  destinationContinueBlocker,
  rowsContainFormatControlChars,
  FILE_DATABASE_ENGINES,
  fileDatabasePathFromUrl,
} from "./transfer/studioHelpers";

type SyncMode = SyncModeId;
type SchemaPolicy = SchemaPolicyId;
type ValidationMode = ValidationModeId;

/** Gate key for one stream's extract. Half-typed text does not replace the table read. */
function streamExtractToken(name: string, sql: string | undefined): string {
  const text = String(sql || "").trim();
  const kind = statementKind(text);
  if (kind === "query" || kind === "procedure" || kind === "dest_dml") return `${name}=${text}`;
  if (/^\s*create\b/i.test(text)) return `${name}=CREATE`;
  return `${name}=`;
}

/** Browser-only Validate gates stand in only in development when the API never answered. */
function localPreflightFallbackAllowed(err: unknown): boolean {
  if (!isDevRuntime()) return false;
  return isTransportFailure(err instanceof Error ? err.message : String(err ?? ""));
}

export function TransferPage({
  connectors,
  connectorsLoading = false,
  connectorsError = "",
  onRetryConnectors,
  onTransferComplete,
  onOpenSchedules,
  onOpenContracts,
  onFreshTransfer,
  seedSourceConnector = null,
  seedStudioIntent = null,
}: TransferPageProps) {
  const { toast, dismissMatching } = useToast();
  const { ask } = useConfirm();
  const jobRun = useWriteGate(PERMISSIONS.jobRun);
  /** UX-22: a viewer cannot plan (map/validate); say so before they build a route. */
  const jobPlan = useWriteGate(PERMISSIONS.jobPlan, "map, validate or run a transfer");
  const fileInputRef = useRef<HTMLInputElement>(null);
  const autoSelectedConnector = useRef(false);
  const autoSelectedSourceConnector = useRef(false);
  /** Schedule/job declaration. Column heuristics must not replace these. */
  const declaredCursorRef = useRef("");
  const declaredPrimaryKeyRef = useRef("");
  /** Operator chose "no identity key"; the id-like heuristic must not refill it. */
  const primaryKeyClearedRef = useRef(false);
  /** Recovery owns the shape program until the operator edits it. */
  const shapeOwnedByRecovery = useRef(false);
  /** Last applied Connectors→Studio seed token (prevents re-seeding on connectors refresh). */
  const appliedSeedTokenRef = useRef<number | null>(null);
  /** Last destination identity we auto-analyzed — empty means not analyzed yet. */
  const routeAnalyzedKeyRef = useRef("");
  const { setActiveData } = useActiveData();
  const { registerStudioHandler } = useStudioActions();
  const canvasNav = useRef(false);
  const [wizard, dispatchWizard] = useReducer(transferWizardReducer, WIZARD_START);
  const step = wizard.step;
  /** The step on screen now, for async work that must not act on a step the user has left. */
  const stepRef = useRef(step);
  useEffect(() => {
    stepRef.current = step;
  }, [step]);
  const transformOpen = wizard.transformOpen;
  const setStep = useCallback((next: number) => {
    // "go" always lands on `next`; set the ref now so work started later in
    // this same handler (goToMapping's route analysis) sees the new step.
    stepRef.current = next;
    dispatchWizard({ type: "go", step: next });
  }, []);
  const setTransformOpen = useCallback((open: boolean) => {
    dispatchWizard({ type: open ? "open-transform" : "close-transform" });
  }, []);
  const backWizard = useCallback(() => {
    dispatchWizard({ type: "back", canvas: canvasNav.current });
  }, []);
  const [sourceKind, setSourceKind] = useState<SourceKind>("file");
  const [sourceConnectorId, setSourceConnectorId] = useState("");
  const [sourceTable, setSourceTable] = useState("");
  const [sourceCollection, setSourceCollection] = useState("");
  const [sourceReadMode, setSourceReadMode] = useState<SourceReadMode>("table");
  const studioFlags = useStudioFlags();
  canvasNav.current = studioFlags.canvas;
  const { bindSqlInsert, insertSql } = useSqlInsertTarget();
  const [procedureCall, setProcedureCall] = useState("");
  const [procedureParams, setProcedureParams] = useState<Record<string, string>>({});
  const [destWriteMode, setDestWriteMode] = useState<DestWriteMode>("table");
  const [destProcedureCall, setDestProcedureCall] = useState("");
  const [destQuerySql, setDestQuerySql] = useState("");
  const [destProcedureParams, setDestProcedureParams] = useState<Record<string, string>>({});
  const [destProcedureBefore, setDestProcedureBefore] = useState("");
  const [destProcedureAfter, setDestProcedureAfter] = useState("");
  const [destProcedureParamMap, setDestProcedureParamMap] = useState<Record<string, string>>({});
  /** Destination reads the last Map did without (D321): shown on the Map step until the next Map. */
  const [mapProbeNotes, setMapProbeNotes] = useState<string[]>([]);
  const [shapeContract, setShapeContract] = useState<{
    shape?: string;
    extra_source_columns?: string[];
    headline?: string;
    primary_action?: string;
    unaccounted_sources?: string[];
  } | null>(null);
  /**
   * The recipe composed on the Transform (pre-load) step, and the identity the engine
   * gave it. The hash is what the run is held to: if the recipe changes after
   * Validate, the run is refused rather than quietly running a different one.
   */
  const [shapeSteps, setShapeSteps] = useState<ShapeStepWire[]>([]);
  /** Which Transform Library recipe produced shapeSteps (provenance only). */
  const [recipeBinding, setRecipeBinding] = useState<TransformRecipeBinding | null>(null);
  const [shapeIdentity, setShapeIdentity] = useState<TransformImage | null>(null);
  const [businessRuleReport, setBusinessRuleReport] = useState<RuleCompileReport | null>(null);
  const businessRuleReportRef = useRef<RuleCompileReport | null>(null);
  businessRuleReportRef.current = businessRuleReport;
  /**
   * Read inside `applyPipelineMappings` without making the transformed image a
   * dependency of it: Map must ask about the transformed image, but re-running
   * every mapping on each preview keystroke is not what the operator asked for.
   */
  const shapeIdentityRef = useRef<TransformImage | null>(null);
  shapeIdentityRef.current = shapeIdentity;
  /** Sample rows from the last connector introspect, for Transform profile/preview. */
  const [connectorSampleRows, setConnectorSampleRows] = useState<Record<string, unknown>[]>([]);
  const [cloudPath, setCloudPath] = useState("");
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [advancedLocaleFocus, setAdvancedLocaleFocus] = useState<"date" | "number" | null>(null);
  /** Shared Fix-bad-data drawer open state (Validate dashboard + rail Fix CTA). */
  const [badDataFixOpen, setBadDataFixOpen] = useState(false);
  const [file, setFile] = useState<File | null>(null);
  const [parsed, setParsed] = useState<ParsedUpload | null>(null);
  /** Opt-in Tesseract OCR for scanned/image-only PDFs. */
  const [enableOcr, setEnableOcr] = useState(false);
  /** Declared source read window — the same one the run reads and reconciles. */
  const [readOptions, setReadOptions] = useState<SourceReadOptions>({});
  const [ocrStatus, setOcrStatus] = useState<{ available?: boolean; message?: string } | null>(null);
  const [sourceRowEstimate, setSourceRowEstimate] = useState<number | null>(null);
  const [analysis, setAnalysis] = useState<EnhancedAnalysis | null>(null);
  const [preflight, setPreflight] = useState<PreflightResult | null>(null);
  /** DW-D442: the row filter of the schedule Studio was opened on ({} for none). */
  const [replayRowFilter, setReplayRowFilter] = useState<ScheduleRowFilter>({});
  /** Last transport / start failure — Validate must not look "Not run". */
  const [preflightError, setPreflightError] = useState("");
  /** File values that do not fit, awaiting the Balanced-or-fix decision on Validate. */
  const [fileIssueHold, setFileIssueHold] = useState<FileSourceIssueHold | null>(null);
  /** Fingerprint of Map/sync/PK that produced the current preflight result. */
  const [validatedContractKey, setValidatedContractKey] = useState<string | null>(null);
  /** Destination route of the run on screen. */
  const [executedRouteKey, setExecutedRouteKey] = useState<string | null>(null);
  const [cellPreview, setCellPreview] = useState<CellPreviewResult | null>(null);
  const [analyzing, setAnalyzing] = useState(false);
  /** Continue on Destination was pressed while the destination was being re-read. */
  const [destContinuePending, setDestContinuePending] = useState(false);
  /** Destination Continue while the destination is re-read: spinner, same name, still pressable. */
  const destReadingIcon = destContinuePending ? <Spinner size="sm" label="" /> : undefined;
  const [mappingProgress, setMappingProgress] = useState(0);
  const [mappingPhase, setMappingPhase] = useState("Preparing schema context…");
  const [mappingError, setMappingError] = useState<string | null>(null);
  const analyzingRef = useRef(false);
  analyzingRef.current = analyzing;
  const mappingRunRef = useRef(0);
  const [sourceIntrospecting, setSourceIntrospecting] = useState(false);
  const [sourceIntrospectError, setSourceIntrospectError] = useState<string | null>(null);
  const [sourceIntrospectErrorCode, setSourceIntrospectErrorCode] = useState<string | null>(null);
  const [sourceObjectNames, setSourceObjectNames] = useState<string[]>([]);
  /** Per-stream schema previews for comma-separated multi-stream sources. */
  const [streamPreviews, setStreamPreviews] = useState<StreamSchemaPreview[]>([]);
  const [activeStreamTab, setActiveStreamTab] = useState("");
  /** Prevents auto-introspect from looping after timeout/error for the same source. */
  // Bumped when a job restore re-selects a source so introspect re-reads it
  // even if the connector and table equal the previous job's.
  const [sourceRestoreNonce, setSourceRestoreNonce] = useState(0);
  const sourceIntrospectGateRef = useRef<{ key: string; status: "idle" | "running" | "ok" | "error" }>({
    key: "",
    status: "idle",
  });
  const sourceIntrospectGenRef = useRef(0);
  const destSchemaGenRef = useRef(0);
  const destSchemaIdentityRef = useRef("");
  // Destination key columns from the last probe, with the table they were read
  // from; sent to Map only for that same table (rule 4, D369).
  const destKeyColumnsRef = useRef<DestKeyColumns>(NO_DEST_KEYS);
  const currentDestKeyColumns = () => destKeyColumnsFor(destKeyColumnsRef.current, destSchemaIdentityRef.current);
  const inlineDestinationProbeRef = useRef<DestinationSchemaProbeController<void> | null>(null);
  /** Last destination identity whose probe failed — throttles automatic re-probes. */
  const destProbeFailureRef = useRef<{ key: string; at: number } | null>(null);
  /**
   * Probes in flight. "Reading destination…" follows this count, not the newest
   * generation: a superseded probe's cleanup used to be skipped, so overlapping
   * probes could leave the control disabled after every request had settled.
   */
  const destProbeInflightRef = useRef(0);
  /** Re-arms the unreachable-destination re-check timer. */
  const [destProbeRetryTick, setDestProbeRetryTick] = useState(0);
  /** Last table key that successfully owned ``destColumns`` — blocks cross-table stickiness. */
  const destSchemaTableKeyRef = useRef("");
  const lastNewTableToastRef = useRef("");
  const [preflighting, setPreflighting] = useState(false);
  /** A rerun from the Run page: Validate re-runs on the render that shows it. */
  const [freshValidatePending, setFreshValidatePending] = useState(false);
  const [validateProgress, setValidateProgress] = useState<ValidateProgress | null>(null);
  const [savingContract, setSavingContract] = useState(false);
  const [boundContractId, setBoundContractId] = useState("");
  const [requireSignedContract, setRequireSignedContract] = useState(false);
  /** Plan policy: Execute is blocked (g24_reversibility) until every table is reversible. */
  const [requireReversibility, setRequireReversibility] = useState(false);
  const [contractBlockReason, setContractBlockReason] = useState("");
  const [dragOver, setDragOver] = useState(false);
  const [uploadError, setUploadError] = useState<string | null>(null);
  /** True when the last error refused a declared read window, not the file. */
  const [readWindowRefused, setReadWindowRefused] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [connectorId, setConnectorId] = useState("");
  /** Empty until the operator picks a destination — never default to MongoDB. */
  const [destType, setDestType] = useState<string>("");
  const [destKindMode, setDestKindMode] = useState<"database" | "file_export">("database");
  const destDriverType = destType ? resolveDriverType(destType) : "";
  const isFileDatabase = FILE_DATABASE_ENGINES.has(destDriverType);
  // Map must tell the engine where the source types came from. Without this the
  // pipeline treated a warehouse's declared DDL as a guess and let sample
  // profiling re-infer it, so the same Snowflake DATE column projected DATE on
  // one Map and DATETIME(6) on the next depending on how the sample rendered.
  const mapSourceKind = sourceKind === "cloud" ? "object_store" : sourceKind;
  const destSelected = destKindMode === "file_export" || Boolean(destType);
  const [exportFormat, setExportFormat] = useState("json");
  // G7-F2 / G7-F3: file_export "Protect against spreadsheet formulas" (on for a new
  // job; Gate-8 reverses the prefix; a reopened job restores what it stored) and a
  // TSV file destination's NULL marker (file_export TSV or an object-store .tsv).
  const fileExportOptions = useFileExportOptions();
  const exportFormulaProtection = fileExportOptions.formulaProtection;
  const setExportFormulaProtection = fileExportOptions.setFormulaProtection;
  const tsvNullMarker = fileExportOptions.tsvNull;
  const setTsvNullMarker = fileExportOptions.setTsvNull;
  const [transferPlan, setTransferPlan] = useState<TransferPlan | null>(null);
  const [persistedPlanId, setPersistedPlanId] = useState<string | null>(null);
  // The Map session the Mapping Witness binds its evidence to: the plan id when one exists when Map
  // starts, else an id minted for this session. The run submits the same id, so the job takes only
  // evidence of its own session.
  const witnessSessionRef = useRef("");
  const witnessSessionId = (() => {
    if (!witnessSessionRef.current && persistedPlanId) witnessSessionRef.current = persistedPlanId;
    if (!witnessSessionRef.current) {
      witnessSessionRef.current = typeof crypto !== "undefined" && "randomUUID" in crypto
        ? `map-${crypto.randomUUID()}`
        : `map-${Date.now()}-${Math.random().toString(36).slice(2, 12)}`;
    }
    return witnessSessionRef.current;
  })();
  // The newest revision version of the persisted plan as this page last saw
  // it: sent as base_version so a save never lands on a newer revision the
  // user has not seen (the API answers 409 instead).
  const planHeadRef = useRef<number | null>(null);
  // Validate panel note while a plan conflict is unresolved (the dialog was
  // cancelled or is open); re-opens the comparison.
  const [planConflictNote, dispatchPlanConflictNote] = useReducer(
    (note: string, event: PlanConflictNoteEvent) => planConflictNoteReducer(note, event),
    "",
  );
  const lastPlanConflictRef = useRef<{ planId: string; mine: PlanMappingRow[]; origin: "validate" | "map" | "execute" | "approve" } | null>(null);
  const mapConflictRef = useRef(false);
  useEffect(() => {
    if (!persistedPlanId) planHeadRef.current = null;
    dispatchPlanConflictNote({ kind: "plan-changed" });
  }, [persistedPlanId]);
  const [planLoading, setPlanLoading] = useState(false);
  const [targetDb, setTargetDb] = useState("");
  const [targetCollection, setTargetCollection] = useState("");
  const [destHost, setDestHost] = useState("");
  const [destPort, setDestPort] = useState(0);
  const [destSchema, setDestSchema] = useState("");
  const [destUsername, setDestUsername] = useState("");
  const [destPassword, setDestPassword] = useState("");
  const [destConnectionString, setDestConnectionString] = useState("");
  const [destOutputPath, setDestOutputPath] = useState("");
  const [destWarehouse, setDestWarehouse] = useState("");
  const [destIcebergCatalogMode, setDestIcebergCatalogMode] = useState<IcebergCatalogKind>("filesystem");
  const [transferring, setTransferring] = useState(false);
  const [activeJobId, setActiveJobId] = useState<string | null>(null);
  const [result, setResult] = useState<TransferResult | null>(null);
  const [syncMode, setSyncMode] = useState<SyncMode>("full_refresh_append");
  const [schemaPolicy, setSchemaPolicy] = useState<SchemaPolicy>(DEFAULT_SCHEMA_POLICY);
  const [validationMode, setValidationMode] = useState<ValidationMode>("strict");
  const [complianceAcknowledged, setComplianceAcknowledged] = useState(false);
  const [schemaDriftAcknowledged, setSchemaDriftAcknowledged] = useState(false);
  const [fkRiskAcknowledged, setFkRiskAcknowledged] = useState(false);
  const [ddlChangesAcknowledged, setDdlChangesAcknowledged] = useState(false);
  /** Module 16 — opt-in population orphan scan (only path to RI proven). */
  const [runPopulationOrphanScan, setRunPopulationOrphanScan] = useState(false);
  const [dateLocale, setDateLocale] = useState<DateLocaleId>("");
  const [numberLocale, setNumberLocale] = useState<NumberLocaleId>("");
  const [backfillNewFields, setBackfillNewFields] = useState(false);
  const [writeViaStaging, setWriteViaStaging] = useState(false);
  const [captureJournal, setCaptureJournal] = useState(false);
  /** Source is a verified capture-once journal stream, not an uploaded file. */
  const [replayJournal, setReplayJournal] = useState<(OpenedJournal["journal"] & { filename: string }) | null>(null);
  /** Source reopened from a job's stored upload (no File object in this tab). */
  const [restoredFileName, setRestoredFileName] = useState<string | null>(null);
  const sourceFileName = file?.name ?? replayJournal?.filename ?? restoredFileName ?? undefined;
  useEffect(() => {
    if (file || sourceKind !== "file" || !parsed) {
      setReplayJournal(null);
      setRestoredFileName(null);
    }
  }, [file, sourceKind, parsed]);
  const [vectorContentColumn, setVectorContentColumn] = useState("");
  const [vectorEmbeddingColumn, setVectorEmbeddingColumn] = useState("");
  const [vectorMetadataColumns, setVectorMetadataColumns] = useState("");
  const [vectorEmbeddingModel, setVectorEmbeddingModel] = useState("");
  const [vectorEmbeddingApiKey, setVectorEmbeddingApiKey] = useState("");
  const [vectorEmbeddingBaseUrl, setVectorEmbeddingBaseUrl] = useState("");
  const [vectorEmbeddingEndpoint, setVectorEmbeddingEndpoint] = useState("");
  const [vectorChunkSize, setVectorChunkSize] = useState(512);
  const [vectorChunkOverlap, setVectorChunkOverlap] = useState(50);
  const [vectorChunkStrategy, setVectorChunkStrategy] = useState<
    "recursive" | "fixed" | "token" | "markdown"
  >("recursive");
  const [vectorChunkUnit, setVectorChunkUnit] = useState<"chars" | "tokens">("chars");
  const [vectorTextTemplate, setVectorTextTemplate] = useState("");
  const [vectorSkipUnchanged, setVectorSkipUnchanged] = useState(true);
  const [vectorIndex, setVectorIndex] = useState<"none" | "hnsw">("none");
  const [vectorStorage, setVectorStorage] = useState<"vector" | "halfvec">("vector");
  const [vectorExcludePiiColumns, setVectorExcludePiiColumns] = useState("");
  const [vectorRoutingFields, setVectorRoutingFields] = useState<VectorFieldRouting[]>([]);
  const [vectorRoutingLoading, setVectorRoutingLoading] = useState(false);
  const [vectorDurableCache, setVectorDurableCache] = useState(true);
  const [embeddingCacheStats, setEmbeddingCacheStats] = useState<EmbeddingCacheStats | null>(null);
  const [embeddingCacheBusy, setEmbeddingCacheBusy] = useState(false);
  const [cursorField, setCursorField] = useState("");
  // What the cursor column means in the source. Only ever set by the operator:
  // a column name cannot establish whether the source moves the value when a
  // row changes, and assuming it silently loses updates and backdated inserts.
  const [cursorSemantics, setCursorSemantics] = useState("");
  const [primaryKeyField, setPrimaryKeyField] = useState("");
  const [priorityColumn, setPriorityColumn] = useState("");
  const [priorityDirection, setPriorityDirection] = useState<"asc" | "desc">("desc");
  const [rowLimit, setRowLimit] = useState(0);
  const [snapshotMode, setSnapshotMode] = useState("initial");
  // Mirror: soft delete unless the operator explicitly picks a hard DELETE.
  const [mirrorDeleteMode, setMirrorDeleteMode] = useState<MirrorDeleteMode>("soft");
  // Round 11: route option for source foreign keys (carry | guard | ignore).
  const [foreignKeysMode, setForeignKeysMode] = useState<ForeignKeysMode>("carry");
  // Story 2: append into a table that already stores these keys — insert, skip or update.
  const [duplicateRowsMode, setDuplicateRowsMode] = useState<DuplicateRowsMode>("insert");
  const [deliveryGuarantee, setDeliveryGuarantee] = useState<CdcDeliveryGuarantee>(
    CDC_DELIVERY_AT_LEAST_ONCE,
  );
  const [allowAppendOnly, setAllowAppendOnly] = useState(false);
  const [multiSubnetFailover, setMultiSubnetFailover] = useState(false);
  /** SQL Server CDC TVF row filter: all | all update old | net. */
  const [cdcRowFilter, setCdcRowFilter] = useState<"all" | "all update old" | "net">("all");
  /** Per-stream cursor/PK when source lists multiple tables (comma-separated). */
  const [streamFields, setStreamFields] = useState<Record<string, StreamFieldContract>>({});
  const [columnMappings, setColumnMappings] = useState<EditableMapping[]>([]);
  // Regeneration (step change, dest schema reload) must not wipe operator
  // approvals — carryOperatorDecisions replays them by decision fingerprint.
  const columnMappingsRef = useRef<EditableMapping[]>([]);
  const planConflictApi = useMemo(() => ({
    getPlan: (planId: string) => getTransferPlan(planId),
    saveMappings: (planId: string, mappings: PlanMappingRow[], baseVersion: number) =>
      syncTransferPlanMappings(
        planId,
        mappings.map((m) => ({ ...m, confidence: m.confidence ?? 1 })),
        { baseVersion },
      ),
  }), []);
  columnMappingsRef.current = columnMappings;
  /** Per-stream column mappings when source lists multiple tables. */
  const [streamMappings, setStreamMappings] = useState<Record<string, EditableMapping[]>>({});
  const [mapActiveStream, setMapActiveStream] = useState<string | null>(null);
  const [mapStreamBusy, setMapStreamBusy] = useState<string | null>(null);
  const [destColumns, setDestColumns] = useState<string[]>([]);
  const [destSchemaMap, setDestSchemaMap] = useState<Record<string, string>>({});
  const [destSchemaLoading, setDestSchemaLoading] = useState(false);
  /** Table/collection names from the last destination introspect (picker + exists check). */
  const [destObjectNames, setDestObjectNames] = useState<string[]>([]);
  const [destTableExists, setDestTableExists] = useState<boolean | null>(null);
  /**
   * Last existence verdict the destination catalog actually returned.
   *
   * `setDestTableExists` does not flush before the plan payload is rebuilt, so a
   * probe that just proved the table absent was still persisted as "unknown" —
   * Map then mapped against `null`, left every `target_type` empty and printed
   * `T → T loses fidelity` instead of a CREATE.  Written synchronously with the
   * state so both readers see the same fact within one tick.
   */
  const destTableExistsRef = useRef<boolean | null>(null);
  const proveDestTableExists = useCallback((verdict: boolean | null) => {
    destTableExistsRef.current = verdict;
    setDestTableExists(verdict);
  }, []);
  const [destConnected, setDestConnected] = useState<boolean | null>(null);
  const [destConnectionError, setDestConnectionError] = useState<string>("");
  const [liveSourceTypes, setLiveSourceTypes] = useState<string[]>([]);
  const [liveDestTypes, setLiveDestTypes] = useState<{ id: string; label: string }[]>(
    () => FALLBACK_DEST_TYPES.map((id) => ({ id, label: getConnectorDefaults(id).label })),
  );
  const [unavailableDestTypes, setUnavailableDestTypes] = useState<UnavailableDestType[]>([]);
  // D276: on the hosted cloud file exports and the local-file variant of
  // DuckDB / Iceberg land on the server's own disk; the API says so, with why.
  const [fileExportUnavailable, setFileExportUnavailable] = useState<FileExportAvailability | null>(null);
  // A route already on file export (restored draft) keeps its tab usable; otherwise refused.
  const fileExportRefused = Boolean(fileExportUnavailable) && destKindMode !== "file_export";
  const [localVariantNotes, setLocalVariantNotes] = useState<LocalVariantNote[]>([]);
  const [liveExportFormats, setLiveExportFormats] = useState<{ id: string; label: string }[]>(
    () => FALLBACK_EXPORT_FORMATS.map((id) => ({ id, label: id.toUpperCase() })),
  );
  const [liveRouteCount, setLiveRouteCount] = useState<number | null>(null);
  const [transferLaunch, setTransferLaunch] = useState<{
    jobId: string;
    rows: number;
    /** Validate verdict the run was launched under; null when preflight was skipped. */
    verdict?: PreflightResult | null;
  } | null>(null);
  const [llmMappingUsed, setLlmMappingUsed] = useState(false);
  const [mappingProof, setMappingProof] = useState<import("../components/MappingProofDrawer").MappingProof | null>(null);
  const [mappingProofOpen, setMappingProofOpen] = useState(false);
  const [mapFocusSource, setMapFocusSource] = useState<string | null>(null);
  const [mapIdentityBanner, setMapIdentityBanner] = useState<string | null>(null);
  const [seedRepairProposalId, setSeedRepairProposalId] = useState<string | null>(null);
  const appliedStudioIntentTokenRef = useRef<number | null>(null);
  // A Jobs → Studio job's own mappings; re-applied once when Map re-proposes.
  const jobSeedMappingsRef = useRef<EditableMapping[] | null>(null);
  const [runStartupProgress, setRunStartupProgress] = useState(0);
  const [runStartupPhase, setRunStartupPhase] = useState<string>(RUN_LAUNCH_STAGES[0]);

  const confidenceThreshold = confidenceThresholdForMode(validationMode);
  useEffect(() => {
    const doomed = liveCarrierIsDoomedOnThisRun({
      syncMode,
      destDbType: destType,
      destTableExists,
    });
    setColumnMappings((prev) => stampLiveCarrierDoomed(prev, doomed));
  }, [syncMode, destType, destTableExists]);
  const mappingReviewCount = columnMappings.filter((m) =>
    needsMappingReview(m, confidenceThreshold),
  ).length;
  const mapForwardReady = mapCanContinueToValidate(columnMappings, confidenceThreshold);
  const riskAckPendingCount = columnMappings.filter(
    (m) => mappingRequiresRiskAck(m) && !m.riskAcknowledged,
  ).length;
  const duplicateKeyRoot = useMemo(
    () => findDuplicateKeyRoot(preflight, syncMode),
    [preflight, syncMode],
  );

  const buildSourceSamples = useCallback((): Record<string, string[]> => {
    // Sampled values are evidence for the mapping engine, so once a Transform
    // (pre-load) recipe is declared they must be the transformed values: sending
    // the raw ones would let the engine re-infer the carrier the transform just
    // replaced.
    const image = shapeIdentityRef.current;
    if (image && image.columns.length && image.sampleRows.length) {
      const shaped: Record<string, string[]> = {};
      for (const col of image.columns) {
        shaped[col] = image.sampleRows
          .slice(0, 8)
          .map((r) => String(r[col] ?? ""))
          .filter((v) => v.length > 0);
      }
      return shaped;
    }
    const rows = (parsed?.data ?? parsed?.sample_data ?? []) as Record<string, unknown>[];
    const cols =
      parsed?.columns ??
      analysis?.columns.map((c) => c.column_name) ??
      transferPlan?.source_columns ??
      [];
    if (!rows.length || !cols.length) return {};
    const out: Record<string, string[]> = {};
    for (const col of cols) {
      out[col] = rows
        .slice(0, 8)
        .map((r) => String(r[col] ?? ""))
        .filter((v) => v.length > 0);
    }
    return out;
  }, [parsed, analysis, transferPlan?.source_columns]);

  useEffect(() => {
    if (sourceKind === "file") return;
    setAnalysis(null);
    setTransferPlan(null);
    setPreflight(null);
    setPreflightError("");
    setValidatedContractKey(null);
    setPersistedPlanId(null);
    setParsed(null);
    setStreamPreviews([]);
    setActiveStreamTab("");
    setSourceIntrospectError(null);
    sourceIntrospectGateRef.current = { key: "", status: "idle" };
    // Only reset when the connector or source kind changes, not while the user
    // is still typing a table/collection name.  That prevents the preview from
    // flickering blank between keystrokes and keeps the last valid schema
    // visible until the new introspection completes.
  }, [sourceConnectorId, sourceKind]);

  const buildDestinationEndpoint = () => {
    const provenDestTableExists = destTableExists ?? destTableExistsRef.current;
    const isMongo = destDriverType === "mongodb";
    const isDynamo = destDriverType === "dynamodb";
    const isIceberg = destDriverType === "iceberg";
    const isVector =
      destDriverType === "pgvector" ||
      destDriverType === "qdrant" ||
      destDriverType === "weaviate" ||
      destDriverType === "pinecone" ||
      destDriverType === "milvus";
    const metadataCols = vectorMetadataColumns
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    return {
      kind: "database",
      format: destType,
      connector_id: connectorId || undefined,
      host: isIceberg ? "" : destHost,
      port: isIceberg ? 0 : destPort,
      // Iceberg: warehouse path prefers connection_string; schema holds namespace.
      // Do not put namespace into database — `_warehouse_root` would treat it as the lake path.
      database: isDynamo
        ? (targetCollection || targetDb)
        : isIceberg
          ? undefined
          : targetDb,
      schema: isIceberg ? (destSchema || undefined) : destSchema,
      table: isMongo ? undefined : targetCollection || undefined,
      collection: isMongo ? targetCollection : undefined,
      username: isIceberg ? undefined : (destUsername || undefined),
      password: isIceberg ? undefined : (destPassword || undefined),
      connection_string: isIceberg
        ? (destConnectionString || undefined)
        : (destConnectionString || undefined),
      warehouse:
        destDriverType === "snowflake"
        || (destDriverType === "iceberg" && destIcebergCatalogMode === "rest")
          ? destWarehouse || undefined
          : undefined,
      auth_source: selectedDestConnector?.auth_source || undefined,
      auth_mode: selectedDestConnector?.auth_mode || undefined,
      auth_role: selectedDestConnector?.auth_role || undefined,
      api_key: selectedDestConnector?.api_key || undefined,
      service_account: selectedDestConnector?.service_account || undefined,
      // Dual-write: nested extra is SSOT for EndpointConfig / writers; flat root
      // keeps transfer-plan Map/preflight readers that still look at dest.table_exists.
      // `?? ref` only fills the *unknown* case, so a just-proven verdict is never
      // downgraded to unknown by an unflushed setState.
      ...(provenDestTableExists === null || provenDestTableExists === undefined
        ? {}
        : { table_exists: provenDestTableExists }),
      ...(provenDestTableExists === true && Object.keys(destSchemaMap).length
        ? { schema_types: destSchemaMap }
        : {}),
      extra: {
        ...(provenDestTableExists === null || provenDestTableExists === undefined
          ? {}
          : { table_exists: provenDestTableExists }),
        ...(provenDestTableExists === true && Object.keys(destSchemaMap).length
          ? { schema_types: destSchemaMap }
          : {}),
        ...(syncMode === "cdc" && allowAppendOnly ? { allow_append_only: true } : {}),
        ...foreignKeysDestExtra(foreignKeysMode),
        ...duplicateRowsDestExtra(duplicateRowsMode, syncMode),
        ...fileExportOptions.objectStoreExtra({ type: destDriverType, objectName: targetCollection }),
        ...(isVector
          ? {
              ...(vectorContentColumn ? { content_column: vectorContentColumn } : {}),
              ...(vectorEmbeddingColumn ? { embedding_column: vectorEmbeddingColumn } : {}),
              ...(metadataCols.length ? { metadata_columns: metadataCols } : {}),
              ...(vectorExcludePiiColumns
                .split(",")
                .map((s) => s.trim())
                .filter(Boolean).length
                ? {
                    exclude_pii_columns: vectorExcludePiiColumns
                      .split(",")
                      .map((s) => s.trim())
                      .filter(Boolean),
                  }
                : {}),
              ...(vectorEmbeddingModel ? { embedding_model: vectorEmbeddingModel } : {}),
              ...(vectorEmbeddingBaseUrl ? { embedding_base_url: vectorEmbeddingBaseUrl } : {}),
              ...(vectorEmbeddingEndpoint ? { embedding_endpoint: vectorEmbeddingEndpoint } : {}),
              chunk_size: vectorChunkSize,
              chunk_overlap: vectorChunkOverlap,
              chunk_strategy: vectorChunkStrategy,
              chunk_unit: vectorChunkUnit,
              ...(vectorTextTemplate ? { text_template: vectorTextTemplate } : {}),
              vector_skip_unchanged: vectorSkipUnchanged,
              ...(destDriverType === "pgvector"
                ? { vector_index: vectorIndex, vector_storage: vectorStorage }
                : {}),
              durable_embedding_cache: vectorDurableCache,
            }
          : {}),
        ...(destWriteMode === "procedure"
          ? {
              dest_write_mode: "procedure",
              dest_procedure_call: destProcedureCall.trim(),
              ...(Object.keys(destProcedureParamMap).length
                ? { dest_procedure_param_map: destProcedureParamMap }
                : {}),
              ...(Object.keys(destProcedureParams).length
                ? { dest_procedure_params: destProcedureParams }
                : {}),
            }
          : destWriteMode === "query"
            ? {
                dest_write_mode: "query",
                dest_query_sql: destQuerySql.trim(),
                ...(Object.keys(destProcedureParamMap).length
                  ? { dest_procedure_param_map: destProcedureParamMap }
                  : {}),
                ...(Object.keys(destProcedureParams).length
                  ? { dest_procedure_params: destProcedureParams }
                  : {}),
              }
            : {}),
        ...(destProcedureBefore.trim()
          ? { dest_procedure_before: destProcedureBefore.trim() }
          : {}),
        ...(destProcedureAfter.trim()
          ? { dest_procedure_after: destProcedureAfter.trim() }
          : {}),
        ...(destDriverType === "iceberg"
          ? icebergDestExtra(destIcebergCatalogMode, destWarehouse)
          : {}),
      },
    };
  };

  const isVectorDest =
    destDriverType === "pgvector" ||
    destDriverType === "qdrant" ||
    destDriverType === "weaviate" ||
    destDriverType === "pinecone" ||
    destDriverType === "milvus";

  const writeViaStagingSupported = destSupportsWriteViaStaging(destDriverType);
  const captureJournalBlockedReason =
    replayJournal
      ? "This run replays a journal — it is not captured again."
      : syncMode === "cdc"
      ? "Unavailable for CDC — change streams keep their own durable log."
      : sourceKind === "file" || sourceKind === "database"
        ? ""
        : "Unavailable for this source — files and database/SaaS sources only.";

  useEffect(() => {
    if (!writeViaStagingSupported && writeViaStaging) {
      setWriteViaStaging(false);
    }
  }, [writeViaStagingSupported, writeViaStaging]);

  useEffect(() => {
    if (
      deliveryGuarantee === "exactly_once"
      && !exactlyOnceWiredDest(destDriverType || destType)
    ) {
      setDeliveryGuarantee("at_least_once");
    }
  }, [deliveryGuarantee, destDriverType, destType]);

  const applyVectorRoutingPlan = (plan: VectorRoutingPlan) => {
    if (plan.content_column) setVectorContentColumn(plan.content_column);
    if (plan.embedding_column) setVectorEmbeddingColumn(plan.embedding_column);
    if (plan.metadata_columns?.length) {
      setVectorMetadataColumns(plan.metadata_columns.join(","));
    }
    setVectorExcludePiiColumns((plan.exclude_pii_columns || []).join(","));
    setVectorRoutingFields(plan.fields || []);
  };

  const runVectorRouting = async (autoApply: boolean) => {
    const cols =
      analysis?.columns?.map((c) => c.column_name).filter(Boolean) ||
      parsed?.columns ||
      [];
    if (!cols.length) {
      toast({ title: "No columns to route", message: "Profile a source first.", tone: "warning" });
      return;
    }
    setVectorRoutingLoading(true);
    try {
      const samples: Record<string, string[]> = {};
      const rows = (parsed?.data ?? parsed?.sample_data ?? []) as Record<string, unknown>[];
      for (const col of cols) {
        const fromAnalysis = analysis?.columns?.find((c) => c.column_name === col);
        // Enhanced analysis may not expose samples; use upload preview rows.
        const vals = rows
          .slice(0, 20)
          .map((r) => String(r?.[col] ?? ""))
          .filter(Boolean);
        if (vals.length) samples[col] = vals;
        void fromAnalysis;
      }
      const plan = await fetchVectorRouting({
        columns: cols,
        samples,
        schema_types: parsed?.schema || analysis?.columns?.reduce<Record<string, string>>((acc, c) => {
          if (c.inferred_type) acc[c.column_name] = c.inferred_type;
          return acc;
        }, {}) || {},
        analysis_columns: (analysis?.columns || []).map((c) => ({
          column_name: c.column_name,
          is_pii: c.is_pii,
          semantic_type: c.semantic_type,
        })),
      });
      setVectorRoutingFields(plan.fields || []);
      if (autoApply) applyVectorRoutingPlan(plan);
      else {
        toast({
          title: "Routing ready",
          message: `Embed=${plan.content_column || "—"} · PII excluded=${(plan.exclude_pii_columns || []).length}`,
          tone: "info",
        });
      }
    } catch (e) {
      toast({
        title: "Vector routing failed",
        message: e instanceof Error ? e.message : "Try again",
        tone: "error",
      });
    } finally {
      setVectorRoutingLoading(false);
    }
  };

  useEffect(() => {
    // Document uploads → default vector embed fields (content + provenance metadata).
    const ft = (parsed?.file_type || "").toLowerCase();
    if (!["pdf", "docx", "html", "htm"].includes(ft)) return;
    if (!vectorContentColumn) setVectorContentColumn("content");
    if (!vectorMetadataColumns) setVectorMetadataColumns("filename,page,heading,element_type,chunk_index");
  }, [parsed?.file_type, vectorContentColumn, vectorMetadataColumns]);

  useEffect(() => {
    // When a vector destination is selected and fields are still empty, auto-route once.
    if (!isVectorDest) return;
    if (vectorContentColumn || vectorRoutingFields.length) return;
    const cols = analysis?.columns?.length ? analysis.columns.map((c) => c.column_name) : parsed?.columns;
    if (!cols?.length) return;
    void runVectorRouting(true);
    // eslint-disable-next-line react-hooks/exhaustive-deps -- one-shot when dest/analysis ready
  }, [isVectorDest, analysis?.columns, parsed?.columns]);

  useEffect(() => {
    fetchTransferCapabilities()
      .then((caps) => {
        const sources = (caps.source_databases as string[] | undefined) ?? [];
        const dbs = (caps.destination_databases as string[] | undefined) ?? [];
        const exports = (caps.destination_file_formats as string[] | undefined) ?? [];
        const drivers = (caps.transfer_live_drivers as string[] | undefined) ?? [];
        setDestinationSyncModes(caps.destination_sync_modes);
        // Reinforce catalog SSOT (app boot also loads; Transfer page refreshes lists).
        setTransferLiveDrivers(drivers.length ? drivers : [...sources, ...dbs]);
        if (sources.length || drivers.length) {
          setLiveSourceTypes([...new Set([...sources, ...drivers])]);
        }
        if (dbs.length) {
          setLiveDestTypes(dbs.map((id) => ({ id, label: getConnectorDefaults(id).label })));
        }
        // D276: engines this host refuses as a destination (SQLite on the hosted
        // cloud) are listed by the API with why; the picker shows them disabled.
        setUnavailableDestTypes(unavailableDestTypesFromCapabilities(caps));
        setFileExportUnavailable(fileExportUnavailableFromCapabilities(caps));
        setLocalVariantNotes(localVariantNotesFromCapabilities(caps));
        if (exports.length) {
          setLiveExportFormats(exports.map((id) => ({ id, label: id.toUpperCase() })));
        }
        if (typeof caps.live_route_combinations === "number") {
          setLiveRouteCount(caps.live_route_combinations);
        }
        const ocr = caps.ocr as { available?: boolean; message?: string } | undefined;
        if (ocr && typeof ocr === "object") {
          setOcrStatus(ocr);
        }
        const emb = caps.embedding_cache as EmbeddingCacheStats | undefined;
        if (emb && typeof emb === "object" && typeof emb.entries === "number") {
          setEmbeddingCacheStats(emb);
          if (typeof emb.durable_default === "boolean") {
            setVectorDurableCache(emb.durable_default);
          }
        }
      })
      .catch(() => {});
  }, []);

  const refreshEmbeddingCacheStats = useCallback(async () => {
    setEmbeddingCacheBusy(true);
    try {
      const stats = await fetchEmbeddingCacheStats();
      setEmbeddingCacheStats(stats);
    } catch (err) {
      toast({
        title: "Embedding cache",
        message: err instanceof Error ? err.message : "Could not load cache stats",
        tone: "warning",
      });
    } finally {
      setEmbeddingCacheBusy(false);
    }
  }, [toast]);

  const handleClearEmbeddingCache = useCallback(async () => {
    setEmbeddingCacheBusy(true);
    try {
      const result = await clearEmbeddingCache();
      toast({
        title: "Embedding cache cleared",
        message: `Deleted ${result.deleted} durable entries` +
          (result.memory_cleared ? ` and ${result.memory_cleared} in-memory` : ""),
        tone: "success",
      });
      const stats = await fetchEmbeddingCacheStats();
      setEmbeddingCacheStats(stats);
    } catch (err) {
      toast({
        title: "Clear failed",
        message: err instanceof Error ? err.message : "Could not clear cache",
        tone: "error",
      });
    } finally {
      setEmbeddingCacheBusy(false);
    }
  }, [toast]);

  // Keep-alive leaves Studio mounted. A deleted or workspace-switched
  // connection must not keep a selected id the list no longer holds.
  const connectorStatus = { connectorsLoading, connectorsError, onRetryConnectors };
  // D410: a failed read is not the workspace's list either; it must not drop a selection.
  useEffect(() => {
    if (connectorsLoading) return;
    if (connectorsError) return;
    if (sourceConnectorId && !connectors.some((c) => c.id === sourceConnectorId)) {
      setSourceConnectorId("");
    }
  }, [connectors, connectorsLoading, connectorsError, sourceConnectorId]);

  useEffect(() => {
    if (connectorsLoading) return;
    if (connectorsError) return;
    if (connectorId && !connectors.some((c) => c.id === connectorId)) {
      setConnectorId("");
    }
  }, [connectors, connectorsLoading, connectorsError, connectorId]);

  useEffect(() => {
    // Never invent a destination type. Only coerce when an already-chosen type
    // disappeared from the live capability list.
    if (!destType || !liveDestTypes.length) return;
    if (!liveDestTypes.some((d) => d.id === destType)) {
      setDestType(liveDestTypes[0].id);
    }
  }, [liveDestTypes, destType]);

  const destConnectors = destType
    ? connectors.filter((c) => getGenericSqlGroup(c.type) === getGenericSqlGroup(destType))
    : [];
  const testedDestConnectors = destConnectors.filter((c) => c.last_test_ok !== false);
  const selectedDestConnector = destConnectors.find((c) => c.id === connectorId);
  // Honesty: only Certified / Source-only types (capabilities). Planned brands stay hidden.
  const isLiveSourceType = (type: string) => {
    if (!liveSourceTypes.length) {
      // Capabilities not loaded yet — allow duplex live drivers from the client mirror.
      return isTransferLiveType(type) || isTransferLiveType(resolveDriverType(type));
    }
    const driver = resolveDriverType(type);
    return (
      liveSourceTypes.includes(type) ||
      liveSourceTypes.includes(driver) ||
      CLOUD_SOURCE_TYPES.has(type)
    );
  };
  const isLiveDestType = (type: string) => {
    if (!liveDestTypes.length) {
      return isTransferLiveType(type) || isTransferLiveType(resolveDriverType(type));
    }
    const driver = resolveDriverType(type);
    return liveDestTypes.some((d) => d.id === type || d.id === driver);
  };
  const dbSourceConnectors = connectors.filter((c) => {
    if (CLOUD_SOURCE_TYPES.has(c.type)) return false;
    const driver = resolveDriverType(c.type);
    if (FILE_FORMAT_SOURCE_TYPES.has(driver)) return false;
    return isLiveSourceType(c.type);
  });
  const cloudSourceConnectors = connectors.filter((c) => CLOUD_SOURCE_TYPES.has(c.type));
  const transferDestConnectors = connectors.filter((c) => isLiveDestType(c.type));
  const sourceConnector =
    sourceKind === "cloud"
      ? cloudSourceConnectors.find((c) => c.id === sourceConnectorId)
      : dbSourceConnectors.find((c) => c.id === sourceConnectorId)
        ?? connectors.find((c) => c.id === sourceConnectorId && !CLOUD_SOURCE_TYPES.has(c.type));
  const isConnectorSource = sourceKind === "database" || sourceKind === "cloud";
  // Prefer non-empty lists — `??` does not skip `[]`, and route analyze can
  // overwrite transferPlan with an empty source_columns array.
  const currentSourceColumns = (() => {
    if (sourceKind === "file") return parsed?.columns?.length ? parsed.columns : [];
    if (transferPlan?.source_columns?.length) return transferPlan.source_columns;
    if (parsed?.columns?.length) return parsed.columns;
    if (analysis?.columns?.length) return analysis.columns.map((c) => c.column_name);
    return [];
  })();
  const currentSourceSchema = (() => {
    if (sourceKind === "file") return parsed?.schema ?? {};
    if (transferPlan?.source_schema && Object.keys(transferPlan.source_schema).length) {
      return transferPlan.source_schema;
    }
    if (parsed?.schema && Object.keys(parsed.schema).length) return parsed.schema;
    if (analysis?.columns?.length) {
      return Object.fromEntries(
        analysis.columns.map((c) => [c.column_name, c.inferred_type || "VARCHAR"]),
      );
    }
    return {};
  })();
  const samplePreviewRows = parsed?.sample_data ?? parsed?.data ?? [];
  /** Rows Transform profiles and previews against — file preview or connector sample. */
  const shapeSampleRows = (
    sourceKind === "file" ? samplePreviewRows : connectorSampleRows
  ) as Record<string, unknown>[];
  const currentSourceColumnsKey = currentSourceColumns.join("|");
  const currentSourceSchemaKey = JSON.stringify(currentSourceSchema);

  useEffect(() => {
    setColumnMappings((prev) => reconcileLiveSourceTypes(prev, currentSourceSchema));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [currentSourceSchemaKey]);

  useEffect(() => {
    if (step !== STEP_VALIDATE) return;
    const headers = currentSourceColumns;
    const rows = samplePreviewRows;
    if (!headers.length || !rows.length || !columnMappings.length) {
      setCellPreview(null);
      return;
    }
    const sample_rows = rows.slice(0, 25).map((row) =>
      headers.map((h) => (row[h] == null ? "" : String(row[h]))),
    );
    let cancelled = false;
    previewQuarantineCells({
      headers,
      sample_rows,
      mappings: columnMappings.map((m) => ({
        source: m.source,
        target: m.target,
        transform: uiTransformToEngine(m.transform, m.engineTransform),
        target_type: m.destType || undefined,
        struct_policy: m.structPolicy,
      })),
      column_types: (currentSourceSchema || {}) as Record<string, string>,
      sample_size: 25,
      // Same image as the gates: the recipe runs on the read, so scanning the
      // raw cell reports a finding on a value the writer never binds.
      shape_recipe: recipePayload(shapeSteps),
      date_locale: dateLocale,
      number_locale: numberLocale,
      source_kind: sourceKind,
      source_type: resolveDriverType(sourceConnector?.type || "") || undefined,
      // A document source's drop_column also drops what the reader flattened
      // out of that sub-document (D443): the server reads the same source.
      source_connector_id: sourceKind === "database" ? sourceConnectorId || undefined : undefined,
      source_table: sourceKind !== "database"
        ? undefined
        : sourceConnector?.type === "mongodb"
          ? sourceCollection || undefined
          : sourceReadMode === "table" ? sourceTable || undefined : undefined,
      dest_db: destDriverType || undefined,
    })
      .then((res) => {
        if (!cancelled) setCellPreview(res);
      })
      .catch(() => {
        if (!cancelled) setCellPreview(null);
      });
    return () => {
      cancelled = true;
    };
  }, [step, currentSourceColumnsKey, columnMappings, samplePreviewRows, currentSourceSchema, currentSourceColumns, shapeSteps, dateLocale, numberLocale, sourceKind, sourceConnector?.type, destDriverType, sourceConnectorId, sourceCollection, sourceTable, sourceReadMode]);

  // A name-matched column is a starting point for the operator, never a claim
  // about the column's behaviour — the declaration beside it carries that.
  const cursorCandidate = findColumn(currentSourceColumns, [
    /^updated_at$/i,
    /^modified_at$/i,
    /^created_at$/i,
    /timestamp/i,
    /_at$/i,
    /date/i,
  ]);
  const primaryKeyCandidate = findColumn(currentSourceColumns, [
    /^id$/i,
    /_id$/i,
    /uuid/i,
    /primary/i,
    /key/i,
  ]);
  const requiresCursor = syncMode === "incremental_append" || syncMode === "incremental_deduped" || syncMode === "cdc";
  const requiresPrimaryKey =
    syncMode === "incremental_deduped"
    || syncMode === "cdc"
    || syncMode === "scd2"
    || syncMode === "mirror";
  const sourceStreamName = sourceKind === "file"
    ? sourceFileName?.replace(/\.[^/.]+$/, "") || "uploaded_file"
    : sourceKind === "cloud"
      ? cloudPath.split("/").filter(Boolean).pop() || "cloud_object"
      : sourceCollection || sourceTable || "source_stream";
  // Comma-separated tables → multi-stream contracts (each gets its own watermark).
  const sourceStreamInputRaw = sourceKind === "database"
    ? (sourceConnector?.type === "mongodb"
      ? sourceCollection
      : isCallableSourceMode(sourceReadMode)
        ? procedureStreamName(procedureCall)
        : sourceTable)
    : "";
  const multiStreamNames = parseStreamNames(sourceStreamInputRaw);
  /** First named stream — API table/collection field (never the raw CSV string). */
  const primarySourceStream = primaryStreamName(sourceStreamInputRaw);
  const isMultiStreamSource = multiStreamNames.length > 1;
  const advancedStreamNames = isMultiStreamSource ? multiStreamNames : [sourceStreamName];
  const routeSyncModes = useMemo(
    () =>
      availableSyncModes({
        destDriver: destDriverType || destType || "",
        sourceDriver: resolveDriverType(sourceConnector?.type || "") || "",
        sourceKind,
        isMultiStream: isMultiStreamSource,
        sourceReadMode,
        destWriteMode,
      }),
    [destDriverType, destType, sourceConnector?.type, sourceKind, isMultiStreamSource, sourceReadMode, destWriteMode],
  );
  // Client deploy: never leave an engine-unsupported mode selected after route change.
  useEffect(() => {
    if (!routeSyncModes.some((m) => m.id === syncMode)) {
      const fallback =
        routeSyncModes.find((m) => m.id === "full_refresh_append")?.id
        || routeSyncModes[0]?.id
        || "full_refresh_append";
      setSyncMode(fallback as SyncModeId);
    }
  }, [routeSyncModes, syncMode]);
  const mapStreamsDiverge = useMemo(() => {
    const ok = streamPreviews.filter((s) => s.status === "ok" && (s.columns?.length ?? 0) > 0);
    if (ok.length < 2) return false;
    const sig = (cols: string[]) => [...cols].map((c) => c.toLowerCase()).sort().join("|");
    const first = sig(ok[0].columns || []);
    return ok.some((s) => sig(s.columns || []) !== first);
  }, [streamPreviews]);
  const sourceColumnsByStream = useMemo(() => {
    const out: Record<string, string[]> = {};
    for (const preview of streamPreviews) {
      if (preview.status === "ok" && preview.columns?.length) {
        out[preview.name] = preview.columns;
      }
    }
    return out;
  }, [streamPreviews]);
  const sourceSchemaByStream = useMemo(() => {
    const out: Record<string, Record<string, string>> = {};
    for (const preview of streamPreviews) {
      if (preview.status === "ok" && preview.schema && Object.keys(preview.schema).length) {
        out[preview.name] = preview.schema;
      }
    }
    return out;
  }, [streamPreviews]);
  const streamContracts = buildStreamContracts({
    streamNames: advancedStreamNames,
    syncMode,
    schemaPolicy,
    validationMode,
    fieldCount: currentSourceColumns.length,
    requiresCursor,
    requiresPrimaryKey,
    defaultCursor: cursorField,
    defaultPrimaryKey: primaryKeyField,
    defaultCursorSemantics: cursorSemantics,
    streamFields,
    snapshotMode: syncMode === "cdc" ? snapshotMode : undefined,
    mirrorDeleteMode: syncMode === "mirror" ? mirrorDeleteMode : undefined,
    streamMappings: isMultiStreamSource
      ? {
          ...streamMappings,
          [mapActiveStream || primarySourceStream]: columnMappings,
        }
      : undefined,
  });
  const streamContractIssue = firstStreamContractIssue({
    streamNames: advancedStreamNames,
    sourceColumns: currentSourceColumns,
    sourceColumnsByStream,
    requiresCursor,
    requiresPrimaryKey,
    defaultCursor: cursorField,
    defaultPrimaryKey: primaryKeyField,
    defaultCursorSemantics: cursorSemantics,
    streamFields,
    syncMode,
    validationMode,
  });
  const streamNeedsReview = streamContractIssue !== null;
  const syncModeLabel =
    routeSyncModes.find((m) => m.id === syncMode)?.label
    ?? SYNC_MODES.find((m) => m.id === syncMode)?.label
    ?? syncMode;
  const schemaPolicyLabel = SCHEMA_POLICIES.find((p) => p.id === schemaPolicy)?.label ?? schemaPolicy;

  const uniqueKeySuggestions = useMemo(
    () =>
      suggestUniqueKeyCandidates(
        samplePreviewRows as Record<string, unknown>[],
        currentSourceColumns,
        { exclude: primaryKeyField ? [primaryKeyField] : [], limit: 5 },
      ),
    [samplePreviewRows, currentSourceColumns, primaryKeyField],
  );
  const formatControlCharsSeen = useMemo(
    () => rowsContainFormatControlChars(shapeSampleRows),
    [shapeSampleRows],
  );
  const compositeKeySuggestions = useMemo(
    () =>
      suggestCompositeUniqueKeyCandidates(
        samplePreviewRows as Record<string, unknown>[],
        currentSourceColumns,
        { exclude: primaryKeyField && !primaryKeyField.includes(",") ? [primaryKeyField] : [], limit: 3 },
      ),
    [samplePreviewRows, currentSourceColumns, primaryKeyField],
  );

  /** Opens Advanced drawer in-place — never navigates away from Map / Validate. */
  const openIdentitySettings = useCallback(() => {
    setAdvancedLocaleFocus(null);
    setAdvancedOpen(true);
    toast({
      title: "Advanced settings",
      message:
        "Primary key, sync mode, cursor, and write policies. Stay on this step — close the drawer when done, then continue or re-run Validate.",
      tone: "info",
    });
  }, [toast]);

  /** Validate Set date/number locale — open Advanced and land on that control. */
  const openLocaleSettings = useCallback(
    (kind: "date" | "number") => {
      setAdvancedLocaleFocus(kind);
      setAdvancedOpen(true);
      toast({
        title: kind === "date" ? "Date locale" : "Number locale",
        message:
          kind === "date"
            ? "Set DMY or MDY. Auto will not guess 01/02/2024. Re-run Validate after you choose."
            : "Set US or EU. Auto will not guess 1,234. Re-run Validate after you choose.",
        tone: "info",
      });
    },
    [toast],
  );

  // Fix-bad-data is Validate-only — close if the operator leaves the step.
  useEffect(() => {
    if (step !== STEP_VALIDATE && badDataFixOpen) setBadDataFixOpen(false);
  }, [step, badDataFixOpen]);

  const applyPrimaryKeySuggestion = useCallback(
    (column: string) => {
      if (!column) return;
      primaryKeyClearedRef.current = false;
      setPrimaryKeyField(column);
      const stream = primarySourceStream || sourceStreamName;
      if (stream) {
        setStreamFields((prev) => ({
          ...prev,
          [stream]: {
            ...(prev[stream] || { cursorField: "", primaryKeyField: "" }),
            primaryKeyField: column,
          },
        }));
      }
      const isComposite = column.includes(",");
      toast({
        title: isComposite ? `Composite identity selected: ${column.replace(/,/g, " + ")}` : `Identity selected: ${column}`,
        message: isComposite
          ? "Composite unique in the Validate sample only — use when a single column is a false PK. Confirm in Advanced, then Re-run Validate."
          : "Unique in the Validate sample only — confirm in Advanced, then Re-run Validate.",
        tone: "info",
      });
    },
    [primarySourceStream, sourceStreamName, toast],
  );

  const clearPrimaryKey = useCallback(() => {
    primaryKeyClearedRef.current = true;
    declaredPrimaryKeyRef.current = "";
    setPrimaryKeyField("");
    const stream = primarySourceStream || sourceStreamName;
    if (stream) {
      setStreamFields((prev) => ({
        ...prev,
        [stream]: {
          ...(prev[stream] || { cursorField: "", primaryKeyField: "" }),
          primaryKeyField: "",
        },
      }));
    }
  }, [primarySourceStream, sourceStreamName]);

  const buildSourceEndpoint = () => {
    if (sourceKind === "file") {
      return {
        kind: "file",
        format: parsed?.file_type ?? sourceFileName?.split(".").pop() ?? "csv",
        filename: sourceFileName,
        ...(parsed?.file_id ? { file_id: parsed.file_id } : {}),
      };
    }
    if (!sourceConnector) return { kind: "database", format: "", connector_id: sourceConnectorId };
    const isMongo = sourceConnector.type === "mongodb";
    const isDynamo = sourceConnector.type === "dynamodb";
    // Never send "a, b" as one object name — multi-stream uses stream_contracts.
    const tableOrPath = sourceKind === "cloud"
      ? cloudPath.trim()
      : (isDynamo
        ? (primarySourceStream || sourceConnector.database || "")
        : primarySourceStream);
    const callable = isCallableSourceMode(sourceReadMode) && !isMongo && !isDynamo;
    const procName = callable ? procedureStreamName(procedureCall) : "";
    return {
      kind: "database",
      format: sourceConnector.type,
      connector_id: sourceConnectorId,
      database: isDynamo ? tableOrPath : sourceConnector.database,
      table: isMongo ? undefined : (callable ? procName : tableOrPath) || undefined,
      collection: isMongo ? tableOrPath : undefined,
      auth_source: sourceConnector.auth_source || undefined,
      auth_mode: sourceConnector.auth_mode || undefined,
      auth_role: sourceConnector.auth_role || undefined,
      api_key: sourceConnector.api_key || undefined,
      service_account: sourceConnector.service_account || undefined,
      ...(syncMode === "cdc" && multiSubnetFailover
        ? { multi_subnet_failover: true }
        : {}),
      ...(callable
        ? {
            source_read_mode: sourceReadMode,
            procedure_call: sourceReadMode === "procedure" ? procedureCall.trim() : undefined,
            source_query: sourceReadMode === "query" ? procedureCall.trim() : undefined,
            procedure_params: Object.keys(procedureParams).length ? procedureParams : undefined,
            extra: {
              source_read_mode: sourceReadMode,
              procedure_call: sourceReadMode === "procedure" ? procedureCall.trim() : "",
              source_query: sourceReadMode === "query" ? procedureCall.trim() : "",
              procedure_params: procedureParams,
            },
          }
        : {}),
    };
  };

  const buildPlanPayload = useCallback(() => ({
    name: sourceFileName ?? sourceStreamName,
    source: buildSourceEndpoint(),
    destination: destKindMode === "file_export"
      ? fileExportOptions.endpoint({ format: exportFormat, database: targetDb, outputPath: destOutputPath })
      : buildDestinationEndpoint(),
    source_columns: currentSourceColumns,
    source_schema: currentSourceSchema,
    target_columns: destColumns,
    target_schema: destSchemaMap,
    row_count_estimate: parsed?.row_count ?? sourceRowEstimate ?? 0,
    // Cap samples — large Mongo/document rows were timing out plan persistence (15s).
    sample_rows: (parsed?.data ?? parsed?.sample_data)?.slice(0, 25) ?? [],
    policies: {
      sync_mode: syncMode,
      schema_policy: schemaPolicy,
      // The operator's policy, not a default: manual review gates create-new DDL.
      schema_policy_declared: true,
      validation_mode: validationMode,
      date_locale: dateLocale,
      number_locale: numberLocale,
      backfill_new_fields: backfillNewFields,
      write_via_staging: writeViaStaging,
      priority_column: priorityColumn || "",
      priority_direction: priorityColumn ? priorityDirection : "desc",
      row_limit: rowLimit > 0 ? rowLimit : 0,
      stream_contracts: streamContracts,
      ...(() => {
        const bind = contractBindFromPolicies({
          contract_id: boundContractId,
          require_signed_contract: requireSignedContract,
        });
        return {
          contract_id: bind.contractId,
          require_signed_contract: bind.requireSigned,
        };
      })(),
      require_reversibility: requireReversibility,
    },
  }), [
    file,
    sourceStreamName,
    sourceKind,
    parsed,
    sourceRowEstimate,
    sourceConnector,
    sourceConnectorId,
    sourceCollection,
    sourceTable,
    sourceReadMode,
    procedureCall,
    primarySourceStream,
    cloudPath,
    destKindMode,
    exportFormat,
    exportFormulaProtection,
    tsvNullMarker,
    targetDb,
    currentSourceColumns,
    currentSourceSchema,
    destColumns,
    destSchemaMap,
    syncMode,
    schemaPolicy,
    validationMode,
    dateLocale,
    numberLocale,
    backfillNewFields,
    writeViaStaging,
    priorityColumn,
    priorityDirection,
    rowLimit,
    streamContracts,
    connectorId,
    destType,
    destHost,
    destPort,
    destSchema,
    destUsername,
    destPassword,
    destConnectionString,
    destOutputPath,
    destWarehouse,
    destIcebergCatalogMode,
    targetCollection,
    destTableExists,
    destWriteMode,
    destProcedureCall,
    destQuerySql,
    destProcedureParams,
    destProcedureBefore,
    destProcedureAfter,
    destProcedureParamMap,
    boundContractId,
    requireSignedContract,
    requireReversibility,
  ]);

  const ensurePersistedPlan = useCallback(async (
    validationOverride?: ValidationMode,
    columnOverrides?: {
      source_columns?: string[];
      source_schema?: Record<string, string>;
      target_columns?: string[];
      target_schema?: Record<string, string>;
    },
  ): Promise<string | null> => {
    const sourceCols = columnOverrides?.source_columns?.length
      ? columnOverrides.source_columns
      : currentSourceColumns;
    if (!sourceCols.length) return null;
    const base = buildPlanPayload();
    const payload = {
      ...base,
      source_columns: sourceCols,
      source_schema: columnOverrides?.source_schema ?? base.source_schema,
      ...(columnOverrides?.target_columns
        ? {
            target_columns: columnOverrides.target_columns,
            target_schema: columnOverrides.target_schema ?? {},
          }
        : {}),
    };
    // setState for validationMode is async — honor explicit override so plan
    // preflight never runs as stale "strict" after Quarantine → balanced.
    if (validationOverride) {
      payload.policies = { ...payload.policies, validation_mode: validationOverride };
    }
    try {
      if (persistedPlanId) {
        await updateTransferPlan(persistedPlanId, payload);
        return persistedPlanId;
      }
      const { plan } = await createTransferPlan(payload);
      planHeadRef.current = headVersion(plan as { revisions?: Array<{ version?: number }> });
      setPersistedPlanId(plan.id);
      return plan.id;
    } catch (e) {
      console.error("Transfer plan persistence failed:", e);
      // Do not map against a stale plan — fall through to direct /transfer/map.
      return null;
    }
  }, [buildPlanPayload, currentSourceColumns, persistedPlanId]);

  const buildMappingsFromSource = useCallback((
    columns: import("../lib/types").ColumnAnalysis[] | undefined,
    targetCols?: string[],
  ) => {
    const rows = parsed?.data ?? parsed?.sample_data;
    if (columns?.length) {
      const destCols = targetCols ?? destColumns;
      return mappingsFromAnalysis(columns, rows, destCols);
    }
    const sourceCols = parsed?.columns ?? transferPlan?.source_columns ?? [];
    if (!sourceCols.length) return [];
    const destSet = new Set((targetCols ?? destColumns).map((c) => c.toLowerCase()));
    const pendingDest = destSet.size === 0;
    return sourceCols.map((col) => ({
      source: col,
      target: col,
      confidence: pendingDest ? Math.min(0.7, 0.55) : 0.7,
      inferredType: parsed?.schema?.[col] ?? transferPlan?.source_schema?.[col] ?? "string",
      sample: rows?.find((r) => r[col] != null)?.[col] != null
        ? String(rows!.find((r) => r[col] != null)![col])
        : undefined,
      approved: false,
      existsInDestination: destSet.has(col.toLowerCase()),
      createNew: !pendingDest && !destSet.has(col.toLowerCase()) ? true : undefined,
      assignmentStrategy: pendingDest
        ? "pending_dest_schema" as const
        : (!destSet.has(col.toLowerCase()) ? "create_compatible_new" as const : undefined),
      reason: pendingDest
        ? "Identity mapping — destination schema not loaded yet"
        : "Identity mapping (pipeline unavailable)",
      transform: "none" as const,
      requiresReview: pendingDest || undefined,
    }));
  }, [parsed, transferPlan, destColumns]);

  const mappingGenRef = useRef(0);
  /**
   * Latest `loadDestinationSchema`. Map runs before that function is declared and
   * must not close over a stale render's copy, so it is reached through a ref.
   */
  const loadDestSchemaRef = useRef<
    ((opts?: { force?: boolean; endpoint?: DestinationProbeEndpoint }) => Promise<{
      columns: string[];
      schema: Record<string, string>;
      tableExists: boolean | null;
      connected: boolean | null;
      message: string;
    }>) | null
  >(null);

  /** Rematch invents identity dests. Stamp compiled workbook names after every commit. */
  const stampCompiledWorkbookMappings = useCallback(
    (mappings: EditableMapping[], sourceTable?: string) => {
      const report = businessRuleReportRef.current;
      if (!report || !mappings.length) return mappings;
      return mergeBusinessRules(mappings, report, {
        sourceTable: sourceTable || primarySourceStream || undefined,
      });
    },
    [primarySourceStream],
  );

  const applyLatestPlanMappings = useCallback((rows: PlanMappingRow[]) => {
    // Keeps operator decisions (approved targets, omits) so the next
    // regeneration does not re-propose them.
    const latest = editorFromLatestRevision(rows, {
      sampleRows: parsed?.data ?? parsed?.sample_data,
      destColumns: destColumns.length ? destColumns : undefined,
      threshold: confidenceThresholdForMode(validationMode),
      destSchema: destSchemaMap,
    });
    columnMappingsRef.current = latest;
    setColumnMappings(latest);
    dispatchPlanConflictNote({ kind: "resolved" });
  }, [parsed, destColumns, validationMode, destSchemaMap]);
  const notifyPlanConflict = useCallback(
    (title: string, message: string, tone: "success" | "info" | "warning" | "error") => {
      if (tone !== "error") dispatchPlanConflictNote({ kind: "resolved" });
      toast({ title, message, tone });
    },
    [toast],
  );
  const planConflict = usePlanConflict({
    api: planConflictApi,
    headRef: planHeadRef,
    onUseLatest: applyLatestPlanMappings,
    notify: notifyPlanConflict,
  });
  /** Show the comparison for `mine`; "resolved" when the plan already holds it. */
  const openPlanConflict = useCallback(
    (planId: string, mine: PlanMappingRow[], origin: "validate" | "map" | "execute" | "approve") => {
      lastPlanConflictRef.current = { planId, mine, origin };
      return planConflict.open(planId, mine, origin);
    },
    [planConflict.open],
  );
  /** After a non-conflict failure of this page's own write: adopt the head only if what landed is ours. */
  const adoptHeadIfOurs = useCallback(async (planId: string, mine: PlanMappingRow[]) => {
    try {
      const { plan } = await getTransferPlan(planId);
      const head = headIfOurs(plan, mine);
      if (head != null) planHeadRef.current = head;
    } catch {
      // Unknown: keep the head; a later save meets the comparison if needed.
    }
  }, []);
  /** The editor's mappings exactly as a save sends them (omits, transforms, overrides). */
  const editorMappingRows = (): PlanMappingRow[] => conflictMineFromEditor(columnMappingsRef.current);

  const applyPipelineMappings = useCallback(
    async (
      targetCols?: string[],
      targetSchema?: Record<string, string>,
      analysisOverride?: import("../lib/types").EnhancedAnalysis | null,
      destinationTableExistsOverride?: boolean | null,
    ) => {
      const sourceCols =
        (parsed?.columns?.length ? parsed.columns : null)
        ?? analysisOverride?.columns.map((c) => c.column_name)
        ?? analysis?.columns.map((c) => c.column_name)
        ?? (transferPlan?.source_columns?.length ? transferPlan.source_columns : null)
        ?? [];
      if (!sourceCols.length) return [];
      const threshold = confidenceThresholdForMode(validationMode);
      const declaredSchema = parsed?.schema ?? transferPlan?.source_schema ?? {};
      // Transform (pre-load) runs on the read, before Map. So the columns and
      // carriers Map decides fidelity from are the ones the recipe produces, not
      // the raw source they replaced — otherwise a column rounded to whole
      // numbers is still explained as a lossy decimal the writer would refuse.
      // The plan keeps declared source truth: the recipe is applied once, by the
      // engine, on the read.
      const image = shapeIdentityRef.current;
      const transformed = Boolean(image && image.columns.length);
      const mapSourceCols = transformed && image ? image.columns : sourceCols;
      const mapSourceSchema = transformed && image
        ? Object.fromEntries(
            mapSourceCols.map((column) => [
              column,
              image.columnTypes[column] ?? declaredSchema[column] ?? "VARCHAR",
            ]),
          )
        : declaredSchema;
      const gen = ++mappingGenRef.current;
      const rows = parsed?.data ?? parsed?.sample_data;
      const analysisCols = analysisOverride?.columns ?? analysis?.columns;
      let existsForMap =
        destinationTableExistsOverride !== undefined
          ? destinationTableExistsOverride
          : (destTableExists ?? destTableExistsRef.current);
      let mapTargetCols = targetCols;
      let mapTargetSchema = targetSchema;
      // Destination existence is a fact the catalog can settle, not an unknown to
      // map against. Mapping with `null` left every target_type empty, so Map
      // showed ten columns of "loses fidelity (T → T)" behind a Risk Contract that
      // no signature could clear. Probe once here: the answer is either real
      // destination types or proof of absence, i.e. a CREATE plan.
      if (
        existsForMap == null
        && destKindMode === "database"
        && (Boolean(connectorId) || isInlineDestinationConfigured(buildDestinationEndpoint()))
        && Boolean(targetCollection.trim())
      ) {
        try {
          const probed = await loadDestSchemaRef.current?.();
          if (probed) {
            existsForMap = probed.tableExists;
            if (probed.tableExists === true && probed.columns.length && !targetCols?.length) {
              mapTargetCols = probed.columns;
              mapTargetSchema = probed.schema;
            }
          }
        } catch {
          // Probe failed — existence stays unknown and the engine stays fail-closed.
        }
      }
      const commitMappings = (
        next: EditableMapping[],
        llmUsed: boolean,
        proof: import("../components/MappingProofDrawer").MappingProof | null,
      ) => {
        if (gen !== mappingGenRef.current) return next;
        const prior = columnMappingsRef.current;
        if (!next.length && sourceCols.length) {
          const identity = stampCompiledWorkbookMappings(
            carryOperatorDecisions(
              reapplySeededTargets(
                buildMappingsFromSource(analysisCols, targetCols),
                jobSeedMappingsRef.current,
              ),
              prior,
            ),
          );
          if (identity.length) {
            setColumnMappings(identity);
            setLlmMappingUsed(false);
            setMappingProof(null);
            return identity;
          }
        }
        // The job's targets stay the baseline for every re-proposal on this
        // route; operator edits still win through carryOperatorDecisions.
        const carried = stampCompiledWorkbookMappings(
          carryOperatorDecisions(reapplySeededTargets(next, jobSeedMappingsRef.current), prior),
        );
        setColumnMappings(carried);
        setLlmMappingUsed(llmUsed);
        setMappingProof(proof);
        return carried;
      };
      let mappedViaPlan: string | null = null;
      let mapRequestId = "";
      try {
        // Prefer direct map when fresh dest schema is in-hand — plan persistence
        // can lag React state and previously wiped create-new proposals.
        // A declared transform is also a reason to map directly: the persisted
        // plan holds declared source truth, not the transformed image, so only
        // the direct call can be asked about the columns the writer will see.
        const useDirect = Boolean(mapTargetCols?.length) || !persistedPlanId || transformed;
        let result: Awaited<ReturnType<typeof mapTransferColumns>>;
        if (!useDirect) {
          // The plan records declared source truth — the engine applies the
          // recipe on the read, so persisting the transformed image here would
          // apply it twice.
          const planId = await ensurePersistedPlan(undefined, {
            source_columns: sourceCols,
            source_schema: declaredSchema,
            target_columns: mapTargetCols,
            target_schema: mapTargetSchema,
          });
          if (planId) {
            mappedViaPlan = planId;
            mapRequestId = newMapRequestId();
            result = await mapTransferPlan(planId, {
              client_request_id: mapRequestId,
              validation_mode: validationMode,
              use_llm: true,
              source_samples: buildSourceSamples(),
            });
            const mappedVersion = (result as { version?: unknown }).version;
            if (typeof mappedVersion === "number") planHeadRef.current = mappedVersion;
          } else {
            result = await mapTransferColumns({
              source_columns: mapSourceCols,
              source_schema: mapSourceSchema,
              target_columns: mapTargetCols?.length ? mapTargetCols : undefined,
              target_schema: mapTargetSchema,
              target_key_columns: currentDestKeyColumns(),
              destination: mapKeyDestination(),
              validation_mode: validationMode,
              file_format: parsed?.file_type
                ?? (sourceKind !== "file" ? sourceConnector?.type : undefined)
                ?? sourceFileName?.split(".").pop(),
              use_llm: true,
              source_samples: buildSourceSamples(),
              destination_db_type: destKindMode === "file_export" ? exportFormat : destType,
              sync_mode: syncMode,
              source_kind: mapSourceKind,
              destination_table_exists:
                destKindMode === "database" ? existsForMap : false,
            });
          }
        } else {
          result = await mapTransferColumns({
            source_columns: mapSourceCols,
            source_schema: mapSourceSchema,
            target_columns: mapTargetCols?.length ? mapTargetCols : undefined,
            target_schema: mapTargetSchema,
            target_key_columns: currentDestKeyColumns(),
            destination: mapKeyDestination(),
            validation_mode: validationMode,
            file_format: parsed?.file_type
              ?? (sourceKind !== "file" ? sourceConnector?.type : undefined)
              ?? sourceFileName?.split(".").pop(),
            use_llm: true,
            source_samples: buildSourceSamples(),
            destination_db_type: destKindMode === "file_export" ? exportFormat : destType,
            sync_mode: syncMode,
            source_kind: mapSourceKind,
            destination_table_exists:
              destKindMode === "database" ? existsForMap : false,
          });
          // Do NOT create an empty draft plan here. Fire-and-forget create races
          // Validate (which may sync a good plan) and leaves Execute pointing at a
          // draft with zero revisions → "Plan has no mappings". Plan persistence
          // happens on Validate via ensurePersistedPlan + syncTransferPlanMappings.
        }
        const mapped = editableFromPipelineMappings(
          result.mappings ?? [],
          rows,
          mapTargetCols,
          threshold,
          mapTargetSchema,
        );
        const shape = (result as { shape_contract?: typeof shapeContract }).shape_contract;
        if (shape && typeof shape === "object") {
          // Create-new has nothing to be "extra" against (G13 is dest-exists only).
          const extras = (shape as { shape?: string }).shape === "create_new_table" ? [] : [
            ...((shape as { unaccounted_sources?: string[] }).unaccounted_sources || []),
            ...(((shape as { columns?: Array<{ source?: string; kind?: string }> }).columns || [])
              .filter((c) => c.kind === "add_proposed" || c.kind === "pending" || c.kind === "unaccounted")
              .map((c) => c.source || "")
              .filter(Boolean)),
          ];
          setShapeContract({
            ...shape,
            extra_source_columns: [...new Set(extras)],
          });
        } else {
          setShapeContract(null);
        }
        // D321: a destination read Map could not make (server busy, timeout)
        // is named, with what Map did instead, rather than passed over.
        const probeNotes = mapProbeFallbackNotes(result);
        setMapProbeNotes(probeNotes);
        if (probeNotes.length) {
          toast({ title: "Map could not check the destination", message: probeNotes.join(" "), tone: "warning" });
        }
        return commitMappings(
          mapped,
          Boolean(result.llm?.llm_used),
          (result as { mapping_proof?: import("../components/MappingProofDrawer").MappingProof }).mapping_proof ?? null,
        );
      } catch (e) {
        if (isPlanVersionConflict(e) && mappedViaPlan) {
          // Map's result was not stored: the plan changed while it ran. Keep
          // what is on screen and show the comparison; goToMapping stops.
          mapConflictRef.current = true;
          void openPlanConflict(mappedViaPlan, editorMappingRows(), "map");
          return columnMappingsRef.current;
        }
        if (mappedViaPlan && isClientSideFailure(e)) {
          // The client gave up (timeout / abort / network) and the server may
          // still have committed this Map: adopt the head only if the newest
          // revision carries this request's id. A server answer is never ours.
          const planId = mappedViaPlan;
          const requestId = mapRequestId;
          void getTransferPlan(planId)
            .then(({ plan }) => {
              const head = headAfterOwnMap(plan, planHeadRef.current, requestId);
              if (head != null) planHeadRef.current = head;
            })
            .catch(() => undefined);
        }
        console.error("Mapping pipeline failed:", e);
        setMapProbeNotes([]);
        let fallback = reapplySeededTargets(
          buildMappingsFromSource(analysisCols, mapTargetCols),
          jobSeedMappingsRef.current,
        );
        // Without the pipeline nothing has projected a destination type. For a
        // database destination whose columns were never read, the source type is
        // not an answer — echoing it printed "VARCHAR(16777216) → VARCHAR(16777216)"
        // and let the operator approve a destination that was never inspected.
        const destSchemaUnread =
          destKindMode === "database" && !(mapTargetCols?.length ?? destColumns.length);
        if (destSchemaUnread) {
          fallback = fallback.map(markMappingDestUnread);
        }
        if (fallback.length) {
          toast({
            title: destSchemaUnread ? "Destination schema not read" : "Using fallback mappings",
            message: destSchemaUnread
              ? "The mapping engine could not be reached, so no destination type was projected. "
                + "Reload the destination schema on Map before continuing."
              : "Semantic pipeline unavailable — showing AI-classified column pairs. Review before transfer.",
            tone: "warning",
          });
        }
        return commitMappings(fallback, false, null);
      }
    },
    [
      parsed,
      analysis,
      transferPlan,
      validationMode,
      file,
      sourceKind,
      sourceConnector,
      buildSourceSamples,
      ensurePersistedPlan,
      buildMappingsFromSource,
      toast,
      persistedPlanId,
      destKindMode,
      exportFormat,
      destType,
      syncMode,
      destTableExists,
      destColumns,
      connectorId,
      targetCollection,
      stampCompiledWorkbookMappings,
      openPlanConflict,
    ],
  );

  /** Semantic map for one multi-stream source table (uses that stream's columns). */
  const mapColumnsForStream = useCallback(
    async (streamName: string): Promise<EditableMapping[]> => {
      const preview = streamPreviews.find((s) => s.name === streamName && s.status === "ok");
      const sourceCols = preview?.columns?.length
        ? preview.columns
        : (analysis?.columns.map((c) => c.column_name) ?? []);
      if (!sourceCols.length) return [];
      const sourceSchema = preview?.schema ?? {};
      const rows = preview?.rows?.length ? preview.rows : undefined;
      const threshold = confidenceThresholdForMode(validationMode);
      const targetCols = destColumns.length ? destColumns : undefined;
      const targetSchema = destSchemaMap;
      try {
        const result = await mapTransferColumns({
          source_columns: sourceCols,
          source_schema: sourceSchema,
          target_columns: targetCols,
          target_schema: targetSchema,
          target_key_columns: currentDestKeyColumns(),
          destination: mapKeyDestination(),
          validation_mode: validationMode,
          file_format: sourceConnector?.type,
          use_llm: true,
          source_samples: buildColumnSamples(sourceCols, rows ?? []),
          destination_db_type: destKindMode === "file_export" ? exportFormat : destType,
          sync_mode: syncMode,
          source_kind: mapSourceKind,
          destination_table_exists:
            destKindMode === "database"
              ? (destTableExists ?? destTableExistsRef.current)
              : false,
        });
        return stampCompiledWorkbookMappings(
          editableFromPipelineMappings(
            result.mappings,
            rows,
            targetCols,
            threshold,
            targetSchema,
          ),
          streamName,
        );
      } catch (e) {
        console.error(`Stream mapping failed for ${streamName}:`, e);
        return stampCompiledWorkbookMappings(
          sourceCols.map((col) => ({
            source: col,
            target: col,
            confidence: 0.5,
            approved: false,
            requiresReview: true,
            existsInDestination: (targetCols || []).some((t) => t.toLowerCase() === col.toLowerCase()),
            reason: "Fallback identity mapping (stream rematch unavailable)",
            transform: "none" as const,
          })),
          streamName,
        );
      }
    },
    [
      streamPreviews,
      analysis,
      validationMode,
      destColumns,
      destSchemaMap,
      sourceConnector,
      destKindMode,
      exportFormat,
      destType,
      syncMode,
      destTableExists,
      stampCompiledWorkbookMappings,
    ],
  );

  const remapWithDestination = async (targetCols: string[], targetSchema: Record<string, string>) => {
    await applyPipelineMappings(targetCols, targetSchema);
  };

  /**
   * Publish a probe result only when it differs from what Studio already holds.
   * Map depends on these two values by identity, and Map probes the destination,
   * so re-publishing an equal answer was a self-feeding probe loop.
   */
  const commitDestSchema = (columns: string[], schema: Record<string, string>) => {
    if (!sameColumnList(destColumns, columns)) setDestColumns(columns);
    if (!sameSchemaMap(destSchemaMap, schema)) setDestSchemaMap(schema);
  };

  const currentDestinationEndpoint = buildDestinationEndpoint();
  /** The table Map maps onto, so the server reads its keys from the catalog (D369). */
  const mapKeyDestination = (): Record<string, unknown> | undefined =>
    destKindMode === "database" && targetCollection.trim() ? { ...buildDestinationEndpoint() } : undefined;
  const currentDestinationProbeKey = destinationSchemaProbeKey(currentDestinationEndpoint, connectorId);
  destSchemaIdentityRef.current = currentDestinationProbeKey;

  const loadDestinationSchema = async (opts?: {
    force?: boolean;
    endpoint?: DestinationProbeEndpoint;
  }): Promise<{
    columns: string[];
    schema: Record<string, string>;
    tableExists: boolean | null;
    connected: boolean | null;
    message: string;
  }> => {
    const endpoint = opts?.endpoint ?? buildDestinationEndpoint();
    if (
      destKindMode !== "database"
      || (!connectorId && !isInlineDestinationConfigured(endpoint))
    ) {
      return {
        columns: destColumns,
        schema: destSchemaMap,
        tableExists: destCatalogExists(destKindMode, destTableExists),
        connected: null,
        message: "",
      };
    }
    const tableKey = destinationSchemaProbeKey(endpoint, connectorId);
    if (tableKey !== destSchemaIdentityRef.current) {
      return {
        columns: destColumns,
        schema: destSchemaMap,
        tableExists: destTableExists,
        connected: null,
        message: "",
      };
    }
    if (
      !opts?.force
      && shouldSkipAutoDestProbe(destProbeFailureRef.current, tableKey, Date.now())
    ) {
      return {
        columns: destColumns,
        schema: destSchemaMap,
        tableExists: destTableExists,
        connected: false,
        message: destConnectionError,
      };
    }
    const gen = ++destSchemaGenRef.current;
    destProbeInflightRef.current += 1;
    setDestSchemaLoading(true);
    try {
      // Destination-only probe: stub file source so we do not re-sample Mongo/SQL
      // (that was hanging the Destination step for minutes on large collections).
      const { destination } = await introspectTransferEndpoints(
        {
          source: { kind: "file", format: "csv" },
          destination: { ...endpoint },
        },
        // A warehouse can cold-start for minutes; an unreachable OLTP host must not
        // hold "Reading destination…" for three minutes with no way back. Bound the
        // wait so the operator reaches the unknown-destination state and can retry.
        { timeoutMs: DEST_PROBE_TIMEOUT_MS[destProbeSpeedClass(destType)] },
      );
      if (gen !== destSchemaGenRef.current || tableKey !== destSchemaIdentityRef.current) {
        return {
          columns: destColumns,
          schema: destSchemaMap,
          tableExists: destTableExists,
          connected: null,
          message: "",
        };
      }
      const objectNames = (destination.objects ?? [])
        .map((o) => (o.name || "").trim())
        .filter(Boolean);
      setDestObjectNames(objectNames);
      const connected = destination.connected !== false;
      setDestConnected(connected ? true : false);
      setDestConnectionError((destination.message as string) || "");

      // No table typed yet — only refresh the picker list.
      if (!targetCollection.trim()) {
        commitDestSchema([], {});
        destKeyColumnsRef.current = NO_DEST_KEYS;
        proveDestTableExists(null);
        destSchemaTableKeyRef.current = tableKey;
        return { columns: [], schema: {}, tableExists: null, connected, message: (destination.message as string) || "" };
      }

      const columns = destination.columns ?? [];
      const schema = destination.schema ?? {};
      const want = targetCollection.trim();
      const wantL = want.toLowerCase();
      const wantLeaf = wantL.split(".").pop() || wantL;
      const listed = objectNames.some((raw) => {
        const rawL = raw.toLowerCase();
        const rawLeaf = rawL.split(".").pop() || rawL;
        return (
          rawL === wantL
          || rawLeaf === wantL
          || wantLeaf === rawL
          || rawL.endsWith(`.${wantL}`)
          || wantL.endsWith(`.${rawL}`)
          || rawLeaf === wantLeaf
        );
      });
      // Trust the destination probe. Never sticky-promote "exists" across a
      // table rename — that showed "Existing table detected" for missing names.
      let resolvedExists: boolean | null;
      if (destination.connected === false) {
        resolvedExists = null;
      } else if (destination.table_exists === false) {
        resolvedExists = false;
      } else if (listed || destination.table_exists === true || columns.length > 0) {
        resolvedExists = true;
      } else if (objectNames.length > 0 && want) {
        resolvedExists = false;
      } else {
        resolvedExists = null;
      }
      // Same-table flaky re-probe only: keep prior exists when the new result is
      // uncertain (null), never when the API says missing.
      if (
        resolvedExists == null
        && destSchemaTableKeyRef.current === tableKey
        && destTableExists === true
      ) {
        resolvedExists = true;
      }
      // Confirmed missing → wipe prior columns (do not attribute another table's DDL).
      // Empty probe for the *same* existing table → keep prior schema (avoid create-new flicker).
      const sameTable = destSchemaTableKeyRef.current === tableKey;
      const keepPrior =
        resolvedExists !== false
        && columns.length === 0
        && sameTable
        && (resolvedExists === true || destTableExists === true || destColumns.length > 0);
      const nextColumns = resolvedExists === false ? [] : (keepPrior ? destColumns : columns);
      const nextSchema = resolvedExists === false ? {} : (keepPrior ? destSchemaMap : schema);
      // A probe that cannot settle existence is not a reading Studio can act on,
      // and the automatic probe must back off from it exactly as it does from a
      // thrown error — an unreachable host answers "not connected" through the
      // success path, which is how the re-probe loop survived the first fix.
      destProbeFailureRef.current = destProbeSettled(connected, resolvedExists)
        ? null
        : { key: tableKey, at: Date.now() };
      commitDestSchema(nextColumns, nextSchema);
      if (!keepPrior) {
        destKeyColumnsRef.current = destKeyColumnsFromProbe(tableKey, {
          tableExists: resolvedExists,
          primaryKey: destination.primary_key_columns,
          identity: destination.identity_columns,
        });
      }
      proveDestTableExists(resolvedExists);
      destSchemaTableKeyRef.current = tableKey;
      if (keepPrior && resolvedExists === true && destColumns.length === 0) {
        const metaKey = `meta:${tableKey}`;
        if (lastNewTableToastRef.current !== metaKey) {
          lastNewTableToastRef.current = metaKey;
          toast({
            title: "Table exists — columns not loaded",
            message:
              `${targetCollection.trim()} is on the destination, but column metadata failed. Retry Destination/Map; do not treat this as create-new.`,
            tone: "warning",
          });
        }
      }
      if (resolvedExists === false && lastNewTableToastRef.current !== tableKey) {
        lastNewTableToastRef.current = tableKey;
        toast({
          title: "New table will be created",
          message: `${targetCollection.trim()} was not found on the destination — Datawrap will CREATE TABLE on first write.`,
          tone: "info",
        });
      }
      return {
        columns: nextColumns,
        schema: nextSchema,
        tableExists: resolvedExists,
        connected,
        message: (destination.message as string) || "",
      };
    } catch (e) {
      if (gen !== destSchemaGenRef.current || tableKey !== destSchemaIdentityRef.current) {
        return {
          columns: destColumns,
          schema: destSchemaMap,
          tableExists: destTableExists,
          connected: null,
          message: "",
        };
      }
      // A transient error on the *same* table keeps its last-known schema so the
      // panel does not blank out. A different table has no schema of its own —
      // showing the previous table's DDL for it is a false read.
      destProbeFailureRef.current = { key: tableKey, at: Date.now() };
      console.error("Destination schema introspection failed:", e);
      const sameTable = destSchemaTableKeyRef.current === tableKey;
      const keptColumns = sameTable ? destColumns : [];
      const keptSchema = sameTable ? destSchemaMap : {};
      // Re-setting an already-empty schema still hands Map a new object identity,
      // which re-ran Map, which re-probed — the loop that pinned the reload
      // control on "Reading destination…" for as long as the host stayed down.
      if (!sameTable) {
        commitDestSchema([], {});
        destKeyColumnsRef.current = NO_DEST_KEYS;
      }
      // Do not force "table missing" — unknown is safer than a false create promise.
      proveDestTableExists(null);
      const rawMsg = e instanceof Error ? e.message : "";
      const timedOut = /timed out/i.test(rawMsg);
      const errMsg = timedOut
        ? `Destination did not answer within `
          + `${Math.round(DEST_PROBE_TIMEOUT_MS[destProbeSpeedClass(destType)] / 1000)}s — existence unknown. `
          + "Check the destination is reachable, then reload the destination schema."
        : rawMsg || "Retry or continue — existence will be rechecked on Validate.";
      setDestConnected(false);
      setDestConnectionError(errMsg);
      toast({
        title: "Could not read destination schema",
        message: errMsg,
        tone: "warning",
      });
      return { columns: keptColumns, schema: keptSchema, tableExists: null, connected: false, message: errMsg };
    } finally {
      destProbeInflightRef.current = Math.max(0, destProbeInflightRef.current - 1);
      if (destProbeInflightRef.current === 0) setDestSchemaLoading(false);
    }
  };
  loadDestSchemaRef.current = loadDestinationSchema;
  if (!inlineDestinationProbeRef.current) {
    inlineDestinationProbeRef.current = createDestinationSchemaProbe<void>({
      delayMs: INLINE_DESTINATION_PROBE_DEBOUNCE_MS,
      load: async (endpoint) => {
        await loadDestSchemaRef.current?.({ endpoint });
      },
    });
  }

  useEffect(() => {
    if (!analysis?.columns.length || step !== STEP_MAP || analyzing) return;
    // Never invent create-new identity mappings for a database destination unless
    // the object is confirmed missing OR unknown with no columns (operator-typed new table).
    if (
      destKindMode === "database"
      && !destColumns.length
      && destTableExists === true
    ) {
      return;
    }
    // Rematch is identity on CREATE. commitMappings stamps compiled dest names
    // so this effect cannot wipe fname → first_name back to fname → fname.
    void applyPipelineMappings(destColumns.length ? destColumns : undefined, destSchemaMap);
  }, [validationMode, step, destColumns, destSchemaMap, destTableExists, destKindMode, analyzing]);

  useEffect(() => {
    if (
      destKindMode !== "database"
      || (!connectorId && !isInlineDestinationConfigured(currentDestinationEndpoint))
    ) {
      inlineDestinationProbeRef.current?.cancel();
      return;
    }
    // Load object list as soon as a connector is chosen; refine when table is set.
    // Connect stays on Source while the destination panel is on screen, so the
    // flagged studio must probe there too. Otherwise the table list stays empty.
    if (!destinationCatalogLoadsOnStep(step, studioFlags.canvas)) return;
    if (!connectorId) {
      void inlineDestinationProbeRef.current?.schedule(currentDestinationEndpoint);
      return () => inlineDestinationProbeRef.current?.cancel();
    }
    const t = window.setTimeout(() => { void loadDestinationSchema(); }, 350);
    return () => window.clearTimeout(t);
  }, [step, destKindMode, connectorId, currentDestinationProbeKey, studioFlags.canvas]);

  // An unreachable destination is re-checked on a fixed cadence, not as fast as
  // Map can re-render: the operator gets automatic recovery when the host comes
  // back, and a host that stays down costs four probes a minute instead of
  // twenty. Reload and Validate still probe on demand.
  useEffect(() => {
    if (
      destKindMode !== "database"
      || (!connectorId && !isInlineDestinationConfigured(currentDestinationEndpoint))
    ) return;
    if (!destinationCatalogRetriesOnStep(step, studioFlags.canvas)) return;
    if (destConnected !== false || destSchemaLoading) return;
    const t = window.setTimeout(() => {
      void loadDestinationSchema({ force: true }).finally(() => {
        setDestProbeRetryTick((n) => n + 1);
      });
    }, DEST_PROBE_FAILURE_COOLDOWN_MS);
    return () => window.clearTimeout(t);
  }, [step, destKindMode, connectorId, currentDestinationProbeKey, destConnected, destSchemaLoading, destProbeRetryTick, studioFlags.canvas]);

  useEffect(() => {
    const next = keepDeclaredCursorKey({
      cursorField,
      primaryKeyField,
      columns: currentSourceColumns,
      cursorCandidate,
      primaryKeyCandidate,
      declaredCursor: declaredCursorRef.current,
      declaredPrimaryKey: declaredPrimaryKeyRef.current,
      primaryKeyCleared: primaryKeyClearedRef.current,
    });
    if (next.cursorField !== cursorField) setCursorField(next.cursorField);
    if (next.primaryKeyField !== primaryKeyField) setPrimaryKeyField(next.primaryKeyField);
    setStreamFields((prev) =>
      applyDeclaredStreamFields(
        advancedStreamNames,
        prev,
        cursorCandidate,
        primaryKeyCandidate,
        currentSourceColumns,
        declaredCursorRef.current,
        declaredPrimaryKeyRef.current,
        primaryKeyClearedRef.current,
      ),
    );
  }, [
    advancedStreamNames.join("\0"),
    cursorCandidate,
    cursorField,
    currentSourceColumns,
    currentSourceColumnsKey,
    primaryKeyCandidate,
    primaryKeyField,
  ]);

  const resetRouteForDestinationChange = useCallback(() => {
    setTransferPlan(null);
    setPersistedPlanId(null);
    setPreflight(null);
    setPreflightError("");
    setValidatedContractKey(null);
    setCellPreview(null);
    setDestColumns([]);
    setDestSchemaMap({});
    proveDestTableExists(null);
    setDestObjectNames([]);
    destSchemaTableKeyRef.current = "";
    routeAnalyzedKeyRef.current = "";
  }, []);

  const resetSourceContractForUserChange = useCallback(() => {
    declaredCursorRef.current = "";
    declaredPrimaryKeyRef.current = "";
    primaryKeyClearedRef.current = false;
    setCursorField("");
    setPrimaryKeyField("");
    setCursorSemantics("");
    setStreamFields({});
    setStreamMappings({});
    setColumnMappings([]);
    setMapProbeNotes([]); // the note was about the mappings just cleared
    setTransferPlan(null);
    setPersistedPlanId(null);
    setPreflight(null);
    setPreflightError("");
    setValidatedContractKey(null);
    setCellPreview(null);
  }, []);

  const applyConnectorSelection = (id: string) => {
    setConnectorId(id);
    if (!id) return;
    const conn = connectors.find((c) => c.id === id);
    if (!conn) return;
    resetRouteForDestinationChange();
    const matched = liveDestTypes.find((d) => getGenericSqlGroup(d.id) === getGenericSqlGroup(conn.type));
    if (matched) {
      setDestType(matched.id);
    } else {
      setDestType(conn.type);
    }
    if (conn.database) setTargetDb(conn.database);
    if (conn.schema) setDestSchema(conn.schema);
    else if (resolveDriverType(conn.type) === "snowflake") setDestSchema("PUBLIC");
    if (conn.warehouse) setDestWarehouse(conn.warehouse);
    setDestHost(conn.host || getConnectorDefaults(conn.type).host);
    setDestPort(conn.port || defaultPortForType(conn.type));
    if (resolveDriverType(conn.type) === "iceberg") {
      setDestConnectionString(conn.connection_string || "");
      setDestSchema(conn.database || conn.schema || "");
      setTargetDb(conn.database || "");
      setDestWarehouse(conn.warehouse || "");
      setDestIcebergCatalogMode(
        inferIcebergCatalogKind(conn.connection_string || "", conn.auth_mode === "connection_string" ? "rest" : ""),
      );
    } else {
      setDestConnectionString(conn.connection_string || "");
    }
    setTargetCollection("");
  };

  useEffect(() => {
    if (connectorId || !destType) return;
    setDestHost(getConnectorDefaults(destType).host);
    setDestPort(defaultPortForType(destType));
    setDestSchema(defaultSchemaForDriver(destType));
    autoSelectedConnector.current = false;
  }, [connectorId, destType]);

  // Do not auto-pick a saved connector — that forced MongoDB onto the route bar
  // before the operator chose a destination.

  useEffect(() => {
    if (sourceKind !== "database" && sourceKind !== "cloud") return;
    if (autoSelectedSourceConnector.current || sourceConnectorId) return;
    const pool = sourceKind === "cloud" ? cloudSourceConnectors : dbSourceConnectors;
    if (pool.length === 0) return;
    const preferred =
      pool.find((c) => c.last_test_ok !== false && c.name.toLowerCase().includes("local")) ??
      pool.find((c) => c.last_test_ok !== false) ??
      pool[0];
    if (preferred) {
      setSourceConnectorId(preferred.id);
      autoSelectedSourceConnector.current = true;
    }
  }, [sourceKind, sourceConnectorId, dbSourceConnectors, cloudSourceConnectors]);

  useEffect(() => {
    autoSelectedSourceConnector.current = false;
    if (sourceKind !== "file") {
      setFile(null);
      setParsed(null);
    }
  }, [sourceKind]);

  useEffect(() => {
    // No connector yet: keep a recovered query/procedure. Resetting here dropped
    // the schedule's SQL while its connector id was still resolving, and a
    // deleted connector would fall through to the previous route's table mode.
    if (!sourceConnector) {
      if (sourceKind === "file" && sourceReadMode !== "table") setSourceReadMode("table");
      return;
    }
    if (sourceReadMode === "procedure" && !dialectOffersProcedures(sourceConnector.type)) {
      setSourceReadMode(dialectOffersQuery(sourceConnector.type) ? "query" : "table");
    }
    if (sourceReadMode === "query" && !dialectOffersQuery(sourceConnector.type)) {
      setSourceReadMode("table");
    }
  }, [sourceConnector, sourceKind, sourceReadMode]);

  // Carry selected connection from Connectors drawer into Transfer Studio source step.
  // Apply once per seed token — do not re-run on connectors list refresh (that would
  // yank the operator back to Source mid-wizard).
  useEffect(() => {
    if (!seedSourceConnector?.connectorId) {
      appliedSeedTokenRef.current = null;
      return;
    }
    if (appliedSeedTokenRef.current === seedSourceConnector.token) return;
    const seeded = connectors.find((c) => c.id === seedSourceConnector.connectorId);
    if (!seeded) return; // wait until connectors are loaded

    if (CLOUD_SOURCE_TYPES.has(seeded.type)) {
      setSourceKind("cloud");
    } else if (!FILE_FORMAT_SOURCE_TYPES.has(seeded.type)) {
      setSourceKind("database");
    } else {
      // File-format connector profiles are not valid Studio sources.
      appliedSeedTokenRef.current = seedSourceConnector.token;
      return;
    }

    appliedSeedTokenRef.current = seedSourceConnector.token;
    autoSelectedSourceConnector.current = true;
    resetSourceContractForUserChange();
    setSourceConnectorId(seeded.id);
    setFile(null);
    setParsed(null);
    setStep(STEP_SOURCE);
  }, [seedSourceConnector, connectors, resetSourceContractForUserChange]);

  /**
   * Jobs → Studio: rebuild the job's route so Validate re-reads the same source
   * the job read (stored upload, journal or connection) and the same destination.
   */
  const restoreRouteFromJob = async (job: unknown) => {
    const plan = planJobStudioRoute(job, connectors);
    // This job's route replaces whatever Studio held from an earlier job.
    setFile(null);
    setParsed(null);
    setReplayJournal(null);
    setRestoredFileName(null);
    setSourceConnectorId("");
    setSourceTable("");
    setSourceCollection("");
    setDestOutputPath("");
    // The destination too: a job whose record names no saved destination left
    // the previous route's connector and table in place (QA 2026-11-06).
    setConnectorId("");
    setTargetCollection("");
    setTargetDb("");
    if (plan.syncMode) setSyncMode(plan.syncMode as SyncMode);

    const dst = plan.destination;
    if (dst.kind === "file_export") {
      setDestKindMode("file_export");
      setExportFormat(dst.format);
      fileExportOptions.restore(dst);
      if (dst.outputPath) setDestOutputPath(dst.outputPath);
    } else {
      setDestKindMode("database");
      setTsvNullMarker(dst.tsvNull);
      if (dst.connectorId) applyConnectorSelection(dst.connectorId);
      else {
        if (dst.type) setDestType(dst.type);
        if (dst.connectionString) setDestConnectionString(dst.connectionString);
      }
      if (dst.database) setTargetDb(dst.database);
      if (dst.table) setTargetCollection(dst.table);
      if (dst.missingLabel) {
        toast({
          title: "Pick the destination again",
          message: `This job wrote to ${dst.missingLabel}, which is not a saved connector here, and job records never keep passwords. Save it under Connectors or pick another destination — mappings and settings are kept.`,
          tone: "warning",
        });
      }
    }

    const src = plan.source;
    if (src.kind === "connector") {
      if (CLOUD_SOURCE_TYPES.has(src.connectorType)) setSourceKind("cloud");
      else if (!FILE_FORMAT_SOURCE_TYPES.has(src.connectorType)) setSourceKind("database");
      autoSelectedSourceConnector.current = true;
      sourceIntrospectGateRef.current = { key: "", status: "idle" };
      setSourceConnectorId(src.connectorId);
      if (src.table) setSourceTable(src.table);
      if (src.collection) setSourceCollection(src.collection);
      setSourceRestoreNonce((n) => n + 1);
      return;
    }
    if (src.kind === "journal") {
      await openJournalAsSource(src.journalId, src.stream);
      return;
    }
    if (src.kind === "missing") {
      // The operator must pick the job's source; never auto-pick an unrelated one.
      autoSelectedSourceConnector.current = true;
      toast(src.reason === "inline_file"
        ? {
          title: "Source file not stored",
          message: `${src.label} was sent inline, so it cannot be reopened. Upload it again — mappings and settings are kept.`,
          tone: "warning",
        }
        : {
          title: "Pick the source again",
          message: src.reason === "ambiguous_connection"
            ? `Several saved connectors match ${src.label}. Pick the one this job read — mappings and settings are kept.`
            : `This job read ${src.label}, which is not a saved connector here, and job records never keep passwords. Save it under Connectors, then pick it — mappings and settings are kept.`,
          tone: "warning",
        });
      setStep(STEP_SOURCE);
      return;
    }
    const fileId = src.fileId;
    setSourceKind("file");
    setFile(null);
    setUploading(true);
    try {
      const data = await profileStoredUpload(fileId);
      const filename = data.filename || src.filename || "source";
      setParsed(data);
      setRestoredFileName(filename);
      setActiveData({
        name: filename.replace(/\.[^/.]+$/, ""),
        filename,
        columns: data.columns,
        row_count: data.row_count,
        samples: buildColumnSamples(data.columns, data.data ?? data.sample_data),
        schema: data.schema,
      });
    } catch (e) {
      toast({ title: "Source file not reopened", message: e instanceof Error ? e.message : String(e), tone: "warning" });
      setStep(STEP_SOURCE);
    } finally {
      setUploading(false);
    }
  };

  /** Replay: profile a verified journal stream server-side and make it the Source. */
  const openJournalAsSource = async (journalId: string, stream: string) => {
    setSourceKind("file");
    setFile(null);
    setParsed(null);
    setAnalysis(null);
    setPreflight(null);
    setUploadError(null);
    setUploading(true);
    try {
      const data = await openJournal(journalId, stream);
      const filename = data.filename || `${data.journal.stream}.jsonl`;
      const baseName = filename.replace(/\.[^/.]+$/, "");
      setParsed(data);
      setReplayJournal({ ...data.journal, filename });
      setActiveData({
        name: baseName,
        filename,
        columns: data.columns,
        row_count: data.row_count,
        samples: buildColumnSamples(data.columns, data.data ?? data.sample_data),
        schema: data.schema,
      });
      if (!targetCollection) setTargetCollection(data.journal.source?.object || baseName);
      toast({
        title: "Journal opened as the source",
        message: `${data.row_count.toLocaleString()} rows passed the SHA-256 check. Choose a destination — the live source is not read.`,
        tone: "success",
      });
    } catch (e) {
      const message = e instanceof Error ? e.message : String(e);
      setUploadError(message);
      toast({ title: "Journal could not be opened", message, tone: "error" });
    } finally {
      setUploading(false);
    }
  };

  // Writes recovered binds. It is not a hook that reads the bound-value state.
  const applyRecoveredBinds = (snap: { procedureParams?: Record<string, string> }) => {
    setProcedureParams({ ...(snap.procedureParams || {}) });
  };

  // Jobs → Studio: land on Validate/Map, seed mappings, open repair proposal.
  useEffect(() => {
    if (!seedStudioIntent?.token) return;
    if (appliedStudioIntentTokenRef.current === seedStudioIntent.token) return;
    // A job's route is matched against the saved connectors: applying it before
    // they load matched nothing and left the previous route in place.
    if (connectorsLoading) return;
    if (connectorsError) return;
    const replacing = Boolean(seedStudioIntent.replaceRoute);
    // A recovery replaces the mounted route even when the named connector was
    // deleted. Waiting for a non-empty list left the previous route on screen.
    if (!replacing && !studioIntentConnectorsReady(seedStudioIntent, connectors.map((c) => c.id))) return;
    appliedStudioIntentTokenRef.current = seedStudioIntent.token;
    const intentToken = seedStudioIntent.token;

    setCellPreview(null);
    setMappingProof(null);
    setResult(null);
    setActiveJobId(seedStudioIntent.jobId || null);

    // Hydrate Validate from the job's captured gates — never leave all rules Pending
    // when opening from Jobs. Clear only when no job preflight is available.
    if (seedStudioIntent.preflight) {
      setPreflight(seedStudioIntent.preflight);
    } else if (seedStudioIntent.jobId) {
      setPreflight(null);
      void fetchJob(seedStudioIntent.jobId)
        .then((job) => {
          if (job?.preflight) setPreflight(job.preflight as typeof preflight);
          const rules = jobStudioDataRules(job as {
            validation_mode?: string;
            schema_policy?: string;
            transfer_request?: { validation_mode?: string; schema_policy?: string };
          });
          if (rules.validationMode) setValidationMode(rules.validationMode);
          if (rules.schemaPolicy) {
            setSchemaPolicy(rules.schemaPolicy);
            setBackfillNewFields(schemaPolicyBackfills(rules.schemaPolicy));
          }
          const delivery = jobStudioDeliveryGuarantee(job as {
            delivery_guarantee?: string;
            transfer_request?: { delivery_guarantee?: string };
          });
          setDeliveryGuarantee(delivery);
        })
        .catch(() => {
          /* keep null — operator can Re-run */
        });
    } else {
      setPreflight(null);
    }

    const seededMode = namedStudioValidationMode(seedStudioIntent.validationMode);
    if (seededMode) setValidationMode(seededMode);
    const seededPolicy = namedStudioSchemaPolicy(seedStudioIntent.schemaPolicy);
    if (seededPolicy) {
      setSchemaPolicy(seededPolicy);
      setBackfillNewFields(schemaPolicyBackfills(seededPolicy));
    }
    if (seedStudioIntent.deliveryGuarantee) {
      setDeliveryGuarantee(namedCdcDeliveryGuarantee(seedStudioIntent.deliveryGuarantee));
    }

    const maps = seedStudioIntent.mappings;
    jobSeedMappingsRef.current = null;
    if (Array.isArray(maps) && maps.length > 0) {
      const seededMaps: EditableMapping[] = maps.map((m) => {
        const xfRaw = m.transform
          || (Array.isArray(m.transforms) && m.transforms[0]?.type)
          || "none";
        const xf = String(xfRaw) as EditableMapping["transform"];
        return {
          source: String(m.source || ""),
          target: String(m.destination || m.source || ""),
          confidence: 1,
          destType: String(m.destination_type || m.target_type || ""),
          approved: false,
          requiresReview: true,
          transform: xf && xf !== "none" ? xf : undefined,
          reason: seedStudioIntent.jobId
            ? `Seeded from job ${seedStudioIntent.jobId.slice(0, 8)}…`
            : "Seeded from Jobs quarantine repair",
        };
      }).filter((m) => m.source);
      jobSeedMappingsRef.current = seededMaps;
      setColumnMappings(seededMaps);
    }

    if (seedStudioIntent.repairProposalId) {
      setSeedRepairProposalId(seedStudioIntent.repairProposalId);
    } else {
      setSeedRepairProposalId(null);
    }

    const seededSource = seedStudioIntent.sourceConnectorId
      ? connectors.find((c) => c.id === seedStudioIntent.sourceConnectorId)
      : undefined;
    if (replacing) {
      const blank = emptyStudioRoute();
      const recoveryOpts = {
        activeWorkspaceId: getActiveWorkspaceId(),
        knownConnectorIds: connectors.map((c) => c.id),
        connectorsLoaded: true,
        authenticated: Boolean(readSession()),
      };
      const paintRecovery = (state: StudioRouteSnapshot) => {
        // Block the auto-pick effect from putting the previous source back.
        autoSelectedSourceConnector.current = true;
        // The studio stays mounted. Drop the previous route's population,
        // columns, and green Validate before painting this one. A shared
        // source connector does not reset those on its own, so Open Validate
        // on a small schedule kept a 1,000,000-row transfer on screen.
        setAnalysis(null);
        setParsed(null);
        setPreflight(null);
        setPreflightError("");
        setValidatedContractKey(null);
        setTransferPlan(null);
        setConnectorSampleRows([]);
        setSourceRowEstimate(null);
        setDestColumns([]);
        setDestSchemaMap({});
        proveDestTableExists(null);
        setStreamPreviews([]);
        setActiveStreamTab("");
        setSourceIntrospectError(null);
        sourceIntrospectGateRef.current = { key: "", status: "idle" };
        setActiveData(null);
        setFile(null);
        setParsed(null);
        setReplayJournal(null);
        setRestoredFileName(null);
        setSourceTable(state.sourceTable);
        setSourceCollection("");
        setProcedureCall(state.sourceSql);
        setSourceReadMode(state.sourceReadMode);
        setPrimaryKeyField(state.primaryKey);
        setCursorField(state.cursorColumn);
        declaredCursorRef.current = state.cursorColumn;
        declaredPrimaryKeyRef.current = state.primaryKey;
        primaryKeyClearedRef.current = false;
        setShapeSteps(Array.isArray(state.shapeSteps) ? state.shapeSteps as ShapeStepWire[] : []);
        applyRecoveredBinds(state);
        shapeOwnedByRecovery.current = true;
        setStreamFields(state.sourceTable
          ? {
              [state.sourceTable]: {
                cursorField: state.cursorColumn,
                primaryKeyField: state.primaryKey,
              },
            }
          : {});
        persistStudioRecovery({
          activeWorkspaceId: getActiveWorkspaceId(),
          routeWorkspaceId: seedStudioIntent.workspaceId || getActiveWorkspaceId(),
          jobId: seedStudioIntent.jobId,
          scheduleId: state.scheduleId,
        });
        setRowLimit(state.rowLimit);
        const syncModes = new Set([
          "full_refresh_overwrite",
          "full_refresh_append",
          "incremental_append",
          "incremental_deduped",
          "cdc",
          "scd2",
          "mirror",
        ]);
        if (syncModes.has(state.syncMode)) setSyncMode(state.syncMode as SyncMode);
        const seededMaps: EditableMapping[] = state.mappings.map((m) => ({
          source: m.source,
          target: m.destination || m.source,
          confidence: 1,
          destType: m.destination_type || m.target_type || "",
          approved: false,
          requiresReview: true,
          transform: m.transform && m.transform !== "none" ? m.transform as EditableMapping["transform"] : undefined,
          reason: seedStudioIntent.jobId
            ? `Seeded from job ${seedStudioIntent.jobId.slice(0, 8)}…`
            : "Seeded from the schedule route",
        })).filter((m) => m.source);
        jobSeedMappingsRef.current = seededMaps.length ? seededMaps : null;
        setColumnMappings(seededMaps);
        if (state.sourceConnectorId) {
          const seeded = connectors.find((c) => c.id === state.sourceConnectorId);
          if (seeded) {
            if (CLOUD_SOURCE_TYPES.has(seeded.type)) setSourceKind("cloud");
            else if (!FILE_FORMAT_SOURCE_TYPES.has(seeded.type)) setSourceKind("database");
            setSourceConnectorId(seeded.id);
          } else {
            setSourceConnectorId("");
            setSourceKind("database");
          }
        } else {
          setSourceConnectorId("");
          if (state.sourceTable || state.sourceSql) setSourceKind("database");
        }
        const destPaint = destinationEnginePaint({
          destConnectorId: state.destConnectorId,
          destTable: state.destTable,
          destDatabase: state.destDatabase,
          connectorFound: connectors.some((c) => c.id === state.destConnectorId),
        });
        setDestKindMode(destPaint.mode);
        if (destPaint.clearEngine) {
          setConnectorId("");
          setDestType("");
          setDestSchema("");
          setDestConnectionString("");
          setDestPassword("");
          setDestUsername("");
          setDestHost("");
          setDestPort(0);
          setDestWarehouse("");
          setTargetDb(destPaint.database);
          setTargetCollection(destPaint.table);
        } else {
          applyConnectorSelection(destPaint.connectorId);
          setTargetCollection(destPaint.table);
          if (destPaint.database) setTargetDb(destPaint.database);
        }
      };
      const applied = applyRecoveryIntent(blank, seedStudioIntent, recoveryOpts);
      paintRecovery(applied.state);
      if (applied.refused) {
        toast({
          title: applied.refused === "unauthenticated" ? "Sign in required" : "Route is in another workspace",
          message: applied.refused === "wrong_workspace"
            ? "The previous route was cleared. This job or schedule belongs to a different workspace."
            : "Sign in before opening this route in Transfer Studio.",
          tone: "warning",
        });
        return;
      }
      if (seedStudioIntent.jobId && !seedStudioIntent.journalId) {
        void fetchJob(seedStudioIntent.jobId).then((job) => {
          if (appliedStudioIntentTokenRef.current !== intentToken) return;
          const decision = decideStudioRecovery({
            job,
            activeWorkspaceId: getActiveWorkspaceId(),
            knownConnectorIds: connectors.map((c) => c.id),
            connectorsLoaded: true,
            authenticated: Boolean(readSession()),
          });
          paintRecovery(applyStudioRecovery(blank, decision));
          if (decision.action === "refuse") {
            toast({
              title: "Job is in another workspace",
              message: "The route was cleared. Switch workspace to open that job.",
              tone: "warning",
            });
            return;
          }
          const plan = planJobStudioRoute(job, connectors);
          if (plan.source.kind !== "connector") {
            void restoreRouteFromJob(job);
          }
        }).catch(() => {
          if (appliedStudioIntentTokenRef.current !== intentToken) return;
          paintRecovery(applyStudioRecovery(blank, { action: "refuse", reason: "unauthenticated" }));
          clearStudioRecovery();
          toast({
            title: "Job route not loaded",
            message: "The saved identity could not be refetched. Open the job again. Run stays locked until Validate.",
            tone: "warning",
          });
        });
      }
      if (
        replacing
        && seedStudioIntent.scheduleId
        && !seedStudioIntent.jobId
        && !seedStudioIntent.sourceSql
      ) {
        void fetchSchedule(seedStudioIntent.scheduleId).then((schedule) => {
          if (appliedStudioIntentTokenRef.current !== intentToken) return;
          const decision = decideStudioRecovery({
            schedule,
            activeWorkspaceId: getActiveWorkspaceId(),
            knownConnectorIds: connectors.map((c) => c.id),
            connectorsLoaded: true,
            authenticated: Boolean(readSession()),
          });
          paintRecovery(applyStudioRecovery(blank, decision));
          if (decision.action === "refuse") {
            toast({
              title: "Schedule is in another workspace",
              message: "The route was cleared. Switch workspace to open that schedule.",
              tone: "warning",
            });
          }
        }).catch(() => {
          if (appliedStudioIntentTokenRef.current !== intentToken) return;
          paintRecovery(applyStudioRecovery(blank, { action: "refuse", reason: "unauthenticated" }));
          clearStudioRecovery();
          toast({
            title: "Schedule route not loaded",
            message: "The saved identity could not be refetched. Open the schedule again. Run stays locked until Validate.",
            tone: "warning",
          });
        });
      }
    } else {
      if (seededSource) {
        if (CLOUD_SOURCE_TYPES.has(seededSource.type)) setSourceKind("cloud");
        else if (!FILE_FORMAT_SOURCE_TYPES.has(seededSource.type)) setSourceKind("database");
        setSourceConnectorId(seededSource.id);
        setFile(null);
        setParsed(null);
      }
      if (seedStudioIntent.sourceTable) setSourceTable(seedStudioIntent.sourceTable);
      if (seedStudioIntent.destConnectorId) {
        applyConnectorSelection(seedStudioIntent.destConnectorId);
      }
      if (seedStudioIntent.destTable) setTargetCollection(seedStudioIntent.destTable);
    }

    if (seedStudioIntent.journalId) {
      void openJournalAsSource(seedStudioIntent.journalId, seedStudioIntent.journalStream || "");
    }
    if (
      !replacing
      && seedStudioIntent.jobId
      && !seedStudioIntent.journalId
      && !seedStudioIntent.sourceConnectorId
    ) {
      void fetchJob(seedStudioIntent.jobId).then(restoreRouteFromJob).catch(() => {
        toast({ title: "Job route not loaded", message: "Pick the source and destination again.", tone: "warning" });
      });
    }
    const scheduleRoute = Boolean(seedStudioIntent.sourceConnectorId && seedStudioIntent.destConnectorId);
    const askedValidate = seedStudioIntent.step === "validate";

    if (seedStudioIntent.step === "map") {
      setStep(STEP_MAP);
    } else if (askedValidate) {
      // Open Validate names this job's route. Connector ids must not send
      // the operator to Source, where the previous transfer was still painted.
      setStep(STEP_VALIDATE);
    } else if (seedStudioIntent.step === "source" || scheduleRoute) {
      setStep(STEP_SOURCE);
    } else {
      setStep(STEP_VALIDATE);
    }

    if (seedStudioIntent.journalId) return;
    const jobHint = seedStudioIntent.jobId
      ? ` from job ${seedStudioIntent.jobId.slice(0, 8)}…`
      : "";
    toast({
      title: askedValidate
        ? "Opened Validate for this route"
        : scheduleRoute
          ? "Opened Transfer Studio from the schedule"
          : "Opened Validate in Studio",
      message: askedValidate
        ? `Validate is this job's route${jobHint}. The previous transfer was cleared.`
        : scheduleRoute
        ? "Source and destination are prefilled. Continue through Map and Validate, then Schedule from the footer so the beat has a mapping contract."
        : seedStudioIntent.repairProposalId
          ? `Repair proposal ready${jobHint}. Review actions, then re-run Validate.`
          : seedStudioIntent.preflight
            ? `Job gates loaded${jobHint}. Review results — Re-run only if you changed mappings.`
            : `Continue remediation${jobHint}. Job gates load when available; otherwise Re-run Validate.`,
      tone: "info",
    });
  }, [seedStudioIntent, toast, connectors, connectorsLoading, connectorsError]);

  // Only while Transfer is the visible screen: it stays mounted behind others.
  useShellLayoutClass("is-transfer-studio-view", ".df2-page-transfer-studio");
  // Notifications sit above the step footer, whatever its height at this width.
  useStepFooterToastClearance();

  const loadTransferPlan = async () => {
    if (!currentSourceColumns.length && !(sourceKind === "file" && file)) {
      toast({
        title: "No source schema",
        message: "Complete the source step and map columns before analyzing the route.",
        tone: "warning",
      });
      return;
    }
    if (destKindMode === "database" && !destType) {
      toast({
        title: "Choose a destination",
        message: "Select a saved connector or engine before analyzing the route.",
        tone: "warning",
      });
      return;
    }
    setPlanLoading(true);
    const startedOnStep = stepRef.current;
    try {
      const destination = destKindMode === "file_export"
        ? fileExportOptions.endpoint({ format: exportFormat, database: targetDb, outputPath: destOutputPath })
        : buildDestinationEndpoint();
      const source = buildSourceEndpoint();

      let plan: TransferPlan;
      if (currentSourceColumns.length) {
        plan = await analyzeTransferRoute({
          source,
          destination,
          source_columns: currentSourceColumns,
          source_schema: currentSourceSchema,
        });
      } else if (sourceKind === "file" && file) {
        plan = await analyzeFileTransfer(file, {
          destKind: destKindMode,
          destFormat: destKindMode === "file_export" ? exportFormat : destType,
          destDatabase: targetDb,
          destTable: destType !== "mongodb" && destType !== "dynamodb" ? targetCollection : undefined,
          destCollection: destDriverType === "mongodb" || destDriverType === "dynamodb" ? targetCollection : undefined,
        });
      } else {
        return;
      }
      setTransferPlan((prev) => ({
        ...plan,
        // Route analyze sometimes omits columns — keep introspected schema.
        source_columns: plan.source_columns?.length
          ? plan.source_columns
          : (prev?.source_columns?.length ? prev.source_columns : parsed?.columns ?? []),
        source_schema: plan.source_schema && Object.keys(plan.source_schema).length
          ? plan.source_schema
          : (prev?.source_schema && Object.keys(prev.source_schema).length
            ? prev.source_schema
            : parsed?.schema ?? {}),
      }));
      // "Route ready" confirms the step the analysis started on. The Destination
      // auto-analysis can answer after the user has moved on (Continue does not
      // wait for it); a confirmation for a step they left is noise, and at
      // <=480px it lands in the in-flow toast lane above the stepper and moves
      // the whole page down. The Transform step cleared it on mount and again
      // after 700 ms, so a slower answer stayed for its 4.5 s hold. A route that
      // needs attention still warns wherever the user is.
      if (plan.supported && stepRef.current !== startedOnStep) return;
      toast({
        title: plan.supported ? "Route ready" : "Route needs attention",
        message: routeMessageText(plan.message) || `${plan.auto_create?.length ?? 0} auto-create steps planned`,
        tone: plan.supported ? "success" : "warning",
      });
    } catch (e) {
      const msg = e instanceof Error ? e.message : "Could not build transfer plan.";
      toast({ title: "Route analysis failed", message: msg, tone: "error" });
      console.error(e);
    } finally {
      setPlanLoading(false);
    }
  };

  // Auto-analyze only after a real destination is chosen (never on bare step entry
  // with a default MongoDB type). Re-run when the destination identity changes.
  useEffect(() => {
    if (step !== STEP_DESTINATION) return;
    if (!currentSourceColumns.length || planLoading) return;
    if (destKindMode === "database" && !destType) return;
    // Wait for table/collection so we don't analyze a half-filled Mongo default.
    if (destKindMode === "database" && !targetCollection.trim()) return;
    const routeKey = [
      destKindMode,
      destType,
      connectorId,
      targetDb,
      targetCollection,
      exportFormat,
    ].join("|");
    if (routeAnalyzedKeyRef.current === routeKey) return;
    routeAnalyzedKeyRef.current = routeKey;
    void loadTransferPlan();
  }, [
    step,
    currentSourceColumnsKey,
    planLoading,
    destKindMode,
    destType,
    connectorId,
    targetDb,
    targetCollection,
    exportFormat,
  ]);

  const runSourceColumnAnalysis = async (data: ParsedUpload, opts?: { manageAnalyzing?: boolean }) => {
    const manageAnalyzing = opts?.manageAnalyzing !== false;
    if (manageAnalyzing) setAnalyzing(true);
    try {
      const rows = data.data ?? data.sample_data;
      const columnSamples = buildColumnSamples(data.columns, rows);
      const result = await analyzeSchemaEnhanced(columnSamples);
      setAnalysis(result);
      await applyPipelineMappings(
        destColumns.length ? destColumns : undefined,
        destSchemaMap,
        result,
      );
      const destLabel = destKindMode === "file_export"
        ? `${exportFormat.toUpperCase()} export`
        : targetCollection
          ? jobDestinationPath({ destination_database: targetDb, destination_collection: targetCollection })
          : destType;
      toast({
        title: "Column analysis complete",
        message: `${result.columns.length} source columns ready to map against ${destLabel}.`,
        tone: result.quality_score >= 85 ? "success" : "warning",
      });
    } catch (e) {
      toast({ title: "AI analysis unavailable", message: "Running semantic mapping pipeline instead.", tone: "warning" });
      console.error("AI analysis failed:", e);
      try {
        const rows = data.data ?? data.sample_data;
        const pipeline = await mapTransferColumns({
          source_columns: data.columns,
          source_schema: data.schema ?? {},
          target_columns: destColumns.length ? destColumns : undefined,
          target_schema: destSchemaMap,
          target_key_columns: currentDestKeyColumns(),
          destination: mapKeyDestination(),
          validation_mode: validationMode,
          file_format: data.file_type ?? sourceFileName?.split(".").pop(),
          use_llm: true,
          source_samples: buildColumnSamples(data.columns, rows),
          destination_db_type: destKindMode === "file_export" ? exportFormat : destType,
          sync_mode: syncMode,
          source_kind: mapSourceKind,
        });
        const pipelineAnalysis = analysisFromPipeline(data.columns, data.schema ?? {}, pipeline.mappings);
        setAnalysis(pipelineAnalysis);
        setColumnMappings(editableFromPipelineMappings(
          pipeline.mappings,
          rows,
          destColumns.length ? destColumns : undefined,
          confidenceThresholdForMode(validationMode),
          destSchemaMap,
        ));
        setLlmMappingUsed(Boolean(pipeline.llm?.llm_used));
        setMappingProof((pipeline as { mapping_proof?: import("../components/MappingProofDrawer").MappingProof }).mapping_proof ?? null);
      } catch (pipeErr) {
        console.error("Mapping pipeline failed:", pipeErr);
        const fallback = buildMappingsFromSource(
          analysisFromPipeline(
            data.columns,
            data.schema ?? {},
            data.columns.map((col) => ({ source: col, target: col, confidence: 0.7 })),
          ).columns,
          destColumns,
        );
        if (fallback.length) {
          setColumnMappings(fallback);
          toast({
            title: "Basic mappings created",
            message: "Could not reach mapping API — identity column pairs generated. Review each mapping.",
            tone: "warning",
          });
        } else {
          toast({ title: "Mapping failed", message: "Could not map columns — check API connectivity.", tone: "error" });
          throw pipeErr;
        }
      }
    } finally {
      if (manageAnalyzing) setAnalyzing(false);
    }
  };

  const processFile = async (
    selected: File,
    opts: { readOptions?: SourceReadOptions } = {},
  ) => {
    // A window belongs to the file it was declared on, so a newly chosen file
    // starts from the default (active sheet, header on row 1).
    const window = opts.readOptions ?? {};
    const windowDeclared = Object.keys(window).length > 0;
    const ext = fileExtension(selected.name);
    if (!ACCEPTED_UPLOAD_EXTENSIONS.has(ext)) {
      toast({
        title: "Unsupported file type",
        message: "Use CSV, TSV, JSON, JSONL, Excel (.xlsx), Parquet, or a SQLite database (.db, .sqlite) for this transfer flow.",
        tone: "warning",
      });
      return;
    }
    if (selected.size > MAX_UPLOAD_BYTES) {
      toast({
        title: "File is too large",
        message: "Use a file under 250 MB or connect the source as a database stream.",
        tone: "error",
      });
      return;
    }
    // Re-profiling the same file through a new window keeps the panel mounted so
    // the operator can see which declaration is being applied; unmounting it mid
    // request left the controls to disappear under the cursor. Everything derived
    // from the old profile is still dropped, and Source cannot be left while the
    // re-read is in flight.
    const reprofiling = opts.readOptions !== undefined && selected === file;
    setUploadError(null);
    setReadWindowRefused(false);
    setFile(selected);
    if (!reprofiling) setParsed(null);
    setAnalysis(null);
    setPreflight(null);
    setPreflightError("");
    setPersistedPlanId(null);
    setLlmMappingUsed(false);
    setMappingProof(null);
    setUploading(true);
    try {
      let data: ParsedUpload;
      try {
        data = await uploadFile(selected, { enableOcr, readOptions: window });
      } catch (uploadErr) {
        const ext = fileExtension(selected.name);
        // Browser parsing cannot honour a declared window — never profile a
        // different population than the one that was asked for. And a server
        // answer (422: no delimiter…) is the profile's verdict: show it, never
        // paper over it with a browser parse that types every column as text.
        const uploadMessage = uploadErr instanceof Error ? uploadErr.message : String(uploadErr ?? "");
        if ((ext === "csv" || ext === "tsv") && !windowDeclared && isTransportFailure(uploadMessage)) {
          const text = await selected.text();
          data = parseCsvTextForPreview(text);
          toast({
            title: "Profiled locally",
            message: "Upload API timed out — preview uses browser parsing. Re-try upload for full server preflight and write. Data rules still apply on Validate.",
            tone: "warning",
          });
        } else {
          throw uploadErr;
        }
      }
      if (!data.columns?.length) {
        throw new Error(
          "No columns detected — JSON needs object rows: [{...}], a wrapper like {\"data\":[{...}]} / {\"countries\":[{...}]}, or a single object.",
        );
      }
      setParsed(data);
      setReadOptions(data.read_options ?? window);
      if (data.ocr_status) {
        setOcrStatus(data.ocr_status);
      }
      const rows = data.data ?? data.sample_data;
      const samples = buildColumnSamples(data.columns, rows);
      setActiveData({
        name: selected.name.replace(/\.[^/.]+$/, ""),
        filename: selected.name,
        columns: data.columns,
        row_count: data.row_count,
        samples,
        schema: data.schema,
      });
      if (!targetCollection) {
        setTargetCollection(selected.name.replace(/\.[^/.]+$/, ""));
      }
      toast({
        title: "Source profiled",
        message: `${data.row_count.toLocaleString()} rows and ${data.columns.length} columns detected.${
          data.ocr_used
            ? ` OCR extracted text from ${data.ocr_page_count ?? 0} page(s).`
            : ""
        }${
          data.validation && !data.validation.ok
            ? ` ${data.validation.issue_count} type issue(s) found — review before transfer.`
            : ""
        }`,
        tone: data.validation && !data.validation.ok ? "warning" : "success",
      });
      setStep(STEP_SOURCE);
    } catch (e) {
      const message = e instanceof Error ? e.message : "Check file format and try again.";
      setUploadError(message);
      setReadWindowRefused(reprofiling);
      // A refused *window* keeps the file and its last good profile: the
      // declaration is wrong, not the upload, and forcing a re-upload to correct
      // a sheet name discards work the operator already did.
      if (!reprofiling) {
        setFile(null);
        setParsed(null);
        setReadOptions({});
      }
      // The failure is stated in place (the Callout above the dropzone); a
      // toast saying the same sentence again is repetition, not information.
      console.error(e);
    }
    setUploading(false);
  };

  /** Re-profile the current file through a newly declared window. */
  const applyReadWindow = (next: SourceReadOptions) => {
    if (!file || uploading) return;
    void processFile(file, { readOptions: next });
  };

  const handleFileSelect = (e: React.ChangeEvent<HTMLInputElement>) => {
    const selected = e.target.files?.[0];
    if (selected) {
      resetSourceContractForUserChange();
      processFile(selected);
    }
  };

  const handleDrop = (e: React.DragEvent) => {
    e.preventDefault();
    setDragOver(false);
    const selected = e.dataTransfer.files?.[0];
    if (selected) {
      resetSourceContractForUserChange();
      processFile(selected);
    }
  };

  const loadSampleDataset = async () => {
    if (uploading) return;
    try {
      const res = await fetch("/fixtures/sample-orders.csv");
      if (!res.ok) throw new Error("Sample file not found");
      const blob = await res.blob();
      const sample = new File([blob], "sample-orders.csv", { type: "text/csv" });
      resetSourceContractForUserChange();
      await processFile(sample);
    } catch (e) {
      toast({
        title: "Could not load sample",
        message: e instanceof Error ? e.message : "Try uploading your own CSV instead.",
        tone: "error",
      });
    }
  };

  const explainSourceGap = () => {
    if (sourceKind === "file" && uploading) {
      toast({
        title: "Source still being read",
        message: "The declared read window is being applied — the columns and row count on screen are the previous read.",
        tone: "warning",
      });
      setStep(STEP_SOURCE);
      return true;
    }
    if (sourceKind === "file" && !parsed) {
      toast({ title: "Source file required", message: "Upload a CSV, TSV, JSON, JSONL, Excel (.xlsx), or Parquet file to continue.", tone: "warning" });
      setStep(STEP_SOURCE);
      return true;
    }
    if (isConnectorSource && !sourceConnectorId) {
      toast({
        title: "Source connector required",
        message: sourceKind === "cloud"
          ? "Select a saved S3, GCS, or Azure Blob connector."
          : "Select a saved database or warehouse connector.",
        tone: "warning",
      });
      setStep(STEP_SOURCE);
      return true;
    }
    if (sourceKind === "database" && isCallableSourceMode(sourceReadMode) && !procedureCall.trim()) {
      toast({
        title: sourceReadMode === "query" ? "SQL query required" : "Stored procedure required",
        message: sourceReadMode === "query"
          ? "Paste one read-only SELECT/WITH to inspect the result set."
          : "Paste a single CALL / EXEC (or a PostgreSQL SELECT * FROM func()) to inspect the result set.",
        tone: "warning",
      });
      setStep(STEP_SOURCE);
      return true;
    }
    if (sourceKind === "database" && !isCallableSourceMode(sourceReadMode) && !(sourceTable || sourceCollection)) {
      toast({ title: "Source stream required", message: "Enter the table or collection name to inspect.", tone: "warning" });
      setStep(STEP_SOURCE);
      return true;
    }
    if (sourceKind === "cloud" && !cloudPath.trim()) {
      toast({ title: "Object path required", message: "Enter a bucket/prefix or object key to read.", tone: "warning" });
      setStep(STEP_SOURCE);
      return true;
    }
    if (
      sourceKind === "database"
      && isMultiStreamSource
      && streamPreviews.length > 0
      && !streamPreviews.some((s) => s.status === "ok" && (s.columns?.length ?? 0) > 0)
    ) {
      toast({
        title: "No stream schema was read",
        message: sourceIntrospectError
          || "Fix the connector or the table names, then retry. Destination stays closed until one stream reads.",
        tone: "warning",
      });
      setStep(STEP_SOURCE);
      return true;
    }
    return false;
  };

  const explainDestinationGap = () => {
    if (explainSourceGap()) return true;
    if (destKindMode === "database" && isCallableDestMode(destWriteMode)) {
      const sql = destWriteMode === "query" ? destQuerySql : destProcedureCall;
      if (!sql.trim()) {
        toast({
          title: destWriteMode === "query" ? "Destination query required" : "Destination procedure required",
          message: destWriteMode === "query"
            ? "Paste one INSERT / MERGE / UPDATE with :binds."
            : "Paste one CALL / EXEC. Each row is one statement; failed rows quarantine.",
          tone: "warning",
        });
        setStep(STEP_DESTINATION);
        return true;
      }
      const boundForDiag = {
        ...destProcedureParams,
        ...Object.fromEntries(
          Object.entries(destProcedureParamMap)
            .filter(([, col]) => Boolean(col))
            .map(([name]) => [name, "mapped"]),
        ),
      };
      const diagnosis = diagnoseSql(sql, {
        mode: destWriteMode === "query" ? "dest_dml" : "procedure",
        dialect: destDriverType || destType,
        bound: boundForDiag,
      });
      if (!diagnosis.ok) {
        toast({
          title: "Destination SQL needs a fix",
          message: diagnosis.error,
          tone: "warning",
        });
        setStep(STEP_DESTINATION);
        return true;
      }
      if (!targetCollection.trim()) {
        setTargetCollection(procedureStreamName(sql));
      }
    }
    if (destKindMode === "database" && !isCallableDestMode(destWriteMode) && !targetDb.trim()) {
      toast({ title: "Destination database required", message: "Enter the target database or project.", tone: "warning" });
      setStep(STEP_DESTINATION);
      return true;
    }
    if (destKindMode === "database" && !isCallableDestMode(destWriteMode) && !targetCollection.trim()) {
      toast({ title: "Destination table required", message: "Enter the target table or collection.", tone: "warning" });
      setStep(STEP_DESTINATION);
      return true;
    }
    if (streamContractIssue) {
      // One cause, one action, and the stream it belongs to — the engine refuses
      // per stream, so a generic "contract incomplete" would hide which one.
      toast({
        title: "Stream contract needs review",
        message: `${streamContractIssue.reason} ${streamContractIssue.action}`,
        tone: "warning",
      });
      setStep(STEP_DESTINATION);
      setAdvancedLocaleFocus(null);
      setAdvancedOpen(true);
      return true;
    }
    return false;
  };

  const applyPrimaryStreamSchema = useCallback((
    streamName: string,
    intro: {
      columns: string[];
      schema?: Record<string, string>;
      schema_intelligence?: Record<string, { semantic_role?: string; logical_type?: string; notes?: string[] }>;
      row_estimate?: number;
      row_estimate_uncertain?: boolean;
      data?: Record<string, unknown>[];
      sample_data?: Record<string, unknown>[];
      message?: string;
    },
  ) => {
    if (!sourceConnector) return;
    // Never stamp a 100-row preview as the transfer volume.
    if (
      !intro.row_estimate_uncertain
      && intro.row_estimate != null
      && intro.row_estimate > 0
    ) {
      setSourceRowEstimate(intro.row_estimate);
    }
    const sampleRows = intro.data ?? intro.sample_data ?? [];
    // Kept so Transform can profile and preview a connector source without a second
    // round-trip — the same rows Map was seeded from.
    setConnectorSampleRows(sampleRows);
    const columnSamples = Object.fromEntries(
      intro.columns.map((col) => [
        col,
        sampleRows.slice(0, 8).map((row) => String(row[col] ?? "")).filter((v) => v.length > 0),
      ]),
    );
    setTransferPlan((prev) => ({
      supported: prev?.supported ?? true,
      message: intro.message ?? prev?.message ?? "",
      operation: prev?.operation ?? "insert",
      auto_create: prev?.auto_create ?? [],
      type_mappings: prev?.type_mappings ?? [],
      source_columns: intro.columns,
      source_schema: intro.schema ?? {},
    }));
    const population = (
      intro.row_estimate_uncertain
      || intro.row_estimate == null
      || intro.row_estimate <= 0
    ) ? 0 : intro.row_estimate;
    setActiveData({
      name: streamName || sourceConnector.name,
      columns: intro.columns,
      row_count: population,
      samples: columnSamples,
      schema: intro.schema ?? {},
    });
    setParsed({
      columns: intro.columns,
      schema: intro.schema ?? {},
      row_count: population,
      data: intro.data ?? intro.sample_data ?? [],
      file_type: sourceConnector.type,
    });
    const fallbackAnalysis = analysisFromPipeline(
      intro.columns,
      intro.schema ?? {},
      intro.columns.map((col) => ({
        source: col,
        target: col,
        confidence: 0.75,
        reasoning: "Inferred from live connector schema",
      })),
    );
    setAnalysis(fallbackAnalysis);
    const intel = intro.schema_intelligence || {};
    const seeded = editableFromPipelineMappings(
      intro.columns.map((col) => {
        const role = intel[col]?.semantic_role;
        const logical = intel[col]?.logical_type || intro.schema?.[col] || "VARCHAR";
        return {
          source: col,
          target: col,
          confidence: role === "string_enum" ? 0.7 : 0.9,
          reasoning: role === "string_enum"
            ? "String enum (status/lifecycle) — VARCHAR, not BOOLEAN"
            : "Inferred from live connector schema",
          requires_review: role === "string_enum",
          source_type: logical,
          target_type: logical,
          semantic_role: role,
        };
      }),
      sampleRows,
    );
    // The seed above uses the *source* logical type on both sides so the grid has
    // something to show. That is only honest for a file export or a destination
    // whose columns were actually read — a database destination with no read
    // schema must stay pending until Map stamps a destination type.
    const withJobTargets = reapplySeededTargets(seeded, jobSeedMappingsRef.current);
    setColumnMappings(
      destKindMode === "database" && !destColumns.length
        ? withJobTargets.map(markMappingDestUnread)
        : withJobTargets,
    );
    void analyzeSchemaEnhanced(columnSamples, { timeoutMs: 25_000 })
      .then((dbAnalysis) => setAnalysis(dbAnalysis))
      .catch((aiErr) => {
        console.warn("AI schema enrichment skipped after successful introspect:", aiErr);
      });
  }, [sourceConnector, setActiveData]);

  const introspectOneStream = useCallback(async (streamName: string, statement = "") => {
    if (!sourceConnector) {
      return { ok: false as const, error: "No source connector selected" };
    }
    const isMongo = sourceConnector.type === "mongodb";
    const sourceEndpoint: Record<string, unknown> = {
      kind: "database",
      format: sourceConnector.type,
      connector_id: sourceConnectorId,
      database: sourceConnector.database,
    };
    if (isMongo) sourceEndpoint.collection = streamName;
    else sourceEndpoint.table = streamName;
    const perStream = statement.trim();
    if (isCallableSourceMode(sourceReadMode) && !isMongo) {
      sourceEndpoint.source_read_mode = sourceReadMode;
      if (sourceReadMode === "procedure") sourceEndpoint.procedure_call = procedureCall.trim();
      if (sourceReadMode === "query") sourceEndpoint.source_query = procedureCall.trim();
      if (Object.keys(procedureParams).length) sourceEndpoint.procedure_params = procedureParams;
      sourceEndpoint.extra = {
        source_read_mode: sourceReadMode,
        procedure_call: sourceReadMode === "procedure" ? procedureCall.trim() : "",
        source_query: sourceReadMode === "query" ? procedureCall.trim() : "",
        procedure_params: procedureParams,
      };
    } else if (perStream && !isMongo && streamExtractToken(streamName, perStream) !== `${streamName}=`) {
      const kind = statementKind(perStream);
      if (kind === "dest_dml") {
        return {
          ok: false as const,
          error: `${streamName}: this statement writes rows. A source extract is a CALL or a read-only SELECT.`,
        };
      }
      if (kind !== "query" && kind !== "procedure") {
        return {
          ok: false as const,
          error: `${streamName}: paste a CALL or a read-only SELECT. A CREATE statement is the object's definition, not the extract.`,
        };
      }
      const mode = kind === "query" ? "query" : "procedure";
      sourceEndpoint.source_read_mode = mode;
      sourceEndpoint.procedure_call = mode === "procedure" ? perStream : "";
      sourceEndpoint.source_query = mode === "query" ? perStream : "";
      sourceEndpoint.extra = {
        source_read_mode: mode,
        procedure_call: mode === "procedure" ? perStream : "",
        source_query: mode === "query" ? perStream : "",
      };
    }

    const { source: intro } = await introspectTransferEndpoints({
      source: sourceEndpoint,
      destination: { kind: "file_export", format: "json" },
    });
    setSourceIntrospectErrorCode(intro.connected && intro.columns?.length ? null : (intro.error_code ?? null));
    const objects = (intro.objects ?? [])
      .map((o) => (o.name || "").trim())
      .filter(Boolean);
    if (objects.length) setSourceObjectNames(objects);
    if (!intro.connected || !intro.columns?.length) {
      return {
        ok: false as const,
        error: intro.message || `“${streamName}” was not found or could not be read on this connector.`,
        objects,
      };
    }
    const sampleRows = intro.data ?? intro.sample_data ?? [];
    if (!sampleRows.length) {
      // Schema-only introspect is incomplete for Validate — surface loudly.
      const detail = (intro as { sample_error?: string }).sample_error
        || intro.message
        || "Columns loaded but no sample rows. Check warehouse/role and reload.";
      toast({
        title: "Preview has columns but no sample rows",
        message: detail,
        tone: "warning",
      });
    }
    return { ok: true as const, intro, objects };
  }, [sourceConnector, sourceConnectorId, toast, sourceReadMode, procedureCall, procedureParams]);

  const introspectConnectorSource = useCallback(async () => {
    if (!sourceConnector) return null;
    const isMongo = sourceConnector.type === "mongodb";

    if (sourceKind === "cloud") {
      const tableOrPath = cloudPath.trim();
      if (!tableOrPath) return null;
      setStreamPreviews([]);
      const result = await introspectOneStream(tableOrPath);
      if (!result.ok) {
        setSourceIntrospectError(result.error);
        toast({ title: "Could not read source schema", message: result.error, tone: "error" });
        return null;
      }
      applyPrimaryStreamSchema(tableOrPath, result.intro);
      setSourceIntrospectError(null);
      return result.intro;
    }

    if (isCallableSourceMode(sourceReadMode) && !isMongo) {
      const call = procedureCall.trim();
      if (!call) return null;
      const streamName = procedureStreamName(call);
      setStreamPreviews([{
        name: streamName,
        status: "loading",
        columns: [],
        schema: {},
        rows: [],
      }]);
      setActiveStreamTab(streamName);
      setSourceIntrospectError(null);
      const result = await introspectOneStream(streamName);
      if (!result.ok) {
        setSourceIntrospectError(result.error);
        toast({ title: "Could not execute stored procedure", message: result.error, tone: "error" });
        return null;
      }
      applyPrimaryStreamSchema(streamName, result.intro);
      setSourceIntrospectError(null);
      return result.intro;
    }

    const raw = isMongo ? (sourceCollection || sourceTable) : sourceTable;
    const names = parseStreamNames(raw);
    if (!names.length) return null;

    // Show tabs immediately while each stream loads independently.
    setStreamPreviews(names.map((name) => ({
      name,
      status: "loading",
      columns: [],
      schema: {},
      rows: [],
    })));
    setActiveStreamTab(names[0]);
    setSourceIntrospectError(null);

    const settled = await Promise.all(
      names.map(async (name) => {
        try {
          const result = await introspectOneStream(
            name,
            streamFields[name]?.sourceProcedure || "",
          );
          if (!result.ok) {
            return {
              name,
              status: "error" as const,
              columns: [] as string[],
              schema: {} as Record<string, string>,
              rows: [] as Record<string, unknown>[],
              error: result.error,
            };
          }
          return {
            name,
            status: "ok" as const,
            columns: result.intro.columns,
            schema: result.intro.schema ?? {},
            rows: (result.intro.data ?? result.intro.sample_data ?? []) as Record<string, unknown>[],
            rowEstimate: result.intro.row_estimate,
          };
        } catch (e) {
          return {
            name,
            status: "error" as const,
            columns: [] as string[],
            schema: {} as Record<string, string>,
            rows: [] as Record<string, unknown>[],
            error: e instanceof Error ? e.message : `Failed to read “${name}”.`,
          };
        }
      }),
    );

    setStreamPreviews(settled);

    const primaryOk = settled.find((s) => s.name === names[0] && s.status === "ok")
      || settled.find((s) => s.status === "ok");
    const failed = settled.filter((s) => s.status === "error");

    if (!primaryOk) {
      const message = names.length > 1
        ? summarizeStreamReadFailures(failed.map((f) => ({ name: f.name, error: f.error })))
        : (failed[0]?.error || "Could not read source schema.");
      setSourceIntrospectError(message);
      // A failed read must not keep the previous table's columns, or Continue
      // opens Destination against a schema this selection never produced.
      setParsed(null);
      setAnalysis(null);
      setConnectorSampleRows([]);
      setSourceRowEstimate(null);
      setActiveData(null);
      setTransferPlan((prev) => (
        prev
          ? { ...prev, source_columns: [], source_schema: {}, message }
          : null
      ));
      // Several streams already show the failure on the schema card. A toast
      // on top of that card hides the extract boxes.
      if (names.length > 1) dismissMatching("Could not read source schema");
      else toast({ title: "Could not read source schema", message, tone: "error" });
      return null;
    }

    // Drive mapping / continue from the first successful stream (prefer listed order).
    applyPrimaryStreamSchema(primaryOk.name, {
      columns: primaryOk.columns,
      schema: primaryOk.schema,
      row_estimate: primaryOk.rowEstimate,
      data: primaryOk.rows,
      message: failed.length
        ? `${failed.length} of ${names.length} streams failed — using “${primaryOk.name}” for mapping preview.`
        : undefined,
    });

    dismissMatching("Could not read source schema");
    if (failed.length) {
      const warn = `${failed.length} of ${names.length} streams failed (${failed.map((f) => f.name).join(", ")}). Preview tabs show details; remove or fix those names before run.`;
      setSourceIntrospectError(warn);
    } else {
      setSourceIntrospectError(null);
    }

    setActiveStreamTab(primaryOk.name);
    return {
      connected: true,
      columns: primaryOk.columns,
      schema: primaryOk.schema,
      row_estimate: primaryOk.rowEstimate,
      data: primaryOk.rows,
      message: failed.length ? `${failed.length} stream(s) failed` : "ok",
    };
  }, [
    sourceConnector,
    sourceKind,
    sourceCollection,
    sourceTable,
    cloudPath,
    sourceReadMode,
    procedureCall,
    introspectOneStream,
    applyPrimaryStreamSchema,
    toast,
    dismissMatching,
    streamFields,
    setActiveData,
  ]);

  const introspectConnectorSourceRef = useRef(introspectConnectorSource);
  introspectConnectorSourceRef.current = introspectConnectorSource;

  // Auto-introspect when the user enters a table/collection. Same key is never
  // auto-retried after success or error — change the name or click Retry.
  useEffect(() => {
    if (sourceKind !== "database" && sourceKind !== "cloud") return;
    if (!sourceConnectorId || !sourceConnector) return;
    const callable = sourceKind === "database"
      && isCallableSourceMode(sourceReadMode)
      && sourceConnector.type !== "mongodb";
    const rawPath = sourceKind === "cloud"
      ? cloudPath.trim()
      : callable
        ? procedureCall.trim()
        : (sourceConnector.type === "mongodb" ? (sourceCollection || sourceTable) : sourceTable);
    const names = sourceKind === "cloud"
      ? (rawPath ? [rawPath] : [])
      : callable
        ? (rawPath ? [procedureStreamName(rawPath)] : [])
        : parseStreamNames(rawPath);
    if (!names.length) {
      setStreamPreviews([]);
      return;
    }

    // Gate on the full stream list so adding/removing a name re-reads schemas.
    const extractKey = !callable
      ? names.map((name) => streamExtractToken(name, streamFields[name]?.sourceProcedure)).join("||")
      : "";
    const key = `${sourceKind}|${sourceConnectorId}|${sourceReadMode}|${callable ? procedureCall.trim() : names.join("|")}|${extractKey}`;
    const gate = sourceIntrospectGateRef.current;
    if (gate.key === key && (gate.status === "ok" || gate.status === "error" || gate.status === "running")) {
      return;
    }

    // Wait for typing to settle — 400ms fired on half-names (e.g. "csv" of "csvtestfile").
    const gen = ++sourceIntrospectGenRef.current;
    sourceIntrospectGateRef.current = { key, status: "running" };
    let started = false;
    const t = window.setTimeout(() => {
      started = true;
      setSourceIntrospecting(true);
      setSourceIntrospectError(null);
      setAnalyzing(true);
      void introspectConnectorSourceRef.current()
        .then((res) => {
          if (gen !== sourceIntrospectGenRef.current) return;
          if (res) {
            // Keep any partial-stream warning set inside introspectConnectorSource.
            sourceIntrospectGateRef.current = { key, status: "ok" };
          } else {
            sourceIntrospectGateRef.current = { key, status: "error" };
            setSourceIntrospectError((prev) => prev || (
              "Could not read the source schema. Verify each table/collection name and connector credentials."
            ));
          }
        })
        .catch((e) => {
          if (gen !== sourceIntrospectGenRef.current) return;
          sourceIntrospectGateRef.current = { key, status: "error" };
          setSourceIntrospectError(e instanceof Error ? e.message : "Source introspection failed.");
        })
        .finally(() => {
          if (gen !== sourceIntrospectGenRef.current) return;
          setSourceIntrospecting(false);
          setAnalyzing(false);
        });
    }, 1200);
    return () => {
      window.clearTimeout(t);
      // Only release the gate if the timer never fired — never interrupt an
      // in-flight attempt or we will restart analysis on every parent re-render.
      if (!started && sourceIntrospectGateRef.current.key === key && sourceIntrospectGateRef.current.status === "running") {
        sourceIntrospectGateRef.current = { key: "", status: "idle" };
      }
    };
  }, [
    sourceKind,
    sourceConnectorId,
    sourceConnector?.type,
    sourceCollection,
    sourceTable,
    cloudPath,
    sourceReadMode,
    procedureCall,
    streamFields,
    sourceRestoreNonce,
  ]);

  const retrySourceIntrospect = useCallback(() => {
    sourceIntrospectGateRef.current = { key: "", status: "idle" };
    sourceIntrospectGenRef.current += 1;
    setSourceIntrospectError(null);
    setSourceIntrospecting(false);
    setAnalyzing(false);
    const callable = sourceKind === "database"
      && isCallableSourceMode(sourceReadMode)
      && sourceConnector?.type !== "mongodb";
    const rawPath = sourceKind === "cloud"
      ? cloudPath.trim()
      : callable
        ? procedureCall.trim()
        : (sourceConnector?.type === "mongodb" ? (sourceCollection || sourceTable) : sourceTable);
    const names = sourceKind === "cloud"
      ? (rawPath ? [rawPath] : [])
      : callable
        ? (rawPath ? [procedureStreamName(rawPath)] : [])
        : parseStreamNames(rawPath);
    if (!sourceConnectorId || !names.length) return;
    const extractKey = !callable
      ? names.map((name) => streamExtractToken(name, streamFields[name]?.sourceProcedure)).join("||")
      : "";
    const key = `${sourceKind}|${sourceConnectorId}|${sourceReadMode}|${callable ? procedureCall.trim() : names.join("|")}|${extractKey}`;
    const gen = ++sourceIntrospectGenRef.current;
    sourceIntrospectGateRef.current = { key, status: "running" };
    setSourceIntrospecting(true);
    setAnalyzing(true);
    void introspectConnectorSource()
      .then((res) => {
        if (gen !== sourceIntrospectGenRef.current) return;
        if (res) {
          sourceIntrospectGateRef.current = { key, status: "ok" };
          setSourceIntrospectError(null);
        } else {
          sourceIntrospectGateRef.current = { key, status: "error" };
          setSourceIntrospectError(
            "Could not read the source schema. Verify the table or collection name and connector credentials.",
          );
        }
      })
      .catch((e) => {
        if (gen !== sourceIntrospectGenRef.current) return;
        sourceIntrospectGateRef.current = { key, status: "error" };
        setSourceIntrospectError(e instanceof Error ? e.message : "Source introspection failed.");
      })
      .finally(() => {
        if (gen !== sourceIntrospectGenRef.current) return;
        setSourceIntrospecting(false);
        setAnalyzing(false);
      });
  }, [
    sourceKind,
    sourceConnectorId,
    sourceConnector?.type,
    sourceCollection,
    sourceTable,
    cloudPath,
    sourceReadMode,
    procedureCall,
    introspectConnectorSource,
    streamFields,
  ]);

  // List existing source objects so a missing name (sample) is a picker, not invented Map.
  useEffect(() => {
    if (sourceKind !== "database" || !sourceConnector || !sourceConnectorId) return;
    if (isCallableSourceMode(sourceReadMode) && sourceConnector.type !== "mongodb") return;
    let cancelled = false;
    const sourceEndpoint: Record<string, unknown> = {
      kind: "database",
      format: sourceConnector.type,
      connector_id: sourceConnectorId,
      database: sourceConnector.database,
    };
    void introspectTransferEndpoints({
      source: sourceEndpoint,
      destination: { kind: "file_export", format: "json" },
    })
      .then(({ source: intro }) => {
        if (cancelled) return;
        const names = (intro.objects ?? [])
          .map((o) => (o.name || "").trim())
          .filter(Boolean);
        setSourceObjectNames(names);
      })
      .catch(() => {
        /* picker stays empty — typed name still introspects */
      });
    return () => {
      cancelled = true;
    };
  }, [sourceKind, sourceConnectorId, sourceConnector?.type, sourceConnector?.database, sourceReadMode]);

  const proceedToDestination = async () => {
    if (explainSourceGap()) return;
    if (isConnectorSource && !analysis?.columns.length && !currentSourceColumns.length) {
      setSourceIntrospecting(true);
      setAnalyzing(true);
      try {
        const intro = await introspectConnectorSource();
        if (!intro?.columns?.length) return;
      } catch (e) {
        const message = e instanceof Error ? e.message : "Source introspection failed.";
        toast({ title: "Schema read failed", message, tone: "error" });
        return;
      } finally {
        setSourceIntrospecting(false);
        setAnalyzing(false);
      }
    }
    setStep(STEP_DESTINATION);
  };

  const acceptWorkbookRuleAsDirect = (index: number) => {
    const current = businessRuleReportRef.current;
    if (!current) return;
    const next = acceptRuleAsDirect(current, index);
    if (next === current) return;
    setBusinessRuleReport(next);
    const primary = primarySourceStream || sourceTable || undefined;
    setColumnMappings((prev) => mergeBusinessRules(prev, next, { sourceTable: primary }));
    setStreamMappings((prev) => {
      const copy = { ...prev };
      for (const name of multiStreamNames) {
        copy[name] = mergeBusinessRules(copy[name] || [], next, { sourceTable: name });
      }
      return copy;
    });
    const rule = next.rules[index];
    toast({
      title: "Accepted as Direct map",
      message: rule ? `${rule.source_column} → ${rule.dest_column} is on Map` : "Rule accepted",
      tone: "success",
    });
  };

  const apiChecksPassedCopy = (pf: PreflightResult): string => {
    // Same sentence as the Validate hero and its ring (passed of applicable).
    return `${checksPassedLine(pf)}. Review the gates, then run the transfer.`;
  };

  const hintEgress = (msg: string): string =>
    withEgressHint(
      msg,
      destKindMode === "database" ? selectedDestConnector?.host : undefined,
      sourceConnector?.host,
    );

  const goToMapping = async () => {
    if (explainDestinationGap()) return;
    if (!jobPlan.allowed) {
      // UX-22: refuse at the first step that writes a plan, not after Validate.
      toast({ title: "View only", message: jobPlan.reason, tone: "warning" });
      return;
    }
    setStep(STEP_MAP);
    setMappingError(null);
    mapConflictRef.current = false;
    setAnalyzing(true);
    const startedAt = Date.now();
    mappingRunRef.current = startedAt;
    window.setTimeout(() => {
      if (analyzingRef.current && mappingRunRef.current === startedAt) {
        setAnalyzing(false);
        setMappingProgress(0);
        setMappingError(mappingTimeoutCopy);
      }
    }, MAPPING_TIMEOUT_MS);
    const bump = (pct: number, phase: string) => {
      setMappingProgress(pct);
      setMappingPhase(phase);
    };
    try {
      let mappingUnitsDone = 0;
      const mappingUnits =
        (destKindMode === "database" ? 1 : 0)
        + 1
        + 1
        + (isMultiStreamSource && multiStreamNames.length > 1 ? 1 : 0);
      const mark = (phase: string) => {
        mappingUnitsDone += 1;
        bump(stagePercent(mappingUnitsDone, mappingUnits + 1), phase);
      };
      mark("Preparing schema context…");
      let freshDestCols = destColumns;
      let freshDestSchema = destSchemaMap;
      let loadedTableExists: boolean | null = destTableExists;
      let loadedConnected: boolean | null = null;
      let loadedSchemaMessage = "";
      if (destKindMode === "database") {
        mark("Loading destination schema…");
        let loaded = await loadDestinationSchema({ force: true });
        // One retry — SSL / metadata races often succeed on the second probe.
        if (
          loaded.columns.length === 0
          && loaded.tableExists !== false
          && targetCollection.trim()
          && loaded.connected !== false
        ) {
          bump(stagePercent(mappingUnitsDone, mappingUnits + 1), "Retrying destination schema…");
          await new Promise((r) => window.setTimeout(r, 400));
          loaded = await loadDestinationSchema();
        }
        freshDestCols = loaded.columns;
        freshDestSchema = loaded.schema;
        loadedTableExists = loaded.tableExists;
        loadedConnected = loaded.connected;
        loadedSchemaMessage = loaded.message || destConnectionError || "";
      }
      mark("Building transfer plan…");
      await loadTransferPlan();
      let mapped: EditableMapping[] = [];
      // Create-new only when the destination object is confirmed missing (or file export).
      // Unknown existence → schema_pending (never invent CREATE / fake 93% identity).
      const canCreateNew =
        destKindMode !== "database"
        || loadedTableExists === false;
      const schemaPending =
        destKindMode === "database"
        && loadedTableExists == null
        && freshDestCols.length === 0
        && Boolean(targetCollection.trim())
        && loadedConnected !== false;
      const mapTargets =
        freshDestCols.length > 0
          ? freshDestCols
          : canCreateNew || schemaPending
            ? undefined
            : null;
      if (mapTargets === null) {
        toast({
          title:
            loadedConnected === false
              ? "Destination unreachable"
              : "Existing table — columns not loaded",
          message:
            loadedConnected === false
              ? "Could not connect to the destination. Fix the connector (Test on Connectors) before Map invents create-new fields."
              : "Destination table is present, but schema metadata failed. Retry Destination/Map before matching columns (do not treat this as create-new).",
          tone: "warning",
        });
        mapped = columnMappings;
      } else if (freshDestCols.length === 0 && (canCreateNew || schemaPending)) {
        if (loadedTableExists === false) {
          toast({
            title: "New table — create on first write",
            message: `${targetCollection.trim()} was not found. Mapping source columns as create-new fields.`,
            tone: "info",
          });
        } else if (schemaPending) {
          toast({
            title: "Destination schema pending",
            message: `${targetCollection.trim()} was not confirmed. Map stays pending — retry Destination schema load or confirm the table is missing before create-new.`,
            tone: "warning",
          });
          // Keep tri-state null — do not invent destTableExists=false.
        }
        const existsForEmpty =
          loadedTableExists === false
            ? false
            : schemaPending
              ? null
              : loadedTableExists;
        if (sourceKind === "file" && parsed) {
          if (!analysis?.columns.length || !columnMappings.length) {
            bump(stagePercent(mappingUnitsDone, mappingUnits + 1), "Profiling source columns…");
            await runSourceColumnAnalysis(parsed, { manageAnalyzing: false });
          }
          mark(schemaPending ? "Holding map until destination schema confirms…" : "Matching source to create-new fields…");
          mapped = await applyPipelineMappings(undefined, {}, undefined, existsForEmpty) ?? [];
        } else if (analysis?.columns.length || currentSourceColumns.length) {
          mark(schemaPending ? "Holding map until destination schema confirms…" : "Matching source to create-new fields…");
          mapped = await applyPipelineMappings(undefined, {}, undefined, existsForEmpty) ?? [];
        } else {
          toast({
            title: "Source schema required",
            message: "Complete the source step before mapping columns.",
            tone: "warning",
          });
          setStep(STEP_SOURCE);
          return;
        }
      } else if (sourceKind === "file" && parsed) {
        if (!analysis?.columns.length || !columnMappings.length) {
            bump(stagePercent(mappingUnitsDone, mappingUnits + 1), "Profiling source columns…");
            await runSourceColumnAnalysis(parsed, { manageAnalyzing: false });
          }
          mark("Matching source to destination fields…");
        mapped = await applyPipelineMappings(mapTargets, freshDestSchema, undefined, loadedTableExists) ?? [];
      } else if (analysis?.columns.length || currentSourceColumns.length) {
          mark("Matching source to destination fields…");
        mapped = await applyPipelineMappings(mapTargets, freshDestSchema, undefined, loadedTableExists) ?? [];
      } else {
        toast({
          title: "Source schema required",
          message: "Complete the source step before mapping columns.",
          tone: "warning",
        });
        setStep(STEP_SOURCE);
        return;
      }
      if (mapConflictRef.current) {
        // Map's result was not stored (the plan changed while it ran): stop
        // here instead of carrying on as if mapping had succeeded.
        setAnalyzing(false);
        setMappingProgress(0);
        setMappingError(
          "Map's result was not saved: this plan changed since you opened it. "
          + "Compare your mappings with the latest revision and choose which to keep.",
        );
        return;
      }

      // Multi-stream: seed per-stream mappings (copy when schemas match; rematch when they diverge).
      if (isMultiStreamSource && multiStreamNames.length > 1) {
        mark("Mapping each source stream…");
        const primary = primarySourceStream;
        setMapActiveStream(primary);
        // Read latest primary mappings from a dedicated rematch of primary stream columns.
        const primaryMaps = await mapColumnsForStream(primary);
        const primaryResolved = primaryMaps.length ? primaryMaps : mapped;
        if (primaryResolved.length) {
          setColumnMappings(primaryResolved);
        }
        const seeded: Record<string, EditableMapping[]> = {
          [primary]: primaryResolved,
        };
        const colSig = (cols: string[]) =>
          [...cols].map((c) => c.toLowerCase()).sort().join("|");
        const primaryPreview = streamPreviews.find((s) => s.name === primary);
        const primarySig = colSig(primaryPreview?.columns || currentSourceColumns);
        for (const name of multiStreamNames) {
          if (name === primary) continue;
          const preview = streamPreviews.find((s) => s.name === name && s.status === "ok");
          const sig = colSig(preview?.columns || []);
          if (sig && sig === primarySig && seeded[primary]?.length) {
            seeded[name] = seeded[primary];
          } else {
            seeded[name] = await mapColumnsForStream(name);
          }
        }
        setStreamMappings(seeded);
        if (seeded[primary]?.length) {
          setColumnMappings(seeded[primary]);
        }
      }

      if (businessRuleReportRef.current) {
        setColumnMappings((prev) => mergeBusinessRules(prev, businessRuleReportRef.current, {
          sourceTable: primarySourceStream || undefined,
        }));
        setStreamMappings((prev) => {
          const next: Record<string, EditableMapping[]> = {};
          for (const [name, rows] of Object.entries(prev || {})) {
            next[name] = mergeBusinessRules(rows, businessRuleReportRef.current, { sourceTable: name });
          }
          return next;
        });
      }

      bump(100, "Mapping ready");
      await new Promise((r) => window.setTimeout(r, 220));
      if (!mapped.length) {
        const detail = hintEgress(
          loadedSchemaMessage || "Retry mapping, or go back and confirm the destination table schema is reachable."
        );
        setMappingError(detail);
        // D-BP-16: the full refusal renders inline on the step (with a
        // collapsible Details block) — the toast stays a short pointer, not a
        // second copy of the same ~80-word message.
        toast({
          title: "Mappings did not load",
          message: "See the error on the Map step.",
          tone: "warning",
        });
      }
    } catch (e) {
      const message = e instanceof Error ? e.message : "Could not prepare column mappings.";
      const detail = hintEgress(message);
      setMappingError(detail);
      toast({ title: "Mapping setup failed", message: "See the error on the Map step.", tone: "error" });
      console.error(e);
    } finally {
      setAnalyzing(false);
      setMappingProgress(0);
      setMappingPhase("Preparing schema context…");
    }
  };

  const goToPreflight = () => {
    if (explainDestinationGap()) return;
    const threshold = confidenceThreshold;
    const pendingRisk = columnMappings.filter(
      (m) => mappingRequiresRiskAck(m) && !m.riskAcknowledged,
    ).length;
    if (pendingRisk > 0) {
      toast({
        title: "Accept risk before Validate",
        message: `${pendingRisk} column(s) still need Accept risk (lossy/cast/create-new). Approve alone is not enough.`,
        tone: "warning",
      });
      setStep(STEP_MAP);
      return;
    }
    const pendingReview = columnMappings.filter((m) =>
      needsMappingReview(m, threshold),
    ).length;
    if (columnMappings.length && pendingReview > 0) {
      toast({
        title: "Review column mappings",
        message: `${pendingReview} column(s) need approval before validation.`,
        tone: "warning",
      });
      setStep(STEP_MAP);
      return;
    }
    const pendingApproval = mapApprovalPendingCount(columnMappings);
    if (pendingApproval > 0) {
      toast({
        title: "Approve column mappings",
        message: `${pendingApproval} column(s) need approval before validation. Use Approve eligible or approve each row on Map.`,
        tone: "warning",
      });
      setStep(STEP_MAP);
      return;
    }
    if (!mapForwardReady) {
      const blockers = mapBlockerSummary(columnMappings, confidenceThreshold);
      toast({
        title: blockers.headline,
        message: blockers.detail || "Resolve the remaining Map blockers before Validate.",
        tone: "warning",
      });
      setStep(STEP_MAP);
      return;
    }
    if (isMultiStreamSource && mapStreamsDiverge) {
      const active = mapActiveStream || primarySourceStream;
      const merged: Record<string, EditableMapping[]> = {
        ...streamMappings,
        [active]: columnMappings,
      };
      const missing = multiStreamNames.filter((n) => !(merged[n]?.length));
      if (missing.length) {
        toast({
          title: "Map every stream",
          message: `Schemas differ — open and map: ${missing.join(", ")}.`,
          tone: "warning",
        });
        setStep(STEP_MAP);
        return;
      }
    }
    setStep(STEP_VALIDATE);
    void executePreflight();
  };

  const approveAllMappings = () => {
    setColumnMappings((prev) => approveMappingsHonestly(prev));
  };

  /**
   * Validate's forward door — sign holdout Risk Contracts in place and re-run,
   * instead of bouncing to Map. Failing rows go to the DLQ for replay; nothing
   * is written lossily and nothing is silently dropped.
   */
  const holdOutRowsAndRevalidate = async () => {
    const { mappings: next, signed } = holdOutRowsAndContinue(columnMappings, {
      rowsSampled: parsed?.data?.length ?? parsed?.sample_data?.length ?? 0,
      estimatedRows: parsed?.row_count ?? sourceRowEstimate ?? null,
      planId: persistedPlanId || undefined,
      table: targetCollection || "",
    });
    if (!signed.length) {
      toast({
        title: "Nothing to hold out",
        message: "No column is blocking on unacknowledged fidelity risk.",
        tone: "warning",
      });
      return;
    }
    setColumnMappings(next);
    toast({
      title: "Running with rows held out",
      message: `Signed a quarantine Risk Contract for ${signed.length} column(s): ${signed
        .slice(0, 3)
        .join(", ")}${signed.length > 3 ? "…" : ""}. Failing rows go to quarantine for replay — re-validating…`,
      tone: "success",
    });
    await executePreflight(next);
  };

  /**
   * G15 Validate door — stamp false_friend_confirmed in place and re-run.
   * Approve eligible must not call this. Remap still lives on Map.
   */
  const confirmFalseFriendsAndRevalidate = async (sources?: string[]) => {
    const { mappings: next, confirmed, blocked, unmatched } = confirmFalseFriendsBySource(
      columnMappings,
      sources,
    );
    if (blocked.length && !confirmed.length) {
      toast({
        title: "Cannot confirm this pair yet",
        message: `${blocked.slice(0, 3).join(", ")} still needs Accept risk or a type remap on Map.`,
        tone: "warning",
      });
      if (blocked[0]) setMapFocusSource(blocked[0]);
      setStep(STEP_MAP);
      return;
    }
    if (!confirmed.length) {
      toast({
        title: unmatched.length ? "Column is not a false-friend" : "No false-friend pair to confirm",
        message: unmatched.length
          ? `${unmatched.slice(0, 3).join(", ")} is not waiting on Confirm this pair. Open Map to remap.`
          : "Open Map to remap, or re-run Validate if the pair was already confirmed.",
        tone: "warning",
      });
      if (unmatched[0] || sources?.[0]) setMapFocusSource(unmatched[0] || sources?.[0] || "");
      setStep(STEP_MAP);
      return;
    }
    setColumnMappings(next);
    toast({
      title: "Pair confirmed — re-validating",
      message: `Confirmed ${confirmed.slice(0, 3).join(", ")}${confirmed.length > 3 ? "…" : ""}. Re-running Validate.`,
      tone: "success",
    });
    await executePreflight(next);
  };

  const approveAllAndPreflight = async () => {
    const approved = approveMappingsHonestly(columnMappings);
    setColumnMappings(approved);
    const pendingRisk = approved.filter(
      (m) => mappingRequiresRiskAck(m) && !m.riskAcknowledged,
    ).length;
    const pendingReview = approved.filter((m) =>
      needsMappingReview(m, confidenceThreshold),
    ).length;
    if (pendingRisk > 0 || pendingReview > 0) {
      toast({
        title: pendingRisk > 0 ? "Accept risk before Validate" : "Review column mappings",
        message: pendingRisk > 0
          ? `${pendingRisk} column(s) still need Accept risk — Approve alone cannot clear them.`
          : `${pendingReview} column(s) still need Approve before validation.`,
        tone: "warning",
      });
      setStep(STEP_MAP);
      return;
    }
    setStep(STEP_VALIDATE);
    await executePreflight(approved);
  };

  const stripControlCharsAndRerun = async (modeOverride?: ValidationMode): Promise<RemediationOpResult> => {
    const typed = new Set<MappingTransform>([
      "cast_number",
      "cast_integer",
      "cast_boolean",
      "date_iso",
      "time_iso",
      "parse_json",
      "hash_pii",
      "binary",
      "currency",
      "percentage",
      "identity_specialty",
    ]);
    const changed: string[] = [];
    const next = columnMappings.map((m) => {
      if (m.transform && typed.has(m.transform)) {
        return sealRemediationApproval({ ...m, approved: true });
      }
      const label = m.target ? `${m.source} → ${m.target}` : m.source;
      changed.push(label);
      return sealRemediationApproval({
        ...m,
        transform: "strip_controls" as MappingTransform,
        approved: true,
      });
    });
    const mode = modeOverride ?? validationMode;
    setColumnMappings(next);
    toast({
      title: "Strip controls applied",
      message: `Applied strip_controls to ${changed.length} text mapping${changed.length === 1 ? "" : "s"}. Re-running validation…`,
      tone: "success",
    });
    await executePreflight(next, mode);
    return {
      kind: "strip_controls",
      title: "Strip control characters",
      columnsChanged: changed,
      validationMode: mode,
      steps: [
        `Applied strip_controls to ${changed.length} mapping(s); left typed casts (number/date/boolean/json/hash) unchanged.`,
        changed.length
          ? `Columns: ${changed.slice(0, 20).join(", ")}${changed.length > 20 ? ` (+${changed.length - 20} more)` : ""}.`
          : "No text mappings required strip_controls.",
        `Re-ran Validate in ${mode} mode.`,
        "During the run, cleaned values are written. Jobs quarantine only lists cells that still fail after Strip.",
      ],
    };
  };

  const quarantineAndRerun = async (): Promise<RemediationOpResult | void> => {
    // Wrong column maps (status → boolean date flag) cannot be fixed by
    // quarantine/strip — send the operator back to Map with a clear reason.
    const dry = preflight?.gates?.find((g) => /dry_run|integrity/i.test(g.id));
    const dryMsg = `${dry?.message || ""} ${JSON.stringify(dry?.details || {})}`;
    const allGateText = (preflight?.gates ?? [])
      .map((g) => `${g.message || ""} ${JSON.stringify(g.details || {})}`)
      .join(" ");
    const blockerText = (preflight?.blockers ?? []).map((b) => b.message || "").join(" ");
    const integrityText = `${dryMsg} ${allGateText} ${blockerText}`;
    // Duplicate identity keys survive Strip/Quarantine/balanced — write-time DQ
    // still fails. Never switch to balanced and falsely enable Execute.
    if (
      duplicateKeyRoot
      || /duplicate (primary )?key|keys repeat|identity-key|source probe/i.test(integrityText)
    ) {
      toast({
        title: "Cannot quarantine duplicate identity keys",
        message:
          "Strip/Quarantine only sanitize encoding. Open Destination → Advanced and set Primary key "
          + "to a column that is unique in the source, or use append without that PK / dedupe upstream — then Re-run Validate.",
        tone: "warning",
      });
      openIdentitySettings();
      return;
    }
    const encodingOnly = isEncodingIntegritySignal(dryMsg)
      && !/\([A-Z_]+\)\s*→\s*\w+\s*\([A-Z_]+\)/i.test(dryMsg)
      && !/confidence\s+\d+%\s*</i.test(dryMsg);
    const looksLikeBadMapping =
      /\([A-Z_]+\)\s*→\s*\w+\s*\([A-Z_]+\)/i.test(dryMsg)
      || /confidence\s+\d+%\s*</i.test(dryMsg)
      || /remap|posted_date_estimated|Invalid (date|boolean|decimal)/i.test(dryMsg);

    if (sourceKind === "file" && isCalendarHoldoutFinding(integrityText)) {
      // A non-existent date in named rows is a row holdout, not a mapping
      // defect: Balanced quarantines exactly those rows with their reason and
      // loads the rest. Stay on Validate (QA browser 3).
      setFileIssueHold(null);
      setValidationMode("balanced");
      toast({
        title: "Holding the bad dates out",
        message: "Balanced validation quarantines each row whose date does not exist, with its reason, and loads the rest. Re-running Validate.",
        tone: "info",
      });
      await executePreflight(undefined, "balanced");
      return {
        kind: "quarantine_strip",
        title: "Quarantine rows with a non-existent date",
        columnsChanged: [],
        validationMode: "balanced",
        steps: [
          "Switched validation mode to balanced: rows naming no real calendar date are held out in quarantine with their reason.",
          "Every other row loads; Inspect quarantine lists the held-out rows after the run.",
        ],
      };
    }
    if (looksLikeBadMapping && !encodingOnly) {
      toast({
        title: "Remap columns — quarantine cannot fix this",
        message:
          "Preflight blocked the transfer (0 rows written). Findings are inspect-only until Map types/targets are fixed "
          + "(for example status enums → VARCHAR, not BOOLEAN). Quarantine-and-continue only helps encoding/control-character rows after Validate passes.",
        tone: "warning",
      });
      setStep(STEP_MAP);
      return;
    }

    setValidationMode("balanced");
    toast({
      title: "Quarantine + strip controls",
      message:
        "Applying strip_controls and balanced validation so format-control characters are sanitized before run. "
        + "Jobs will only list quarantined rows if cells still fail at write — a clean Strip often means 0 quarantined.",
      tone: "info",
    });
    const stripResult = await stripControlCharsAndRerun("balanced");
    return {
      kind: "quarantine_strip",
      title: "Quarantine + strip controls",
      columnsChanged: stripResult.columnsChanged,
      columnsFlagged: stripResult.columnsFlagged,
      validationMode: "balanced",
      steps: [
        "Switched validation mode to balanced (quarantine-friendly posture).",
        ...stripResult.steps,
        "If Strip clears encoding issues, Jobs correctly shows 0 quarantined after a successful run.",
      ],
    };
  };

  const applyCreateNewTypeWidens = (actions: ValidationSuggestedAction[]) => {
    const widens = actions.filter((a) => (
      a.kind === "change_target_type"
      && a.to_type
      && a.requires_ddl !== true
      && a.mapping_applyable !== false
      && a.apply_proven !== false
    ));
    if (!widens.length) return;
    let hit = 0;
    const next = columnMappings.map((m) => {
      const action = widens.find(
        (a) => (a.target && m.target === a.target) || (a.column && m.source === a.column),
      );
      if (!action?.to_type) return m;
      if (m.existsInDestination === true) return m;
      hit += 1;
      const widenClearsCast =
        /varchar|text|string|char|longtext|double|float|decimal|numeric|number|real/i.test(
          action.to_type || "",
        );
      const nextTransform =
        widenClearsCast
        && (m.transform === "cast_integer"
          || m.transform === "cast_number"
          || m.transform === "cast_boolean"
          || m.transform === "date_iso"
          || m.transform === "time_iso")
          ? "none"
          : m.transform;
      return sealRemediationApproval({
        ...m,
        destType: action.to_type,
        transform: nextTransform,
        approved: true,
        requiresReview: false,
      });
    });
    if (!hit) {
      setStep(STEP_MAP);
      toast({
        title: "Open Map to widen types",
        message: "These columns already exist on the destination — Map type cannot ALTER live DDL.",
        tone: "warning",
      });
      return;
    }
    setColumnMappings(next);
    toast({
      title: "CREATE types updated — re-validating",
      message: `Updated ${hit} Map type(s) so the new table can hold the source. The destination is not written yet.`,
      tone: "success",
    });
    void executePreflight(next);
  };

  /** An Oracle '' gate action: ask, have the API sign it where needed, re-validate. */
  const applyOracleEmptyAction = async (action: ValidationSuggestedAction) => {
    const outcome = await performOracleEmptyAction(action, {
      mappings: columnMappings,
      destTable: targetCollection,
      ask,
      sign: signOracleEmptyAction,
    });
    if (outcome.status === "cancelled") return;
    if (outcome.status === "open_connectors") {
      window.location.hash = "#/connectors";
      toast({
        title: "Opened Connectors",
        message: "Fix the source connection, Test until green, then return to Validate and Re-run.",
        tone: "info",
      });
      return;
    }
    if (outcome.status === "failed") {
      toast({ title: outcome.title, message: outcome.message, tone: "warning" });
      return;
    }
    setColumnMappings(outcome.next);
    toast({ title: outcome.title, message: outcome.message, tone: "success" });
    void executePreflight(outcome.next);
  };

  /** Map an AI `suggested_action` onto the real Studio controls. */
  const applySuggestedAction = (action: ValidationSuggestedAction) => {
    const matches = (m: EditableMapping) =>
      (action.target && m.target === action.target) || (action.column && m.source === action.column);

    if (STUDIO_ORACLE_EMPTY_KINDS.has(String(action.kind))) {
      void applyOracleEmptyAction(action);
      return;
    }
    switch (action.kind) {
      case "change_target_type": {
        if (!action.to_type) return;
        let hit = false;
        let remapped = false;
        const usedTargets = new Set(columnMappings.map((m) => m.target.toLowerCase()));
        const isTextType = (t: string) => /varchar|text|string|char|variant/i.test(t || "");
        const next = columnMappings.map((m) => {
          if (!matches(m)) return m;
          hit = true;
          if (m.existsInDestination === false) {
            // Widen create-new type must clear typed casts — cast_integer on
            // LONGTEXT/DOUBLE keeps Invalid integer after Apply (Validate lie).
            const widenClearsCast =
              /varchar|text|string|char|longtext|double|float|decimal|numeric|number|real/i.test(
                action.to_type || "",
              );
            const nextTransform =
              widenClearsCast
              && (m.transform === "cast_integer"
                || m.transform === "cast_number"
                || m.transform === "cast_boolean"
                || m.transform === "date_iso"
                || m.transform === "time_iso")
                ? "none"
                : m.transform;
            return sealRemediationApproval({
              ...m,
              destType: action.to_type,
              transform: nextTransform,
              approved: true,
              requiresReview: false,
            });
          }
          if (m.existsInDestination !== true) {
            // Unknown / pending schema — do not invent create-new type rewrite.
            return m;
          }
          // Existing DDL cannot be widened by mapping alone.
          // A NUMBER/DECIMAL dest-widen must not dump clock/money values into
          // a leftover TEXT sibling — that is a fidelity collapse.
          const isNumericWiden = /^(number|decimal|numeric|bignumeric)\b/i.test(
            (action.to_type || "").trim(),
          );
          const freeText = isNumericWiden
            ? undefined
            : destColumns.find((c) => {
            const lower = c.toLowerCase();
            if (usedTargets.has(lower) && lower !== m.target.toLowerCase()) return false;
            return isTextType(destSchemaMap[c] || "");
          });
          if (freeText && freeText.toLowerCase() !== m.target.toLowerCase()) {
            usedTargets.delete(m.target.toLowerCase());
            usedTargets.add(freeText.toLowerCase());
            remapped = true;
            return sealRemediationApproval({
              ...m,
              target: freeText,
              destType: destSchemaMap[freeText] || action.to_type,
              existsInDestination: true,
              approved: true,
              requiresReview: false,
              reason: [
                m.reason,
                `Remapped off incompatible ${m.destType || "typed"} column → ${freeText} (${action.to_type})`,
              ]
                .filter(Boolean)
                .join(" · "),
            });
          }
          // Prefer original source name for ADD COLUMN (_id stays _id).
          // Stripping underscores first produced id_text beside DECIMAL id and
          // Snowflake failed with invalid identifier when ADD COLUMN was skipped.
          let candidate = m.source;
          const isTaken = (name: string) =>
            usedTargets.has(name.toLowerCase())
            || destColumns.some((c) => c.toLowerCase() === name.toLowerCase());
          if (!candidate || isTaken(candidate)) {
            const base = (m.source || "field").replace(/[^\w]+/g, "_").replace(/^_+|_+$/g, "") || "field";
            candidate = `${m.source.startsWith("_") ? m.source : base}${isNumericWiden ? "_wide" : "_text"}`;
            if (isTaken(candidate)) {
              candidate = `src_${base}`;
            }
          }
          let n = 2;
          const baseName = candidate;
          while (isTaken(candidate)) {
            candidate = `${baseName}_${n}`;
            n += 1;
          }
          usedTargets.delete(m.target.toLowerCase());
          usedTargets.add(candidate.toLowerCase());
          remapped = true;
          return sealRemediationApproval({
            ...m,
            target: candidate,
            destType: action.to_type,
            existsInDestination: false,
            createNew: true,
            assignmentStrategy: "create_compatible_new",
            transform:
              m.transform === "cast_number"
              || m.transform === "cast_boolean"
              || m.transform === "cast_integer"
              || m.transform === "date_iso"
              || m.transform === "time_iso"
                ? "none"
                : m.transform,
            approved: true,
            requiresReview: false,
            reason: [
              m.reason,
              `Destination ${m.target} is typed ${m.destType || "?"} — mapping to new ${candidate} as ${action.to_type}`,
            ]
              .filter(Boolean)
              .join(" · "),
          });
        });
        setColumnMappings(next);
        if (!hit) {
          toast({
            title: "Column not found",
            message: `Couldn't find '${action.column ?? action.target}' in the current mappings.`,
            tone: "warning",
          });
          return;
        }
        toast({
          title: remapped ? "Remapped to compatible type — re-validating" : "Target type updated — re-validating",
          message: remapped
            ? `${action.column ?? action.target} no longer targets an incompatible typed column. Re-running Validate.`
            : `Changed ${action.column ?? action.target} → type ${action.to_type}. Re-running Validate.`,
          tone: "success",
        });
        void executePreflight(next);
        break;
      }
      case "normalize_control_chars":
      case "open_bad_data_fix":
        setStep(STEP_VALIDATE);
        setBadDataFixOpen(true);
        break;
      case "quarantine_and_rerun": {
        if (duplicateKeyRoot) {
          openIdentitySettings();
          break;
        }
        setStep(STEP_VALIDATE);
        setBadDataFixOpen(true);
        break;
      }
      case "add_transform": {
        const uiTransform = action.transform
          ? (ENGINE_TO_UI_TRANSFORM[action.transform] || engineTransformToUi(action.transform) || (action.transform as MappingTransform))
          : undefined;
        if (!uiTransform) {
          toast({
            title: "Transform unavailable",
            message: `No Studio transform matches '${action.transform ?? "?"}'. Adjust it in the Map step.`,
            tone: "warning",
          });
          setStep(STEP_MAP);
          return;
        }
        let hit = false;
        const next = columnMappings.map((m) => {
          if (matches(m)) {
            hit = true;
            return sealRemediationApproval({
              ...m,
              transform: uiTransform,
              approved: true,
              requiresReview: false,
              riskAcknowledged: false,
            });
          }
          return m;
        });
        setColumnMappings(next);
        toast({
          title: hit ? "Transform applied — re-validating" : "Column not found",
          message: hit
            ? `Applied ${uiTransform} to '${action.column ?? action.target}'. Re-running Validate so you can confirm the fix.`
            : `Couldn't find '${action.column ?? action.target}' in the current mappings.`,
          tone: hit ? "success" : "warning",
        });
        if (hit) void executePreflight(next);
        break;
      }
      case "map_column": {
        const dest = action.target;
        if (!dest) {
          toast({
            title: "Missing target column",
            message: "AI suggested a remap without a destination column. Open Map to pick one.",
            tone: "warning",
          });
          setStep(STEP_MAP);
          return;
        }
        let hit = false;
        const next = columnMappings.map((m) => {
          if (!matches(m)) return m;
          hit = true;
          return sealRemediationApproval({
            ...m,
            target: dest,
            destType: destSchemaMap[dest] || m.destType,
            existsInDestination: destColumns.some((c) => c.toLowerCase() === dest.toLowerCase()),
            approved: true,
            requiresReview: false,
            reason: [m.reason, `Remapped → ${dest}`].filter(Boolean).join(" · "),
          });
        });
        setColumnMappings(next);
        toast({
          title: hit ? "Column remapped — re-validating" : "Column not found",
          message: hit
            ? `Mapped '${action.column ?? "?"}' → '${dest}'. Re-running Validate.`
            : `Couldn't find '${action.column ?? "?"}' in the current mappings.`,
          tone: hit ? "success" : "warning",
        });
        if (hit) void executePreflight(next);
        break;
      }
      case "fix_source_keys":
        setMapIdentityBanner(
          action.column
            ? `Duplicate values on ${action.column} blocked Validate — change primary key or sync mode in Advanced settings.`
            : "Duplicate identity keys blocked Validate — change primary key or sync mode in Advanced settings.",
        );
        openIdentitySettings();
        break;
      case "review_mappings":
      case "rerun_mapping":
        if (action.column) setMapFocusSource(action.column);
        setStep(STEP_MAP);
        toast({
          title: "Opened Map step",
          message:
            action.kind === "rerun_mapping"
              ? "Re-run mapping to accept the new schema, then re-run preflight."
              : "Review mappings, then re-run Validate.",
          tone: "info",
        });
        break;
      case "confirm_or_remap":
        void confirmFalseFriendsAndRevalidate(action.column ? [action.column] : undefined);
        break;
      case "confirm_add":
        if (action.column) setMapFocusSource(action.column);
        setStep(STEP_MAP);
        toast({
          title: "Opened Map step",
          message: "Review ADD COLUMN proposals, then re-run Validate.",
          tone: "info",
        });
        break;
      case "reload_dest_schema":
        void loadDestinationSchema();
        toast({
          title: "Reloading destination schema",
          message: "Re-introspecting dest columns, then return to Validate.",
          tone: "info",
        });
        break;
      case "continue_validate":
        void executePreflight();
        break;
      case "run_population_orphan_scan": {
        const plan = planFkOrphanSuggestedAction({ kind: action.kind, column: action.column });
        if (!plan) break;
        setRunPopulationOrphanScan(true);
        toast({
          title: plan.toastTitle,
          message: plan.toastMessage,
          tone: plan.toastTone,
        });
        void executePreflight(undefined, undefined, { runPopulationOrphanScan: true });
        break;
      }
      case "fix_orphans": {
        const plan = planFkOrphanSuggestedAction({ kind: action.kind, column: action.column });
        if (!plan) break;
        if (plan.focusSource) setMapFocusSource(plan.focusSource);
        if (plan.goToMap) setStep(STEP_MAP);
        toast({
          title: plan.toastTitle,
          message: plan.toastMessage,
          tone: plan.toastTone,
        });
        break;
      }
      case "check_connection":
        window.location.hash = "#/connectors";
        toast({
          title: "Opened Connectors",
          message: "Fix credentials, Test until green, then return to Validate and Re-run.",
          tone: "info",
        });
        break;
      default:
        // Nothing was done: say so, never "Applied".
        toast({
          title: "Not available in Studio",
          message: `${action.label || action.kind}: Studio cannot do this for you.`,
          tone: "warning",
        });
        break;
    }
  };

  // The approval is bound to the DDL Validate disclosed for this key, table and
  // policy: any change to those drops it, and the next Validate re-discloses.
  useEffect(() => {
    setDdlChangesAcknowledged(false);
  }, [primaryKeyField, targetCollection, destSchema, syncMode, duplicateRowsMode]);

  function approveDisclosedDdl() {
    toast({
      title: "Submitting DDL approval",
      message: "Re-running Validate with approval for the destination DDL it disclosed.",
      tone: "info",
    });
    void executePreflight(undefined, undefined, {
      ddlChangesAcknowledged: true,
      acknowledgmentReason: "Approve the destination DDL Validate disclosed for this transfer",
    });
  }

  const executePreflight = async (
    overrideMappings?: EditableMapping[],
    validationOverride?: ValidationMode,
    opts?: {
      complianceAcknowledged?: boolean;
      schemaDriftAcknowledged?: boolean;
      fkRiskAcknowledged?: boolean;
      ddlChangesAcknowledged?: boolean;
      acknowledgmentReason?: string;
      runPopulationOrphanScan?: boolean;
      stayOnReview?: boolean;
    },
  ) => {
    const activeMappings = overrideMappings ?? columnMappings;
    const activeValidation = validationOverride ?? validationMode;
    const ackCompliance = opts?.complianceAcknowledged ?? complianceAcknowledged;
    const ackSchemaDrift = opts?.schemaDriftAcknowledged ?? schemaDriftAcknowledged;
    const ackFkRisk = opts?.fkRiskAcknowledged ?? fkRiskAcknowledged;
    const ackDdl = opts?.ddlChangesAcknowledged ?? ddlChangesAcknowledged;
    const ackActor = readSession()?.email || readSession()?.name || "";
    const ackReason = (opts?.acknowledgmentReason || "").trim()
      || standingAcknowledgmentReason({
        compliance: ackCompliance,
        schemaDrift: ackSchemaDrift,
        fkRisk: ackFkRisk,
        ddlChanges: ackDdl,
      });
    if (
      (opts?.complianceAcknowledged || opts?.schemaDriftAcknowledged || opts?.fkRiskAcknowledged
        || opts?.ddlChangesAcknowledged)
      && (!ackActor || ackActor.length < 2)
    ) {
      toast({
        title: "Sign in required for acknowledgment",
        message: "PII, schema-drift, and FK-risk acknowledgments need a signed-in operator identity.",
        tone: "warning",
      });
      return;
    }
    if (
      (opts?.complianceAcknowledged || opts?.schemaDriftAcknowledged || opts?.fkRiskAcknowledged
        || opts?.ddlChangesAcknowledged)
      && ackReason.trim().length < 8
    ) {
      toast({
        title: "Reason required",
        message: "Provide a clear acknowledgment reason before re-validating.",
        tone: "warning",
      });
      return;
    }
    const ackClaimed = Boolean(
      opts?.complianceAcknowledged
      || opts?.schemaDriftAcknowledged
      || opts?.fkRiskAcknowledged
      || opts?.ddlChangesAcknowledged,
    );
    // An attestation sticks only when the API says it recorded one. Claiming it
    // optimistically shows "PII approved" over a run that is still blocked.
    const commitAcknowledgments = (pf: PreflightResult | null) => {
      if (opts?.complianceAcknowledged) {
        const recorded = pf?.proof_bundle?.compliance?.acknowledged === true;
        setComplianceAcknowledged(recorded);
        toast(recorded
          ? {
            title: "PII approval recorded",
            message: pf?.proof_bundle?.transfer_decision?.decision === "approve"
              ? "Governance approval accepted — Run is unlocked."
              : "Governance approval accepted. Remaining blockers still hold Run.",
            tone: pf?.proof_bundle?.transfer_decision?.decision === "approve" ? "success" : "warning",
          }
          : {
            title: "PII approval not recorded",
            message: "The API did not return an acknowledged compliance record — Run stays locked.",
            tone: "error",
          });
      }
      if (opts?.schemaDriftAcknowledged) {
        const recorded = schemaDriftAckRecorded(pf);
        setSchemaDriftAcknowledged(recorded);
        toast(recorded
          ? {
            title: "Schema drift acknowledged",
            message: pf?.passed && pf.proof_bundle?.transfer_decision?.decision === "approve"
              ? "Existing mappings kept for this run. Run is unlocked."
              : "The attestation is recorded. Remaining blockers still hold Run.",
            tone: pf?.passed && pf.proof_bundle?.transfer_decision?.decision === "approve" ? "success" : "warning",
          }
          : {
            title: "Schema drift acknowledgment not recorded",
            message: "Validate did not accept the attestation — Run stays locked.",
            tone: "error",
          });
      }
      if (opts?.fkRiskAcknowledged) setFkRiskAcknowledged(Boolean(pf));
      if (opts?.ddlChangesAcknowledged) {
        const recorded = ddlApprovalRecorded(pf);
        setDdlChangesAcknowledged(recorded);
        toast(recorded
          ? {
            title: "Destination DDL approved",
            message: pf?.passed && pf.proof_bundle?.transfer_decision?.decision === "approve"
              ? "The run executes the disclosed statement before the first write."
              : "The approval is recorded. Remaining blockers still hold Run.",
            tone: pf?.passed && pf.proof_bundle?.transfer_decision?.decision === "approve" ? "success" : "warning",
          }
          : {
            title: "DDL approval not recorded",
            message: "Validate did not accept the approval — Run stays locked.",
            tone: "error",
          });
      }
    };
    const stampValidatedContract = (
      maps: EditableMapping[],
      pf: PreflightResult | null | undefined,
    ) => {
      const nextDrift = opts?.schemaDriftAcknowledged
        ? schemaDriftAckRecorded(pf)
        : schemaDriftAcknowledged;
      setValidatedContractKey(buildValidateContractKey(maps, {
        schemaDriftAcknowledged: nextDrift,
      }));
    };
    const threshold = confidenceThresholdForMode(activeValidation);
    const fileHold = sourceKind === "file" ? fileSourceIssueHold(parsed?.validation, activeValidation) : null;
    setFileIssueHold(fileHold);
    if (fileHold) {
      // Stay on Validate with the decision (QA browser 3): hold the rows out
      // under Balanced, or fix the file — never a silent jump back to Source.
      setStep(STEP_VALIDATE);
      return;
    }
    const pendingReview = activeMappings.filter((m) =>
      needsMappingReview(m, threshold),
    ).length;
    if (pendingReview > 0) {
      toast({
        title: "Review column mappings",
        message: `${pendingReview} column(s) need approval — edit names or click Approve in the column table.`,
        tone: "warning",
      });
      setStep(STEP_MAP);
      return;
    }
    if (!canRunPreflight || streamNeedsReview) {
      explainDestinationGap();
      return;
    }
    if (writeViaStaging && !writeViaStagingSupported) {
      toast({
        title: "Staging not supported",
        message: "Write via staging requires a SQL table destination. Turn it off in Advanced, or pick a SQL sink.",
        tone: "error",
      });
      return;
    }
    if (!routeSyncModes.some((m) => m.id === syncMode)) {
      toast({
        title: "Sync mode not supported",
        message: "This sync mode is not available for the current source and destination. Open Advanced and pick a supported mode.",
        tone: "error",
      });
      return;
    }
    setPreflighting(true);
    setValidateProgress(null);
    if (!opts?.stayOnReview) setStep(STEP_VALIDATE);
    setPreflight(null);
    setPreflightError("");
    dispatchPlanConflictNote({ kind: "validate-started" });
    setValidatedContractKey(null);
    // Resolved outside try so a transport catch can name the same count
    // the run already computed — `number | null` is the Studio estimate type.
    let rowCount = 0;
    try {
      let columns: string[] = [];
      let columnTypes: Record<string, string> = {};
      let mappings: { source: string; target: string; confidence: number; reason?: string }[] = [];
      let sampleRows: Record<string, unknown>[] | undefined;
      let estimatedBytes = file?.size ?? 0;

      if (sourceKind === "file") {
        if (!parsed) {
          toast({ title: "Analysis required", message: "Upload and parse a source file before preflight.", tone: "warning" });
          setStep(STEP_SOURCE);
          return;
        }
        if (!analysis && !columnMappings.length) {
          toast({ title: "Mapping required", message: "Map source columns to destination before preflight.", tone: "warning" });
          setStep(STEP_MAP);
          return;
        }
        columns = parsed.columns;
        columnTypes = parsed.schema || {};
        rowCount = parsed.row_count;
        sampleRows = (parsed.data ?? parsed.sample_data)?.slice(0, PREFLIGHT_SAMPLE_LIMIT);
        mappings = buildPreflightMappings(
          analysis?.columns ?? [],
          activeMappings.length ? activeMappings : columnMappings,
        );
      } else {
        if (!sourceConnector) {
          toast({
            title: "Source required",
            message: sourceKind === "cloud"
              ? "Select a cloud connector and object path."
              : "Select a source connector and table.",
            tone: "warning",
          });
          setStep(STEP_SOURCE);
          return;
        }

        // Prefer schema already loaded on Source/Map — re-analyze often returns
        // empty columns while message is the useless success token "supported".
        const cachedColumns =
          currentSourceColumns.length
            ? currentSourceColumns
            : (transferPlan?.source_columns?.length
              ? transferPlan.source_columns
              : (parsed?.columns?.length ? parsed.columns : []));
        const cachedSchema =
          Object.keys(currentSourceSchema).length
            ? currentSourceSchema
            : (transferPlan?.source_schema || parsed?.schema || {});

        if (cachedColumns.length > 0) {
          columns = cachedColumns;
          columnTypes = cachedSchema;
          rowCount = parsed?.row_count ?? sourceRowEstimate ?? 0;
          sampleRows = (parsed?.data ?? parsed?.sample_data)?.slice(0, PREFLIGHT_SAMPLE_LIMIT);
          mappings = buildPreflightMappings(
            analysis?.columns ?? cachedColumns.map((c) => ({
              column_name: c,
              inferred_type: cachedSchema[c] || "string",
              semantic_type: "unknown",
              confidence: 1,
              is_pii: false,
              compliance: [],
            })),
            activeMappings.length ? activeMappings : columnMappings,
          );
        } else {
          const routePlan = await analyzeDbTransfer({
            sourceConnectorId: sourceConnectorId,
            sourceFormat: sourceConnector.type,
            sourceDatabase: sourceConnector.database,
            sourceTable: sourceKind === "cloud"
              ? cloudPath || undefined
              : sourceConnector.type !== "mongodb" ? primarySourceStream || undefined : undefined,
            sourceCollection: sourceKind === "cloud"
              ? cloudPath || undefined
              : sourceConnector.type === "mongodb" ? primarySourceStream || undefined : undefined,
            destFormat: destType,
            destDatabase: targetDb,
            destTable: destType !== "mongodb" ? targetCollection : undefined,
            destCollection: destDriverType === "mongodb" ? targetCollection : undefined,
            destConnectorId: connectorId || undefined,
          });
          const nestedSource = (routePlan as { source?: { columns?: string[]; schema?: Record<string, string> } }).source;
          columns = routePlan.source_columns?.length
            ? routePlan.source_columns
            : (nestedSource?.columns ?? []);
          columnTypes = routePlan.source_schema && Object.keys(routePlan.source_schema).length
            ? routePlan.source_schema
            : (nestedSource?.schema ?? {});
          if (!columns.length) {
            toast({
              title: "Schema introspection failed",
              message: schemaIntrospectionFailureMessage(routePlan.message, primarySourceStream),
              tone: "error",
            });
            setStep(STEP_SOURCE);
            return;
          }
          const columnSamples = buildColumnSamples(columns, []);
          const dbAnalysis = await analyzeSchemaEnhanced(columnSamples);
          setAnalysis((prev) => prev ?? dbAnalysis);
          mappings = buildPreflightMappings(
            dbAnalysis.columns,
            activeMappings.length ? activeMappings : columnMappings,
          );
          setTransferPlan(routePlan);
        }
      }

      const planId = await ensurePersistedPlan(activeValidation);
      if (planId) {
        try {
          try {
            const synced = await syncTransferPlanMappings(planId, mappings, { baseVersion: planHeadRef.current });
            planHeadRef.current = headVersion(synced?.plan);
          } catch (syncErr) {
            if (!isPlanVersionConflict(syncErr)) throw syncErr;
            // The plan already holding exactly these mappings is no conflict
            // (resolved: carry on); otherwise stop and show the comparison.
            if (await openPlanConflict(planId, mappings, "validate") !== "resolved") {
              dispatchPlanConflictNote({
                kind: "conflict",
                note: "Validate did not run: this plan changed since you opened it. "
                  + "Compare your mappings with the latest revision to continue.",
              });
              return;
            }
          }
          // The plan transport must carry the attestation — a body-less call
          // cannot clear a PII/drift/FK gate, and Execute would stay locked.
          const pf = await preflightTransferPlan(
            planId,
            {
              compliance_acknowledged: ackCompliance,
              schema_drift_acknowledged: ackSchemaDrift,
              fk_risk_acknowledged: ackFkRisk,
              ddl_changes_acknowledged: ackDdl,
              acknowledgment_actor: ackActor,
              acknowledgment_reason: ackReason,
            },
            recipePayload(shapeSteps),
            setValidateProgress,
            recipeBindingWire(recipeBinding),
          );
          // The verdict is about the revision Validate read. Unless that is the
          // revision this page just saved, it is not about the mappings on
          // screen: no approval, no stamp — show the comparison instead.
          const checkedVersion = (pf as { mapping_version?: unknown }).mapping_version;
          let approval = approveDecision(checkedVersion, planHeadRef.current);
          /** Show the comparison; true when it resolved onto the checked revision after all. */
          const resolveApproveConflict = async (): Promise<boolean> => {
            const out = await approveAfterConflict(
              () => openPlanConflict(planId, mappings, "approve"),
              checkedVersion,
              () => planHeadRef.current,
            );
            if (out.kind === "approve") {
              approval = { approve: true, expectedVersion: out.expectedVersion };
              return true;
            }
            if (out.kind === "shown") {
              dispatchPlanConflictNote({
                kind: "conflict",
                note: "Validate checked a different mapping revision than the one on this page, so "
                  + "nothing was approved. Compare it with your mappings, then run Validate again.",
              });
            } else {
              notifyPlanConflict("Nothing was approved", out.message, "warning");
            }
            return false;
          };
          if (!approval.approve && !(await resolveApproveConflict())) return;
          // Never stamp plan approved on review-grade / soft-pass — Execute
          // unlock requires decision===approve (same bar as Validate rail).
          const decision = pf.proof_bundle?.transfer_decision?.decision;
          if (pf.passed && decision === "approve") {
            // Approve exactly the revision Validate checked (the API answers
            // 409 and approves nothing if another became active since).
            for (let attempt = 0; ; attempt += 1) {
              try {
                await approveTransferPlan(planId, undefined, { expectedVersion: approval.expectedVersion });
                break;
              } catch (approveErr) {
                if (!isPlanVersionConflict(approveErr)) throw approveErr;
                if (attempt > 0) {
                  notifyPlanConflict(
                    "Nothing was approved",
                    "The plan kept changing while Validate approved it. Run Validate again.",
                    "warning",
                  );
                  return;
                }
                if (!(await resolveApproveConflict())) return;
              }
            }
          }
          dispatchPlanConflictNote({ kind: "validate-succeeded" });
          setPreflight(pf);
          stampValidatedContract(activeMappings, pf as PreflightResult);
          commitAcknowledgments(pf as PreflightResult);
          if (ackClaimed) return;
          if (!pf.passed) {
            toast({
              title: "Validation incomplete",
              message: pf.blockers?.[0]?.message ?? `${pf.blockers?.length ?? 0} check(s) failed — use the fix actions below.`,
              tone: "warning",
            });
          } else {
            // Stay on Validate — never claim "Ready" on review-grade.
            toast({
              title: decision === "approve" ? "Validate passed" : "Validate needs review",
              message: decision === "approve"
                ? apiChecksPassedCopy(pf)
                : "Checks completed with review-grade decision — re-run or fix blockers before Run unlocks.",
              tone: decision === "approve" ? "success" : "warning",
            });
          }
          return;
        } catch (planErr) {
          if (!(sourceKind === "file" && destKindMode === "file_export" && parsed)) {
            throw planErr;
          }
        }
      }

      let pf: PreflightResult;
      try {
        pf = await runPreflight({
          columns,
          column_types: columnTypes,
          row_count: rowCount,
          mappings,
          dest_kind: destKindMode,
          connector_id: destKindMode === "database" && connectorId ? connectorId : undefined,
          source_connector_id: isConnectorSource ? sourceConnectorId || undefined : undefined,
          source_table: isConnectorSource
            ? (
              sourceKind === "cloud"
                ? (cloudPath.trim() || undefined)
                : sourceKind === "database" && sourceConnector?.type !== "mongodb"
                  && sourceReadMode === "table"
                  ? (sourceTable || undefined)
                  : undefined
            )
            : undefined,
          source_config: isConnectorSource && (sourceKind === "database" || sourceKind === "cloud")
            ? {
                type: sourceConnector?.type,
                db_type: sourceConnector?.type,
                source_read_mode: sourceReadMode,
                procedure_call: sourceReadMode === "procedure" ? procedureCall.trim() : undefined,
                source_query: sourceReadMode === "query" ? procedureCall.trim() : undefined,
                procedure_params: Object.keys(procedureParams).length ? procedureParams : undefined,
                extra: {
                  source_read_mode: sourceReadMode,
                  procedure_call: sourceReadMode === "procedure" ? procedureCall.trim() : "",
                  source_query: sourceReadMode === "query" ? procedureCall.trim() : "",
                  procedure_params: procedureParams,
                },
                // DW-D442: Validate a replayed schedule with its row filter, so the
                // approval names that filter and the schedule save is not refused.
                ...studioReplayFilterConfig(replayScheduleId ? replayRowFilter : undefined),
              }
            : undefined,
          source_collection: isConnectorSource && sourceKind === "database" && sourceConnector?.type === "mongodb"
            ? (sourceCollection || undefined)
            : undefined,
          // Always send driver type even with a saved connector — Validate must not
          // default db_type to postgresql and invent SQL DDL / fingerprint blocks.
          dest_type: destKindMode === "database"
            ? (destDriverType || destType || selectedDestConnector?.type || undefined)
            : undefined,
          dest_host: destKindMode === "database" && !connectorId ? destHost : undefined,
          dest_port: destKindMode === "database" && !connectorId ? destPort : undefined,
          dest_database: destKindMode === "database" && !connectorId ? targetDb : undefined,
          dest_username: destKindMode === "database" && !connectorId ? destUsername || undefined : undefined,
          dest_password: destKindMode === "database" && !connectorId ? destPassword || undefined : undefined,
          dest_connection_string: destKindMode === "database" && !connectorId ? destConnectionString || undefined : undefined,
          // Always send Studio schema — even with a saved connector. Omitting it
          // made Validate inspect public/default while Map/Execute used railway
          // (false create-new / "Projected CREATE · not dest-proven").
          dest_schema: destKindMode === "database"
            ? (foldSchemaForDriver(destDriverType || destType, destSchema) || undefined)
            : undefined,
          dest_warehouse: destKindMode === "database"
            && (destDriverType === "snowflake"
              || (destDriverType === "iceberg" && destIcebergCatalogMode === "rest"))
            ? destWarehouse || undefined
            : undefined,
          dest_auth_source: destKindMode === "database"
            ? (selectedDestConnector?.auth_source || undefined)
            : undefined,
          dest_auth_mode: destKindMode === "database"
            ? (selectedDestConnector?.auth_mode || undefined)
            : undefined,
          dest_auth_role: destKindMode === "database"
            ? (selectedDestConnector?.auth_role || undefined)
            : undefined,
          // Live dest schema — required so existing BOOLEAN columns are not invisible to DDL gates.
          dest_table: destKindMode === "database" && destDriverType !== "mongodb" && destDriverType !== "dynamodb"
            ? (targetCollection || undefined)
            : undefined,
          dest_collection: destKindMode === "database" && (destDriverType === "mongodb" || destDriverType === "dynamodb")
            ? (targetCollection || undefined)
            : undefined,
          destination_column_types:
            destKindMode === "database"
            && destTableExists === true
            && Object.keys(destSchemaMap).length
              ? destSchemaMap
              : undefined,
          // Validate must score the rows the write will carry: the run shapes on
          // the read, so a gate judging the raw source refuses values the
          // transform already removed.
          shape_recipe: recipePayload(shapeSteps),
          // The pinned Library recipe: Validate compiles this exact version
          // against the source columns, so a step on a column the source does
          // not have is refused here, not at Execute (D400).
          ...recipeBindingWire(recipeBinding),
          sample_rows: sampleRows,
          estimated_bytes: estimatedBytes,
          sync_mode: syncMode,
          delivery_guarantee: studioDeliveryGuarantee({
            syncMode,
            deliveryGuarantee,
            allowAppendOnly,
            callableSource: sourceReadMode === "procedure" || sourceReadMode === "query",
          }),
          dest_extra: {
            allow_append_only: allowAppendOnly,
            ...foreignKeysDestExtra(foreignKeysMode),
            ...duplicateRowsDestExtra(duplicateRowsMode, syncMode),
            ...(destWriteMode === "procedure"
              ? {
                  dest_write_mode: "procedure",
                  dest_procedure_call: destProcedureCall.trim(),
                  ...(Object.keys(destProcedureParamMap).length
                    ? { dest_procedure_param_map: destProcedureParamMap }
                    : {}),
                  ...(Object.keys(destProcedureParams).length
                    ? { dest_procedure_params: destProcedureParams }
                    : {}),
                }
              : destWriteMode === "query"
                ? {
                    dest_write_mode: "query",
                    dest_query_sql: destQuerySql.trim(),
                    ...(Object.keys(destProcedureParamMap).length
                      ? { dest_procedure_param_map: destProcedureParamMap }
                      : {}),
                    ...(Object.keys(destProcedureParams).length
                      ? { dest_procedure_params: destProcedureParams }
                      : {}),
                  }
                : {}),
            ...(destDriverType === "iceberg"
              ? icebergDestExtra(destIcebergCatalogMode, destWarehouse)
              : {}),
          },
          schema_policy: schemaPolicy,
          validation_mode: validationOverride ?? validationMode,
          date_locale: dateLocale,
          number_locale: numberLocale,
          backfill_new_fields: backfillNewFields,
          stream_contracts: streamContracts,
          compliance_acknowledged: ackCompliance,
          schema_drift_acknowledged: ackSchemaDrift,
          fk_risk_acknowledged: ackFkRisk,
          ddl_changes_acknowledged: ackDdl,
          run_population_orphan_scan: resolvePopulationOrphanScanFlag(
            opts?.runPopulationOrphanScan,
            runPopulationOrphanScan,
          ),
          acknowledgment_actor: ackActor || undefined,
          acknowledgment_reason: ackReason || undefined,
          write_via_staging: writeViaStaging,
          priority_column: priorityColumn || undefined,
          priority_direction: priorityColumn ? priorityDirection : undefined,
          row_limit: rowLimit > 0 ? rowLimit : undefined,
          source_kind: sourceKind,
          source_type: resolveDriverType(sourceConnector?.type || "") || undefined,
          ...(parsed?.file_id ? { source_file_id: parsed.file_id } : {}),
        });
      } catch (apiErr) {
        // P1-16: a server answer (500, 422…) is a failure to show with Retry,
        // never replaced by browser-only gates. The local preview runs only in
        // development when no API answered at all (UI-only preview).
        if (sourceKind === "file" && destKindMode === "file_export" && parsed && localPreflightFallbackAllowed(apiErr)) {
          pf = runLocalPreflight({
            columns,
            rowCount,
            mappings: activeMappings.length ? activeMappings : columnMappings,
            sampleRows,
            confidenceThreshold: threshold,
            destKind: destKindMode,
            sourceReadMode,
            destWriteMode,
            syncMode,
            numberLocale,
            dateLocale,
          });
          toast({
            title: "Validated locally",
            message: "Server preflight timed out — browser preview gates passed for file export. Re-run Validate when the API responds. Data rules still apply before write.",
            tone: "warning",
          });
        } else {
          throw apiErr;
        }
      }
      setPreflight(pf);
      commitAcknowledgments(isApiPreflight(pf) ? pf : null);
      // Echo Kernel stamps + signed Risk Contracts from Validate onto Map.
      // Contract key MUST use post-hydrate mappings or Run stays locked /
      // invalidation clears a green preflight when destType stamps change.
      let hydrateMaps = activeMappings;
      if (
        (Array.isArray(pf.stamped_mappings) && pf.stamped_mappings.length)
        || (Array.isArray(pf.signed_mappings) && pf.signed_mappings.length)
      ) {
        hydrateMaps = mergeSignedRiskContracts(
          mergeStampedTargetTypes(activeMappings, pf.stamped_mappings),
          pf.signed_mappings,
        );
        setColumnMappings(hydrateMaps);
      }
      stampValidatedContract(hydrateMaps, pf);
      if (ackClaimed) return;
      if (!pf.passed) {
        toast({
          title: "Validation incomplete",
          message: pf.blockers[0]?.message ?? `${pf.blockers.length} check(s) failed — use the fix actions below.`,
          tone: "warning",
        });
      } else {
        const isLocal = !isApiPreflight(pf);
        const decision = pf.proof_bundle?.transfer_decision?.decision;
        if (isLocal || decision === "review") {
          toast({
            title: isLocal ? "Validated locally" : "Validate needs review",
            message: isLocal
              ? "Browser preview gates only — re-run Validate when the API responds. Run stays locked until API approve."
              : "API returned review-grade — fix blockers or acknowledge policy, then re-run before Run.",
            tone: "warning",
          });
        } else {
          toast({
            title: "Validate passed",
            message: apiChecksPassedCopy(pf),
            tone: "success",
          });
        }
      }
    } catch (e) {
      if (sourceKind === "file" && destKindMode === "file_export" && parsed && localPreflightFallbackAllowed(e)) {
        const threshold = confidenceThresholdForMode(validationOverride ?? validationMode);
        const pf = runLocalPreflight({
          columns: parsed.columns,
          rowCount: parsed.row_count,
          mappings: overrideMappings ?? columnMappings,
          sampleRows: (parsed.data ?? parsed.sample_data)?.slice(0, PREFLIGHT_SAMPLE_LIMIT),
          confidenceThreshold: threshold,
          destKind: destKindMode,
          sourceReadMode,
          destWriteMode,
          syncMode,
          numberLocale,
          dateLocale,
        });
        setPreflight(pf);
        stampValidatedContract(activeMappings, pf);
        if (pf.passed) {
          toast({
            title: "Validated locally",
            message: "Server preflight timed out — browser preview gates passed. Re-run Validate when the API responds. Data rules still apply before write.",
            tone: "warning",
          });
        } else {
          toast({
            title: "Validation incomplete",
            message: pf.blockers[0]?.message ?? "Local validation failed.",
            tone: "warning",
          });
        }
      } else {
        const raw = e instanceof Error ? e.message : "Validation could not complete.";
        const message = validateTransportMessage(
          raw,
          rowCount > 0 ? rowCount : sourceRowEstimate,
        );
        setPreflightError(message);
        toast({
          title: isTransportFailure(raw) ? "Validate timed out" : "Validate could not run",
          message,
          tone: "error",
        });
        console.error(e);
      }
    } finally {
      setPreflighting(false);
    }
  };

  const primaryFix = useMemo(() => {
    // G6: the destination already stores these keys. Duplicate rows (Advanced)
    // owns that choice; it is not a source-identity fix.
    if (pendingDdlApproval(preflight) && !ddlChangesAcknowledged) {
      return { onPrimaryFix: approveDisclosedDdl, primaryFixLabel: "Approve destination DDL" };
    }
    if (appendKeyCollisionBlocked(preflight)) {
      return { onPrimaryFix: openIdentitySettings, primaryFixLabel: "Choose duplicate rows" };
    }
    if (duplicateKeyRoot) {
      return {
        onPrimaryFix: openIdentitySettings,
        primaryFixLabel: duplicateKeyRoot.primaryKey
          ? `Fix identity (${duplicateKeyRoot.primaryKey})`
          : "Fix identity / sync mode",
      };
    }
    if (!preflight) return { onPrimaryFix: undefined, primaryFixLabel: undefined };
    // G24: the recovery form in Suggested fixes owns the decision; Map cannot fix a dropped or edited destination.
    if (preflight.blockers.some((b) => b.id === CONTINUITY_GATE_ID)) {
      return { onPrimaryFix: undefined, primaryFixLabel: undefined };
    }
    const firstBlocker = buildDisplayBlockers(preflight, syncMode)[0];
    const blockerBlob = `${firstBlocker?.message || ""} ${firstBlocker?.impact || ""} ${JSON.stringify(firstBlocker?.source?.details || {})}`;
    // Encoding beats generic gate-rulebook review_mappings so rail matches dashboard.
    // Never match bare "encoding" — column names like encoding_id must stay on Map.
    if (isEncodingIntegritySignal(blockerBlob)) {
      return {
        onPrimaryFix: () => setBadDataFixOpen(true),
        primaryFixLabel: "Fix bad data…",
      };
    }
    const applyPromoted = (promoted: PromotedPrimaryFix) => {
      switch (promoted.destination) {
        case "map":
          return { onPrimaryFix: () => setStep(STEP_MAP), primaryFixLabel: promoted.label };
        case "connectors":
          return {
            onPrimaryFix: () => { window.location.hash = "#/connectors"; },
            primaryFixLabel: promoted.label,
          };
        case "ack_drift":
          return {
            onPrimaryFix: () => {
              toast({
                title: "Submitting schema-drift acknowledgment",
                message: "Re-running Validate — existing mappings kept for this run (exception recorded).",
                tone: "info",
              });
              void executePreflight(undefined, undefined, {
                schemaDriftAcknowledged: true,
                acknowledgmentReason: "Keep existing mappings for this run; ignore new/changed columns",
              });
            },
            primaryFixLabel: promoted.label,
          };
        case "ack_pii":
          return {
            onPrimaryFix: () => {
              toast({
                title: "Submitting PII approval",
                message: "Re-running Validate with governance approval for detected PII fields.",
                tone: "info",
              });
              void executePreflight(undefined, undefined, {
                complianceAcknowledged: true,
                acknowledgmentReason: "Governance policy allows moving detected PII for this transfer",
              });
            },
            primaryFixLabel: promoted.label,
          };
        case "ack_ddl":
          return { onPrimaryFix: approveDisclosedDdl, primaryFixLabel: promoted.label };
        case "ack_fk":
          return {
            onPrimaryFix: () => {
              toast({
                title: "Submitting FK-risk acknowledgment",
                message: "Re-running Validate — FK mapping risk accepted for this run (RI not proven).",
                tone: "info",
              });
              void executePreflight(undefined, undefined, {
                fkRiskAcknowledged: true,
                acknowledgmentReason: "Accept destination FK mapping risk for this run; population orphans not proven",
              });
            },
            primaryFixLabel: promoted.label,
          };
        default:
          return { onPrimaryFix: undefined, primaryFixLabel: undefined };
      }
    };

    const g15Cta = destExistsPrimaryCta(shapeContractFromPreflight(preflight));
    const ranked = rankAndDedupeSuggestedActions(firstBlocker?.suggested_actions);
    const widens = createNewFitWidenActions(preflight);
    if (widens.length > 0) {
      return {
        onPrimaryFix: () => applyCreateNewTypeWidens(widens),
        primaryFixLabel: createNewFitWidenLabel(widens),
      };
    }
    const action = ranked[0]
      || (g15Cta
        ? { kind: g15Cta.kind, label: g15Cta.label, column: g15Cta.column }
        : undefined);
    if (!action) return applyPromoted(promoteBlockedPrimaryFix(firstBlocker, preflight?.gates));

    switch (action.kind) {
      case "review_mappings":
      case "change_target_type":
      case "add_transform":
      case "map_column": {
        const details = firstBlocker?.source?.details ?? null;
        const label = schemaDriftRequiresRemap(details)
          ? "Open Map to fix breaking change"
          : action.label;
        return { onPrimaryFix: () => setStep(STEP_MAP), primaryFixLabel: label };
      }
      case "confirm_or_remap":
        return {
          onPrimaryFix: () => {
            void confirmFalseFriendsAndRevalidate(action.column ? [action.column] : undefined);
          },
          primaryFixLabel: action.label || "Confirm this pair",
        };
      case "confirm_add":
        return {
          onPrimaryFix: () => {
            if (action.column) setMapFocusSource(action.column);
            setStep(STEP_MAP);
          },
          primaryFixLabel: action.label,
        };
      case "reload_dest_schema":
        return {
          onPrimaryFix: () => { void loadDestinationSchema(); },
          primaryFixLabel: action.label,
        };
      case "continue_validate":
        return {
          onPrimaryFix: () => { void executePreflight(); },
          primaryFixLabel: action.label,
        };
      case "normalize_control_chars":
      case "open_bad_data_fix":
        return {
          onPrimaryFix: () => setBadDataFixOpen(true),
          primaryFixLabel: "Fix bad data…",
        };
      case "rerun_mapping":
        return {
          onPrimaryFix: () => {
            setStep(STEP_MAP);
            toast({
              title: "Opened Map",
              message: "Re-run mapping to accept schema changes, then return to Validate.",
              tone: "info",
            });
          },
          primaryFixLabel: action.label,
        };
      case "quarantine_and_rerun":
        // Never offer Quarantine as the primary Fix when identity duplicates
        // are in the gate text — Strip/balanced cannot make Execute safe.
        if (
          /duplicate (primary )?key|keys repeat|identity-key|source probe/i.test(blockerBlob)
        ) {
          return {
            onPrimaryFix: openIdentitySettings,
            primaryFixLabel: "Fix identity / sync mode",
          };
        }
        return {
          onPrimaryFix: () => setBadDataFixOpen(true),
          primaryFixLabel: "Fix bad data…",
        };
      case "open_advanced":
        return {
          onPrimaryFix: openIdentitySettings,
          primaryFixLabel: action.label || "Open Advanced — set snapshot mode",
        };
      case "check_connection":
        return {
          onPrimaryFix: () => {
            window.location.hash = "#/connectors";
          },
          primaryFixLabel: "Fix connector credentials",
        };
      case "fix_source_keys":
        return { onPrimaryFix: openIdentitySettings, primaryFixLabel: action.label };
      case "run_population_orphan_scan": {
        const plan = planFkOrphanSuggestedAction({ kind: action.kind, column: action.column });
        return {
          onPrimaryFix: () => {
            if (!plan) return;
            setRunPopulationOrphanScan(true);
            toast({
              title: plan.toastTitle,
              message: plan.toastMessage,
              tone: plan.toastTone,
            });
            void executePreflight(undefined, undefined, { runPopulationOrphanScan: true });
          },
          primaryFixLabel: action.label,
        };
      }
      case "fix_orphans": {
        const plan = planFkOrphanSuggestedAction({ kind: action.kind, column: action.column });
        return {
          onPrimaryFix: () => {
            if (!plan) return;
            if (plan.focusSource) setMapFocusSource(plan.focusSource);
            if (plan.goToMap) setStep(STEP_MAP);
            toast({
              title: plan.toastTitle,
              message: plan.toastMessage,
              tone: plan.toastTone,
            });
          },
          primaryFixLabel: action.label,
        };
      }
      default:
        return applyPromoted(promoteBlockedPrimaryFix(firstBlocker, preflight?.gates));
    }
  }, [duplicateKeyRoot, openIdentitySettings, preflight, syncMode, toast, columnMappings, ddlChangesAcknowledged]);

  const executeTransfer = async () => {
    if (!jobRun.allowed) {
      toast({ title: "No write permission", message: jobRun.reason, tone: "warning" });
      return;
    }
    const needsDbTarget = destKindMode === "database";
    if (sourceKind === "file" && !file && !parsed?.file_id) {
      toast({ title: "Source file required", message: "Upload a file before executing.", tone: "warning" });
      setStep(STEP_SOURCE);
      return;
    }
    if (isConnectorSource && !sourceConnectorId) {
      toast({ title: "Source connector required", message: "Select a source connector before executing.", tone: "warning" });
      setStep(STEP_SOURCE);
      return;
    }
    if (needsDbTarget && (!targetDb || !targetCollection)) {
      toast({ title: "Destination required", message: "Enter the target database and table or collection.", tone: "warning" });
      setStep(STEP_DESTINATION);
      return;
    }
    const decision = preflight?.proof_bundle?.transfer_decision?.decision;
    // No run id is not an API run: an unidentifiable verdict never unlocks Execute.
    const localPf = !isApiPreflight(preflight);
    if (!preflight?.passed || decision !== "approve" || localPf) {
      toast({
        title: localPf || decision === "review" ? "API Validate required" : "Preflight required",
        message: localPf || decision === "review"
          ? "Browser/local or review-grade results cannot unlock Run. Re-run Validate until API decision is approve."
          : "Run and pass API preflight gates (decision: approve) before writing.",
        tone: "warning",
      });
      setStep(STEP_VALIDATE);
      return;
    }
    const executeFileHold = sourceKind === "file" ? fileSourceIssueHold(parsed?.validation, validationMode) : null;
    if (executeFileHold) {
      setFileIssueHold(executeFileHold);
      setStep(STEP_VALIDATE);
      return;
    }

    if (replayScheduleId && isConnectorSource && destKindMode === "database") {
      // The schedule replays the contract this run executes — persist it first.
      const persisted = await handleScheduleRoute({ quiet: true });
      if (!persisted) return;
    }

    const enforcePreflight = true;
    const approvedDecisionArtifactHash = String(
      preflight?.proof_bundle?.decision_artifact_hash
        || preflight?.proof_bundle?.decision_artifact?.content_hash
        || "",
    ).trim();
    // Map→DDL fingerprint Validate stamped over these same Map rows. Execute
    // checks the operator contract against it instead of re-deriving its own.
    const approvedDdlIdentityHash = String(
      preflight?.proof_bundle?.ddl_identity?.ddl_identity_hash || "",
    ).trim();
    if (contractBlockReason) {
      toast({
        title: "Signed contract required",
        message: contractBlockReason,
        tone: "warning",
      });
      return;
    }
    if (
      enforcePreflight
      && (!approvedDecisionArtifactHash || approvedDecisionArtifactHash.length !== 64)
    ) {
      toast({
        title: "Re-run Validate",
        message:
          "Run requires the Decision Artifact hash from Validate. "
          + "Run Validate again before starting the transfer.",
        tone: "warning",
      });
      return;
    }

    setTransferring(true);
    setStep(STEP_RUN);
    setActiveJobId(null);
    setResult(null);
    setTransferLaunch(null);
    setExecutedRouteKey(currentDestRouteKey);
    setRunStartupProgress(stagePercent(1, RUN_LAUNCH_STAGES.length));
    setRunStartupPhase(RUN_LAUNCH_STAGES[0]);
    // Prefer Validate-echoed Kernel stamps + signed contracts over Map drafts.
    const mappingsForExecute = mergeSignedRiskContracts(
      mergeStampedTargetTypes(columnMappings, preflight?.stamped_mappings),
      preflight?.signed_mappings,
    );
    const transferMappings = mappingsForExecute.length
      ? buildPreflightMappings(analysis?.columns ?? [], mappingsForExecute)
      : analysis
        ? buildPreflightMappings(analysis.columns)
        : undefined;
    try {
      // Belt-and-suspenders: sync Studio mappings onto the plan before Run so
      // an empty draft (Map race) cannot block a green Validate with "no mappings".
      let runPlanId = persistedPlanId ?? undefined;
      // A sync that failed for another reason: the backend's merge_plan_into_run
      // may still store these mappings; adopt that head afterwards if so.
      let unsyncedPlanId: string | null = null;
      const syncForRun = async (planId: string, rows: NonNullable<typeof transferMappings>) => {
        try {
          const synced = await syncTransferPlanMappings(planId, rows, { baseVersion: planHeadRef.current });
          planHeadRef.current = headVersion(synced?.plan);
        } catch (syncErr) {
          if (!isPlanVersionConflict(syncErr)) {
            unsyncedPlanId = planId;  // still send mappings_json; the backend recovers
            return;
          }
          // Someone saved this plan since it was loaded: never run a version the
          // user has not seen. Run only if the plan already holds these mappings.
          if (await openPlanConflict(planId, rows, "execute") !== "resolved") throw syncErr;
        }
      };
      if (runPlanId && transferMappings?.length) {
        await syncForRun(runPlanId, transferMappings);
      } else if (!runPlanId && transferMappings?.length) {
        const created = await ensurePersistedPlan();
        if (created) {
          await syncForRun(created, transferMappings);
          runPlanId = created;
        }
      }
      setRunStartupProgress(stagePercent(2, RUN_LAUNCH_STAGES.length));
      setRunStartupPhase(RUN_LAUNCH_STAGES[1]);
      const data = await runUniversalTransfer({
        file: sourceKind === "file" ? file ?? undefined : undefined,
        sourceKind: sourceKind === "cloud" ? "database" : sourceKind,
        sourceFormat: sourceConnector?.type,
        sourceConnectorId: isConnectorSource ? sourceConnectorId || undefined : undefined,
        sourceDatabase: sourceConnector?.database,
        sourceTable: sourceKind === "cloud"
          ? cloudPath || undefined
          : sourceConnector?.type !== "mongodb" ? primarySourceStream || undefined : undefined,
        sourceCollection: sourceKind === "cloud"
          ? cloudPath || undefined
          : sourceConnector?.type === "mongodb" ? primarySourceStream || undefined : undefined,
        sourceAuthSource: sourceConnector?.auth_source,
        destKind: destKindMode,
        destFormat: destKindMode === "file_export" ? exportFormat : destType,
        destDatabase: targetDb,
        // A file export carries only format/folder/path — never the database
        // destination's connector, table or credentials left in state.
        ...(destKindMode === "database" ? {
          destSchema: destSchema || (destDriverType === "snowflake" ? "PUBLIC" : undefined),
          destTable: destType !== "mongodb" ? targetCollection : undefined,
          destCollection: destDriverType === "mongodb" ? targetCollection : targetCollection,
          destConnectorId: connectorId || undefined,
          destHost: !connectorId ? destHost : undefined,
          destPort: !connectorId ? destPort : undefined,
          destUsername: !connectorId ? destUsername || undefined : undefined,
          destPassword: !connectorId ? destPassword || undefined : undefined,
          destConnectionString: !connectorId ? destConnectionString || undefined : undefined,
        } : {}),
        destOutputPath: destKindMode === "file_export" ? destOutputPath || undefined : undefined,
        destWarehouse:
          destDriverType === "snowflake"
          || (destDriverType === "iceberg" && destIcebergCatalogMode === "rest")
            ? destWarehouse
            : undefined,
        destAuthSource: selectedDestConnector?.auth_source,
        skipPreflight: !enforcePreflight,
        mappings: transferMappings,
        syncMode,
        schemaPolicy,
        validationMode,
        deliveryGuarantee: studioDeliveryGuarantee({
          syncMode,
          deliveryGuarantee,
          allowAppendOnly,
          callableSource: sourceReadMode === "procedure" || sourceReadMode === "query",
        }),
        dateLocale,
        numberLocale,
        backfillNewFields,
        writeViaStaging,
        enableOcr,
        readOptions: sourceKind === "file" ? readOptions : undefined,
        shapeRecipe: recipePayload(shapeSteps),
        approvedShapeRecipeHash: shapeIdentity?.hash || undefined,
        // The replayed schedule's row filter, as Validate read with it (DW-D442).
        sourceFilter: studioReplayExecuteFilter(replayScheduleId ? replayRowFilter : undefined),
        ...(recipeBinding ? {
          transformRecipeId: recipeBinding.recipe_id,
          transformRecipeVersion: recipeBinding.version,
          transformRecipeVersionMode: recipeBinding.version_mode,
          transformRecipeParams: recipeBinding.params,
        } : {}),
        sourceExtra: (() => {
          const extra: Record<string, unknown> = {
            ...(sourceKind === "database"
              ? callableSourceExtra(sourceReadMode, procedureCall, procedureParams) || {}
              : {}),
            ...(parsed?.file_id ? { file_id: parsed.file_id } : {}),
            ...(replayJournal
              ? { journal_id: replayJournal.journal_id, ...(replayJournal.stream ? { journal_stream: replayJournal.stream } : {}) }
              : {}),
          };
          if (captureJournal && !captureJournalBlockedReason) extra.journal_capture = true;
          if (syncMode === "cdc") {
            if (multiSubnetFailover) extra.multi_subnet_failover = true;
            const sqlServerCdc = [
              "sqlserver",
              "mssql",
              "azure_sql_database",
              "microsoft_sql_server",
              "amazon_rds_sql_server",
            ].includes(resolveDriverType(sourceConnector?.type || ""));
            if (sqlServerCdc && cdcRowFilter && cdcRowFilter !== "all") {
              extra.cdc_row_filter = cdcRowFilter;
            }
          }
          return Object.keys(extra).length ? extra : undefined;
        })(),
        destExtra: (() => {
          const extra: Record<string, unknown> = destKindMode === "file_export"
            ? fileExportOptions.destExtra(exportFormat)
            : fileExportOptions.objectStoreExtra({ type: destDriverType, objectName: targetCollection });
          const provenExists = destTableExists ?? destTableExistsRef.current;
          if (provenExists !== null && provenExists !== undefined) {
            extra.table_exists = provenExists;
          }
          if (provenExists === true && Object.keys(destSchemaMap).length) {
            // Live DDL must ride multipart dest_extra — form fields alone omit it.
            extra.schema_types = destSchemaMap;
          }
          if (syncMode === "cdc" && allowAppendOnly) {
            extra.allow_append_only = true;
          }
          Object.assign(extra, foreignKeysDestExtra(foreignKeysMode));
          Object.assign(extra, duplicateRowsDestExtra(duplicateRowsMode, syncMode));
          if (destWriteMode === "procedure") {
            extra.dest_write_mode = "procedure";
            extra.dest_procedure_call = destProcedureCall.trim();
            if (Object.keys(destProcedureParamMap).length) {
              extra.dest_procedure_param_map = { ...destProcedureParamMap };
            }
            if (Object.keys(destProcedureParams).length) {
              extra.dest_procedure_params = { ...destProcedureParams };
            }
          }
          if (destWriteMode === "query") {
            extra.dest_write_mode = "query";
            extra.dest_query_sql = destQuerySql.trim();
            if (Object.keys(destProcedureParamMap).length) {
              extra.dest_procedure_param_map = { ...destProcedureParamMap };
            }
            if (Object.keys(destProcedureParams).length) {
              extra.dest_procedure_params = { ...destProcedureParams };
            }
          }
          if (destProcedureBefore.trim()) extra.dest_procedure_before = destProcedureBefore.trim();
          if (destProcedureAfter.trim()) extra.dest_procedure_after = destProcedureAfter.trim();
          if (destDriverType === "iceberg") {
            Object.assign(extra, icebergDestExtra(destIcebergCatalogMode, destWarehouse));
          }
          const isVectorDestRun =
            destDriverType === "pgvector" ||
            destDriverType === "qdrant" ||
            destDriverType === "weaviate" ||
            destDriverType === "pinecone" ||
            destDriverType === "milvus";
          if (isVectorDestRun) {
            if (vectorContentColumn) extra.content_column = vectorContentColumn;
            if (vectorEmbeddingColumn) extra.embedding_column = vectorEmbeddingColumn;
            const meta = vectorMetadataColumns
              .split(",")
              .map((s) => s.trim())
              .filter(Boolean);
            if (meta.length) extra.metadata_columns = meta;
            const excludePii = vectorExcludePiiColumns
              .split(",")
              .map((s) => s.trim())
              .filter(Boolean);
            if (excludePii.length) extra.exclude_pii_columns = excludePii;
            if (vectorEmbeddingModel) extra.embedding_model = vectorEmbeddingModel;
            if (vectorEmbeddingApiKey) {
              extra.embedding_api_key = vectorEmbeddingApiKey;
              setVectorEmbeddingApiKey("");
            }
            if (vectorEmbeddingBaseUrl) extra.embedding_base_url = vectorEmbeddingBaseUrl;
            if (vectorEmbeddingEndpoint) extra.embedding_endpoint = vectorEmbeddingEndpoint;
            extra.chunk_size = vectorChunkSize;
            extra.chunk_overlap = vectorChunkOverlap;
            extra.chunk_strategy = vectorChunkStrategy;
            extra.chunk_unit = vectorChunkUnit;
            if (vectorTextTemplate) extra.text_template = vectorTextTemplate;
            extra.vector_skip_unchanged = vectorSkipUnchanged;
            if (destDriverType === "pgvector") {
              extra.vector_index = vectorIndex;
              extra.vector_storage = vectorStorage;
            }
            extra.durable_embedding_cache = vectorDurableCache;
          }
          return Object.keys(extra).length ? extra : undefined;
        })(),
        streamContracts,
        planId: runPlanId,
        witnessSessionId,
        priorityColumn: priorityColumn || undefined,
        priorityDirection,
        limit: rowLimit > 0 ? rowLimit : undefined,
        complianceAcknowledged,
        schemaDriftAcknowledged,
        fkRiskAcknowledged,
        ddlChangesAcknowledged,
        acknowledgmentActor: readSession()?.email || readSession()?.name || undefined,
        acknowledgmentReason: standingAcknowledgmentReason({
          compliance: complianceAcknowledged,
          schemaDrift: schemaDriftAcknowledged,
          fkRisk: fkRiskAcknowledged,
          ddlChanges: ddlChangesAcknowledged,
        }) || undefined,
        approvedDecisionArtifactHash: approvedDecisionArtifactHash || undefined,
        approvedDdlIdentityHash: approvedDdlIdentityHash || undefined,
        contractId: boundContractId.trim() || undefined,
        requireSignedContract: Boolean(boundContractId.trim() && requireSignedContract),
        requireReversibility,
        decisionArtifact:
          preflight?.proof_bundle?.decision_artifact
          && typeof preflight.proof_bundle.decision_artifact === "object"
            ? (preflight.proof_bundle.decision_artifact as Record<string, unknown>)
            : undefined,
      });
      if (unsyncedPlanId && transferMappings?.length) {
        // The run may have stored these mappings on the plan (backend
        // recovery): adopt that head, so this page's next save is not
        // refused as a conflict with its own write.
        void adoptHeadIfOurs(unsyncedPlanId, transferMappings);
      }
      setRunStartupProgress(stagePercent(3, RUN_LAUNCH_STAGES.length));
      setRunStartupPhase(RUN_LAUNCH_STAGES[3]);
      // A double-click / retry that hit an already-running equivalent transfer.
      // Open the live job instead of starting a second writer against the same table.
      if (
        (data as { duplicate?: boolean }).duplicate
        && (data as { existing_job_id?: string }).existing_job_id
      ) {
        const existingId = String((data as { existing_job_id: string }).existing_job_id);
        const existingStatus = String(
          (data as { existing_status?: string }).existing_status || "in progress",
        );
        setRunStartupProgress(100);
        setActiveJobId(existingId);
        setTransferring(false);
        toast({
          title: "Transfer already running",
          message: `Opened the ${existingStatus} job instead of starting a second writer.`,
          tone: "warning",
        });
        return;
      }
      if (data.job_id && (data as { async?: boolean }).async) {
        setRunStartupProgress(100);
        setActiveJobId(data.job_id);
        setTransferLaunch({
          jobId: data.job_id,
          rows: Number(sourceRowEstimate ?? parsed?.row_count ?? 0),
          verdict: preflight,
        });
        setTransferring(false);
        toast({
          title: "Transfer started",
          message: "Live theater is now tracking throughput, phases, and reconciliation in real time.",
          tone: "success",
        });
        return;
      }
      setResult(data);
      setRunStartupProgress(100);
      setStep(STEP_RUN);
      if (data.success) announceTransferComplete(data.job_id, { status: "completed", reconciliation: data.reconciliation });
    } catch (transferErr) {
      if (isPlanVersionConflict(transferErr)) {
        // The plan changed since this page loaded it: nothing ran. The
        // comparison dialog is open; the edits stay on screen.
        setTransferring(false);
        return;
      }
      if (
        sourceKind === "file"
        && destKindMode === "file_export"
        && parsed
        && columnMappings.length > 0
      ) {
        const rows = parsed.data ?? parsed.sample_data ?? [];
        const localResult = runLocalFileExport({
          sourceFilename: sourceFileName ?? "export",
          rows,
          mappings: columnMappings,
          format: exportFormat,
          outputBasename: targetCollection || undefined,
          numberLocale,
          formulaProtection: exportFormulaProtection,
          tsvNull: tsvNullMarker,
        });
        setResult(localResult);
        setRunStartupProgress(100);
        setStep(STEP_RUN);
        // Local export has no server job — skip onTransferComplete (that toast
        // says "Gate-8 proof stays on Job Theater" and would double with this one).
        toast({
          title: "Exported locally",
          message: `${localResult.records_transferred?.toLocaleString() ?? 0} rows saved — start the API for governed Job Theater proof.`,
          tone: "success",
        });
      } else {
        setResult({ success: false, error: transferErr instanceof Error ? transferErr.message : "Transfer failed" });
        toast({ title: "Transfer failed", message: "See details below or check Job Theater.", tone: "error" });
      }
    }
    setTransferring(false);
  };

  const openJobTheater = () => {
    if (!transferLaunch) return;
    setActiveJobId(transferLaunch.jobId);
    setTransferLaunch(null);
    setStep(STEP_RUN);
  };

  const handleJobComplete = (job: JobProgress) => {
    // Keep Theater mounted so Gate-8 stays on the operator path.
    // Leave via leaveTheaterToValidate / leaveTheaterToMap / onNewTransfer.
    if (!keepTheaterMountedOnStatus(job.status)) {
      setActiveJobId(null);
    }
    setTransferring(false);
    const success = isJobSuccess(job.status);
    const ds = (job.destination_summary ?? {}) as NonNullable<TransferResult["destination_summary"]>;
    const rps = job.records_per_second ?? ds.records_per_second;
    setResult({
      success,
      records_transferred: job.records_processed,
      records_per_second: rps,
      error: job.error,
      job_id: job._id,
      destination: {
        database: job.destination_database,
        collection: job.destination_collection,
      },
      destination_summary: {
        ...ds,
        rejected_rows: job.rejected_rows ?? ds.rejected_rows,
        coerced_null_rows: job.coerced_null_rows ?? ds.coerced_null_rows,
        rejected_details: job.rejected_details ?? ds.rejected_details,
        records_per_second: rps ?? ds.records_per_second,
        load_history_report:
          ds.load_history_report
          ?? job.load_history_report,
      },
      reconciliation: job.reconciliation,
      row_accounting: job.row_accounting,
      explanation: job.explanation,
      mapping_proof: job.mapping_proof,
      ddl_executed: job.ddl_executed ?? job.ddl_log,
      // The server stamps its lines in UTC; the session copy is already local.
      event_log: job.event_log?.length
        ? localizeServerEventLog(job.event_log)
        : (job._id ? readJobEventLog(job._id) : undefined),
      cdc_lag_seconds: job.cdc_lag_seconds,
      cdc_plugin: job.cdc_plugin,
      cdc_delivery: job.cdc_delivery,
      cdc_row_filter: job.cdc_row_filter,
      cdc_shared_reader: job.cdc_shared_reader,
      snapshot_mode: job.snapshot_mode,
      snapshot_plan: job.snapshot_plan,
      watermark: job.watermark,
      cdc_lease_holder: job.cdc_lease_holder,
      cdc_lease_backend: job.cdc_lease_backend,
      source_ha_role: job.source_ha_role,
      source_ha_topology: job.source_ha_topology,
      source_ha_group: job.source_ha_group,
      source_ha_message: job.source_ha_message,
      cdc_retention_status: job.cdc_retention_status,
      cdc_retention_resume: job.cdc_retention_resume,
      cdc_retention_retained: job.cdc_retention_retained,
      cdc_retention_message: job.cdc_retention_message,
      cdc_retention_dialect: job.cdc_retention_dialect,
      cdc_cursor_gap: job.cdc_cursor_gap,
      cdc_cursor_gap_code: job.cdc_cursor_gap_code,
      cdc_cursor_gap_dialect: job.cdc_cursor_gap_dialect,
      cdc_cursor_gap_resume: job.cdc_cursor_gap_resume,
      cdc_cursor_gap_retained: job.cdc_cursor_gap_retained,
      cdc_lease_cursor_key: job.cdc_lease_cursor_key,
      error_code: job.error_code,
      notifications: job.notifications,
      error_details: job.load_history_report
        ? { load_history_report: job.load_history_report }
        : undefined,
    });
    if (success) announceTransferComplete(job._id, job);
  };

  /** Explicit leave only — completed Gate-8 and fail/cancel recovery stay on Theater. */
  const continuityRecoveryAvailable = destKindMode !== "file_export";
  // Validate must re-run on the render that sees the new sync mode, not the stale closure.
  const [revalidateAfterSyncChange, setRevalidateAfterSyncChange] = useState(false);
  useEffect(() => {
    if (!revalidateAfterSyncChange) return;
    setRevalidateAfterSyncChange(false);
    void executePreflight();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [revalidateAfterSyncChange, syncMode]);
  const acceptContinuityBaseline = async (reason: string) => {
    const out = await rebaselineContinuity(buildDestinationEndpoint() as Record<string, unknown>, reason);
    toast({
      title: out.destination_missing ? "Removal accepted" : "Destination accepted",
      message: "Recorded in the audit log. Validate re-runs against the new baseline.",
      tone: "success",
    });
  };

  const leaveTheaterToValidate = useCallback(() => {
    setActiveJobId(null);
    setTransferring(false);
    setResult(null);
    setStep(STEP_VALIDATE);
  }, []);

  /** A recovered failure is terminal: its launch pointer must not replace Execute. */
  const leaveFailedRunToValidate = useCallback(() => {
    setTransferLaunch(null);
    leaveTheaterToValidate();
  }, [leaveTheaterToValidate]);

  /**
   * A run that failed (or was stopped) disproved the verdict it launched on:
   * the destination or source moved after Validate. Returning to Validate must
   * ask for a fresh preflight, not show the old green verdict beside the dead
   * run's "Open live progress".
   */
  const backFromTheaterToValidate = useCallback(() => {
    const back = theaterReturnToValidate(result);
    if (back.clearLaunch) setTransferLaunch(null);
    if (back.clearVerdict) {
      setPreflight(null);
      setValidatedContractKey(null);
    }
    if (back.rerunValidate) setFreshValidatePending(true);
    leaveTheaterToValidate();
  }, [result, leaveTheaterToValidate]);

  useEffect(() => {
    if (!freshValidatePending || step !== STEP_VALIDATE || preflight || preflighting) return;
    setFreshValidatePending(false);
    void executePreflight();
    // executePreflight is re-created every render; the pending flag gates the call.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [freshValidatePending, step, preflight, preflighting]);

  const replayJournalFromTheater = (journalId: string, stream: string) => {
    setTransferLaunch(null);
    leaveTheaterToValidate();
    setStep(STEP_SOURCE);
    void openJournalAsSource(journalId, stream);
  };

  const leaveTheaterToMap = useCallback(() => {
    setActiveJobId(null);
    setTransferring(false);
    setResult(null);
    setStep(STEP_MAP);
  }, []);

  const replayScheduleId = String(seedStudioIntent?.scheduleId || "").trim();
  useEffect(() => {
    if (!replayScheduleId) {
      setReplayRowFilter({});
      return;
    }
    let live = true;
    void fetchSchedule(replayScheduleId)
      .then((schedule) => {
        if (live) setReplayRowFilter((schedule.source_filter as ScheduleRowFilter) || {});
      })
      .catch(() => {
        if (live) setReplayRowFilter({});
      });
    return () => {
      live = false;
    };
  }, [replayScheduleId]);
  const replayRowFilterLine = replayScheduleId ? studioReplayFilterLine(replayRowFilter) : "";

  /** UX-9: the source picker searches the connector's whole catalog, not one page. */
  const sourceCatalogSearch = useCallback(
    async (query: string) =>
      sourceConnectorId
        ? (await searchCatalogNames(sourceConnectorId, query, String(sourceConnector?.schema || ""))).names
        : [],
    [sourceConnectorId, sourceConnector?.schema],
  );

  /** UX-3: the schedule form Studio opens instead of creating one in a click. */
  const [scheduleDraft, setScheduleDraft] = useState<{
    payload: Parameters<typeof createSchedule>[0] extends infer P ? Omit<P & object, "name"> : never;
    initial: StudioScheduleDraft;
    route: { source: string; destination: string };
  } | null>(null);
  const [scheduleSaving, setScheduleSaving] = useState(false);
  const createScheduleFromDraft = async (draft: StudioScheduleDraft) => {
    if (!scheduleDraft) return;
    setScheduleSaving(true);
    try {
      await createSchedule({ ...scheduleDraft.payload, name: draft.name, interval: draft.interval, enabled: draft.enabled });
      setScheduleDraft(null);
      const copy = studioScheduleCreatedToast(draft);
      toast({ title: copy.title, message: copy.message, tone: "success" });
      onOpenSchedules?.();
    } catch (e) {
      toast({
        title: "Could not create the schedule",
        message: e instanceof Error ? e.message : "The schedule was not saved. Try again.",
        tone: "error",
      });
    } finally {
      setScheduleSaving(false);
    }
  };

  /**
   * Persist the Validate-approved mapping contract onto a schedule.
   *
   * ``quiet`` is the schedule-seeded Execute path: the beat must replay the
   * same contract the operator just ran, so it is written before the run
   * instead of waiting for a footer click that only exists after success.
   * Returns true when the contract was persisted.
   */
  const handleScheduleRoute = async (opts: { quiet?: boolean } = {}): Promise<boolean> => {
    const quiet = Boolean(opts.quiet);
    if (destKindMode !== "database" || !connectorId) {
      toast({
        title: "Saved destination required",
        message: "Select a saved destination connector to schedule a recurring pipeline.",
        tone: "info",
      });
      return false;
    }
    if (!isConnectorSource || !sourceConnectorId) {
      toast({
        title: "Database source required",
        message: "Scheduling works for database-to-database routes with saved connectors on both ends.",
        tone: "info",
      });
      return false;
    }
    const sourceTableName = sourceKind === "cloud" ? cloudPath.trim() : primarySourceStream;
    if (!sourceTableName || !targetCollection.trim()) {
      toast({ title: "Route incomplete", message: "Source and destination table names are required.", tone: "warning" });
      return false;
    }
    const replayId = replayScheduleId;
    try {
      const mappingsForSchedule = mergeSignedRiskContracts(
        mergeStampedTargetTypes(columnMappings, preflight?.stamped_mappings),
        preflight?.signed_mappings,
      );
      const transferMappings = mappingsForSchedule.length
        ? buildPreflightMappings(analysis?.columns ?? [], mappingsForSchedule)
        : analysis
          ? buildPreflightMappings(analysis.columns)
          : columnMappings.map((m) => ({
              source: m.source,
              target: m.target,
              confidence: m.confidence,
              transform: m.transform,
            }));
      if (!persistedMappingRows(transferMappings).length) {
        toast({
          title: "Validate a mapping first",
          message:
            "Unattended runs replay a Validate-approved contract. Map columns and run Validate, then Schedule from this footer — that persists mappings onto this schedule instead of creating another empty draft.",
          tone: "warning",
        });
        return false;
      }
      const payload = {
        source_connector_id: sourceConnectorId,
        source_table: sourceTableName,
        dest_connector_id: connectorId,
        dest_table: targetCollection,
        // A replayed schedule keeps the cadence the operator chose; a new one
        // takes cadence and on/off from the schedule form (UX-3).
        sync_mode: syncMode,
        cursor_column: cursorField,
        primary_key: primaryKeyField,
        source_read_mode: sourceReadMode,
        procedure_call: sourceReadMode === "procedure" ? procedureCall.trim() : "",
        source_query: sourceReadMode === "query" ? procedureCall.trim() : "",
        procedure_params: Object.keys(procedureParams).length ? procedureParams : {},
        mappings: transferMappings,
        stream_contracts: streamContracts,
        shape_recipe: recipePayload(shapeSteps),
        approved_shape_recipe_hash: shapeIdentity?.hash || "",
        ...recipeBindingWire(recipeBinding),
        ...studioScheduleValidateIdentity(preflight),
        ...studioSchedulePolicies({
          validationMode,
          schemaPolicy,
          backfillNewFields,
          writeViaStaging,
          priorityColumn,
          priorityDirection,
          rowLimit,
          dateLocale,
          numberLocale,
          syncMode,
          snapshotMode,
        }),
        delivery_guarantee: studioDeliveryGuarantee({
          syncMode,
          deliveryGuarantee,
          allowAppendOnly,
          callableSource: sourceReadMode === "procedure" || sourceReadMode === "query",
        }),
        ...studioScheduleCdcExtras({
          syncMode,
          allowAppendOnly,
          cdcRowFilter,
          multiSubnetFailover,
        }),
        contract_id: boundContractId.trim(),
        require_signed_contract: Boolean(boundContractId.trim() && requireSignedContract),
      };
      if (replayId) {
        await updateSchedule(replayId, payload);
        if (quiet) return true;
        toast({
          title: "Mapping contract persisted",
          message:
            "This schedule can run unattended. The empty-mapping park was a plan change — no signature was required.",
          tone: "success",
        });
      } else {
        // UX-3: never create (let alone start) a schedule in one click. Open
        // the prefilled form; it starts paused and warns on cursorless append.
        setScheduleDraft({
          payload,
          initial: defaultStudioScheduleDraft(sourceConnector?.name ?? "Source", targetCollection),
          route: { source: `${sourceConnector?.name ?? "Source"} · ${sourceTableName}`, destination: `${selectedDestConnector?.name ?? "Destination"} · ${targetCollection}` },
        });
        return false;
      }
      onOpenSchedules?.();
      return true;
    } catch (e) {
      toast({
        title: replayId ? "Could not persist mapping contract" : "Could not create pipeline",
        message: e instanceof Error ? e.message : "Schedule API failed",
        tone: "error",
      });
      return false;
    }
  };

  const sourceInputsReady = sourceExtractReady({
    sourceKind,
    parsed: Boolean(parsed),
    sourceConnectorId,
    cloudPath,
    sourceTable,
    sourceCollection,
    sourceReadMode,
    procedureCall,
  });

  const anyStreamReady = streamPreviews.some(
    (s) => s.status === "ok" && (s.columns?.length ?? 0) > 0,
  );
  const multiStreamUnread = isMultiStreamSource && streamPreviews.length > 0 && !anyStreamReady;
  const canConfigureDest =
    sourceKind === "file"
      ? Boolean(parsed)
      : Boolean(
          sourceInputsReady
          && (analysis?.columns.length || currentSourceColumns.length)
          && !multiStreamUnread,
        );

  const destSqlReady = destWriteReady({
    destWriteMode,
    destProcedureCall,
    destQuerySql,
  });
  /** Destination fields are complete; a re-read of the catalog may still be running. */
  const destFieldsReady =
    canConfigureDest &&
    (destKindMode === "file_export" ||
      (isCallableDestMode(destWriteMode)
        ? Boolean(
            destType
            && destSqlReady
            && (connectorId || targetDb.trim() || destDriverType === "iceberg"),
          )
        : Boolean(destType && targetDb && targetCollection)));
  const canRunPreflight =
    destFieldsReady && (destKindMode === "file_export" || !destSchemaLoading);

  const destContinueBlocker = destinationContinueBlocker({
    sourceReady: canConfigureDest,
    destKindMode,
    destType,
    callable: isCallableDestMode(destWriteMode),
    sqlReady: destSqlReady,
    hasConnector: Boolean(connectorId),
    targetDb,
    targetCollection,
    schemaLoading: destSchemaLoading,
    isFileDatabase,
    objectWord: destDriverType === "mongodb" ? "collection" : "table",
  });

  const needsDbPreflight = destKindMode === "database";
  const studioSchedulePersistable = canPersistStudioSchedule({
    isConnectorSource,
    sourceConnectorId,
    destKindMode,
    destConnectorId: connectorId,
  });
  const currentDestRouteKey = destRouteKey({
    destKindMode,
    destType,
    targetDb,
    destSchema,
    targetCollection,
    exportFormat,
    destOutputPath,
  });
  /** Map/sync/PK/dest/Advanced edits must invalidate a prior green Validate before Run. */
  const buildValidateContractKey = useCallback(
    (maps: EditableMapping[], overrides?: { schemaDriftAcknowledged?: boolean }) =>
      composeValidateContractKey({
        syncMode,
        primaryKeyField,
        cursorField,
        validationMode,
        schemaPolicy,
        targetCollection,
        destType,
        targetDb,
        destKindMode,
        destSchema,
        mappings: maps,
        dateLocale,
        numberLocale,
        backfillNewFields,
        writeViaStaging,
        deliveryGuarantee,
        allowAppendOnly,
        snapshotMode,
        priorityColumn,
        priorityDirection,
        rowLimit,
        cursorSemantics,
        streamFields,
        shapeRecipeHash: shapeIdentity?.hash || "",
        shapeSteps,
        multiSubnetFailover,
        cdcRowFilter,
        duplicatePolicy: duplicateRowsDestExtra(duplicateRowsMode, syncMode).duplicate_policy,
        schemaDriftAcknowledged: overrides?.schemaDriftAcknowledged ?? schemaDriftAcknowledged,
      }),
    [
      syncMode,
      primaryKeyField,
      cursorField,
      validationMode,
      schemaPolicy,
      targetCollection,
      destType,
      targetDb,
      destKindMode,
      destSchema,
      dateLocale,
      numberLocale,
      backfillNewFields,
      writeViaStaging,
      deliveryGuarantee,
      allowAppendOnly,
      snapshotMode,
      priorityColumn,
      priorityDirection,
      rowLimit,
      cursorSemantics,
      streamFields,
      shapeIdentity?.hash,
      shapeSteps,
      multiSubnetFailover,
      cdcRowFilter,
      duplicateRowsMode,
      schemaDriftAcknowledged,
    ],
  );
  const validateContractKey = useMemo(
    () => buildValidateContractKey(columnMappings),
    [buildValidateContractKey, columnMappings],
  );

  useEffect(() => {
    if (!preflight) return;
    if (validatedContractKey != null && validatedContractKey !== validateContractKey) {
      setPreflight(null);
      setPreflightError("");
      setValidatedContractKey(null);
    }
  }, [validateContractKey, validatedContractKey, preflight]);

  /**
   * A finished run reports the route it wrote. Retarget the destination and that
   * panel stops being an answer about the route on screen, so Run offers Execute
   * again instead of claiming a landing in a table it never wrote. The result is
   * kept rather than destroyed: point the plan back and the proof returns.
   * Mapping edits are deliberately not part of this — repairs are applied from
   * the result panel itself.
   */
  const runResultDescribesCurrentPlan = runResultDescribesRoute(
    executedRouteKey,
    currentDestRouteKey,
  );
  /**
   * The launch pointer belongs to the route it was launched for. Kept in state
   * so Job Theater can still open it, but withheld from Validate and Run, whose
   * job is the route on screen — otherwise "Open live progress" takes Execute's
   * place for a plan that was never executed.
   */
  const routeScopedLaunch = launchDescribesCurrentVerdict(
    runResultDescribesCurrentPlan ? transferLaunch : null,
    preflight,
  );
  const studioPrimary = resolveValidateStudioPrimary({
    preflight,
    preflighting,
    transferring,
    mappingReviewCount,
    riskAckPendingCount,
    transferLaunch: routeScopedLaunch,
    executeBlocked: Boolean(contractBlockReason),
    hasPrimaryFix: Boolean(primaryFix.onPrimaryFix && primaryFix.primaryFixLabel),
    primaryFixLabel: primaryFix.primaryFixLabel,
    hasHoldOut: true,
  });
  /**
   * Route the superseded run actually wrote, named from the route it recorded so
   * the sentence matches the label the result dashboard uses for the same run.
   */
  const staleRunDestLabel = describeDestRoute(executedRouteKey)
    || [result?.destination?.database, result?.destination?.collection]
      .filter(Boolean)
      .join(".");

  /** API-approved preflight only — local/review-grade never unlocks Execute. */
  const isGovernedExecuteReady = Boolean(
    preflight?.passed
    && validatedContractKey === validateContractKey
    && preflight.proof_bundle?.transfer_decision?.decision === "approve"
    && isApiPreflight(preflight),
  );
  const canExecute = Boolean(canConfigureDest && isGovernedExecuteReady);

  const destinationLabel = destKindMode === "file_export"
    ? exportFormat.toUpperCase()
    : destType
      ? `${destType}${targetCollection ? ` · ${targetCollection}` : ""}`
      : "Choose destination";
  const sourceLabel = studioSourceLabel({
    sourceKind,
    fileName: sourceFileName,
    cloudPath,
    sourceConnectorName: sourceConnector?.name,
  });
  const theaterRoute = jobEndpointLabels(
    isMultiStreamSource
      ? {
          destination_database: targetDb,
          transfer_request: {
            stream_contracts: multiStreamNames.map((name) => ({ name, selected: true })),
          },
        }
      : null,
    {
      source: sourceLabel,
      dest: destKindMode === "file_export"
        ? `${destinationLabel} export`
        : jobDestinationPath({ destination_database: targetDb, destination_collection: targetCollection }) || destinationLabel,
    },
  );
  const destLabelShort = destSelected && (destKindMode === "file_export" || Boolean(destType))
    ? (selectedDestConnector
      ? `${selectedDestConnector.name}${targetCollection ? ` · ${targetCollection}` : ""}`
      : destinationLabel)
    : "Choose destination";
  const hydratedDraft = useRef("");
  useEffect(() => {
    if (!studioFlags.canvas) return;
    if (shapeOwnedByRecovery.current) return;
    if (!sourceLabel || sourceLabel.startsWith("Choose")) return;
    const key = `${sourceLabel}→${destLabelShort}`;
    if (hydratedDraft.current === key) return;
    let cancelled = false;
    void fetchShapeDraft(key).then((body) => {
      if (cancelled) return;
      hydratedDraft.current = key;
      const steps = body.draft?.steps;
      if (steps?.length) setShapeSteps((prev) => (prev.length ? prev : steps));
    }).catch(() => {
      if (!cancelled) hydratedDraft.current = key;
    });
    return () => {
      cancelled = true;
    };
  }, [studioFlags.canvas, sourceLabel, destLabelShort]);
  useEffect(() => {
    if (!studioFlags.canvas) return;
    const key = `${sourceLabel}→${destLabelShort}`;
    if (hydratedDraft.current !== key || shapeSteps.length === 0) return;
    const handle = window.setTimeout(() => {
      void saveShapeDraft({
        route_key: key,
        recipe: { steps: shapeSteps },
        source_columns: currentSourceColumns,
      }).catch(() => {});
    }, 500);
    return () => window.clearTimeout(handle);
  }, [studioFlags.canvas, shapeSteps, sourceLabel, destLabelShort, currentSourceColumns]);
  const reviewSig = columnMappings.map((row) => `${row.source}:${row.target}:${row.transform ?? ""}:${row.riskAcknowledged ? 1 : 0}`).join("|");
  const lastReviewSig = useRef("");
  useEffect(() => {
    if (!studioFlags.canvas) return;
    if (step !== STEP_MAP && step !== STEP_VALIDATE) return;
    if (!columnMappings.length || analyzing || preflighting) return;
    if (lastReviewSig.current === reviewSig) return;
    lastReviewSig.current = reviewSig;
    const handle = window.setTimeout(() => {
      void executePreflight(undefined, undefined, { stayOnReview: true });
    }, 700);
    return () => window.clearTimeout(handle);
  }, [studioFlags.canvas, step, reviewSig, columnMappings.length, analyzing, preflighting]);

  const mapSourceType = sourceKind === "file"
    ? (parsed?.file_type ?? sourceFileName?.split(".").pop() ?? "file")
    : (sourceConnector?.type ?? "database");
  const mapSourceSubtitle = sourceKind === "file"
    ? `Uploaded file${parsed?.file_type ? ` · ${parsed.file_type.toUpperCase()}` : ""}${parsed?.row_count ? ` · ${parsed.row_count.toLocaleString()} rows` : ""}`
    : sourceKind === "cloud"
      ? `Cloud object${cloudPath ? ` · ${cloudPath}` : ""}`
      : sourceConnector
        ? `${connectorDisplayName(sourceConnector.type)}${sourceConnector.database ? ` · ${sourceConnector.database}` : ""}${
          isMultiStreamSource
            ? ` · ${multiStreamNames.length} streams`
            : primarySourceStream
              ? ` · ${primarySourceStream}`
              : ""
        }`
        : "Database source";
  const mapDestRouteLabel = destKindMode === "file_export"
    ? `${exportFormat.toUpperCase()} export`
    : destDriverType === "dynamodb"
      ? (targetCollection || targetDb || destinationLabel)
      : targetCollection
        ? jobDestinationPath({ destination_database: targetDb, destination_collection: targetCollection })
        : destinationLabel;
  const mapDestRouteSubtitle = destKindMode === "file_export"
    ? "File export destination"
    : destDriverType === "dynamodb"
      ? destSchemaLoading
        ? `Fetching existing schema from DynamoDB table ${targetCollection || targetDb}`
        : destColumns.length > 0
          ? `Existing DynamoDB table schema — ${destColumns.length} attributes introspected`
          : destTableExists === false
            ? `DynamoDB table ${targetCollection || targetDb || "table"} will be created on first write`
            : destTableExists === true
              ? `Existing DynamoDB table ${targetCollection || targetDb} — attribute metadata pending`
              : `Confirming DynamoDB table ${targetCollection || targetDb || "table"}…`
      : destSchemaLoading
      ? `Fetching existing schema from ${destType} connector`
      : destColumns.length > 0
        ? `Existing ${destType} schema — ${destColumns.length} fields introspected`
        : destTableExists === false
          ? `New schema will be created in ${targetDb}.${targetCollection || "collection"}`
          : destTableExists === true
            ? `Existing ${destType} table ${targetDb}.${targetCollection} — column metadata pending`
            : `Confirming whether ${targetDb}.${targetCollection || "table"} already exists…`;
  const mapSourceColumnCount = columnMappings.length || analysis?.columns.length || currentSourceColumns.length;

  const effectiveMappingProof = useMemo(
    () =>
      mergeMappingProof(mappingProof, columnMappings, {
        destColumns,
        destType: destKindMode === "file_export" ? exportFormat : destType,
        destTableExists: destCatalogExists(destKindMode, destTableExists),
      }),
    [mappingProof, columnMappings, destColumns, destKindMode, exportFormat, destType, destTableExists],
  );
  const mappingProofSummary = useMemo(() => {
    if (!columnMappings.length) return null;
    const rows = effectiveMappingProof.mappings ?? [];
    const classCounts: Record<string, number> = {};
    for (const r of rows) {
      const label = String(r.evidence?.confidence_class_label || r.evidence?.confidence_class || "").trim();
      if (!label) continue;
      classCounts[label] = (classCounts[label] || 0) + 1;
    }
    return {
      destMode: effectiveMappingProof.dest_mode,
      mappedCount: effectiveMappingProof.summary?.mapped_count ?? rows.length,
      exactOverlaps: rows.filter((r) => r.match_quality === "exact_name").length,
      riskCount: effectiveMappingProof.summary?.risk_count ?? 0,
      reviewCount: effectiveMappingProof.summary?.review_count ?? 0,
      avgConfidence: effectiveMappingProof.summary?.avg_confidence,
      maxConfidence: effectiveMappingProof.summary?.max_confidence,
      classCounts,
    };
  }, [columnMappings.length, effectiveMappingProof]);

  // Keep Datawrap Pilot fed with the active validation/job IDs for NL triage & remediations.
  useEffect(() => {
    if (!preflight && !activeJobId) return;
    setActiveData((prev) => {
      const base = prev ?? {
        name: sourceLabel || "transfer",
        columns: columnMappings.map((m) => m.source),
        row_count: parsed?.row_count ?? sourceRowEstimate ?? 0,
      };
      return {
        ...base,
        name: base.name || sourceLabel || "transfer",
        columns: base.columns?.length ? base.columns : columnMappings.map((m) => m.source),
        row_count: base.row_count || parsed?.row_count || sourceRowEstimate || 0,
        preflight_run_id: preflight?.run_id || base.preflight_run_id,
        job_id: activeJobId || base.job_id,
        validation_status: preflighting
          ? "running"
          : preflight
            ? preflight.passed
              ? ((preflight.proof_bundle?.transfer_decision?.decision || "") === "approve"
                ? "passed"
                : "review")
              : "blocked"
            : base.validation_status,
        route: `${sourceLabel} → ${mapDestRouteLabel}`,
        blockers: (preflight?.blockers || []).map((b) => b.message).slice(0, 8),
      };
    });
  }, [
    activeJobId,
    columnMappings,
    mapDestRouteLabel,
    parsed?.row_count,
    preflight,
    preflighting,
    setActiveData,
    sourceLabel,
    sourceRowEstimate,
  ]);

  useEffect(() => {
    const handler = async (action: StudioAction) => {
      switch (action.kind) {
        case "normalize_control_chars":
        case "open_bad_data_fix":
          setStep(STEP_VALIDATE);
          setBadDataFixOpen(true);
          toast({
            title: "Fix bad data",
            message: action.run_id
              ? `Opened Fix bad data for run ${action.run_id}. Choose Strip or Quarantine, then re-run Validate.`
              : "Opened Fix bad data — choose Strip or Quarantine, then re-run Validate.",
            tone: "info",
          });
          break;
        case "quarantine_and_rerun":
          if (duplicateKeyRoot) {
            openIdentitySettings();
            break;
          }
          setStep(STEP_VALIDATE);
          setBadDataFixOpen(true);
          toast({
            title: "Fix bad data",
            message: "Opened Fix bad data — choose Strip or Quarantine, then re-run Validate.",
            tone: "info",
          });
          break;
        case "review_mappings":
          setStep(STEP_MAP);
          break;
        case "rerun_preflight":
          setStep(STEP_VALIDATE);
          await executePreflight();
          break;
        default:
          break;
      }
    };
    registerStudioHandler(handler);
    return () => registerStudioHandler(null);
  });

  const handleSaveAsContract = async () => {
    if (!preflight) {
      toast({ title: "Run Validate first", message: "A contract saves validated mappings.", tone: "warning" });
      return;
    }
    setSavingContract(true);
    try {
      const mappings = buildPreflightMappings([], columnMappings);
      const name =
        `${sourceLabel || "source"} → ${mapDestRouteLabel || "destination"}`.slice(0, 180)
        || `contract-${Date.now()}`;
      const columnTypes: Record<string, string> = {};
      for (const [key, value] of Object.entries(currentSourceSchema || {})) {
        if (key) columnTypes[key] = String(value || "VARCHAR");
      }
      const contract = await createContractFromTransfer({
        name,
        source: buildSourceEndpoint() as Record<string, unknown>,
        destination: (destKindMode === "file_export"
          ? fileExportOptions.endpoint({ format: exportFormat, database: targetDb, outputPath: destOutputPath })
          : buildDestinationEndpoint()) as Record<string, unknown>,
        mappings,
        column_types: columnTypes,
        preflight_gates: (preflight.gates || []) as unknown as Record<string, unknown>[],
        quality_rules: (preflight.blockers || []).map((b) => ({
          name: b.id,
          expectation: b.message,
          severity: "block",
        })),
        // Draft contracts capture the intended schema even when Validate is still blocked.
        strict: Boolean(preflight.passed),
        metadata: {
          sync_mode: syncMode,
          validation_mode: validationMode,
          schema_policy: schemaPolicy,
          readiness_score: preflight.readiness_score,
          preflight_passed: Boolean(preflight.passed),
        },
      });
      try {
        sessionStorage.setItem("df2.last-saved-contract", JSON.stringify(contract));
      } catch {
        /* ignore */
      }
      try {
        // Broadcast before navigate so keep-alive Contracts can upsert immediately.
        window.dispatchEvent(
          new CustomEvent("df2:contracts-changed", { detail: { id: contract.id, contract } }),
        );
      } catch {
        /* ignore */
      }
      toast({
        title: "Contract saved as draft",
        message: `${contract.name} is now under Contracts. `
          + (preflight.passed
            ? "Preflight passed — you can Sign it there."
            : "Saved while Validate is still blocked — fix mappings, then Sign after gates pass."),
        tone: "success",
      });
      onOpenContracts?.();
    } catch (e) {
      toast({ title: "Could not save contract", message: (e as Error).message, tone: "error" });
    } finally {
      setSavingContract(false);
    }
  };

  useEffect(() => {
    const isLaunching = step === STEP_RUN && transferring && !activeJobId && !result;
    if (!isLaunching) {
      setRunStartupProgress(0);
      setRunStartupPhase(RUN_LAUNCH_STAGES[0]);
    }
  }, [step, transferring, activeJobId, result]);

  const resetTransferStudio = useCallback(() => {
    if (onFreshTransfer) {
      onFreshTransfer();
      return;
    }
    setStep(STEP_SOURCE);
    setSourceKind("file");
    setSourceConnectorId("");
    setSourceTable("");
    setSourceCollection("");
    setCloudPath("");
    setAdvancedOpen(false);
    setAdvancedLocaleFocus(null);
    setFile(null);
    setParsed(null);
    setShapeSteps([]);
    setShapeIdentity(null);
    hydratedDraft.current = "";
    if (sourceLabel && destLabelShort) {
      void deleteShapeDraft(`${sourceLabel}→${destLabelShort}`).catch(() => {});
    }
    setConnectorSampleRows([]);
    setSourceRowEstimate(null);
    setAnalysis(null);
    setPreflight(null);
    setPreflightError("");
    setComplianceAcknowledged(false);
    setSchemaDriftAcknowledged(false);
    setDdlChangesAcknowledged(false);
    setValidatedContractKey(null);
    setCellPreview(null);
    setAnalyzing(false);
    setMappingProgress(0);
    setMappingPhase("Preparing schema context…");
    setSourceIntrospecting(false);
    setSourceIntrospectError(null);
    setStreamPreviews([]);
    setActiveStreamTab("");
    sourceIntrospectGateRef.current = { key: "", status: "idle" };
    setPreflighting(false);
    setSavingContract(false);
    setDragOver(false);
    setUploadError(null);
    setUploading(false);
    setConnectorId("");
    setDestType("");
    setDestKindMode("database");
    setExportFormat("json");
    fileExportOptions.reset();
    setTransferPlan(null);
    setPersistedPlanId(null);
    setPlanLoading(false);
    setTargetDb("");
    setTargetCollection("");
    setDestHost("");
    setDestPort(0);
    routeAnalyzedKeyRef.current = "";
    setDestSchema("");
    setDestUsername("");
    setDestPassword("");
    setDestConnectionString("");
    setDestOutputPath("");
    setDestWarehouse("");
    setTransferring(false);
    setActiveJobId(null);
    setResult(null);
    setExecutedRouteKey(null);
    setSyncMode("full_refresh_append");
    setSchemaPolicy(DEFAULT_SCHEMA_POLICY);
    setValidationMode("balanced");
    setBackfillNewFields(false);
    setMultiSubnetFailover(false);
    setCdcRowFilter("all");
    setCursorField("");
    setPrimaryKeyField("");
    setStreamFields({});
    setColumnMappings([]);
    setMapProbeNotes([]); // the note was about the mappings just cleared
    jobSeedMappingsRef.current = null;
    setDestColumns([]);
    setDestSchemaMap({});
    setDestSchemaLoading(false);
    proveDestTableExists(null);
    setTransferLaunch(null);
    setLlmMappingUsed(false);
    setMappingProof(null);
    setRunStartupProgress(0);
    setRunStartupPhase(RUN_LAUNCH_STAGES[0]);
    autoSelectedConnector.current = false;
    autoSelectedSourceConnector.current = false;
    if (fileInputRef.current) fileInputRef.current.value = "";
    setActiveData(null);
  }, [onFreshTransfer, setActiveData]);

  const advanceFromDestination = () => {
    if (studioFlags.canvas) {
      void goToMapping();
      return;
    }
    setStep(STEP_SHAPE);
  };

  // Editing the destination re-reads it 350 ms later. Continue must not be
  // disabled by that read: a press that began before it and ended during it was
  // dropped by the browser, and Studio stayed on Destination. A press during the
  // read waits for it (the read is bounded by DEST_PROBE_TIMEOUT_MS), then
  // continues.
  /**
   * The completion toast says the Trust Report's verdict, as the run header
   * does: green only for proven / explained, otherwise neutral (lead item 2).
   */
  const announceTransferComplete = (
    jobId: string | null | undefined,
    job: { status?: string | null; reconciliation?: unknown },
  ) => {
    if (!jobId) {
      onTransferComplete(presentRunVerification({ kind: "error", message: "" }, job));
      return;
    }
    void fetchParityReport(jobId)
      .then((report) => presentRunVerification({ kind: "ready", report }, job))
      .catch(() => presentRunVerification({ kind: "error", message: "" }, job))
      .then((verification) => onTransferComplete(verification));
  };

  const continueFromDestination = () => {
    if (destKindMode === "database" && destSchemaLoading) {
      setDestContinuePending(true);
      return;
    }
    advanceFromDestination();
  };

  useEffect(() => {
    if (!destContinuePending) return;
    if (step !== STEP_DESTINATION || !destFieldsReady) {
      setDestContinuePending(false);
      return;
    }
    if (destSchemaLoading) return;
    setDestContinuePending(false);
    advanceFromDestination();
  }, [destContinuePending, destSchemaLoading, step, destFieldsReady]);

  return (
    <PageShell
      wide
      showHeader={false}
      className={studioFlags.canvas ? "df2-page-transfer-studio is-studio-next" : "df2-page-transfer-studio"}
      title="Transfer Studio"
      description="Governed path: source → destination → map → preflight → run → proof"
    >
      <PageFrame className={`df2-transfer-studio-shell is-transfer-studio-active${step === STEP_MAP ? " is-map-step-active" : ""}${studioFlags.canvas && step < STEP_SHAPE ? " is-flow-connect" : ""}${studioFlags.canvas && transformOpen && step <= STEP_SHAPE ? " is-flow-transform" : ""}${studioFlags.canvas && (step === STEP_MAP || step === STEP_VALIDATE) ? " is-flow-review" : ""}`} showHonesty>
      <PermissionNotice
        allowed={jobPlan.allowed && jobRun.allowed}
        reason={jobPlan.allowed ? jobRun.reason : jobPlan.reason}
        what={jobPlan.allowed ? "You can plan a transfer but not run one." : "View only: you can look at sources and destinations here."}
      />
      <PlanConflictDialog
        conflict={planConflict.conflict}
        onUseLatest={planConflict.useLatest}
        onKeepMine={() => void planConflict.keepMine()}
        onCancel={planConflict.cancel}
      />
      <header className="df2-transfer-studio-chrome">
        <div className="df2-transfer-studio-chrome-row">
        <WizardSteps
          variant="studio"
          // P1-3: canvas mode shows the same six-step flow with the same
          // separators — the mandated Source→Destination→Transform→Map→
          // Validate→Run sequence is the product's contract, not a mode.
          steps={STEPS}
          // P1-21: the canvas Transform overlay is step 3 to the reader, whatever step it opened over.
          current={studioFlags.canvas && transformOpen && step < STEP_SHAPE ? STEP_SHAPE : step}
          onStepClick={(n) => {
            if (n === STEP_VALIDATE && !mapForwardReady) {
              void goToPreflight();
              return;
            }
            if (!studioFlags.canvas) {
              setStep(n);
              return;
            }
            if (n === STEP_MAP && columnMappings.length) {
              setStep(STEP_MAP);
              void executePreflight(undefined, undefined, { stayOnReview: true });
            } else if (n === STEP_MAP) {
              void goToMapping();
            } else {
              setStep(n);
            }
          }}
          canGoTo={(n) =>
            n < step ||
            n === STEP_SOURCE ||
            (n === STEP_DESTINATION && canConfigureDest && !sourceIntrospecting) ||
            (n === STEP_SHAPE && canRunPreflight) ||
            (n === STEP_MAP && canRunPreflight) ||
            (n === STEP_VALIDATE && canRunPreflight && columnMappings.length > 0 && mapForwardReady) ||
            (n === STEP_RUN && canExecute)
          }
        />
        <TransferRouteBar
          sourceLabel={sourceLabel}
          destLabel={destLabelShort}
          sourceType={sourceKind === "file" ? "file" : sourceConnector?.type ?? sourceKind}
          destType={
            destKindMode === "file_export"
              ? exportFormat
              : destType || ""
          }
          rowCount={parsed?.row_count ?? sourceRowEstimate ?? undefined}
          live={routeBarLiveWhileWriting(transferring)}
        />
        </div>
      </header>

      <div className={`df2-transfer-studio-body ${step === STEP_MAP ? "is-map-step is-full-width" : ""}${step === STEP_VALIDATE ? " is-validate-step is-full-width" : " is-full-width"}`}>
      <section className="df2-transfer-main-panel" key={step} aria-label="Transfer step">
      {step === STEP_MAP && mapProbeNotes.length > 0 && !analyzing && (
        <p className="df2-label-hint" role="status" data-testid="map-probe-fallbacks">
          <strong>Map could not check the destination.</strong> {mapProbeNotes.join(" ")}
        </p>
      )}
      {(step === STEP_MAP || (studioFlags.canvas && step === STEP_VALIDATE)) && columnMappings.length > 0 && !analyzing && (
        <TransferMapStep
          columnMappings={columnMappings}
          dateLocale={dateLocale}
          witnessSessionId={witnessSessionId}
          witnessSource={witnessSourceRef({
            sourceKind,
            fileName: sourceFileName,
            cloudPath,
            activeStream: mapActiveStream,
            primaryStream: primarySourceStream,
            readMode: sourceReadMode,
            statement: procedureCall,
            engine: sourceConnector?.type,
          })}
          hideFooter={studioFlags.canvas}
          analysis={analysis}
          destColumns={destColumns}
          ruleReport={businessRuleReport}
          onAcceptRuleDirect={acceptWorkbookRuleAsDirect}
          destSchemaLoading={destSchemaLoading}
          destTableExists={destCatalogExists(destKindMode, destTableExists)}
          extraSourceColumns={shapeContract?.extra_source_columns ?? []}
          destShapeHeadline={shapeContract?.headline ?? ""}
          onReloadDestSchema={async () => {
            // Re-probe the catalog, then re-map with the probe's own verdict —
            // a proven-absent table becomes create-new, a loaded table binds
            // real destination types. No guessing either way.
            const res = await loadDestinationSchema({ force: true });
            await applyPipelineMappings(
              res.columns,
              res.schema,
              undefined,
              res.tableExists,
            );
          }}
          destConnected={destConnected}
          destConnectionError={destConnectionError}
          targetCollection={targetCollection}
          targetDatabase={targetDb}
          destKindMode={destKindMode}
          destType={destKindMode === "file_export" ? exportFormat : destType}
          sourceLabel={sourceLabel}
          sourceSubtitle={mapSourceSubtitle}
          sourceType={mapSourceType}
          destRouteLabel={mapDestRouteLabel}
          destRouteSubtitle={mapDestRouteSubtitle}
          mappingReviewCount={mappingReviewCount}
          confidenceThreshold={confidenceThreshold}
          rowCount={parsed?.row_count ?? sourceRowEstimate ?? undefined}
          sourceColumnCount={mapSourceColumnCount}
          llmUsed={llmMappingUsed}
          mappingProof={mappingProof}
          proofOpen={mappingProofOpen}
          onProofOpenChange={setMappingProofOpen}
          streamNames={isMultiStreamSource ? multiStreamNames : []}
          activeStream={mapActiveStream || primarySourceStream}
          streamsDiverge={mapStreamsDiverge}
          streamBusy={mapStreamBusy}
          onRematchAllStreams={
            isMultiStreamSource
              ? async () => {
                  setMapStreamBusy("all");
                  try {
                    const active = mapActiveStream || primarySourceStream;
                    const seeded: Record<string, EditableMapping[]> = {
                      ...streamMappings,
                      [active]: columnMappings,
                    };
                    for (const name of multiStreamNames) {
                      seeded[name] = await mapColumnsForStream(name);
                    }
                    setStreamMappings(seeded);
                    setColumnMappings(seeded[active] || []);
                    toast({
                      title: "Streams rematched",
                      message: `Mapped ${multiStreamNames.length} source streams to the destination.`,
                      tone: "success",
                    });
                  } finally {
                    setMapStreamBusy(null);
                  }
                }
              : undefined
          }
          onActiveStreamChange={(name) => {
            void (async () => {
              const current = mapActiveStream || primarySourceStream;
              let cached = streamMappings[name];
              setStreamMappings((prev) => ({ ...prev, [current]: columnMappings }));
              if (!cached?.length) {
                setMapStreamBusy(name);
                try {
                  cached = await mapColumnsForStream(name);
                  setStreamMappings((prev) => ({
                    ...prev,
                    [current]: columnMappings,
                    [name]: cached || [],
                  }));
                } finally {
                  setMapStreamBusy(null);
                }
              }
              setColumnMappings(cached?.length ? cached : []);
              setMapActiveStream(name);
            })();
          }}
          onChangeMappings={(next) => {
            setColumnMappings(next);
            const current = mapActiveStream || primarySourceStream;
            if (isMultiStreamSource && current) {
              setStreamMappings((prev) => ({ ...prev, [current]: next }));
            }
          }}
          onBack={() => (studioFlags.canvas ? backWizard() : setStep(STEP_DESTINATION))}
          onContinue={() => void goToPreflight()}
          initialFocusSource={mapFocusSource}
          identityFixBanner={mapIdentityBanner}
          onIdentityFixConsumed={() => {
            setMapFocusSource(null);
            setMapIdentityBanner(null);
          }}
          syncModeLabel={syncModeLabel}
          primaryKeyField={primaryKeyField}
          cursorField={cursorField}
          requiresPrimaryKey={requiresPrimaryKey}
          requiresCursor={requiresCursor}
          onOpenIdentitySettings={openIdentitySettings}
          uniqueKeySuggestions={uniqueKeySuggestions}
          compositeKeySuggestions={compositeKeySuggestions}
          onApplyPrimaryKey={applyPrimaryKeySuggestion}
          onClearPrimaryKey={clearPrimaryKey}
          sampleRows={(samplePreviewRows as Record<string, unknown>[]) || []}
          destEndpoint={destKindMode === "database" ? (currentDestinationEndpoint as Record<string, unknown>) : null}
          destProbeKey={currentDestinationProbeKey}
          destSchemaTypes={destSchemaMap}
          schemaPolicy={schemaPolicy}
          syncMode={syncMode}
          sourceObjectName={mapActiveStream || primarySourceStream || ""}
          transformSteps={shapeSteps}
          onAddComputedSteps={(steps) => {
            // Computed columns are Transform steps for this Map stream: add them
            // there (replacing the same column on the same stream) and preview.
            const stream = { table: mapActiveStream || primarySourceStream || "", tableCount: multiStreamNames.length };
            setShapeSteps((prev) => mergeComputedSteps(prev, steps, stream));
            setStep(STEP_SHAPE);
            toast({
              title: "Computed column added to Transform",
              message: "Preview it here, then continue to Map: the new column maps onto its destination.",
              tone: "info",
            });
          }}
        />
      )}

      {(step === STEP_MAP || (studioFlags.canvas && step === STEP_VALIDATE)) && !analyzing && columnMappings.length === 0 && (
        <div className="df2-transfer-step-panel">
          <EmptyState
            icon={mappingError ? "warning" : "map"}
            title={mappingError ? "Couldn't load column mappings" : "Preparing column mappings"}
            description={mappingError
              ? mappingErrorSummary(mappingError)
              : analysis?.columns.length
              ? "Analysis finished but mappings did not load — retry to map source columns to your destination."
              : "Configure your destination first, then we will fetch the existing schema and map source columns intelligently."}
            action={
              <button
                type="button"
                className="df2-btn df2-btn-primary"
                onClick={() => (analysis?.columns.length ? void goToMapping() : setStep(STEP_DESTINATION))}
              >
                {analysis?.columns.length ? "Retry mapping" : "Back to Destination"}
              </button>
            }
          />
          {mappingError && (
            <details className="df2-map-error-details">
              <summary>Details</summary>
              <p>{mappingError}</p>
            </details>
          )}
        </div>
      )}

      {(step === STEP_MAP || (studioFlags.canvas && step === STEP_VALIDATE)) && analyzing && !(studioFlags.canvas && columnMappings.length > 0) && (
        <div className="df2-transfer-step-panel df2-transfer-analyzing-panel">
          <div className="df2-card-body df2-analyzing">
            <Spinner size="lg" premium />
            <p className="df2-analyzing-title">Mapping source to destination…</p>
            <div className="df2-mapping-progress" role="progressbar" aria-valuemin={0} aria-valuemax={100} aria-valuenow={mappingProgress}>
              <div className="df2-mapping-progress-meta">
                <strong>{mappingProgress}%</strong>
                <span>{mappingPhase}</span>
              </div>
              <div className="df2-mapping-progress-track">
                <span className="df2-mapping-progress-fill" style={{ width: `${mappingProgress}%` }} />
              </div>
            </div>
          </div>
        </div>
      )}

      {step === STEP_SOURCE && !(studioFlags.canvas && transformOpen) && (
      <div className="df2-transfer-step-panel df2-transfer-step-viewport df2-source-step">
        <div className="df2-card-body">
          <div className="df2-transfer-step-split">
            <div className="df2-transfer-step-primary">
              {studioFlags.canvas && <h2 className="df2-flow-column-title">Source</h2>}
              <div className="df2-field">
                <label className="df2-label">Where is your data?</label>
                <SourceKindTiles
                  value={sourceKind}
                  hideHint={
                    (sourceKind === "file" && Boolean(parsed))
                    || (sourceKind === "database" && Boolean(sourceConnectorId || currentSourceColumns.length))
                    || (sourceKind === "cloud" && Boolean(cloudPath))
                  }
                  onChange={(kind) => {
                    resetSourceContractForUserChange();
                    setSourceKind(kind);
                    setSourceConnectorId("");
                    setTransferPlan(null);
                    setCloudPath("");
                  }}
                />
              </div>

          {sourceKind === "file" ? (
            <>
              <HiddenFileInput
                id="df2-source-file"
                ref={fileInputRef}
                accept=".json,.csv,.jsonl,.tsv,.parquet,.pdf,.docx,.html,.htm,.xlsx,.xls,.xml,.db,.sqlite,.sqlite3"
                disabled={uploading}
                onChange={handleFileSelect}
              />
              {uploadError && (
                <Callout
                  tone="danger"
                  variant="tint"
                  role="alert"
                  title={readWindowRefused ? "Read window refused" : "Couldn't read this file"}
                >
                  <p>{uploadError}</p>
                  {readWindowRefused && (
                    <p>The file and its previous read window are unchanged. Correct the declaration and apply again.</p>
                  )}
                </Callout>
              )}
              <label
                className="df2-policy-toggle df2-source-ocr-toggle"
                style={{ marginBottom: 8 }}
                onClick={(e) => e.stopPropagation()}
                // UX-41: product words for end users; install steps are the admin's (Help).
                title={
                  ocrStatus?.available === false
                    ? "Reading scanned PDFs is not set up on this Datawrap deployment. Ask your administrator to enable OCR."
                    : "Read scanned PDFs (no text layer) with text recognition."
                }
              >
                <input
                  type="checkbox"
                  checked={enableOcr && ocrStatus?.available !== false}
                  disabled={ocrStatus?.available === false}
                  aria-describedby="df2-source-ocr-status"
                  onChange={(e) => setEnableOcr(e.target.checked)}
                />
                <span>
                  <strong>OCR scanned PDFs</strong>
                  <small id="df2-source-ocr-status">
                    {ocrStatus?.available === false
                      ? "Not set up on this deployment — ask your administrator to enable OCR."
                      : ocrStatus?.available
                        ? "Ready — used when a PDF has no text layer."
                        : "Optional · used when a PDF has no text layer."}
                  </small>
                </span>
              </label>
              {file && parsed && offersReadWindow(parsed.file_type || "") && (
                <SourceReadWindowPanel
                  fileType={parsed.file_type || ""}
                  sheets={parsed.sheets ?? []}
                  applied={readOptions}
                  busy={uploading}
                  onApply={applyReadWindow}
                />
              )}
              {!replayJournal && restoredFileName && parsed && !file ? (
                <div className="df2-upload-result df2-upload-result-compact" data-testid="restored-job-source">
                  <div className="df2-upload-result-main">
                    <span className="df2-badge df2-badge-live df2-badge-filename" title={restoredFileName}>
                      <DtIcon name="check" size={14} /> {restoredFileName}
                    </span>
                    <span className="df2-upload-result-meta">
                      {parsed.row_count.toLocaleString()} rows · {parsed.columns.length} columns · the file this job read
                    </span>
                  </div>
                  <label htmlFor="df2-source-file" className="df2-btn df2-btn-sm" aria-disabled={uploading} title="Replace source file">
                    <DtIcon name="upload" size={14} /> Replace
                  </label>
                </div>
              ) : replayJournal && parsed && !file ? (
                <div className="df2-upload-result df2-upload-result-compact" data-testid="journal-replay-source">
                  <div className="df2-upload-result-main">
                    <span className="df2-badge df2-badge-live df2-badge-filename" title={replayJournal.sha256 ? `SHA-256 ${replayJournal.sha256}` : replayJournal.journal_id}>
                      <DtIcon name="check" size={14} /> Journal {replayJournal.journal_id}
                    </span>
                    <span className="df2-upload-result-meta">
                      {parsed.row_count.toLocaleString()} rows · {parsed.columns.length} columns · checksum verified · {replayJournal.storage?.durable ? "shared storage" : "this host only"}
                    </span>
                  </div>
                  <button
                    type="button"
                    className="df2-btn df2-btn-sm"
                    disabled={uploading}
                    onClick={() => { setParsed(null); setReplayJournal(null); }}
                    title="Use a file instead of this journal"
                  >
                    <DtIcon name="x" size={14} /> Clear
                  </button>
                </div>
              ) : file && parsed ? (
                <div className="df2-upload-result df2-upload-result-compact">
                  <div className="df2-upload-result-main">
                    <span className="df2-badge df2-badge-live df2-badge-filename" title={file.name}><DtIcon name="check" size={14} /> {file.name}</span>
                    <span className="df2-upload-result-meta">
                      {formatFileSize(file.size)} · {parsed.row_count.toLocaleString()} rows · {parsed.columns.length} columns
                    </span>
                  </div>
                  <label
                    htmlFor="df2-source-file"
                    className="df2-btn df2-btn-sm"
                    aria-disabled={uploading}
                    title="Replace source file"
                  >
                    <DtIcon name="upload" size={14} /> Replace
                  </label>
                </div>
              ) : (
              <label
                htmlFor="df2-source-file"
                className={`df2-upload df2-upload-studio ${dragOver ? "drag-over" : ""} ${uploading ? "is-loading" : ""}`}
                onDragOver={(e) => { e.preventDefault(); setDragOver(true); }}
                onDragLeave={() => setDragOver(false)}
                onDrop={handleDrop}
              >
                <div className="df2-upload-icon">
                  {uploading || analyzing ? <Spinner /> : <DtIcon name="upload" size={22} />}
                </div>
                <p className="df2-upload-title">
                  {uploading ? "Profiling source file…" : "Drop your data file here"}
                </p>
                <p className="df2-upload-hint">
                  {uploading ? "Parsing schema and sampling rows" : "or click to browse · max 250 MB"}
                </p>
                <div className="df2-upload-formats">
                  {UPLOAD_FORMATS.map((fmt) => (
                    <span key={fmt} className="df2-upload-format-chip">{fmt}</span>
                  ))}
                </div>
              </label>
              )}
              {!parsed && !uploading && (
                <div className="df2-upload-sample-row">
                  <span className="df2-label-hint">New to Datawrap?</span>
                  <button type="button" className="df2-btn df2-btn-sm df2-btn-ghost" onClick={() => void loadSampleDataset()}>
                    <DtIcon name="file" size={14} /> Load sample orders CSV
                  </button>
                </div>
              )}
              {(file || replayJournal || restoredFileName) && parsed && (
                <>
                  {["pdf", "docx", "html", "htm"].includes((parsed.file_type || "").toLowerCase()) && (
                    <p className="df2-label-hint" role="status">
                      Document source: {parsed.row_count.toLocaleString()} text chunk(s) with page/heading
                      provenance
                      {parsed.ocr_used
                        ? ` (OCR on ${parsed.ocr_page_count ?? 0} page(s))`
                        : ""}
                      . Pair with a vector destination (pgvector, Qdrant, Weaviate, Pinecone, or Milvus)
                      in Destination → Advanced for RAG embed.
                    </p>
                  )}
                  {parsed.validation && !parsed.validation.ok && (
                    <div className="df2-csv-validation-alert" role="alert">
                      <DtIcon name="alert" size={16} />
                      <div>
                        <strong>{parsed.validation.issue_count} type mismatch{parsed.validation.issue_count === 1 ? "" : "es"} detected</strong>
                        <p>
                          Scanned {parsed.validation.rows_scanned.toLocaleString()} rows
                          {parsed.validation.full_scan === false && " (sample scan for large file)"}.
                          Fix source data or adjust column types in the Map step.
                        </p>
                        <ul className="df2-csv-validation-issues">
                          {parsed.validation.issues.slice(0, 6).map((issue) => (
                            <li key={issue}>{issue}</li>
                          ))}
                          {parsed.validation.issues.length > 6 && (
                            <li>+{parsed.validation.issues.length - 6} more issues</li>
                          )}
                        </ul>
                      </div>
                    </div>
                  )}
                </>
              )}
            </>
          ) : sourceKind === "cloud" ? (
            connectorsLoading && cloudSourceConnectors.length === 0 ? (
              <LoadingBlock
                title="Loading cloud connectors"
                hint="Fetching saved S3, GCS, and Azure connections…"
                size="sm"
              />
            ) : connectorsError && cloudSourceConnectors.length === 0 ? (
              <ConnectorListStatus compact {...connectorStatus} />
            ) : cloudSourceConnectors.length === 0 ? (
              <EmptyState
                icon="connectors"
                title="No cloud storage connectors"
                description="Add an S3, GCS, or Azure Blob connector first, then return here to pick a path."
                compact
              />
            ) : (
              <>
                <div className="df2-form-row">
                  <ConnectorSelect
                    id="cloud-source-connector"
                    label="Cloud connector"
                    value={sourceConnectorId}
                    onChange={setSourceConnectorId}
                    connectors={cloudSourceConnectors}
                    placeholder="Select S3 / GCS / Azure…"
                  />
                  <div className="df2-field df2-field-flex">
                    <label className="df2-label">Object path / prefix</label>
                    <input
                      className="df2-input"
                      value={cloudPath}
                      onChange={(e) => {
                        resetSourceContractForUserChange();
                        setCloudPath(e.target.value);
                      }}
                      placeholder="s3://bucket/path/orders.jsonl"
                    />
                  </div>
                </div>
                <p className="df2-label-hint" style={{ marginTop: 8 }}>
                  Datawrap will detect format from the object key and profile schema on continue.
                </p>
              </>
            )
          ) : connectorsLoading && dbSourceConnectors.length === 0 ? (
            <LoadingBlock
              title="Loading database connectors"
              hint="Fetching your saved MongoDB, PostgreSQL, and warehouse connections…"
              size="sm"
            />
          ) : connectorsError && dbSourceConnectors.length === 0 ? (
            <ConnectorListStatus compact {...connectorStatus} />
          ) : dbSourceConnectors.length === 0 ? (
            <EmptyState
              icon="connectors"
              title="No database connectors"
              description="Add a PostgreSQL, MySQL, MongoDB, or warehouse connector first."
              compact
            />
          ) : (
            <div className="df2-source-endpoint">
              <div className="df2-source-endpoint-fields">
                <ConnectorSelect
                  id="source-connector"
                  label="Source connector"
                  value={sourceConnectorId}
                  onChange={(id) => {
                    resetSourceContractForUserChange();
                    setSourceConnectorId(id);
                  }}
                  connectors={dbSourceConnectors}
                  placeholder="Select connector…"
                  hint="Saved connection (host, database, credentials)."
                />
                {dialectOffersSqlExtract(sourceConnector?.type) && (
                  <div className="df2-field df2-source-read-mode">
                    <label className="df2-label" htmlFor="source-read-mode">
                      Source extract
                    </label>
                    <FilterTabs<SourceReadMode>
                      ariaLabel="Source extract"
                      value={sourceReadMode}
                      onChange={setSourceReadMode}
                      items={[
                        { id: "table", label: "Table" },
                        ...(dialectOffersQuery(sourceConnector?.type)
                          ? [{ id: "query" as const, label: "SQL query" }]
                          : []),
                        ...(dialectOffersProcedures(sourceConnector?.type)
                          ? [{ id: "procedure" as const, label: "Stored procedure" }]
                          : []),
                      ]}
                    />
                    <span className="df2-label-hint">
                      {sourceReadMode === "procedure"
                        ? "Execute one CALL/EXEC, map the result set, remap extra columns on Map."
                        : sourceReadMode === "query"
                          ? "One read-only SELECT/WITH. Result columns map on the next step. Not CDC."
                          : "Read a table or view. Query and stored procedure are result-set snapshots, not CDC."}
                    </span>
                  </div>
                )}
                {isCallableSourceMode(sourceReadMode) && dialectOffersSqlExtract(sourceConnector?.type) ? (
                <div className="df2-field df2-source-procedure">
                  <SqlEditor
                    id="source-procedure-input"
                    label={sourceReadMode === "query" ? "SQL query" : "Stored procedure"}
                    value={procedureCall}
                    onChange={setProcedureCall}
                    mode={sourceReadMode === "query" ? "query" : "procedure"}
                    dialect={sourceConnector?.type}
                    bound={procedureParams}
                    placeholder={
                      sourceReadMode === "query"
                        ? queryHint(sourceConnector?.type)
                        : procedureHint(sourceConnector?.type)
                    }
                    hint="One statement. :name binds below, or quoted/numeric literals. Extra result columns stay on Map — never silent drop."
                    rows={6}
                    bindInsert={bindSqlInsert}
                  />
                  {bindNamesFromSql(procedureCall).length > 0 && (
                    <div className="df2-source-bind-params">
                      {bindNamesFromSql(procedureCall).map((name) => (
                        <div className="df2-field" key={name}>
                          <label className="df2-label" htmlFor={`bind-${name}`}>
                            :{name}
                          </label>
                          <input
                            id={`bind-${name}`}
                            className="df2-input"
                            value={procedureParams[name] ?? ""}
                            onChange={(e) =>
                              setProcedureParams((prev) => ({ ...prev, [name]: e.target.value }))
                            }
                            placeholder="Bound value"
                            autoComplete="off"
                            spellCheck={false}
                          />
                        </div>
                      ))}
                    </div>
                  )}
                </div>
                ) : (
                <div className="df2-field df2-source-stream-field">
                  <ObjectNameCombobox
                    id="source-stream-input"
                    label={sourceConnector?.type === "mongodb" ? "Collection(s)" : "Table(s)"}
                    value={sourceConnector?.type === "mongodb" ? sourceCollection : sourceTable}
                    onChange={(next) => {
                      resetSourceContractForUserChange();
                      if (sourceConnector?.type === "mongodb") setSourceCollection(next);
                      else setSourceTable(next);
                    }}
                    options={sourceObjectNames}
                    loading={sourceIntrospecting && sourceObjectNames.length === 0}
                    allowCreate={false}
                    searchCatalog={sourceCatalogSearch}
                    objectNoun={sourceConnector?.type === "mongodb" ? "collection" : "table"}
                    placeholder={
                      sourceConnector?.type === "mongodb"
                        ? "Pick a collection that exists"
                        : sourceConnector?.type === "dynamodb"
                          ? sourceConnector.database || "orders"
                          : "Pick a table that exists"
                    }
                    emptyHint="Studio will not invent a table that does not exist. Type an existing name or wait for the catalog."
                  />
                  <span className="df2-label-hint">
                    {sourceConnector?.type === "mongodb"
                      ? "One collection, or several separated by commas. Missing names refuse Map."
                      : "One table, or several separated by commas. A name that is not on this source refuses Map."}
                  </span>
                </div>
                )}
              </div>

              <StudioFlagBanner
                error={studioFlags.error}
                optIn={studioFlags.schemaOptIn}
                onOptIn={studioFlags.optInSchema}
                kind="schema"
              />
              <TransferSourceSchemaPanel
                schemaBrowser={studioFlags.schemaBrowser}
                sourceKind={sourceKind}
                connectorId={sourceConnectorId}
                connectorType={sourceConnector?.type}
                readMode={sourceReadMode}
                setSourceTable={(value) => {
                  resetSourceContractForUserChange();
                  setSourceTable(value);
                }}
                setSourceCollection={(value) => {
                  resetSourceContractForUserChange();
                  setSourceCollection(value);
                }}
                onInsertText={insertSql}
              />

              {!isCallableSourceMode(sourceReadMode) && (
              <div className="df2-source-multistream">
                <div className="df2-source-multistream-head">
                  <DtIcon name="table" size={15} />
                  <strong>
                    {isMultiStreamSource
                      ? `${multiStreamNames.length} streams`
                      : "Stream selection"}
                  </strong>
                </div>
                <p>
                  {isMultiStreamSource
                    ? "Each name is its own table, with its own watermark, mapping, and transform."
                    : "Use commas for multi-table sync (example: sessions, users). Each table is its own stream."}
                </p>
                {isMultiStreamSource && (
                  <ul className="df2-source-stream-chips" aria-label="Streams to sync">
                    {multiStreamNames.map((name, i) => {
                      const preview = streamPreviews.find((s) => s.name === name);
                      return (
                        <li
                          key={`${name}-${i}`}
                          className={
                            preview?.status === "error" ? "is-error"
                              : preview?.status === "ok" ? "is-ok"
                                : i === 0 ? "is-primary" : undefined
                          }
                        >
                          <span>{name}</span>
                          {preview?.status === "ok" && <em>ready</em>}
                          {preview?.status === "error" && <em>failed</em>}
                          {preview?.status === "loading" && <em>reading…</em>}
                        </li>
                      );
                    })}
                  </ul>
                )}
                {isMultiStreamSource && (dialectOffersProcedures(sourceConnector?.type) || dialectOffersQuery(sourceConnector?.type)) && (
                  <div className="df2-stream-procedures">
                    <p className="df2-label-hint">
                      Optional extract for each table. Leave it blank to copy the table.
                      One statement is not reused on the others.
                    </p>
                    <details className="df2-stream-extract-note">
                      <summary>What you can write</summary>
                      <p>
                        A CALL, a function (<code>SELECT * FROM schema.fn()</code>), or one
                        read-only SELECT. Use quoted literals. A procedure that joins
                        these tables is one extract: switch Source extract to Stored
                        procedure and paste that CALL. A destination CALL or
                        INSERT/MERGE is in Destination → Advanced.
                      </p>
                    </details>
                    {multiStreamNames.map((streamName) => {
                      const fields = resolveStreamFields(
                        streamName,
                        streamFields,
                        cursorField,
                        primaryKeyField,
                        cursorSemantics,
                      );
                      return (
                        <label className="df2-label" htmlFor={`src-extract-${streamName.replace(/[^A-Za-z0-9_-]/g, "-")}`} key={`src-extract-${streamName}`}>
                          {streamName}
                          <textarea
                            id={`src-extract-${streamName.replace(/[^A-Za-z0-9_-]/g, "-")}`}
                            className="df2-input"
                            rows={2}
                            spellCheck={false}
                            value={fields.sourceProcedure || ""}
                            placeholder={streamExtractPlaceholder(
                              streamName,
                              dialectOffersProcedures(sourceConnector?.type),
                            )}
                            onChange={(e) => {
                              const value = e.target.value;
                              setStreamFields((prev) => ({
                                ...prev,
                                [streamName]: {
                                  ...prev[streamName],
                                  cursorField: prev[streamName]?.cursorField ?? cursorField,
                                  primaryKeyField: prev[streamName]?.primaryKeyField ?? primaryKeyField,
                                  cursorSemantics: prev[streamName]?.cursorSemantics ?? cursorSemantics,
                                  sourceProcedure: value,
                                },
                              }));
                            }}
                          />
                        </label>
                      );
                    })}
                  </div>
                )}
              </div>
              )}
            </div>
          )}

            </div>

            <div className="df2-transfer-step-secondary">
              <SourceStepAside
                sourceKind={sourceKind}
                parsed={parsed}
                samplePreviewRows={samplePreviewRows}
                sourceConnector={sourceConnector}
                sourceColumns={currentSourceColumns}
                sourceSchema={currentSourceSchema}
                cloudPath={cloudPath}
                dbConnectors={dbSourceConnectors}
                cloudConnectors={cloudSourceConnectors}
                uploading={uploading}
                sourceIntrospecting={sourceIntrospecting}
                sourceIntrospectError={sourceIntrospectError}
                sourceIntrospectErrorCode={sourceIntrospectErrorCode}
                onRetrySourceIntrospect={retrySourceIntrospect}
                sourceObjectNames={sourceObjectNames}
                onPickSourceObject={(name) => {
                  resetSourceContractForUserChange();
                  sourceIntrospectGateRef.current = { key: "", status: "idle" };
                  if (sourceConnector?.type === "mongodb") setSourceCollection(name);
                  else setSourceTable(name);
                }}
                sourceObjectLabel={
                  sourceKind === "cloud"
                    ? cloudPath.trim()
                    : isMultiStreamSource
                      ? `${primarySourceStream} (+${multiStreamNames.length - 1} more)`
                      : primarySourceStream || (
                        sourceConnector?.type === "mongodb"
                          ? sourceCollection || sourceTable
                          : sourceTable
                      )
                }
                streamNames={sourceKind === "database" ? multiStreamNames : undefined}
                streamPreviews={sourceKind === "database" ? streamPreviews : undefined}
                activeStreamTab={activeStreamTab}
                onActiveStreamTabChange={setActiveStreamTab}
              />
            </div>
          </div>
        </div>

        {(() => {
          const fileReady = sourceKind === "file" && !!parsed;
          const connectorReady =
            isConnectorSource && (sourceKind === "database" ? dbSourceConnectors.length > 0 : cloudSourceConnectors.length > 0);
          if (!fileReady && !connectorReady) return null;
          const baseHint = fileReady
            ? "Source profiled — choose where data should land next."
            : sourceKind === "cloud"
              ? "Select connector and path to continue"
              : isCallableSourceMode(sourceReadMode)
                ? (currentSourceColumns.length || analysis?.columns.length
                    ? "Result set profiled — choose where data should land next."
                    : sourceReadMode === "query"
                      ? "Enter a read-only SELECT. Preview the result set, then continue."
                      : "Enter a CALL/EXEC. Preview the result set, then continue.")
                : isMultiStreamSource
                  ? (multiStreamUnread
                    ? "No stream schema was read. Fix the connector, then retry."
                    : streamPreviews.some((s) => s.status === "error")
                      ? `${streamPreviews.filter((s) => s.status === "ok").length} of ${multiStreamNames.length} streams ready — continue to pick a destination`
                      : `${multiStreamNames.length} streams selected — continue to pick a destination`)
                  : "";
          const disabled = fileReady ? uploading : !canConfigureDest || sourceIntrospecting;
          // UX-9: the hint must agree with the button — never "select a table"
          // beside an enabled Continue.
          const hint = baseHint
            || (sourceIntrospecting
              ? "Reading the source schema…"
              : disabled
                ? "Select connector and table/collection to continue"
                : "Source selected — continue to pick a destination.");
          return (
            <div className="df2-card-footer df2-wizard-footer df2-step-footer">
              <span className="df2-label-hint">{hint}</span>
              <StepPrimaryButton
                disabled={disabled}
                busy={sourceIntrospecting}
                loadingLabel="Reading schema…"
                onClick={() => void proceedToDestination()}
              >
                Continue to Destination
              </StepPrimaryButton>
            </div>
          );
        })()}
      </div>
      )}

      {step === STEP_DESTINATION && !(studioFlags.canvas && transformOpen) && (
      <div className="df2-transfer-step-panel df2-transfer-step-viewport df2-dest-step">
        <div className="df2-card-body">
          <div className="df2-dest-step-layout">
            <div className="df2-dest-step-left">
              {studioFlags.canvas && <h2 className="df2-flow-column-title">Destination</h2>}
              <div className="df2-dest-toolbar">
                <div className="df2-field df2-dest-mode-field">
                  <label className="df2-label">{studioFlags.canvas ? "Write as" : "Mode"}</label>
                  <div className="df2-dest-mode-row">
                    <div className="df2-dest-mode-toggle" role="tablist" aria-label="Destination mode">
                      <button
                        type="button"
                        role="tab"
                        aria-selected={destKindMode === "database"}
                        className={`df2-dest-mode-btn${destKindMode === "database" ? " active" : ""}`}
                        onClick={() => {
                          setDestKindMode("database");
                          resetRouteForDestinationChange();
                        }}
                      >
                        Database
                      </button>
                      {/* The label is fixed: an unavailable tab says so by looking
                          disabled, and the reason is the hint under the control
                          (and this tab's title and description), never tab text. */}
                      <button
                        type="button"
                        role="tab"
                        aria-selected={destKindMode === "file_export"}
                        className={`df2-dest-mode-btn${destKindMode === "file_export" ? " active" : ""}${fileExportRefused ? " is-unavailable" : ""}`}
                        aria-disabled={fileExportRefused || undefined}
                        aria-describedby={fileExportUnavailable ? "dest-mode-hint" : undefined}
                        title={fileExportUnavailable
                          ? [fileExportUnavailable.reason, fileExportUnavailable.message].filter(Boolean).join(": ")
                          : undefined}
                        onClick={() => {
                          if (fileExportRefused) return;
                          setDestKindMode("file_export");
                          resetRouteForDestinationChange();
                        }}
                      >
                        File export
                      </button>
                    </div>
                    <Button
                      variant="secondary"
                      className="df2-dest-advanced-btn"
                      onClick={() => setAdvancedOpen(true)}
                      leadingIcon={<DtIcon name="settings" size={16} />}
                      title="Advanced settings — sync mode, primary key, cursor, schema drift, and write policies"
                    >
                      Advanced
                    </Button>
                  </div>
                  {fileExportUnavailable && (
                    <p className="df2-label-hint df2-dest-mode-hint" id="dest-mode-hint" data-testid="dest-mode-hint">
                      File export: {fileExportUnavailable.reason}
                    </p>
                  )}
                </div>
              </div>

              {destKindMode === "file_export" ? (
                <div className="df2-field df2-dest-export-format">
                  <label className="df2-label" htmlFor="dest-export-format">Export format</label>
                  <select
                    id="dest-export-format"
                    className="df2-input df2-dest-export-select"
                    value={exportFormat}
                    onChange={(e) => {
                      setExportFormat(e.target.value);
                      setTransferPlan(null);
                    }}
                  >
                    {liveExportFormats.map((f) => (
                      <option key={f.id} value={f.id}>{f.label}</option>
                    ))}
                  </select>
                  {fileExportUnavailable?.message && (
                    <p className="df2-label-hint" role="note">
                      {fileExportUnavailable.message}
                    </p>
                  )}
                  {formulaGuardApplies(exportFormat) && (
                    <FormulaProtectionToggle
                      id="dest-export-formula"
                      className="df2-dest-export-formula"
                      checked={exportFormulaProtection}
                      onChange={setExportFormulaProtection}
                      help={FILE_EXPORT_FORMULA_PROTECTION_HELP}
                    />
                  )}
                  {tsvNullApplies({ kind: "file_export", format: exportFormat }) && (
                    <TsvNullMarkerField id="dest-export-tsv-null" value={tsvNullMarker} onChange={setTsvNullMarker} />
                  )}
                </div>
              ) : (
                <DestinationPicker
                  connectors={transferDestConnectors}
                  {...connectorStatus}
                  connectorId={connectorId}
                  destType={destType}
                  liveDestTypes={liveDestTypes}
                  unavailableDestTypes={unavailableDestTypes}
                  onSelectConnector={applyConnectorSelection}
                  onSelectManual={() => {
                    setConnectorId("");
                    resetRouteForDestinationChange();
                  }}
                  onSelectType={(type) => {
                    resetRouteForDestinationChange();
                    setDestType(type);
                    setConnectorId("");
                    setTargetCollection("");
                    setDestHost(getConnectorDefaults(type).host);
                    setDestPort(defaultPortForType(type));
                    setDestConnectionString("");
                    setDestSchema(defaultSchemaForDriver(type));
                    if (resolveDriverType(type) === "iceberg") {
                      setTargetDb("");
                    }
                  }}
                />
              )}
              {destKindMode !== "file_export" && (() => {
                const note = localVariantNoteFor(localVariantNotes, destType, destDriverType);
                return note ? (
                  <p className="df2-label-hint" role="note" title={note.message}>
                    {note.variant}: {note.reason}. {note.message}
                  </p>
                ) : null;
              })()}
            </div>

            <div className="df2-dest-step-right">
          {destKindMode === "file_export" ? (
            <div className="df2-field">
              <label className="df2-label">Output path (optional)</label>
              <input
                className="df2-input"
                value={destOutputPath}
                onChange={(e) => setDestOutputPath(e.target.value)}
                placeholder={`exports/my-export.${exportFormat || "json"} — leave empty for server exports folder`}
              />
              <p className="df2-label-hint">
                Leave empty to generate a downloadable {exportFormat.toUpperCase()} file in the server exports folder.
              </p>
            </div>
          ) : (
            <>
          {!connectorId && destType && destType !== "bigquery" && destDriverType === "iceberg" && (
          <div className="df2-dest-section df2-dest-manual-fields df2-dest-iceberg">
            <label className="df2-label">Iceberg catalog</label>
            <p className="df2-label-hint" style={{ marginTop: 0 }}>
              Overwrite leftover MERGE deletes dest keys not in a complete source snapshot
              (file-footer COUNT). Incremental leftover MERGE is a hard no-op. REST commits
              through RestCatalog. Glue and Nessie stay Planned.
            </p>
            <div className="df2-form-row" role="radiogroup" aria-label="Iceberg catalog kind">
              <label className="df2-label">
                <input
                  type="radio"
                  name="dest-iceberg-catalog"
                  checked={destIcebergCatalogMode === "filesystem"}
                  onChange={() => setDestIcebergCatalogMode("filesystem")}
                />
                {" "}Warehouse path
              </label>
              <label className="df2-label">
                <input
                  type="radio"
                  name="dest-iceberg-catalog"
                  checked={destIcebergCatalogMode === "rest"}
                  onChange={() => setDestIcebergCatalogMode("rest")}
                />
                {" "}REST catalog
              </label>
            </div>
            {destIcebergCatalogMode === "filesystem" ? (
            <div className="df2-form-row">
              <div className="df2-field df2-field-flex">
                <label className="df2-label" htmlFor="dest-iceberg-warehouse">Warehouse path</label>
                <input
                  id="dest-iceberg-warehouse"
                  className="df2-input"
                  value={destConnectionString}
                  onChange={(e) => setDestConnectionString(e.target.value)}
                  placeholder="/data/iceberg-warehouse or file:///mnt/lake"
                />
              </div>
            </div>
            ) : (
            <div className="df2-form-row">
              <div className="df2-field df2-field-flex">
                <label className="df2-label" htmlFor="dest-iceberg-rest-uri">REST catalog URI</label>
                <input
                  id="dest-iceberg-rest-uri"
                  className="df2-input"
                  value={destConnectionString}
                  onChange={(e) => setDestConnectionString(e.target.value)}
                  placeholder="http://127.0.0.1:8181"
                />
              </div>
              <div className="df2-field df2-field-flex">
                <label className="df2-label" htmlFor="dest-iceberg-rest-warehouse">Warehouse</label>
                <input
                  id="dest-iceberg-rest-warehouse"
                  className="df2-input"
                  value={destWarehouse}
                  onChange={(e) => setDestWarehouse(e.target.value)}
                  placeholder="file:///mnt/lake or s3://bucket/wh"
                />
              </div>
            </div>
            )}
          </div>
          )}

          {!connectorId && destType && destType !== "bigquery" && destDriverType !== "iceberg" && (
          <div className="df2-dest-section df2-dest-manual-fields">
            <label className="df2-label">Connection</label>
            <div className="df2-dest-manual-grid">
              {(destDriverType === "mongodb" || isGenericSql(destType) || ["mysql", "postgresql", "redshift", "sqlite"].includes(destDriverType)) && (
                <div className="df2-field df2-dest-manual-span">
                  <label className="df2-label">Connection string (optional)</label>
                  <input
                    className="df2-input"
                    value={destConnectionString}
                    onChange={(e) => {
                      setDestConnectionString(e.target.value);
                      if (isFileDatabase) {
                        const path = fileDatabasePathFromUrl(e.target.value);
                        if (path) setTargetDb(path);
                      }
                    }}
                    placeholder={destDriverType === "mongodb" ? "mongodb://localhost:27017/" : getGenericSqlPlaceholder(destType)}
                  />
                </div>
              )}
              {!isFileDatabase && (<>
              <div className="df2-field">
                <label className="df2-label">
                  {destDriverType === "pinecone" ? "Index host" : "Host"}
                </label>
                <input
                  className="df2-input"
                  value={destHost}
                  onChange={(e) => setDestHost(e.target.value)}
                  placeholder={
                    destDriverType === "pinecone"
                      ? "my-index-xxxx.svc.pinecone.io"
                      : destDriverType === "weaviate" || destDriverType === "milvus"
                        ? "localhost"
                        : undefined
                  }
                />
              </div>
              {destDriverType !== "pinecone" && (
              <div className="df2-field df2-field-sm">
                <label className="df2-label">Port</label>
                <input type="number" className="df2-input" value={destPort} onChange={(e) => setDestPort(Number(e.target.value))} />
              </div>
              )}
              {destDriverType === "snowflake" && (
                <div className="df2-field">
                  <label className="df2-label">Warehouse</label>
                  <input className="df2-input" value={destWarehouse} onChange={(e) => setDestWarehouse(e.target.value)} placeholder="COMPUTE_WH" />
                </div>
              )}
              {destType !== "mongodb" && (
                <div className="df2-dest-manual-creds">
                  {destDriverType !== "pinecone" && destDriverType !== "qdrant" && destDriverType !== "weaviate" && (
                  <div className="df2-field">
                    <label className="df2-label">Username</label>
                    <input className="df2-input" value={destUsername} onChange={(e) => setDestUsername(e.target.value)} placeholder={destDriverType === "milvus" ? "root" : undefined} />
                  </div>
                  )}
                  <div className="df2-field">
                    <label className="df2-label">
                      {["pinecone", "qdrant", "weaviate"].includes(destDriverType) ? "API key" : "Password"}
                    </label>
                    <input type="password" className="df2-input" value={destPassword} onChange={(e) => setDestPassword(e.target.value)} placeholder={destDriverType === "milvus" ? "Milvus" : undefined} />
                  </div>
                </div>
              )}
              </>)}
            </div>
          </div>
          )}

          {connectorId && selectedDestConnector && (
            <p className="df2-connector-hint">
              Using <strong>{selectedDestConnector.name}</strong>
              {resolveDriverType(selectedDestConnector.type) === "iceberg"
                ? ` · warehouse ${selectedDestConnector.connection_string || selectedDestConnector.database || "(unset)"}`
                : ` (${selectedDestConnector.host}:${selectedDestConnector.port})`}
            </p>
          )}

          {destType ? (
            <>
          <div className="df2-dest-section df2-dest-target-fields df2-dest-right-section">
            <div className="df2-dest-target-head">
              <label className="df2-label" id="dest-target-location-label">
                Target location
              </label>
              {destObjectNames.length > 0 && !destSchemaLoading && (
                <span className="df2-dest-target-count" aria-live="polite">
                  {destObjectNames.length} existing{" "}
                  {destDriverType === "mongodb" ? "collection" : "table"}
                  {destObjectNames.length === 1 ? "" : "s"}
                </span>
              )}
            </div>
            <div
              className={`df2-dest-target-grid${
                destDriverType === "bigquery"
                  ? " has-dataset"
                  : destDriverType === "snowflake"
                    || destDriverType.includes("mssql")
                    || getGenericSqlGroup(destType) === "postgresql+psycopg2"
                    ? " has-schema"
                    : ""
              }`}
              role="group"
              aria-labelledby="dest-target-location-label"
            >
              <div className="df2-field">
                <label className="df2-label" htmlFor="dest-db">
                  {destDriverType === "bigquery"
                    ? "GCP Project ID"
                    : destDriverType === "dynamodb"
                      ? "AWS region or local endpoint"
                      : destDriverType === "iceberg"
                        ? "Namespace (optional)"
                        : destDriverType === "pinecone" || destDriverType === "qdrant" || destDriverType === "weaviate" || destDriverType === "milvus"
                          ? "Unused (optional)"
                          : isFileDatabase
                            ? "Database file path"
                            : "Database"}
                </label>
                <input
                  id="dest-db"
                  className="df2-input"
                  value={destDriverType === "iceberg" ? destSchema : targetDb}
                  onChange={(e) => {
                    if (destDriverType === "iceberg") setDestSchema(e.target.value);
                    else setTargetDb(e.target.value);
                  }}
                  placeholder={
                    destDriverType === "bigquery"
                      ? "my-gcp-project"
                      : destDriverType === "dynamodb"
                        ? "us-east-1"
                        : destDriverType === "iceberg"
                          ? "analytics"
                          : destDriverType === "milvus"
                            ? "default"
                            : isFileDatabase
                              ? `/data/warehouse.${destDriverType === "duckdb" ? "duckdb" : "sqlite"}`
                              : "test_db"
                  }
                  autoComplete="off"
                  spellCheck={false}
                />
              </div>
              {destDriverType === "bigquery" && (
                <div className="df2-field">
                  <label className="df2-label" htmlFor="dest-dataset">Dataset</label>
                  <input
                    id="dest-dataset"
                    className="df2-input"
                    value={destSchema}
                    onChange={(e) => setDestSchema(e.target.value)}
                    placeholder="analytics"
                    autoComplete="off"
                    spellCheck={false}
                  />
                </div>
              )}
              <ObjectNameCombobox
                id="dest-col"
                label={
                  destDriverType === "mongodb"
                    ? "Collection"
                    : destDriverType === "dynamodb"
                      ? "DynamoDB table"
                      : destDriverType === "iceberg"
                        ? "Iceberg table"
                        : destDriverType === "pinecone"
                          ? "Namespace"
                          : destDriverType === "weaviate"
                            ? "Class name"
                            : destDriverType === "qdrant" || destDriverType === "milvus"
                              ? "Collection"
                              : "Table"
                }
                value={targetCollection}
                options={destObjectNames}
                loading={destSchemaLoading && !targetCollection.trim()}
                objectNoun={destDriverType === "mongodb" ? "collection" : "table"}
                placeholder={
                  destDriverType === "mongodb"
                    ? "Pick collection or type new"
                    : destDriverType === "dynamodb"
                      ? "orders"
                      : destDriverType === "iceberg"
                        ? "orders"
                        : destDriverType === "pinecone"
                          ? "default"
                          : destDriverType === "weaviate"
                            ? "DatawrapChunk"
                            : destDriverType === "qdrant" || destDriverType === "milvus"
                              ? "chunks"
                              : "Pick table or type new name"
                }
                emptyHint={
                  destDriverType === "mongodb"
                    ? "No collections discovered yet — type a name to create."
                    : "No tables discovered yet — type a name to create."
                }
                onChange={(next) => {
                  setTargetCollection(next);
                  // Do not claim existence for a name we have not probed yet.
                  proveDestTableExists(null);
                  setDestColumns([]);
                  setDestSchemaMap({});
                  // The destination side of every row described the old table.
                  // Keeping it showed "city VARCHAR(6) [exists]" for a table that
                  // had never been probed.
                  setColumnMappings((prev) => prev.map(markMappingDestUnread));
                  setPreflight(null);
                  setPreflightError("");
                  setValidatedContractKey(null);
                  setCellPreview(null);
                }}
              />
              {tsvNullApplies({ kind: "database", type: destDriverType, objectName: targetCollection }) && (
                <TsvNullMarkerField id="dest-object-tsv-null" value={tsvNullMarker} onChange={setTsvNullMarker} />
              )}
              {(destDriverType === "snowflake"
                || destDriverType.includes("mssql")
                || getGenericSqlGroup(destType) === "postgresql+psycopg2") && (
                <div className="df2-field df2-dest-target-schema">
                  <label className="df2-label" htmlFor="dest-schema">Schema</label>
                  <input
                    id="dest-schema"
                    className="df2-input"
                    value={destSchema}
                    onChange={(e) => setDestSchema(e.target.value)}
                    placeholder={destDriverType === "snowflake" ? "PUBLIC" : destDriverType.includes("mssql") ? "dbo" : "public"}
                    autoComplete="off"
                    spellCheck={false}
                  />
                </div>
              )}
            </div>
            <DestProcedurePanel
              destType={destDriverType || destType}
              destWriteMode={destWriteMode}
              onDestWriteMode={setDestWriteMode}
              destProcedureCall={destProcedureCall}
              onDestProcedureCall={setDestProcedureCall}
              destQuerySql={destQuerySql}
              onDestQuerySql={setDestQuerySql}
              destProcedureParams={destProcedureParams}
              onDestProcedureParams={setDestProcedureParams}
              destProcedureBefore={destProcedureBefore}
              onDestProcedureBefore={setDestProcedureBefore}
              destProcedureAfter={destProcedureAfter}
              onDestProcedureAfter={setDestProcedureAfter}
              sourceColumns={currentSourceColumns}
              paramMap={destProcedureParamMap}
              onParamMap={setDestProcedureParamMap}
            />
            {/* Status when probing / resolved — including pending unknown existence */}
            {destDriverType !== "dynamodb"
              && (destSchemaLoading
                || destTableExists === true
                || destTableExists === false
                || (Boolean(targetCollection.trim()) && destTableExists == null && !destSchemaLoading)) && (
              <div
                className={`df2-dest-target-status${
                  destSchemaLoading
                    ? " is-loading"
                    : destTableExists === true
                      ? " is-existing"
                      : destTableExists === false
                        ? " is-create"
                        : " is-pending"
                }`}
                aria-live="polite"
                role="status"
              >
                {destSchemaLoading ? (
                  <>
                    <Spinner size="sm" label="Analyzing destination schema" />
                    <p>
                      <strong>Checking destination…</strong> Looking up{" "}
                      <code>{targetDb ? `${targetDb}.` : ""}{targetCollection.trim() || "table"}</code>
                      {" "}(column types only — no row scan).
                      {destDriverType === "snowflake" ? (
                        <>
                          {" "}If the warehouse is suspended, Snowflake is waking it
                          (often 20–60s), then one <code>DESC TABLE</code>.
                          {String(targetDb || "").toUpperCase() === "SNOWFLAKE_SAMPLE_DATA" ? (
                            <>
                              {" "}<code>SNOWFLAKE_SAMPLE_DATA</code> is a shared
                              sample catalog (usually read-only) — destination
                              tables normally live in your own database.
                            </>
                          ) : null}
                        </>
                      ) : null}
                    </p>
                  </>
                ) : destTableExists === true ? (
                  <>
                    <DtIcon name="database" size={14} />
                    <p>
                      <strong>Existing table detected</strong>
                      {targetCollection.trim() ? <> — <code>{targetCollection.trim()}</code></> : null}
                      . This is not create-new. The object already exists
                      (even if a prior run wrote 0 rows).{" "}
                      {syncModeHonestyLine(syncMode, destTableExists, destType, destKindMode)}
                      {" "}To start a new table, type a name that does not exist.
                      {syncMode === "full_refresh_overwrite"
                        ? " Open Advanced to switch append or incremental."
                        : " Open Advanced to switch overwrite or incremental."}
                      {destColumns.length > 0 ? (
                        <> · {destColumns.length} live columns loaded.</>
                      ) : (
                        <> · Column metadata pending — load the columns before Map invents create-new.</>
                      )}
                    </p>
                  </>
                ) : destTableExists === false ? (
                  <>
                    <DtIcon name="info" size={14} />
                    <p>
                      <strong>
                        {destDriverType === "mongodb" ? "Collection not found." : "Table not found."}
                      </strong>{" "}
                      Datawrap will create it automatically on first write.
                    </p>
                  </>
                ) : (
                  <>
                    <DtIcon name="database" size={14} />
                    <p>
                      <strong>Destination not confirmed yet.</strong> Map stays schema-pending until the
                      table is found or confirmed missing (no invent create-new).
                      {destConnectionError ? <> · {destConnectionError}</> : null}
                    </p>
                    <Button
                      size="sm"
                      variant="primary"
                      disabled={destSchemaLoading}
                      onClick={() => void loadDestinationSchema({ force: true })}
                    >
                      Reload destination schema
                    </Button>
                  </>
                )}
              </div>
            )}
            {/* Schema preview under status — keep visible when exists but columns pending. */}
            {destKindMode === "database"
              && !destSchemaLoading
              && destTableExists === true
              && (
              <div className="df2-dest-schema-preview">
                {destColumns.length > 0 ? (
                  <StructurePreview
                    columns={destColumns}
                    schema={destSchemaMap}
                    title="Existing destination schema"
                    subtitle={`${destColumns.length} fields in ${targetDb}.${targetCollection}`}
                  />
                ) : (
                  <div className="df2-dest-schema-pending" role="status">
                    <p>
                      <strong>Existing table — column metadata pending.</strong>{" "}
                      Load the columns before Map invents create-new types.
                      {destConnectionError ? <> · {destConnectionError}</> : null}
                    </p>
                    <Button
                      size="sm"
                      variant="primary"
                      disabled={destSchemaLoading}
                      onClick={() => void loadDestinationSchema({ force: true })}
                    >
                      Reload destination schema
                    </Button>
                  </div>
                )}
              </div>
            )}
          </div>
          {destDriverType === "dynamodb" && (
            <p className="df2-label-hint df2-field-note">
              Set region to <code>us-east-1</code> for AWS, or <code>http://localhost:8000</code> for DynamoDB Local / personal cloud.
              Table name is the DynamoDB table to read or write.
            </p>
          )}
          {(destType === "openshift" || destType === "openshift_postgresql" || destType === "cnpg" || destType === "crunchy_pgo") && (
            <p className="df2-label-hint df2-field-note">
              OpenShift hosts PostgreSQL (CloudNativePG / Crunchy) — it is not a destination store.
              Host is the Service DNS (<code>svc.cluster.local</code>), a Route, or a port-forward.
            </p>
          )}
          {destDriverType === "bigquery" && (
            <p className="df2-label-hint df2-field-note">
              Set Database to GCP project ID. Optional: save service account JSON path as connection string in connector settings.
            </p>
          )}
            </>
          ) : (
            <p className="df2-label-hint df2-dest-right-empty">
              Select a saved connection, or open New connection to pick an engine.
            </p>
          )}
            </>
          )}

          <div className="df2-dest-sync-summary">
            <div className="df2-dest-sync-summary-main">
              <span className="df2-rail-kicker">Sync defaults</span>
              <p>
                <strong>{syncModeLabel}</strong>
                <span aria-hidden> · </span>
                {schemaPolicyLabel}
                <span aria-hidden> · </span>
                {VALIDATION_MODES.find((m) => m.id === validationMode)?.label ?? validationMode} validation
              </p>
              {/* One line in view; what each setting means behind a disclosure. */}
              <details className="df2-dest-sync-details">
                <summary>What this means</summary>
                <p className="df2-label-hint">
                  {syncModeHonestyLine(syncMode, destTableExists, destType, destKindMode)}
                </p>
                {/* UX-39: table-schema rules (ADD COLUMN, CDC, drift) say nothing about a file export. */}
                {destKindMode === "database" ? (
                  <p className="df2-label-hint">
                    {schemaPolicyHonestyLine(schemaPolicy)}
                  </p>
                ) : null}
              </details>
              {destKindMode === "database" ? (
                <p className="df2-label-hint">
                  Change overwrite, CDC, schema drift and identity in Advanced.
                </p>
              ) : (
                <p className="df2-label-hint">Change the file name and format options in Advanced.</p>
              )}
            </div>
            <div className="df2-dest-sync-summary-actions">
              <span className={`df2-badge ${streamNeedsReview ? "df2-badge-run" : "df2-badge-live"}`}>
                {!currentSourceColumns.length
                  ? "Waiting for schema"
                  : streamNeedsReview
                    ? "Sync contract incomplete"
                    : requiresPrimaryKey || requiresCursor
                      ? "Identity fields set"
                      : "Sync mode ready"}
              </span>
            </div>
            {(syncMode === "scd2" || syncMode === "mirror") && requiresPrimaryKey && !primaryKeyField && (
              <p className="df2-label-hint df2-dest-sync-warning">
                {syncMode === "scd2" ? "SCD Type 2" : "Mirror"} requires a primary key — open Advanced to set it.
              </p>
            )}
            {isMultiStreamSource && syncMode === "cdc" && (
              <p className="df2-label-hint" role="status">
                Multi-stream CDC uses a shared log reader when the source supports it
                (Postgres / MySQL / SQL Server / Oracle); otherwise streams run sequentially.
              </p>
            )}
            {isMultiStreamSource && syncMode !== "cdc" && (
              <p className="df2-label-hint" role="status">
                Multi-stream runs each table/collection{" "}
                <strong>sequentially</strong> with its own watermark, staging
                merge, and mappings ({multiStreamNames.length} streams). Prefer
                CDC when you need one shared log consumer.
              </p>
            )}
          </div>

          {/* UX-39: no "Route ready" before a destination is chosen. */}
          {transferPlan && (destKindMode !== "database" || Boolean(connectorId)) && (
            <div className={`df2-plan-callout${transferPlan.supported ? " is-ready" : " is-warn"}`}>
              <p className="df2-plan-callout-title">
                {transferPlan.supported ? "Route ready" : "Route needs attention"} · {routeOperationLabel(transferPlan.operation)}
                {!transferPlan.supported && (
                  <span className="df2-badge df2-badge-run">{transferPlan.message}</span>
                )}
              </p>
              {transferPlan.auto_create.length > 0 && (
                <ul className="df2-plan-callout-list">
                  {transferPlan.auto_create.slice(0, 3).map((item, i) => (
                    <li key={`${item}-${i}`}>{routePlanItemText(item)}</li>
                  ))}
                  {transferPlan.auto_create.length > 3 && (
                    <li className="df2-plan-callout-more">+{transferPlan.auto_create.length - 3} more steps</li>
                  )}
                </ul>
              )}
              {transferPlan.type_mappings.length > 0 && (
                <p className="df2-plan-callout-meta">
                  {transferPlan.type_mappings.length} column type mappings
                </p>
              )}
            </div>
          )}
            </div>
          </div>
        </div>
        <div className="df2-card-footer df2-wizard-footer df2-step-footer">
          <StepBackButton onClick={() => (studioFlags.canvas ? backWizard() : setStep(STEP_SOURCE))} />
          <div className="df2-btn-row">
          {!canRunPreflight && destContinueBlocker && (
            <StepFooterReason>{destContinueBlocker}</StepFooterReason>
          )}
          <Button
            variant="ghost"
            onClick={() => void loadTransferPlan()}
            loading={planLoading}
            loadingLabel="Analyzing…"
            disabled={
              !canConfigureDest
              || planLoading
              || (destKindMode === "database" && (!destType || !targetCollection.trim()))
            }
          >
            Analyze route
          </Button>
          {/* While the destination is re-read the button keeps its name and stays
              pressable (a press during the read continues once it answers). */}
          <StepPrimaryButton
            busy={analyzing}
            loadingLabel="Preparing mappings…"
            aria-busy={analyzing || destContinuePending || undefined}
            leadingIcon={destReadingIcon}
            onClick={continueFromDestination}
            disabled={!destFieldsReady || analyzing}
          >
            {studioFlags.canvas ? "Continue to Review" : "Continue to Transform"}
          </StepPrimaryButton>
          </div>
        </div>
      </div>
      )}

      {studioFlags.canvas && step <= STEP_SHAPE && !transformOpen && (
        <div className="df2-flow-transform">
          <ButtonGroup label="Optional transform">
            <button type="button" className="df2-btn df2-btn-ghost" onClick={() => setTransformOpen(true)}>
              Transform (optional)
            </button>
          </ButtonGroup>
        </div>
      )}

      {(step === STEP_SHAPE || (studioFlags.canvas && transformOpen && step < STEP_SHAPE)) && (
        <div className="df2-transfer-step-panel df2-transfer-step-viewport df2-xform-step">
        <TransferTransformStep
          sampleRows={shapeSampleRows}
          sourceType={sourceKind === "file" ? "" : resolveDriverType(sourceConnector?.type || "")}
          sourceColumns={currentSourceColumns}
          sourceSchema={currentSourceSchema}
          targetSchema={destSchemaMap}
          sourceLabel={sourceLabel}
          destRouteLabel={mapDestRouteLabel}
          rowCount={parsed?.row_count ?? sourceRowEstimate ?? undefined}
          steps={shapeSteps}
          recipeBinding={recipeBinding}
          onBindRecipe={setRecipeBinding}
          onChangeSteps={(next) => {
            shapeOwnedByRecovery.current = false;
            if (!isMultiStreamSource) {
              setShapeSteps(next);
              return;
            }
            const active = (mapActiveStream || primarySourceStream || "").trim();
            setShapeSteps(next.map((step) => (
              step.source_table || !active ? step : { ...step, source_table: active }
            )));
          }}
          onIdentity={setShapeIdentity}
          onBack={() => (studioFlags.canvas ? backWizard() : setStep(STEP_DESTINATION))}
          onCollapse={studioFlags.canvas ? () => setTransformOpen(false) : undefined}
          onContinue={() => void goToMapping()}
          syncMode={syncMode}
          ruleReport={businessRuleReport}
          sourceTable={primarySourceStream || sourceTable}
          destTable={targetCollection}
          sourceTables={multiStreamNames.length ? multiStreamNames : undefined}
          sourceCatalog={Object.keys(sourceColumnsByStream).length ? sourceColumnsByStream : undefined}
          streamSamples={
            multiStreamNames.length > 1
              ? Object.fromEntries(
                  streamPreviews
                    .filter((preview) => preview.status === "ok" && preview.columns.length)
                    .map((preview) => [preview.name, {
                      columns: preview.columns,
                      schema: preview.schema,
                      rows: preview.rows,
                    }]),
                )
              : undefined
          }
          onProgramHash={(hash) => {
            setShapeIdentity((prev) => (prev ? { ...prev, hash } : prev));
          }}
          destTables={targetCollection ? [targetCollection] : undefined}
          destCatalog={
            targetCollection && destSchemaMap && Object.keys(destSchemaMap).length
              ? { [targetCollection]: Object.keys(destSchemaMap) }
              : undefined
          }
          canvasEnabled={studioFlags.canvas}
          studioFlagsError={studioFlags.error}
          canvasOptIn={studioFlags.canvasOptIn}
          onOptInCanvas={studioFlags.optInCanvas}
          onOpenSchema={() => setStep(STEP_SOURCE)}
          onApplyRules={(report) => {
            setBusinessRuleReport(report);
            const primary = primarySourceStream || sourceTable || undefined;
            if (report.shape_steps.length) {
              // Several tables: keep every stamped step. Filtering to the
              // primary table dropped orders' transforms before Run.
              setShapeSteps((prev) => mergeCompiledShapeSteps(prev, report.shape_steps, {
                sourceTable: multiStreamNames.length > 1 ? undefined : primary,
              }));
            }
            setColumnMappings((prev) => mergeBusinessRules(prev, report, { sourceTable: primary }));
            setStreamMappings((prev) => {
              const next = { ...prev };
              for (const name of multiStreamNames) {
                next[name] = mergeBusinessRules(next[name] || [], report, { sourceTable: name });
              }
              return next;
            });
            toast({
              title: "Business rules compiled",
              message: ruleReportSummary(report),
              tone: report.buckets.needs_confirmation || report.buckets.conflict ? "warning" : "success",
            });
          }}
        />
        </div>
      )}

      {(step === STEP_VALIDATE || (studioFlags.canvas && step === STEP_MAP && columnMappings.length > 0)) && (
        <div className="df2-transfer-step-panel df2-transfer-step-viewport df2-validate-step df2-validate-dashboard-host">
          <div className="df2-card-body df2-validate-body">
          {fileIssueHold && (
            <FileSourceIssuePanel
              hold={fileIssueHold}
              onHoldOut={() => {
                setFileIssueHold(null);
                setValidationMode("balanced");
                void executePreflight(undefined, "balanced");
              }}
              onFixFile={() => {
                setFileIssueHold(null);
                setStep(STEP_SOURCE);
              }}
            />
          )}
          <ValidateDashboard
            fileExport={destKindMode === "file_export"}
            preflight={preflight}
            compactVerdict={studioFlags.canvas}
            onPrimaryFix={primaryFix.onPrimaryFix}
            primaryFixLabel={primaryFix.primaryFixLabel}
            preflightError={preflightError}
            planConflictNote={planConflictNote}
            onResolvePlanConflict={() => {
              // Compare what the editor shows now, not what it showed then.
              const last = lastPlanConflictRef.current;
              if (last) void openPlanConflict(last.planId, conflictMineFromEditor(columnMappingsRef.current), last.origin);
            }}
            running={preflighting}
            progress={validateProgress}
            confidenceThreshold={confidenceThreshold}
            destType={destKindMode === "file_export" ? exportFormat : destType}
            validationMode={validationMode}
            syncMode={syncMode}
            writeViaStaging={writeViaStaging}
            onApplyAction={applySuggestedAction}
            onApplyCreateNewWidens={() => applyCreateNewTypeWidens(createNewFitWidenActions(preflight))}
            onStripControlChars={stripControlCharsAndRerun}
            formatControlCharsSeen={formatControlCharsSeen}
            stripControlsApplied={columnMappings.some(
              (m) => m.transform === "strip_controls",
            )}
            onQuarantineAndRerun={quarantineAndRerun}
            onRebaselineContinuity={continuityRecoveryAvailable ? async (reason) => {
              await acceptContinuityBaseline(reason);
              void executePreflight();
            } : undefined}
            onRebuildFullRefresh={continuityRecoveryAvailable ? () => {
              setSyncMode("full_refresh_overwrite");
              setRevalidateAfterSyncChange(true);
            } : undefined}
            badDataFixOpen={badDataFixOpen}
            onBadDataFixOpenChange={setBadDataFixOpen}
            cellPreview={cellPreview}
            onReviewMappings={(opts) => {
              if (opts?.focusSource) {
                setMapFocusSource(opts.focusSource);
                setMapIdentityBanner(
                  `Validate focused ${opts.focusSource} — column mapping is evidence only. Use identity settings to change the primary key.`,
                );
              }
              setStep(STEP_MAP);
            }}
            onReloadDestSchema={() => { void loadDestinationSchema({ force: true }); }}
            onOpenIdentitySettings={openIdentitySettings}
            onOpenLocaleSettings={openLocaleSettings}
            uniqueKeySuggestions={uniqueKeySuggestions}
            compositeKeySuggestions={compositeKeySuggestions}
            onApplyPrimaryKey={(column) => {
              applyPrimaryKeySuggestion(column);
              openIdentitySettings();
            }}
            onOpenMappingProof={() => setMappingProofOpen(true)}
            mappingProofSummary={mappingProofSummary}
            onRunPreflight={() => void executePreflight()}
            onAcknowledgeCompliance={() => {
              toast({
                title: "Submitting PII approval",
                message: "Re-running Validate with governance approval for detected PII fields.",
                tone: "info",
              });
              void executePreflight(undefined, undefined, {
                complianceAcknowledged: true,
                acknowledgmentReason: "Governance policy allows moving detected PII for this transfer",
              });
            }}
            onAcknowledgeSchemaDrift={() => {
              toast({
                title: "Submitting schema-drift acknowledgment",
                message: "Re-running Validate — existing mappings kept for this run (exception recorded).",
                tone: "info",
              });
              void executePreflight(undefined, undefined, {
                schemaDriftAcknowledged: true,
                acknowledgmentReason: "Keep existing mappings for this run; ignore new/changed columns",
              });
            }}
            ddlChangesAcknowledged={ddlChangesAcknowledged}
            onApproveDdlChanges={approveDisclosedDdl}
            fkRiskAcknowledged={fkRiskAcknowledged}
            onAcknowledgeFkRisk={() => {
              toast({
                title: "Submitting FK-risk acknowledgment",
                message: "Re-running Validate — FK mapping risk accepted for this run (RI not proven).",
                tone: "info",
              });
              void executePreflight(undefined, undefined, {
                fkRiskAcknowledged: true,
                acknowledgmentReason: "Accept destination FK mapping risk for this run; population orphans not proven",
              });
            }}
            runPopulationOrphanScan={runPopulationOrphanScan}
            onRunPopulationOrphanScanChange={setRunPopulationOrphanScan}
            repairJobId={activeJobId || seedStudioIntent?.jobId || persistedPlanId || ""}
            seedRepairProposalId={seedRepairProposalId}
            studioPrimary={studioPrimary}
            onSeedRepairConsumed={() => setSeedRepairProposalId(null)}
            repairMappings={columnMappings.map((m) => ({
              source: m.source,
              destination: m.target,
              destination_type: m.destType,
              target_type: m.destType,
              transform: m.transform || undefined,
              transforms: m.transform ? [{ type: m.transform }] : [],
            }))}
            onRepairMappingsApplied={(updated) => {
              setColumnMappings((prev) => {
                const bySource = new Map(prev.map((m) => [m.source, m]));
                for (const hit of updated) {
                  const src = String(hit.source || "");
                  if (!src) continue;
                  const existing = bySource.get(src);
                  const xf =
                    hit.transform
                    || (Array.isArray(hit.transforms) && hit.transforms[0]?.type)
                    || existing?.transform;
                  const nextType = hit.destination_type || hit.target_type || existing?.destType || "";
                  const typeChanged = Boolean(nextType) && nextType !== (existing?.destType || "");
                  bySource.set(
                    src,
                    sealRemediationApproval({
                      source: src,
                      target: String(hit.destination || existing?.target || src),
                      confidence: existing?.confidence ?? 1,
                      destType: String(nextType),
                      // Operator approved the repair proposal — still fail-closed on lossy.
                      approved: true,
                      requiresReview: false,
                      transform: (xf as EditableMapping["transform"]) || existing?.transform,
                      reason: [
                        existing?.reason,
                        `Repair applied (${hit.destination_type || hit.transform || "update"})`,
                      ].filter(Boolean).join(" · "),
                      sample: existing?.sample,
                      inferredType: existing?.inferredType,
                      isPii: existing?.isPii,
                      existsInDestination: existing?.existsInDestination,
                      createNew: existing?.createNew,
                      assignmentStrategy: existing?.assignmentStrategy,
                      // Dest-type repair must not reuse stale preserve / Accept risk.
                      fidelity: typeChanged ? undefined : existing?.fidelity,
                      fidelityReason: typeChanged ? undefined : existing?.fidelityReason,
                      typeNarrowing: typeChanged ? undefined : existing?.typeNarrowing,
                      riskAcknowledged: typeChanged ? false : existing?.riskAcknowledged,
                    }),
                  );
                }
                const next = [...bySource.values()];
                queueMicrotask(() => void executePreflight(next));
                return next;
              });
              toast({
                title: "Repair applied — re-validating",
                message: "Approved mapping fixes are in place. Re-running Validate to confirm gates pass.",
                tone: "success",
              });
            }}
          />
          {/* Reversibility reads the Validate result: not while it runs, failed or never ran.
              Inset like the dashboard cards above it, so the column has one width. */}
          {preflight && !preflighting && (
            <div className="df2-vd-rev-slot">
              <PlanReversibilityCard
                planId={persistedPlanId}
                preflightReport={reversibilityFromPreflight(preflight)}
                requireReversibility={requireReversibility}
                onRequireChange={setRequireReversibility}
                onRevalidate={() => void executePreflight()}
              />
            </div>
          )}
          </div>
          <ValidateActionsRail
            fileExport={destKindMode === "file_export"}
            preflight={preflight}
            preflightError={preflightError}
            preflighting={preflighting}
            transferring={transferring}
            mappingReviewCount={mappingReviewCount}
            riskAckPendingCount={riskAckPendingCount}
            rowCount={parsed?.row_count ?? sourceRowEstimate ?? undefined}
            transferLaunch={routeScopedLaunch}
            supersededRunLabel={
              result && !runResultDescribesCurrentPlan
                ? (staleRunDestLabel || "another destination")
                : undefined
            }
            savingContract={savingContract}
            executeBlocked={Boolean(contractBlockReason) || !jobRun.allowed}
            executeBlockedReason={contractBlockReason || jobRun.reason || undefined}
            contractSlot={(
              <ContractBindField
                idPrefix="studio"
                contractId={boundContractId}
                requireSigned={requireSignedContract}
                onContractIdChange={setBoundContractId}
                onRequireSignedChange={setRequireSignedContract}
                onBlockReasonChange={setContractBlockReason}
                route={(() => {
                  const source = buildSourceEndpoint() as {
                    format?: string;
                    table?: string;
                    collection?: string;
                    filename?: string;
                  };
                  return {
                    source: {
                      format: String(source.format || ""),
                      table: source.table,
                      collection: source.collection,
                      filename: source.filename,
                    },
                    destination: destKindMode === "file_export"
                      ? { format: exportFormat }
                      : {
                        format: destType,
                        table: destDriverType === "mongodb" ? undefined : targetCollection,
                        collection: destDriverType === "mongodb" ? targetCollection : undefined,
                      },
                  };
                })()}
                compact
              />
            )}
            cdcRetentionSlot={
              syncMode === "cdc"
              && sourceConnector
              && ["sqlserver", "mssql", "oracle", "azure_sql_database", "microsoft_sql_server", "amazon_rds_sql_server"].includes(
                resolveDriverType(sourceConnector.type),
              )
                ? (
                  <CdcRetentionPanel
                    probeRequest={{
                      type: sourceConnector.type,
                      host: sourceConnector.host,
                      port: sourceConnector.port,
                      database: sourceConnector.database,
                      username: sourceConnector.username,
                      password: sourceConnector.password,
                      schema: sourceConnector.schema,
                      connection_string: sourceConnector.connection_string,
                      table: primarySourceStream || "",
                      multi_subnet_failover: multiSubnetFailover || undefined,
                    }}
                  />
                )
                : undefined
            }
            onBack={() => setStep(STEP_MAP)}
            onRunPreflight={() => void executePreflight()}
            onApproveMappings={() => void approveAllAndPreflight()}
            onOpenMapForRisk={() => setStep(STEP_MAP)}
            onHoldOutRows={() => void holdOutRowsAndRevalidate()}
            holdingOutRows={preflighting}
            onExecute={() => void executeTransfer()}
            onOpenJobTheater={openJobTheater}
            onSaveAsContract={() => void handleSaveAsContract()}
            onPrimaryFix={primaryFix.onPrimaryFix}
            primaryFixLabel={primaryFix.primaryFixLabel}
          />
        </div>
      )}

      {mappingProofOpen && columnMappings.length > 0 && step !== STEP_MAP && (
        <MappingProofDrawer
          open={mappingProofOpen}
          onClose={() => setMappingProofOpen(false)}
          proof={effectiveMappingProof}
          sourceLabel={sourceLabel}
          destLabel={mapDestRouteLabel}
        />
      )}

      {step === STEP_RUN
        && !activeJobId
        && !transferring
        && !routeScopedLaunch
        && (!result || !runResultDescribesCurrentPlan) && (
        <div className="df2-transfer-step-panel df2-transfer-step-viewport df2-run-step">
          <div className="df2-card-body df2-run-center">
            <div className="df2-run-readiness" aria-label="Run readiness summary">
              <div className="df2-run-readiness-head">
                {(() => {
                  if (isGovernedExecuteReady) {
                    return (
                      <span className="df2-badge df2-badge-live">
                        <DtIcon name="check" size={12} /> Preflight approved
                      </span>
                    );
                  }
                  const decision = preflight?.proof_bundle?.transfer_decision?.decision;
                  if (preflight?.passed && decision === "review") {
                    return (
                      <span className="df2-badge df2-badge-warn">
                        <DtIcon name="alert" size={12} /> Review-grade preflight
                      </span>
                    );
                  }
                  if (preflight) {
                    return (
                      <span className="df2-badge df2-badge-warn">
                        <DtIcon name="alert" size={12} /> Preflight incomplete
                      </span>
                    );
                  }
                  return (
                    <span className="df2-badge df2-badge-warn">
                      <DtIcon name="alert" size={12} /> Preflight not proven
                    </span>
                  );
                })()}
                <span className="df2-run-readiness-score">
                  {preflight
                    ? `${preflight.passed_count}/${preflight.total_gates} checks`
                    : "No API preflight"}
                </span>
              </div>
              <div className="df2-run-readiness-route">
                <strong>{sourceLabel}</strong>
                <DtIcon name="transfer" size={14} />
                <strong>{mapDestRouteLabel}</strong>
              </div>
              <p>
                {isGovernedExecuteReady
                  ? "Run the transfer to start the write. Progress and proof appear here."
                  : "Open Validate: it must approve this route before the run."}
                {writeViaStaging
                  ? " Staging is on — rows land in a staging table next to the destination first; only clean rows promote to primary."
                  : ""}
              </p>
            </div>
            <EmptyState
              icon="transfer"
              title={isGovernedExecuteReady ? "Ready to run" : "Confirm Validate before write"}
              description={
                (result && !runResultDescribesCurrentPlan
                  ? `The plan changed since the last run${staleRunDestLabel ? ` (it wrote ${staleRunDestLabel})` : ""}; nothing has been written for the route above. `
                  : "")
                + (isGovernedExecuteReady
                  ? "Validate approved this route. Row-count and checksum proof are made after the write."
                  : "Run stays locked until Validate approves this route.")
              }
            />
          </div>
          <div className="df2-card-footer df2-wizard-footer df2-run-footer df2-step-footer">
            <StepBackButton onClick={() => (result ? backFromTheaterToValidate() : setStep(STEP_VALIDATE))} />
            <div className="df2-run-footer-status" aria-live="polite">
              <span>
                <strong>Route</strong> {sourceLabel} to {mapDestRouteLabel}
              </span>
              {replayRowFilterLine ? (
                <span data-testid="studio-replay-row-filter" title={replayRowFilterLine}>
                  <strong>Row filter</strong> {replayRowFilterLine}
                </span>
              ) : null}
              <span>
                <strong>Preflight</strong>{" "}
                {isGovernedExecuteReady
                  ? "API approved"
                  : preflight
                    ? `${preflight.passed_count}/${preflight.total_gates} · not approved`
                    : "not proven"}
              </span>
            </div>
            <div className="df2-run-footer-actions">
              {replayScheduleId && (
                <button
                  type="button"
                  className="df2-btn"
                  onClick={() => void handleScheduleRoute()}
                  disabled={!isGovernedExecuteReady}
                  title={
                    isGovernedExecuteReady
                      ? "Write this Validate-approved mapping contract onto the schedule so Run now / Activate can replay it"
                      : "Requires API Validate with decision approve"
                  }
                >
                  <DtIcon name="schedule" size={14} /> Save mapping to schedule
                </button>
              )}
              {!canExecute ? <StepFooterReason>Validate must approve this route first</StepFooterReason> : null}
              <StepPrimaryButton
                arrow={false}
                leadingIcon={<DtIcon name="play" size={16} />}
                onClick={() => void executeTransfer()}
                disabled={!canExecute}
              >
                Run transfer
              </StepPrimaryButton>
            </div>
          </div>
        </div>
      )}

      {step === STEP_RUN && transferring && !activeJobId && !result && (
        <div className="df2-transfer-step-panel df2-transfer-step-viewport df2-run-step">
          <div className="df2-card-body df2-run-launch">
            <span className="df2-run-launch-kicker">Live control plane</span>
            <h3>Transfer engine is preparing execution</h3>
            <p>{runStartupPhase}</p>

            <div className="df2-run-launch-route" aria-label="Transfer route">
              <strong title={sourceLabel}>{sourceLabel}</strong>
              <DtIcon name="transfer" size={14} />
              <strong title={mapDestRouteLabel}>{mapDestRouteLabel}</strong>
            </div>

            <div className="df2-run-launch-progress" role="status" aria-live="polite">
              <div className="df2-run-launch-progress-meta">
                <span>Initializing transfer job</span>
                <strong>Starting…</strong>
              </div>
              <div className="df2-run-launch-progress-track">
                <span className="df2-run-launch-progress-fill" style={{ width: `${runStartupProgress}%` }} />
              </div>
            </div>

            <div className="df2-run-launch-stages" aria-label="Launch stages">
              {RUN_LAUNCH_STAGES.map((stage, idx) => {
                const state = launchStageState(runStartupProgress, idx, RUN_LAUNCH_STAGES.length);
                return (
                  <span key={stage} className={`df2-run-launch-stage ${state}`}>
                    {stage}
                  </span>
                );
              })}
            </div>

            <div className="df2-run-launch-foot">
              <Spinner size="sm" />
              <span>Establishing telemetry stream and destination writer...</span>
            </div>
          </div>
        </div>
      )}

      {step === STEP_RUN && activeJobId && (
        <div className="df2-transfer-step-panel df2-transfer-step-viewport df2-run-step">
          <div className="df2-card-body df2-run-theater-host">
            <JobTheater
              jobId={activeJobId}
              sourceLabel={theaterRoute.source}
              destLabel={theaterRoute.dest}
              sourceType={sourceKind === "file" ? "file" : sourceConnector?.type || sourceKind}
              destType={destKindMode === "file_export" ? exportFormat : destType}
              preflight={preflight || undefined}
              {...terminalTheaterHandlers(handleJobComplete)}
              onNewTransfer={resetTransferStudio}
              onBackToValidate={backFromTheaterToValidate}
              onBackToMap={leaveTheaterToMap}
              onRebaselineContinuity={continuityRecoveryAvailable ? async (reason) => {
                await acceptContinuityBaseline(reason);
                leaveFailedRunToValidate();
              } : undefined}
              onReplayJournal={replayJournalFromTheater}
              onRebuildFullRefresh={continuityRecoveryAvailable ? () => {
                setSyncMode("full_refresh_overwrite");
                leaveFailedRunToValidate();
              } : undefined}
              onSchedule={studioSchedulePersistable ? () => void handleScheduleRoute() : undefined}
              onResumed={(nextId) => {
                setActiveJobId(nextId);
                setTransferring(true);
                setResult(null);
              }}
            />
          </div>
        </div>
      )}

      {step === STEP_RUN && result && showStudioResultDashboard({
        hasResult: true,
        theaterJobId: activeJobId,
      }) && runResultDescribesCurrentPlan && (
        <div className="df2-transfer-step-panel df2-transfer-step-viewport df2-run-step df2-result-host">
          <div className="df2-card-body df2-result-body">
            <TransferResultDashboard
              result={result}
              sourceLabel={sourceLabel}
              destLabel={mapDestRouteLabel}
              sourceType={sourceKind === "file" ? "file" : sourceConnector?.type || sourceKind}
              destType={destKindMode === "file_export" ? exportFormat : destType}
              mappingProof={mappingProof}
              hideActions
              repairMappings={columnMappings.map((m) => ({
                source: m.source,
                destination: m.target || m.source,
                destination_type: m.destType,
                target_type: m.destType,
                transform: m.transform || undefined,
              }))}
              onRepairMappingsApplied={(updated) => {
                setColumnMappings((prev) => {
                  const bySource = new Map(prev.map((m) => [m.source, m]));
                  for (const hit of updated) {
                    const src = String(hit.source || "");
                    if (!src) continue;
                    const existing = bySource.get(src);
                    const xf =
                      hit.transform
                      || (Array.isArray(hit.transforms) && hit.transforms[0]?.type)
                      || existing?.transform;
                    const nextType = hit.destination_type || hit.target_type || existing?.destType || "";
                    const typeChanged = Boolean(nextType) && nextType !== (existing?.destType || "");
                    bySource.set(
                      src,
                      sealRemediationApproval({
                        source: src,
                        target: String(hit.destination || existing?.target || src),
                        confidence: existing?.confidence ?? 1,
                        destType: String(nextType),
                        approved: true,
                        requiresReview: false,
                        transform: (xf as EditableMapping["transform"]) || existing?.transform,
                        reason: [
                          existing?.reason,
                          `Repair applied (${hit.destination_type || hit.transform || "update"})`,
                        ].filter(Boolean).join(" · "),
                        sample: existing?.sample,
                        inferredType: existing?.inferredType,
                        isPii: existing?.isPii,
                        existsInDestination: existing?.existsInDestination,
                        createNew: existing?.createNew,
                        assignmentStrategy: existing?.assignmentStrategy,
                        fidelity: typeChanged ? undefined : existing?.fidelity,
                        fidelityReason: typeChanged ? undefined : existing?.fidelityReason,
                        typeNarrowing: typeChanged ? undefined : existing?.typeNarrowing,
                        riskAcknowledged: typeChanged ? false : existing?.riskAcknowledged,
                      }),
                    );
                  }
                  const next = [...bySource.values()];
                  queueMicrotask(() => void executePreflight(next));
                  return next;
                });
              }}
              onNewTransfer={resetTransferStudio}
              onSchedule={studioSchedulePersistable ? () => void handleScheduleRoute() : undefined}
              onOpenValidate={() => setStep(STEP_VALIDATE)}
              onOpenChildJob={(childId) => {
                setActiveJobId(childId);
                setTransferring(true);
                setResult(null);
              }}
              onResume={
                result.job_id && !result.success
                  ? () => {
                      void (async () => {
                        try {
                          await resumeJob(result.job_id!);
                          toast({
                            title: "Resume started",
                            message: "Continuing from the last durable checkpoint.",
                            tone: "success",
                          });
                          setActiveJobId(result.job_id!);
                          setTransferring(true);
                          setResult(null);
                        } catch (e) {
                          toast({
                            title: "Resume failed",
                            message: e instanceof Error ? e.message : "Resume failed",
                            tone: "error",
                          });
                        }
                      })();
                    }
                  : undefined
              }
            />
          </div>
          <div className="df2-card-footer df2-wizard-footer df2-run-footer">
            <StepBackButton onClick={() => (result ? backFromTheaterToValidate() : setStep(STEP_VALIDATE))} />
            <div className="df2-run-footer-status" aria-live="polite">
              <span>
                <strong>Result</strong> {result.success ? "Completed" : "Needs attention"}
              </span>
              {(() => {
                const dest = destHeadline(result);
                return (
                  <span title={dest.title}>
                    <strong>{dest.label}</strong> {dest.value}
                  </span>
                );
              })()}
            </div>
            <div className="df2-run-footer-actions">
              {(!result.success || Boolean(result.destination_summary?.rejected_rows)) && (
                <button type="button" className="df2-btn" onClick={() => setStep(STEP_VALIDATE)}>
                  <DtIcon name="verify" size={14} /> Open Validate
                </button>
              )}
              {result.job_id && !result.success && (
                <button
                  type="button"
                  className="df2-btn"
                  onClick={() => {
                    void (async () => {
                      try {
                        await resumeJob(result.job_id!);
                        toast({
                          title: "Resume started",
                          message: "Continuing from the last durable checkpoint.",
                          tone: "success",
                        });
                        setActiveJobId(result.job_id!);
                        setTransferring(true);
                        setResult(null);
                      } catch (e) {
                        toast({
                          title: "Resume failed",
                          message: e instanceof Error ? e.message : "Resume failed",
                          tone: "error",
                        });
                      }
                    })();
                  }}
                >
                  Resume
                </button>
              )}
              {studioSchedulePersistable && (
                <button type="button" className="df2-btn" onClick={() => void handleScheduleRoute()}>
                  <DtIcon name="schedule" size={14} /> Schedule
                </button>
              )}
              <button type="button" className="df2-btn df2-btn-primary" onClick={resetTransferStudio}>
                New transfer
              </button>
            </div>
          </div>
        </div>
      )}
      </section>
      </div>

      {scheduleDraft && (
        <StudioScheduleDialog
          open
          initial={scheduleDraft.initial}
          route={scheduleDraft.route}
          syncMode={syncMode}
          cursorColumn={cursorField}
          saving={scheduleSaving}
          onCancel={() => setScheduleDraft(null)}
          onCreate={(draft) => void createScheduleFromDraft(draft)}
        />
      )}

      {/* Shared Advanced drawer — Dest / Map / Validate open it in-place (no step change). */}
      <DestinationAdvancedDrawer
        open={advancedOpen}
        onClose={() => {
          setAdvancedOpen(false);
          setAdvancedLocaleFocus(null);
        }}
        localeFocus={advancedLocaleFocus}
        syncModes={routeSyncModes}
        schemaPolicies={SCHEMA_POLICIES}
        validationModes={VALIDATION_MODES}
        dateLocales={DATE_LOCALES}
        numberLocales={NUMBER_LOCALES}
        syncMode={syncMode}
        syncHonestyLine={syncModeHonestyLine(syncMode, destTableExists, destType, destKindMode)}
        schemaHonestyLine={schemaPolicyHonestyLine(schemaPolicy)}
        schemaPolicy={schemaPolicy}
        validationMode={validationMode}
        dateLocale={dateLocale}
        numberLocale={numberLocale}
        backfillNewFields={backfillNewFields}
        streamNames={advancedStreamNames}
        streamFields={streamFields}
        defaultCursor={cursorField}
        defaultPrimaryKey={primaryKeyField}
        defaultCursorSemantics={cursorSemantics}
        sourceColumns={currentSourceColumns}
        sourceSchema={currentSourceSchema}
        sourceColumnsByStream={sourceColumnsByStream}
        sourceSchemaByStream={sourceSchemaByStream}
        syncModeLabel={syncModeLabel}
        schemaPolicyLabel={schemaPolicyLabel}
        requiresCursor={requiresCursor}
        requiresPrimaryKey={requiresPrimaryKey}
        streamNeedsReview={streamNeedsReview}
        suggestedCursor={cursorCandidate}
        suggestedPrimaryKey={primaryKeyCandidate}
        uniqueKeySuggestions={uniqueKeySuggestions}
        compositeKeySuggestions={compositeKeySuggestions}
        snapshotMode={snapshotMode}
        onSnapshotModeChange={setSnapshotMode}
        mirrorDeleteMode={mirrorDeleteMode}
        onMirrorDeleteModeChange={setMirrorDeleteMode}
        foreignKeysMode={foreignKeysMode}
        onForeignKeysModeChange={setForeignKeysMode}
        duplicateRowsMode={duplicateRowsMode}
        onDuplicateRowsModeChange={setDuplicateRowsMode}
        deliveryGuarantee={deliveryGuarantee}
        onDeliveryGuaranteeChange={setDeliveryGuarantee}
        exactlyOnceWired={exactlyOnceWiredDest(destDriverType || destType)}
        allowAppendOnly={allowAppendOnly}
        onAllowAppendOnlyChange={setAllowAppendOnly}
        multiSubnetFailover={multiSubnetFailover}
        onMultiSubnetFailoverChange={setMultiSubnetFailover}
        showMultiSubnetFailover={
          syncMode === "cdc"
          && ["sqlserver", "mssql", "azure_sql_database", "microsoft_sql_server", "amazon_rds_sql_server"].includes(
            resolveDriverType(sourceConnector?.type || ""),
          )
        }
        cdcRowFilter={cdcRowFilter}
        onCdcRowFilterChange={setCdcRowFilter}
        showCdcRowFilter={
          syncMode === "cdc"
          && ["sqlserver", "mssql", "azure_sql_database", "microsoft_sql_server", "amazon_rds_sql_server"].includes(
            resolveDriverType(sourceConnector?.type || ""),
          )
        }
        writeViaStaging={writeViaStaging}
        onWriteViaStagingChange={setWriteViaStaging}
        writeViaStagingSupported={writeViaStagingSupported}
        captureJournal={captureJournal}
        onCaptureJournalChange={setCaptureJournal}
        captureJournalBlockedReason={captureJournalBlockedReason}
        showVectorOptions={
          destDriverType === "pgvector" ||
          destDriverType === "qdrant" ||
          destDriverType === "weaviate" ||
          destDriverType === "pinecone" ||
          destDriverType === "milvus"
        }
        showPgvectorOptions={destDriverType === "pgvector"}
        vectorContentColumn={vectorContentColumn}
        vectorEmbeddingColumn={vectorEmbeddingColumn}
        vectorMetadataColumns={vectorMetadataColumns}
        vectorEmbeddingModel={vectorEmbeddingModel}
        vectorChunkSize={vectorChunkSize}
        vectorChunkOverlap={vectorChunkOverlap}
        vectorChunkStrategy={vectorChunkStrategy}
        vectorChunkUnit={vectorChunkUnit}
        vectorTextTemplate={vectorTextTemplate}
        vectorSkipUnchanged={vectorSkipUnchanged}
        vectorIndex={vectorIndex}
        vectorStorage={vectorStorage}
        vectorEmbeddingApiKey={vectorEmbeddingApiKey}
        vectorEmbeddingBaseUrl={vectorEmbeddingBaseUrl}
        vectorEmbeddingEndpoint={vectorEmbeddingEndpoint}
        onVectorContentColumnChange={setVectorContentColumn}
        onVectorEmbeddingColumnChange={setVectorEmbeddingColumn}
        onVectorMetadataColumnsChange={setVectorMetadataColumns}
        onVectorEmbeddingModelChange={setVectorEmbeddingModel}
        onVectorChunkSizeChange={setVectorChunkSize}
        onVectorChunkOverlapChange={setVectorChunkOverlap}
        onVectorChunkStrategyChange={setVectorChunkStrategy}
        onVectorChunkUnitChange={setVectorChunkUnit}
        onVectorTextTemplateChange={setVectorTextTemplate}
        onVectorSkipUnchangedChange={setVectorSkipUnchanged}
        onVectorIndexChange={setVectorIndex}
        onVectorStorageChange={setVectorStorage}
        onVectorEmbeddingApiKeyChange={setVectorEmbeddingApiKey}
        onVectorEmbeddingBaseUrlChange={setVectorEmbeddingBaseUrl}
        onVectorEmbeddingEndpointChange={setVectorEmbeddingEndpoint}
        vectorRoutingFields={vectorRoutingFields}
        vectorRoutingLoading={vectorRoutingLoading}
        vectorExcludePiiColumns={vectorExcludePiiColumns}
        onApplyVectorRouting={() => void runVectorRouting(true)}
        vectorDurableCache={vectorDurableCache}
        onVectorDurableCacheChange={setVectorDurableCache}
        embeddingCacheStats={embeddingCacheStats}
        embeddingCacheBusy={embeddingCacheBusy}
        onRefreshEmbeddingCache={() => void refreshEmbeddingCacheStats()}
        onClearEmbeddingCache={() => void handleClearEmbeddingCache()}
        priorityColumn={priorityColumn}
        priorityDirection={priorityDirection}
        rowLimit={rowLimit}
        onPriorityColumnChange={setPriorityColumn}
        onPriorityDirectionChange={setPriorityDirection}
        onRowLimitChange={setRowLimit}
        onSyncModeChange={setSyncMode}
        onSchemaPolicyChange={(policy) => {
          setSchemaPolicy(policy);
          if (policy === "propagate_columns" || policy === "propagate_all") {
            setBackfillNewFields(true);
          } else {
            setBackfillNewFields(false);
          }
        }}
        onValidationModeChange={setValidationMode}
        onDateLocaleChange={setDateLocale}
        onNumberLocaleChange={setNumberLocale}
        onBackfillChange={setBackfillNewFields}
        onStreamCursorChange={(stream, value) => {
          setStreamFields((prev) => ({
            ...prev,
            [stream]: {
              ...prev[stream],
              cursorField: value,
              primaryKeyField: prev[stream]?.primaryKeyField ?? primaryKeyField,
              // A new column is a new question: the previous column's declared
              // meaning says nothing about this one.
              cursorSemantics: "",
            },
          }));
          if (!isMultiStreamSource || stream === advancedStreamNames[0]) {
            setCursorField(value);
            if (value !== declaredCursorRef.current) declaredCursorRef.current = "";
            setCursorSemantics("");
          }
        }}
        onStreamCursorSemanticsChange={(stream, value) => {
          setStreamFields((prev) => ({
            ...prev,
            [stream]: {
              ...prev[stream],
              cursorField: prev[stream]?.cursorField ?? cursorField,
              primaryKeyField: prev[stream]?.primaryKeyField ?? primaryKeyField,
              cursorSemantics: value,
            },
          }));
          if (!isMultiStreamSource || stream === advancedStreamNames[0]) {
            setCursorSemantics(value);
          }
        }}
        onStreamPrimaryKeyChange={(stream, value) => {
          setStreamFields((prev) => ({
            ...prev,
            [stream]: {
              ...prev[stream],
              cursorField: prev[stream]?.cursorField ?? cursorField,
              primaryKeyField: value,
              cursorSemantics: prev[stream]?.cursorSemantics ?? cursorSemantics,
            },
          }));
          if (!isMultiStreamSource || stream === advancedStreamNames[0]) {
            setPrimaryKeyField(value);
            if (value !== declaredPrimaryKeyRef.current) declaredPrimaryKeyRef.current = "";
            primaryKeyClearedRef.current = value === "";
          }
        }}
        onStreamDestProcedureChange={
          isMultiStreamSource && (dialectOffersProcedures(destDriverType || destType) || dialectOffersQuery(destDriverType || destType))
            ? (stream, value) => {
                setStreamFields((prev) => ({
                  ...prev,
                  [stream]: {
                    ...prev[stream],
                    cursorField: prev[stream]?.cursorField ?? cursorField,
                    primaryKeyField: prev[stream]?.primaryKeyField ?? primaryKeyField,
                    cursorSemantics: prev[stream]?.cursorSemantics ?? cursorSemantics,
                    destProcedure: value,
                  },
                }));
              }
            : undefined
        }
      />
      </PageFrame>
    </PageShell>
  );
}
