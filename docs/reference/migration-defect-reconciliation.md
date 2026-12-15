# Historical defect reconciliation tracker

Working tracker for [DW-R10](migration-remediation-stories.md#dw-r10--live-acceptance-and-backlog-reconciliation).
It lists every story in the
[10 December historical inventory](migration-defect-stories-2026-12-10.md); the
story text and acceptance criteria stay in that document. Priority, area,
estimate, historical status and rules are copied from the inventory unchanged.

**Every current status starts as `Unverified`.** Change it only with a
recorded reproduction on a named revision. Use one of: `Unverified`,
`Open` (reproduced), `Fixed locally`, `Deployed`, `Not reproduced`,
`Blocked` (environment unavailable; not a pass) or `Closed with evidence`.
`Evidence` must name the revision, the test or scenario, and the result.
`story-specific` in Rules means the inventory states the rule in prose
rather than citing R1–R12.

Totals: 128 stories — P0 12, P1 46, P2 49, P3 21.
DW-D464 was added on 15 December 2026 (QA round 92). Other round-92 status
corrections are not in this change.

## Note on stories marked PR #433

24 stories carry the historical status "Fix in PR #433"; 21 of them add
"pending merge". PR #433 was merged on 20 November 2026 (`70cb4669c`), and
that merge is an ancestor of the snapshot's production build `1a83a0054ce6`
(5 December). The "pending merge" wording was therefore stale when the
snapshot was taken:
either the fix did not resolve the defect in production or the status was
never updated. Reproduce these like any other story; do not close them on
the strength of the PR.

## Stories

| ID | Story | Pri | Area | Est | Historical status | Rules | Current status | Owner | Evidence |
|----|-------|-----|------|-----|-------------------|-------|----------------|-------|----------|
| DW-D299 | Cancel must stop the row-by-row fallback writer immediately and report the true committed count | P0 | Sync mode | M | Open | R1, R9 | Fixed (pending merge) | | Main per-row writers (generic SQL, MySQL, PostgreSQL) already stopped within one row. Remaining gaps closed: the normalized child-table writer (`connectors/child_table_flush.py`, used by all three) now polls cancel before each row and counts only rows that landed (a failed batch is undone to a savepoint first); retry returns 409 `writer_still_running` while the old run is live in this process or holds its worker lease (`orphan_jobs.live_writer`). Proof: `apps/api/tests/test_d299_u1_cancel_retry_and_host_config.py`. Live MySQL/PostgreSQL job e2e (`test_d299_cancel_per_row_fallback_job_e2e.py`) not run here. |
| DW-D368 | A widen approval must never narrow or damage a SQL Server destination column | P0 | Sync mode | L | PR #433 (verified on servers) | R3, R7, R9 | Fixed (pending merge) | | Gaps left after PR #433, closed: `is_wider_type` no longer calls NVARCHAR(400) -> VARCHAR(800) a widen on an engine with code pages (SQL Server, Oracle, MySQL; PostgreSQL VARCHAR is Unicode and still compares length). Every caller that sized the live column from a source spelling now uses one helper, `services.schema_drift.family_widen`, which keeps the column's family and collation and returns only a strictly wider carrier (plan proposal, writer re-materialization, decision-kernel invent, generic SQL overlay). `_build_widen_ddl` refuses any ALTER narrower than the live column on every dialect. With no declared source type (query mode), an INT column is not re-typed to SQL Server's BIGINT spelling of a logical integer. MySQL restore/widen no longer emits COLLATE twice. Generic SQL (SQL Server/Oracle) now undoes the widen when nothing was written, including a quarantine-all run that returns ok, as the PostgreSQL and MySQL writers already did. Proof: `apps/api/tests/test_d369_d368_key_approval_and_widen.py`, `test_d368_destructive_ddl.py`. Live SQL Server not run here. |
| DW-D369 | _id and primary keys must never be fuzzy-mapped from an unrelated source column | P0 | Sync mode | M | PR #433 (code review only) | R4, R9 | Fixed (pending merge) | | One intentional-omit check (`mapping_constraints.is_intentional_omit`) replaces four private copies (reconciliation, parity evidence, reversibility, primary key). Only an explicit operator approval (`user_override`, `approved`, `operator_approved`) or an intentional omit waives Rule 4 (`mapping_engine_contract.waives_key_rule`); a risk or empty-as-null contract no longer does. The confidence floor never drops an operator-locked row. Execute refuses an engine-proposed mapping onto `_id` or a probed primary key that no operator approved, on every route (the `g_key_rule` blocker in `plan_execute_blockers.execute_plan_refusal`, via `key_column_guard.refuse_unapproved_key_mappings`) and again in `_auto_map`. Schedule create and update ask the same function (`schedule_plan_refusal`), so a stored proposal is refused at save, not at its first unattended run (R8). Product decision: a hand-written or Studio Map row without mapper provenance (reasoning, ai_explanation, assignment_strategy) is the caller's own declaration and is allowed; confidence alone is Studio's G4/G5 stamp, including the normal Mongo id → _id. Proof: `apps/api/tests/test_d369_d368_key_approval_and_widen.py`. |
| DW-D442 | A schedule must keep and apply the row filter the user planned | P0 | Transforms | M | Open | story-specific | Fixed (pending merge) | | REST keep/apply already fixed in `b91c52421`. Remaining paths closed: GitOps export/apply keeps `source_filter` and every other policy field; pilot `create_schedule` stages the planned filter; Schedules-page plan judges the filtered route; CDC, mirror and SCD2 refused at save, on edit, at run and at Execute (one rule in `source_filter_gate.filter_route_refusal`); unread `row_filter`/`data_rules` keys refused with 422; rows saved before the fix flagged with `source_filter_notice` until a filter is stated. Proof: `apps/api/tests/test_d442_schedule_filter_every_path.py` (34 pass with `test_d442_schedule_source_filter.py`); 103-file schedule/GitOps/filter suite shows no new failures (remaining 31 are live Postgres sign-in and 3 that fail on the untouched code too). |
| DW-D319 | One bad value must not silently turn a whole CSV column into TEXT | P0 | Transforms | M | Open | R3, R8 | Fixed (pending merge) | | File-row inference (`schema_inference._count_stray_numeric_votes`, under the existing file-only opt-in) keeps a column INTEGER/DECIMAL when the non-numeric samples are below `INVALID_CALENDAR_MAX_SHARE` (20%), the same threshold the plan's mixed-type disclosure and the invalid-calendar rule use; each stray row is quarantined at write with its reason (row 15 lists qty and d). Plan and Execute share the rule, so the auto-map and the source schema agree inside one run (R8). Database, document-store and API sampling keep the conservative text rule. An operator who keeps TEXT still gets the `mixed_type_text` warning (AC-2). Proof: `apps/api/tests/test_d319_d402_file_inference_and_dedupe.py` (real engine CSV -> SQLite). |
| DW-D402 | CSV overwrite with dedupe_key must collapse duplicates or refuse, never write both copies green | P0 | Transforms | M | Open | R4, R8, R9 | Verified (no defect on this branch) | | Does not reproduce: overwrite with `dedupe_key` keeps the last copy (buffered and streamed), the plan discloses last-occurrence-wins, append with `dedupe_key` is refused at plan and Execute, and the proof fails when duplicates were written or the collapse is skipped. Kept as regression guards in `apps/api/tests/test_d319_d402_file_inference_and_dedupe.py`. |
| DW-D352 | pgvector document metadata must keep decimal precision and its proof must catch rounding | P0 | Verification/proof | S | Open | R3, R9 | Fixed (pending merge) | | Metadata already held every digit (AC-1). The proof now also catches a scale-only rewrite (1.500000 stored as 1.5): JSONB keeps a number's scale, so keys whose source is DECIMAL(p,s) compare digits and scale (`pgvector_document_verify.exact_scale_keys`), and the read-back keeps each JSON literal instead of a float. Weaviate and other float64 sinks keep the by-value compare. Proof: `apps/api/tests/test_d306_d352_exact_decimals_and_scale.py`, `test_d216_pgvector_document_proof_reads_jsonb_exactly.py`. |
| DW-D306 | Exact decimals must never be routed through float in JSONL output | P0 | Connectors | S | PR #433 (code review only) | R3, R9 | Fixed (pending merge); one decision open | | PR #433 covered DECIMAL columns. Remaining float routes closed: numbers nested in a JSON column (1.10, -0.000001) are written as the source spelled them (`json_loads_exact(keep_literals=True)`, and `json_dumps_exact_numbers` writes a kept literal); a DECIMAL cell under a FLOAT/DOUBLE file column keeps its digits and scale. Every rounding (float64, a dropped digit, tiny to zero) fails the Gate-8 read-back (AC-2). Open product decision: a scale-only change in a file (1.500000 -> 1.5) is not caught by read-back, because the Gate-8 fingerprint is value-based across engines; catching it needs a scale-keeping fingerprint for file sinks and a FINGERPRINT_VERSION bump (marked xfail strict in the proof file). Proof: `apps/api/tests/test_d306_d352_exact_decimals_and_scale.py`. |
| DW-D318 | CRLF inside a quoted CSV field must be preserved byte for byte | P0 | Connectors | S | Open | R12, R9 | Verified (no defect on this branch) | | Does not reproduce: every reader opens with `newline=''` and a quoted CR, LF or CRLF is kept byte for byte through file ingest (CRLF and LF record terminators), multi-file combine and append. Kept as a regression guard in `apps/api/tests/test_d318_d371_delimited_dialect_every_writer.py`. |
| DW-D371 | TSV export must distinguish '' from NULL and quote cells containing quotes | P0 | Connectors | S | PR #433 (code review only) | R2, R12 | Fixed (pending merge) | | PR #433 fixed the destination writers. Two gaps closed: the Query console full-population export (`query_router`) wrote through Python's `csv.DictWriter`, which spelled NULL and '' alike; it now uses the preview export's codec (`export_dialect.format_written_row`), so both paths write identical bytes. Appending to an object written in the old dialect (a raw mid-field quote or a never-closed quote) is refused (`delimited_scan.has_bare_quote`), because readers disagree on where its rows end and PostgreSQL COPY swallows the appended rows. Row terminators stay as documented in `docs/migration-rules.md` (downloads CRLF, object stores and fast paths LF); changing a shipped terminator would break downstream loaders. Proof: `apps/api/tests/test_d318_d371_delimited_dialect_every_writer.py` (every writer, AC-1 cell set, three independent readers), `test_d371_d376_delimited_dialect.py`, `test_g7_f3_query_console_tsv_null.py`. |
| DW-U1 | Connector save and test must refuse libpq service=, ODBC Driver=/DSN=/FILEDSN and similar server-side file reads | P0 | Security | S | PR #433 (verified on servers) | R11 | Fixed (pending merge) | | All 18 refused forms are refused at save, test and dial. Two false refusals fixed: a URL password containing `service=` (a URL's user info is no longer keyword-scanned, `tls_file_options._URL_USERINFO`), and `service=` inside `extra.application_name` / `extra.options` (only keys a driver parses as a connection string get the libpq reading; ODBC reading kept, dial guard unchanged). Proof: `apps/api/tests/test_d299_u1_cancel_retry_and_host_config.py` (43 pass). |
| DW-D210 | Oracle upsert of '' must not leave a torn row | P1 | Sync mode | M | Open (ambiguous) | R1, R2, R9 | Unverified | | |
| DW-D286 | One non-JSON Kafka message must be quarantined, not fail the run | P1 | Transforms | S | Open (ambiguous) | R1, R9 | Unverified | | |
| DW-D294 | Quarantine replay must write the edited cell values, for both payload shapes | P1 | Transforms | S | Open | R1, R9 | Unverified | | |
| DW-D86 | Kafka sources: NULL keys must never bind the NULL sentinel, and offsets must commit only after the destination is accepted | P1 | CDC | M | Open (ambiguous) | R1, R2, R9 | Unverified | | |
| DW-D315 | Mongo → PostgreSQL CDC snapshot must land missing nested fields as SQL NULL | P1 | CDC | M | Open | R2, R9 | Unverified | | |
| DW-D346 | A CDC mapping review must be scoped to its own schedule and table, and be manageable over MCP | P1 | CDC | M | Open | R8 | Unverified | | |
| DW-D94 | The PII gate must detect email, phone, IP and government IDs by name and value | P1 | Masking/PII | M | Open (ambiguous) | R11 | Unverified | | |
| DW-D148 | Mongo / Elasticsearch timestamps need a risk contract only when sub-millisecond digits really exist; JSONB → object is lossless | P1 | Masking/PII | M | PR #433 (verified on servers) | R3, R8, R9 | Unverified | | |
| DW-D349 (non-PG) | redact on a Mongo JSON field must also redact flattened sub-columns on non-PG destinations | P1 | Masking/PII | S | Open (ambiguous) | R11, R9 | Unverified | | |
| DW-D449 | A column declared omitted must never reach Qdrant | P1 | Masking/PII | S | Open | story-specific | Unverified | | |
| DW-D325 | Transform proof must compare at the accepted carrier precision and never drop data on a proof false positive | P1 | Verification/proof | L | PR #433 (code review only) | R3, R9 | Unverified | | |
| DW-D359 | incremental_append schedules must verify only this run's appended rows and accept self-propagated columns | P1 | Verification/proof | XL | PR #433 (code review only) | R1, R6, R9 | Unverified | | |
| DW-D187 | Snowflake as destination must plan and stage without the 45 s destination-probe timeout | P1 | Connectors | M | Open | R8, R10 | Unverified | | |
| DW-D281 | Black-holed or silent endpoints must release pool workers within the stated budget | P1 | Connectors | L | Open | R10 | Unverified | | |
| DW-D285 | Exact decimals must not be float-rounded into Weaviate | P1 | Connectors | S | Open (ambiguous) | R3, R7 | Unverified | | |
| DW-D293 | Kafka → new Weaviate must create native property types and leave nothing behind on failure | P1 | Connectors | M | Open | R3, R7, R9 | Unverified | | |
| DW-D300 | Append and upsert into an existing Elasticsearch index must load the index mapping as the destination schema | P1 | Connectors | M | Open | R1, R4, R8 | Unverified | | |
| DW-D314 | BigQuery list and sample must use the same client path as test_connector | P1 | Connectors | M | Open | R10, R11 | Unverified | | |
| DW-D321 | Connector calls must never starve the workers that serve /api/v1 health and metadata | P1 | Connectors | L | Open | R10 | Unverified | | |
| DW-D434 | Re-running an overwrite into a CSV file that Datawrap itself wrote must not be blocked by "lossy cast" reviews inferred from that file | P1 | Connectors | M | Open | story-specific | Unverified | | |
| DW-D447 | Worker threads must never run out silently | P1 | Connectors | L | Open | story-specific | Unverified | | |
| DW-D322 | Self-serve signup from www.datawrap.io must pass the human check | P1 | Security | S | PR #433 (code review only) | R11 | Unverified | | |
| DW-D335 | An additive source column must never rewind the cursor or re-append the boundary row | P1 | Sync mode | M | PR #433 (code review only) | R1, R6 | Unverified | | |
| DW-D382 | Row filter eq true must match a MySQL BOOLEAN (TINYINT(1)) column | P1 | Transforms | S | Open | R2, R3 | Unverified | | |
| DW-D443 | A saved recipe that drops a MongoDB document field must drop all of its flattened sub-fields | P1 | Transforms | S | Open | story-specific | Unverified | | |
| DW-D344 | CDC schedules must propagate an added source column or park with a finding | P1 | CDC | M | Open | R6 | Unverified | | |
| DW-D406 | A CDC run that landed every row must not be marked FAILED for a SQLAlchemy invalid-transaction state | P1 | CDC | M | Open | R1, R10, R11 | Unverified | | |
| DW-D204 | rebaseline_transfer followed by an append must complete against the new baseline | P1 | Schedules | S | Open | R1 | Unverified | | |
| DW-D296 | A run after a drift-refused run must read only the delta, or disclose a re-snapshot | P1 | Schedules | M | Open | R1 | Unverified | | |
| DW-D334 | A source column widening must propagate safely on managed destinations | P1 | Schedules | M | Open | R3, R7 | Unverified | | |
| DW-D370 | The continuity baseline must advance on the pipeline's own kept writes | P1 | Schedules | M | PR #433 (verified on servers) | R1, R9 | Unverified | | |
| DW-D373 | require_reversibility with lossy transforms must be refused at create/update/plan, not on every run | P1 | Schedules | S | PR #433 (verified on servers) | R8 | Unverified | | |
| DW-D433 | A schedule must not start runs outside its cron window; an unscheduled "cadence" run re-read the whole source for incremental_upsert and blocked manual runs | P1 | Schedules | M | Open | story-specific | Unverified | | |
| DW-D295 | Float/decimal measures must never be classified as PCI card numbers, and PII decisions must be made at preflight | P1 | Masking/PII | S | Open | R8, R11 | Unverified | | |
| DW-D397 | redact / hash_pii into MongoDB JSON fields must write a valid BSON value or be refused at preflight | P1 | Masking/PII | M | Open | R8, R11 | Unverified | | |
| DW-D123 | incremental_append run 2 must verify the 2-row delta, not the whole table | P1 | Verification/proof | M | PR #433 (code review only) | R1, R9 | Unverified | | |
| DW-D331 | The transform proof must re-read the source with the same source_filter and source_query | P1 | Verification/proof | M | PR #433 (code review only) | R2, R9 | Unverified | | |
| DW-D381 | Migration certificate, parity report and job message must agree | P1 | Verification/proof | M | Open | R9 | Unverified | | |
| DW-D398 | assume_timezone on MySQL DATETIME into MongoDB must be proven or disclosed as unprovable, never drop written data | P1 | Verification/proof | M | Open | R3, R9 | Unverified | | |
| DW-D297 | An empty unquoted CSV cell must load as NULL into a new nullable SQL Server JSON column | P1 | Connectors | S | Open | R2, R12 | Unverified | | |
| DW-D298 | DynamoDB destination must create a new table or Validate must refuse | P1 | Connectors | S | Open | R8 | Unverified | | |
| DW-D302 | Cancel must end the source PostgreSQL read transaction within 5 s | P1 | Connectors | S | Open | R10 | Unverified | | |
| DW-D308 | MySQL-source staging must finish within 45 s using one connection per endpoint, and Confirm must reuse a valid staged preflight | P1 | Connectors | L | PR #433 (incomplete on review) | R8, R10 | Unverified | | |
| DW-D320 | PG BIT(n) → MySQL BIT(n) must bind as a bit literal or integer | P1 | Connectors | S | Open | R3 | Unverified | | |
| DW-D360 | Query-mode transfers must finalize within a bounded timeout and close destination sessions | P1 | Connectors | S | Open | R10 | Unverified | | |
| DW-D387 | BigQuery connectors without a host must not be rewritten to localhost | P1 | Connectors | S | Open | R10, R11 | Unverified | | |
| DW-D47 | scd2 and mirror into Snowflake must run, or preflight must block with the real reason | P2 | Sync mode | M | Open (ambiguous) | R6, R8 | Unverified | | |
| DW-D55 | Datawrap's own column renames must map at full confidence on later runs | P2 | Sync mode | M | Open (ambiguous) | R4 | Unverified | | |
| DW-D97 | Incremental sync out of a Datawrap-created SQLite table must not fail on TEXT timestamps | P2 | Sync mode | S | Open (ambiguous) | R1, R8 | Unverified | | |
| DW-D182 | Second runs into a Datawrap-created Snowflake table with JSON must not be blocked | P2 | Sync mode | M | Open (ambiguous) | R4, R8 | Unverified | | |
| DW-D73 | JSON → Snowflake VARIANT must be compared semantically and a correct load kept | P2 | Verification/proof | M | Open (ambiguous) | R3, R9 | Unverified | | |
| DW-D216 | pgvector document layout must pass its own metadata check on correct data | P2 | Verification/proof | M | Open (ambiguous) | R3, R9 | Unverified | | |
| DW-D72 | PostgreSQL UUID → Snowflake must be a lossless same-name mapping | P2 | Connectors | S | Open (ambiguous) | R3, R4 | Unverified | | |
| DW-D76 | PostgreSQL bytea must load into Snowflake BINARY | P2 | Connectors | S | Open (ambiguous) | R2, R3 | Unverified | | |
| DW-D77 | PostgreSQL arrays must land in Snowflake ARRAY/VARIANT, and table and query mode must agree | P2 | Connectors | M | Open (ambiguous) | R2, R3, R8 | Unverified | | |
| DW-D83 | SASL_PLAINTEXT Kafka connectors must introspect and transfer, not only test | P2 | Connectors | S | Open (ambiguous) | R10, R11 | Unverified | | |
| DW-D139 | DynamoDB and Neo4j destinations must load plain typed tables or not be advertised | P2 | Connectors | M | Open (ambiguous) | R3, R8 | Unverified | | |
| DW-D147 | MongoDB as source must reach relational destinations with dates and empty sub-documents | P2 | Connectors | M | Open (ambiguous) | R2, R3 | Unverified | | |
| DW-D287 | Kafka → PostgreSQL overwrite must not hang at 'Writing batch' | P2 | Connectors | S | Open (ambiguous) | R10 | Unverified | | |
| DW-D311 | Notion database_rows must be plannable and transferable | P2 | Connectors | S | Open (ambiguous) | R8 | Unverified | | |
| DW-D103 | Contact Sales submissions must reach sales@datawrap.io | P2 | UX | S | Open (ambiguous) | R11 | Unverified | | |
| DW-D218 | Platform admins must be able to reach legacy (unassigned) data from the workspace switcher | P2 | UX | S | Open (ambiguous) | R11 | Unverified | | |
| DW-D452 | hash_pii on a pgvector/PostgreSQL jsonb column must pass its own proof | P2 | Transforms | S | Open | story-specific | Unverified | | |
| DW-D389 | SCD2 into TimescaleDB must work like PostgreSQL or be refused at create | P2 | Schedules | S | Open | R6, R8 | Unverified | | |
| DW-D453 | A SQL Server → Oracle recurring sync must survive run 2 | P2 | Schedules | S | Open | story-specific | Unverified | | |
| DW-D456 | A propagate_columns schedule must carry a source column added before its first run | P2 | Schedules | S | Open | story-specific | Unverified | | |
| DW-D455 | A masked JSON column must land in MariaDB | P2 | Masking/PII | S | Open | story-specific | Unverified | | |
| DW-D399 | mask_pii protection proof fails the whole job on an empty JSON value ({}) | P2 | Masking/PII | S | Open (partly fixed) | story-specific | Unverified | | |
| DW-D414 | Mirror verification must profile transformed columns as transformed, so hash_pii cannot fail a correct load | P2 | Verification/proof | S | Open | R5 | Unverified | | |
| DW-D439 | A filtered upsert that is re-run over an exact destination must stay green | P2 | Verification/proof | S | Open | story-specific | Unverified | | |
| DW-D301 | Elasticsearch loads without document identity must be blocked at preflight | P2 | Connectors | S | Open | R4, R8 | Unverified | | |
| DW-D304 | Weaviate failures must surface per-object reasons and honest counts | P2 | Connectors | S | Open | R9, R11 | Unverified | | |
| DW-D313 | HubSpot contacts must be typed from property metadata, with empty dates as NULL | P2 | Connectors | S | Open | R2, R3 | Unverified | | |
| DW-D326 | A long transfer must not starve other jobs on the same connector without a visible queue state | P2 | Connectors | M | Open (deferred) | R10 | Unverified | | |
| DW-D383 | Connector type mariadb must be usable or refused at save/test | P2 | Connectors | S | Open | R8 | Unverified | | |
| DW-D450 | Neo4j sources must support upsert | P2 | Connectors | M | Open | story-specific | Unverified | | |
| DW-D451 | Qdrant float payload values must map to FLOAT/DOUBLE | P2 | Connectors | S | Open | story-specific | Unverified | | |
| DW-D457 | A run must never sit silently in preflight ("Validating mapping and schema…") for 15 minutes while the connector pool is idle | P2 | Connectors | M | Open | story-specific | Unverified | | |
| DW-D340 | The breached-password check must apply to signup, invite-accept and reset | P2 | Security | S | Open | R11 | Unverified | | |
| DW-D323 | Signup with an existing account's email must show truthful copy and a sign-in path | P2 | UX | S | Open | R11 | Unverified | | |
| DW-D339 | Notification e-mails must link only to https://datawrap.io/jobs/<id> | P2 | UX | S | Open | R11 | Unverified | | |
| DW-D384 | Exit rehearsal must extract to a destination Cloud allows and show the real reason | P2 | UX | M | Open | R11 | Unverified | | |
| DW-D367 | Overwrite plus an explicit dedupe_key on a file source must collapse deterministically | P2 | Transforms | S | PR #433 (later false pass, see DW-D402) | R4, R8 | Unverified | | |
| DW-D316 | Mongo CDC keyed on a business key must check change-stream pre-images at preflight | P2 | CDC | S | Open | R8 | Unverified | | |
| DW-D422 | Saving a schedule must enforce every open plan blocker, as Execute does | P2 | CDC | S | Open | story-specific | Unverified | | |
| DW-D376 | (a) skip_duplicates into Mongo must count rows_skipped; (b) CSV rows must end with the documented terminator | P2 | Verification/proof | S | PR #433 (incomplete on review) | R9, R12 | Unverified | | |
| DW-D385 | Reversibility report must classify value-changing case/trim folding as lossy | P2 | Verification/proof | S | Open | R9 | Unverified | | |
| DW-D375 | SFTP sub-folder destinations must use the pinned host key on every code path | P2 | Connectors | S | PR #433 (code review only) | R11 | Unverified | | |
| DW-D440 | An Oracle-source plan must classify the same column the same way every time | P2 | Connectors | S | Open | story-specific | Unverified | | |
| DW-D441 | An S3 overwrite schedule must recover by itself from a backup its own interrupted run left behind | P2 | Connectors | S | Open | story-specific | Unverified | | |
| DW-D444 | Planning must not time out in its own column-mapping step | P2 | Connectors | S | Open | story-specific | Unverified | | |
| DW-D276 | Hosted SQLite must be refused consistently, never opening a server path | P2 | Security | S | PR #433 (code review only) | R11 | Unverified | | |
| DW-D374 | An empty or incomplete POST /api/v1/transfer/run must return 422 and create no job | P2 | Security | S | PR #433 (incomplete on review) | R11 | Unverified | | |
| DW-D410 | The Connectors page must never show the empty state while the workspace has connectors | P2 | UX | S | Open | R11 | Unverified | | |
| DW-D427 | A transient connection loss must be reported as a connection problem, not as "CDC cursor gap (retention / failover)" or "No column mappings" | P2 | UX | S | Open | story-specific | Unverified | | |
| DW-D343 | Enterprise SSO: IdP claim → role mapping | P3 | Security | L | Open (deferred) | R11 | Unverified | | |
| DW-D330(b) | The phone transform must normalise to E.164 or warn | P3 | Transforms | S | Open | R2 | Unverified | | |
| DW-D459 | Fast COPY-staged upsert is silently skipped when the transfer has a transform recipe: load_method insert with no copy_fast_path and no copy_decline_reason | P3 | Transforms | S | Open | story-specific | Unverified | | |
| DW-D390 | Quarantine summary must count rows, not cell findings, and reconcile to zero unaccounted | P3 | Verification/proof | S | Open | R9 | Unverified | | |
| DW-D394 | Mirror runs that pass Gate-8 must feed the Trust Report | P3 | Verification/proof | S | Open | R9 | Unverified | | |
| DW-D460 | SQL Server → new Oracle table: plan says safe_to_start=false because of a tstz "block" (DATETIMEOFFSET(7) → TIMESTAMP(7) WITH TIME ZONE) that its own preflight does not list; the schedule is saved and run 1 completes exact | P3 | Verification/proof | S | Open | story-specific | Unverified | | |
| DW-D461 | S3 CSV → new Elasticsearch index: the run writes every document and then fails its own read-back check comparing "-1.5e-10" with the stored "-0.00000000015" (same number) | P3 | Verification/proof | S | Open | story-specific | Unverified | | |
| DW-D305 | Metadata/introspection reads on PostgreSQL must not leave idle-in-transaction sessions | P3 | Connectors | S | Open | R10 | Unverified | | |
| DW-D307 | JSONL writer must write explicit null for NULL JSON/JSONB columns | P3 | Connectors | S | PR #433 (code review only) | R2 | Unverified | | |
| DW-D312 | Notion test must accept the bare hostname api.notion.com | P3 | Connectors | S | Open | R10 | Unverified | | |
| DW-D353 | Black-holed PostgreSQL / SQL Server endpoints must report 'did not answer the handshake' | P3 | Connectors | S | Open | R10 | Unverified | | |
| DW-D354 | Oracle connector test must give up on a black-holed endpoint within ≈15 s | P3 | Connectors | S | Open | R10 | Unverified | | |
| DW-D358 | Mongo replica-set member through a tunnel must name the real cause and suggest directConnection=true | P3 | Connectors | S | PR #433 (code review only) | R10 | Unverified | | |
| DW-D454 | Qdrant collections written by Datawrap must be readable as a source | P3 | Connectors | S | Open | story-specific | Unverified | | |
| DW-D458 | Elasticsearch → PostgreSQL into a new table: the planner maps ES timestamps to TIMESTAMPTZ, labels the mapping lossless, then its own schema contract blocks the plan | P3 | Connectors | S | Open | story-specific | Unverified | | |
| DW-U2 | Every REST error must carry error.reference in one taxonomy | P3 | UX | S | PR #433 (verified on servers) | R11 | Unverified | | |
| DW-D309 | Stall messages and /health must name the endpoint actually dialled for connection-string Mongo connectors | P3 | UX | S | PR #433 (verified on servers) | R11 | Unverified | | |
| DW-D324 | Signup UI must map each resend error code to its own message | P3 | UX | S | Open | R11 | Unverified | | |
| DW-D386 | Resume refusal after cancel must match the job's own committed-row accounting | P3 | UX | S | Open | R9 | Unverified | | |
| DW-D415 | The Overview throughput chart must plot the same conserved rows its badge totals | P3 | UX | S | Open | R11 | Unverified | | |
| DW-D435 | The Schedules "Waiting on a decision" panel must name routes by connection name and give advice that fits the finding (not raw UUIDs and a generic "Open Validate") | P3 | UX | S | Open | story-specific | Unverified | | |
| DW-D464 | A CDC schedule whose key is mapped with no transform must run, not be refused for a key transform "integer" that was never configured (regression) | P0 | CDC | S | — (new, QA round 92) | R6, R8, story-specific | Fixed (in PR #452) | | The write-path numeric wire guard rewrites a stored transform `none` on a numeric key to `integer`. The CDC guard exempts only that integer/decimal swap when the declaration is identity and both carriers are numeric. `upper`, `hash_pii`, `mask_pii`, `trim`, `datetime`, `uuid`, and a text→integer cast still refuse at save and at run. `declared_transform` is not returned by Map and is stripped before a schedule is stored. Proof: `apps/api/tests/test_d464_cdc_unconfigured_key_transform.py`. Not verified by QA. Retest S6h SQL Server→MySQL, S6i SQL Server→PostgreSQL, S6j MySQL→PostgreSQL CDC schedules (BR-31, BR-43, BR-47). |
