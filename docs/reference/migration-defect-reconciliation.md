# Historical defect reconciliation tracker

Working tracker for [DW-R10](migration-remediation-stories.md#dw-r10--live-acceptance-and-backlog-reconciliation).
It lists every story in the
[10 December historical inventory](migration-defect-stories-2026-12-10.md); the
story text and acceptance criteria stay in that document. Priority, area,
estimate, historical status and rules are copied from the inventory unchanged.

**Every current status starts as `Unverified`.** Change it only with a
recorded reproduction on a named revision. Use one of: `Unverified`,
`Open` (reproduced), `Open (partial)`, `Fixed locally`, `Deployed`,
`Verified (QA)`, `Not reproduced`, `Blocked` (environment unavailable; not a
pass) or `Closed with evidence`.
`Evidence` must name the revision, the test or scenario, and the result.
`story-specific` in Rules means the inventory states the rule in prose
rather than citing R1–R12.

Totals: 133 stories — P0 13, P1 48, P2 50, P3 22.
DW-D462, DW-D465 and DW-D466 were added from the QA retest on `94eec6264`.
DW-D467 is a silent-loss defect that also exists on the base branch.
DW-D463 is included from QA round 91.
DW-D468 and DW-D469 are from production QA round 93.
DW-D470 is a silent-loss defect that also exists on the base branch.
DW-D485 is the document-source page tail from the round-93 row-count failures.
DW-D486 is the DynamoDB row-count loss from that same pass. It is not fixed by #463.
DW-D475 is the schedule Activate/Pause confirmation from the production pass.
Statuses QA marked in that retest are `Verified (QA)`. D299 and DW-U1 are deployed on `94eec6264`; the QA retest was blocked by the environment.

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
| DW-D299 | Cancel must stop the row-by-row fallback writer immediately and report the true committed count | P0 | Sync mode | M | Open | R1, R9 | Deployed (94eec6264); QA retest blocked by env | | Main per-row writers (generic SQL, MySQL, PostgreSQL) already stopped within one row. Remaining gaps closed: the normalized child-table writer (`connectors/child_table_flush.py`, used by all three) now polls cancel before each row and counts only rows that landed (a failed batch is undone to a savepoint first); retry returns 409 `writer_still_running` while the old run is live in this process or holds its worker lease (`orphan_jobs.live_writer`). Proof: `apps/api/tests/test_d299_u1_cancel_retry_and_host_config.py`. Live MySQL/PostgreSQL job e2e (`test_d299_cancel_per_row_fallback_job_e2e.py`) not run here. |
| DW-D368 | A widen approval must never narrow or damage a SQL Server destination column | P0 | Sync mode | L | PR #433 (verified on servers) | R3, R7, R9 | Open (partial) | | QA production retest on `94eec6264`: the widen keeps NVARCHAR. The same DDL also widens an unrelated `qty` INT to BIGINT (DW-D466, job `6b2098e32a78d1be17b27be0`). |
| DW-D369 | _id and primary keys must never be fuzzy-mapped from an unrelated source column | P0 | Sync mode | M | PR #433 (code review only) | R4, R9 | Verified (QA) | | QA production retest on `94eec6264`: fixed, including the schedule-save refusal of an unapproved key. |
| DW-D442 | A schedule must keep and apply the row filter the user planned | P0 | Transforms | M | Open | story-specific | Verified (QA) | | QA production retest on `94eec6264`: fixed, including the schedule paths exercised in that round. |
| DW-D319 | One bad value must not silently turn a whole CSV column into TEXT | P0 | Transforms | M | Open | R3, R8 | Fixed (merged in #456, 3f4b42b80); QA has not verified | | File and object plans keep a numeric column when at least 20 sampled values are numbers and the strays are under one fifth. The plan names the stray. `N/A`, `NULL` and `-` get that quarantine warning; `-` is quarantined at write. `nan` on a decimal column is written as NaN (DATA-8) and the plan says so. A leading zero (`007`, `0042`, `+007`, `-007`) is an identifier. It wins over a declared file INTEGER schema, including when it sits past the first 20 sampled values. The plan maps text and says an integer column would drop the zero. A declared database type is not re-voted. `plan_transfer` then `POST /transfer/run` on moto S3 → sqlite wrote `007`, `0042` and `+007` with and without `risk_acceptance`. This host has no Postgres; the S3 → pg16 retest is still QA's. A 13-digit whole number is still classified as a timestamp. An acceptance that matches no column, or arrives before mappings exist, does not 400 the run. Proof: `apps/api/tests/test_d319_plan_qty_stays_integer.py`, `apps/api/tests/test_d319_plan_then_run_leading_zero_e2e.py`. QA has not verified. Retest job `6b2091b02a78d1be17b27a3c`. |
| DW-D402 | CSV overwrite with dedupe_key must collapse duplicates or refuse, never write both copies green | P0 | Transforms | M | Open | R4, R8, R9 | Fixed (in PR #455); QA has not verified | | A `plan_transfer` keep-last key is applied by `start_transfer`, by `POST /transfer/run` and `POST /transfer/execute` when the body has no `dedupe_key` and no `plan_id` policy, and by schedule create. The key is inherited only for the same source and destination connectors, lasts 24 hours, and lives on this volume only, so a plain `/run` more than 24 hours after the plan does not dedupe. A saved plan policy applies only when `plan_id` is sent. Proof: `apps/api/tests/test_d402_planned_dedupe_key.py`, `apps/api/tests/test_d402_plan_then_run_e2e.py`. QA has not verified. Retest R402 on `94eec6264` (job `6b2091c72a78d1be17b27a49`): plan with `dedupe_key=id`, then `/transfer/run` with no key and no `plan_id`, one copy of id 3 (BR-18). |
| DW-D352 | pgvector document metadata must keep decimal precision and its proof must catch rounding | P0 | Verification/proof | S | Open | R3, R9 | Verified (QA) | | QA production retest on `94eec6264`: fixed. |
| DW-D306 | Exact decimals must never be routed through float in JSONL output | P0 | Connectors | S | PR #433 (code review only) | R3, R9 | Verified (QA) | | QA production retest on `94eec6264`: fixed. The scale-only file-sink fingerprint decision stays open and is not part of this verification. |
| DW-D318 | CRLF inside a quoted CSV field must be preserved byte for byte | P0 | Connectors | S | Open | R12, R9 | Verified (QA) | | QA production retest on `94eec6264`: fixed. |
| DW-D371 | TSV export must distinguish '' from NULL and quote cells containing quotes | P0 | Connectors | S | PR #433 (code review only) | R2, R12 | Verified (QA) | | QA production retest on `94eec6264`: fixed. |
| DW-U1 | Connector save and test must refuse libpq service=, ODBC Driver=/DSN=/FILEDSN and similar server-side file reads | P0 | Security | S | PR #433 (verified on servers) | R11 | Deployed (94eec6264); QA retest blocked by env | | All 18 refused forms are refused at save, test and dial. Two false refusals fixed: a URL password containing `service=` (a URL's user info is no longer keyword-scanned, `tls_file_options._URL_USERINFO`), and `service=` inside `extra.application_name` / `extra.options` (only keys a driver parses as a connection string get the libpq reading; ODBC reading kept, dial guard unchanged). Proof: `apps/api/tests/test_d299_u1_cancel_retry_and_host_config.py` (43 pass). |
| DW-D210 | Oracle upsert of '' must not leave a torn row | P1 | Sync mode | M | Open (ambiguous) | R1, R2, R9 | Unverified | | |
| DW-D286 | One non-JSON Kafka message must be quarantined, not fail the run | P1 | Transforms | S | Open (ambiguous) | R1, R9 | Unverified | | |
| DW-D294 | Quarantine replay must write the edited cell values, for both payload shapes | P1 | Transforms | S | Open | R1, R9 | Unverified | | |
| DW-D86 | Kafka sources: NULL keys must never bind the NULL sentinel, and offsets must commit only after the destination is accepted | P1 | CDC | M | Open (ambiguous) | R1, R2, R9 | Unverified | | |
| DW-D315 | Mongo → PostgreSQL CDC snapshot must land missing nested fields as SQL NULL | P1 | CDC | M | Open | R2, R9 | Unverified | | |
| DW-D346 | A CDC mapping review must be scoped to its own schedule and table, and be manageable over MCP | P1 | CDC | M | Open | R8 | Unverified | | |
| DW-D94 | The PII gate must detect email, phone, IP and government IDs by name and value | P1 | Masking/PII | M | Open (ambiguous) | R11 | Unverified | | |
| DW-D148 | Mongo / Elasticsearch timestamps need a risk contract only when sub-millisecond digits really exist; JSONB → object is lossless | P1 | Masking/PII | M | PR #433 (verified on servers) | R3, R8, R9 | Unverified | | |
| DW-D349 (non-PG) | redact on a Mongo JSON field must also redact flattened sub-columns on non-PG destinations | P1 | Masking/PII | S | Open (ambiguous) | R11, R9 | Unverified | | |
| DW-D449 | A column declared omitted must never reach Qdrant | P1 | Masking/PII | S | Open | story-specific | Verified (QA) | | QA confirmed fixed in production on `cb16e0f681f5`: QD1u PG to Qdrant `6b20660e993cb99ce2afc0f3` 29 points / 0 long_txt; QD5u Mongo to Qdrant `6b206a5d993cb99ce2afc192` 30 / 0. |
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
| DW-D453 | A SQL Server → Oracle recurring sync must survive run 2 | P2 | Schedules | S | Open | story-specific | Open | | Still open on `94eec6264`. Run 2 blocked NVARCHAR(MAX) to TEXT (job `6b2091922a78d1be17b27a2b`). |
| DW-D456 | A propagate_columns schedule must carry a source column added before its first run | P2 | Schedules | S | Open | story-specific | Unverified | | |
| DW-D455 | A masked JSON column must land in MariaDB | P2 | Masking/PII | S | Open | story-specific | Open | | Still open on `94eec6264`. A MariaDB JSON CHECK refused 28 of 29 rows (job `6b2098022a78d1be17b27bc1`). |
| DW-D399 | mask_pii protection proof fails the whole job on an empty JSON value ({}) | P2 | Masking/PII | S | Open (partly fixed) | story-specific | Open (partial) | | QA production retest on `94eec6264`: PostgreSQL to MySQL with an empty object passes. Oracle to Elasticsearch still fails the protection proof (job `6b2093182a78d1be17b27b02`). |
| DW-D414 | Mirror verification must profile transformed columns as transformed, so hash_pii cannot fail a correct load | P2 | Verification/proof | S | Open | R5 | Unverified | | |
| DW-D439 | A filtered upsert that is re-run over an exact destination must stay green | P2 | Verification/proof | S | Open | story-specific | Unverified | | |
| DW-D301 | Elasticsearch loads without document identity must be blocked at preflight | P2 | Connectors | S | Open | R4, R8 | Unverified | | |
| DW-D304 | Weaviate failures must surface per-object reasons and honest counts | P2 | Connectors | S | Open | R9, R11 | Unverified | | |
| DW-D313 | HubSpot contacts must be typed from property metadata, with empty dates as NULL | P2 | Connectors | S | Open | R2, R3 | Unverified | | |
| DW-D326 | A long transfer must not starve other jobs on the same connector without a visible queue state | P2 | Connectors | M | Open (deferred) | R10 | Unverified | | |
| DW-D383 | Connector type mariadb must be usable or refused at save/test | P2 | Connectors | S | Open | R8 | Unverified | | |
| DW-D450 | Neo4j sources must support upsert | P2 | Connectors | M | Open | story-specific | Unverified | | |
| DW-D451 | Qdrant float payload values must map to FLOAT/DOUBLE | P2 | Connectors | S | Open | story-specific | Open | | Still open on `94eec6264`. Qdrant `ratio` is mapped as DECIMAL (jobs `6b2094e02a78d1be17b27b28` and `6b20930f2a78d1be17b27afd`). The page-tail loss is DW-D485, not this row. |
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
| DW-D459 | Fast COPY-staged upsert is silently skipped when the transfer has a transform recipe: load_method insert with no copy_fast_path and no copy_decline_reason | P3 | Transforms | S | Open | story-specific | Verified (QA) | | QA confirmed fixed in production on `cb16e0f681f5`: FU2 `6b206436993cb99ce2afc0ba` copy_decline names the recipe; FU1 `6b206558993cb99ce2afc0e1`; both box 30/30. |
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
| DW-D454 | Qdrant collections written by Datawrap must be readable as a source | P3 | Connectors | S | Open | story-specific | Open | | Still open on `94eec6264`. Source column missing: SOURCE_ID (job `6b20931c2a78d1be17b27b07`). |
| DW-D458 | Elasticsearch → PostgreSQL into a new table: the planner maps ES timestamps to TIMESTAMPTZ, labels the mapping lossless, then its own schema contract blocks the plan | P3 | Connectors | S | Open | story-specific | Open | | Still open on `94eec6264`. Naive timestamps are mapped to TIMESTAMPTZ (job `6b2093412a78d1be17b27b10`). |
| DW-U2 | Every REST error must carry error.reference in one taxonomy | P3 | UX | S | PR #433 (verified on servers) | R11 | Unverified | | |
| DW-D309 | Stall messages and /health must name the endpoint actually dialled for connection-string Mongo connectors | P3 | UX | S | PR #433 (verified on servers) | R11 | Unverified | | |
| DW-D324 | Signup UI must map each resend error code to its own message | P3 | UX | S | Open | R11 | Unverified | | |
| DW-D386 | Resume refusal after cancel must match the job's own committed-row accounting | P3 | UX | S | Open | R9 | Unverified | | |
| DW-D415 | The Overview throughput chart must plot the same conserved rows its badge totals | P3 | UX | S | Open | R11 | Unverified | | |
| DW-D435 | The Schedules "Waiting on a decision" panel must name routes by connection name and give advice that fits the finding (not raw UUIDs and a generic "Open Validate") | P3 | UX | S | Open | story-specific | Unverified | | |
| DW-D464 | A CDC schedule whose key is mapped with no transform must run, not be refused for a key transform "integer" that was never configured (regression) | P0 | CDC | S | — (new, QA round 92) | R6, R8, story-specific | Fixed (merged in #452, 8197398e0); QA has not verified | | The write-path numeric wire guard rewrites a stored transform `none` on a numeric key to `integer`. The CDC guard exempts only that integer/decimal swap when the declaration is identity and both carriers are numeric. `upper`, `hash_pii`, `mask_pii`, `trim`, `datetime`, `uuid`, and a text→integer cast still refuse at save and at run. `declared_transform` is not returned by Map and is stripped before a schedule is stored. Proof: `apps/api/tests/test_d464_cdc_unconfigured_key_transform.py`. Not verified by QA. Retest S6h SQL Server→MySQL, S6i SQL Server→PostgreSQL, S6j MySQL→PostgreSQL CDC schedules (BR-31, BR-43, BR-47). |
| DW-D463 | A failed run must never claim it dropped its table and rolled the watermark back when cleanup could not reach the destination; the next incremental_append must not re-append the full source | P0 | Sync mode | M | — (new, QA round 91) | R1, R7, R9 | Fixed (merged in #453, dd19e7508); QA has not verified | | A failed probe was treated as a successful drop. Confirmation is now per table: a confirmed main-table drop rewinds the cursor even if the quarantine drop cannot connect, and an object-store delete that returns rewinds even if the follow-up listing fails. An unconfirmed main table keeps the position and stores a reconciliation marker (restore point, rows that may remain, table). The next incremental read settles that marker before reading the source: absent or 0 rows rewinds, the expected count keeps the position, any other count refuses and names the cause. Proof: `apps/api/tests/test_d463_unconfirmed_cleanup.py`. Not verified by QA. Retest QAR91-SD2 PostgreSQL→MySQL incremental_append with MySQL unreachable between write and cleanup (BR-40, BR-03, BR-20, BR-21). |
| DW-D462 | A propagate_columns schedule into MongoDB must carry a new source column | P1 | Schedules | M | — (new, QA round 91) | R6, R8, story-specific | Fixed (merged in #460, 7626067cb; follow-up #462, 353131a4d); QA has not verified | | Every sink with no column DDL (not only MongoDB and DynamoDB) maps a source column the stored schedule did not name when the sink already exists. #462 hardens the empty-profile case: a probe that says the sink exists but returns no fields still maps the column. It does not claim to fix an unreproduced cold-run flake. An intentional omit stays omitted. A collection that does not exist yet is created from the stored map only when that map already covers every source column; otherwise the run is still refused. `manual_review` still refuses. Proof: `apps/api/tests/test_d462_schemaless_propagate_column.py`. QA has not verified. |
| DW-D465 | A failed incremental_append must report the partial rows it left, and the next run must not blame outside this pipeline | P2 | Verification/proof | S | — (new, QA round 92) | R9, R11 | Open | | Reproduced on `1a83a0054ce6`: QAR92-D463C run 3 `6b1b72da66ba7cf1eedeaebf` (1,024 rows left, rows_written unmeasured), run 4 refused rows modified outside this pipeline. Not re-run on `94eec6264`. |
| DW-D466 | A SQL Server widen that keeps NVARCHAR must not also widen an unrelated INT column to BIGINT | P3 | Sync mode | S | — (new, QA retest of DW-D368) | R3, story-specific | Fixed (merged in #458, 1480ea027); QA has not verified | | Job `6b2098e32a78d1be17b27be0`. `ddl_carrier_type('INTEGER')` is BIGINT, so a query source's INTEGER is not a catalog measurement: beside an NVARCHAR widen, qty stays INT when the peeked values fit in int32. A catalog BIGINT (known bit width) still alters the integer. An integral sample outside int32, including `3000000000.0`, still widens. A value past the peek fails at insert instead of being truncated. INTEGER-into-INT and an empty source type were already left alone. Proof: `apps/api/tests/test_d368_destructive_ddl.py`. QA has not verified. |
| DW-D467 | A leading-zero identifier past the plan sample must be quarantined at write, never stored as the number with the zero removed | P1 | Transforms | M | — (new, silent data loss on the base branch) | R3, R8, story-specific | Fixed (merged in #459, 55aa13961); QA has not verified | | Reproduced on the base branch: the S3 plan samples 50 rows, a CSV of plain ints with `007` on row 200 is planned as an integer, and the run stored 7 with no warning. The write quarantines `007`, `+007`, `-007`, `00` and `0042`. `0,5`, `0,07`, `00.5`, `0e5` and `01e3` stay numbers, so a decimal-comma price column is not a fidelity collapse. `01,5` and `007.5` stay identifiers. File, Parquet, S3, SFTP, GCS and Azure share that write. Proof: `apps/api/tests/test_d319_d402_file_inference_and_dedupe.py`, `apps/api/tests/test_d319_plan_then_run_leading_zero_e2e.py`. QA has not verified. |
| DW-D468 | A SQL Server datetime2(7) recurring sync into MySQL must not block on run 2 when a value has a non-zero 7th fractional digit | P1 | Sync mode | S | — (QA round 93) | R3, story-specific | Fixed (merged in #461, 1a11cf4c7); QA has not verified | | Applies whenever the existing destination column is at the engine's max fractional precision (MySQL DATETIME(6), PostgreSQL TIMESTAMP(6), including a bare PostgreSQL timestamp, and a first run into a column the operator already created at that precision). The 7th digit is truncated (at most 100 ns, never rounded) and the warning names the column and the count in sampled source rows. It does not block, pause, or alter the column to DATETIME(7). MySQL bare DATETIME and TIMESTAMP are fractional precision 0, so datetime through datetime(5) and timestamp(3) still block. A date, a timezone loss, and a decimal scale stay blocking. Proof: `apps/api/tests/test_d468_mysql_datetime_fsp_on_reread.py`, `apps/api/tests/test_d468_seventh_digit_run2.py`. QA has not verified. |
| DW-D469 | Schedule sources on MySQL and SQL Server must not report primary-key metadata unavailable when the table still has a primary key | P1 | Schedules | S | — (QA round 93) | R6, story-specific | Open | | Seen on `e89fd339e` and `3f4b42b80`. Not seen on `a65a1cae9` or `1480ea027`. Could not be reproduced on `b56713952`: a live MariaDB table with a primary key reports `primary_key_observed`. Pending QA's next full schedule cycle on production. No speculative fix. QA has not verified. |
| DW-D470 | A MySQL datetime(6) load into an existing MySQL datetime column must not round sub-second values away | P1 | Sync mode | S | — (pre-existing on the base branch) | R3, story-specific | Fixed (merged in #461, 1a11cf4c7); QA has not verified | | Same catalog path as DW-D468: a bare MySQL datetime was read as DATETIME(6), so a datetime(6) source looked like no narrowing and MySQL rounded the fraction into a datetime(0) column. The probe now reports fractional precision 0, and the load blocks. Proof: `apps/api/tests/test_d468_seventh_digit_run2.py`. QA has not verified. |
| DW-D485 | A Qdrant or Redis read must not stop after the first chunk when another page token is live | P1 | Connectors | S | — (round 93 row counts) | R3, story-specific | Fixed (merged in #463, 699436eb2); QA has not verified | | Qdrant scroll ignores row offset. On `3be2aa266` a 30-point read with the chunk forced to 5 wrote 5 and stopped, because the probe dropped `next_page_offset`. A short page with no catalog count did the same to Redis (adaptive chunk 11, SCAN pages of 5, wrote 5). A known Redis total of 30 with that same page mismatch already writes 30 on base, because the catalog count keeps a short page open. Proof: `apps/api/tests/test_d485_document_page_tail.py`. QA has not verified. The DynamoDB loss is DW-D486. |
| DW-D486 | A DynamoDB load into MySQL, SQL Server, or Oracle must land every item | P1 | Connectors | S | — (round 93 row counts) | R3, story-specific | Open | | HIGH. Round 93: DynamoDB → MySQL, SQL Server, and Oracle landed 5 or 11 of 30 rows. Not fixed by #463. The stream does not short-page-stop DynamoDB, and a local moto table of 30 items into MySQL landed 30 (chunk 5, `LastEvaluatedKey` set on the first scan page). Root cause is unknown and needs a production repro. QA has not verified. |
| DW-D475 | Schedule detail Activate must confirm, and Activate and Pause must toast the result | P1 | UX | S | — (production pass) | story-specific | Fixed (in PR #465); QA has not verified | | HIGH. Activate on a paused schedule asks before the cadence starts. Cancel leaves it paused. Pause does not ask. Both toast the schedule name after the save succeeds, before the list refresh. Proof: `apps/web/src/lib/scheduleToggle.test.ts`. QA has not verified. |
