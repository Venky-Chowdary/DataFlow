# Historical defect reconciliation tracker

Working tracker for [DW-R10](migration-remediation-stories.md#dw-r10--live-acceptance-and-backlog-reconciliation).
It lists every story in the
[10 December historical inventory](migration-defect-stories-2026-12-10.md); the
story text and acceptance criteria stay in that document. Priority, area,
estimate, historical status and rules are copied from the inventory unchanged.

**Every current status starts as `Unverified`.** Change it only with a
recorded reproduction on a named revision. Engineering does not write
`Verified`; only QA does, after a production retest on the defect's own
source/destination pair. Use one of: `Unverified`,
`Open` (reproduced), `Fixed locally`, `Deployed`, `Not reproduced`,
`Blocked` (environment unavailable; not a pass) or `Closed with evidence`.
`Evidence` must name the revision, the test or scenario, and the result.
`story-specific` in Rules means the inventory states the rule in prose
rather than citing R1–R12.

Totals: 131 stories — P0 13, P1 47, P2 50, P3 21. Four stories (DW-D462, DW-D463, DW-D464, DW-D465) were added on 15 December 2026 from the product-owner handoff (QA rounds 91–92). They are not part of the original 127.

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
| DW-D299 | Cancel must stop the row-by-row fallback writer immediately and report the true committed count | P0 | Sync mode | M | Open | R1, R9 | Deployed | | In production `94eec6264` (commit `68351e064`). Not yet verified by QA. Retest: cancel a per-row fallback/child-table load; true committed count; retry 409 while live (BR-42, BR-22). |
| DW-D368 | A widen approval must never narrow or damage a SQL Server destination column | P0 | Sync mode | L | PR #433 (verified on servers) | R3, R7, R9 | Deployed | | In production `94eec6264` (commit `fa8a12e6e`). Not yet verified by QA. Retest: SQL Server NVARCHAR(400) widen keeps NVARCHAR and Unicode; quarantine-all restores (BR-08, BR-38). |
| DW-D369 | _id and primary keys must never be fuzzy-mapped from an unrelated source column | P0 | Sync mode | M | PR #433 (code review only) | R4, R9 | Deployed | | In production `94eec6264` (commits `fa8a12e6e`, `c517e3500`, `e7b95dff1`). Not yet verified by QA. Retest: PG DATE `d` → existing Mongo: no `_id` auto-map; schedule save refuses an unapproved key (BR-16, BR-47). |
| DW-D442 | A schedule must keep and apply the row filter the user planned | P0 | Transforms | M | Open | story-specific | Closed with evidence (REST create/run path); Deployed (paths added by `8183edce4`) | | QA round 92, `cb16e0f681f5`: box QAR92-SM5 MS→MY 32 rows / 0 with id 7, SN5 MY→PG 35 / 0, D463E PG→MY 29 / 0. Control on `1a83a0054ce6`: D463A 34 / 1, D463B 3,030 / 1 (`production-defects.md:4685`). GitOps/pilot/CDC-mirror-SCD2 refusal not yet verified. |
| DW-D319 | One bad value must not silently turn a whole CSV column into TEXT | P0 | Transforms | M | Open | R3, R8 | Deployed | | In production `94eec6264` (commit `bea1e29fe`). Not yet verified by QA. Retest: one bad qty → numeric column + 1 quarantined row with a reason (BR-15, BR-04). |
| DW-D402 | CSV overwrite with dedupe_key must collapse duplicates or refuse, never write both copies green | P0 | Transforms | M | Open | R4, R8, R9 | Open | | Was recorded as Verified (no defect on this branch). Still open on the MCP plan-then-start path. `1a83a0054ce6`: Q7r3 S3 CSV dup → PG overwrite, `dedupe_key` only on MCP `plan_transfer`, job `6b1b6fc366ba7cf1eedeae0b` completed 31 rows / 30 ids green. Run-level dedupe (Q7d) keeps 30. `migration-defect-progress.md` lists the MCP plan→start route as open. Retest on `94eec6264` (BR-18). |
| DW-D352 | pgvector document metadata must keep decimal precision and its proof must catch rounding | P0 | Verification/proof | S | Open | R3, R9 | Deployed | | In production `94eec6264` (commit `92507e998`). Not yet verified by QA. Retest: pgvector metadata scale kept; tampered 1.5 fails (BR-06, BR-66). |
| DW-D306 | Exact decimals must never be routed through float in JSONL output | P0 | Connectors | S | PR #433 (code review only) | R3, R9 | Deployed; one decision open | | In production `94eec6264` (commit `92507e998`). Not yet verified by QA. Retest: JSONL id 9 and JSON-nested decimals exact (BR-05). Scale-only fingerprint on file sinks remains the open product decision (BR-06); do not implement until confirmed. |
| DW-D318 | CRLF inside a quoted CSV field must be preserved byte for byte | P0 | Connectors | S | Open | R12, R9 | Deployed | | In production `94eec6264` (commit `df4e7755c`, guard). Not yet verified by QA. Retest: quoted CRLF kept byte for byte, SFTP and S3 (BR-61). |
| DW-D371 | TSV export must distinguish '' from NULL and quote cells containing quotes | P0 | Connectors | S | PR #433 (code review only) | R2, R12 | Deployed | | In production `94eec6264` (commit `df4e7755c`). Not yet verified by QA. Retest: query console TSV export NULL vs ''; append to old dialect refused (BR-12, BR-61). |
| DW-U1 | Connector save and test must refuse libpq service=, ODBC Driver=/DSN=/FILEDSN and similar server-side file reads | P0 | Security | S | PR #433 (verified on servers) | R11 | Deployed | | In production `94eec6264` (commit `68351e064`). Not yet verified by QA. Retest: libpq service= / ODBC DSN forms refused at save/test/dial; `service=` inside a password accepted (BR-56). |
| DW-D210 | Oracle upsert of '' must not leave a torn row | P1 | Sync mode | M | Open (ambiguous) | R1, R2, R9 | Unverified | | |
| DW-D286 | One non-JSON Kafka message must be quarantined, not fail the run | P1 | Transforms | S | Open (ambiguous) | R1, R9 | Unverified | | |
| DW-D294 | Quarantine replay must write the edited cell values, for both payload shapes | P1 | Transforms | S | Open | R1, R9 | Unverified | | |
| DW-D86 | Kafka sources: NULL keys must never bind the NULL sentinel, and offsets must commit only after the destination is accepted | P1 | CDC | M | Open (ambiguous) | R1, R2, R9 | Unverified | | |
| DW-D315 | Mongo → PostgreSQL CDC snapshot must land missing nested fields as SQL NULL | P1 | CDC | M | Open | R2, R9 | Unverified | | |
| DW-D346 | A CDC mapping review must be scoped to its own schedule and table, and be manageable over MCP | P1 | CDC | M | Open | R8 | Unverified | | |
| DW-D94 | The PII gate must detect email, phone, IP and government IDs by name and value | P1 | Masking/PII | M | Open (ambiguous) | R11 | Unverified | | |
| DW-D148 | Mongo / Elasticsearch timestamps need a risk contract only when sub-millisecond digits really exist; JSONB → object is lossless | P1 | Masking/PII | M | PR #433 (verified on servers) | R3, R8, R9 | Unverified | | |
| DW-D349 (non-PG) | redact on a Mongo JSON field must also redact flattened sub-columns on non-PG destinations | P1 | Masking/PII | S | Open (ambiguous) | R11, R9 | Unverified | | |
| DW-D449 | A column declared omitted must never reach Qdrant | P1 | Masking/PII | S | Open | story-specific | Closed with evidence | | `cb16e0f681f5`: QD1u PG→Qdrant `6b20660e993cb99ce2afc0f3` 29 points / 0 long_txt; QD5u Mongo→Qdrant `6b206a5d993cb99ce2afc192` 30 / 0 (`production-defects.md:4685`). QA confirmed fixed in production. Not marked Verified by engineering. |
| DW-D325 | Transform proof must compare at the accepted carrier precision and never drop data on a proof false positive | P1 | Verification/proof | L | PR #433 (code review only) | R3, R9 | Unverified | | |
| DW-D359 | incremental_append schedules must verify only this run's appended rows and accept self-propagated columns | P1 | Verification/proof | XL | PR #433 (code review only) | R1, R6, R9 | Unverified | | |
| DW-D187 | Snowflake as destination must plan and stage without the 45 s destination-probe timeout | P1 | Connectors | M | Open | R8, R10 | Blocked | | Snowflake PAT expired 31 rounds (`qa-coverage.md:2125`). Environment unavailable; not a pass. |
| DW-D281 | Black-holed or silent endpoints must release pool workers within the stated budget | P1 | Connectors | L | Open | R10 | Unverified | | |
| DW-D285 | Exact decimals must not be float-rounded into Weaviate | P1 | Connectors | S | Open (ambiguous) | R3, R7 | Unverified | | |
| DW-D293 | Kafka → new Weaviate must create native property types and leave nothing behind on failure | P1 | Connectors | M | Open | R3, R7, R9 | Unverified | | |
| DW-D300 | Append and upsert into an existing Elasticsearch index must load the index mapping as the destination schema | P1 | Connectors | M | Open | R1, R4, R8 | Unverified | | |
| DW-D314 | BigQuery list and sample must use the same client path as test_connector | P1 | Connectors | M | Open | R10, R11 | Unverified | | |
| DW-D321 | Connector calls must never starve the workers that serve /api/v1 health and metadata | P1 | Connectors | L | Open | R10 | Unverified | | |
| DW-D434 | Re-running an overwrite into a CSV file that Datawrap itself wrote must not be blocked by "lossy cast" reviews inferred from that file | P1 | Connectors | M | Open | story-specific | Not reproduced (Redis half); CSV half Unverified | | Redis half: RZR1b PG→Redis `6b206841993cb99ce2afc13b` 29 box-exact on `cb16e0f681f5`. CSV half (SFTP and S3 overwrite runs 2–5, lossy_cast from Datawrap's own file) not retested. |
| DW-D447 | Worker threads must never run out silently | P1 | Connectors | L | Open | story-specific | Unverified | | |
| DW-D322 | Self-serve signup from www.datawrap.io must pass the human check | P1 | Security | S | PR #433 (code review only) | R11 | Unverified | | |
| DW-D335 | An additive source column must never rewind the cursor or re-append the boundary row | P1 | Sync mode | M | PR #433 (code review only) | R1, R6 | Unverified | | |
| DW-D382 | Row filter eq true must match a MySQL BOOLEAN (TINYINT(1)) column | P1 | Transforms | S | Open | R2, R3 | Unverified | | |
| DW-D443 | A saved recipe that drops a MongoDB document field must drop all of its flattened sub-fields | P1 | Transforms | S | Open | story-specific | Open (partly fixed) | | `cb16e0f681f5`: RC5 Mongo→PG `6b2062cc993cb99ce2afc01a` 25/25, `_id` still lands (`production-defects.md:4613`). |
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
| DW-D47 | scd2 and mirror into Snowflake must run, or preflight must block with the real reason | P2 | Sync mode | M | Open (ambiguous) | R6, R8 | Blocked | | Snowflake PAT expired 31 rounds (`qa-coverage.md:2125`). Environment unavailable; not a pass. |
| DW-D55 | Datawrap's own column renames must map at full confidence on later runs | P2 | Sync mode | M | Open (ambiguous) | R4 | Unverified | | |
| DW-D97 | Incremental sync out of a Datawrap-created SQLite table must not fail on TEXT timestamps | P2 | Sync mode | S | Open (ambiguous) | R1, R8 | Unverified | | |
| DW-D182 | Second runs into a Datawrap-created Snowflake table with JSON must not be blocked | P2 | Sync mode | M | Open (ambiguous) | R4, R8 | Blocked | | Snowflake PAT expired 31 rounds (`qa-coverage.md:2125`). Environment unavailable; not a pass. |
| DW-D73 | JSON → Snowflake VARIANT must be compared semantically and a correct load kept | P2 | Verification/proof | M | Open (ambiguous) | R3, R9 | Blocked | | Snowflake PAT expired 31 rounds (`qa-coverage.md:2125`). Environment unavailable; not a pass. |
| DW-D216 | pgvector document layout must pass its own metadata check on correct data | P2 | Verification/proof | M | Open (ambiguous) | R3, R9 | Unverified | | |
| DW-D72 | PostgreSQL UUID → Snowflake must be a lossless same-name mapping | P2 | Connectors | S | Open (ambiguous) | R3, R4 | Blocked | | Snowflake PAT expired 31 rounds (`qa-coverage.md:2125`). Environment unavailable; not a pass. |
| DW-D76 | PostgreSQL bytea must load into Snowflake BINARY | P2 | Connectors | S | Open (ambiguous) | R2, R3 | Blocked | | Snowflake PAT expired 31 rounds (`qa-coverage.md:2125`). Environment unavailable; not a pass. |
| DW-D77 | PostgreSQL arrays must land in Snowflake ARRAY/VARIANT, and table and query mode must agree | P2 | Connectors | M | Open (ambiguous) | R2, R3, R8 | Blocked | | Snowflake PAT expired 31 rounds (`qa-coverage.md:2125`). Environment unavailable; not a pass. |
| DW-D83 | SASL_PLAINTEXT Kafka connectors must introspect and transfer, not only test | P2 | Connectors | S | Open (ambiguous) | R10, R11 | Unverified | | |
| DW-D139 | DynamoDB and Neo4j destinations must load plain typed tables or not be advertised | P2 | Connectors | M | Open (ambiguous) | R3, R8 | Open | | DynamoDB half reproduced on `cb16e0f681f5`: V11 MY→DYN `6b206b2b993cb99ce2afc1b1` destination schema could not be read, 12 columns (`production-defects.md:4686`). Neo4j destination remains source-only by design. Earlier V11 `6b1d535289e1fb259bf49a56` (12 Dec). |
| DW-D147 | MongoDB as source must reach relational destinations with dates and empty sub-documents | P2 | Connectors | M | Open (ambiguous) | R2, R3 | Unverified | | |
| DW-D287 | Kafka → PostgreSQL overwrite must not hang at 'Writing batch' | P2 | Connectors | S | Open (ambiguous) | R10 | Unverified | | |
| DW-D311 | Notion database_rows must be plannable and transferable | P2 | Connectors | S | Open (ambiguous) | R8 | Unverified | | |
| DW-D103 | Contact Sales submissions must reach sales@datawrap.io | P2 | UX | S | Open (ambiguous) | R11 | Unverified | | |
| DW-D218 | Platform admins must be able to reach legacy (unassigned) data from the workspace switcher | P2 | UX | S | Open (ambiguous) | R11 | Unverified | | |
| DW-D452 | hash_pii on a pgvector/PostgreSQL jsonb column must pass its own proof | P2 | Transforms | S | Open | story-specific | Open | | Reproduced on `1a83a0054ce6` only (`production-defects.md:4687`): P6 PGV→MS `6b1bf2d366ba7cf1eedeb224` Destination drift on column payload. Dev partial mitigation recorded in progress; not a close. |
| DW-D389 | SCD2 into TimescaleDB must work like PostgreSQL or be refused at create | P2 | Schedules | S | Open | R6, R8 | Unverified | | |
| DW-D453 | A SQL Server → Oracle recurring sync must survive run 2 | P2 | Schedules | S | Open | story-specific | Open | | Reproduced on `cb16e0f681f5`: QAR92-SK5 runs `6b207b70993cb99ce2afc23f`, `6b207be8993cb99ce2afc260`, `6b207c53993cb99ce2afc271`, `6b207cb5993cb99ce2afc29f` (`production-defects.md:4686`). |
| DW-D456 | A propagate_columns schedule must carry a source column added before its first run | P2 | Schedules | S | Open | story-specific | Open | | Reproduced on `1a83a0054ce6` only (`production-defects.md:4687`): SJc run 1 `6b1b51e466ba7cf1eedea9f5`, SJd `6b1b550666ba7cf1eedeab4a`, `6b1b558b66ba7cf1eedeaba6`. Same propagation design as DW-D462. |
| DW-D455 | A masked JSON column must land in MariaDB | P2 | Masking/PII | S | Open | story-specific | Open | | Reproduced on `cb16e0f681f5`: N22 S3→MARIA `6b206227993cb99ce2afbfa3` (1/29 written); T6h PG→MARIA `6b206369993cb99ce2afc08a` (`production-defects.md:4686`). |
| DW-D399 | mask_pii protection proof fails the whole job on an empty JSON value ({}) | P2 | Masking/PII | S | Open (partly fixed) | story-specific | Open | | Reproduced on `cb16e0f681f5`: ORA→ES V2 `6b206aa7993cb99ce2afc1a7` protection proof failed on PAYLOAD (`production-defects.md:4686`). Also K2 `6b1b513f66ba7cf1eedea96c` on `1a83a0054ce6`. |
| DW-D414 | Mirror verification must profile transformed columns as transformed, so hash_pii cannot fail a correct load | P2 | Verification/proof | S | Open | R5 | Unverified | | |
| DW-D439 | A filtered upsert that is re-run over an exact destination must stay green | P2 | Verification/proof | S | Open | story-specific | Not reproduced | | `cb16e0f681f5`: C23 `6b206003993cb99ce2afbebb`, C23r3 `6b20619a993cb99ce2afbf65` MS→MS 29 box-exact (`production-defects.md:4688`). One rerun. Close only after two more clean QA runs. Fix `bb8d74456` is in production; more work sits unmerged on `fix/incremental-proof-false-failures` (merge decision pending). |
| DW-D301 | Elasticsearch loads without document identity must be blocked at preflight | P2 | Connectors | S | Open | R4, R8 | Unverified | | |
| DW-D304 | Weaviate failures must surface per-object reasons and honest counts | P2 | Connectors | S | Open | R9, R11 | Unverified | | |
| DW-D313 | HubSpot contacts must be typed from property metadata, with empty dates as NULL | P2 | Connectors | S | Open | R2, R3 | Unverified | | |
| DW-D326 | A long transfer must not starve other jobs on the same connector without a visible queue state | P2 | Connectors | M | Open (deferred) | R10 | Unverified | | |
| DW-D383 | Connector type mariadb must be usable or refused at save/test | P2 | Connectors | S | Open | R8 | Unverified | | |
| DW-D450 | Neo4j sources must support upsert | P2 | Connectors | M | Open | story-specific | Open | | Reproduced on `1a83a0054ce6` only (`production-defects.md:4687`): K5 `6b1b51e966ba7cf1eedea9fa`, K6 `6b1b540066ba7cf1eedeaadc`, K7 `6b1b54e266ba7cf1eedeab37`, K8 `6b1b555e66ba7cf1eedeab8e`, NE4 `6b1bf37b66ba7cf1eedeb275`, NE6 `6b1bf56566ba7cf1eedeb2e3`. |
| DW-D451 | Qdrant float payload values must map to FLOAT/DOUBLE | P2 | Connectors | S | Open | story-specific | Open | | Reproduced on `cb16e0f681f5`: B17 `6b206300993cb99ce2afc02f`, QD9 `6b206340993cb99ce2afc058`, V21 `6b20680f993cb99ce2afc133` blocked; K10 `6b207bf8993cb99ce2afc268` 5/30 and K9 `6b207b86993cb99ce2afc256` 11/30 quarantined (`production-defects.md:4686`). |
| DW-D457 | A run must never sit silently in preflight ("Validating mapping and schema…") for 15 minutes while the connector pool is idle | P2 | Connectors | M | Open | story-specific | Open | | Reproduced on `1a83a0054ce6` only, not clean (tunnel churn) (`production-defects.md:4687`): QAR92-S6g run 2 `6b1b5b4c66ba7cf1eedead1e`, 916 s watchdog. |
| DW-D340 | The breached-password check must apply to signup, invite-accept and reset | P2 | Security | S | Open | R11 | Unverified | | |
| DW-D323 | Signup with an existing account's email must show truthful copy and a sign-in path | P2 | UX | S | Open | R11 | Unverified | | |
| DW-D339 | Notification e-mails must link only to https://datawrap.io/jobs/<id> | P2 | UX | S | Open | R11 | Unverified | | |
| DW-D384 | Exit rehearsal must extract to a destination Cloud allows and show the real reason | P2 | UX | M | Open | R11 | Unverified | | |
| DW-D367 | Overwrite plus an explicit dedupe_key on a file source must collapse deterministically | P2 | Transforms | S | PR #433 (later false pass, see DW-D402) | R4, R8 | Unverified | | |
| DW-D316 | Mongo CDC keyed on a business key must check change-stream pre-images at preflight | P2 | CDC | S | Open | R8 | Unverified | | |
| DW-D422 | Saving a schedule must enforce every open plan blocker, as Execute does | P2 | CDC | S | Open | story-specific | Open | | Reproduced on `1a83a0054ce6` only (`production-defects.md:4687`): D422c-ms-cdc-off-pg run 1 `6b1b54c466ba7cf1eedeab23` failed on the blocker the plan had already reported. |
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
| DW-D459 | Fast COPY-staged upsert is silently skipped when the transfer has a transform recipe: load_method insert with no copy_fast_path and no copy_decline_reason | P3 | Transforms | S | Open | story-specific | Closed with evidence | | `cb16e0f681f5`: FU2 (recipe) `6b206436993cb99ce2afc0ba` copy_decline names the recipe; FU1 `6b206558993cb99ce2afc0e1` copy_binary_server_to_server_upsert; both box 30/30. QA confirmed fixed in production. Not marked Verified by engineering. |
| DW-D390 | Quarantine summary must count rows, not cell findings, and reconcile to zero unaccounted | P3 | Verification/proof | S | Open | R9 | Unverified | | |
| DW-D394 | Mirror runs that pass Gate-8 must feed the Trust Report | P3 | Verification/proof | S | Open | R9 | Unverified | | |
| DW-D460 | SQL Server → new Oracle table: plan says safe_to_start=false because of a tstz "block" (DATETIMEOFFSET(7) → TIMESTAMP(7) WITH TIME ZONE) that its own preflight does not list; the schedule is saved and run 1 completes exact | P3 | Verification/proof | S | Open | story-specific | Open | | Reproduced on `1a83a0054ce6` only (`production-defects.md:4687`): K49 `6b1bf39f66ba7cf1eedeb28a` plan unsafe, job completed exact. Not re-run on `cb16e0f681f5`. |
| DW-D461 | S3 CSV → new Elasticsearch index: the run writes every document and then fails its own read-back check comparing "-1.5e-10" with the stored "-0.00000000015" (same number) | P3 | Verification/proof | S | Open | story-specific | Open | | Reproduced on `1a83a0054ce6` only (`production-defects.md:4687`): K3 `6b1b517066ba7cf1eedea9b5`, K15 `6b1b736166ba7cf1eedeaf0d`, K26 `6b1bf3a166ba7cf1eedeb28c`, K27 `6b1bf3cd66ba7cf1eedeb297`, V5c `6b1bf62b66ba7cf1eedeb320`. Not re-run on `cb16e0f681f5`. |
| DW-D305 | Metadata/introspection reads on PostgreSQL must not leave idle-in-transaction sessions | P3 | Connectors | S | Open | R10 | Unverified | | |
| DW-D307 | JSONL writer must write explicit null for NULL JSON/JSONB columns | P3 | Connectors | S | PR #433 (code review only) | R2 | Unverified | | |
| DW-D312 | Notion test must accept the bare hostname api.notion.com | P3 | Connectors | S | Open | R10 | Unverified | | |
| DW-D353 | Black-holed PostgreSQL / SQL Server endpoints must report 'did not answer the handshake' | P3 | Connectors | S | Open | R10 | Unverified | | |
| DW-D354 | Oracle connector test must give up on a black-holed endpoint within ≈15 s | P3 | Connectors | S | Open | R10 | Unverified | | |
| DW-D358 | Mongo replica-set member through a tunnel must name the real cause and suggest directConnection=true | P3 | Connectors | S | PR #433 (code review only) | R10 | Unverified | | |
| DW-D454 | Qdrant collections written by Datawrap must be readable as a source | P3 | Connectors | S | Open | story-specific | Open | | Reproduced on `cb16e0f681f5`: QD3u QDRANT→PG `6b206731993cb99ce2afc10f` plan safe, then Source column missing: SOURCE_ID (`production-defects.md:4686`). |
| DW-D458 | Elasticsearch → PostgreSQL into a new table: the planner maps ES timestamps to TIMESTAMPTZ, labels the mapping lossless, then its own schema contract blocks the plan | P3 | Connectors | S | Open | story-specific | Open | | Reproduced on `cb16e0f681f5`: V38 ES→MS `6b2062c9993cb99ce2afc016` TIMESTAMPTZ refuses naive wall-clock (`production-defects.md:4686`). |
| DW-U2 | Every REST error must carry error.reference in one taxonomy | P3 | UX | S | PR #433 (verified on servers) | R11 | Unverified | | |
| DW-D309 | Stall messages and /health must name the endpoint actually dialled for connection-string Mongo connectors | P3 | UX | S | PR #433 (verified on servers) | R11 | Unverified | | |
| DW-D324 | Signup UI must map each resend error code to its own message | P3 | UX | S | Open | R11 | Unverified | | |
| DW-D386 | Resume refusal after cancel must match the job's own committed-row accounting | P3 | UX | S | Open | R9 | Unverified | | |
| DW-D415 | The Overview throughput chart must plot the same conserved rows its badge totals | P3 | UX | S | Open | R11 | Unverified | | |
| DW-D435 | The Schedules "Waiting on a decision" panel must name routes by connection name and give advice that fits the finding (not raw UUIDs and a generic "Open Validate") | P3 | UX | S | Open | story-specific | Unverified | | |
| DW-D464 | A CDC schedule whose key is mapped with no transform must run, not be refused for a key transform "integer" that was never configured (regression) | P0 | CDC | S | — (new, QA round 92) | R6, R8, story-specific | Fixed (in PR #452) | | Root cause: the write-path numeric wire guard rewrote a stored transform `none` (and a missing transform) to `integer` before `_refuse_cdc_key_transforms`. The guard now reads `declared_transform`. An explicit `integer`, `upper`, or code crosswalk still refuses, including at schedule save (R8). Proof: `apps/api/tests/test_d464_cdc_unconfigured_key_transform.py` (SQL Server→MySQL, SQL Server→PostgreSQL, MySQL→PostgreSQL, GET /schedules mapping shape). Not verified by QA. Retest those three CDC schedules: three runs with inserts, updates and deletes; destination equals the source by box read, deletes included (BR-31, BR-43, BR-47). |
| DW-D463 | A failed run must never claim it dropped its table and rolled the watermark back when cleanup could not reach the destination; the next incremental_append must not re-append the full source | P0 | Sync mode | M | — (new, QA round 91) | R1, R7, R9 | Open | | Reproduced on `1a83a0054ce6`, 10 Dec 2026: QAR91-SD2 PG→MY run 1 `6b1ac55466ba7cf1eedea096` (false byte-identical claim, 30 rows stayed), run 2 `6b1ac91b66ba7cf1eedea152` → box 61 rows / 32 ids. Round 92 D463A–E: not reproduced (needs a destination drop between write and cleanup). QA `production-defects.md:4622-4630`, `:4688`. |
| DW-D462 | A propagate_columns schedule into MongoDB must carry a new source column | P1 | Schedules | M | — (new, QA round 91) | R6, R8, story-specific | Open | | Reproduced on `cb16e0f681f5`: QAR92-SO9 PG→MONGO runs 3–5 `6b2061f2993cb99ce2afbf86`, `6b20625b993cb99ce2afbfe3`, `6b2062b9993cb99ce2afc00b` "neither mapped nor declared omitted: tier". Round 91 SO3–SO6 on `1a83a0054ce6`. QA `production-defects.md:4632-4640`, `:4686`. |
| DW-D465 | A failed incremental_append must report the partial rows it left, and the next run must not blame "outside this pipeline" | P2 | Verification/proof | S | — (new, QA round 92) | R9, R11 | Open | | Reproduced on `1a83a0054ce6`: QAR92-D463C run 3 `6b1b72da66ba7cf1eedeaebf` (1,024 rows left, rows_written unmeasured), run 4 refusal "Rows were modified, deleted or added outside this pipeline". Not re-run on `cb16e0f681f5`. QA `production-defects.md:4675-4682`. |
