# Historical defect stories and acceptance criteria

> **Historical snapshot, not current status:** These 127 stories were recorded
> as open against production build `1a83a0054ce6` on 10 December 2026.
> Their priorities and statuses below are retained from that snapshot and
> must be reverified against the target release. Some fixes have since been
> made locally; do not infer production deployment or an up-to-date count.
> Four stories (DW-D462, DW-D463, DW-D464, DW-D465) were appended on
> 15 December 2026 from QA rounds 91–92. They were not in the 10 December
> snapshot. Current status lives in the reconciliation tracker.
> Refer to [the consolidated remediation backlog](migration-remediation-stories.md)
> and [verification progress](migration-defect-progress.md).

This document preserves the original story statement, affected routes,
acceptance criteria, edge cases, rules and test notes. Historical job IDs
and lengthy round-by-round logs are intentionally omitted. A historical
claim in a criterion or status is not independently verified here.

## Historical migration-rule key

These are the original inventory's acceptance requirements, not proof
that every connector currently implements them. Some engines cannot
transactionally roll back DDL; require a verified compensation or an
explicit refusal instead of assuming rollback is available.

- **R1 — Idempotency and exactly-once:** Re-running the same request on the same inputs yields the same destination state. Offsets, watermarks and checkpoints advance only after the destination commit is accepted (including verification); a rolled-back run rewinds them. Retries never write on top of a live writer.
- **R2 — NULL vs empty string:** SQL three-valued logic: NULL <op> x is UNKNOWN and never matches; only is_null matches NULL. '' is a value on every engine except Oracle, where '' is NULL; that behaviour is disclosed in the plan. Absent document fields and JSON null are NULL; {} and [] are values.
- **R3 — Type, precision and scale fidelity:** Exact numerics (DECIMAL/NUMERIC(p,s)) never pass through binary float. Fractional seconds are preserved or the loss is disclosed and accepted per column. Same-family widening only; NVARCHAR → VARCHAR and any length/precision reduction is a narrowing. Unicode is never dropped.
- **R4 — Keys, identity and dedupe:** _id, primary keys and identity columns are mapped only from the declared key, an explicit operator mapping or a source _id. Dedupe is a declared mode, deterministic (last occurrence in source order wins) and disclosed in the plan.
- **R5 — Collation:** Key equality, grouping and collision detection use the destination column's collation (case, accent, PAD/NO PAD, expansions such as Æ/AE), evaluated by the destination where possible.
- **R6 — Deletes, history and sync-mode semantics:** Append keeps every version; upsert updates in place and keeps rows deleted at source; mirror writes tombstones; scd2 closes and opens versions; CDC applies inserts, updates and deletes in commit order. A run must never silently change mode (e.g. append → merge).
- **R7 — Destructive DDL:** Narrowing, drop or recreate needs explicit approval and a backup. DDL applied by a failed run is rolled back. Objects that existed before the run are never dropped.
- **R8 — Plan predicts Execute:** Every gate Execute applies is evaluated at plan/preflight/create_schedule/update_schedule with the same inputs (shared function). A green plan never fails at Execute for a knowable reason. Do not remove the Execute check.
- **R9 — Honest verification:** Verify exactly this run's writes, after the same filter and transform steps, at the accepted carrier precision. Fix false failures by making the check correct, never by weakening it; a deliberately wrong write must still fail. Never drop correct data because of a proof-layer false positive. All trust surfaces agree.
- **R10 — Bounded external calls:** Every external call has driver-level connect and read timeouts, frees its worker, and is classified from structured driver codes, not substrings. Sessions end their transactions (no idle in transaction).
- **R11 — Security, tenancy and audit:** No secrets, connection strings with credentials, SQL parameters or row values in messages, logs or e-mails. Every object is stamped with the caller's workspace; cross-workspace reads return 404. Server-side file reads via connector options are refused. Errors carry a reference. Only datawrap.io domains.
- **R12 — Delimited file dialects:** RFC 4180: NULL is an empty unquoted field, '' is "", fields with delimiter, quote, CR or LF are quoted with doubled quotes; CRLF inside quotes is data. TSV follows the same rules with tab as delimiter. One documented row terminator.

## DW-D47 — scd2 and mirror into Snowflake must run, or preflight must block with the real reason

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Sync mode · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** PostgreSQL → Snowflake, scd2 and mirror

As a data engineer, I want scd2 and mirror pipelines into Snowflake to work, so that a scheduled history pipeline does not fail every night.

**Acceptance criteria**

- AC-1  Given PG → Snowflake When scd2 and mirror runs execute Then they complete with history/tombstones correct.
- AC-2  Given the Snowflake driver is unavailable When preflight runs Then it blocks scd2/mirror with the real reason.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- fails closed (no table left) must remain
- Rules: R6 Deletes, history and sync-mode semantics; R8 Plan predicts Execute.

**Test notes:** PG → Snowflake scd2 and mirror, 2 runs each.

## DW-D55 — Datawrap's own column renames must map at full confidence on later runs

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Sync mode · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** PostgreSQL → SQLite / PostgreSQL / Snowflake, upsert/append

As a data engineer, I want a second load into a table Datawrap created to map its own generated identifiers at 1.0, so that I can run new transfers and schedules into it.

**Acceptance criteria**

- AC-1  Given a table Datawrap created from such columns When a new transfer or schedule is planned Then each mapping to its own generated identifier scores 1.0.
- AC-2  Given an engine that supports quoted identifiers When a table is created Then original names are preserved.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- 63-char identifier limits
- accents and spaces
- Rules: R4 Keys, identity and dedupe.

**Test notes:** PG → PG and PG → Snowflake with degenerate names, then a second run.

## DW-D97 — Incremental sync out of a Datawrap-created SQLite table must not fail on TEXT timestamps

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Sync mode · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** SQLite → PostgreSQL, incremental_upsert

As a data engineer, I want incremental reads from SQLite TEXT timestamp columns to work, so that preflight approval matches run time.

**Acceptance criteria**

- AC-1  Given SQLite with a TEXT timestamp cursor When incremental_upsert runs Then it reads the delta correctly, or preflight refuses.
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- depends on D276 hosted decision
- Rules: R1 Idempotency and exactly-once; R8 Plan predicts Execute.

**Test notes:** Self-hosted SQLite → PG.

## DW-D182 — Second runs into a Datawrap-created Snowflake table with JSON must not be blocked

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Sync mode · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** PostgreSQL → Snowflake, overwrite then incremental_upsert

As a data engineer, I want run 2 to map JSONB to the VARIANT column Datawrap created and not demand CREATE UNIQUE INDEX, so that Snowflake pipelines keep running.

**Acceptance criteria**

- AC-1  Given a Datawrap-created Snowflake table with VARIANT When run 2 is planned Then JSONB → VARIANT maps at full confidence and no index is demanded.
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- MERGE-based upsert without unique index
- Rules: R4 Keys, identity and dedupe; R8 Plan predicts Execute.

**Test notes:** PG → Snowflake 2-run upsert.

## DW-D210 — Oracle upsert of '' must not leave a torn row

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Sync mode · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** MySQL → Oracle, incremental_upsert strict

As a data engineer, I want an update to '' on Oracle to store NULL in the same MERGE, so that rows are never half old, half new.

**Acceptance criteria**

- AC-1  Given a source update setting a text column to '' When the Oracle MERGE runs Then the column becomes NULL (Oracle's '') with the rest of the row.
- AC-2  Given a failed run When the retry runs Then it does not advance past an unrepaired row.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- Oracle '' = NULL disclosed in plan
- Rules: R1 Idempotency and exactly-once; R2 NULL vs empty string; R9 Honest verification.

**Test notes:** MySQL → Oracle and PG → Oracle upsert with '' updates.

## DW-D299 — Cancel must stop the row-by-row fallback writer immediately and report the true committed count

**Historical severity:** HIGH · **Priority:** P0 · **Area:** Sync mode · **Estimate:** M

**Historical status:** Open

**Affected routes:** PostgreSQL → SQL Server (new table), incremental_upsert

As a data engineer, I want cancel to stop every writer path, including the per-row fallback, within one row, so that nothing keeps writing after the job says cancelled and a retry never writes on top of a live writer.

**Acceptance criteria**

- AC-1  Given a job in per-row fallback When cancel_job is confirmed Then the destination count is flat within 1 row from that moment.
- AC-2  Given the cancelled job When get_job is read Then records_processed equals the actual destination count.

**Edge cases and migration rules**

- in-flight row may finish, no more
- retry_job must not start while a writer is alive
- per-row loop checks the cancel flag before every row
- Rules: R1 Idempotency and exactly-once; R9 Honest verification.

**Test notes:** PG → SQL Server forced per-row fallback + cancel; repeat PG → MySQL.

## DW-D368 — A widen approval must never narrow or damage a SQL Server destination column

**Historical severity:** HIGH · **Priority:** P0 · **Area:** Sync mode · **Estimate:** L

**Historical status:** Fix in PR #433 – verified on real servers, pending merge

**Affected routes:** PostgreSQL (query mode) → SQL Server 2022 (existing table), upsert; generic dialect ALTER builder for PG / MySQL / Oracle

As a data engineer, I want an approved type widening to only ever move a destination column to a type that holds every existing and every source value, and to be undone if the run fails, so that approving a widen can never silently destroy Unicode data or shrink a customer table.

**Acceptance criteria**

- AC-1  Given an existing SQL Server table with name NVARCHAR(400) and qty INT, populated or empty When a PG query-mode upsert with schema_drift_acknowledged=true runs Then the column stays NVARCHAR(400) (or widens to NVARCHAR(n ≥ 400)/NVARCHAR(MAX)) and all 5 rows land with Unicode intact, or the run refuses before any DDL.
- AC-2  Given any dialect (SQL Server, PG, MySQL, Oracle) When the ALTER builder is asked for a character type Then it never emits an unsized character type; a unit test per dialect asserts this.
- AC-3  Given a run that applied DDL When the run later fails (strict policy, every row quarantined, or a driver error) Then the original column definition is restored on PG, MySQL and SQL Server; tested on an empty and a populated table.
- AC-4  Given qty INT with no source value above INT range When the plan is built Then qty is not changed to BIGINT.

**Edge cases and migration rules**

- NVARCHAR→VARCHAR is a narrowing (drops Unicode), never a widening
- NVARCHAR > 4000 and VARCHAR(MAX) sources (round 1 gap)
- collated string widen on SQL Server must not emit a double COLLATE (round 2 regression)
- quarantine-all path: restore must run before settle/close (round 4/5 finding)
- Rules: R3 Type, precision and scale fidelity; R7 Destructive DDL; R9 Honest verification.

**Test notes:** Retest on production: PG query source → existing and empty SQL Server tables; PG → MySQL widen with all rows hitting a CHECK under policy=quarantine and policy=fail.

## DW-D369 — _id and primary keys must never be fuzzy-mapped from an unrelated source column

**Historical severity:** HIGH · **Priority:** P0 · **Area:** Sync mode · **Estimate:** M

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** PostgreSQL → existing MongoDB collection, upsert

As a data engineer, I want _id (and any PK or identity column) to be mapped only from the declared key, an explicit operator mapping or a source _id, so that dates or other values can never be signed into a primary key and a correct upsert is not failed by a phantom mapping.

**Acceptance criteria**

- AC-1  Given PG q3_pg and an existing Mongo collection with _id ObjectId When plan_transfer runs with upsert_key id Then no column is proposed onto _id unless the source column is _id or the operator mapped it.
- AC-2  Given the same upsert with d omitted When the job runs Then it completes green and the 31 documents are exactly as described.
- AC-3  Given an operator-locked mapping id → _id When the plan is built Then the locked mapping is kept (round 2 over-correction must not return).
- AC-4  Given an omitted column When read-back verification runs Then the omitted column is not compared.

**Edge cases and migration rules**

- DATE, INT and TEXT columns next to an existing _id
- LLM refine step and final constraint pass must also be guarded
- omit/omitted key variants
- Rules: R4 Keys, identity and dedupe; R9 Honest verification.

**Test notes:** PG → existing Mongo upsert; also MySQL → Mongo and Oracle → Mongo with an existing _id collection.

## DW-D286 — One non-JSON Kafka message must be quarantined, not fail the run

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Transforms · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** Kafka → PostgreSQL, append lenient

As a data engineer, I want a poison message to be quarantined under QUARANTINE_ROW or CAST_AND_CONTINUE, so that the remaining messages load.

**Acceptance criteria**

- AC-1  Given 13 JSON messages and 1 non-JSON When a lenient append runs Then 13 rows land and 1 is quarantined with the raw payload.
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- offsets commit only after acceptance (D86)
- Rules: R1 Idempotency and exactly-once; R9 Honest verification.

**Test notes:** Kafka → PG poison topic.

## DW-D294 — Quarantine replay must write the edited cell values, for both payload shapes

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Transforms · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → MariaDB (existing), full_refresh_append with quarantine

As a data engineer, I want replay_quarantine to write exactly the values I edited, so that fixing a bad row actually fixes it.

**Acceptance criteria**

- AC-1  Given payload shape rows=[{row,id,...}] When a replay with edits runs Then the destination holds the edited values.
- AC-2  Given payload shape rows=[{source_pk, pk_value, values:{...}}] When a replay with edits runs Then the destination holds the edited values.

**Edge cases and migration rules**

- edits on a column with a recipe (recipe re-applied once)
- unedited cells keep raw source values
- Rules: R1 Idempotency and exactly-once; R9 Honest verification.

**Test notes:** PG → MariaDB, SFTP → SQL Server, S3 → PG replays.

## DW-D442 — A schedule must keep and apply the row filter the user planned – REST schedules silently drop source_filter, so every run copies the filtered-out rows under a green badge

**Historical severity:** HIGH · **Priority:** P0 · **Area:** Transforms · **Estimate:** M

**Historical status:** Open

**Affected routes:** PostgreSQL → SQL Server upsert, SQL Server → PostgreSQL incremental_upsert, PostgreSQL → MySQL incremental_upsert, PostgreSQL → SQL Server incremental_upsert schedules (seen); by design every schedule created through POST /schedules with a row filter

As a data engineer who schedules a filtered pipeline, I want every scheduled run to apply the same row filter my plan showed, so that rows I excluded (test data, other tenants, PII) never reach the destination and a green run means the filtered result is what landed.

**Acceptance criteria**

- AC-1  Given a plan with source_filter (or a data_rules row filter) that the user saves as a schedule When POST /schedules is called Then the filter is stored on the schedule, returned by GET /schedules/{id}, and shown in the UI
- AC-2  Given a saved schedule with a row filter When any run starts (manual, cadence, retry) Then transfer_request.source_filter equals the saved filter, rows_source_filtered counts the excluded rows, and no excluded row is written
- AC-3  Given a schedule type that cannot apply a row filter (for example CDC) When the user saves it with a filter Then the save is refused 422 naming the field – never accepted and dropped
- AC-4  Given a filtered scheduled run When the proof is computed Then it compares the destination with the filtered source, so a leaked row fails the run

**Edge cases and migration rules**

- Compound filters (and / or, is_not_null, regex, in / not_in).
- Filters on a column later renamed or dropped by schema drift.
- Editing the filter with PATCH /schedules/{id} – the next run uses the new filter.
- Incremental runs: the filter applies inside the cursor window and on the full back-fill pass.
- Existing schedules created while the filter was dropped – flag them so owners can clean leaked rows.
- Rules: What the plan shows is what every run does; a setting that cannot be honoured is refused, never silently discarded; proofs compare with the filtered source.

**Test notes:** Create PG → MS upsert, MS → PG incremental_upsert and PG → MY incremental_upsert schedules with source_filter id ne 7 on the 30-row seed; GET must return the filter; run 1 must write 29 rows (box: no id 7), rows_source_filtered 1; PATCH the filter to id ne 8 and re-run; a CDC schedule with a filter must be refused 422.

## DW-D86 — Kafka sources: NULL keys must never bind the NULL sentinel, and offsets must commit only after the destination is accepted

**Historical severity:** HIGH · **Priority:** P1 · **Area:** CDC · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** Kafka → PostgreSQL, full_refresh_append lenient

As a data engineer, I want exactly-once semantics on Kafka sources, so that one poison message never causes silent loss of a batch.

**Acceptance criteria**

- AC-1  Given a batch with a NULL key When Gate-8 samples keys Then NULL keys are excluded or matched with IS NULL.
- AC-2  Given a run that is rolled back When consumer offsets are read Then they equal the pre-run position (commit only after final acceptance, or seek back).
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- poison message must be quarantined, not lost (D286)
- Rules: R1 Idempotency and exactly-once; R2 NULL vs empty string; R9 Honest verification.

**Test notes:** Kafka → PG with a NULL key and a poison message.

## DW-D315 — Mongo → PostgreSQL CDC snapshot must land missing nested fields as SQL NULL

**Historical severity:** HIGH · **Priority:** P1 · **Area:** CDC · **Estimate:** M

**Historical status:** Open

**Affected routes:** MongoDB (replica set) → PostgreSQL (new table), cdc

As a data engineer, I want a document missing a flattened nested field to land NULL in CDC exactly as in overwrite, so that heterogeneous documents do not fail the CDC snapshot or drop my table.

**Acceptance criteria**

- AC-1  Given heterogeneous documents When a CDC snapshot to PG runs Then 30/30 rows land with NULL where fields are absent.
- AC-2  Given any failure When the message is shown Then it names the real cause and never claims rows stay when the table was dropped.

**Edge cases and migration rules**

- absent vs explicit null vs {}
- NULL sentinel must never reach a typed bind
- Rules: R2 NULL vs empty string; R9 Honest verification.

**Test notes:** Mongo → PG CDC on production; Mongo → MySQL CDC.

## DW-D346 — A CDC mapping review must be scoped to its own schedule and table, and be manageable over MCP

**Historical severity:** HIGH · **Priority:** P1 · **Area:** CDC · **Estimate:** M

**Historical status:** Open

**Affected routes:** PostgreSQL → MySQL (CDC + incremental_append + incremental_deduped schedules on one connector)

As a data engineer, I want a pending review on one table to block only that table's schedule, and to list/acknowledge it over MCP and REST, so that one schema change does not freeze every pipeline on the connector.

**Acceptance criteria**

- AC-1  Given a review on table A When run_schedule_now on a schedule for table B Then it runs.
- AC-2  Given a pending review When MCP or REST is used Then the review can be listed and acknowledged.
- AC-3  Given an acknowledged review When the next run starts Then it is not blocked by the same review id (see D392).

**Edge cases and migration rules**

- same table, different schedules
- review raised during a running CDC job
- Rules: R8 Plan predicts Execute.

**Test notes:** PG → MySQL CDC + batch schedules on one connector; SQL Server CDC (with D392).

## DW-D94 — The PII gate must detect email, phone, IP and government IDs by name and value

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Masking/PII · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** Any source → any destination (engine-independent gate); original Neon PG → SQLite

As a compliance officer, I want direct identifiers to be flagged at plan and create_schedule, so that tables of personal data never pass strict preflight unreviewed.

**Acceptance criteria**

- AC-1  Given columns holding emails, phones, IPs, passport numbers or free text containing them When plan or create_schedule runs Then each is flagged by name and by value.
- AC-2  Given a card-number column When the gate runs Then it is flagged as payment-card data.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- avoid false positives on decimals (D295)
- Rules: R11 Security, tenancy and audit.

**Test notes:** PG → PG/MySQL with the PII fixture.

## DW-D148 — Mongo / Elasticsearch timestamps need a risk contract only when sub-millisecond digits really exist; JSONB → object is lossless

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Masking/PII · **Estimate:** M

**Historical status:** Fix in PR #433 – verified on real servers, pending merge

**Affected routes:** PostgreSQL → MongoDB (new collection); MariaDB → MongoDB / Elasticsearch

As a data engineer, I want the planner to profile actual timestamp values and only ask for a signature when microseconds would be lost, so that ordinary loads into Mongo/ES are not blocked and JSON payloads are not called a fidelity collapse.

**Acceptance criteria**

- AC-1  Given timestamps with no sub-millisecond digits When a plan to Mongo/ES is built Then no signature is required and the run passes unsigned.
- AC-2  Given timestamps with microseconds When the plan is built Then the exact loss is disclosed with options (accept ms truncation or keep full precision in a string/extra field); after one acceptance the run passes and is verified at ms.
- AC-3  Given a JSONB payload When the plan is built Then it is never flagged as a collapse.
- AC-4  Given any remediation text When the operator follows it Then it leads to a working path.

**Edge cases and migration rules**

- mixed ms / µs values in one column
- ES date vs date_nanos
- verifier must compare at ms (ties to D325)
- Rules: R3 Type, precision and scale fidelity; R8 Plan predicts Execute; R9 Honest verification.

**Test notes:** PG → Mongo, MySQL → Mongo, Oracle → Mongo, Kafka → Mongo; PG → ES.

## DW-D349 (non-PG) — redact on a Mongo JSON field must also redact flattened sub-columns on non-PG destinations

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Masking/PII · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** MongoDB → MySQL / SQL Server / Oracle

As a compliance officer, I want redact to cover every flattened child of the field, so that redaction is never defeated by flattening.

**Acceptance criteria**

- AC-1  Given a redacted Mongo JSON field When a load to MySQL, SQL Server or Oracle runs Then every flattened child is redacted and the protection proof checks them.
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- hash_pii / mask_pii children likewise
- Rules: R11 Security, tenancy and audit; R9 Honest verification.

**Test notes:** Mongo → MySQL / SQL Server / Oracle.

## DW-D449 — A column declared omitted must never reach Qdrant – long_txt is written into every point payload while the job says it was not migrated

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Masking/PII · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → Qdrant upsert, SQL Server → Qdrant overwrite, MongoDB → Qdrant upsert; by design every source into Qdrant (and likely other vector destinations)

As a data engineer loading a vector store, I want a column I declared omitted to stay out of the destination completely, so that large or sensitive text I excluded is not stored in point payloads behind a message that says it was not migrated.

**Acceptance criteria**

- AC-1  Given a transfer into Qdrant with a column declared omit When the job completes Then no point payload, content field or metadata contains that column
- AC-2  Given the same into pgvector or another vector destination When the job completes Then the omitted column is absent there too
- AC-3  Given the job message says a column was not migrated When the destination is read back Then the column is really absent; otherwise the job fails

**Edge cases and migration rules**

- Omit combined with chunking/embedding of a long text column.
- Upsert into an existing collection that already holds the column from an earlier run.
- Mongo sources with nested fields.
- Rules: Omit means absent everywhere in the destination; the job message must match what was written.

**Test notes:** PG/MS/Mongo 30-row seed → new Qdrant collection with long_txt: omit; scroll every point and assert that no payload key long_txt exists and that the content does not contain the text.

## DW-D73 — JSON → Snowflake VARIANT must be compared semantically and a correct load kept

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Verification/proof · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** PostgreSQL → Snowflake, incremental_upsert and overwrite

As a data engineer, I want JSON numbers like 3.0 and 3 to compare equal, so that correct VARIANT loads are not failed and dropped.

**Acceptance criteria**

- AC-1  Given JSON with trailing-zero fractions When the job verifies Then it compares numbers by value and objects by key set and passes.
- AC-2  Given a real mismatch When verification runs Then the culprit row is named.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- key order in objects
- nested arrays
- Rules: R3 Type, precision and scale fidelity; R9 Honest verification.

**Test notes:** PG → Snowflake JSON payload, overwrite and upsert.

## DW-D216 — pgvector document layout must pass its own metadata check on correct data

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Verification/proof · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** MySQL → pgvector (new table, document layout)

As a data engineer, I want the metadata check to compare type-aware and payload stored as a nested object, so that correct pgvector loads go green.

**Acceptance criteria**

- AC-1  Given correct metadata When the check runs Then it passes.
- AC-2  Given a real mismatch When the check runs Then it names the field.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- source '1' vs JSON 1
- Rules: R3 Type, precision and scale fidelity; R9 Honest verification.

**Test notes:** MySQL → pgvector document layout.

## DW-D325 — Transform proof must compare at the accepted carrier precision and never drop data on a proof false positive

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Verification/proof · **Estimate:** L

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** PostgreSQL → MongoDB (current); earlier PG → MySQL / SQLite (mixed pipeline + single-step)

As a data engineer, I want the transform-applied proof to model the BSON millisecond and Decimal128 narrowing I accepted, so that a correct Mongo load passes and my collection is never dropped by a verification false positive.

**Acceptance criteria**

- AC-1  Given PG → Mongo with pipelines only, and with pipelines + mask_pii/omit/assume_timezone When the job runs with a risk contract accepting ms truncation Then it completes green and the data is box-exact.
- AC-2  Given PG → MySQL with pipelines plus single-step transforms When the job runs Then it completes green (job 6af34e665db7876e3f464783 case stays fixed).
- AC-3  Given a column whose narrowing was NOT accepted When the proof runs Then no millisecond truncation is applied to the comparison.
- AC-4  Given a tampered destination value (trigger changes one name) When the proof runs Then it fails and names that key.

**Edge cases and migration rules**

- Decimal128 scale trimming is value-equal
- a failed proof must not drop rows a correct write produced
- sub-ms digits present vs absent
- Rules: R3 Type, precision and scale fidelity; R9 Honest verification.

**Test notes:** PG → Mongo (r44 route), PG → MySQL mixed pipelines. Round 47 E1 found D325 not reproduced on PG → MySQL; Mongo pair still to retest.

## DW-D359 — incremental_append schedules must verify only this run's appended rows and accept self-propagated columns

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Verification/proof · **Estimate:** XL

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** PostgreSQL → PostgreSQL (new keyless table), incremental_append schedule

As a data engineer, I want run 2 of an incremental_append schedule to verify the rows it appended and run 3 to accept the column the schedule itself propagated, so that a correct pipeline is never marked FAILED and never wedged by its own writes.

**Acceptance criteria**

- AC-1  Given the exact 3-run chain from the log When each run executes Then all three runs are green and the destination matches the independent model row by row.
- AC-2  Given a keyless append table holding run-1 versions of a key When run 2's transform proof reads back Then it scopes to the rows run 2 appended (run id / batch marker / cursor window), not older versions.
- AC-3  Given a column added by the schedule's own propagate_columns When run 3 checks continuity Then the propagated column is part of the verified baseline.
- AC-4  Given a deliberately wrong transform on run 2 When the proof runs Then the run still fails and names the key.

**Edge cases and migration rules**

- edit without cursor bump must not be re-read
- all-NULL inserted row
- deleted source rows stay in an append table
- Rules: R1 Idempotency and exactly-once; R6 Deletes, history and sync-mode semantics; R9 Honest verification.

**Test notes:** PG → PG 3-run chain; repeat on PG → SQL Server and PG → MySQL append schedules.

## DW-D72 — PostgreSQL UUID → Snowflake must be a lossless same-name mapping

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** PostgreSQL → Snowflake, any mode

As a data engineer, I want UUID columns to map to VARCHAR(36) at full confidence, so that UUID keys reach Snowflake without hand-written casts.

**Acceptance criteria**

- AC-1  Given a UUID column When a plan to Snowflake is built Then u → u maps at full confidence as VARCHAR(36) and the load is exact.
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- UUID as PK and FK
- Rules: R3 Type, precision and scale fidelity; R4 Keys, identity and dedupe.

**Test notes:** PG → Snowflake upsert with UUID PK.

## DW-D76 — PostgreSQL bytea must load into Snowflake BINARY

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** PostgreSQL → Snowflake, overwrite

As a data engineer, I want binary columns staged in the format the COPY declares, so that tables with hashes, tokens or files load.

**Acceptance criteria**

- AC-1  Given a bytea column When an overwrite into Snowflake runs Then bytes land exactly (hex or BINARY_FORMAT=BASE64).
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- empty bytea vs NULL
- Rules: R2 NULL vs empty string; R3 Type, precision and scale fidelity.

**Test notes:** PG → Snowflake bytea round-trip.

## DW-D77 — PostgreSQL arrays must land in Snowflake ARRAY/VARIANT, and table and query mode must agree

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** PostgreSQL → Snowflake, overwrite, table and query mode

As a data engineer, I want array columns to land with exact values, so that common tags/roles columns reach Snowflake.

**Acceptance criteria**

- AC-1  Given text[] and int[] columns When table-mode and query-mode loads run Then both land ARRAY/VARIANT with exact values.
- AC-2  Given anything that cannot be written When preflight runs Then it is caught before Confirm.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- empty array vs NULL
- NULL elements
- Rules: R2 NULL vs empty string; R3 Type, precision and scale fidelity; R8 Plan predicts Execute.

**Test notes:** PG → Snowflake arrays, table and query mode.

## DW-D83 — SASL_PLAINTEXT Kafka connectors must introspect and transfer, not only test

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** Kafka (SASL_PLAINTEXT) → any

As a data engineer, I want security_protocol and sasl_mechanism to be honoured on every Kafka code path, so that SASL_PLAINTEXT brokers are usable.

**Acceptance criteria**

- AC-1  Given a SASL_PLAINTEXT connector When introspect and plan_transfer run Then they use SASL_PLAINTEXT and succeed.
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- credentials never logged
- Rules: R10 Bounded external calls; R11 Security, tenancy and audit.

**Test notes:** Kafka SASL_PLAINTEXT → PG.

## DW-D139 — DynamoDB and Neo4j destinations must load plain typed tables or not be advertised

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** SQL Server → DynamoDB Local; Oracle → Neo4j, strict

As a data engineer, I want advertised transfer-live destinations to accept a typed table, so that the catalog is honest.

**Acceptance criteria**

- AC-1  Given a typed table When a load into DynamoDB or Neo4j runs Then values land as N/S/BOOL attributes or node properties.
- AC-2  Given a destination that cannot load When get_capabilities is read Then it is not listed as live.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- DynamoDB table creation (D298)
- Rules: R3 Type, precision and scale fidelity; R8 Plan predicts Execute.

**Test notes:** DynamoDB Local and Neo4j 5 loads.

## DW-D147 — MongoDB as source must reach relational destinations with dates and empty sub-documents

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** MongoDB → MySQL / TimescaleDB, strict

As a data engineer, I want BSON dates to land as DATETIME/TIMESTAMP and flattened columns to be nullable, so that ordinary documents load.

**Acceptance criteria**

- AC-1  Given documents with BSON dates and one {} payload When a strict load to MySQL/Timescale runs Then dates land typed and the {} doc lands with NULLs.
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- same type never a collapse
- Rules: R2 NULL vs empty string; R3 Type, precision and scale fidelity.

**Test notes:** Mongo → MySQL, Mongo → Timescale.

## DW-D187 — Snowflake as destination must plan and stage without the 45 s destination-probe timeout

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open

**Affected routes:** PostgreSQL → Snowflake (destination); Snowflake as source works

As a data engineer, I want start_transfer and plan_transfer into Snowflake to complete destination introspection or fail fast naming the real cause, so that Snowflake can actually be used as a destination.

**Acceptance criteria**

- AC-1  Given a Snowflake destination whose metadata calls take 10–20 s (delayed fake) When plan_transfer / start_transfer stage Then staging succeeds within budget using a single session.
- AC-2  Given a genuinely unreachable Snowflake destination When staging runs Then the error names the destination endpoint, not the source.

**Edge cases and migration rules**

- Snowflake warehouse resume latency
- one session reused across all probes
- source must never be blamed for a destination stall
- Rules: R8 Plan predicts Execute; R10 Bounded external calls.

**Test notes:** PG → Snowflake plan + start_transfer on production; MySQL → Snowflake once D308 is fixed.

## DW-D281 — Black-holed or silent endpoints must release pool workers within the stated budget

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Connectors · **Estimate:** L

**Historical status:** Open

**Affected routes:** Oracle (black-hole TCP) primarily; same pattern BigQuery, MySQL, SQL Server, Snowflake through dead tunnels

As a platform admin, I want every connector call to end within its budget and free its worker, so that one unresponsive endpoint can never wedge the worker pool or turn /api/v1/health not-ready.

**Acceptance criteria**

- AC-1  Given a black-hole TCP server for each SQL driver (pg, mysql, mssql, oracle, mongo) When test_connector and a start_transfer that reads it run Then each call fails within budget (≈15 s connect, bounded read) with 'server did not answer the handshake'.
- AC-2  Given the call has failed When the pool is inspected Then in-flight worker count returns to 0.
- AC-3  Given black-hole calls in flight When /api/v1/health is polled Then it stays ready.

**Edge cases and migration rules**

- timeouts set in the driver itself (connect_timeout, login_timeout, socketTimeoutMS, tcp_connect_timeout/expire_time, pymssql login_timeout/timeout)
- TLS handshake stalls after TCP accept
- watchdog marking abandoned is not cancellation
- Rules: R10 Bounded external calls.

**Test notes:** Black-hole server per driver on the box; production retest with a dead tunnel host per engine.

## DW-D285 — Exact decimals must not be float-rounded into Weaviate

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** Qdrant → Weaviate

As a data engineer, I want DECIMAL values to reach Weaviate exactly or be disclosed as lossy at plan, so that no post-write surprises.

**Acceptance criteria**

- AC-1  Given a decimal beyond float64 precision When the plan is built Then the loss is disclosed or the value is carried exactly (string).
- AC-2  Given a failed run When the class is inspected Then no partial batch remains.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- Decimal family D306/D352
- Rules: R3 Type, precision and scale fidelity; R7 Destructive DDL.

**Test notes:** Qdrant/Kafka → Weaviate decimal fixture.

## DW-D287 — Kafka → PostgreSQL overwrite must not hang at 'Writing batch'

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** Kafka → PostgreSQL, full_refresh_overwrite

As a data engineer, I want writes to finalize within a bounded time, so that jobs do not sit forever after rows landed.

**Acceptance criteria**

- AC-1  Given a Kafka → PG overwrite When the write finishes Then the job finalizes within the timeout or fails with the cause.
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- see D360 finalize timeout
- Rules: R10 Bounded external calls.

**Test notes:** Kafka → PG overwrite ×5.

## DW-D293 — Kafka → new Weaviate must create native property types and leave nothing behind on failure

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open

**Affected routes:** Kafka → Weaviate (new class), overwrite strict

As a data engineer, I want Weaviate properties created with native boolean/number/date types, so that 30/30 objects land and a failed strict run leaves no residue.

**Acceptance criteria**

- AC-1  Given the 30 seed messages (id 30 all NULL) When an overwrite strict run into a new class Then 30/30 objects land with native types.
- AC-2  Given a strict run that fails When the class is inspected Then no objects remain.

**Edge cases and migration rules**

- NULL values for typed properties
- decimal precision (see D285)
- Rules: R3 Type, precision and scale fidelity; R7 Destructive DDL; R9 Honest verification.

**Test notes:** Weaviate schema fake; production Kafka → Weaviate if engine available.

## DW-D300 — Append and upsert into an existing Elasticsearch index must load the index mapping as the destination schema

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open

**Affected routes:** PostgreSQL → Elasticsearch (existing index, incl. one Datawrap created)

As a data engineer, I want upsert and append into an existing ES index to pass preflight using its mapping, so that I can refresh an index without an overwrite that drops it.

**Acceptance criteria**

- AC-1  Given an existing ES index When upsert by upsert_key runs Then changed docs are updated by _id derived from the key, others untouched.
- AC-2  Given an existing ES index When append runs Then new docs are added.
- AC-3  Given either mode When preflight runs Then g3/g6 read the index mapping and pass.

**Edge cases and migration rules**

- empty-string fields in existing index
- _id derivation stable across runs
- Rules: R1 Idempotency and exactly-once; R4 Keys, identity and dedupe; R8 Plan predicts Execute.

**Test notes:** Testcontainers ES or fake mapping; production PG → ES overwrite then upsert/append.

## DW-D311 — Notion database_rows must be plannable and transferable

**Historical severity:** HIGH · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** Notion (source) → any

As a data engineer, I want plan_transfer, start_transfer and introspect to read database_rows, so that Notion data can be moved, not just sampled.

**Acceptance criteria**

- AC-1  Given a Notion database When plan_transfer and start_transfer run Then rows are read through the POST query endpoint and land.
- AC-2  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- pagination
- property type mapping
- Rules: R8 Plan predicts Execute.

**Test notes:** Notion → PG.

## DW-D314 — BigQuery list and sample must use the same client path as test_connector

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open

**Affected routes:** BigQuery (source, service_account auth) → any

As a data engineer, I want list_connector_objects and sample_connector_object to work whenever test_connector succeeds, so that a BigQuery connector that tests green is actually usable.

**Acceptance criteria**

- AC-1  Given a BigQuery connector with an empty host When list and sample run Then they use the Google API endpoint and the test's credentials and return within seconds.
- AC-2  Given BigQuery is unavailable on hosted When the catalog is read Then it shows Planned, not certified.
- AC-3  Given any failure When the operator sees the message Then no raw driver text is shown.

**Edge cases and migration rules**

- empty host must never become localhost:443
- dataset-qualified table names
- Rules: R10 Bounded external calls; R11 Security, tenancy and audit.

**Test notes:** Mocked BigQuery client; production BigQuery → PG with the QA dataset.

## DW-D321 — Connector calls must never starve the workers that serve /api/v1 health and metadata

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Connectors · **Estimate:** L

**Historical status:** Open

**Affected routes:** All (platform); triggered by stuck preflights on expired tunnel hosts

As a platform admin, I want connector calls to run in a bounded, separate executor and /health to reflect API readiness, so that the API never silently stops answering while the front end looks healthy.

**Acceptance criteria**

- AC-1  Given the connector executor saturated with black-hole calls (see D281) When /api/v1/health and list endpoints are called Then they answer within 1 s.
- AC-2  Given /api/v1 cannot answer When /health is called Then /health reports not-ready.

**Edge cases and migration rules**

- executor sizing under concurrent preflights
- health must not depend on the saturated pool
- Rules: R10 Bounded external calls.

**Test notes:** Load test on staging; production soak with dead tunnel hosts.

## DW-D434 — Re-running an overwrite into a CSV file that Datawrap itself wrote must not be blocked by "lossy cast" reviews inferred from that file

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open

**Affected routes:** Any source → SFTP or S3 CSV with full_refresh_overwrite (seen: SQL Server → SFTP, SQL Server → S3, Oracle → S3, S3 → S3, PG → S3, PG → SFTP; and a PG → SFTP overwrite schedule)

As a data engineer who refreshes a CSV extract on SFTP or S3 every night, I want the second and every later overwrite to run exactly like the first, so that a scheduled file export does not stop working the day after I set it up.

**Acceptance criteria**

- AC-1  Given a CSV/Parquet object previously written by Datawrap When the same transfer is re-run or re-planned with full_refresh_overwrite Then the plan uses the source schema and the mapping of the previous run; no lossy_cast review is raised from types sampled from the file that will be replaced
- AC-2  Given an overwrite schedule to SFTP or S3 When runs 2..n start Then they complete like run 1 and are verified row for row
- AC-3  Given a file target whose existing content really is a foreign, typed dataset When an overwrite is planned Then at most an informational note is shown, and user_override is honoured
- AC-4  Given append or upsert into an existing file When it is planned Then any type review is based on a declared/recorded schema and is identical for SFTP and S3

**Edge cases and migration rules**

- Files written by an earlier build or with a different delimiter/encoding.
- Empty or header-only existing files.
- JSON/payload columns and timezone-aware timestamps.
- SFTP vs S3 vs MinIO parity, schedules vs one-shots.
- Rules: Overwrite means the destination's previous contents carry no authority over the new write; the trust layer must not invent blockers from data it is about to replace, and review results must be the same for every file connector.

**Test notes:** For each file destination (SFTP, S3): overwrite a 30-row typed table to a new file, verify; re-run the identical transfer and a saved overwrite schedule three times; expect all runs green and row-exact. Repeat with a pre-existing foreign CSV to check that only an informational note appears and user_override works.

## DW-D447 — Worker threads must never run out silently – for 2+ hours every job, schedule run and SFTP/Mongo/Kafka test failed "can't start new thread", blamed on "the database", while /health said healthy

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Connectors · **Estimate:** L

**Historical status:** Open

**Affected routes:** All routes in the tenant during the incident: MySQL, SQL Server, PostgreSQL, MongoDB, SFTP, Qdrant and Neo4j sources into SQL Server, MySQL, PostgreSQL, S3 and Qdrant; overwrite, upsert, mirror, incremental_append, incremental_deduped, saved recipes and schedules; connector tests for SFTP, MongoDB and Kafka

As a workspace owner running pipelines, I want Datawrap's workers to stay within their thread budget and to tell me plainly when the platform itself is degraded, so that my jobs keep running and I never chase a database problem that is really a Datawrap outage.

**Acceptance criteria**

- AC-1  Given a busy tenant that has used many worker threads When a new job, test or plan starts Then it gets a thread (threads are bounded and reclaimed) or a clear capacity refusal that names Datawrap, not the database
- AC-2  Given a RuntimeError raised inside Datawrap's own worker When the job fails Then the message says it is a Datawrap platform failure with a reference id; it never says "The database said"
- AC-3  Given the worker pool cannot start threads When /api/v1/health is read Then health reports degraded (not healthy) and names the exhausted pool
- AC-4  Given a job that committed rows before the platform failure When it ends failed Then the message states how many rows were committed and where
- AC-5  Given the condition clears When a schedule run or one-shot is started Then it runs normally without a service restart by the user

**Edge cases and migration rules**

- Connector tests that spawn threads (SFTP, MongoDB, Kafka) versus SQL drivers that do not.
- Jobs interrupted while queued and resubmitted automatically.
- Schedule PATCH (pause/resume) during the incident.
- Several workspaces on the same worker.
- Rules: A platform resource failure is reported as Datawrap's, never attributed to the user's system; health must reflect it.

**Test notes:** Run 8 concurrent transfers plus connector tests in a loop for 3 hours on a staging copy; watch thread count per worker; inject a thread-limit failure and check the job message, /health and recovery.

## DW-D322 — Self-serve signup from www.datawrap.io must pass the human check

**Historical severity:** HIGH · **Priority:** P1 · **Area:** Security · **Estimate:** S

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** n/a (web signup, Turnstile)

As a platform admin, I want signup to accept a Turnstile token minted on any allowed hostname, so that prospects arriving on https://www.datawrap.io can sign up.

**Acceptance criteria**

- AC-1  Given a token minted on www.datawrap.io When signup verifies it Then it passes.
- AC-2  Given an unknown, empty or localhost hostname When signup verifies it Then it fails closed and the reason code is logged.

**Edge cases and migration rules**

- production check must not fail open
- Host header must not widen the allowed set
- Rules: R11 Security, tenancy and audit.

**Test notes:** Unit tests; production signup from apex and www.

## DW-D103 — Contact Sales submissions must reach sales@datawrap.io

**Historical severity:** HIGH · **Priority:** P2 · **Area:** UX · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** n/a (web form)

As a platform admin, I want the Contact Sales form to persist the lead and email sales@datawrap.io, so that no lead is silently lost.

**Acceptance criteria**

- AC-1  Given a valid submission When the form is sent Then the lead is persisted, a 2xx returned and mail sent to sales@datawrap.io.
- AC-2  Given a send failure When the form is sent Then the UI shows an error, never 'sent'.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- no real-inbox test sends without approval
- SMTP credentials only via env var names
- Rules: R11 Security, tenancy and audit.

**Test notes:** Production form submit (persist + 2xx), forced failure path.

## DW-D218 — Platform admins must be able to reach legacy (unassigned) data from the workspace switcher

**Historical severity:** HIGH · **Priority:** P2 · **Area:** UX · **Estimate:** S

**Historical status:** Open – status ambiguous (claimed fixed earlier, never verified)

**Affected routes:** n/a (workspace switcher)

As a platform admin, I want a switcher entry for legacy unscoped data, so that I am not forced into the first workspace and can see every job.

**Acceptance criteria**

- AC-1  Given legacy unscoped data When a platform admin opens the switcher Then an entry for unassigned data is shown.
- AC-2  Given a non-admin When the switcher is opened Then only member workspaces are shown.
- AC-3  Given the original scenario reproduced as a regression test on current code When it passes before any change Then the story is closed as 'not reproduced' only with the test name, the code path and a production retest on the original pair; if it fails, the criteria above apply.

**Edge cases and migration rules**

- no cross-tenant exposure
- Rules: R11 Security, tenancy and audit.

**Test notes:** UI check as platform admin and as member.

## DW-D335 — An additive source column must never rewind the cursor or re-append the boundary row

**Historical severity:** MED · **Priority:** P1 · **Area:** Sync mode · **Estimate:** M

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** PostgreSQL → SQL Server (D377 run 2); PostgreSQL → MySQL schedule MX5-inc-append

As a data engineer, I want an exclusive watermark with a tiebreaker, so that no duplicate boundary rows after a schema change.

**Acceptance criteria**

- AC-1  Given an ADD COLUMN between runs When the next run executes Then exactly the changed rows are appended with no duplicates.
- AC-2  Given two rows sharing the boundary timestamp, one already read When the next run executes Then the unread row is appended once and the read one not again.

**Edge cases and migration rules**

- watermark is '> last' plus a secondary-key tiebreaker
- Rules: R1 Idempotency and exactly-once; R6 Deletes, history and sync-mode semantics.

**Test notes:** PG → SQL Server and PG → MySQL append schedules with ADD COLUMN and boundary ties.

## DW-D319 — One bad value must not silently turn a whole CSV column into TEXT

**Historical severity:** MED · **Priority:** P0 · **Area:** Transforms · **Estimate:** M

**Historical status:** Open

**Affected routes:** CSV → PostgreSQL (new), CAST_AND_CONTINUE quarantine

As a data engineer, I want types inferred from dominant values with bad rows quarantined, so that I keep an INTEGER column and see every issue.

**Acceptance criteria**

- AC-1  Given 29 valid integers and one 'NOTANUMBER' When the load runs Then qty is INTEGER and row 15 is quarantined listing 2 issues (qty and d).
- AC-2  Given the operator prefers TEXT When the plan is built Then the plan warns that qty becomes TEXT.

**Edge cases and migration rules**

- thresholds for dominant type
- Rules: R3 Type, precision and scale fidelity; R8 Plan predicts Execute.

**Test notes:** SFTP/S3 bad CSV → PG.

## DW-D382 — Row filter eq true must match a MySQL BOOLEAN (TINYINT(1)) column

**Historical severity:** MED · **Priority:** P1 · **Area:** Transforms · **Estimate:** S

**Historical status:** Open

**Affected routes:** MySQL → PostgreSQL

As a data engineer, I want boolean literals to match MySQL booleans, so that the plan is not blocked as 'no rows match'.

**Acceptance criteria**

- AC-1  Given flag TINYINT(1) reported as boolean When filter flag eq true / false runs Then 14 / 16 rows match (NULL never).

**Edge cases and migration rules**

- BIT(1) on SQL Server
- Oracle NUMBER(1)
- Rules: R2 NULL vs empty string; R3 Type, precision and scale fidelity.

**Test notes:** MySQL → PG; MS → PG; Oracle → PG flag filters.

## DW-D402 — CSV overwrite with dedupe_key must collapse duplicates or refuse, never write both copies green

**Historical severity:** MED · **Priority:** P0 · **Area:** Transforms · **Estimate:** M

**Historical status:** Open

**Affected routes:** S3 CSV → PostgreSQL (new), full_refresh_overwrite

As a data engineer, I want dedupe_key to be applied (last occurrence wins, disclosed), so that duplicate keys never land under a 'verified' message.

**Acceptance criteria**

- AC-1  Given a CSV with id 3 twice When overwrite + dedupe_key id runs Then 1 row for id 3 ('NAME_3 LATEST' after transforms) and the collapse is disclosed in the plan.
- AC-2  Given dedupe cannot be honoured When the plan runs Then it refuses because the declared key repeats.
- AC-3  Given duplicates written When the proof runs Then it fails.

**Edge cases and migration rules**

- multi-object prefixes: 'last' = documented order
- table sources without ORDER BY
- Rules: R4 Keys, identity and dedupe; R8 Plan predicts Execute; R9 Honest verification.

**Test notes:** S3 and SFTP CSV → PG / SQL Server.

## DW-D443 — A saved recipe that drops a MongoDB document field must drop all of its flattened sub-fields – today payload_* and _id still land, and the job fails a checksum but leaves the rows

**Historical severity:** MED · **Priority:** P1 · **Area:** Transforms · **Estimate:** S

**Historical status:** Open

**Affected routes:** MongoDB → PostgreSQL and MongoDB → SQL Server overwrite with a saved transform recipe (seen); by design any document source (MongoDB, JSON) with a dropped nested field

As a data engineer applying a saved recipe to a MongoDB collection, I want drop_column on a nested field to remove that field and every column flattened from it, so that data the recipe drops never reaches the destination and the run can prove the recipe output.

**Acceptance criteria**

- AC-1  Given a recipe with drop_column payload on a MongoDB source whose payload is a sub-document When the transfer runs Then no payload or payload_* column is created or written
- AC-2  Given a MongoDB source When the recipe does not map _id Then _id is not written (or the plan shows it as an added column before Execute)
- AC-3  Given the recipe output is written exactly When the proof runs Then the checksum covers the recipe output column set and the job completes
- AC-4  Given a run that fails its proof after writing When the job ends Then the message states what was left on the destination and how to remove it

**Edge cases and migration rules**

- Deeply nested fields (payload.nested.a) and arrays.
- Sparse documents where payload is missing on some rows.
- Dropping one sub-field (payload.k) while keeping the rest.
- The same recipe pinned at an older version.
- Rules: A dropped field is dropped at every depth; the plan shows the exact destination columns; a proof compares the same column set it wrote.

**Test notes:** Mongo r80_mg (30 docs with nested payload) → PG and → MS overwrite with the saved recipe; box: 25 rows, columns exactly id/name/amount/qty/ratio/flag/d/ts/tstz/memo/updated_at/qty_x2, job completed; repeat with a sparse collection.

## DW-D452 — hash_pii on a pgvector/PostgreSQL jsonb column must pass its own proof – pgvector → SQL Server incremental_upsert always fails "Destination drift on column payload"

**Historical severity:** MED · **Priority:** P2 · **Area:** Transforms · **Estimate:** S

**Historical status:** Open

**Affected routes:** pgvector → SQL Server incremental_upsert with hash_pii on jsonb; by design PostgreSQL-family jsonb → SQL Server

As a data engineer masking a JSON column before it lands in SQL Server, I want the transform proof to recompute the hash exactly as the writer did, so that a correct masked load completes instead of being rolled back every time.

**Acceptance criteria**

- AC-1  Given a jsonb column with hash_pii When it is loaded into SQL Server Then the proof recomputes the hash over the same canonical text the writer used and the job completes
- AC-2  Given a really drifted destination value When the proof runs Then it still fails and names the key

**Edge cases and migration rules**

- Escaped quotes and unicode in JSON.
- Empty object {} and NULL.
- Key order differences between jsonb and the source text.
- Rules: The proof and the writer use one canonical serialisation.

**Test notes:** pgvector/PG jsonb seed → MS incremental_upsert and upsert with hash_pii; expect completed and hashes equal to an independent SHA over the canonical JSON.

## DW-D344 — CDC schedules must propagate an added source column or park with a finding

**Historical severity:** MED · **Priority:** P1 · **Area:** CDC · **Estimate:** M

**Historical status:** Open

**Affected routes:** PostgreSQL → MySQL CDC schedule (propagate_columns)

As a data engineer, I want ADD COLUMN applied at the destination before the events that use it, so that CDC never silently drops a column.

**Acceptance criteria**

- AC-1  Given ADD COLUMN on a PG CDC source When later events arrive Then the column is added and tier values 9/4/5 are present in commit order.
- AC-2  Given propagation impossible When the event arrives Then the schedule parks with a schema-drift finding.

**Edge cases and migration rules**

- defaults on existing rows
- pair with D346/D392 review scoping
- Rules: R6 Deletes, history and sync-mode semantics.

**Test notes:** PG → MySQL CDC with ADD COLUMN.

## DW-D406 — A CDC run that landed every row must not be marked FAILED for a SQLAlchemy invalid-transaction state

**Historical severity:** MED · **Priority:** P1 · **Area:** CDC · **Estimate:** M

**Historical status:** Open

**Affected routes:** SQL Server (CDC) → PostgreSQL, cdc_incremental schedule

As a data engineer, I want dropped connections to be rolled back and retried, or the run reported with the true outcome, so that a correct destination is not shown red.

**Acceptance criteria**

- AC-1  Given a connection drop mid-run When the engine detects it Then it rolls back the session and retries.
- AC-2  Given the data is verified complete When the run ends Then status is completed (or partial with the real cause), never the internal session text.

**Edge cases and migration rules**

- idempotent re-apply of CDC batches
- Rules: R1 Idempotency and exactly-once; R10 Bounded external calls; R11 Security, tenancy and audit.

**Test notes:** Fault-injected connection drop on MS CDC → PG.

## DW-D204 — rebaseline_transfer followed by an append must complete against the new baseline

**Historical severity:** MED · **Priority:** P1 · **Area:** Schedules · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → PostgreSQL (q3_late_out)

As a data engineer, I want the rebaseline escape hatch to work, so that I can recover a wedged pipeline (D370) without support.

**Acceptance criteria**

- AC-1  Given a rebaselined pipeline When the next append runs Then it completes against the new baseline.

**Edge cases and migration rules**

- rebaseline while a run is queued
- Rules: R1 Idempotency and exactly-once.

**Test notes:** PG → PG and PG → SQL Server (D395 wedge).

## DW-D296 — A run after a drift-refused run must read only the delta, or disclose a re-snapshot

**Historical severity:** MED · **Priority:** P1 · **Area:** Schedules · **Estimate:** M

**Historical status:** Open

**Affected routes:** TimescaleDB → MySQL; PostgreSQL → SQL Server (new), incremental_upsert

As a data engineer, I want the watermark to survive a refused run, so that I know when a full re-read happens.

**Acceptance criteria**

- AC-1  Given a refused run When the next run executes Then it reads updated_at > stored watermark.
- AC-2  Given any re-snapshot When the job is read Then the reason is disclosed (read_scope full_source).

**Edge cases and migration rules**

- watermark only advances on an accepted run
- Rules: R1 Idempotency and exactly-once.

**Test notes:** Timescale → MySQL and PG → SQL Server schedules.

## DW-D334 — A source column widening must propagate safely on managed destinations

**Historical severity:** MED · **Priority:** P1 · **Area:** Schedules · **Estimate:** M

**Historical status:** Open

**Affected routes:** PostgreSQL → MySQL schedules (overwrite, incremental_upsert, append) with propagate_columns

As a data engineer, I want a same-family widening applied as a safe ALTER (or table recreate for overwrite), so that schedules keep running after varchar(12) → varchar(30).

**Acceptance criteria**

- AC-1  Given a source widening on a Datawrap-managed table When the next scheduled run executes Then the destination widens in the same family with Unicode kept and the run is exact.
- AC-2  Given a narrowing When the next run executes Then it never auto-applies and the refusal is resolvable over MCP.

**Edge cases and migration rules**

- must not reintroduce D368
- Rules: R3 Type, precision and scale fidelity; R7 Destructive DDL.

**Test notes:** PG → MySQL three schedule modes.

## DW-D370 — The continuity baseline must advance on the pipeline's own kept writes

**Historical severity:** MED · **Priority:** P1 · **Area:** Schedules · **Estimate:** M

**Historical status:** Fix in PR #433 – verified on real servers, pending merge

**Affected routes:** PostgreSQL → PostgreSQL incremental_append (continuation of D123)

As a data engineer, I want rows my pipeline wrote and kept to count as the new baseline, so that one false failure never wedges the schedule forever.

**Acceptance criteria**

- AC-1  Given a failed run whose rows were kept When the next run starts Then it continues with the baseline advanced to the post-run state.
- AC-2  Given a failed run whose rows were removed When the next run starts Then the destination equals the pre-run state and the baseline is unchanged.
- AC-3  Given a real external change When the next run starts Then it is still refused.

**Edge cases and migration rules**

- rebaseline escape hatch (D204)
- partial batch left in place
- Rules: R1 Idempotency and exactly-once; R9 Honest verification.

**Test notes:** PG → PG 3-run chain from D123; PG → SQL Server append (D395 path).

## DW-D373 — require_reversibility with lossy transforms must be refused at create/update/plan, not on every run

**Historical severity:** MED · **Priority:** P1 · **Area:** Schedules · **Estimate:** S

**Historical status:** Fix in PR #433 – verified on real servers, pending merge

**Affected routes:** PostgreSQL → PostgreSQL schedule (q3_pg → q3_rev_out)

As a data engineer, I want create_schedule, update_schedule, plan preflight, gitops apply and replay to run the reversibility gate, so that I never save a schedule that fails every night.

**Acceptance criteria**

- AC-1  Given require_reversibility true and omit/mask_pii transforms When create_schedule or update_schedule (MCP, REST, gitops) is called Then it refuses with the same column list as Execute.
- AC-2  Given the same request When plan_transfer or replay_quarantine runs Then it refuses identically.

**Edge cases and migration rules**

- gate must not name columns that are reversible (D388)
- Rules: R8 Plan predicts Execute.

**Test notes:** MCP + REST create/update, gitops apply, plan, replay.

## DW-D389 — SCD2 into TimescaleDB must work like PostgreSQL or be refused at create

**Historical severity:** LOW-MED · **Priority:** P2 · **Area:** Schedules · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → TimescaleDB, scd2 schedule

As a data engineer, I want SCD2 on Timescale tables, so that no saved schedule can never succeed.

**Acceptance criteria**

- AC-1  Given a Timescale destination When an scd2 schedule runs Then history rows are correct as on PG.
- AC-2  Given unsupported When create_schedule/plan runs Then it refuses up front.

**Edge cases and migration rules**

- hypertables vs plain tables
- Rules: R6 Deletes, history and sync-mode semantics; R8 Plan predicts Execute.

**Test notes:** PG → Timescale scd2 3 runs.

## DW-D433 — A schedule must not start runs outside its cron window; an unscheduled "cadence" run re-read the whole source for incremental_upsert and blocked manual runs

**Historical severity:** MED · **Priority:** P1 · **Area:** Schedules · **Estimate:** M

**Historical status:** Open

**Affected routes:** MySQL → Oracle (incremental_upsert schedule, yearly cron)

As an operator who schedules a pipeline, I want it to run only on its cron windows, when I press Run, or as a declared retry, and every incremental run to start from the last committed watermark, so that no data moves when nobody asked for it and my own runs are not locked out.

**Acceptance criteria**

- AC-1  Given a schedule whose next cron window is in the future and max_retries is 0 When a manual run completes (successfully or not) Then the scheduler starts no further run until the next cron window or the next manual Run
- AC-2  Given a schedule with retries enabled whose cadence run failed When a retry is started Then it is labelled trigger "retry" with attempt ≥ 1 and is cancelled if a manual run has since succeeded
- AC-3  Given an incremental schedule whose previous run committed a watermark When any later run starts Then it reads only rows beyond that watermark (plus the declared look-back), and the run report states the watermark used
- AC-4  Given an unscheduled or catch-up run is about to start When it is created Then the reason (cron window, missed-window catch-up, retry) is recorded on the run and visible in the schedule history; manual-run refusals name the blocking run in a specific, non-generic error

**Edge cases and migration rules**

- Schedule created or resumed while a failed run's retry timer is pending.
- Missed-window catch-up after pause/resume or edit-while-paused.
- Yearly/monthly crons and time-zone boundaries.
- Append, overwrite and CDC modes, where a spurious run changes data.
- Manual run and scheduler tick racing on the run lock.
- Rules: A scheduler is part of the trust layer: data moves only on an explicit cadence or an explicit human/agent action, and every incremental run is anchored to the last committed watermark so re-runs are deltas, never silent full reloads.

**Test notes:** Create an incremental_upsert schedule with a yearly cron and max_retries 0; let run 1 fail (block the source port), then run manually to success; watch the schedule for 10 minutes — expect no cadence run. Repeat with pause/resume and edit-while-paused. With retries enabled, verify a pending retry is cancelled by a successful manual run. Check the rows read by each run against the watermark.

## DW-D453 — A SQL Server → Oracle recurring sync must survive run 2 – runs after the first are blocked as "NVARCHAR(MAX) → TEXT" collapse against Datawrap's own CLOB

**Historical severity:** MED · **Priority:** P2 · **Area:** Schedules · **Estimate:** S

**Historical status:** Open

**Affected routes:** SQL Server → Oracle upsert schedule (run 2 onward); by design SQL Server NVARCHAR(MAX) → any Oracle table Datawrap created

As an operator running a scheduled SQL Server → Oracle sync, I want every run after the first to plan against the table Datawrap created, so that the schedule keeps running without a risk contract for a mapping that is not lossy.

**Acceptance criteria**

- AC-1  Given an Oracle table Datawrap created with CLOB/NCLOB for an NVARCHAR(MAX) column When run 2 is planned Then the mapping is preserving and the run executes
- AC-2  Given the plan shows the destination type When it is displayed Then it names CLOB/NCLOB, not TEXT

**Edge cases and migration rules**

- NCLOB versus CLOB character sets (AL32UTF8 vs AL16UTF16).
- Columns added later by propagate_columns.
- Pre-existing user tables with VARCHAR2(4000).
- Rules: Datawrap never refuses the carrier type it chose itself.

**Test notes:** MS NVARCHAR(MAX) seed with emoji/CJK → Oracle upsert schedule; run 3 times with inserts, updates and deletes between runs; expect all green and exact.

## DW-D456 — A propagate_columns schedule must carry a source column added before its first run – it refuses "neither mapped nor declared omitted: tier" and never creates the destination

**Historical severity:** MED · **Priority:** P2 · **Area:** Schedules · **Estimate:** S

**Historical status:** Open

**Affected routes:** MySQL → SQL Server scheduled overwrite with schema_policy propagate_columns (QAR87-SJ, controlled repro QAR87-SJb)

As a data engineer who chose "propagate new columns" for a scheduled sync, I want a column added at the source before the first run to be created on the destination, so that the schedule can start instead of refusing every run.

**Acceptance criteria**

- AC-1  Given a schedule saved with schema_policy propagate_columns whose destination table does not exist yet When a source column is added before the first run lands Then the destination is created with that column (nullable) and run 1 writes all rows
- AC-2  Given a propagate_columns schedule whose first run already landed When a source column is added between runs Then the destination gets the new column, as SB and SL do today
- AC-3  Given the schedule has schema_policy manual_review or runs on the CDC route When a source column is added Then the run is refused with the unmapped-column message (honest, unchanged)

**Edge cases and migration rules**

- Environment failure of run 1 (tunnel timeout) must not change how later runs treat the added column.
- Other sync modes (upsert, incremental_append) on the first run.
- Other destinations (PostgreSQL, Oracle).
- Rules: The unmapped-column guard must evaluate the saved schema policy before refusing; propagation applies to destination creation, not only to ALTER of an existing destination.

**Test notes:** MySQL → new SQL Server scheduled overwrite, propagate_columns; ADD COLUMN tier before run 1; run now; expect the destination created with tier and all rows written.

## DW-D295 — Float/decimal measures must never be classified as PCI card numbers, and PII decisions must be made at preflight

**Historical severity:** MED · **Priority:** P1 · **Area:** Masking/PII · **Estimate:** S

**Historical status:** Open

**Affected routes:** Oracle (BINARY_DOUBLE) → SQL Server, incremental_upsert strict; Oracle → PG (round 46b)

As a compliance officer, I want PAN detection limited to 13–19 digit integers with IIN plausibility, so that ratios are not flagged after Confirm and real PANs still are.

**Acceptance criteria**

- AC-1  Given BINARY_DOUBLE values (multiples of 1/7) When the PII classifier runs Then no PAN finding.
- AC-2  Given a real 16-digit PAN column When preflight runs Then it is flagged before Confirm.
- AC-3  Given any PII decision When plan and run are compared Then they agree.

**Edge cases and migration rules**

- decimal strings from Oracle reads
- pair with D94 (missed identifiers)
- Rules: R8 Plan predicts Execute; R11 Security, tenancy and audit.

**Test notes:** Oracle → SQL Server and Oracle → PG.

## DW-D397 — redact / hash_pii into MongoDB JSON fields must write a valid BSON value or be refused at preflight

**Historical severity:** MED · **Priority:** P1 · **Area:** Masking/PII · **Estimate:** M

**Historical status:** Open

**Affected routes:** MySQL → MongoDB (redact); Snowflake → MongoDB (hash_pii on VARIANT)

As a compliance officer, I want masked JSON to be written in a type Mongo accepts, so that protected loads into Mongo succeed.

**Acceptance criteria**

- AC-1  Given payload:redact or hash_pii on a JSON column into Mongo When the run executes Then a JSON-typed redacted/hashed document (or a declared string field) is written and all rows land.
- AC-2  Given an unsupported combination When preflight runs Then it refuses with the reason before Execute.

**Edge cases and migration rules**

- source engine differences (Oracle → Mongo passed)
- Rules: R8 Plan predicts Execute; R11 Security, tenancy and audit.

**Test notes:** MySQL / Snowflake / PG → Mongo with redact and hash_pii.

## DW-D455 — A masked JSON column must land in MariaDB – hash_pii/redact output is written into the JSON (json_valid) column Datawrap created, so 28–29 of 29–30 rows are refused or quarantined

**Historical severity:** MED · **Priority:** P2 · **Area:** Masking/PII · **Estimate:** S

**Historical status:** Open

**Affected routes:** TimescaleDB → MariaDB upsert (redact), PostgreSQL → MariaDB overwrite (redact and hash_pii), MySQL → MariaDB upsert (redact), S3 CSV → MariaDB overwrite (hash_pii); any source with a JSON-typed column masked into a new MariaDB table

As a data engineer masking a JSON column on its way into MariaDB, I want the masked value to land in a column type that can hold it, so that masking does not make almost every row fail at write.

**Acceptance criteria**

- AC-1  Given a JSON/JSONB source column masked with hash_pii or redact When the destination is MariaDB and Datawrap creates the table Then the column is created as text (LONGTEXT without json_valid), or the masked value is written as a valid JSON string, and every row lands
- AC-2  Given an existing MariaDB table whose column has a JSON (json_valid) check When the masked value would violate it Then the plan blocks with that reason before any write
- AC-3  Given rows are refused for a constraint Datawrap itself created When the job ends Then it is reported as a Datawrap mapping fault, not left as user quarantine to fix by hand, and the job is not labelled completed

**Edge cases and migration rules**

- MySQL 8 JSON columns (native JSON type) with masked values.
- NULL JSON values (pass today).
- Upsert into a table created by an earlier unmasked run.
- Rollback after the refused write: T6c once ended "Could not restore the destination column after a failed write: (0, '')".
- Rules: A masking transform changes the value type; the destination type must follow the transformed value, not the source type.

**Test notes:** PG/TS/MY/S3 30-row seed with a JSON payload → new MariaDB table, payload: hash_pii and payload: redact, overwrite and upsert; expect 29–30 rows on the box with the masked strings and no CHECK json_valid on the masked column.

## DW-D399 — mask_pii protection proof fails the whole job on an empty JSON value ({}) – reopened: back on Oracle → Elasticsearch

**Historical severity:** MED · **Priority:** P2 · **Area:** Masking/PII · **Estimate:** S

**Historical status:** Open – partly fixed (fixed on ORA → PG and PG → MySQL since round 61; reproduced on Oracle → Elasticsearch in round 90)

**Affected routes:** Oracle → Elasticsearch overwrite with payload mask_pii (V2). Not reproduced: PG → MySQL (Q1) and Oracle → PG (Q2) in the same round; SQL Server → Elasticsearch (V1) completed.

As an operator masking a JSON column, I want rows whose value is an empty object to pass the protection proof, so that a dataset with an empty JSON value does not make every masked load fail.

**Acceptance criteria**

- AC-1  Given a mask_pii column whose value is {} , [] or '' When the protection proof runs on any destination (SQL, document, search index) Then the row passes, because masking an empty value is the identity
- AC-2  Given a non-empty JSON value left in clear When the proof runs Then the job still fails (the proof must keep catching real leaks)
- AC-3  Given an Elasticsearch destination that stores JSON as text When the proof compares source and destination Then it compares canonicalised JSON, not raw strings

**Edge cases and migration rules**

- {} vs "{}" (JSON object vs JSON text) in search-index destinations.
- NULL payload (id 30) must stay NULL.
- Oracle CLOB sources.
- Rules: The empty-value exemption must be destination-independent.

**Test notes:** Oracle seed with id 10 payload {} → Elasticsearch overwrite with payload mask_pii. Expect completed, 29 docs, id 10 {} and every other payload masked.

## DW-D123 — incremental_append run 2 must verify the 2-row delta, not the whole table

**Historical severity:** MED · **Priority:** P1 · **Area:** Verification/proof · **Estimate:** M

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** PostgreSQL → PostgreSQL (current); originally PG → SQLite

As a data engineer, I want the balanced checksum to be scoped to the rows this run appended, so that a correct delta run is green.

**Acceptance criteria**

- AC-1  Given run 1 complete with 10 rows When 2 new source rows are appended by run 2 Then run 2 completes 'append delta verified (2 rows)'.
- AC-2  Given transformed columns When the delta checksum runs Then it compares transformed source to destination.
- AC-3  Given multiple versions of one key in the append table When verification runs Then it uses this run's version.

**Edge cases and migration rules**

- un-bumped edits are not part of the delta
- empty delta run
- Rules: R1 Idempotency and exactly-once; R9 Honest verification.

**Test notes:** PG → PG 2-run append schedule; PG → MySQL.

## DW-D331 — The transform proof must re-read the source with the same source_filter and source_query

**Historical severity:** MED · **Priority:** P1 · **Area:** Verification/proof · **Estimate:** M

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** PG → Oracle; SQL Server → PG / SFTP / Oracle; Mongo → PG / MySQL / Oracle; Oracle → SQL Server / MySQL; MySQL → PG

As a data engineer, I want 'transform output verified (N rows)' when filtered rows are excluded by design, so that filtered runs are not reported as 'changed in source during run'.

**Acceptance criteria**

- AC-1  Given a run with a source_filter and a recipe When the proof re-reads the source Then it applies the same filter/query and reports verified with the correct row count, on every pair listed.
- AC-2  Given a real concurrent source edit When the proof runs Then it is still reported as 'changed in source'.

**Edge cases and migration rules**

- NULL semantics of the filter must match the writer (D364/D365)
- Oracle upper-case identifiers
- Rules: R2 NULL vs empty string; R9 Honest verification.

**Test notes:** All pairs listed, one filtered run each.

## DW-D352 — pgvector document metadata must keep decimal precision and its proof must catch rounding

**Historical severity:** MED · **Priority:** P0 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** Open

**Affected routes:** MySQL → pgvector (document layout)

As a data engineer, I want exact decimals in metadata JSON, so that 'metadata holds every source value' is true.

**Acceptance criteria**

- AC-1  Given id 9 amount 99999999999.999999 When a document-layout load runs Then metadata holds the exact value.
- AC-2  Given a rounded metadata value When the metadata proof runs Then it fails.

**Edge cases and migration rules**

- see D216 type-aware compare
- Rules: R3 Type, precision and scale fidelity; R9 Honest verification.

**Test notes:** MySQL → pgvector document layout.

## DW-D381 — Migration certificate, parity report and job message must agree

**Historical severity:** MED · **Priority:** P1 · **Area:** Verification/proof · **Estimate:** M

**Historical status:** Open

**Affected routes:** PostgreSQL → MySQL overwrite (no transforms)

As a compliance officer, I want one consistent trust verdict across all surfaces, so that an audit never sees 'NOT PROVEN' and 'proven' for the same job.

**Acceptance criteria**

- AC-1  Given a verified job When certificate, parity report and job message are read Then they agree.
- AC-2  Given the certificate is stricter When it is read Then it names the extra requirement in terms the parity report also shows.

**Edge cases and migration rules**

- connector release capture
- Rules: R9 Honest verification.

**Test notes:** PG → MySQL and PG → SQL Server overwrite.

## DW-D398 — assume_timezone on MySQL DATETIME into MongoDB must be proven or disclosed as unprovable, never drop written data

**Historical severity:** MED · **Priority:** P1 · **Area:** Verification/proof · **Estimate:** M

**Historical status:** Open

**Affected routes:** MySQL → MongoDB (new collection), upsert

As a data engineer, I want the transform proof to reconcile assume_timezone:UTC timestamps, so that a correct write is not discarded.

**Acceptance criteria**

- AC-1  Given assume_timezone:UTC on MySQL DATETIME When the job writes to Mongo Then the proof compares instants at BSON ms precision and passes.
- AC-2  Given a step that cannot be proven on the pair When preflight runs Then it says so before the run.

**Edge cases and migration rules**

- DST edges
- ties to D325
- Rules: R3 Type, precision and scale fidelity; R9 Honest verification.

**Test notes:** MySQL → Mongo assume_timezone.

## DW-D414 — Mirror verification must profile transformed columns as transformed, so hash_pii cannot fail a correct load

**Historical severity:** MED · **Priority:** P2 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → SQL Server (mirror, key id, hash_pii on payload); any mirror route with a protecting transform

As a data owner running a mirror sync with a protected column, I want the verification ladder to judge the column against the recipe output, so that a correct, exact load is not reported as failed.

**Acceptance criteria**

- AC-1  Given a mirror run with hash_pii, mask_pii or redact on a column When the column-profile layer runs Then it compares the recipe-output profile, or skips value min/max for protected columns, and the layer passes for an exact load.
- AC-2  Given L1 and L3 pass and L2 differs only on protected columns When the run finishes Then the job is completed, not failed.
- AC-3  Given a real value difference on an unprotected column When L2 runs Then it still fails and names the column.

**Edge cases and migration rules**

- protected column that is also the mirror key
- NULL and {} values in the protected column
- mirror soft-delete rows excluded from the profile
- same rule for scd2 and upsert ladders
- Rules: R5 Verification must compare like with like (source after recipe vs destination).

**Test notes:** Unit test on the L2 profile with hash_pii/mask_pii/redact columns; rerun PG → SQL Server mirror with payload hash_pii and expect completed with full checksum proof.

## DW-D439 — A filtered upsert that is re-run over an exact destination must stay green – the post-write localization must compare only the rows the source filter keeps

**Historical severity:** MED · **Priority:** P2 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** Open

**Affected routes:** SQL Server → SQL Server upsert with source_filter (seen); by design any keyed upsert / incremental_upsert re-run with a source_filter or row-removing transform

As a data engineer who re-runs a filtered upsert, I want the verification to judge only the rows my filter keeps, so that a correct re-run is not marked failed and my pipeline is not blocked.

**Acceptance criteria**

- AC-1  Given a keyed upsert with a source_filter that removes some source rows When the run is re-run into the destination it already wrote Then the L4/L5 localization and the column aggregates are computed over the filtered, transformed source and the run is green when the destination matches
- AC-2  Given a re-run where the write pass is already fingerprinted When verification needs a fresh source read Then it re-applies the same filter and transforms before comparing, never the raw table
- AC-3  Given a real divergence on a key the filter keeps When the run is verified Then it is still reported by key and column (no loss of fail-closed behaviour)
- AC-4  Given the same request run twice on unchanged data When both runs finish Then both verdicts are the same

**Edge cases and migration rules**

- Filters on NULL (is_null / is_not_null), on empty strings and on literal 'null'.
- hash_pii / mask_pii / omit on compared columns.
- Filters combined with dedupe.
- Rows that move in or out of the filter between runs (they must be reported as such, not as missing).
- Rules: Never compare a filtered or transformed write with the raw source; a red verdict must name a real divergence; fail-closed behaviour stays; first-run behaviour must not regress.

**Test notes:** SQL Server → SQL Server upsert (key id) with payload hash_pii, long_txt omit, filter qty is_not_null on the 30-row seed; run twice; expect both green and 29/29 on the box. Repeat with PG → PG and MySQL → PG.

## DW-D297 — An empty unquoted CSV cell must load as NULL into a new nullable SQL Server JSON column

**Historical severity:** MED · **Priority:** P1 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** SFTP CSV → SQL Server (new table), overwrite balanced

As a data engineer, I want RFC 4180 NULL semantics for empty cells, so that the canonical CSV loads into SQL Server as it does into PG.

**Acceptance criteria**

- AC-1  Given row 30 with an empty unquoted payload cell When an overwrite into new SQL Server runs Then 30/30 land and row 30 payload is NULL.
- AC-2  Given a quoted empty cell "" When it loads Then it is an empty string, not NULL.

**Edge cases and migration rules**

- NVARCHAR(MAX) JSON carrier
- Rules: R2 NULL vs empty string; R12 Delimited file dialects.

**Test notes:** SFTP → SQL Server and S3 → SQL Server.

## DW-D298 — DynamoDB destination must create a new table or Validate must refuse

**Historical severity:** MED · **Priority:** P1 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → DynamoDB (new table), overwrite

As a data engineer, I want the table created with the HASH key from upsert_key/source PK, so that a green preflight is not followed by a guaranteed failure.

**Acceptance criteria**

- AC-1  Given a new DynamoDB table name When the overwrite runs Then the table is created and 30 items written.
- AC-2  Given creation impossible When Validate runs Then it refuses before Confirm.

**Edge cases and migration rules**

- pair with D139
- Rules: R8 Plan predicts Execute.

**Test notes:** moto / DynamoDB Local.

## DW-D301 — Elasticsearch loads without document identity must be blocked at preflight

**Historical severity:** MED · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL (no PK) → Elasticsearch (new index), overwrite strict

As a data engineer, I want preflight to ask for the key before Confirm, so that no empty index is left behind.

**Acceptance criteria**

- AC-1  Given a source with no PK and no upsert_key When preflight runs Then it refuses (or asks for a key) and no index is created.

**Edge cases and migration rules**

- never invent an id (keep)
- Rules: R4 Keys, identity and dedupe; R8 Plan predicts Execute.

**Test notes:** PG no-PK → ES.

## DW-D302 — Cancel must end the source PostgreSQL read transaction within 5 s

**Historical severity:** MED · **Priority:** P1 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL (150k rows) → MariaDB, overwrite

As a platform admin, I want cancel or any job end to roll back the source transaction, so that no AccessShareLock or pinned xmin is left on the customer's database.

**Acceptance criteria**

- AC-1  Given a cancelled PG-source job When 5 s pass Then no idle-in-transaction session remains and the connection is returned clean.

**Edge cases and migration rules**

- same on failure and success
- Rules: R10 Bounded external calls.

**Test notes:** PG → MariaDB/MySQL/SQL Server cancel.

## DW-D304 — Weaviate failures must surface per-object reasons and honest counts

**Historical severity:** MED · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** Kafka → Weaviate (new class)

As a data engineer, I want the real per-object rejection reasons, so that I am not shown a raw ValueError with 0/0 counts while 1 object was written.

**Acceptance criteria**

- AC-1  Given Weaviate rejects objects When the job ends Then reasons are listed per object, counts are true and no residue is left.

**Edge cases and migration rules**

- no Python exception text to operators
- Rules: R9 Honest verification; R11 Security, tenancy and audit.

**Test notes:** Weaviate fake with rejections.

## DW-D306 — Exact decimals must never be routed through float in JSONL output

**Historical severity:** MED · **Priority:** P0 · **Area:** Connectors · **Estimate:** S

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** MySQL → MinIO JSONL; PostgreSQL → SFTP JSONL

As a data engineer, I want DECIMAL(18,6) 99999999999.999999 written exactly, so that JSON exports carry the source value, and the verifier would catch a rounding.

**Acceptance criteria**

- AC-1  Given id 9 amount 99999999999.999999 When a JSONL export runs Then the value round-trips exactly (string or Decimal-aware number, disclosed).
- AC-2  Given a rounded value When the verifier runs Then the fingerprint uses the source value and the job fails.

**Edge cases and migration rules**

- negative and tiny decimals (-0.000001)
- scale preserved
- Rules: R3 Type, precision and scale fidelity; R9 Honest verification.

**Test notes:** MySQL → S3 JSONL, PG → SFTP JSONL.

## DW-D308 — MySQL-source staging must finish within 45 s using one connection per endpoint, and Confirm must reuse a valid staged preflight

**Historical severity:** MED · **Priority:** P1 · **Area:** Connectors · **Estimate:** L

**Historical status:** Fix in PR #433 – incomplete/wrong on review (gap noted)

**Affected routes:** MySQL → PG / Oracle / SQL Server / Mongo / SFTP; also PG → SQL Server incremental_upsert and PG → Oracle plans (Nov 17)

As a data engineer, I want preflight to reuse one connection per endpoint and Confirm not to re-run an unchanged preflight, so that MySQL-source transfers can be staged at all.

**Acceptance criteria**

- AC-1  Given a 30-row MySQL table When start_transfer stages Then staging completes well under 45 s and an instrumented test counts 1 connection per endpoint.
- AC-2  Given an unchanged request confirmed within the TTL When Confirm runs Then the staged preflight is reused (fingerprint covers the full canonical request, schema snapshot incl. PK/unique/FK/CHECK/default).
- AC-3  Given any input or destination constraint changed When Confirm runs Then the preflight re-runs.
- AC-4  Given a job When get_job is read Then elapsed_seconds includes queue and validate time.

**Edge cases and migration rules**

- per-borrow session timeouts (reconcile 1800 s vs probe 45 s) and STRICT sql_mode restored
- schema version read through the guarded connection path (egress guard, TLS)
- str(None) connection_string
- region / endpoint_url / approval fields in the fingerprint
- Rules: R8 Plan predicts Execute; R10 Bounded external calls.

**Test notes:** MySQL → PG / Oracle / SQL Server / Mongo staging under budget; stage-then-confirm reuse end to end.

## DW-D313 — HubSpot contacts must be typed from property metadata, with empty dates as NULL

**Historical severity:** MED · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** HubSpot contacts → new table, overwrite balanced

As a data engineer, I want types from /crm/v3/properties/contacts, so that text properties are not inferred as INTEGER and rows are not quarantined.

**Acceptance criteria**

- AC-1  Given fixture property metadata When a plan is built Then string properties map to text.
- AC-2  Given an empty activity date When it loads Then it is NULL.

**Edge cases and migration rules**

- custom properties
- Rules: R2 NULL vs empty string; R3 Type, precision and scale fidelity.

**Test notes:** HubSpot fixture; production HubSpot → PG.

## DW-D318 — CRLF inside a quoted CSV field must be preserved byte for byte

**Historical severity:** MED · **Priority:** P0 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** SFTP CSV → PostgreSQL, overwrite

As a data engineer, I want RFC 4180 quoted-field fidelity, so that multi-line text lands exactly and the job passes.

**Acceptance criteria**

- AC-1  Given a quoted field containing multi\r\nline When the load runs Then the stored value contains \r\n and the job completes.

**Edge cases and migration rules**

- CRLF row terminators vs embedded CRLF
- S3 fast path
- Rules: R12 Delimited file dialects; R9 Honest verification.

**Test notes:** SFTP and S3 CSV → PG/MySQL.

## DW-D320 — PG BIT(n) → MySQL BIT(n) must bind as a bit literal or integer

**Historical severity:** MED · **Priority:** P1 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → MySQL, overwrite

As a data engineer, I want bit values written as planned, so that BIT columns load.

**Acceptance criteria**

- AC-1  Given BIT(1), BIT(8) and BIT VARYING values When a load to MySQL runs Then they round-trip exactly.

**Edge cases and migration rules**

- NULL bits
- Rules: R3 Type, precision and scale fidelity.

**Test notes:** PG → MySQL type round-trip.

## DW-D326 — A long transfer must not starve other jobs on the same connector without a visible queue state

**Historical severity:** MED · **Priority:** P2 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open – deferred by owner decision

**Affected routes:** PostgreSQL (500k rows) → MySQL plus a second job on the same PG connector

As a platform admin, I want queued jobs to say they are waiting and /health to show the queue, so that operators know why a job is not moving.

**Acceptance criteria**

- AC-1  Given a connector busy with a long job When a second job is confirmed Then it shows a queue message and position, and /health reports it queued.

**Edge cases and migration rules**

- per-connector concurrency policy is an owner decision
- Rules: R10 Bounded external calls.

**Test notes:** Two concurrent PG-source jobs.

## DW-D360 — Query-mode transfers must finalize within a bounded timeout and close destination sessions

**Historical severity:** MED · **Priority:** P1 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** SQL Server (query mode) → PostgreSQL

As a data engineer, I want commit and finalize to be bounded, so that jobs do not sit at 98% with idle-in-transaction sessions.

**Acceptance criteria**

- AC-1  Given a delayed finalize step When the job runs Then it finishes or fails within the timeout and destination sessions are closed.

**Edge cases and migration rules**

- see D287
- Rules: R10 Bounded external calls.

**Test notes:** Fault-injected finalize; MS query → PG.

## DW-D371 — TSV export must distinguish '' from NULL and quote cells containing quotes

**Historical severity:** MED · **Priority:** P0 · **Area:** Connectors · **Estimate:** S

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** PostgreSQL → SFTP TSV (also S3 TSV fast path)

As a data engineer, I want one delimited dialect for CSV and TSV, so that TSV round-trips exactly and the export passes its own read-back.

**Acceptance criteria**

- AC-1  Given cells '', NULL, ", tab, LF, CRLF, leading/trailing spaces, literal NULL and \N When a TSV and a CSV export run Then NULL is an empty unquoted field, '' is "", and quote/tab/CR/LF cells are quoted with doubled quotes.
- AC-2  Given the exported files When they are read back with the product reader and Python csv Then values round-trip exactly and the job completes green.

**Edge cases and migration rules**

- appending onto an old-dialect TSV is refused
- S3 → PG COPY path accepts quoted TSV
- Rules: R2 NULL vs empty string; R12 Delimited file dialects.

**Test notes:** PG → SFTP TSV/CSV; PG → S3 TSV; S3 TSV → PG.

## DW-D383 — Connector type mariadb must be usable or refused at save/test

**Historical severity:** LOW-MED · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** TimescaleDB → MariaDB 11

As a data engineer, I want no catalog type that tests green and then fails every run, so that I find out at save time.

**Acceptance criteria**

- AC-1  Given type mariadb When create/test is called Then it is either fully supported for transfer or refused (or hidden) with the mysql alternative named.

**Edge cases and migration rules**

- existing mariadb connectors
- Rules: R8 Plan predicts Execute.

**Test notes:** Timescale → MariaDB.

## DW-D387 — BigQuery connectors without a host must not be rewritten to localhost

**Historical severity:** MED · **Priority:** P1 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** BigQuery → PostgreSQL

As a data engineer, I want an API connector with no host to use the provider endpoint, so that a BigQuery connector that tests green can be listed and planned.

**Acceptance criteria**

- AC-1  Given host '' When list and plan run Then they use the Google API endpoint.
- AC-2  Given an empty host that cannot be resolved When save/test runs Then it is refused.

**Edge cases and migration rules**

- egress guard still refuses real loopback
- Rules: R10 Bounded external calls; R11 Security, tenancy and audit.

**Test notes:** BigQuery → PG.

## DW-D450 — Neo4j sources must support upsert – every Neo4j upsert (and load into Qdrant) is blocked "Duplicate-key probe not implemented for source type neo4j"

**Historical severity:** MED · **Priority:** P2 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open

**Affected routes:** Neo4j → SQL Server upsert, Neo4j → Qdrant overwrite; by design Neo4j → any keyed destination

As a data engineer syncing graph nodes into a warehouse, I want upsert by key to work from Neo4j, or to be told up front that it is not supported, so that I am not blocked by a probe that reads like a temporary failure.

**Acceptance criteria**

- AC-1  Given a Neo4j label with a unique key property When an upsert is planned Then Datawrap probes key uniqueness (for example a Cypher distinct count) and the plan is safe
- AC-2  Given a label whose key repeats When the plan runs Then the plan blocks with the duplicate count and sample keys
- AC-3  Given the probe really cannot run When the route is offered Then the UI and API say "upsert from Neo4j is not supported" before Execute, instead of a probe failure

**Edge cases and migration rules**

- Keys stored as integers on some nodes and strings on others.
- Labels with millions of nodes (the probe must be bounded).
- Nodes missing the key property.
- Rules: A route the planner offers must be able to pass its own gates.

**Test notes:** Neo4j label (30 nodes, unique id) → MS upsert twice; label with a duplicated id → blocked with a count; Neo4j → Qdrant overwrite.

## DW-D451 — Qdrant float payload values must map to FLOAT/DOUBLE – Qdrant → SQL Server/MySQL is blocked as "ratio DECIMAL → DECIMAL(38,10)" fidelity collapse

**Historical severity:** MED · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** Qdrant → SQL Server upsert, Qdrant → MySQL upsert; by design Qdrant (and other JSON sources) → fixed-scale decimal destinations

As a data engineer exporting vector payloads into a relational table, I want floating-point payload values to land in a floating-point column, so that the default plan runs without a risk contract.

**Acceptance criteria**

- AC-1  Given a JSON payload field that holds floating-point numbers When a plan into SQL Server or MySQL is made Then it maps to FLOAT / DOUBLE and the plan is preserving
- AC-2  Given a field holding only integers When the plan is made Then it maps to an integer type
- AC-3  Given a mixed field When the plan is made Then the planner explains the choice and offers the lossless option

**Edge cases and migration rules**

- Very small values (1e-10) and 17-significant-digit fractions.
- null and missing payload keys.
- Integers above 2^53.
- Rules: Default mappings for schemaless sources should be lossless where a lossless destination type exists.

**Test notes:** Qdrant collection with float/int/mixed payload fields → MS, MySQL and PG; compare values bit for bit.

## DW-D457 — A run must never sit silently in preflight ("Validating mapping and schema…") for 15 minutes while the connector pool is idle – it ends only on the 900 s watchdog

**Historical severity:** MED · **Priority:** P2 · **Area:** Connectors · **Estimate:** M

**Historical status:** Open

**Affected routes:** MySQL → PostgreSQL scheduled incremental_append (QAR88-SN run 2), PostgreSQL → SQL Server scheduled upsert (QAR88-SM run 5), MongoDB → Timescale upsert (N19), pgvector → MariaDB upsert (RZ14); MySQL → SQL Server schedule run in round 84 (QAR84-SJ run 4)

As an operator who starts a transfer or a scheduled run, I want the preflight step to finish, fail fast with the real cause, or show live progress within its own bounds, so that a run does not hang for 15 minutes with no heartbeat and end with a generic watchdog message.

**Acceptance criteria**

- AC-1  Given a run whose source and destination answer connection tests When preflight starts Then it finishes or fails within its own stated connect/read bounds (60–120 s per probe), not after 900 s
- AC-2  Given a preflight probe that is waiting on a connector call When more than 60 s pass Then the job message and updated_at show which probe is waiting and on which endpoint (heartbeat at least every 30 s)
- AC-3  Given a connector host that stops resolving or answering during preflight When the probe times out Then the run fails with the real network cause within the probe bound, and the connector pool and /health show the call in flight while it waits
- AC-4  Given the 900 s preflight watchdog fires When the job is marked failed Then the message names the step and probe that was stuck, so the cause is not reported only as "no progress"

**Edge cases and migration rules**

- Scheduled run-now and one-time transfers behave the same.
- Pinggy-style tunnel rotation in the middle of preflight (stale host) must fail fast, not hang.
- Preflight work that does not go through the connector pool (for example the uniqueness or schema probes) must still be bounded and visible.
- A job that is waiting must not block a retry of the same schedule for 15 minutes.
- Rules: Every preflight sub-step needs its own deadline shorter than the 900 s watchdog, and every outbound call it makes must be counted in the connector pool so /health reflects it.

**Test notes:** Run a scheduled incremental_append MySQL → PostgreSQL run-now twice; on run 2, black-hole the source tunnel after the job starts (or rotate the host). Expect a network failure within ~120 s with the endpoint named, a heartbeat in updated_at, and /health in_flight ≥ 1 while it waits. Also run with healthy tunnels and expect preflight to finish in seconds.

## DW-U1 — Connector save and test must refuse libpq service=, ODBC Driver=/DSN=/FILEDSN and similar server-side file reads

**Historical severity:** MED · **Priority:** P0 · **Area:** Security · **Estimate:** S

**Historical status:** Fix in PR #433 – verified on real servers, pending merge

**Affected routes:** PostgreSQL and ODBC-based connectors (save, test, dial)

As a platform admin, I want host-config keys that read server-side files to be refused at save and test, before any network or filesystem access, so that a tenant cannot make the server read libpq service files or load arbitrary ODBC drivers.

**Acceptance criteria**

- AC-1  Given service, servicefile, passfile, sslkey paths, ODBC Driver= path, DSN=, FILEDSN= in any form (URL, keyword string, extra) When save or test is called Then it is refused before any network or filesystem access.
- AC-2  Given a password containing 'service=' as a field or properly quoted (libpq \' and ODBC }} escapes) When save is called Then it is accepted.
- AC-3  Given save-time and dial-time guards When the same input is checked Then they agree (shared parser).

**Edge cases and migration rules**

- false refusals for extra.description containing 'service=', sslrootcert='system' and options strings (round 7 nits)
- percent-encoded odbc_connect in extra (low risk)
- Rules: R11 Security, tenancy and audit.

**Test notes:** Corpus of refused/allowed strings at save, test and dial on production.

## DW-D340 — The breached-password check must apply to signup, invite-accept and reset

**Historical severity:** MED · **Priority:** P2 · **Area:** Security · **Estimate:** S

**Historical status:** Open

**Affected routes:** n/a (auth)

As a platform admin, I want pwned-password checks on all four password paths, so that weak passwords cannot enter by another door.

**Acceptance criteria**

- AC-1  Given a breached password When signup, invite-accept, reset or change-password is submitted Then each returns 400 pwned_password.
- AC-2  Given the range API is unreachable When a password is set Then the check fails open but a local common-password list still applies.

**Edge cases and migration rules**

- k-anonymity (prefix only)
- Rules: R11 Security, tenancy and audit.

**Test notes:** Unit + API tests on all four paths.

## DW-D343 — Enterprise SSO: IdP claim → role mapping

**Historical severity:** MED · **Priority:** P3 · **Area:** Security · **Estimate:** L

**Historical status:** Open – deferred by owner decision

**Affected routes:** n/a (SSO)

As a platform admin, I want optional IdP group/claim → workspace role mapping, so that roles can follow the identity provider.

**Acceptance criteria**

- AC-1  Given a configured claim → role mapping When a user signs in through SSO Then their workspace role follows the mapping.

**Edge cases and migration rules**

- mapping must never grant platform admin
- Rules: R11 Security, tenancy and audit.

**Test notes:** OIDC test IdP.

## DW-D323 — Signup with an existing account's email must show truthful copy and a sign-in path

**Historical severity:** MED · **Priority:** P2 · **Area:** UX · **Estimate:** S

**Historical status:** Open

**Affected routes:** n/a (web signup)

As a platform admin, I want enumeration-safe copy that does not promise a code, so that existing users are not stuck on 'Enter the 6-digit code'.

**Acceptance criteria**

- AC-1  Given an existing account email When signup is submitted Then the page says 'If this address is new we sent a code; if you already have an account, sign in or reset your password'.
- AC-2  Given a 410 on resend When the UI handles it Then a Back / sign-in path is shown.

**Edge cases and migration rules**

- keep enumeration safety
- Rules: R11 Security, tenancy and audit.

**Test notes:** UI test for the 410 path; copy screenshot in the PR.

## DW-D339 — Notification e-mails must link only to https://datawrap.io/jobs/<id>

**Historical severity:** MED · **Priority:** P2 · **Area:** UX · **Estimate:** S

**Historical status:** Open

**Affected routes:** n/a (notification e-mail)

As a platform admin, I want no internal host and no empty Job ID line in e-mails, so that recipients get a usable, safe link.

**Acceptance criteria**

- AC-1  Given success and failure templates When they are rendered Then they contain https://datawrap.io/jobs/<id>, no railway.app host, no retry link on success and no empty Job ID line.

**Edge cases and migration rules**

- blocked-run template
- Rules: R11 Security, tenancy and audit.

**Test notes:** Template render tests.

## DW-D384 — Exit rehearsal must extract to a destination Cloud allows and show the real reason

**Historical severity:** MED · **Priority:** P2 · **Area:** UX · **Estimate:** M

**Historical status:** Open

**Affected routes:** PostgreSQL (exit system) → Cloud-allowed destination

As a platform admin, I want the exit rehearsal to run on Cloud, so that I can prove I can leave with my data.

**Acceptance criteria**

- AC-1  Given Cloud When a rehearsal runs Then it extracts to an allowed destination (or one the user picks) and succeeds.
- AC-2  Given a failure When the verdict is shown Then the real reason is shown, not 'see the server log'.

**Edge cases and migration rules**

- large tables
- Rules: R11 Security, tenancy and audit.

**Test notes:** Exit rehearsal on production.

## DW-D330(b) — The phone transform must normalise to E.164 or warn

**Historical severity:** LOW · **Priority:** P3 · **Area:** Transforms · **Estimate:** S

**Historical status:** Open

**Affected routes:** Any → any (transform)

As a data engineer, I want phone values normalised with a default region, so that the transform does what it says.

**Acceptance criteria**

- AC-1  Given phone values and a default region When the transform runs Then they become E.164.
- AC-2  Given unparseable values When the transform runs Then they are left unchanged with a warning.

**Edge cases and migration rules**

- no region → require one
- Rules: R2 NULL vs empty string.

**Test notes:** Transform unit tests.

## DW-D367 — Overwrite plus an explicit dedupe_key on a file source must collapse deterministically

**Historical severity:** LOW · **Priority:** P2 · **Area:** Transforms · **Estimate:** S

**Historical status:** Fix in PR #433 – verified on real servers, pending merge; production behaviour changed: now a false pass, tracked as D402

**Affected routes:** MinIO / S3 CSV → PostgreSQL / SQL Server, full_refresh_overwrite

As a data engineer, I want last-occurrence-wins collapse disclosed in the plan, so that file overwrites with a known key work and every suggested remedy is reachable.

**Acceptance criteria**

- AC-1  Given a file with id 3 twice When overwrite + dedupe_key id runs Then 1 row for id 3 ('DUP_THREE' after transforms), disclosed.
- AC-2  Given a table source with no ORDER BY When the same request runs Then it may refuse, with a remedy available on that tool.

**Edge cases and migration rules**

- glob/pattern sources must keep name order unless keep_last (round 5)
- Rules: R4 Keys, identity and dedupe; R8 Plan predicts Execute.

**Test notes:** MinIO/S3 CSV → PG and → SQL Server.

## DW-D459 — Fast COPY-staged upsert is silently skipped when the transfer has a transform recipe: load_method insert with no copy_fast_path and no copy_decline_reason

**Historical severity:** LOW · **Priority:** P3 · **Area:** Transforms · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL→PostgreSQL upsert (FU2 vs FU1), MySQL→PostgreSQL upsert (FU4), S3 CSV→PostgreSQL upsert (FU5), MySQL→MySQL upsert (FU7); all with a transform recipe.

As an operator who chose upsert on a route that offers the fast "Server COPY then upsert" load, I want the job to tell me when and why it did not use that fast path, so that I can tell a slow run caused by my transforms apart from a platform regression.

**Acceptance criteria**

- AC-1  Given an upsert route that supports the COPY-staged upsert When the transfer carries a transform recipe the COPY path cannot apply Then the job records copy_fast_path "declined" and a copy_decline_reason that names the recipe step(s), exactly as it already does for filters, risk contracts and value-changing type conversions
- AC-2  Given a recipe that only uses steps the COPY path can apply server-side (or none that change values) When the job runs Then the COPY-staged upsert is used
- AC-3  Given the plan for such a route When it is returned to the UI Then the plan already says which load path the run will use and why, before Execute

**Edge cases and migration rules**

- Recipes that only omit columns (long_txt omit) may not need the row path at all.
- Mixed: a filter and a recipe – both reasons should be listed (copy_decline_reasons is a list).
- Schedules on the fast-upsert lane should report the same fields per run.
- Rules: Whenever load_method is not the fast path on a route that offers one, destination_summary must carry copy_fast_path and at least one copy_decline_reason.

**Test notes:** Run the same PG→PG upsert twice, without and with a name/note recipe. Expect run 1 copy_fast_path used; run 2 either used, or declined with a reason naming the recipe; never a bare "insert" with no reason.

## DW-D316 — Mongo CDC keyed on a business key must check change-stream pre-images at preflight

**Historical severity:** LOW · **Priority:** P2 · **Area:** CDC · **Estimate:** S

**Historical status:** Open

**Affected routes:** MongoDB → PostgreSQL, cdc, upsert_key id

As a data engineer, I want preflight to block with the existing good text, so that I find out before Confirm.

**Acceptance criteria**

- AC-1  Given pre-images disabled and a non-_id key When preflight runs Then it blocks with the same text.
- AC-2  Given pre-images enabled When preflight runs Then it passes.

**Edge cases and migration rules**

- keyed on _id needs no pre-images
- Rules: R8 Plan predicts Execute.

**Test notes:** Mongo → PG CDC preflight.

## DW-D422 — Saving a schedule must enforce every open plan blocker, as Execute does – including the CDC log-capture blocker (reopened in round 79)

**Historical severity:** LOW · **Priority:** P2 · **Area:** CDC · **Estimate:** S

**Historical status:** Open

**Affected routes:** SQL Server cdc_incremental → PostgreSQL with SQL Server CDC off (seen); by design any route whose plan has a deterministic blocker other than g9_sync_contract

As an operator saving a schedule, I want the save to be refused when the plan already says every run will be refused, so that I do not create a schedule that can only fail.

**Acceptance criteria**

- AC-1  Given a plan with any deterministic blocker that will refuse every run (g9_sync_contract, g9c_cdc_log_capture, …) When the user saves it as a schedule Then the save is refused 422 SCHEDULE_PLAN_BLOCKED naming the blocker and its remedy
- AC-2  Given a blocker that depends on the moment (network, timeouts) When the user saves the schedule Then the save is allowed and the condition is re-checked at run time
- AC-3  Given CDC is enabled on the source table later When the user saves again Then the schedule is accepted and its first run succeeds

**Edge cases and migration rules**

- CDC enabled at database level but not on the table.
- MySQL binlog off / PostgreSQL wal_level not logical.
- Editing an existing schedule into a blocked route.
- Rules: One rule for save and run: a schedule that can only fail is not saved; refusals name the blocker.

**Test notes:** Create the SQL Server table without CDC; plan cdc_incremental to PG; POST /schedules must return 422 naming g9c_cdc_log_capture; enable CDC on the table; save again must succeed and run 1 must land 30/30 on the box.

## DW-D376 — (a) skip_duplicates into Mongo must count rows_skipped; (b) CSV rows must end with the documented terminator

**Historical severity:** LOW · **Priority:** P2 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** Fix in PR #433 – incomplete/wrong on review (gap noted)

**Affected routes:** (a) PostgreSQL → MongoDB upsert skip_duplicates; (b) PostgreSQL → SFTP / S3 CSV

As a data engineer, I want honest skip counts and consistent line endings, so that trust reports and files match the contract.

**Acceptance criteria**

- AC-1  Given 30 duplicates skipped When get_job and the trust report are read Then rows_skipped: 30.
- AC-2  Given a CSV export (SFTP, S3 fast path, converters) When bytes are inspected Then rows end CRLF (or the documented choice) and multi-line values inside quotes are untouched.
- AC-3  Given an append onto an existing LF object When it runs Then line endings are not mixed.

**Edge cases and migration rules**

- reader accepts both terminators
- Rules: R9 Honest verification; R12 Delimited file dialects.

**Test notes:** PG → Mongo skip_duplicates; PG → SFTP/S3 CSV byte check.

## DW-D385 — Reversibility report must classify value-changing case/trim folding as lossy

**Historical severity:** LOW · **Priority:** P2 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → SQL Server (name [trim, upper]) and reverse transfer

As a compliance officer, I want a report that matches what the run changed, so that reverse transfers are not promised falsely.

**Acceptance criteria**

- AC-1  Given a case/trim step that changed values When the report is built Then the column is lossy, citing the changed count.

**Edge cases and migration rules**

- no-op folding stays conditional
- Rules: R9 Honest verification.

**Test notes:** PG → SQL Server round trip.

## DW-D390 — Quarantine summary must count rows, not cell findings, and reconcile to zero unaccounted

**Historical severity:** LOW · **Priority:** P3 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** Open

**Affected routes:** SFTP CSV → PostgreSQL, overwrite lenient

As a data engineer, I want rejected_rows = rows and rows_unaccounted = 0 when written + rejected = read, so that the ledger adds up.

**Acceptance criteria**

- AC-1  Given one row with two cell findings When the summary is read Then rejected_rows 1, issue_count 2, rows_unaccounted 0.
- AC-2  Given a closed ledger When the summary is read Then rows_unaccounted 0.

**Edge cases and migration rules**

- duplicate-key collapse rows
- Rules: R9 Honest verification.

**Test notes:** SFTP bad CSV → PG lenient + replay.

## DW-D394 — Mirror runs that pass Gate-8 must feed the Trust Report

**Historical severity:** LOW · **Priority:** P3 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** Open

**Affected routes:** SQL Server → PostgreSQL, mirror schedule

As a compliance officer, I want a parity verdict of no_difference_found, so that mirror runs show their proof.

**Acceptance criteria**

- AC-1  Given a mirror run with a passing read-back When the parity report is built Then it reports no_difference_found as for upsert/CDC.

**Edge cases and migration rules**

- tombstoned rows
- Rules: R9 Honest verification.

**Test notes:** MS → PG and PG → MySQL mirror.

## DW-D460 — SQL Server → new Oracle table: plan says safe_to_start=false because of a tstz "block" (DATETIMEOFFSET(7) → TIMESTAMP(7) WITH TIME ZONE) that its own preflight does not list; the schedule is saved and run 1 completes exact

**Historical severity:** LOW · **Priority:** P3 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** Open

**Affected routes:** SQL Server → Oracle (new table), upsert one-shot and schedule (QAR90-SK2; same verdict on every MS→ORA SK plan since round 84).

As an operator planning a SQL Server → Oracle load, I want the plan's top-level "safe to start" verdict to agree with its own preflight and with what Execute does, so that I can trust a red verdict and do not chase a risk that does not exist.

**Acceptance criteria**

- AC-1  Given a create-new mapping from SQL Server DATETIMEOFFSET(p) to Oracle TIMESTAMP(p) WITH TIME ZONE When the plan is computed Then the coercion is classified lossless (both sides are offset-aware with the same precision) and safe_to_start is true
- AC-2  Given a plan whose coercion_issues contain a severity "block" item When it is returned Then the preflight blockers, the transfer_decision and safe_to_start all report the same block, and POST /schedules refuses the plan (see DW-D422)
- AC-3  Given a plan with no blocker anywhere When it is returned Then safe_to_start is true

**Edge cases and migration rules**

- DATETIMEOFFSET(7) vs Oracle TIMESTAMP(9) WITH TIME ZONE (wider target).
- Negative offsets and DST instants.
- Existing Oracle tables created as TIMESTAMP WITH LOCAL TIME ZONE.
- Rules: safe_to_start must be derived from the same blocker list the preflight and Execute use; a single source of truth for "block".

**Test notes:** Plan SQL Server DATETIMEOFFSET(7) → new Oracle table. Expect safe_to_start true and no coercion block; execute and compare tstz as UTC instants row by row.

## DW-D461 — S3 CSV → new Elasticsearch index: the run writes every document and then fails its own read-back check comparing "-1.5e-10" with the stored "-0.00000000015" (same number)

**Historical severity:** LOW · **Priority:** P3 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** Open

**Affected routes:** S3 (CSV) → Elasticsearch, overwrite into a new index (V5, V5c, V5d). Re-running into the existing index passes.

As an operator loading CSV files into a new Elasticsearch index, I want the read-back check to compare numbers as numbers, so that a correct first load is not reported as failed and left "not verified".

**Acceptance criteria**

- AC-1  Given a CSV numeric value written in scientific notation When it is loaded into a new Elasticsearch index Then the read-back compares it numerically (or both sides canonicalised the same way) and the job completes
- AC-2  Given a value that really differs after the load (e.g. rounded) When the read-back runs Then the job still fails and names the row and column
- AC-3  Given the first load into a new index and a re-run into the same index When both run with the same plan Then both reach the same verdict

**Edge cases and migration rules**

- Very small and very large doubles (1e-300, 1e300), negative zero.
- CSV values with a leading plus sign or trailing zeros.
- Index mappings where ratio is keyword vs double.
- Rules: Read-back equality for numeric columns is numeric equality within the declared carrier precision, independent of text notation.

**Test notes:** S3 CSV with ratio -1.5e-10 → new Elasticsearch index overwrite. Expect completed, 29 docs, id 9 ratio numerically -1.5e-10.

## DW-D305 — Metadata/introspection reads on PostgreSQL must not leave idle-in-transaction sessions

**Historical severity:** LOW · **Priority:** P3 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL connectors (introspection)

As a platform admin, I want metadata reads in autocommit, so that no catalog locks outlive the call or the connector.

**Acceptance criteria**

- AC-1  Given an introspection call When it returns Then no open transaction remains on the session.

**Edge cases and migration rules**

- pooled sessions
- Rules: R10 Bounded external calls.

**Test notes:** Introspect then pg_stat_activity check.

## DW-D307 — JSONL writer must write explicit null for NULL JSON/JSONB columns

**Historical severity:** LOW · **Priority:** P3 · **Area:** Connectors · **Estimate:** S

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** MySQL → MinIO JSONL (job 6af2993b8d9f31ea981f18a8)

As a data engineer, I want consistent explicit null, so that consumers see every key.

**Acceptance criteria**

- AC-1  Given a NULL JSON column When JSONL is written Then the key is present with null.

**Edge cases and migration rules**

- empty object {} stays {}
- Rules: R2 NULL vs empty string.

**Test notes:** JSONL writer test.

## DW-D312 — Notion test must accept the bare hostname api.notion.com

**Historical severity:** LOW · **Priority:** P3 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** Notion connector

As a data engineer, I want a bare hostname to use https://api.notion.com/v1, so that the natural input works.

**Acceptance criteria**

- AC-1  Given host api.notion.com When test_connector runs Then it calls https://api.notion.com/v1/search and passes.

**Edge cases and migration rules**

- trailing slashes
- Rules: R10 Bounded external calls.

**Test notes:** URL-builder test.

## DW-D353 — Black-holed PostgreSQL / SQL Server endpoints must report 'did not answer the handshake'

**Historical severity:** LOW · **Priority:** P3 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL / SQL Server (black-holed)

As a platform admin, I want the same honest wording MySQL and Mongo use, so that 'Network unreachable' does not mislead.

**Acceptance criteria**

- AC-1  Given a black-hole endpoint When test_connector runs Then 'connected but the server did not answer the handshake (timed out)'.

**Edge cases and migration rules**

- shared with D281 test
- Rules: R10 Bounded external calls.

**Test notes:** Black-hole test.

## DW-D354 — Oracle connector test must give up on a black-holed endpoint within ≈15 s

**Historical severity:** LOW · **Priority:** P3 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** Oracle (black-holed)

As a platform admin, I want the same budget as the other drivers, so that tests do not take 122 s.

**Acceptance criteria**

- AC-1  Given a black-hole Oracle endpoint When test_connector runs Then it fails in ≈15 s.

**Edge cases and migration rules**

- tcp_connect_timeout and expire_time
- Rules: R10 Bounded external calls.

**Test notes:** Black-hole test.

## DW-D358 — Mongo replica-set member through a tunnel must name the real cause and suggest directConnection=true

**Historical severity:** LOW · **Priority:** P3 · **Area:** Connectors · **Estimate:** S

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** MongoDB replica-set member via tunnel

As a data engineer, I want a classification for internal hostnames returned by discovery, so that I know to set directConnection=true.

**Acceptance criteria**

- AC-1  Given discovery returns unreachable member hosts When create/test runs Then the message names replica_set_members_unreachable and suggests directConnection=true.

**Edge cases and migration rules**

- SRV URIs
- Rules: R10 Bounded external calls.

**Test notes:** Classification test; production tunnel.

## DW-D375 — SFTP sub-folder destinations must use the pinned host key on every code path

**Historical severity:** LOW · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** PostgreSQL → SFTP (dest_table qav3/q3_csv.csv, .tsv, .xlsx)

As a data engineer, I want the pinned key honoured by the target-DDL probe, so that sub-folder exports work.

**Acceptance criteria**

- AC-1  Given a pinned key When a sub-folder destination is used Then the run succeeds; a missing folder is created or reported as missing.
- AC-2  Given a wrong pinned key When any path is used Then it fails.

**Edge cases and migration rules**

- key saved under extra
- Rules: R11 Security, tenancy and audit.

**Test notes:** PG → SFTP sub-folder with correct and wrong keys.

## DW-D440 — An Oracle-source plan must classify the same column the same way every time – a lossless BINARY_DOUBLE must never need a Risk Contract because native types could not be read

**Historical severity:** LOW · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** Oracle → MySQL mirror, Oracle → PostgreSQL overwrite (seen); Oracle → S3 CSV overwrite (round 77 observation); by design any Oracle source whose native column types are read slowly

As a data engineer moving an Oracle table, I want the plan to give the same, correct type verdict for a column every time I plan the same route, so that a lossless copy is not randomly blocked behind a Risk Contract that the next plan then says is unnecessary.

**Acceptance criteria**

- AC-1  Given an Oracle source whose native column types cannot be read within the planning budget When plan_transfer runs Then it says so explicitly (for example "source types could not be read natively – retry"), returns a retriable refusal or re-reads, and does not reclassify columns from generic fallback types
- AC-2  Given an Oracle BINARY_DOUBLE / BINARY_FLOAT / NUMBER column going to DOUBLE / DOUBLE PRECISION When the route is planned several times on unchanged data Then every plan gives the same conversion_class and safe_to_start
- AC-3  Given a plan that does ask for a Risk Contract When the user signs exactly the columns it named Then the next plan and the run accept that contract instead of answering "signed nothing"
- AC-4  Given a genuinely narrowing Oracle mapping When the route is planned Then it is still flagged for review (fail-closed behaviour stays)

**Edge cases and migration rules**

- Oracle FLOAT(126) vs BINARY_DOUBLE vs NUMBER without scale.
- TIMESTAMP WITH TIME ZONE and WITH LOCAL TIME ZONE columns read through the generic path.
- Plans cancelled with ORA-01013 at the 45 s budget.
- Plan cache reuse between a degraded and a full introspection.
- Rules: One route, one classification; a refusal must name its real cause and the real remedy; no silent fallback typing; fail-closed for real narrowing.

**Test notes:** Oracle → MySQL mirror and Oracle → PG overwrite of the 30-row seed (RATIO BINARY_DOUBLE). Plan 5 times, including once with Oracle artificially slowed past the type-read step; expect identical RATIO verdicts (lossless) or an explicit "types unavailable" refusal, never a Risk Contract demand; then run and check 30/30 on the box.

## DW-D441 — An S3 overwrite schedule must recover by itself from a backup its own interrupted run left behind – one network blip must not make every later run fail

**Historical severity:** LOW · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → S3 CSV full_refresh_overwrite schedule (seen); by design any object-store (S3 / MinIO) overwrite destination

As a data engineer running a scheduled overwrite into an S3 CSV, I want the next run to clean up or restore the backup that an interrupted run left behind, so that a short outage does not leave my schedule failing until someone deletes files by hand.

**Acceptance criteria**

- AC-1  Given an overwrite run that left a <key>.__df_bak/ backup because it was interrupted When the next run starts with the destination reachable Then it restores or discards its own backup (it knows which run created it) and completes the overwrite, or offers a one-click recover action
- AC-2  Given a leftover backup identical to the live object When the next overwrite runs Then the backup is removed and the run proceeds without user action
- AC-3  Given a backup that Datawrap cannot safely reconcile When the run refuses Then the message names only the real remedy (restore or delete the prefix, or press Recover) and does not suggest granting DROP/DELETE or switching to append
- AC-4  Given a backup created by someone or something other than Datawrap When the run starts Then it still refuses (fail-closed stays)

**Edge cases and migration rules**

- Backup prefix holding several part files (multi-object export).
- Interruption after the new export was written but before the backup was deleted.
- Two schedules writing next to each other under the same prefix.
- SFTP equivalent of the same backup/restore step.
- Rules: A pipeline must be able to clean up after its own failed run; refusals name the real cause and the real remedy; never delete data that Datawrap did not create.

**Test notes:** Schedule PG → S3 CSV overwrite; run 1 green; on run 2 drop the S3 endpoint just after the backup is created; restore the endpoint; run 3 must complete 30/30 (box check) with no __df_bak/ prefix left, or offer Recover; repeat with a foreign object under __df_bak/ and expect a clear refusal.

## DW-D444 — Planning must not time out in its own column-mapping step – plan_transfer fails at 45 s on "mapping the source columns" (a step it says waits on neither system), so a schedule cannot be saved

**Historical severity:** LOW · **Priority:** P2 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL → Oracle overwrite schedule (round 81), MySQL → Oracle overwrite/upsert and MySQL CDC → PostgreSQL (rounds 79–80); by design any route whose plan maps many columns onto an existing or new destination table

As a data engineer creating a pipeline, I want planning to finish its own column-mapping work within the time budget, so that a 30-row table can be planned and scheduled without retrying, and a timeout only ever points at a slow external system.

**Acceptance criteria**

- AC-1  Given a route with a 13-column source and a reachable destination When plan_transfer runs Then the column-mapping step finishes well inside the 45 s budget (target under 5 s)
- AC-2  Given the mapping step needs destination metadata When that read is slow Then the timeout names the destination read and its host, not "Datawrap's own work"
- AC-3  Given a plan that timed out in its own step When the user retries Then the retry reuses the cached source and destination schema and does not time out again
- AC-4  Given a schedule save that needs a plan When the plan times out in Datawrap's own step Then the error is retriable=true and the incident is reported (reference id) without blaming the connections

**Edge cases and migration rules**

- Oracle destinations (case-folded identifiers, existing tables with many columns).
- MySQL sources under connection pressure (D308).
- Wide tables (200+ columns).
- CDC plans, which map an extra _df_lsn column.
- Rules: A step that Datawrap says is its own work must not depend on external latency; a timeout message names the real slow step.

**Test notes:** Plan PG → ORA overwrite and MY → ORA upsert on the 30-row seed 20 times each; no own-step timeout; time each step from the plan receipt; repeat with a 200-column table.

## DW-D454 — Qdrant collections written by Datawrap must be readable as a source – the plan says safe, then Execute fails "Source column missing: SOURCE_ID"

**Historical severity:** LOW · **Priority:** P3 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** Qdrant (Datawrap-written collection) → PostgreSQL overwrite, → MySQL upsert, → Qdrant overwrite

As a data engineer moving vectors between stores, I want a collection Datawrap wrote to be a valid source, so that I can round-trip or re-export it without errors that contradict the plan.

**Acceptance criteria**

- AC-1  Given a collection Datawrap wrote When it is used as a source Then the plan and Execute agree and the rows load
- AC-2  Given Datawrap bookkeeping keys (_df_*, chunk_index, source_id) When the source schema is read Then they are either mapped by their real (lower-case) names or excluded consistently

**Edge cases and migration rules**

- Multi-chunk documents (several points per source row).
- Collections written by older builds.
- Rules: Plan and Execute read the same source schema.

**Test notes:** Write PG seed → Qdrant, then Qdrant → PG/MY/Qdrant; expect completed with one row per source row.

## DW-D458 — Elasticsearch → PostgreSQL into a new table: the planner maps ES timestamps to TIMESTAMPTZ, labels the mapping lossless, then its own schema contract blocks the plan

**Historical severity:** LOW · **Priority:** P3 · **Area:** Connectors · **Estimate:** S

**Historical status:** Open

**Affected routes:** Elasticsearch → PostgreSQL overwrite into a new table (ES2 text-typed timestamps, ES2c ES date-typed fields); works with source_timezone=UTC (ES2d). Elasticsearch → MySQL upsert (DATETIME) is not affected (ES3 30/30).

As an operator moving an Elasticsearch index into a new PostgreSQL table, I want the planner to choose a timestamp type that its own checks accept (or to ask me for the source zone up front), so that a plan it builds for its own new table is not blocked by itself.

**Acceptance criteria**

- AC-1  Given an Elasticsearch source whose timestamp values carry no offset When the destination is a new PostgreSQL table Then the planner proposes TIMESTAMP (without time zone), or TIMESTAMPTZ together with an explicit source-zone question, and the plan it returns is not blocked by its own mapping
- AC-2  Given an Elasticsearch field mapped as type date When the planner profiles it Then it treats the value as a UTC instant (as Elasticsearch does) and TIMESTAMPTZ needs no extra declaration
- AC-3  Given a mapping that g3_schema_contract will block When the plan is returned Then the mapping row itself is marked requires_review / not lossless, so the mapping and the preflight verdict agree

**Edge cases and migration rules**

- Mixed indexes where some docs carry an offset and some do not.
- ES date fields with a custom format.
- The ES _id metadata field must not land as a data column unless the user maps it.
- Rules: A plan must never contain a mapping that its own preflight refuses; the type chosen for a new table must pass the same plan's checks.

**Test notes:** Seed an ES index with naive ISO timestamps and one with date-typed fields; plan ES → new PostgreSQL table with no source_timezone. Expect safe_to_start=true with a timestamp type the checks accept (or a clear up-front zone question) and a box-exact load.

## DW-D276 — Hosted SQLite must be refused consistently, never opening a server path

**Historical severity:** LOW · **Priority:** P2 · **Area:** Security · **Estimate:** S

**Historical status:** Fix in PR #433 – code review only, pending merge and production retest

**Affected routes:** SQLite connectors on Datawrap Cloud

As a platform admin, I want one honest refusal for SQLite as source and destination on hosted, so that no server filesystem path is ever opened.

**Acceptance criteria**

- AC-1  Given hosted mode When create, test, list or sample a SQLite connector Then each is refused with one clear reason before any file open.

**Edge cases and migration rules**

- already-saved SQLite connectors (list/sample not checked by review)
- Rules: R11 Security, tenancy and audit.

**Test notes:** Production create/test/list on SQLite.

## DW-D374 — An empty or incomplete POST /api/v1/transfer/run must return 422 and create no job

**Historical severity:** LOW · **Priority:** P2 · **Area:** Security · **Estimate:** S

**Historical status:** Fix in PR #433 – incomplete/wrong on review (gap noted)

**Affected routes:** REST /api/v1/transfer/run

As a platform admin, I want no invented defaults, so that malformed requests never create jobs.

**Acceptance criteria**

- AC-1  Given body {} When it is posted Then 422 names the missing source and destination and no job row exists.
- AC-2  Given a body with a destination and no source When it is posted Then 422 and no job row.

**Edge cases and migration rules**

- partial source objects
- Rules: R11 Security, tenancy and audit.

**Test notes:** API tests asserting no job row.

## DW-U2 — Every REST error must carry error.reference in one taxonomy

**Historical severity:** LOW · **Priority:** P3 · **Area:** UX · **Estimate:** S

**Historical status:** Fix in PR #433 – verified on real servers, pending merge

**Affected routes:** REST /api/v1/*

As a platform admin, I want a reference on every error body, so that support can trace any failure.

**Acceptance criteria**

- AC-1  Given 400, 401, 403, 404, 405, 409, 422 and 500 responses When their bodies are inspected Then each carries error.reference; dict and list details keep their shape; 401 keeps WWW-Authenticate.

**Edge cases and migration rules**

- unknown-route 404
- Rules: R11 Security, tenancy and audit.

**Test notes:** API sweep test.

## DW-D309 — Stall messages and /health must name the endpoint actually dialled for connection-string Mongo connectors

**Historical severity:** LOW · **Priority:** P3 · **Area:** UX · **Estimate:** S

**Historical status:** Fix in PR #433 – verified on real servers, pending merge

**Affected routes:** MongoDB (auth_mode connection_string, non-default port) → any

As a platform admin, I want the real host:port parsed from the URI, so that I debug the right endpoint.

**Acceptance criteria**

- AC-1  Given a connection-string connector on port 38403 When a stall message or /health stuck_calls is produced Then it names <host>:38403.
- AC-2  Given a multi-host replica-set URI When the label is built Then no crash; hosts are listed.
- AC-3  Given credentials in the URI When the label is built Then they are never shown.

**Edge cases and migration rules**

- SRV URIs
- IPv6 bracketed hosts
- Rules: R11 Security, tenancy and audit.

**Test notes:** Unit test of the label; production stalled Mongo transfer.

## DW-D324 — Signup UI must map each resend error code to its own message

**Historical severity:** LOW · **Priority:** P3 · **Area:** UX · **Estimate:** S

**Historical status:** Open

**Affected routes:** n/a (AuthFlow.tsx)

As a platform admin, I want resend_too_soon, resend_limit, code_expired, email_quota_exceeded and email_send_failed handled distinctly, so that users get the right guidance.

**Acceptance criteria**

- AC-1  Given each backend code When the UI receives it Then a distinct message is shown (retry_after_sec honoured for 429).

**Edge cases and migration rules**

- unknown codes fall back
- Rules: R11 Security, tenancy and audit.

**Test notes:** Component tests.

## DW-D386 — Resume refusal after cancel must match the job's own committed-row accounting

**Historical severity:** LOW · **Priority:** P3 · **Area:** UX · **Estimate:** S

**Historical status:** Open

**Affected routes:** PostgreSQL (40k) → SQL Server, full_refresh_overwrite

As a data engineer, I want an accurate refusal reason, so that I trust the job record.

**Acceptance criteria**

- AC-1  Given an overwrite cancelled after commits When resume is requested Then it refuses with 'overwrite must restart' (or resumes from 4096).

**Edge cases and migration rules**

- upsert/append resume semantics
- Rules: R9 Honest verification.

**Test notes:** PG → SQL Server overwrite cancel + resume.

## DW-D410 — The Connectors page must never show the empty state while the workspace has connectors

**Historical severity:** LOW · **Priority:** P2 · **Area:** UX · **Estimate:** S

**Historical status:** Open

**Affected routes:** n/a (web app #/connectors; GET /api/v1/connectors/saved)

As a platform admin, I want the Connectors page to show the list (or a loading state) once GET /connectors/saved returns, so that users never think their connections are gone.

**Acceptance criteria**

- AC-1  Given a workspace with connectors When the Connectors page loads (including when some requests are aborted or retried) Then the list renders from the successful response, or a loading state is shown; the empty state never appears.
- AC-2  Given a workspace with zero connectors When the page loads Then the empty state appears only after a successful empty response.
- AC-3  Given a failed list request When the page loads Then an error state with retry is shown, not the empty state.

**Edge cases and migration rules**

- stale or aborted responses must not overwrite a newer successful one
- workspace switch mid-load
- sidebar badge and list share one source of truth
- Rules: R11 Security, tenancy and audit.

**Test notes:** Repeat the 5-load capture in a real desktop browser; a component test with an aborted then successful request.

## DW-D415 — The Overview throughput chart must plot the same conserved rows its badge totals

**Historical severity:** LOW · **Priority:** P3 · **Area:** UX · **Estimate:** S

**Historical status:** Open

**Affected routes:** n/a (web app #/overview, Throughput card)

As an operator on the Overview, I want the throughput chart and its badge to show the same numbers, so that I can trust the page when judging how much data moved this week.

**Acceptance criteria**

- AC-1  Given conserved rows were written in the last 7 days When the Overview loads Then the chart plots them per day and the axis scales to the data.
- AC-2  Given the badge total When the chart is drawn Then the sum of the plotted days equals the badge (same source, same window).
- AC-3  Given no conserved rows in the window When the Overview loads Then both the badge and the chart show zero and the empty state.

**Edge cases and migration rules**

- jobs whose rows are unmeasured are omitted from both, as the caption says
- append runs count the destination delta
- timezone of the day buckets matches the workspace
- workspace scoping
- Rules: R11 operator trust surfaces must agree with the underlying job records.

**Test notes:** UI test with seeded jobs across 7 days; compare the badge with the plotted sum; retest in the QA workspace.

## DW-D427 — A transient connection loss must be reported as a connection problem, not as "CDC cursor gap (retention / failover)" or "No column mappings"

**Historical severity:** LOW · **Priority:** P2 · **Area:** UX · **Estimate:** S

**Historical status:** Open

**Affected routes:** SQL Server CDC → PostgreSQL (cdc_incremental schedule); MySQL → MongoDB overwrite; any route whose connector host changes or drops mid-run

As an operator, I want a run that fails because the database connection dropped to say exactly that, so that I retry instead of re-snapshotting a CDC pipeline or editing mappings that are correct.

**Acceptance criteria**

- AC-1  Given a source connection that drops while a CDC batch is being read When the run fails Then the message says the connection was lost (with the driver code), marks the run retriable, and does not mention retention, failover or a cursor gap
- AC-2  Given a source that stops answering during the read phase of a planned transfer with mappings When the run fails Then the message names the connection problem; it never says "No column mappings"
- AC-3  Given a genuine CDC retention gap (LSN older than the capture instance minimum) When the run starts Then only then the message says cursor gap and offers re-snapshot

**Edge cases and migration rules**

- Host changed between plan and run (endpoint refresh) vs host down.
- DB-Lib 20047/20009, MySQL 2003/2013, ORA DPY-6005 all map to "connection lost".
- The failed run must not move the CDC watermark.
- Rules: Error taxonomy must be evidence-based: classify by driver error code first; a data-loss class (cursor gap) may only be reported when the LSN check proves it.

**Test notes:** Restart the source tunnel mid-run for a MS CDC → PG schedule and a MySQL → Mongo overwrite; check message, error code and retriable flag; then re-run and verify row by row.

## DW-D435 — The Schedules "Waiting on a decision" panel must name routes by connection name and give advice that fits the finding (not raw UUIDs and a generic "Open Validate")

**Historical severity:** LOW · **Priority:** P3 · **Area:** UX · **Estimate:** S

**Historical status:** Open

**Affected routes:** Schedules page, any parked schedule (seen: MySQL → Oracle incremental_upsert)

As an operator scanning parked schedules, I want each one to show which connections and tables it moves between in words I recognise, with a fix that matches the problem, so that I can act on the list without opening every schedule.

**Acceptance criteria**

- AC-1  Given a parked schedule When the panel lists it Then the route shows connector names (with type icon) and tables; the UUID is available only on hover/copy
- AC-2  Given a parked schedule whose finding is a network/DNS/auth error When the resolution is shown Then it points to the connection (Test / Edit connection) rather than to Validate
- AC-3  Given a parked schedule whose connector has been deleted When it is listed Then it says "connection deleted" with re-select guidance

**Edge cases and migration rules**

- Long connector and table names (wrapping without overlap).
- Many parked schedules (paging/minimise).
- Connectors renamed after the schedule was created.
- Rules: Enterprise UI bar: no raw identifiers as primary labels, and every remediation hint must match the error class it is attached to.

**Test notes:** Park schedules with a DNS failure, a mapping review and a deleted connector; open Schedules; check names, wrapping, and that each hint matches the finding.

## DW-D464 — A CDC schedule whose key is mapped with no transform must run, not be refused for a key transform "integer" that was never configured (regression)

**Historical severity:** — · **Priority:** P0 · **Area:** CDC · **Estimate:** S

**Historical status:** — (new, QA round 92). Current status is in the reconciliation tracker.

**Affected routes:** SQL Server (native CDC) → MySQL, SQL Server → PostgreSQL, MySQL (binlog) → PostgreSQL. Schedules S6h, S6i, S6j, and S6g run-now.

As a CDC operator, I want a schedule whose primary key is mapped with no transform to run, and to be refused only when a real value-changing key transform is configured, so that CDC via schedule is usable on an integer key.

**Acceptance criteria**

- AC-1  Given a SQL Server or MySQL source with integer key `id` mapped with transform `none`, empty or identity and no recipe When the schedule runs 3 times with inserts, updates and deletes in between Then each run completes and the destination equals the source by box read, deletes included. (BR-31, BR-43, BR-47)
- AC-2  Given the same key with a real value-changing transform (`upper`, a code crosswalk) When the schedule is saved Then the save refuses and names the configured transform. The run-time refusal stays. (R8, BR-47)
- AC-3  A column profile, a suggested carrier or an inferred cast is never treated as a user transform.
- AC-4  Regression tests exist for all three pairs, with the stored-schedule mapping shape that GET /schedules returns.

**Edge cases and migration rules**

- A key with no transform field at all takes the same path as transform `none`.
- An operator-stored `integer` cast remains a refusal: it can change a delete identity.
- Rules: R6 deletes in commit order; R8 plan predicts Execute. BR-31, BR-43, BR-47.

**Test notes:** `apps/api/tests/test_d464_cdc_unconfigured_key_transform.py`. QA retest is the three live pairs above, not this unit test.

## DW-D463 — A failed run must never claim it dropped its table and rolled the watermark back when cleanup could not reach the destination

**Historical severity:** — · **Priority:** P0 · **Area:** Sync mode · **Estimate:** M

**Historical status:** — (new, QA round 91). Current status is in the reconciliation tracker.

**Affected routes:** PostgreSQL → MySQL, incremental_append (QAR91-SD2). One non-transactional sink is required in the fault-injection test.

As an operator, I want a failed run's cleanup message to be true, and the next incremental_append to refuse or reconcile, so that a destination outage never leaves duplicate rows under a byte-identical claim.

**Acceptance criteria**

- AC-1  Given a run whose destination becomes unreachable after the write and before cleanup When it fails Then the message says the drop could not be confirmed and how many rows may remain. It never says dropped or byte-identical unless a post-drop read confirmed it. (BR-40)
- AC-2  The watermark is rolled back only when the rows are confirmed removed. Otherwise the schedule is marked as needing reconciliation. (BR-20, BR-21)
- AC-3  The next incremental_append refuses or reconciles by key/watermark and never appends the full source on top. Box count after run 2 equals the source count. (BR-03, R1)
- AC-4  History shows rows_written = 30 for run 1. (R9)
- AC-5  A deterministic fault-injection test (destination dropped between write and cleanup) covers PostgreSQL → MySQL and one non-transactional sink. (R7)

**Edge cases and migration rules**

- Round 92 did not reproduce this while the destination stayed reachable during cleanup. The test must drop the destination between write and cleanup.
- Rules: R1, R7, R9. BR-03, BR-20, BR-21, BR-40.

**Test notes:** QAR91-SD2 runs `6b1ac55466ba7cf1eedea096` and `6b1ac91b66ba7cf1eedea152`.

## DW-D462 — A propagate_columns schedule into MongoDB must carry a new source column

**Historical severity:** — · **Priority:** P1 · **Area:** Schedules · **Estimate:** M

**Historical status:** — (new, QA round 91). Current status is in the reconciliation tracker.

**Affected routes:** PostgreSQL → MongoDB, propagate_columns (QAR92-SO9). Same design as DW-D456 (column added before run 1).

As an operator, I want a propagate_columns schedule into MongoDB to carry a new source column, so that a column added at the source is not refused as unmapped.

**Acceptance criteria**

- AC-1  Mongo destination documents gain `tier` on the run after ADD COLUMN, and runs 3–5 complete. (BR-37)
- AC-2  A column added before run 1 is carried on run 1 (DW-D456).
- AC-3  If a signed risk contract pins the column set, POST /schedules refuses propagate_columns at save. (R8)
- AC-4  Previously unmapped fields are not adopted (DW-R01).

**Edge cases and migration rules**

- Relational destinations already carry `tier` (SM5, SB5, SN5). The document destination must use the same propagation rule.
- Rules: R6, R8. BR-37.

**Test notes:** SO9 runs `6b2061f2993cb99ce2afbf86`, `6b20625b993cb99ce2afbfe3`, `6b2062b9993cb99ce2afc00b`.

## DW-D465 — A failed incremental_append must report the partial rows it left, and the next run must not blame "outside this pipeline"

**Historical severity:** — · **Priority:** P2 · **Area:** Verification/proof · **Estimate:** S

**Historical status:** — (new, QA round 92). Current status is in the reconciliation tracker.

**Affected routes:** The failed incremental_append that left 1,024 rows (QAR92-D463C). Not re-run on `cb16e0f681f5`.

As an operator, I want a failed append to report the partial rows it left, and the next run to recognise them as this pipeline's partial batch, so that I can reconcile or resume instead of being told the rows came from outside the pipeline.

**Acceptance criteria**

- AC-1  The failed job reports rows_written 1,024 left in place. (BR-03, R9)
- AC-2  The next run identifies those rows as its own pipeline's partial batch and offers reconcile or resume. It does not say they were modified outside this pipeline. (BR-02, R11)

**Edge cases and migration rules**

- Related to DW-D463. A true out-of-pipeline change still refuses.
- Rules: R9, R11. BR-02, BR-03.

**Test notes:** D463C run 3 `6b1b72da66ba7cf1eedeaebf`, run 4 refusal.
