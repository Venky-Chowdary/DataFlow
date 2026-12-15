# Migration defect verification progress

This is a partial, code-level verification record, not a reconciliation of the
127-story production backlog or evidence of a production deployment.

## Validate-versus-Execute ledger retention

Mongo-backed retention used only the sequence timestamp when deleting old
records, although sorting uses timestamp and record ID. When timestamps tied,
it could delete records inside the retained window and undercount outcomes.
The shared log and the per-workspace ledger now delete using the same ordered
boundary as their reads. Deterministic local tests cover tied timestamps and
workspace/store isolation; live MongoDB acceptance remains outstanding.

## Schedule source shapes with underscore-prefixed fields

Schedule schema probing previously discarded every field starting with `_`.
This excluded real fields such as `_id` and `_value` from the saved shape,
drift comparison and source-key validation. Schedule probing, drift
fingerprinting and the accept-source-schema endpoint now retain these fields.
A local SQLite catalog test covers an underscored primary key and a changed
field type; an API test covers accepting an underscored key. Other live
connectors and legacy baselines remain unverified.

Schedule drift checks also refuse a partially typed probe whose reported
columns are missing from its schema, and refuse header-only observations when
a prior baseline exists. Previously, a partial probe could look unchanged and
replace a complete baseline after a successful run. Accept-source-schema
likewise refuses incomplete finding or live-probe evidence without closing the
approval. A first header-only observation still records placeholder types;
this is not evidence of physical source types.

Malformed type declarations in a supplied schema, including missing, empty and
non-string types, are also refused instead of being converted to placeholder
or string values. This applies when establishing or updating a schedule
baseline and when accepting finding or live-probe evidence. An explicitly
malformed finding is not silently replaced with a fresh probe. Local regression
tests cover flat and nested type declarations; live connector acceptance is
still outstanding.

## Pool watcher loop-lifetime regression

The local pool-watcher lifetime test still fails: 25 closed event loops remain
referenced after collection. A separate local reproduction with only
`asyncio.run` and `anyio.to_thread.run_sync`, without Datawrap's watcher,
also retained its loop under the installed AnyIO 4.14.2. The observed reference
path includes AnyIO's run-variable root task. This identifies a dependency-level
contributor, not a verified production leak rate or a complete root-cause
analysis across supported environments. No private AnyIO state was modified;
dependency-compatible remediation and live longevity validation remain open.

## Supplied decision artifacts: mapped source type drift

The supplied-artifact gate previously compared destination DDL and fingerprints
but did not compare the mapped source types in the artifact with the current
mapping. A local reproduction changed a mapped source from `text` to `integer`
without changing the target DDL; the gate accepted the old approval for both
new and existing destinations. It now refuses changed or missing mapped
source types and requests revalidation. Local tests also check that reordering
otherwise identical mappings remains allowed.

The supplied-artifact gate also refuses a change in a mapped column's conversion
class, including locally reproduced `none`-to-`upper` and `upper`-to-`none`
changes. This can require revalidation after a software upgrade reclassifies a
conversion even if the mapping itself is unchanged.

Decision artifacts now include a versioned digest of declared mapping transforms,
crosswalks and relevant flags, including each selected stream's own mapping.
Both supplied artifacts and hash-only replay refuse a changed digest. Schedule
re-stamping also checks the recorded digest, mapped source types, sync mode and
error policy rather than relying on destination DDL alone. Old approvals and
old schedule ledger records without this evidence require a fresh Validate;
they cannot prove which value transformations were approved.

Schedule alignment also no longer replaces an approved artifact hash with a
new hash that omits its source and destination fingerprints. A regression
reproduced acceptance of a changed source fingerprint after that replacement
for an existing destination; the original Validate hash is now retained and
Execute checks it. Schedules whose saved mapping cannot replay the original
approval may require a fresh Validate rather than an automatic re-stamp.
The approval ledger also refuses a run or schedule that omits the destination
connector recorded by Validate; previously a missing connector matched any
recorded connector. Approvals recorded without a connector cannot establish
connector identity and retain their prior behavior.
New approval records additionally bind explicitly supplied destination database,
schema and exact table spelling for schedule saves and Execute; a changed or
omitted recorded namespace is refused. Earlier records without those fields
cannot establish that namespace and retain their previous compatibility behavior.

These are narrow protections, not complete approval binding. They compare the
types declared in the artifact and request, not an independently observed source
schema. Other execution policies and transformations outside the listed mapping
fields are not proven bound. A trusted source observation, live execution, and
end-to-end route acceptance remain open.

## CDC: transformed primary keys and deletes

**Status: partial mitigation; broader key parity remains open.** The CDC at-least-once path writes rows
through their mappings but passes serialized source delete keys to the
destination delete dispatcher without applying those mappings. A local
SQLite reproduction started with destination key `ABC`, used an `uppercase`
mapping for source key `abc`, and applied a delete for `abc`. The delete
returned zero without an error and destination key `ABC` remained.

CDC now refuses explicitly declared non-identity transforms on primary-key
mappings before applying affected batches. Single-stream and explicitly mapped
shared-stream runs also refuse them at startup; shared-reader fallback does
not override the refusal. This deliberately limits supported CDC mappings,
including explicit typed casts and canonicalization, rather than pretending
to apply the transform to tombstones. An existing destination is not repaired
and other inferred or destination-specific conversions are not proven safe.

Shared-reader failure can no longer trigger independent per-table readers if a
shared checkpoint was already present, the checkpoint has not yet been checked,
or exactly-once uses destination-owned checkpoint state. The earlier guard
checked only whether this attempt wrote rows or changed the shared watermark;
it could resnapshot tables even when earlier runs had already advanced the
shared log cursor. Fresh at-least-once routes may still fall back if their
checkpoint is confirmed empty and the attempt left no trace. This restriction
can stop workloads that previously switched readers automatically. Local tests
cover stored and job-checkpoint resumes; live multi-connector recovery remains
unverified.

The same restriction covers declared primary-key code crosswalks and omitted
key mappings. A write-path regression confirms a crosswalk can change `abc`
to `ABC` even when the transform says `none`; deletes do not use that
crosswalk. Focused shared-reader tests verify refusal before applying or
acknowledging the unsafe batch in both delivery modes, including an inherited
mapping. They do not prove all shared-stream or live connector paths.

Composite CDC keys now also require distinct destination columns, compared
case-insensitively as the existing mapping guard does. Previously two source
key parts could map to the same target and reach the writer with an ambiguous
delete identity. Local tests cover single-stream and declared shared-stream
startup, and batch refusal in both delivery modes. This prevents a dangerous
mapping; it does not implement transformed-key parity or validate live
connector behavior.

The same guard rejects a destination key target fed by an additional non-key
source column, in either mapping order and in both delivery modes. An explicitly
omitted non-key mapping does not conflict. The guard also checks for multiple
sources when a batch caller did not provide source-key names.

For explicit CDC mappings, single-stream and declared shared-stream startup now
require every source key part to have a mapping. The old source-to-target helper
returned the source name when no mapping existed, so the apparent missing-key
check could not detect an omitted mapping. Inherited maps are still resolved
against the actual batch and are not assumed to be explicit per-stream maps.

The transaction coalescer also formerly stripped whitespace from source keys
and discarded deletes for real keys beginning `__row_`. This could merge
distinct changes or leave rows behind. It now keeps exact serialized keys and
uses a separate namespace for unkeyed rows. Buffer, spill and SQLite
destination regressions cover these cases; other live destinations are untested.

Exactly-once snapshot progress now decodes PostgreSQL's URL-encoded bookmark
and retains whitespace in structured bookmarks and destination progress.
Whitespace-only bookmarks select keyset rather than offset resume. This corrects
bookmark handling but does not establish that inferred bookmark ordering matches
every source type and collation; live resume acceptance is still required.

For Oracle LogMiner and SQL Server native incremental snapshots, and initial
snapshots from PostgreSQL, Oracle LogMiner, Oracle Flashback, SQL Server native
CDC and change tracking, page boundaries now use the final row from the
source-ordered query instead of guessing numeric ordering from text. Previously
a text page containing `10`, `2` recorded `10` and could repeatedly read `2`.
PostgreSQL now orders its initial scan by the declared CDC key, matching its
resume seek. MySQL's fresh held scan now orders by the declared CDC key, and
its held-scan and keyset-resume pages use the source's final row. Legacy MySQL
offset resumes keep using offsets rather than publishing a keyset boundary from
an unrelated catalog order. An unencodable or missing boundary in those ordered
paths fails explicitly. LogMiner's legacy offset query also orders by all
composite key columns. Legacy offset pagination can still drift under source
changes, and previously persisted incorrectly ordered bookmarks are not repaired.
Exactly-once destination-side bookmark comparisons remain unproven and need
source-type and collation-aware verification. A local reproduction confirmed a
data-loss risk: with text keys SQLite orders `2` after `10`, while the
exactly-once chunk-closed check treats `2` as already closed at `10` and the
row filter discards it. Exactly-once bookmark comparisons now refuse when
inferred ordering and text ordering disagree; a SQLite writer test verifies
that this refusal leaves the destination watermark unchanged. This is a
deliberate compatibility restriction: it can also stop valid numeric snapshots.
It does not prove ordering for other source types or collations and does not
repair already skipped data. Full support requires source-order-aware
comparisons through the entire resume and apply path. Live connector acceptance
remains outstanding.

Oracle Flashback now refuses malformed nonempty resume tokens instead of
silently starting a new snapshot. Persisted Flashback tokens retain their
capture route rather than being interpreted by LogMiner or downgraded to
query polling; legacy numeric and `oracle-scn:` streaming tokens still resume
through Flashback. If the token is corrupt or Flashback is unavailable, stop
and investigate the persisted checkpoint and destination contents before
choosing a consistent recovery; do not simply erase the watermark. These
checks also reject non-string table or snapshot-key fields and non-boolean
pin markers, including on acknowledgment, rather than converting a corrupted
snapshot seek key to a different value. They do not establish live Oracle
recovery behavior or complete checkpoint identity validation.

New Flashback snapshot and streaming checkpoints also record the source schema
and primary key, and the reader refuses a mismatch on resume or acknowledgment.
It checks the table on older named checkpoints, including `oracle-scn:table:scn`
tokens, and refuses ambiguous colon-delimited tokens. Legacy checkpoints
without schema or key evidence remain resumable for compatibility, so they
cannot prove that either identity is unchanged; numeric legacy checkpoints
also cannot prove the table. These checks do not bind the Oracle database
instance or detect a drop and recreation under the same name.

Flashback now rejects fractional, floating-point, boolean and otherwise invalid
source SCNs instead of truncating them to a different integer watermark.
Integral `Decimal` values remain supported. Local tests cover invalid current
and version SCNs and confirm that no batch is applied on invalid versions;
live Oracle driver behavior remains unverified.

LogMiner also previously treated malformed or foreign nonempty checkpoints as
an initial cursor, potentially restarting a snapshot. Its decoder now rejects
invalid kinds, phases, positions and encoded flags, including on acknowledgment.
An existing LogMiner checkpoint cannot automatically fall back to Flashback or
query polling; a shared-reader checkpoint refusal cannot fall back to separate
readers. Wrapped and legacy valid LogMiner token forms remain accepted in local
tests. This is a conservative safety restriction, not proof of complete
checkpoint identity validation or live Oracle recovery.

Oracle Flashback's streaming path handles only a single key. Composite keys
now receive an explicit refusal instead of an attribute error or fallback to
query capture; LogMiner can still be selected separately. When LogMiner is
known unavailable, preflight names the composite-key limitation instead of
incorrectly attributing the refusal solely to supplemental logging. A Flashback delete
without a usable key now fails without advancing the SCN rather than silently
discarding the delete. Local mocked-reader and transfer-routing tests cover
these safeguards; they do not prove live Oracle behavior or implement composite
Flashback support.
The reader also refuses a poll containing multiple versions of the same key:
separate insert/update/delete lists cannot preserve their source order, so a
delete followed by a recreation could otherwise leave the row deleted. Missing
keys on inserts and updates are refused as well. This is a conservative
availability restriction, not ordered-change support: an affected watermark
cannot progress until the operator uses another supported capture method or
plans a consistent recovery. Live Flashback ordering, primary-key changes and
undo-window completeness remain unverified.
The version query now excludes rows with neither a version-start SCN nor an
operation before applying its page limit. Oracle documents a null start SCN
as a version created before the requested interval; previously these rows
were treated as updates. Rows with an operation but missing or invalid SCN,
unknown operations, or SCNs outside the requested window fail without
advancing the watermark. Local tests verify the query and refusal behavior;
an opt-in live test for unchanged rows, updates, inserts and deletes has not
been run against Oracle.
Snapshot and version metadata are now extracted by their expected position
rather than deleting every source field named `DF_RN`, `DF_OP`, or `DF_SCN`.
Mocked tests cover these name collisions and malformed metadata shapes. Oracle
may reject a duplicate alias in a legacy offset query; such an error propagates
without a handoff. Live acceptance of these names remains outstanding.
The Flashback poll now advances its in-memory SCN only after the consumer
acknowledges its batch. Previously a failed destination apply left the same
reader at the later SCN, so retrying it could skip that batch. Local tests
exercise failure, replay and acknowledgment; durable-checkpoint and live Oracle
recovery still require integration acceptance.
The snapshot-to-streaming handoff similarly remains uncommitted in memory
until acknowledged, and acknowledging an intermediate snapshot page retains
its SCN, position and pinned marker for a retry on the same reader. Mocked
tests cover handoff replay and page-state restoration; live Oracle and durable
checkpoint recovery remain unverified.
Flashback polling now also propagates source read failures rather than logging
and returning an empty poll. Tests inject failures while reading the SCN,
querying versions and fetching rows, and verify that no batch is applied and
the in-memory SCN remains unchanged.
Flashback snapshots and streaming polls now refuse a missing or invalid current
SCN, and a snapshot resume without its original SCN refuses rather than
substituting a later handoff. A streaming head below the stored watermark is
also refused; an unchanged head returns an idle batch without querying an
inverted SCN range. Fresh Flashback snapshots and their resumed pages now use
`AS OF SCN` at the handoff SCN. Snapshot progress tokens mark this guarantee;
older unpinned snapshot tokens are refused with recovery guidance rather than
mixing two different source images. Before restarting, operators must reconcile
or remove previously written snapshot rows using a destination-appropriate
recovery plan; simply restarting can duplicate rows in append destinations.
Oracle must retain sufficient undo for the entire snapshot and any resume;
an expired snapshot must be recovered and restarted, not handed off to CDC.
A mocked undo-retention failure is
propagated without a streaming handoff. Live Oracle snapshot consistency,
undo retention and recovery behavior remain unverified.

**Story:** As an operator using CDC with mapped keys, I need inserts, updates,
key-changing updates, deletes, census and verification to address the same
destination identity, or be refused before the affected writes or cursor
advancement. Full support requires shared mapping and type-binding
semantics across single- and multi-stream CDC and exactly-once and
at-least-once paths; canonicalization collisions, nulls, composite keys,
quarantined rows and historical destination identities also need explicit
handling. Until those paths are verified, do not treat CDC with transformed
primary keys as safe for production.

## D319: mixed file types and operator visibility

**Status: partial.** File and object-source validation warns when a sampled
text-mapped column has a dominant numeric or temporal type with a small
minority of incompatible values. The warning appears in both Studio validation
layouts and does not apply to declared database text columns. It is
sample-based and does not establish the whole file's contents.

The existing default still preserves mixed values as text. It does **not**
meet the original story's requested default of inferring the dominant type and
quarantining outliers. Implementing that behavior must explicitly account for
operator-selected text, leading-zero identifiers, the rejection policy,
threshold boundaries, plan/execute parity and all execution routes. The
original SFTP/S3-to-PostgreSQL acceptance tests also remain to be run.

## D402: saved-plan deduplication

**Status: fixed in review; QA has not verified.** A ``plan_transfer`` that
keeps the last row of a key is remembered for that route. ``start_transfer``,
``POST /transfer/run``, ``POST /transfer/execute``, and schedule create apply
that key when the caller does not repeat it and does not send a ``plan_id``.
A saved plan policy is applied only when ``plan_id`` is sent. An explicit
key still wins. The remembered key lasts 24 hours on this volume only.
A file source whose store cannot be read is refused. A database overwrite
with no known file source proceeds without inheriting.

**Earlier status: partial; original production route unverified.** Local REST tests
reproduced a separate saved-plan gap: a plan policy containing `dedupe_key`
was not carried into either `/transfer/execute` or `/transfer/run`, allowing a
job to start without that decision. Both routes now apply the saved policy
before creating a job, disclose the resulting dedupe, and reject contradictory
run-time settings or a mode that cannot honor the key. Explicit `keep_last`
previously bypassed the mode and source checks; it is now checked against the
same route rules as a dedupe key alone, and overwrite disclosure describes the
last-row decision. A `keep_last` request without either a declared dedupe key
or a stream-contract key is refused before a job is created. Tests exercise a
persisted plan and both endpoints with a simulated job submission; the form
route's captured request is also executed against SQLite, where the last
duplicate is verified. They do not prove the original S3-to-PostgreSQL
execution, the separate MCP
`plan_transfer` to `start_transfer` workflow, or production destination
read-back; those remain open. Direct MCP calls are separate and do not bind a
previous plan, so tool descriptions now explicitly require repeating its rules.
The chat consent promotion retains the proposal's arguments in a local test;
that is not a durable plan binding and does not close the direct MCP gap.

## D443: dropped document fields and MongoDB identity

**Status: partial; original production route unverified.** Local regression
coverage verifies that recipe drops use the reader's flattening lineage, so
descendants are removed without dropping an unrelated field with a similar
name. It also covers sparse documents, later pages and proof re-parsing.
The focused suite passed 23 tests and skipped 8 live-dependent cases. The
MongoDB-to-PostgreSQL test for an unmapped `_id` was among the skipped cases,
so neither that acceptance criterion nor the original connector routes are
established by this run.

## D449: omitted columns in vector destinations

**Status: partial mitigation; production acceptance remains open.** Vector
record preparation formerly copied every raw source header into embedding
content and metadata, including explicitly omitted fields. Database streams
also removed omission declarations before invoking the writer. Both paths now
preserve the omission for vector writes. A nested omission inside an unflattened
parent and conflicting mappings are refused rather than copying the parent.
File quality auditing also handles an omitted mapping without a target name.
Shared plain-COPY eligibility now declines explicit omission flags instead of
treating them as identity mappings. CDC header planning also excludes omitted
targets and accepts an omission with no target name.

Local tests cover a SQLite and a CSV transfer into a simulated Qdrant service,
chunked point construction, and replacing an existing point after an omission.
The common preparation path is exercised for Qdrant, pgvector, Weaviate,
Pinecone and Milvus. These tests do not establish live connector acceptance,
verify all existing destination points, or remove omitted data from records
not touched by a run. Qdrant fast-copy, CDC, nested document and other live
vector routes still require end-to-end acceptance.

## D452: pgvector JSONB transform-proof reread

**Status: partial; live route acceptance unverified.** The independent proof
now uses the PostgreSQL reader's text projection for pgvector sources, matching
the writer's JSONB representation instead of hashing a driver-decoded object.
Local fake-connection tests cover PostgreSQL and pgvector JSONB text, escaped
quotes, Unicode, empty objects and SQL NULL. A pinned transform-proof test
verifies a correct HMAC and rejects a tampered destination hash. These tests
do not establish end-to-end behavior against live pgvector, SQL Server,
PostgreSQL, Oracle or SFTP connectors.

## D456: schema propagation before the first successful run

**Status: partial.** A local SQLite engine regression reproduces the failure:
with stored mappings for `id` and `name`, an added source column and a new
destination, `propagate_columns` still refuses the run as an unaccounted
column. The regression is marked strict expected-failure in
`test_d165_new_source_columns_are_not_skipped.py`; it does not exercise the
scheduler or the original MySQL-to-SQL Server route.

A safe fix must distinguish columns added after the schedule was approved from
columns that were already unaccounted for, preserve explicit omissions, and
keep the decision consistent across retries, validation and execution.
For an existing, introspected destination, the Execute decision gate now
applies the same effective policy as schema planning: `backfill_new_fields`
under `manual_review` permits a proven additive source change. It still
refuses mapped retypes and respects `type_locked`. This corrects that policy
mismatch but does not solve the first-run new-destination case.
For already-existing destinations, the legacy additive fingerprint collapses
physical type widths. A local reproduction showed it could accept a narrowed
mapped source column behind an add. The additive check now also refuses
detectable narrowing against declared mapping types and ambiguous case-folded
source names; both artifact-payload and hash-only regressions cover this.
This is a partial guard, not proof of the original physical source schema:
mapping declarations can be missing or differ from the original catalog, and
the legacy fingerprint itself does not preserve widths. An unknown integer
width following a declared-width mapping is conservatively refused.
Local first-run regressions now also verify that an unaccounted column already
present when mappings are prepared is refused without creating the destination,
and that a declared omission is not written. The current request alone does
not distinguish the unaccounted case from the expected-failure reproduction:
an approval-bound source-shape record is needed before adopting the difference.
The existing Validate approval ledger records decision hashes and destination
binding, not a durable approved source shape; a client-supplied hash alone is
not evidence of an approval.
Ledger checks for new schedule stamps and transfer API execution now reject
stamps recorded only by failed or malformed Validate results. Failed results
remain in the ledger as history; a later passing Validate of the same
decision and destination can authorize it. Local tests cover persisted
schedule-stamp handling, passing and failed records, and destination binding.
This does not retroactively revoke previously saved schedule stamps or establish
complete approval coverage for every internal execution path.
In a broader local compatibility run, 12 Snowflake UUID legacy-stamp cases in
`test_train1_q1_old_stamps_keep_running.py` failed; their affected direct
decision-kernel and hash-replay checks do not use the ledger check above.
They remain unresolved and must not be counted as verified compatibility.

The schedule guard now retains the probed source shape with the run rather
than immediately updating the baseline, including when drift is authorized
by delegation. Successful finalization applies it in the same store write as
the outcome, only if the schedule binding and prior baseline still match.
Failed or unstarted runs retain the old baseline. A grant used for delegated
drift is rebound only after success and only if it is still the same grant.
The comparison also guards recipe, filter, destination namespace, approval
hashes and locale changes that the authorization binding does not include.
Runs started before that extra evidence was recorded retain the old baseline.
Accepting a source-schema finding now retains an explicitly empty primary-key
observation, and a live acceptance records the key from that same live probe.
Previously key removal retained the old key, and a live probe could combine a
new schema with an old key; both caused an incorrect baseline. Missing key
evidence still retains the previous key, and malformed evidence is refused.
If a schedule has a previously observed primary key, its drift check now
holds when the probe cannot supply key metadata instead of inventing a key
removal. Callable-source samples also do not claim to observe an empty key.
Failed or empty source probes likewise hold schedules with a previously
observed key, rather than bypassing that key check. They also hold schedules
with a previously observed schema but no recorded key, rather than bypassing
type-drift checks. This favors data safety over availability: restore schema
metadata access before retrying. A first run with no baseline still cannot
compare source drift and retains its previous behavior.
This intentionally requires an accessible primary-key catalog (or a plan
change) for affected schedules; an explicit empty key remains a real removal.
PostgreSQL and Redshift catalog reads now carry primary-key observation
status through introspection to the schedule guard: failed or inconsistent
constraint/index reads are not treated as an observed empty key. A live
schema acceptance with a previously observed key also refuses when the new
key could not be verified. This is intentionally conservative: catalog
disagreements, including a primary index with included columns, may require
operator intervention. MySQL now also carries key-observation status from the
unique-index catalog through the schedule probe. Catalog failures, malformed
or non-contiguous primary-key parts and a case-insensitive-only table lookup do
not claim an observed empty key. A successfully read empty catalog remains an
observed absence, subject to the source user's metadata visibility. Local mocked
tests cover the catalog-to-schedule chain; live catalog behavior, visibility
and whether a truncated result can be detected remain unverified. SQL Server
now also reports catalog observation status, including a refusal to treat
generic introspection fallback as verified key metadata. Malformed key parts
are marked unavailable, and local mocked tests cover the schedule guard.
SQL Server metadata visibility and live acceptance remain unverified. Oracle
now also reports constraint-catalog observation status and uses the resolved
exact table identity, avoiding a different uppercase table's keys for quoted
identifiers. Malformed key parts and catalog failures are marked unavailable.
These are mocked tests, not live Oracle catalog or privilege acceptance.
Snowflake's named-table probe now carries explicit DESC key-observation
status and clears stale cursor metadata before each probe. Missing or invalid
key flags, an information-schema fallback and composite DESC keys are not
treated as verified: DESC lists columns in table order, not necessarily
primary-key order. Consequently a schedule with an established composite key
may hold until key order can be verified; this is a conservative restriction,
not composite-key support. The separate constraint catalog uses the exact
resolved schema, and its malformed results are marked unavailable. Live
Snowflake role visibility and catalog behavior remain unverified. Other
SQLite PRAGMA primary-key order and catalog completeness are also tracked;
local SQLite tests verify that removing a single or composite key blocks the
next schedule run. Other catalog adapters can still normalize unavailable key
metadata to an empty list and need equivalent provenance. The shared rich
adapter now marks key observation unavailable unless the connector explicitly
reports it; this also applies to inferred-schema fallbacks. Schedules with an
established key can therefore hold on connectors that have not yet implemented
the observation flag instead of inferring a removal or trusting an unverified
key. Local generic-adapter regressions cover unknown and explicit observations;
live catalog acceptance remains outstanding. For generic SQL backed by SQLite,
the reflected catalog now supplies ordered primary-key observations when its
constraint metadata is complete. A local SQLite schedule regression verifies
that removing a key is detected; malformed or failed reflection remains
unobserved. Other generic SQL dialects still require a verified key probe.
On scheduled runs and live schema acceptance, an explicitly present observation
flag now counts as verified only when it is the boolean `true`; malformed
values such as `"false"` do not authorize an empty-key baseline. Legacy probes
that omit the flag are still accepted for compatibility and do not provide the
same provenance guarantee.
Observed primary-key parts must also be distinct and match an unambiguous
column in the same schema observation; malformed evidence cannot be saved
through source-schema acceptance or used by the schedule drift check.
Local tests cover success, failure, schedule edits, grant replacement and these
acceptance paths.
The original connector pair and other named acceptance cases remain unverified.

## D459: COPY fallback disclosure for recipes

**Status: partial.** Database streams now record why an active or pending
recipe bypassed the COPY fast path, naming operations without recording their
options. When a recipe and source filter are both present, database streams
record both reasons. Eligible local-file COPY attempts also record the recipe refusal.
When keep-last dedupe, a file manifest or a declared key bypasses the file
COPY attempt, eligible routes now record that reason together with any recipe
and source filter. Local SQLite tests cover stream and file summaries and the
file COPY decision. The plan does not yet predict the load path, and the
original PostgreSQL, MySQL and S3 routes need live acceptance tests.

## D460: Oracle timezone coercion in plans

**Status: partial.** Final plan coercion grading now uses the source engine
and the Oracle session-pin result already used by Map, rather than grading
outside those contexts. Local tests cover SQL Server `DATETIMEOFFSET(7)` into
Oracle timestamp-with-time-zone carriers: equal or wider precision passes
when the session is confirmed UTC; narrower precision and an unconfirmed
session remain blocked. The pin is reused without a second connection.
When final coercion grading still blocks, the plan now adds a preflight
blocker and aligns the transfer decision instead of reporting only
`safe_to_start=false` beside an approving decision.

The original SQL Server-to-Oracle route has not been retested live. Blocker,
decision and schedule-save parity across all cases also remains to be verified;
these changes alone do not close the story.

## D461: numeric notation in Elasticsearch read-back

**Status: partial; live acceptance unverified.** A CSV-to-simulated-
Elasticsearch upsert reproduced the reported failure with an inferred
`DECIMAL(11,11)` carrier: the writer stored `-1.5e-10` as
`-0.00000000015`, but read-back compared the values as keywords. The file
write-pass fingerprints, destination digest, and sample comparison now use
the writer's actual carrier. A change of carrier between file batches fails
the run rather than combining inconsistent fingerprints.

Local tests cover inferred and explicitly declared numeric mappings, first and
repeat upserts, single and multiple batches, and rejection of altered values.
Pre-existing simulated indexes cover true keyword, exact decimal keyword, and
scaled-float mappings. A true keyword retains its leading zeroes; an altered
numeric row outside the sample still fails strict checksum verification.
Comparator tests cover very small and large numbers and signed zero. The
simulated test is not the original overwrite route, and no live
S3-to-Elasticsearch acceptance has been run. Other source routes and existing
index mappings still need production-route verification.

## D445: Qdrant destination checks

**Status: partial, live acceptance unverified.** Local tests cover reported
permission refusals and the distinction between an embedding-provider refusal
and a Qdrant privilege denial. They do not prove full or read-only keys against
a live Qdrant deployment, point read-back, or all named source routes.

**Follow-up story: precomputed vectors.** As an operator providing a vector
column, I need validation to reflect whether embedding is actually needed.
Current validation checks provider availability regardless of an explicitly
configured embedding column, while the writer can use a supplied vector. A
safe implementation must decide what happens for missing, NULL, malformed,
or later unseen vectors before relaxing the check: the current writer may
embed content when the configured column is absent. Tests must cover those
cases, plan/execute parity, and preserve explicit refusal of silent model
substitution.

**Related correctness fix:** the unchanged-document optimization previously
compared text and metadata but not a supplied vector. A changed vector could
therefore be skipped. When an embedding column is configured, the shared
vectorization path now processes the row instead of using that optimization.
This deliberately trades repeat-write performance for correctness; generated
vectors retain the existing skip behavior. Restoring the optimization for
supplied vectors requires a versioned equality proof that includes their
values. Live vector-store read-back remains unverified.

**P0 story: incomplete composite vector identity (partial fix).** As an operator using
a composite identity, I need a missing key component to be rejected rather
than silently folded into a different key. In a local reproduction,
`vector_record_key` turned both `(west, NULL)` and `(west, '')` into `west`,
and `vectorize_records` reduced the two inputs to one output. The shared vector
mapping path now refuses a batch with a missing declared identity component
before document lookup or row writes. The shared identity and vectorization
helpers also reject partial keys instead of falling back. This is a local
fix, not a live destination result; earlier batches may already have written.

Composite keys containing the existing unit-separator delimiter could also
produce ambiguous identities; new writes using such a component are now
refused rather than changing the persisted key format. Single-component keys
are unaffected.

Local Qdrant and Weaviate REST-fake tests now exercise their actual writer
paths: invalid composite identities refuse the batch without changing existing
destination data. A Qdrant test also confirms that an earlier successful batch
remains committed when a later batch is refused; this is not whole-job
rollback. A false refusal of valid keys when mappings are omitted was fixed in
the shared preparation path, with tests for valid and invalid unmapped keys.

**Related stale-chunk protection:** when a mapping rejects a row, recovering its
identity from raw input is not proof of the transformed destination identity.
A local Qdrant reproduction showed an `uppercase` key transform causing
cleanup to delete a quarantined document's previous chunk. Qdrant and pgvector
now defer batch stale-chunk cleanup on mapping rejection and report the
skipped cleanup; otherwise successful writes can still commit. A Qdrant REST
fake test confirms the old chunk is preserved and removed on a subsequent
successful corrected batch. Until corrected and rerun, obsolete chunks can
remain; the pgvector writer change still requires a live read-back test.

**Related CDC delete fix:** vector CDC deletion now preserves the exact
serialized identity rather than coercing numeric-looking components: `001`
must not delete `1`. For pgvector, Qdrant, Weaviate and Pinecone, malformed or
incomplete composite delete keys now fail the batch before dispatch instead of
being silently dropped. Tests exercise those dispatch paths with mocked vector
backends and confirm that the CDC delete helper surfaces the error.

Still required: integration tests across all five vector writers and live CDC
deletes, including stale-chunk handling and partial prior batches. Valid zero
values and mapped key names are covered locally.

**Related upstream CDC protection:** the shared CDC row-key encoder, used by
several readers and snapshot windows, and the MongoDB encoder now refuse
composite components containing the delimiter. Snapshot windows also reject
serialized composite keys of the wrong width. Identity errors encountered
during incremental snapshots or MySQL/MongoDB stream peeks propagate rather
than being treated as an empty peek. Local tests cover these paths and signal
failure without advancing snapshot rows. This is a fail-closed compatibility
restriction, not a new encoding; affected jobs need a different safe key or a
future versioned encoding. Historical ambiguous keys cannot always be
recognized from their serialized form and are not repaired. Other serialization
and live CDC paths remain to be verified.

## D447: platform capacity and recovery

**Status: partial, soak unverified.** Local tests exercise platform-failure
messages, capacity-versus-auth classification and recovery logic. The
PostgreSQL mid-write residue tests could not run successfully with the local
test credentials, and the requested multi-hour concurrent transfer and
connector-test soak has not been performed. Do not infer bounded thread usage
or production recovery from the unit tests alone.

## DW-D464: numeric wire cast is not a CDC key transform

`attach_transforms_to_mappings` recomputes `declared_transform` on every write
pass and omits it when Map renders (`for_write=False`). A saved schedule
strips the field (`strip_client_map_targets`). The CDC guard, in
`services/cdc_key_identity.py`, exempts only `integer` or `decimal` when the
declaration is identity and both the source and the target are numeric. An
edited key (`upper`, `hash_pii`, `mask_pii`, `trim`), a text→integer cast,
and `datetime` / `uuid` still refuse at schedule save and at run. Proof:
`apps/api/tests/test_d464_cdc_unconfigured_key_transform.py` (PR #452). Live
binlog / native CDC was not run. QA has not verified this. The gate id
`g_cdc_key_transform` is on the API refusal; the web app has no dedicated
label for it yet.

## DW-D463: unconfirmed cleanup is not a rollback

A create-path undo treated a destination it could not read as a successful
drop, said the table was byte-identical, and rolled the watermark back to
unset. The rows stayed, and the next append wrote the source again.

Confirmation is per table. A confirmed drop of the main table rewinds the
cursor even when dropping `{table}_df_quarantine` cannot connect. An
object-store delete that returns rewinds even when the follow-up listing
fails. An unconfirmed main table does not rewind: the cursor keeps its
position and stores `cleanup_reconciliation` (restore point, rows that may
remain, table, cause). `resolve_incremental_read_scope` settles that marker
before the next incremental read. Absent or 0 rows rewinds. The expected
count keeps the position. Any other count, or a destination that still
cannot be read, refuses and names the cause. Missing-object checks use
MySQL 1146, PostgreSQL 42P01, and SQL Server 208; "database/role does not
exist" is not a confirmed drop. A count of None is not treated as 0.
Proof (PR #453): `apps/api/tests/test_d463_unconfirmed_cleanup.py`. Live
PostgreSQL→MySQL with the destination taken down between write and cleanup
was not run. QA has not verified this.
