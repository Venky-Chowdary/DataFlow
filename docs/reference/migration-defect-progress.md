# Migration defect verification progress

This is a partial, code-level verification record, not a reconciliation of the
122-story production backlog or evidence of a production deployment.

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

The same restriction covers declared primary-key code crosswalks and omitted
key mappings. A write-path regression confirms a crosswalk can change `abc`
to `ABC` even when the transform says `none`; deletes do not use that
crosswalk. Focused shared-reader tests verify refusal before applying or
acknowledging the unsafe batch in both delivery modes, including an inherited
mapping. They do not prove all shared-stream or live connector paths.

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

Oracle Flashback currently rejects composite keys with an attribute error
during construction; its streaming path also handles only a single key. Full
composite-key support remains open rather than being inferred from the snapshot
query change.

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
