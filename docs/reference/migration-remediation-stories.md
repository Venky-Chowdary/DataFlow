# Datawrap remediation stories and acceptance criteria

**Planning baseline:** 13 December 2026. **Status:** planning and verification
backlog, not a production-readiness certification. On 15 December 2026 the
product-owner handoff added DW-D462, DW-D463, DW-D464 and DW-D465 and
corrected tracker statuses against QA rounds 91–92. Production under test
is `94eec6264`. Current order: D464, then D463, then the other reproduced
items in the reconciliation tracker. Product decisions in that handoff
(scale-only fingerprint, Studio Map provenance, unmerged-branch disposition)
stay pending confirmation.

## Complete story inventory

- [The 127 historical defect stories and their individual acceptance criteria](migration-defect-stories-2026-12-10.md)
  are part of this backlog. They are the open-story inventory from the
  10 December production snapshot, not an assertion that all 127 remain open.
  DW-D462, DW-D463, DW-D464 and DW-D465 were appended to that inventory on
  15 December 2026.
  Their original priority, status, scope, acceptance criteria, edge cases and
  test notes are preserved. Reproduce each against the target release before
  deciding whether to fix it or close it with evidence.
- The additional stories below cover review findings and product work not
  reliably represented as distinct items in that inventory. An item marked
  **local mitigation** has targeted code-level evidence, not a verified
  production deployment. Detailed evidence and limitations are in
  [migration defect verification progress](migration-defect-progress.md).
- The historical inventory excluded 78 defects reported fixed in production;
  they are not silently reclassified here as open. Its source had historical
  counts and statuses, not a reconciled current count.

## Prioritization and definition of done

P0 protects against silent data loss, corruption, unauthorized access or false
verification; P1 protects core execution and recovery; P2 covers usability and
operational quality. Priority is a planning recommendation, not proof of
customer impact. Start with P0, then dependent P1 work; re-rank when reproduced.

Every implementation story requires:

1. Reproduce the original scenario on the target revision with synthetic data,
   or document an equivalent negative test and why the original cannot run.
2. Record the affected versions, route, prerequisites, expected and actual
   results, and root cause. Distinguish an unavailable environment from a pass.
3. Add a regression that fails before and passes after the fix, including a
   negative control proving the protection has not been weakened.
4. Run relevant unit, API and integration tests and checks; record their exact
   commands and results. Run the stated live connector scenarios before claiming
   connector or production acceptance. Record skips and expected failures.
5. Confirm the plan, execution, persistence, user-facing status and audit
   evidence agree. Preserve other workspaces and pre-existing objects.
6. Document unsupported cases, upgrade effects and remediation. A failed
   migration must not advance a checkpoint past unaccepted data.

The [migration rules](../migration-rules.md) are design requirements to verify,
not independent proof of current behavior. A story may be closed as already
fixed only with reproducible evidence for its acceptance criteria and affected
routes; a code change or historical claim alone is insufficient.

## Additional migration and platform stories

### DW-R01 — Trusted first-run additive propagation

**Priority:** P1 · **Status:** open · **Related:** DW-D456, DW-R02

As an operator, I need a new scheduled destination to propagate genuinely new
source fields without treating previously unmapped fields as approved changes.

- Persist a server-observed mapping-time source shape, its provenance and
  version, bound to the exact approved mapping, connector and source identity.
- On the first run, permit additive propagation only when the trusted approved
  shape proves the field is new and the selected policy permits propagation.
  Previously unmapped, omitted, changed, removed or unprovable fields must not
  be silently adopted.
- A missing, tampered, stale or legacy approval must fail closed with an
  actionable revalidation path; do not treat a client-provided schema or a
  last-successful-run baseline as mapping-time proof.
- Reproduce DW-D456 end to end, including existing and new destinations,
  unchanged and changed approvals, retries and schedule edits. Verify actual
  destination shape and data; retain negative tests for pre-existing unmapped
  fields. Verify supported connector pairs with real engines before release.

### DW-R02 — End-to-end plan and approval evidence

**Priority:** P0 · **Status:** partial local mitigations; broader binding open

As an approver, I need Execute and scheduled replay to enforce the exact
source, destination, mappings and execution policy I approved.

- Inventory all execution-affecting inputs, define a versioned canonical
  contract and bind it to a trusted server-side approval and source/destination
  observations. Explicitly identify unsupported evidence such as physical
  width or collation where a connector cannot measure it.
- Alter each bound input independently, including transform, crosswalk,
  source identity, destination namespace, sync mode and error policy; Execute
  and schedule create/update/run must refuse or require fresh validation before
  writes. Semantically equivalent ordering must remain valid where applicable.
- Missing, old, partial or tampered evidence must follow an explicit migration
  policy; no fallback may discard a recorded fingerprint or widen authority.
- Test artifact and hash-only replay, persistence, upgrades, concurrent edits
  and actual execution. Confirm that user-facing reasons identify the missing
  or changed evidence without exposing credentials.

### DW-R03 — Complete and truthful schema observations

**Priority:** P0 · **Status:** local mitigation; connector acceptance open

As an operator, I need schedule baselines and schema acceptance to use complete,
valid source observations without losing real fields.

- A partial schema, malformed type or invalid schema container must not replace
  a prior baseline or close an approval; malformed explicit finding evidence
  must not be silently replaced by another observation.
- Preserve real underscore-prefixed fields, key evidence and supported nested
  type declarations. Test first-run and existing-baseline paths, finding and
  live-probe paths, and no-column-list observations.
- Disclose that first-run header-only placeholder types are not observed
  physical types; do not use them as proof of physical type fidelity.
- Exercise the affected live connectors and verify both stored baseline and
  approval state after failure and successful acceptance.

### DW-R04 — CDC write/delete key parity

**Priority:** P0 · **Status:** unsafe declared transformations locally refused;
full parity open

As a CDC operator, I need updates and tombstones to address the same destination
identity as the corresponding transformed writes.

- Define one deterministic key contract for writes, deletes and checkpoints,
  including explicit transforms, crosswalks, casts, composite keys, nulls,
  destination collation and serialization.
- Apply the same validated contract to both paths, or refuse the configuration
  before consuming or acknowledging events when equivalence cannot be proven.
  Do not remove existing fail-closed guards until equivalent protection exists.
- Test insert, key-changing update, delete, restart and duplicate replay with
  transformed and composite keys; verify destination rows and offsets in both
  delivery modes and shared-reader paths.
- Document any keys and connector pairs that remain unsupported and verify
  representative live source/destination combinations.

### DW-R05 — CDC ordering, snapshot and recovery

**Priority:** P0 · **Status:** open · **Related:** DW-R04

As a CDC operator, I need an ordered, recoverable transition from snapshot to
stream without acknowledging events before durable destination acceptance.

- Specify per-connector ordering, snapshot boundaries, checkpoint ownership
  and transaction/acknowledgment guarantees, including Oracle Flashback SCN
  lifetime and supported recovery windows.
- Inject failure before and after writes, destination commit, verification and
  checkpoint persistence. Restart with duplicates, delete events and concurrent
  source changes; compare destination state with an independent oracle.
- Never fall back to a fresh independent snapshot when an existing shared or
  destination-owned checkpoint makes that unsafe. Refuse with an actionable
  recovery procedure when ordering or recovery cannot be guaranteed.
- Publish connector-specific limits and provide repeatable live-connector
  acceptance evidence; simulation alone does not establish recovery guarantees.

### DW-R06 — Independent reconciliation and truthful accounting

**Priority:** P0 · **Status:** open

As an operator, I need completion and verification to reflect what actually
committed after filtering, transformations, retries and quarantines.

- Define conserved counts and disjoint categories for read, filtered, attempted,
  committed, rejected, quarantined and replayed records, including retries and
  partial commits. Persist a per-run audit trail.
- Independently compare the accepted source projection with the destination,
  at declared carrier precision and using appropriate keys and collation;
  identify unsupported or unobservable comparisons rather than reporting green.
- Test deliberate wrong values, missing, extra and duplicate rows, null versus
  empty, filtering, omitted fields and replay. Every deliberate mismatch must
  produce an honest non-green result.
- Verify API, UI, reports and audit records agree with an independent
  destination query on representative live routes.

### DW-R07 — Source and destination fingerprint fidelity

**Priority:** P0 · **Status:** open

As an approver, I need changes in physical schema that affect data fidelity to
invalidate the applicable decision or be disclosed as unobservable.

- Capture and compare connector-observable length, precision, scale, nullability,
  collation and key identity as well as type family and identifier spelling.
- An unobservable attribute must not be represented as verified. Refuse
  unsupported high-risk changes or require an explicit, scoped decision.
- Turn existing strict expected failures for width and collation into passing
  regression tests, with negative controls and connector-specific live catalog
  tests. Check new and existing destinations and revalidation after changes.

### DW-R08 — Retention ordering and isolation

**Priority:** P1 · **Status:** local mitigation; live MongoDB acceptance open

As an operator, I need bounded audit and shared-log retention without losing
records inside the retained window or affecting other workspaces.

- Use the same deterministic total ordering for selection and deletion,
  including equal sequence timestamps; retain exactly the configured window
  under the documented concurrency contract.
- Test tied timestamps, boundary conditions, zero and small limits,
  interleaved workspaces, concurrent append/trim and database failures.
- Verify actual MongoDB behavior and indexes with isolated test data; document
  that ID tie-breaking does not establish true arrival order within a tie.

### DW-R09 — Bounded worker and event-loop lifetime

**Priority:** P1 · **Status:** open dependency investigation

As an operator, I need repeated probes and shutdowns to release workers and
event loops rather than accumulating resources.

- Reproduce the watcher lifetime test and the independent AnyIO reproduction
  on supported runtime/dependency combinations; measure retained objects across
  repeated loops and long-lived service operation.
- Select a supported upstream or application-level remediation; do not mutate
  private global AnyIO state. Check compatibility before any dependency change.
- The regression must pass without disrupting active loops or probes. Record
  memory/worker measurements and any remaining dependency limitation.

### DW-R10 — Live acceptance and backlog reconciliation

**Priority:** P1 · **Status:** open

As a product owner, I need an evidence-backed view of which defects are fixed
and which connector/mode combinations are safe to offer.

- For each of the 127 historical IDs, record current revision, reproduction
  result, owner, current status, linked test and release/production evidence;
  distinguish fixed locally, deployed, not reproduced, blocked and open.
  Track this in the [reconciliation tracker](migration-defect-reconciliation.md).
- Build a route matrix by source, destination, mode, first run, repeat, failure
  and recovery. Mark untested and unsupported cases explicitly; never infer a
  pass from a different connector pair.
- Run synthetic live-connector scenarios for the claimed routes, independently
  inspect destination data, and attach dated results and limitations. Track
  infrastructure-blocked tests separately.
- Publish a release decision based on recorded results, remaining risks and
  rollback/support ownership; do not claim readiness based on aggregate tests.

### DW-D464 — CDC schedules refused for a key transform that is not configured (regression)

**Priority:** P0 · **Status:** Fixed (in PR #452) · **Related:** DW-R04, DW-R05, BR-31, BR-43, BR-47

As a CDC operator, I need a CDC schedule whose primary key is mapped with no transform to run, as it did on `1a83a0054ce6`, and to be refused only when a real value-changing key transform is configured.

- **Problem.** Every CDC schedule tested on `cb16e0f681f5` (SQL Server→MySQL, SQL Server→PostgreSQL, MySQL→PostgreSQL) was refused before applying any batch with "CDC primary-key transform 'integer' on 'id' cannot be safely applied to delete identities". The stored mapping for `id` has transform `none`, and there are no transforms and no recipe. `column_profile.numeric_kind` is `integer` and the suggested carrier is INTEGER.
- **Cause.** The write-path numeric wire guard rewrites that declaration to `integer` before `_refuse_cdc_key_transforms`. The guard now reads `declared_transform`. An explicit `integer`, `upper`, or a code crosswalk still refuses, at schedule save and at run (R8).
- **Acceptance (BR-31, BR-43, BR-47).** AC-1: integer key mapped with transform `none`/empty/identity and no recipe, three schedule runs with inserts, updates and deletes, destination equals source by box read. AC-2: a real value-changing transform (`upper`, a code crosswalk) is refused at schedule save and the message names it. AC-3: a column profile, suggested carrier or inferred cast is never a user transform. AC-4: regression tests for all three pairs use the GET /schedules mapping shape.
- **Retest.** S6h SQL Server→MySQL, S6i SQL Server→PostgreSQL, S6j MySQL→PostgreSQL CDC schedules. Not verified by QA.

### DW-D463 — A failed run claims a rollback that did not happen; the next append duplicates every row

**Priority:** P0 · **Status:** Open · **Related:** DW-R06, DW-D465, BR-03, BR-20, BR-21, BR-40

As an operator, I need a failed run's cleanup message to be true, and the next incremental_append to refuse or reconcile, so that a destination outage never leaves duplicate rows under a byte-identical claim.

- **Problem.** Run 1 wrote 30 rows. Gate-8 could not read the destination, and the message then said the table was dropped and the watermark rolled back to unset. Cleanup never reached the destination. The 30 rows stayed, and run 2 appended the full source again (61 rows / 32 ids).
- **Evidence.** `1a83a0054ce6`, QAR91-SD2 PostgreSQL→MySQL runs `6b1ac55466ba7cf1eedea096` and `6b1ac91b66ba7cf1eedea152`. Round 92 did not reproduce it because the destination stayed reachable during cleanup.
- **Acceptance (BR-40, BR-03, BR-20, BR-21; R1, R7, R9).** AC-1: when the destination is unreachable after the write and before cleanup, the message says the drop could not be confirmed and how many rows may remain. It never says dropped or byte-identical unless a post-drop read confirmed it. AC-2: the watermark rolls back only when the rows are confirmed removed. AC-3: the next incremental_append does not append the full source on top. AC-4: history shows rows_written = 30 for run 1. AC-5: a deterministic fault-injection test on PostgreSQL→MySQL and one non-transactional sink.

### DW-D462 — A propagate_columns schedule into MongoDB must carry a new source column

**Priority:** P1 · **Status:** Open · **Related:** DW-R01, DW-D456, BR-37

As an operator, I need a propagate_columns schedule into MongoDB to carry a source column added after the schedule was approved, including a column added before the first run (DW-D456). One propagation design.

- **Evidence.** `cb16e0f681f5`: QAR92-SO9 PostgreSQL→MongoDB runs `6b2061f2993cb99ce2afbf86`, `6b20625b993cb99ce2afbfe3`, `6b2062b9993cb99ce2afc00b` ("neither mapped nor declared omitted: tier").
- **Acceptance (BR-37).** AC-1: Mongo documents gain `tier` on the run after ADD COLUMN, and runs 3–5 complete. AC-2: a column added before run 1 is carried on run 1 (DW-D456). AC-3: a signed risk contract that pins the column set refuses propagate_columns at save. AC-4: previously unmapped fields are not adopted (DW-R01).

### DW-D465 — Partial rows of a failed append are hidden and misattributed

**Priority:** P2 · **Status:** Open · **Related:** DW-D463, BR-02, BR-03

As an operator, I need a failed incremental_append to report the partial rows it left, and the next run to treat them as this pipeline's partial batch.

- **Evidence.** `1a83a0054ce6`: QAR92-D463C run 3 `6b1b72da66ba7cf1eedeaebf` (1,024 rows left, rows_written unmeasured), run 4 refused "Rows were modified, deleted or added outside this pipeline". Not re-run on `cb16e0f681f5`.
- **Acceptance (BR-03, R9, R11).** The failed job reports rows_written 1,024 left in place, and the next run identifies them as its own partial batch and offers reconcile or resume.

## Product and interface stories

### DW-R11 — Consistent controls and responsive layouts

**Priority:** P2 · **Status:** requires route-by-route audit

As a user, I need back, primary and secondary controls to align consistently
and remain usable across the application.

- Inventory affected flows and align control sizing, spacing, hierarchy,
  wrapping and navigation behavior using shared design tokens/components.
- Verify desktop and mobile layouts at 320, 390 and 1440 CSS pixels; controls
  must not overlap, clip or cause page-level horizontal overflow.
- Test keyboard focus, accessible names, contrast and long/localized text;
  verify the back action returns to the correct prior context.
- Capture before/after screenshots and automated interaction/accessibility
  checks for the audited routes and record any remaining exceptions.

### DW-R12 — Actionable, aligned error notifications

**Priority:** P1 · **Status:** requires route-by-route audit

As a user, I need errors to be readable, correctly aligned and actionable on
mobile and desktop without leaking sensitive details.

- Standardize notification alignment, wrapping, stacking, dismissal and focus;
  long messages and multiple concurrent errors must remain readable.
- Show an accurate cause, safe reference and available next action; redact
  credentials, raw row values and sensitive driver details.
- Test keyboard and screen-reader announcements, narrow viewports, delayed and
  repeated failures, and server/network/validation errors. Confirm failures
  are never presented as success.

### DW-R13 — Cohesive authentication and marketing experience

**Priority:** P2 · **Status:** requires design and route acceptance

As a visitor, I need a coherent, professional sign-in, signup and marketing
experience that accurately represents the product.

- Audit signup and login together for visual consistency, responsive behavior,
  validation, error recovery, keyboard use and reduced-motion preferences.
- Improve marketing/security visuals and layouts without impairing readability,
  loading performance or accessibility. Confirm links and footer destinations
  match the current product decision.
- Verify representative desktop/mobile screens, supported browsers and
  interactive states with screenshots and accessibility checks. Keep claims
  consistent with the tested connector and security capabilities.

### DW-R14 — Market positioning and architecture decision evidence

**Priority:** P2 · **Status:** open research and decision

As a product owner, I need a candid, evidence-based decision about the market
segment and architecture rather than an unsupported survival prediction.

- Define the target buyer, migration problem, alternatives, differentiator and
  hypotheses. Collect dated, attributable market and customer evidence without
  exposing confidential customer or credential data.
- Assess architecture against measurable correctness, recovery, security,
  deployment, operability, scale and support requirements; identify blockers,
  costs, owners and decision deadlines.
- Record competing options and a go/no-go or staged-pilot decision with explicit
  assumptions and unknowns. Do not infer demand, funding or runway from code.

## Suggested execution order

1. Reproduce P0 historical defects and work on DW-R02, DW-R04, DW-R05 and
   DW-R06; keep unsafe paths closed until proven safe.
2. Implement DW-R01 using DW-R02's trusted contract, and establish DW-R07
   measurement coverage alongside it.
3. Complete DW-R03, DW-R08 and DW-R09 acceptance, then DW-R10's live matrix
   and release decision. UI and market stories can proceed independently,
   but must not overstate unverified capabilities.
