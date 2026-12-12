# Engine refactor stories — architecture review backlog

Source: senior-dev / architect / product-owner review of
`apps/api/src/transfer/engine.py` (5,470 lines), December 2026.

**Verdict the stories answer:** migration correctness is strong (fail-closed
conservation, honest verification, resume and commit ordering are right), but
the engine carries **three near-duplicate ~800-line execution paths** —
`_execute_tracked_core` (buffered), `_execute_streaming` (DB→DB batched) and
`_execute_file_streaming` (large file→DB). Each repeats the same pre-write
gauntlet: connect destination → auto-map → enrich mappings → schema propagate
→ `run_file_preflight` (~40 kwargs) → `apply_policy_gates` →
`_enforce_ddl_identity` → `_enforce_decision_artifact` →
`enforce_or_create_contract` → load-history compare → write → reconcile
(Gate 8) → quarantine persist → terminal status → lineage.

The duplication has already cost production correctness (the D101 comment in
the engine admits a fix landed on one path and not another), and live
divergence is observable today: only the DB-streaming path uses
`deadline_scope` and `collect_budget_findings`. Create-width adoption has
since been shared across the three routes in A1 phase 1.

**Working rules for every story below** (mirrors `docs/migration-rules.md`):

- Behaviour-preserving refactor: no gate may change its answer. Characterise
  first — add a test that pins the current behaviour of each extracted seam on
  all three routes before moving code.
- Never weaken a check; a check that cannot be ported identically blocks the
  story until resolved.
- One story per PR; each lands green on the full `apps/api` suite
  (`python -m pytest tests -v --timeout=900`).

---

## Story A1 — Extract the shared pre-write gauntlet

**Priority: P1 (highest).** The root cause of "fixed on one path, still broken
on another".

**As** a migration engineer, **I want** the preflight → policy gates → DDL
identity → decision artifact → contract sequence to exist once, **so that**
a gate fix lands on every route by construction.

**Design**

- New module `apps/api/src/transfer/gauntlet.py`:
  - `@dataclass GauntletInput` — the ~40 values `run_file_preflight` and the
    gates consume today (request, mappings, dest schema snapshot, policy
    context, workspace, locale tokens).
  - `@dataclass GauntletOutcome` — enriched mappings, preflight report,
    contract handle, findings, and the approved hashes the write step must
    echo.
  - `run_prewrite_gauntlet(inp: GauntletInput) -> GauntletOutcome` — the one
    sequence, raising the same typed errors the paths raise today.
- Each of the three paths builds a `GauntletInput` and consumes the outcome;
  path-specific behaviour (e.g. streaming's `deadline_scope`,
  `collect_budget_findings`, `adopt_validate_create_widths`) is passed as
  explicit flags, **documented as intentional divergence or scheduled for
  unification in A1b**.

**Acceptance criteria**

- AC-1: the gauntlet call sites in `_execute_tracked_core`,
  `_execute_streaming` and `_execute_file_streaming` are one function call
  each; no gate logic remains inline.
- AC-2: a characterisation suite runs an identical scenario down all three
  routes and asserts identical gate verdicts (same refusal codes, same
  findings) before and after the move.
- AC-3: the three divergences above are either applied to all routes with a
  test proving the new behaviour, or carried as named flags with a comment
  saying why the route differs.
- AC-4: full API suite green; no `type: ignore` added.

**Estimate:** L (3–5 days). **Risk:** regression on a rarely-exercised route —
mitigated by AC-2's characterisation-first rule.

**Progress — phase 1 landed (Dec 2026):**

- The post-preflight half of the gauntlet — DDL identity → Decision Artifact
  → create-width adoption → data contract → load-history compare — is one
  helper, `engine._run_prewrite_gates`, called once by each of the three
  routes (~370 duplicated lines removed).
- Divergence resolved (AC-3): `adopt_validate_create_widths` now runs on the
  buffered route too. It is widen-only and never overrides an operator
  choice, so a column Validate widened can no longer reach the buffered
  CREATE at the Map width.
- Pinned by `tests/test_a1_shared_prewrite_gates.py`: every refusal verdict,
  width adoption, and a structural test that fails if any route grows its
  own copy of a gate again.
- **Remaining (phase 2):** destination connect → auto-map → enrich →
  `run_file_preflight` → `apply_policy_gates`, and the streaming-only
  `deadline_scope` / `collect_budget_findings` divergences.
- **Phase 2 audit (Dec 2026):** an AST diff of the three
  `run_file_preflight` calls found the buffered route alone omitted
  `source_filter`, so its source key probes judged the whole table — D420
  still live on that route. Fixed (`test_buffered_preflight_honours_source_filter.py`).
  The remaining argument differences are intentional: `population_replay`
  (streaming routes; the buffered batch is in memory), `source_encoding`
  (file route) and `resume_write_complete` (only the DB-streaming route has
  a checkpointed write pass). Still open: catalog probes run under
  `deadline_scope` + statement budget on the DB-streaming route only (R10).

## Story A2 — Explicit route planner

**Priority: P2.** The engine dispatch uses one route plan. The former
`NotImplementedError` fall-through has been removed, but guaranteed route
evidence is still outstanding.

**As** an operator, **I want** the engine to decide the route once, up front,
and record it, **so that** a job's path is a visible fact, not an exception
handler's side effect.

**Design**

- `plan_route(request: TransferRequest) -> RoutePlan` in a new
  `transfer/route_plan.py`; `RoutePlan` names the route
  (`buffered | streaming | file_streaming`), the reason, and the capabilities
  that disqualified the others.
- `execute_tracked` consumes the plan; the `NotImplementedError` fall-through
  becomes an explicit `RoutePlan(route="buffered", reason="adapter does not
  stream <op>")` decided before execution, and the chosen route is written to
  the job record (`route`, `route_reason`).

**Acceptance criteria**

- AC-1: no `except NotImplementedError` route demotion remains in
  `execute_tracked`/core paths.
- AC-2: every job document records `route` and `route_reason`; the API
  surfaces them on `GET /jobs/{id}`.
- AC-3: a test per disqualifier (non-streaming adapter, file source over the
  size threshold, CDC) pins the planned route.

**Estimate:** M (1–2 days). Depends on: nothing (can precede A1).

**Status — partial (Dec 2026):** `engine.plan_route` returns an immutable
`RoutePlan` containing the selected route and first disqualifying reason; the
dispatch uses that same plan to record and run the route. File probes that
decline streaming no longer claim the file was necessarily small. SQLite tests
exercise database streaming, staged buffered execution, and both file routes;
planner tests cover CDC selection, non-streaming adapters, mirror restrictions,
priority, staging, limits and keep-last. An escaping streaming exception is
tested not to restart on the buffered route. Failure to record the route is
logged as a warning.

**Still open:** route recording is best-effort, and failures or validation
refusals before dispatch need not have route fields (AC-2). The current plan
identifies the first disqualifier rather than all disqualified capabilities;
CDC execution requires live integration coverage, and not every combination
of conditions has been characterized (AC-3). Streaming setup also runs before
its main exception handler; the no-retry test does not establish terminal job
handling for all setup and cleanup errors.

## Story A3 — JobReporter facade

**Priority: P3.** `mongo.update_job_status(...)` is called ad hoc throughout
the engine with hand-built dicts; one typo'd key silently drops a field from
the job record.

**Design**

- `transfer/job_reporter.py` with `JobReporter(job_id, mongo)` exposing
  intent-named methods: `phase(...)`, `progress(rows, bytes)`,
  `finding(...)`, `terminal(status, *, verified, reason)` — each owning its
  document shape in one place.
- Engine paths receive a `JobReporter` instead of the raw service; the
  terminal-status rule (status written only after reconcile, verified flag per
  QA MX2-15) lives in `terminal()` and nowhere else.

**Acceptance criteria**

- AC-1: no direct `update_job_status` call remains inside the three execution
  paths.
- AC-2: `terminal()` refuses a `verified=True` write with no reconcile
  evidence (fail-closed, unit-tested).

**Estimate:** M (1–2 days). Depends on: nothing.

## Story A4 — RunContext instead of mutating TransferRequest

**Priority: P4.** The engine mutates the caller's `TransferRequest` in flight
(resync application, enriched mappings written back), so a request is not a
record of what was asked.

**Design**

- `@dataclass RunContext` carrying the immutable request plus the run-scoped
  derived state (effective mappings, resolved sync mode, claims, locale
  tokens, conservation ledger handle).
- Paths read from the context; `TransferRequest` becomes frozen
  (`model_config = ConfigDict(frozen=True)` once no mutation remains).

**Acceptance criteria**

- AC-1: no attribute assignment on a `TransferRequest` instance anywhere in
  `src/transfer/` (enforced by a grep-based test).
- AC-2: journal/audit records show the request exactly as submitted.

**Estimate:** L (3–4 days). Depends on: A1 (far fewer mutation sites after
extraction).

---

## Sequencing

```
A2 (route planner)  ──┐
A3 (JobReporter)    ──┼──►  A1 (gauntlet extraction)  ──►  A4 (RunContext)
                      │     (A2/A3 shrink A1's diff)
```

Recommended order: **A3 → A2 → A1 → A1b (unify divergences) → A4.**
Each story is a separate PR with characterisation tests landing first.
