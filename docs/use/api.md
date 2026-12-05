# API guide

This page describes how to call the Datawrap API: authentication, the route
groups, the shape of errors, and pagination. It describes the API as it is at
this commit, including where it is inconsistent.

## Basics

- Base path: `/api/v1`. See [../API_VERSIONING.md](../API_VERSIONING.md).
- Requests and responses are JSON, except file uploads (multipart form) and
  downloads.
- An interactive reference (`/docs`) and the OpenAPI document
  (`/openapi.json`) are served when `DATAWRAP_ENABLE_DOCS` is on. They are on
  by default outside production and off in production.
- Only a minority of routes declare a response schema, so the OpenAPI
  document does not describe most response bodies.

## Authentication

Send one of these on every request:

| Credential | Header |
|---|---|
| Session token from `POST /api/v1/auth/login` | `Authorization: Bearer <token>` |
| Workspace API key (starts `dwk_` or `dfk_`) | `Authorization: Bearer <key>` |
| Browser session cookie | Sent by the browser, plus `x-csrf-token` on any request that changes state |

Other headers:

| Header | Purpose |
|---|---|
| `X-Workspace-Id` | Names the workspace the request acts in. |
| `Idempotency-Key` | On `POST /transfer/run`, `POST /transfer/execute`: makes a repeat of the same request safe. |
| `X-Correlation-ID` | Returned on error responses that carry a reference; quote it to your operator. |

A missing or invalid credential gives 401. A valid credential without the
needed permission gives 403. Every route has exactly one required permission;
a route with no rule is refused.

## Route groups

Counts are method and path pairs under `/api/v1` at this commit, from the
route inventory the tests maintain. "Mostly" names the permission most routes
in the group need.

| Group | Routes | Mostly needs | What it is for |
|---|---|---|---|
| `/auth` | 33 | public or `account.self` | Sign-in, sign-up, SSO, MFA, sessions, password and email change |
| `/catalog` | 5 | public | The connector catalog |
| `/connectors` | 28 | `connector.read` to read, `connector.write` to change | Saved connectors, tests, uploads, and job actions under `/connectors/jobs` |
| `/transfer` | 33 | `job.plan`, `job.run` | Plans, mapping, Validate, run, proof packs, rollback |
| `/preflight` | 6 | `job.plan`, `job.read` | Validate runs and their history |
| `/jobs` | 9 | `job.read`, `job.manage` | Job list and detail, Trust Report |
| `/parity` | 1 | `job.read` | Workspace parity summary |
| `/schedules` | 29 | `schedule.read`, `schedule.manage` | Pipelines |
| `/contracts` | 12 | `job.read`, `connector.write` | Data contracts |
| `/shape`, `/transforms`, `/transform-library` | 29 | `job.plan`, `connector.write` | Transforms and recipes |
| `/journals` | 5 | `job.read`, `job.plan` | Captured source rows |
| `/cdc`, `/repair` | 13 | `job.read`, `job.run`, `job.manage` | CDC snapshots and reviews, repair proposals |
| `/query` | 4 | `query.use` | Read-only query playground |
| `/copilot`, `/ai` | 24 | `ai.use` | Pilot and the AI helpers |
| `/mcp` | 13 | public discovery, tool gate to run | MCP server |
| `/audit` | 10 | `audit.read`, `workspace.manage` | Audit events, verify, export, anchors |
| `/ops` | 15 | `workspace.manage` | Operator views: freshness, dead-letter queue, CDC leases, cursors and captures, Validate-vs-Execute outcomes |
| `/workspace` | 46 | `workspace.manage` | Settings, SSO, notifications, keys, proofs |
| `/team`, `/invites` | 25 | `workspace.read`, `workspace.manage` | Members, workspaces, invitations |
| `/iam` | 9 | `iam.manage` | Service accounts, API key rotation, SCIM token and group mappings |
| `/scim/v2` | 15 | `scim.provision` | SCIM 2.0 provisioning |
| `/resource-acls` | 3 | `workspace.manage` | Per-resource grants |
| `/usage`, `/status`, `/health` | 3 | `job.read` or public | Usage summary, public status, liveness |

To see the exact permission of any route, read
`apps/api/tests/fixtures/rbac_route_permissions.json`.

### Things that are inconsistent

- **Jobs live under three prefixes.** Read a job at `/jobs/{id}`; act on it
  (cancel, retry, resume, quarantine) at `/connectors/jobs/{id}/...`; and
  find its proof pack, certificate and rollback at `/transfer/{job_id}/...`.
- **Unversioned aliases.** The `/auth/...` routes are also served without the
  `/api/v1` prefix. Use the prefixed form.
- **Trailing slashes.** A few collection routes are defined with a trailing
  slash (for example `/connectors/`).

### Deleting a connector that schedules use

`DELETE /api/v1/connectors/saved/{id}` refuses a connector that a schedule
reads from or writes to with 409 and `detail.code` `connector_in_use`;
`detail.bound_schedules` names them (id, name, role) and `detail.options`
lists the choices. Repeat the call with `bound_schedules` (`pause`, `repoint`
or `delete_schedules`), `acknowledge_schedules` (the ids of exactly the
schedules bound now, comma-separated) and, for `repoint`, `repoint_to` (a
saved connector of the same type). A schedule bound since you looked is not
acknowledged, so the call is refused again with the new list. A schedule with
a run in progress refuses the delete. `repoint` and `delete_schedules` also
need `schedule.manage` (403 without it); `pause` does not. If the connector
delete itself fails, paused or re-pointed schedules are put back as they were
and the answer is 404. What happened is audited as
`connector.delete.bound_schedules`. A connector no schedule uses is deleted
with no extra step. `DELETE /api/v1/connectors/{id}`, the MCP
`delete_connector` tool and the app's delete follow the same rule.

### Schedules waiting on a decision

`GET /api/v1/schedules/approvals/open` lists each parked schedule's route in
words: `source_label` and `destination_label` are the connection's current
name and the table (for example `Orders MySQL · orders`, `Connection deleted ·
orders`, or `Connection name unavailable · orders` when the connection list
could not be read), and `route` joins them with an arrow. `source` and
`destination` keep the raw `<connector id>:<table>` form, and the connector
ids are also in `source_connector.id` and `destination_connector.id`.
`remedy` names the fix for a connection finding (host, port or sign-in) or a
deleted connection, and is empty for any other finding.

## Errors

Four shapes are in use. Handle all four, and read `detail` as a string when
nothing else matches.

**1. A classified error with a reference**

```json
{
  "error": {
    "code": "network.egress_blocked",
    "title": "Host blocked by network policy",
    "message": "...",
    "action": {"label": "...", "ui": "contact_admin", "api": ""},
    "object": {},
    "retriable": false,
    "reference": "3f2a9c...",
    "driver": {}
  },
  "detail": "... Reference: 3f2a9c..."
}
```

Used for failures the product can name: connection tests, queries, the schema
browser, Validate, job retries and refusals the product decides. `code` is
stable; branch on it, not on the text. `action.api` names the call that fixes
it, when there is one. `reference` is also in the `X-Correlation-ID` header:
quote it to your operator. `detail` repeats the message as one string for
older clients. Some errors also carry `legacy_code`, an older code kept for
one release. A connection test that fails answers 200 with
`{"success": false, "message": "...", "error": {...}, "reference": "..."}`.

The driver's own words appear at most as one cleaned sentence: no SQL, no host
and port, no row values.

**2. A coded refusal without a reference**

```json
{"error": {"code": "signup_rate_limited", "message": "...", "retry_after_sec": 30}}
```

Used by the sign-up and account routes. `retry_after_sec` appears with a
`Retry-After` header when you should wait. Other 429 answers (sign-in, the
unauthenticated limiter) send `Retry-After` with a plain `detail`.

**3. An unexpected error (HTTP 500)**

```json
{"error": "Internal Server Error", "detail": "An unexpected error occurred. Reference: 3f2a9c...", "correlation_id": "3f2a9c..."}
```

**4. A plain detail**

```json
{"detail": "Connector not found"}
```

Many routes still answer a refusal this way. Do not parse the text.

Request validation failures (HTTP 422) use the framework's standard list of
field errors under `detail`, and `error.message` names each field and what is
wrong with it, missing fields first (for example "The request was not
accepted: password is required."). It names the first ten fields, then how
many more ("…and 4990 more"); `detail` keeps the full list. `detail` carries
no `input` and no `ctx`, and where a rule's text quoted the value you sent
(for example an invalid `interval`), that value reads "the submitted value".

Status codes you will meet: 400 (bad request), 401, 403, 404, 409 (conflict,
for example a Trust Report that changed while you were acting on it), 422,
429 (rate limited) and 503 (not ready).

`503` `CONNECTOR_LANE_BUSY` is safe to retry. Calls that wait on your systems
(Validate, introspect, connector tests, the query console's schema browse,
replication-slot listing, a shape preview against a live destination) run on
a bounded connector lane of their own. A call is refused at once instead of
queuing when its workspace already has its share of those calls waiting
(`error.scope` `workspace`), when the workspaces of its organization (or of
the signed-in account, for a workspace without one) have theirs (`tenant`),
or when every lane worker on the server is busy (`server`). A call past its
deadline that is still waiting on a system keeps counting against its
workspace's and organization's shares until it ends, so one organization
never holds more lane workers than its share, live or stuck, and one
unreachable system cannot use up the server. A workspace or organization
holding several calls past their deadline starts no new call until they end.
Once calls past their deadline hold half the server's spare lane workers,
every organization's share shrinks to half of the workers the others leave
free, never below a small floor, so an organization whose systems answer
keeps being served while others' systems hang. Nothing reached your system,
and `Retry-After` (also `error.retry_after_sec`) says when to try again: 5
seconds, or 30 when the share is held by calls past their deadline.

Deadlines on these routes: `POST /transfer/introspect` answers within
`DATAFLOW_INTROSPECT_DEADLINE_SECONDS` (default 150) and a saved connector
test within `DATAFLOW_SAVED_TEST_DEADLINE_SECONDS` (default 50), both below
the web client's own wait. A connector test that reaches its deadline is
recorded as failed (`last_test_ok` false); the probe still running behind it
never overwrites that record. A Validate that reaches its deadline records a
blocked run and no approval. A call that was already saving its result at the
deadline is waited for (5 seconds), so the answer matches what was stored; a
save still running after that wait is withdrawn when it ends (a Validate run
saved that late reads as blocked, and its approval is removed).

`POST /transfer/map` still answers when it cannot read the destination's key
columns or session settings (lane busy, a 20 s timeout or an error): the
response lists each read it did without under `destination_probe_fallbacks`
(`probe`, `reason` `busy`, `timeout` or `error`, and a `message` saying what
Map did instead).

A replication-slot cleanup (`POST /ops/cdc-captures/cleanup`) that does not
finish within its deadline answers 504 with an unknown outcome: some slots
may already have been dropped. List the slots again, or repeat the request
with `dry_run`, to see what is left. The audit log records a
`cdc.capture.cleanup` event with outcome `unknown` at the deadline, and the
real outcome (with `after_deadline: true`) when the cleanup ends.

Two schedule-save answers are safe to retry. `409`
`SCHEDULE_CHANGED_DURING_SAVE` means your edit changed what a CDC schedule's
change-log check is judged on (source, table, mappings, keys, sync mode, or
enabling it) while another edit changed one of those first; `error.message`
and `error.changed_fields` name what the other edit changed. Reload and save
again. Edits that touch none of those (a rename, a pause) are not refused.
`503` `SCHEDULE_SAVES_BUSY` means every schedule-save slot stayed busy for 10
seconds, usually because other saves are waiting on slow sources; nothing was
saved, and `Retry-After` says when to try again.

## Pagination

There is no single pagination scheme.

- **Jobs** are paginated: `GET /jobs?limit=50&offset=0`. `limit` is 1 to 100
  (default 50). Filters: `status` (`all`, `running`, `completed`, `failed`,
  `attention`), `search`, `date_from`, `date_to`, `source_type`,
  `destination_type`, `sync_mode`, `verification` (`failed`, `passed`,
  `none`).
- **SCIM** lists use `startIndex` and `count` as the SCIM standard defines,
  with at most 200 results per filter.
- **A few lists** take `limit` only (for example `GET /mcp/logs?limit=50`).
- **Most other list routes return everything** and take no paging parameter.
  Expect large responses in a workspace with many connectors or schedules.

Do not assume a list is complete unless the response says so. Where a response
carries `total`, compare it with the number of items returned.

## Rate limits

Login, MCP, Pilot and the public contact form are rate limited. A limited
request gets 429. The limiter for other unauthenticated routes is off unless
the operator turns it on. Counters are per API process.

## Webhooks

Outgoing notifications are signed. See
[../WEBHOOK_SIGNING.md](../WEBHOOK_SIGNING.md).

## Command line

`apps/cli/dataflow_cli` provides four commands: `validate`, `plan`, `apply`
and `export`. It reads `DATAFLOW_API_BASE` and `DATAFLOW_API_TOKEN`.

## Not covered

- Request and response bodies route by route.
- Stability guarantees for individual fields.
- Client libraries. None are published from this repository.

## Verified against

- `apps/api/tests/fixtures/rbac_route_permissions.json`, `apps/api/tests/test_rbac_route_inventory.py`
- `apps/api/services/rbac.py`
- `apps/api/src/main.py` (`/api/v1`, docs switch)
- `apps/api/src/middleware/auth_middleware.py`, `apps/api/src/services/browser_session.py`
- `apps/api/services/api_errors.py`, `apps/api/services/safe_errors.py`,
  `apps/api/services/error_taxonomy.py`, `apps/api/src/routers/connectors_router.py` (connection test)
- `apps/api/src/routers/jobs_router.py`, `apps/api/src/routers/scim_router.py`,
  `apps/api/src/routers/mcp_router.py`, `apps/api/src/routers/transfer_router.py`
- `apps/api/services/auth_rate_limit.py`
- `apps/cli/dataflow_cli/main.py`
