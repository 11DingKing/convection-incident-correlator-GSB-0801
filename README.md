# Convection Incident Correlator

An event-correlation backend for severe-convection incident reports across
**Heilongjiang, Jilin and Inner Mongolia**. Fire, power-grid and hotline sources
each file their own reports; this service decides which reports belong to the same
convective process — without splitting one process across incidents or fusing two
neighbouring events into one.

Built with **stable Rust**, **Axum**, **SQLx** and **SQLite**.

## Conventions

- **Coordinates**: WGS84, **longitude first, then latitude**.
- **Distance**: meters (haversine great-circle).
- **Time**: RFC 3339.
- **Rule version**: `corr-v1`, persisted with every applied correlation and membership.

## Correlation rule

Two reports are automatically correlatable when **both** bounds hold (inclusive —
a value exactly at the threshold correlates):

| Bound | Threshold |
|-------|-----------|
| Time window | `|Δt| ≤ 1800 s` (30 min) |
| Ground distance | `distance ≤ 25 000 m` |

Reports form **incidents** as connected components of correlatable edges. Incidents
are **first-class** with a surrogate id, a `kind` (`auto`/`manual`) and a `status`
(`active`/`superseded`). An auto incident's id is `auto::{anchor}`, where the anchor is
the earliest report (min `observed_ms`, ties by id) in its component. Because ids are
pure functions of `reports + correlations + separations`, they never drift with the
order in which correlation/split tasks run.

## Manual partition split

`POST /split` performs a **true partition**: it splits an *active* incident into two or
more brand-new *active* incidents whose report groups **exactly partition** the
original's active members — no report may be left unassigned (a partition that drops or
duplicates a report is rejected with `VALIDATION_INVALID_PARTITION`). The original
incident transitions to `superseded`.

- New incident ids are deterministic: `{command_id}::{k}`, groups ordered by earliest
  member (time, then id). Splitting incident `auto::RPT-MDJ-0001` with command `split-01`
  into `[[RPT-MDJ-0001], [RPT-MDJ-0002, RPT-MDJ-0003]]` yields `split-01::1` and
  `split-01::2`.
- Cross-group pairs are recorded in `separations`; reports inside a manual incident are
  *pinned*. Automatic passes skip both, so a split is never undone by a later
  `/correlate`.
- **Idempotent**: replaying `split-01` returns the first response verbatim — the same
  two new incident ids — even though the parent is now `superseded`.

## Manual merge

`POST /merge` merges two or more *active* incidents into a single new *active* incident
(`{command_id}::merged`), superseding the sources. It is **blocked by split protection**:
if any cross-incident report pair was manually separated by a split, the merge is
rejected with a stable `CONFLICT_MERGE_PROTECTED` (409) — so a merge can never undo a
split. It is **order-independent** (the source list is de-duplicated and sorted) and
**idempotent** (replaying the same `command_id`, even with the ids reordered, returns the
first response verbatim). Every applied merge records one lineage row per
`source → merged` with the command id and rule version.

## Audit lineage

`GET /incidents/{id}/lineage` returns the incident's audit path — the incidents it
`descended_from` and the incidents it was `superseded_into` — each record preserving the
original and new incident ids, the `command_id`, and the `rule_version`.

## Invariants and guarantees

- **One active membership per report** — enforced by a partial unique index
  (`incident_reports … WHERE active = 1`). No report is ever left without an active
  incident after a split.
- **Manual split wins permanently** — pinning + `separations` prevent automatic re-merge.
- **Determinism** — union-by-earliest-report components + deterministic BFS explanation
  paths + deterministic incident ids. Error codes and explanation paths do not change
  with task-scheduling order.
- **Idempotency** — every command carries a `command_id`; a repeat returns the stored
  outcome instead of double-applying (all writes are serialized by one async mutex).
- **No panics in the domain layer** — `clippy::unwrap_used` / `clippy::expect_used`
  are denied crate-wide. All recoverable errors become API responses with
  [stable error codes](#error-codes).
- **Auditability** — each applied correlation stores the actual `distance_m`,
  `time_diff_s`, and `rule_version`; `incident_lineage` records which incident superseded
  which and by what command.

## Seed data

On startup the service seeds five reports (idempotently), each with an independent
source, WGS84 lon/lat and a stable id:

| id | source | category | when (CST) | lon, lat |
|----|--------|----------|------------|----------|
| `RPT-MDJ-0001` | fire_department | tree_fall | 2026-07-31 23:50 | 129.6186, 44.5514 |
| `RPT-MDJ-0002` | power_grid | line_fault | 2026-08-01 00:20 | 129.6321, 44.5702 |
| `RPT-MDJ-0003` | public_hotline | hail | 2026-08-01 00:21 | 129.6008, 44.5390 |
| `RPT-YB-0001` | public_hotline | roof_damage | 2026-08-01 00:05 | 129.5091, 42.9047 |
| `RPT-YB-0002` | fire_department | flooding | 2026-08-01 00:35 | 129.5091, 42.949666 |

The three Mudanjiang reports span midnight yet correlate into one incident
(`auto::RPT-MDJ-0001`). `RPT-YB-0002` is placed exactly **1800 s** after and exactly
**5000 m** due north of `RPT-YB-0001` — right on the inclusive thresholds — so the
Yanbian pair correlates into `auto::RPT-YB-0001`.

## API

| Method | Path | Purpose |
|--------|------|---------|
| GET  | `/health` | Liveness. |
| POST | `/reports` | Ingest a report (201 created / 200 idempotent replay). |
| GET  | `/reports/{id}` | Fetch a report. |
| GET  | `/reports/{id}/candidates` | Candidate correlations with metrics. |
| GET  | `/reports/{id}/explanation` | Why the report joined its incident. |
| GET  | `/incidents/{id}` | Incident detail (surrogate incident id). |
| GET  | `/incidents/{id}/lineage` | Audit path (parents, children, rule, command). |
| POST | `/correlate` | Run an automatic correlation pass. |
| POST | `/split` | Partition an active incident into new active incidents. |
| POST | `/merge` | Merge active incidents (blocked by split protection). |

Full contract: [`openapi.yaml`](./openapi.yaml).

### Error codes

`VALIDATION_INVALID_LONGITUDE`, `VALIDATION_INVALID_LATITUDE`,
`VALIDATION_INVALID_TIMESTAMP`, `VALIDATION_MISSING_FIELD`,
`VALIDATION_INVALID_PARTITION`, `VALIDATION_INVALID_MERGE`, `NOT_FOUND_REPORT`,
`NOT_FOUND_INCIDENT`, `NOT_FOUND_EXPLANATION_PATH`, `CONFLICT_INCIDENT_NOT_ACTIVE`,
`CONFLICT_MERGE_PROTECTED`, `INTERNAL_DATABASE`, `INTERNAL_MIGRATION`, `INTERNAL_IO`,
`INTERNAL`.

A longitude/latitude swap is caught by `VALIDATION_INVALID_LATITUDE` because the
inverted value falls outside `[-90, 90]`.

## Commands

```sh
# Format
cargo fmt

# Lint (unwrap/expect are denied in non-test code)
cargo clippy --all-targets -- -D warnings

# Test (unit + end-to-end scenarios)
cargo test

# Run (defaults: DATABASE_URL=sqlite://correlator.db, BIND_ADDR=127.0.0.1:8080)
cargo run --bin correlator
```

Migrations under [`migrations/`](./migrations) run automatically on startup.

### Quick manual check

```sh
cargo run --bin correlator &
curl -s -X POST localhost:8080/correlate | jq
curl -s localhost:8080/incidents/auto::RPT-MDJ-0001 | jq
curl -s localhost:8080/reports/RPT-MDJ-0003/explanation | jq

# Partition auto::RPT-MDJ-0001 into {0001} and {0002,0003} -> split-01::1 / split-01::2
curl -s -X POST localhost:8080/split -H 'content-type: application/json' -d '{
  "incident_id": "auto::RPT-MDJ-0001",
  "groups": [["RPT-MDJ-0001"], ["RPT-MDJ-0002", "RPT-MDJ-0003"]],
  "command_id": "split-01"
}' | jq

# merge-02 tries to re-merge the split -> stable CONFLICT_MERGE_PROTECTED (409)
curl -s -X POST localhost:8080/merge -H 'content-type: application/json' -d '{
  "incident_ids": ["split-01::1", "split-01::2"], "command_id": "merge-02"
}' | jq

# merge-03 merges two unprotected incidents -> merge-03::merged; then inspect its lineage
curl -s -X POST localhost:8080/merge -H 'content-type: application/json' -d '{
  "incident_ids": ["split-01::2", "auto::RPT-YB-0001"], "command_id": "merge-03"
}' | jq
curl -s localhost:8080/incidents/merge-03::merged/lineage | jq
```

## Layout

```
migrations/0001_init.sql   schema: incidents (kind/status), one-active-membership index,
                           correlations, separations, incident_lineage, commands
src/domain.rs              pure rule logic (validation, haversine, thresholds)
src/error.rs               typed errors + stable codes + HTTP mapping
src/models.rs              request/response DTOs
src/store.rs               persistence + deterministic correlate / split / merge engine
src/api.rs                 Axum router + handlers
src/seed.rs                the five seed reports
src/lib.rs / src/main.rs   wiring and entrypoint
tests/scenarios.rs         end-to-end stress scenarios
openapi.yaml               API contract
```
