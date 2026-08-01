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

Reports form **incidents** as connected components of correlatable edges. An
incident's identity is its **anchor** — the earliest report (ties broken by
ascending report id) in its component. Because the anchor is a pure function of
`reports + correlations + merge-lock flags`, membership never drifts with the order
in which correlation/split tasks run.

## Invariants and guarantees

- **One active membership per report** — enforced by a partial unique index
  (`incident_reports … WHERE active = 1`).
- **Manual split wins permanently** — a split report is `merge_locked`; automatic
  passes exclude it as both subject and anchor, so it is never re-merged.
- **Determinism** — union-by-min-id components + deterministic BFS explanation paths.
  Error codes and explanation paths do not change with task-scheduling order.
- **Idempotency** — every command accepts an optional `command_id`; a repeat returns
  the stored outcome instead of double-applying.
- **No panics in the domain layer** — `clippy::unwrap_used` / `clippy::expect_used`
  are denied crate-wide. All recoverable errors become API responses with
  [stable error codes](#error-codes).
- **Auditability** — each applied correlation stores the actual `distance_m`,
  `time_diff_s`, and `rule_version`.

## Seed data

On startup the service seeds four reports (idempotently), each with an independent
source, WGS84 lon/lat and a stable id:

| id | source | category | when (CST) | lon, lat |
|----|--------|----------|------------|----------|
| `rpt-mdj-treefall` | fire_department | tree_fall | 2026-07-31 23:50 | 129.6186, 44.5514 |
| `rpt-yanbian-roof` | public_hotline | roof_damage | 2026-08-01 00:05 | 129.5091, 42.9047 |
| `rpt-mdj-linefault` | power_grid | line_fault | 2026-08-01 00:20 | 129.6321, 44.5702 |
| `rpt-mdj-hail` | public_hotline | hail | 2026-08-01 00:21 | 129.6008, 44.5390 |

The three Mudanjiang reports span midnight yet correlate into one incident; the
Yanbian report (~180 km south) stays a separate incident.

## API

| Method | Path | Purpose |
|--------|------|---------|
| GET  | `/health` | Liveness. |
| POST | `/reports` | Ingest a report (201 created / 200 idempotent replay). |
| GET  | `/reports/{id}` | Fetch a report. |
| GET  | `/reports/{id}/candidates` | Candidate correlations with metrics. |
| GET  | `/reports/{id}/explanation` | Why the report joined its incident. |
| GET  | `/incidents/{id}` | Incident detail (id = anchor report id). |
| POST | `/correlate` | Run an automatic correlation pass. |
| POST | `/split` | Manually split + lock a report. |

Full contract: [`openapi.yaml`](./openapi.yaml).

### Error codes

`VALIDATION_INVALID_LONGITUDE`, `VALIDATION_INVALID_LATITUDE`,
`VALIDATION_INVALID_TIMESTAMP`, `VALIDATION_MISSING_FIELD`, `NOT_FOUND_REPORT`,
`NOT_FOUND_INCIDENT`, `NOT_FOUND_EXPLANATION_PATH`, `INTERNAL_DATABASE`,
`INTERNAL_MIGRATION`, `INTERNAL_IO`, `INTERNAL`.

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
curl -s localhost:8080/incidents/rpt-mdj-treefall | jq
curl -s localhost:8080/reports/rpt-mdj-hail/explanation | jq
```

## Layout

```
migrations/0001_init.sql   schema + one-active-membership index + audit tables
src/domain.rs              pure rule logic (validation, haversine, thresholds)
src/error.rs               typed errors + stable codes + HTTP mapping
src/models.rs              request/response DTOs
src/store.rs               persistence + deterministic correlation engine
src/api.rs                 Axum router + handlers
src/seed.rs                the four seed reports
src/lib.rs / src/main.rs   wiring and entrypoint
tests/scenarios.rs         end-to-end stress scenarios
openapi.yaml               API contract
```
