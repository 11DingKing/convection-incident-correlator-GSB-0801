-- Convection Incident Correlator — initial schema
-- Coordinates: WGS84, longitude first then latitude. Distances in meters. Times in RFC 3339.

PRAGMA foreign_keys = ON;

-- Raw incident reports as ingested from independent sources (fire dept, power grid, hotline...).
CREATE TABLE reports (
    id            TEXT    PRIMARY KEY NOT NULL,
    source        TEXT    NOT NULL,
    category      TEXT    NOT NULL,
    -- WGS84, longitude first then latitude.
    longitude     REAL    NOT NULL,
    latitude      REAL    NOT NULL,
    -- Original RFC 3339 string exactly as accepted, plus the normalized epoch ms for exact math.
    observed_at   TEXT    NOT NULL,
    observed_ms   INTEGER NOT NULL,
    -- When a report is manually split out it becomes permanently ineligible for automatic re-merge.
    merge_locked  INTEGER NOT NULL DEFAULT 0,
    created_at    TEXT    NOT NULL
);

CREATE INDEX idx_reports_observed_ms ON reports (observed_ms);

-- Active membership: exactly one active incident per report.
-- An "incident" is identified by its deterministic anchor report id (the earliest report,
-- ties broken by report id). Recomputation is a pure function of reports + locks, so the
-- assignment never drifts with task-scheduling order.
CREATE TABLE incident_reports (
    report_id        TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    anchor_report_id TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    active           INTEGER NOT NULL DEFAULT 1,
    rule_version     TEXT    NOT NULL,
    joined_at        TEXT    NOT NULL,
    left_at          TEXT
);

-- The core invariant: a report may keep at most ONE active membership at any time.
CREATE UNIQUE INDEX uidx_one_active_membership
    ON incident_reports (report_id)
    WHERE active = 1;

CREATE INDEX idx_incident_reports_anchor
    ON incident_reports (anchor_report_id, active);

-- Every automatic correlation edge that was actually applied, with the metrics that justified it.
-- Stored canonically (report_lo < report_hi) so an edge can never be recorded twice in two directions.
CREATE TABLE correlations (
    report_lo    TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    report_hi    TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    distance_m   REAL    NOT NULL,
    time_diff_s  INTEGER NOT NULL,
    rule_version TEXT    NOT NULL,
    created_at   TEXT    NOT NULL,
    PRIMARY KEY (report_lo, report_hi)
);

-- Idempotency ledger: a repeated command_id returns the stored response verbatim.
CREATE TABLE commands (
    command_id   TEXT    PRIMARY KEY NOT NULL,
    kind         TEXT    NOT NULL,
    status_code  INTEGER NOT NULL,
    response     TEXT    NOT NULL,
    created_at   TEXT    NOT NULL
);
