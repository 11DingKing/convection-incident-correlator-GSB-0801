-- Convection Incident Correlator — schema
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
    created_at    TEXT    NOT NULL
);

CREATE INDEX idx_reports_observed_ms ON reports (observed_ms);

-- First-class incidents with a surrogate id and an explicit lifecycle.
--   kind   : 'auto'   (formed by automatic correlation) | 'manual' (result of a manual split)
--   status : 'active' | 'superseded'
-- Determinism: an auto incident's id is 'auto::' + its anchor report id (the earliest
-- report in the component). A manual split incident's id is '<command_id>::<k>'. Both are
-- pure functions of inputs, so ids never drift with task-scheduling order.
CREATE TABLE incidents (
    id               TEXT    PRIMARY KEY NOT NULL,
    kind             TEXT    NOT NULL CHECK (kind IN ('auto', 'manual')),
    status           TEXT    NOT NULL CHECK (status IN ('active', 'superseded')),
    anchor_report_id TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    rule_version     TEXT    NOT NULL,
    created_at       TEXT    NOT NULL,
    superseded_at    TEXT
);

CREATE INDEX idx_incidents_status ON incidents (status, kind);

-- Membership of reports in incidents. Exactly one active membership per report.
CREATE TABLE incident_reports (
    incident_id  TEXT    NOT NULL REFERENCES incidents (id) ON DELETE CASCADE,
    report_id    TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    active       INTEGER NOT NULL DEFAULT 1,
    rule_version TEXT    NOT NULL,
    joined_at    TEXT    NOT NULL,
    left_at      TEXT
);

-- The core invariant: a report may keep at most ONE active membership at any time.
CREATE UNIQUE INDEX uidx_one_active_membership
    ON incident_reports (report_id)
    WHERE active = 1;

CREATE INDEX idx_incident_reports_incident ON incident_reports (incident_id, active);
CREATE INDEX idx_incident_reports_report ON incident_reports (report_id, active);

-- Every automatic correlation edge that was actually applied, with the metrics that
-- justified it. Stored canonically (report_lo < report_hi) so an edge can never be
-- recorded twice in two directions.
CREATE TABLE correlations (
    report_lo    TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    report_hi    TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    distance_m   REAL    NOT NULL,
    time_diff_s  INTEGER NOT NULL,
    rule_version TEXT    NOT NULL,
    created_at   TEXT    NOT NULL,
    PRIMARY KEY (report_lo, report_hi)
);

-- Manual "must not be auto-merged" cuts recorded by a split. Canonical (report_lo < report_hi).
-- Automatic correlation skips any edge listed here, so a manual decision is never undone.
CREATE TABLE separations (
    report_lo    TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    report_hi    TEXT    NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    command_id   TEXT    NOT NULL,
    created_at   TEXT    NOT NULL,
    PRIMARY KEY (report_lo, report_hi)
);

-- Lineage: which incident superseded which, by what command and rule version.
-- Preserves the full audit path across splits and merges (parent, child, rule, command).
CREATE TABLE incident_lineage (
    parent_incident_id TEXT NOT NULL REFERENCES incidents (id) ON DELETE CASCADE,
    child_incident_id  TEXT NOT NULL REFERENCES incidents (id) ON DELETE CASCADE,
    command_id         TEXT NOT NULL,
    rule_version       TEXT NOT NULL,
    created_at         TEXT NOT NULL,
    PRIMARY KEY (parent_incident_id, child_incident_id)
);

-- Idempotency ledger: a repeated command_id returns the stored response verbatim.
CREATE TABLE commands (
    command_id   TEXT    PRIMARY KEY NOT NULL,
    kind         TEXT    NOT NULL,
    status_code  INTEGER NOT NULL,
    response     TEXT    NOT NULL,
    created_at   TEXT    NOT NULL
);
