-- Correlation rules: versioned so every decision records the rule in force.
CREATE TABLE rules (
    version                 TEXT PRIMARY KEY,
    time_window_seconds     INTEGER NOT NULL,
    distance_threshold_m    REAL NOT NULL,
    description             TEXT NOT NULL,
    active                  INTEGER NOT NULL DEFAULT 0,
    created_at              TEXT NOT NULL
);

-- Incoming reports from fire, power, hotline and other sources.
CREATE TABLE reports (
    id              TEXT PRIMARY KEY,
    code            TEXT UNIQUE,
    source          TEXT NOT NULL,
    incident_time   TEXT NOT NULL,          -- RFC 3339, normalized to UTC
    longitude       REAL NOT NULL,          -- WGS84, longitude first
    latitude        REAL NOT NULL,          -- WGS84, latitude second
    report_type     TEXT NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    raw_payload     TEXT,
    idempotency_key TEXT UNIQUE,
    created_at      TEXT NOT NULL
);

CREATE INDEX idx_reports_incident_time ON reports(incident_time);
CREATE INDEX idx_reports_source ON reports(source);

-- A correlated event (incident) groups one or more reports.
CREATE TABLE incidents (
    id          TEXT PRIMARY KEY,
    status      TEXT NOT NULL DEFAULT 'active',  -- active | split | merged
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

-- Linkage between incidents and reports. A report may only have ONE active
-- ownership at any point in time; history is retained via active=false rows.
CREATE TABLE incident_reports (
    id                  TEXT PRIMARY KEY,
    incident_id         TEXT NOT NULL REFERENCES incidents(id),
    report_id           TEXT NOT NULL REFERENCES reports(id),
    active              INTEGER NOT NULL DEFAULT 1,
    assignment_action   TEXT NOT NULL,          -- auto | manual
    assigned_at         TEXT NOT NULL,
    unassigned_at       TEXT,
    unassign_reason     TEXT,
    idempotency_key     TEXT
);

-- The critical invariant: at most one active row per report.
CREATE UNIQUE INDEX idx_incident_reports_one_active
    ON incident_reports(report_id) WHERE active = 1;

CREATE INDEX idx_incident_reports_incident ON incident_reports(incident_id);
CREATE INDEX idx_incident_reports_report ON incident_reports(report_id);

-- Every linkage / split / rejection is recorded with the exact evidence used.
CREATE TABLE correlation_decisions (
    id                    TEXT PRIMARY KEY,
    report_id             TEXT NOT NULL REFERENCES reports(id),
    incident_id           TEXT REFERENCES incidents(id),
    reference_report_id   TEXT REFERENCES reports(id),
    action                TEXT NOT NULL,
    -- auto_linked | manual_linked | manual_split
    -- rejected_time | rejected_distance | blocked_split | no_candidate
    distance_m            REAL,
    time_diff_seconds     INTEGER,
    rule_version          TEXT,
    reasoning             TEXT NOT NULL,
    idempotency_key       TEXT,
    created_at            TEXT NOT NULL
);

CREATE INDEX idx_decisions_report ON correlation_decisions(report_id);
CREATE INDEX idx_decisions_incident ON correlation_decisions(incident_id);

-- Idempotent command replay.
CREATE TABLE idempotency_records (
    idempotency_key TEXT PRIMARY KEY,
    request_hash    TEXT NOT NULL,
    status_code     INTEGER NOT NULL,
    response_body   TEXT NOT NULL,
    created_at      TEXT NOT NULL
);
