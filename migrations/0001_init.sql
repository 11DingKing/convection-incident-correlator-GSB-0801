-- 强对流事件关联：初始结构
-- 坐标统一 WGS84，经度在前 (lng, lat)，距离单位米，时间 RFC3339/UTC

PRAGMA foreign_keys = ON;

-- 报告来源上报
CREATE TABLE reports (
    id              TEXT PRIMARY KEY,
    source          TEXT NOT NULL,
    category        TEXT NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    lng             REAL NOT NULL,
    lat             REAL NOT NULL,
    occurred_at     TEXT NOT NULL,             -- RFC3339 UTC
    received_at     TEXT NOT NULL,
    CHECK (lng >= -180.0 AND lng <= 180.0),
    CHECK (lat >= -90.0  AND lat <= 90.0)
);

CREATE INDEX idx_reports_occurred_at ON reports (occurred_at);

-- 事件（聚合）。anchor_report_id 为事件最早报告，作为时间/距离关联基准，固定不变。
CREATE TABLE incidents (
    id                  TEXT PRIMARY KEY,
    anchor_report_id    TEXT NOT NULL UNIQUE,
    created_at          TEXT NOT NULL,
    FOREIGN KEY (anchor_report_id) REFERENCES reports(id)
);

-- 关联记录：active=1 是当前生效归属；每条保存实际采用的距离/时间差/规则版本
CREATE TABLE correlations (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    incident_id         TEXT NOT NULL,
    report_id           TEXT NOT NULL,
    distance_meters     REAL NOT NULL,
    time_delta_seconds  INTEGER NOT NULL,
    rule_version        TEXT NOT NULL,
    match_kind          TEXT NOT NULL,          -- anchor | manual | self
    active              INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0,1)),
    created_at          TEXT NOT NULL,
    superseded_at       TEXT,
    FOREIGN KEY (incident_id) REFERENCES incidents(id),
    FOREIGN KEY (report_id)   REFERENCES reports(id)
);

-- 一条报告最多只能有一个活动归属（核心不变量）
CREATE UNIQUE INDEX uq_correlation_active_report
    ON correlations(report_id) WHERE active = 1;

CREATE INDEX idx_correlations_incident ON correlations(incident_id, active);

-- 人工拆分锁：report 已被从 incident 中拆出，后续自动关联不得重新并入同一 incident
CREATE TABLE split_locks (
    incident_id TEXT NOT NULL,
    report_id   TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    PRIMARY KEY (incident_id, report_id),
    FOREIGN KEY (incident_id) REFERENCES incidents(id),
    FOREIGN KEY (report_id)   REFERENCES reports(id)
);

-- 命令幂等：相同 idempotency_key 返回同一结果，保证重复提交不漂移
CREATE TABLE idempotency_keys (
    idempotency_key TEXT PRIMARY KEY,
    request_hash    TEXT NOT NULL,
    response_status INTEGER NOT NULL,
    response_body   TEXT NOT NULL,
    created_at      TEXT NOT NULL
);

-- 规则版本留痕
CREATE TABLE rule_versions (
    version         TEXT PRIMARY KEY,
    window_seconds  INTEGER NOT NULL,
    distance_meters REAL NOT NULL,
    description     TEXT NOT NULL,
    created_at      TEXT NOT NULL
);
