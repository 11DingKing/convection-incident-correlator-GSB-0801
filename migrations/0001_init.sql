-- 强对流事件关联后端初始迁移
-- 坐标 WGS84（lon 经度在前，lat 纬度在后），距离单位：米，时间：RFC 3339（入库归一化为 UTC）

CREATE TABLE IF NOT EXISTS reports (
    id              TEXT PRIMARY KEY,
    source          TEXT NOT NULL,
    kind            TEXT NOT NULL,
    lon             REAL NOT NULL CHECK (lon >= -180.0 AND lon <= 180.0),
    lat             REAL NOT NULL CHECK (lat >= -90.0 AND lat <= 90.0),
    occurred_at     TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE TABLE IF NOT EXISTS events (
    id         TEXT PRIMARY KEY,
    title      TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

-- 事件-报告归属。每条归属记录保存关联实际采用的距离、时间差与规则版本。
CREATE TABLE IF NOT EXISTS event_members (
    event_id     TEXT NOT NULL REFERENCES events (id),
    report_id    TEXT NOT NULL REFERENCES reports (id),
    active       INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    decided_by   TEXT NOT NULL CHECK (decided_by IN ('auto', 'manual')),
    rule_version TEXT NOT NULL,
    distance_m   REAL,
    time_diff_s  INTEGER,
    decided_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (event_id, report_id)
);

-- 硬约束：一条报告在全库最多只有一个活动归属。
CREATE UNIQUE INDEX IF NOT EXISTS idx_event_members_one_active_per_report
    ON event_members (report_id)
    WHERE active = 1;

-- 人工拆分后的报告进入排除表，后续自动任务不得再把它并入任何事件。
CREATE TABLE IF NOT EXISTS split_exclusions (
    report_id  TEXT PRIMARY KEY REFERENCES reports (id),
    reason     TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

-- 关联审计：每次关联/拆分的动作、规则版本、距离、时间差全量留痕，供解释 API 使用。
CREATE TABLE IF NOT EXISTS correlation_audit (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    report_id    TEXT NOT NULL REFERENCES reports (id),
    event_id     TEXT REFERENCES events (id),
    action       TEXT NOT NULL CHECK (action IN ('auto_seed_event', 'auto_assign', 'manual_assign', 'manual_split')),
    decided_by   TEXT NOT NULL CHECK (decided_by IN ('auto', 'manual')),
    rule_version TEXT NOT NULL,
    distance_m   REAL,
    time_diff_s  INTEGER,
    reason       TEXT,
    decided_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_correlation_audit_report
    ON correlation_audit (report_id, seq);

-- 幂等命令表：同一 Idempotency-Key 重复提交返回首次已提交响应。
CREATE TABLE IF NOT EXISTS idempotency_commands (
    key           TEXT PRIMARY KEY,
    endpoint      TEXT NOT NULL,
    payload_json  TEXT NOT NULL,
    status_code   INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
