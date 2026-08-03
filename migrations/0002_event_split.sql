-- 事件级拆分支持：
-- 1. events 状态扩展 'superseded'（被拆分取代，不再参与自动关联），并记录拆分来源事件；
-- 2. correlation_audit 增加 from_event_id（成员迁移来源），动作扩展拆分相关两种。
-- SQLite 无法修改 CHECK 约束，采用重建表方式（迁移在数据写入前执行）。

CREATE TABLE IF NOT EXISTS events_new (
    id              TEXT PRIMARY KEY,
    title           TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed', 'superseded')),
    origin_event_id TEXT,
    created_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

INSERT INTO events_new (id, title, status, created_at)
SELECT id, title, status, created_at FROM events;

DROP TABLE events;

ALTER TABLE events_new RENAME TO events;

CREATE TABLE IF NOT EXISTS correlation_audit_new (
    seq           INTEGER PRIMARY KEY AUTOINCREMENT,
    report_id     TEXT NOT NULL REFERENCES reports (id),
    event_id      TEXT REFERENCES events (id),
    from_event_id TEXT,
    action        TEXT NOT NULL CHECK (action IN (
                      'auto_seed_event', 'auto_assign', 'manual_assign', 'manual_split',
                      'split_seed_event', 'split_move')),
    decided_by    TEXT NOT NULL CHECK (decided_by IN ('auto', 'manual')),
    rule_version  TEXT NOT NULL,
    distance_m    REAL,
    time_diff_s   INTEGER,
    reason        TEXT,
    decided_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

INSERT INTO correlation_audit_new
    (seq, report_id, event_id, action, decided_by, rule_version, distance_m, time_diff_s, reason, decided_at)
SELECT seq, report_id, event_id, action, decided_by, rule_version, distance_m, time_diff_s, reason, decided_at
FROM correlation_audit;

DROP TABLE correlation_audit;

ALTER TABLE correlation_audit_new RENAME TO correlation_audit;

CREATE INDEX IF NOT EXISTS idx_correlation_audit_report
    ON correlation_audit (report_id, seq);
