-- 事件合并支持：
-- 1. events 增加 split_family_id（拆分家族：同一次拆分及其后续拆分产生的部分共享同一家族 ID，
--    用于合并时的拆分保护——同一家族的事件不得合并，防止撤销人工拆分边界）；
-- 2. correlation_audit 增加 command_id（幂等命令 ID），动作扩展合并相关两种。

ALTER TABLE events ADD COLUMN split_family_id TEXT;

CREATE TABLE IF NOT EXISTS correlation_audit_new (
    seq           INTEGER PRIMARY KEY AUTOINCREMENT,
    report_id     TEXT NOT NULL REFERENCES reports (id),
    event_id      TEXT REFERENCES events (id),
    from_event_id TEXT,
    command_id    TEXT,
    action        TEXT NOT NULL CHECK (action IN (
                      'auto_seed_event', 'auto_assign', 'manual_assign', 'manual_split',
                      'split_seed_event', 'split_move',
                      'merge_seed_event', 'merge_move')),
    decided_by    TEXT NOT NULL CHECK (decided_by IN ('auto', 'manual')),
    rule_version  TEXT NOT NULL,
    distance_m    REAL,
    time_diff_s   INTEGER,
    reason        TEXT,
    decided_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

INSERT INTO correlation_audit_new
    (seq, report_id, event_id, from_event_id, action, decided_by, rule_version, distance_m, time_diff_s, reason, decided_at)
SELECT seq, report_id, event_id, from_event_id, action, decided_by, rule_version, distance_m, time_diff_s, reason, decided_at
FROM correlation_audit;

DROP TABLE correlation_audit;

ALTER TABLE correlation_audit_new RENAME TO correlation_audit;

CREATE INDEX IF NOT EXISTS idx_correlation_audit_report
    ON correlation_audit (report_id, seq);
