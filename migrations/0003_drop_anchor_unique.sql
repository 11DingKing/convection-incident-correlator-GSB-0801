-- 移除 incidents.anchor_report_id 的 UNIQUE 约束：
-- 报告在源事件被 superseded 后可以作为新事件的锚点，历史事件仍保留其原锚点引用。
-- SQLite 不支持 DROP CONSTRAINT，需重建表。

PRAGMA foreign_keys = OFF;

CREATE TABLE incidents_new (
    id                  TEXT PRIMARY KEY,
    anchor_report_id    TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    status              TEXT NOT NULL DEFAULT 'active',
    superseded_at       TEXT,
    FOREIGN KEY (anchor_report_id) REFERENCES reports(id)
);

INSERT INTO incidents_new (id, anchor_report_id, created_at, status, superseded_at)
SELECT id, anchor_report_id, created_at, status, superseded_at FROM incidents;

DROP TABLE incidents;
ALTER TABLE incidents_new RENAME TO incidents;

CREATE INDEX idx_incidents_status ON incidents(status);

PRAGMA foreign_keys = ON;
