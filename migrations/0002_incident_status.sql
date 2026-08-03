-- 事件生命周期：拆分后原事件进入 superseded，保留历史成员。
-- 0001 中已存在的事件默认 active。

ALTER TABLE incidents ADD COLUMN status TEXT NOT NULL DEFAULT 'active';
ALTER TABLE incidents ADD COLUMN superseded_at TEXT;

-- 仅 active 事件可作为自动关联候选
CREATE INDEX idx_incidents_status ON incidents(status);
