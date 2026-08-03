-- 拆分谱系：记录 batch_split 产生的新事件来源于哪个原事件。
-- 共享同一 source 的两个新事件禁止被合并（拆分保护）。
CREATE TABLE split_lineage (
    source_incident_id  TEXT NOT NULL,
    new_incident_id     TEXT NOT NULL,
    command_id          TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    PRIMARY KEY (source_incident_id, new_incident_id),
    FOREIGN KEY (source_incident_id) REFERENCES incidents(id),
    FOREIGN KEY (new_incident_id)    REFERENCES incidents(id)
);
CREATE INDEX idx_split_lineage_new ON split_lineage(new_incident_id);

-- 合并命令审计：每个 merge 命令一行（成功或失败均记录）。
CREATE TABLE incident_merges (
    command_id       TEXT PRIMARY KEY,
    new_incident_id  TEXT,
    rule_version     TEXT NOT NULL,
    status           TEXT NOT NULL,         -- success | error
    error_code       TEXT,
    request_hash     TEXT NOT NULL,
    response_body    TEXT NOT NULL,
    created_at       TEXT NOT NULL
);

-- 合并的来源事件列表（审计用，保留原事件 ID）。
CREATE TABLE merge_sources (
    command_id      TEXT NOT NULL,
    source_incident_id TEXT NOT NULL,
    position        INTEGER NOT NULL,
    PRIMARY KEY (command_id, position),
    FOREIGN KEY (command_id) REFERENCES incident_merges(command_id)
);
CREATE INDEX idx_merge_sources_incident ON merge_sources(source_incident_id);
