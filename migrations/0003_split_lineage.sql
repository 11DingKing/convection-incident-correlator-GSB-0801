-- Track which incident a new incident was split from. Two incidents sharing
-- the same non-NULL split_from_incident_id are "split siblings" and must not
-- be auto- or manually re-merged.
ALTER TABLE incidents ADD COLUMN split_from_incident_id TEXT REFERENCES incidents(id);
