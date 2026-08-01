use sqlx::FromRow;

#[derive(Debug, Clone, FromRow)]
pub struct ReportRow {
    pub id: String,
    pub source: String,
    pub kind: String,
    pub lon: f64,
    pub lat: f64,
    pub occurred_at: String,
    pub idempotency_key: String,
    pub created_at: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct EventRow {
    pub id: String,
    pub title: String,
    pub status: String,
    pub origin_event_id: Option<String>,
    pub split_family_id: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct MemberRow {
    pub event_id: String,
    pub report_id: String,
    pub active: i64,
    pub decided_by: String,
    pub rule_version: String,
    pub distance_m: Option<f64>,
    pub time_diff_s: Option<i64>,
    pub decided_at: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct AuditRow {
    pub seq: i64,
    pub report_id: String,
    pub event_id: Option<String>,
    pub from_event_id: Option<String>,
    pub command_id: Option<String>,
    pub action: String,
    pub decided_by: String,
    pub rule_version: String,
    pub distance_m: Option<f64>,
    pub time_diff_s: Option<i64>,
    pub reason: Option<String>,
    pub decided_at: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct IdempotencyRow {
    pub endpoint: String,
    pub payload_json: String,
    pub status_code: i64,
    pub response_json: String,
}
