use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ReportRow {
    pub id: String,
    pub code: Option<String>,
    pub source: String,
    pub incident_time: String,
    pub longitude: f64,
    pub latitude: f64,
    pub report_type: String,
    pub description: String,
    pub raw_payload: Option<String>,
    pub idempotency_key: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct IncidentRow {
    pub id: String,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
    pub split_from_incident_id: Option<String>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct IncidentReportRow {
    pub id: String,
    pub incident_id: String,
    pub report_id: String,
    pub active: i64,
    pub assignment_action: String,
    pub assigned_at: String,
    pub unassigned_at: Option<String>,
    pub unassign_reason: Option<String>,
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DecisionRow {
    pub id: String,
    pub report_id: String,
    pub incident_id: Option<String>,
    pub reference_report_id: Option<String>,
    pub action: String,
    pub distance_m: Option<f64>,
    pub time_diff_seconds: Option<i64>,
    pub rule_version: Option<String>,
    pub reasoning: String,
    pub idempotency_key: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct RuleRow {
    pub version: String,
    pub time_window_seconds: i64,
    pub distance_threshold_m: f64,
    pub description: String,
    pub active: i64,
    pub created_at: String,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct IdempotencyRow {
    pub idempotency_key: String,
    pub request_hash: String,
    pub status_code: i64,
    pub response_body: String,
    pub created_at: String,
}

/// A report together with its current active ownership, used by the
/// correlation engine to avoid re-querying.
#[derive(Debug, Clone)]
pub struct ReportWithOwnership {
    pub report: crate::domain::Report,
    pub active_incident_id: Option<Uuid>,
}

/// Converts a stored row to a domain report. Returns None if any field is
/// unparseable so the caller can decide how to handle corrupt rows rather than
/// panicking.
pub fn row_to_report(row: &ReportRow) -> Option<crate::domain::Report> {
    let id = Uuid::parse_str(&row.id).ok()?;
    let incident_time = crate::domain::parse_rfc3339(&row.incident_time).ok()?;
    let coords = crate::domain::Coordinates::new(row.longitude, row.latitude).ok()?;
    let created_at = DateTime::parse_from_rfc3339(&row.created_at)
        .ok()?
        .with_timezone(&Utc);
    let raw_payload = match &row.raw_payload {
        Some(s) if !s.is_empty() => serde_json::from_str(s).ok(),
        _ => None,
    };
    Some(crate::domain::Report {
        id,
        code: row.code.clone(),
        source: row.source.clone(),
        incident_time,
        coords,
        report_type: row.report_type.clone(),
        description: row.description.clone(),
        raw_payload,
        idempotency_key: row.idempotency_key.clone(),
        created_at,
    })
}

pub fn row_to_incident(row: &IncidentRow) -> Option<crate::domain::Incident> {
    use crate::domain::types::IncidentStatus;
    let id = Uuid::parse_str(&row.id).ok()?;
    let status = row.status.parse::<IncidentStatus>().ok()?;
    let created_at = DateTime::parse_from_rfc3339(&row.created_at)
        .ok()?
        .with_timezone(&Utc);
    let updated_at = DateTime::parse_from_rfc3339(&row.updated_at)
        .ok()?
        .with_timezone(&Utc);
    let split_from = row
        .split_from_incident_id
        .as_deref()
        .and_then(|s| Uuid::parse_str(s).ok());
    Some(crate::domain::Incident {
        id,
        status,
        created_at,
        updated_at,
        split_from_incident_id: split_from,
    })
}

pub fn row_to_rule(row: &RuleRow) -> crate::domain::CorrelationRule {
    crate::domain::CorrelationRule {
        version: row.version.clone(),
        time_window_seconds: row.time_window_seconds,
        distance_threshold_m: row.distance_threshold_m,
        description: row.description.clone(),
        active: row.active != 0,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExplanationNode {
    pub report_id: Uuid,
    pub reference_report_id: Option<Uuid>,
    pub action: String,
    pub distance_m: Option<f64>,
    pub time_diff_seconds: Option<i64>,
    pub rule_version: Option<String>,
    pub reasoning: String,
    pub created_at: String,
}
