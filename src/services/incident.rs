use std::sync::Arc;

use serde::Serialize;
use sqlx::SqlitePool;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::db::{self, models::row_to_report};
use crate::domain::{format_rfc3339_utc, Report, ReportResponse};
use crate::error::{AppError, AppResult, ErrorCode};

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct IncidentDetail {
    pub id: Uuid,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
    pub reports: Vec<ReportResponse>,
}

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct IncidentSummary {
    pub id: Uuid,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
    pub report_count: usize,
}

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct ExplanationStep {
    pub report_id: Uuid,
    pub reference_report_id: Option<Uuid>,
    pub action: String,
    pub distance_m: Option<f64>,
    pub time_diff_seconds: Option<i64>,
    pub rule_version: Option<String>,
    pub reasoning: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct IncidentExplanation {
    pub incident_id: Uuid,
    pub status: String,
    pub steps: Vec<ExplanationStep>,
}

#[derive(Clone)]
pub struct IncidentService {
    pool: SqlitePool,
    #[allow(dead_code)]
    write_lock: Arc<Mutex<()>>,
}

impl IncidentService {
    pub fn new(pool: SqlitePool, write_lock: Arc<Mutex<()>>) -> Self {
        Self { pool, write_lock }
    }

    pub async fn get(&self, id: Uuid) -> AppResult<IncidentDetail> {
        let incident_row = db::get_incident(&self.pool, id).await?.ok_or_else(|| {
            AppError::new(
                ErrorCode::IncidentNotFound,
                format!("incident {id} not found"),
            )
        })?;
        let incident = db::models::row_to_incident(&incident_row)
            .ok_or_else(|| AppError::internal("stored incident could not be parsed"))?;

        let linkages = db::list_linkages_for_incident(&self.pool, id).await?;
        let mut reports = Vec::new();
        for link in &linkages {
            if link.active != 1 {
                continue;
            }
            let rid = Uuid::parse_str(&link.report_id)
                .map_err(|_| AppError::internal("stored report id is not a valid UUID"))?;
            if let Some(row) = db::get_report(&self.pool, rid).await? {
                if let Some(rep) = row_to_report(&row) {
                    reports.push(rep);
                }
            }
        }
        reports.sort_by(|a, b| {
            a.incident_time
                .cmp(&b.incident_time)
                .then_with(|| a.id.cmp(&b.id))
        });

        Ok(IncidentDetail {
            id: incident.id,
            status: incident.status.as_str().to_string(),
            created_at: format_rfc3339_utc(incident.created_at),
            updated_at: format_rfc3339_utc(incident.updated_at),
            reports: reports.iter().map(Report::to_response).collect(),
        })
    }

    pub async fn list(&self) -> AppResult<Vec<IncidentSummary>> {
        let rows = db::list_incidents(&self.pool).await?;
        let mut result = Vec::new();
        for row in &rows {
            let incident = match db::models::row_to_incident(row) {
                Some(i) => i,
                None => continue,
            };
            let linkages = db::list_linkages_for_incident(&self.pool, incident.id).await?;
            let active_count = linkages.iter().filter(|l| l.active == 1).count();
            result.push(IncidentSummary {
                id: incident.id,
                status: incident.status.as_str().to_string(),
                created_at: format_rfc3339_utc(incident.created_at),
                updated_at: format_rfc3339_utc(incident.updated_at),
                report_count: active_count,
            });
        }
        Ok(result)
    }

    /// Return the correlation decision chain for an incident. Each report's
    /// linkage decision includes the exact distance, time difference and rule
    /// version that were used, giving an auditable explanation path.
    pub async fn explain(&self, id: Uuid) -> AppResult<IncidentExplanation> {
        let incident_row = db::get_incident(&self.pool, id).await?.ok_or_else(|| {
            AppError::new(
                ErrorCode::IncidentNotFound,
                format!("incident {id} not found"),
            )
        })?;
        let incident = db::models::row_to_incident(&incident_row)
            .ok_or_else(|| AppError::internal("stored incident could not be parsed"))?;

        let decisions = db::list_decisions_for_incident(&self.pool, id).await?;
        let steps = decisions
            .into_iter()
            .filter_map(|d| {
                let report_id = Uuid::parse_str(&d.report_id).ok()?;
                Some(ExplanationStep {
                    report_id,
                    reference_report_id: d
                        .reference_report_id
                        .as_deref()
                        .and_then(|s| Uuid::parse_str(s).ok()),
                    action: d.action,
                    distance_m: d.distance_m,
                    time_diff_seconds: d.time_diff_seconds,
                    rule_version: d.rule_version,
                    reasoning: d.reasoning,
                    created_at: d.created_at,
                })
            })
            .collect();

        Ok(IncidentExplanation {
            incident_id: incident.id,
            status: incident.status.as_str().to_string(),
            steps,
        })
    }

    /// Explanation for a single report: all decisions affecting it across
    /// incidents (auto-linked, split, blocked, etc.).
    pub async fn explain_report(&self, report_id: Uuid) -> AppResult<Vec<ExplanationStep>> {
        let _ = db::get_report(&self.pool, report_id)
            .await?
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::ReportNotFound,
                    format!("report {report_id} not found"),
                )
            })?;
        let decisions = db::list_decisions_for_report(&self.pool, report_id).await?;
        Ok(decisions
            .into_iter()
            .filter_map(|d| {
                let rid = Uuid::parse_str(&d.report_id).ok()?;
                Some(ExplanationStep {
                    report_id: rid,
                    reference_report_id: d
                        .reference_report_id
                        .as_deref()
                        .and_then(|s| Uuid::parse_str(s).ok()),
                    action: d.action,
                    distance_m: d.distance_m,
                    time_diff_seconds: d.time_diff_seconds,
                    rule_version: d.rule_version,
                    reasoning: d.reasoning,
                    created_at: d.created_at,
                })
            })
            .collect())
    }
}
