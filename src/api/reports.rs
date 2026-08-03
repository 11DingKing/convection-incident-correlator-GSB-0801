use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use uuid::Uuid;

use crate::domain::{NewReport, ReportResponse};
use crate::error::AppResult;
use crate::state::AppState;

#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct IngestReportRequest {
    /// Optional human-readable report code, e.g. "RPT-MDJ-0001".
    #[serde(default)]
    pub code: Option<String>,
    /// Reporting source system, e.g. "mudanjiang-fire-119".
    pub source: String,
    /// RFC 3339 timestamp of the incident.
    pub incident_time: String,
    /// WGS84 longitude (east/west), e.g. 129.63.
    pub longitude: f64,
    /// WGS84 latitude (north/south), e.g. 44.58.
    pub latitude: f64,
    /// Report type, e.g. "tree_fall", "line_fault", "hail".
    pub report_type: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub raw_payload: Option<serde_json::Value>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

impl From<IngestReportRequest> for NewReport {
    fn from(req: IngestReportRequest) -> Self {
        NewReport {
            code: req.code,
            source: req.source,
            incident_time: req.incident_time,
            longitude: req.longitude,
            latitude: req.latitude,
            report_type: req.report_type,
            description: req.description,
            raw_payload: req.raw_payload,
            idempotency_key: req.idempotency_key,
        }
    }
}

/// Ingest a new report from an external source.
#[utoipa::path(
    post,
    path = "/api/reports",
    request_body = IngestReportRequest,
    responses(
        (status = 201, description = "Report ingested successfully", body = ReportResponse),
        (status = 400, description = "Validation error"),
    )
)]
pub async fn ingest_report(
    State(state): State<AppState>,
    Json(req): Json<IngestReportRequest>,
) -> AppResult<(StatusCode, Json<crate::domain::ReportResponse>)> {
    let report = state.reports.ingest(req.into()).await?;
    Ok((StatusCode::CREATED, Json(report.to_response())))
}

/// List all reports.
#[utoipa::path(
    get,
    path = "/api/reports",
    responses(
        (status = 200, description = "List of reports", body = Vec<ReportResponse>),
    )
)]
pub async fn list_reports(
    State(state): State<AppState>,
) -> AppResult<Json<Vec<crate::domain::ReportResponse>>> {
    let reports = state.reports.list().await?;
    Ok(Json(reports.iter().map(|r| r.to_response()).collect()))
}

/// Get a single report by ID.
#[utoipa::path(
    get,
    path = "/api/reports/{id}",
    params(("id" = Uuid, Path, description = "Report ID")),
    responses(
        (status = 200, description = "Report found", body = ReportResponse),
        (status = 404, description = "Report not found"),
    )
)]
pub async fn get_report(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> AppResult<Json<crate::domain::ReportResponse>> {
    let report = state.reports.get(id).await?;
    Ok(Json(report.to_response()))
}

/// Get the correlation decision chain for a single report.
#[utoipa::path(
    get,
    path = "/api/reports/{id}/decisions",
    params(("id" = Uuid, Path, description = "Report ID")),
    responses(
        (status = 200, description = "Decision chain", body = Vec<crate::services::incident::ExplanationStep>),
        (status = 404, description = "Report not found"),
    )
)]
pub async fn get_report_decisions(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> AppResult<Json<Vec<crate::services::incident::ExplanationStep>>> {
    let steps = state.incidents.explain_report(id).await?;
    Ok(Json(steps))
}
