use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::Json;
use serde::Deserialize;
use uuid::Uuid;

use crate::error::{AppError, AppResult, ErrorCode};
use crate::services::correlation::{LinkResult, SplitIncidentResult, SplitResult};
use crate::services::incident::{IncidentDetail, IncidentExplanation, IncidentSummary};
use crate::state::AppState;

pub use crate::api::idempotency::{extract_idempotency_key, fingerprint};

#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct LinkRequest {
    pub report_id: Uuid,
}

#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct SplitRequest {
    pub report_id: Uuid,
}

#[derive(Debug, Deserialize, utoipa::ToSchema)]
pub struct SplitIncidentRequest {
    /// Each inner array is a group of report IDs that will form one new
    /// incident. All active reports in the original incident must appear in
    /// exactly one group. At least two groups are required.
    pub groups: Vec<Vec<Uuid>>,
}

/// List all incidents.
#[utoipa::path(
    get,
    path = "/api/incidents",
    responses(
        (status = 200, description = "List of incidents", body = Vec<IncidentSummary>),
    )
)]
pub async fn list_incidents(
    State(state): State<AppState>,
) -> AppResult<Json<Vec<IncidentSummary>>> {
    Ok(Json(state.incidents.list().await?))
}

/// Get a single incident with its currently linked reports.
#[utoipa::path(
    get,
    path = "/api/incidents/{id}",
    params(("id" = Uuid, Path, description = "Incident ID")),
    responses(
        (status = 200, description = "Incident detail", body = IncidentDetail),
        (status = 404, description = "Incident not found"),
    )
)]
pub async fn get_incident(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> AppResult<Json<IncidentDetail>> {
    Ok(Json(state.incidents.get(id).await?))
}

/// Get the explanation chain for an incident.
#[utoipa::path(
    get,
    path = "/api/incidents/{id}/explanation",
    params(("id" = Uuid, Path, description = "Incident ID")),
    responses(
        (status = 200, description = "Explanation chain", body = IncidentExplanation),
        (status = 404, description = "Incident not found"),
    )
)]
pub async fn explain_incident(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> AppResult<Json<IncidentExplanation>> {
    Ok(Json(state.incidents.explain(id).await?))
}

/// Manually link a report to an incident.
#[utoipa::path(
    post,
    path = "/api/incidents/{id}/link",
    params(("id" = Uuid, Path, description = "Incident ID")),
    request_body = LinkRequest,
    responses(
        (status = 200, description = "Report linked", body = LinkResult),
        (status = 404, description = "Report or incident not found"),
        (status = 409, description = "Report already owned elsewhere or idempotency conflict"),
    )
)]
pub async fn link_report(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(req): Json<LinkRequest>,
) -> AppResult<Json<LinkResult>> {
    let key = extract_idempotency_key(&headers);
    let fp = fingerprint(&format!("link:{}:{}", id, req.report_id));
    let result = state
        .correlation
        .manual_link(req.report_id, id, key.as_deref(), &fp)
        .await?;
    Ok(Json(result))
}

/// Manually split a report from an incident.
#[utoipa::path(
    post,
    path = "/api/incidents/{id}/split",
    params(("id" = Uuid, Path, description = "Incident ID")),
    request_body = SplitRequest,
    responses(
        (status = 200, description = "Report split", body = SplitResult),
        (status = 404, description = "Report or incident not found"),
        (status = 409, description = "Report not linked or idempotency conflict"),
    )
)]
pub async fn split_report(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(req): Json<SplitRequest>,
) -> AppResult<Json<SplitResult>> {
    if req.report_id == Uuid::nil() {
        return Err(AppError::new(
            ErrorCode::ValidationError,
            "report_id must not be nil",
        ));
    }
    let key = extract_idempotency_key(&headers);
    let fp = fingerprint(&format!("split:{}:{}", id, req.report_id));
    let result = state
        .correlation
        .manual_split(req.report_id, id, key.as_deref(), &fp)
        .await?;
    Ok(Json(result))
}

/// Split an entire incident into two or more new incidents. The original
/// incident becomes `superseded`; every report is reassigned to exactly one
/// new incident. Use the `Idempotency-Key` header to safely retry.
#[utoipa::path(
    post,
    path = "/api/incidents/{id}/split-incident",
    params(("id" = Uuid, Path, description = "Incident ID")),
    request_body = SplitIncidentRequest,
    responses(
        (status = 200, description = "Incident split", body = SplitIncidentResult),
        (status = 404, description = "Incident not found"),
        (status = 409, description = "Validation error or idempotency conflict"),
    )
)]
pub async fn split_incident(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(req): Json<SplitIncidentRequest>,
) -> AppResult<Json<SplitIncidentResult>> {
    if id == Uuid::nil() {
        return Err(AppError::new(
            ErrorCode::ValidationError,
            "incident id must not be nil",
        ));
    }
    let key = extract_idempotency_key(&headers);
    // Deterministic fingerprint from the canonical group ordering.
    let canonical = serde_json::to_string(&req.groups).unwrap_or_default();
    let fp = fingerprint(&format!("split-incident:{}:{}", id, canonical));
    let result = state
        .correlation
        .split_incident(id, req.groups, key.as_deref(), &fp)
        .await?;
    Ok(Json(result))
}
