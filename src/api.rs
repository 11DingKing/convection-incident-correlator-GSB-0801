//! HTTP API surface (Axum routes + handlers).

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};

use crate::domain::RULE_VERSION;
use crate::error::AppResult;
use crate::models::{
    CandidatesResponse, CorrelateResponse, ExplanationResponse, IncidentView, IngestReport,
    LineageResponse, MergeRequest, MergeResponse, SplitRequest, SplitResponse,
};
use crate::store::Store;

/// Build the application router.
pub fn router(store: Store) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/reports", post(ingest_report))
        .route("/reports/:id", get(get_report))
        .route("/reports/:id/candidates", get(get_candidates))
        .route("/reports/:id/explanation", get(get_explanation))
        .route("/incidents/:id", get(get_incident))
        .route("/incidents/:id/lineage", get(get_lineage))
        .route("/correlate", post(run_correlate))
        .route("/split", post(run_split))
        .route("/merge", post(run_merge))
        .with_state(store)
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "status": "ok", "rule_version": RULE_VERSION }))
}

/// POST /reports — ingest a report. Returns 201 when created, 200 on idempotent replay.
async fn ingest_report(
    State(store): State<Store>,
    Json(input): Json<IngestReport>,
) -> AppResult<(StatusCode, Json<crate::models::ReportView>)> {
    let (view, created) = store.ingest(input).await?;
    let code = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((code, Json(view)))
}

/// GET /reports/:id
async fn get_report(
    State(store): State<Store>,
    Path(id): Path<String>,
) -> AppResult<Json<crate::models::ReportView>> {
    Ok(Json(store.report_view(&id).await?))
}

/// GET /reports/:id/candidates — candidate correlations within/without threshold.
async fn get_candidates(
    State(store): State<Store>,
    Path(id): Path<String>,
) -> AppResult<Json<CandidatesResponse>> {
    Ok(Json(store.candidates(&id).await?))
}

/// GET /reports/:id/explanation — why this report joined its incident.
async fn get_explanation(
    State(store): State<Store>,
    Path(id): Path<String>,
) -> AppResult<Json<ExplanationResponse>> {
    Ok(Json(store.explain(&id).await?))
}

/// GET /incidents/:id — incident detail (surrogate incident id).
async fn get_incident(
    State(store): State<Store>,
    Path(id): Path<String>,
) -> AppResult<Json<IncidentView>> {
    Ok(Json(store.incident(&id).await?))
}

/// GET /incidents/:id/lineage — audit path (parents, children, rule version, command id).
async fn get_lineage(
    State(store): State<Store>,
    Path(id): Path<String>,
) -> AppResult<Json<LineageResponse>> {
    Ok(Json(store.lineage(&id).await?))
}

/// POST /correlate — run an automatic correlation pass. Idempotent via command_id.
#[derive(Debug, serde::Deserialize, Default)]
pub struct CorrelateRequest {
    #[serde(default)]
    pub command_id: Option<String>,
}

async fn run_correlate(
    State(store): State<Store>,
    body: Option<Json<CorrelateRequest>>,
) -> AppResult<Json<CorrelateResponse>> {
    let command_id = body.and_then(|b| b.0.command_id);
    let (active_incident_count, applied_edges) = store.correlate(command_id.as_deref()).await?;
    Ok(Json(CorrelateResponse {
        rule_version: RULE_VERSION,
        active_incident_count,
        applied_edges,
    }))
}

/// POST /split — true partition split of an active incident into new active incidents.
/// The original incident is superseded. Idempotent via command_id.
async fn run_split(
    State(store): State<Store>,
    Json(req): Json<SplitRequest>,
) -> AppResult<Json<SplitResponse>> {
    let resp = store
        .split(&req.incident_id, &req.groups, &req.command_id)
        .await?;
    Ok(Json(resp))
}

/// POST /merge — merge active incidents into one new active incident. Rejected with a
/// stable error if split protection applies. Idempotent via command_id.
async fn run_merge(
    State(store): State<Store>,
    Json(req): Json<MergeRequest>,
) -> AppResult<Json<MergeResponse>> {
    let resp = store.merge(&req.incident_ids, &req.command_id).await?;
    Ok(Json(resp))
}
