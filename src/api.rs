//! HTTP API surface (Axum routes + handlers).

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};

use crate::domain::RULE_VERSION;
use crate::error::AppResult;
use crate::models::{
    CandidatesResponse, CorrelateResponse, ExplanationResponse, IncidentView, IngestReport,
    SplitRequest, SplitResponse,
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
        .route("/correlate", post(run_correlate))
        .route("/split", post(run_split))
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

/// GET /incidents/:id — incident detail (id == anchor report id).
async fn get_incident(
    State(store): State<Store>,
    Path(id): Path<String>,
) -> AppResult<Json<IncidentView>> {
    Ok(Json(store.incident(&id).await?))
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
    let (incident_count, applied_edges) = store.correlate(command_id.as_deref()).await?;
    Ok(Json(CorrelateResponse {
        rule_version: RULE_VERSION,
        incident_count,
        applied_edges,
    }))
}

/// POST /split — manual split + permanent merge-lock. Idempotent via command_id.
async fn run_split(
    State(store): State<Store>,
    Json(req): Json<SplitRequest>,
) -> AppResult<Json<SplitResponse>> {
    let (report_id, locked) = store
        .split(&req.report_id, req.command_id.as_deref())
        .await?;
    Ok(Json(SplitResponse {
        incident_id: report_id.clone(),
        report_id,
        merge_locked: locked,
        rule_version: RULE_VERSION,
    }))
}
