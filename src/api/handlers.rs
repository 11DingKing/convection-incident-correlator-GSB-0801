//! HTTP 处理器：报告接入、候选关联、事件详情、关联解释、人工拆分/合并、历史。

use crate::api::idempotency;
use crate::domain::error::AppResult;
use crate::service::{
    AppState, AutoCorrelateResponse, CandidateResponse, CorrelationView, CreateReport,
    ExplanationResponse, IncidentDetail, IncidentView, ManualMergeRequest, MergeBatchRequest,
    MergeBatchResponse, ReportView, SplitBatchRequest, SplitBatchResponse, SplitRequest,
};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use utoipa::ToSchema;

fn idempotency_key(headers: &HeaderMap) -> Option<&str> {
    headers.get("idempotency-key").and_then(|v| v.to_str().ok())
}

#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct CreatedReport {
    pub report: ReportView,
}

#[utoipa::path(
    post,
    path = "/api/reports",
    request_body = CreateReport,
    responses(
        (status = 201, description = "报告接入成功", body = CreatedReport),
        (status = 400, description = "参数错误"),
        (status = 409, description = "ID 冲突 / 已归属")
    )
)]
pub async fn post_report(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateReport>,
) -> AppResult<Response> {
    let body_bytes = serde_json::to_vec(&body)
        .map_err(|e| crate::domain::error::DomainError::Internal(e.to_string()))?;
    let body_hash = idempotency::hash_body(&body_bytes);
    if let Some((status, cached)) =
        idempotency::check(&state, idempotency_key(&headers), &body_hash).await?
    {
        return Ok(build_cached(status, cached));
    }

    let view = state.ingest_report(body).await?;
    let payload = serde_json::json!({ "report": view });
    let body_str = serde_json::to_string(&payload)
        .map_err(|e| crate::domain::error::DomainError::Internal(e.to_string()))?;
    idempotency::save(
        &state,
        idempotency_key(&headers),
        &body_hash,
        StatusCode::CREATED.as_u16(),
        &body_str,
    )
    .await?;
    Ok((StatusCode::CREATED, Json(payload)).into_response())
}

#[utoipa::path(get, path = "/api/reports", responses((status = 200, body = Vec<ReportView>)))]
pub async fn list_reports(State(state): State<AppState>) -> AppResult<Json<Vec<ReportView>>> {
    Ok(Json(state.list_reports().await?))
}

#[utoipa::path(get, path = "/api/reports/{id}", params(("id" = String, Path)), responses((status = 200, body = ReportView), (status = 404)))]
pub async fn get_report(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> AppResult<Json<ReportView>> {
    Ok(Json(state.get_report_view(&id).await?))
}

#[utoipa::path(
    get,
    path = "/api/reports/{id}/candidates",
    params(("id" = String, Path)),
    responses((status = 200, body = CandidateResponse))
)]
pub async fn get_candidates(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> AppResult<Json<CandidateResponse>> {
    Ok(Json(state.candidates_for_report(&id).await?))
}

#[utoipa::path(
    get,
    path = "/api/reports/{id}/explain",
    params(("id" = String, Path)),
    responses((status = 200, body = ExplanationResponse))
)]
pub async fn explain_report(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> AppResult<Json<ExplanationResponse>> {
    Ok(Json(state.explain(&id).await?))
}

#[utoipa::path(
    get,
    path = "/api/reports/{id}/history",
    params(("id" = String, Path)),
    responses((status = 200, body = Vec<CorrelationView>))
)]
pub async fn report_history(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> AppResult<Json<Vec<CorrelationView>>> {
    Ok(Json(state.correlation_history(&id).await?))
}

#[utoipa::path(get, path = "/api/incidents", responses((status = 200, body = Vec<IncidentView>)))]
pub async fn list_incidents(State(state): State<AppState>) -> AppResult<Json<Vec<IncidentView>>> {
    Ok(Json(state.list_incidents().await?))
}

#[utoipa::path(
    get,
    path = "/api/incidents/{id}",
    params(("id" = String, Path)),
    responses((status = 200, body = IncidentDetail), (status = 404))
)]
pub async fn get_incident(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> AppResult<Json<IncidentDetail>> {
    Ok(Json(state.incident_detail(&id).await?))
}

#[derive(serde::Serialize, ToSchema)]
pub struct CorrelateResult {
    pub result: AutoCorrelateResponse,
}

#[utoipa::path(
    post,
    path = "/api/correlate",
    responses((status = 200, body = CorrelateResult))
)]
pub async fn run_correlate(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> AppResult<Response> {
    let body_hash = idempotency::hash_body(b"correlate");
    if let Some((status, cached)) =
        idempotency::check(&state, idempotency_key(&headers), &body_hash).await?
    {
        return Ok(build_cached(status, cached));
    }
    let result = state.run_auto_correlate().await?;
    let payload = serde_json::to_string(&result)
        .map_err(|e| crate::domain::error::DomainError::Internal(e.to_string()))?;
    idempotency::save(
        &state,
        idempotency_key(&headers),
        &body_hash,
        StatusCode::OK.as_u16(),
        &payload,
    )
    .await?;
    Ok(Json(result).into_response())
}

#[utoipa::path(
    post,
    path = "/api/incidents/split",
    request_body = SplitRequest,
    responses((status = 200, body = IncidentView), (status = 404, description = "未找到活动归属"))
)]
pub async fn post_split(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<SplitRequest>,
) -> AppResult<Response> {
    let body_bytes = serde_json::to_vec(&req)
        .map_err(|e| crate::domain::error::DomainError::Internal(e.to_string()))?;
    let body_hash = idempotency::hash_body(&body_bytes);
    if let Some((status, cached)) =
        idempotency::check(&state, idempotency_key(&headers), &body_hash).await?
    {
        return Ok(build_cached(status, cached));
    }
    let view = state.split(&req, Utc::now()).await?;
    let payload = serde_json::to_string(&view)
        .map_err(|e| crate::domain::error::DomainError::Internal(e.to_string()))?;
    idempotency::save(
        &state,
        idempotency_key(&headers),
        &body_hash,
        StatusCode::OK.as_u16(),
        &payload,
    )
    .await?;
    Ok(Json(view).into_response())
}

#[utoipa::path(
    post,
    path = "/api/incidents/merge",
    request_body = ManualMergeRequest,
    responses((status = 200, body = CorrelationView), (status = 409, description = "报告已归属其他事件"))
)]
pub async fn post_merge(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ManualMergeRequest>,
) -> AppResult<Response> {
    let body_bytes = serde_json::to_vec(&req)
        .map_err(|e| crate::domain::error::DomainError::Internal(e.to_string()))?;
    let body_hash = idempotency::hash_body(&body_bytes);
    if let Some((status, cached)) =
        idempotency::check(&state, idempotency_key(&headers), &body_hash).await?
    {
        return Ok(build_cached(status, cached));
    }
    let view = state.manual_merge(&req, Utc::now()).await?;
    let payload = serde_json::to_string(&view)
        .map_err(|e| crate::domain::error::DomainError::Internal(e.to_string()))?;
    idempotency::save(
        &state,
        idempotency_key(&headers),
        &body_hash,
        StatusCode::OK.as_u16(),
        &payload,
    )
    .await?;
    Ok(Json(view).into_response())
}

#[utoipa::path(
    post,
    path = "/api/incidents/split-batch",
    request_body = SplitBatchRequest,
    responses(
        (status = 200, body = SplitBatchResponse),
        (status = 404, description = "源事件不存在或非活动"),
        (status = 409, description = "报告归属不匹配 / 幂等键冲突")
    )
)]
pub async fn post_split_batch(
    State(state): State<AppState>,
    Json(req): Json<SplitBatchRequest>,
) -> AppResult<Json<SplitBatchResponse>> {
    let view = state.split_batch(&req, Utc::now()).await?;
    Ok(Json(view))
}

#[utoipa::path(
    post,
    path = "/api/incidents/merge-batch",
    request_body = MergeBatchRequest,
    responses(
        (status = 200, body = MergeBatchResponse),
        (status = 404, description = "源事件不存在或非活动"),
        (status = 409, description = "拆分保护：事件由同一次拆分产生 / 幂等冲突")
    )
)]
pub async fn post_merge_batch(
    State(state): State<AppState>,
    Json(req): Json<MergeBatchRequest>,
) -> Result<Json<MergeBatchResponse>, crate::service::MergeReplay> {
    state.merge_incidents(&req, Utc::now()).await.map(Json)
}

fn build_cached(status: u16, body: String) -> Response {
    let code = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    match serde_json::from_str::<serde_json::Value>(&body) {
        Ok(v) => (code, Json(v)).into_response(),
        Err(_) => (code, body).into_response(),
    }
}

pub fn routes() -> axum::Router<AppState> {
    use axum::routing::{get, post};
    axum::Router::new()
        .route("/api/reports", post(post_report).get(list_reports))
        .route("/api/reports/{id}", get(get_report))
        .route("/api/reports/{id}/candidates", get(get_candidates))
        .route("/api/reports/{id}/explain", get(explain_report))
        .route("/api/reports/{id}/history", get(report_history))
        .route("/api/incidents", get(list_incidents))
        .route("/api/incidents/{id}", get(get_incident))
        .route("/api/correlate", post(run_correlate))
        .route("/api/incidents/split", post(post_split))
        .route("/api/incidents/split-batch", post(post_split_batch))
        .route("/api/incidents/merge-batch", post(post_merge_batch))
        .route("/api/incidents/merge", post(post_merge))
}
