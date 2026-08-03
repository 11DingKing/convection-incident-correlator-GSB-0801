//! OpenAPI 文档生成（utoipa），以 JSON 与 Swagger UI 形式暴露。

use crate::api::handlers::{self, CreatedReport};
use crate::service::{
    AutoCorrelateResponse, Candidate, CandidateResponse, CorrelationResult, CorrelationView,
    ExplanationResponse, ExplanationStep, IncidentDetail, IncidentView, MergeBatchRequest,
    MergeBatchResponse, ReportView, SplitBatchRequest, SplitBatchResponse,
};
use axum::response::Json;
use utoipa::OpenApi;

#[derive(OpenApi)]
#[openapi(
    info(
        title = "强对流事件关联 API",
        version = "0.1.0",
        description = "报告接入、候选关联、事件详情、关联解释、人工拆分/合并。WGS84 经度在前，距离单位米，时间 RFC3339。"
    ),
    paths(
        handlers::post_report,
        handlers::list_reports,
        handlers::get_report,
        handlers::get_candidates,
        handlers::explain_report,
        handlers::report_history,
        handlers::list_incidents,
        handlers::get_incident,
        handlers::run_correlate,
        handlers::post_split,
        handlers::post_split_batch,
        handlers::post_merge_batch,
        handlers::post_merge,
    ),
    components(schemas(
        CreatedReport,
        ReportView,
        IncidentView,
        IncidentDetail,
        Candidate,
        CandidateResponse,
        AutoCorrelateResponse,
        CorrelationResult,
        CorrelationView,
        ExplanationResponse,
        ExplanationStep,
        SplitBatchRequest,
        SplitBatchResponse,
        MergeBatchRequest,
        MergeBatchResponse,
    ))
)]
pub struct ApiDoc;

pub async fn openapi_json() -> Json<utoipa::openapi::OpenApi> {
    Json(ApiDoc::openapi())
}

pub fn routes() -> axum::Router<crate::service::AppState> {
    use axum::routing::get;
    axum::Router::new()
        .route("/api/openapi.json", get(openapi_json))
        .route(
            "/api/docs",
            get(|| async {
                axum::response::Html(
                    r#"<!DOCTYPE html><html><head><meta charset="utf-8">
<title>强对流事件关联 API</title>
<link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css">
</head><body><div id="swagger-ui"></div>
<script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
<script>
window.onload = () => {
  SwaggerUIBundle({ url: '/api/openapi.json', dom_id: '#swagger-ui' });
};
</script></body></html>"#,
                )
            }),
        )
}
