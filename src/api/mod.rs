pub mod dto;
pub mod handlers;
pub mod idem;
pub mod openapi;

use axum::{
    routing::{get, post},
    Json, Router,
};
use sqlx::SqlitePool;
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use openapi::ApiDoc;

pub fn router(pool: SqlitePool) -> Router {
    let api = Router::new()
        .route("/reports", post(handlers::create_report))
        .route("/reports/{reportId}", get(handlers::get_report))
        .route(
            "/reports/{reportId}/candidates",
            get(handlers::get_candidates),
        )
        .route(
            "/reports/{reportId}/correlation",
            get(handlers::get_explanation),
        )
        .route("/reports/{reportId}/split", post(handlers::split_report))
        .route("/events", get(handlers::list_events))
        .route("/events/{eventId}", get(handlers::get_event))
        .route("/events/{eventId}/reports", post(handlers::manual_assign))
        .route("/events/{eventId}/split", post(handlers::split_event))
        .route("/correlations/auto", post(handlers::auto_correlate))
        .route("/correlations/merge", post(handlers::merge_events))
        .with_state(pool);

    Router::new()
        .route("/healthz", get(healthz))
        .nest("/api/v1", api)
        .merge(SwaggerUi::new("/docs").url("/api-docs/openapi.json", ApiDoc::openapi()))
}

async fn healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "status": "ok" }))
}
