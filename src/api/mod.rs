use axum::routing::{get, post};
use axum::Router;
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use crate::state::AppState;

pub mod correlation;
pub mod idempotency;
pub mod incidents;
pub mod openapi;
pub mod reports;

pub use openapi::ApiDoc;

/// Build the application router with all API routes and the Swagger UI.
pub fn router(state: AppState) -> Router {
    let api_routes = Router::new()
        .route(
            "/reports",
            post(reports::ingest_report).get(reports::list_reports),
        )
        .route("/reports/:id", get(reports::get_report))
        .route("/reports/:id/candidates", get(correlation::candidates))
        .route("/reports/:id/decisions", get(reports::get_report_decisions))
        .route("/incidents", get(incidents::list_incidents))
        .route("/incidents/:id", get(incidents::get_incident))
        .route(
            "/incidents/:id/explanation",
            get(incidents::explain_incident),
        )
        .route("/incidents/:id/link", post(incidents::link_report))
        .route("/incidents/:id/split", post(incidents::split_report))
        .route(
            "/incidents/:id/split-incident",
            post(incidents::split_incident),
        )
        .route("/incidents/merge", post(incidents::merge_incidents))
        .route("/correlation/run", post(correlation::run_correlation))
        .with_state(state);

    let openapi = ApiDoc::openapi();

    Router::new()
        .nest("/api", api_routes)
        .merge(SwaggerUi::new("/docs").url("/api-docs/openapi.json", openapi))
        .layer(tower_http::trace::TraceLayer::new_for_http())
}
