//! HTTP API：路由、处理器、OpenAPI、幂等。

pub mod handlers;
pub mod idempotency;
pub mod openapi;

use crate::service::AppState;
use axum::Router;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

pub fn app(state: AppState) -> Router {
    Router::new()
        .merge(handlers::routes())
        .merge(openapi::routes())
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive())
        .with_state(state)
}
