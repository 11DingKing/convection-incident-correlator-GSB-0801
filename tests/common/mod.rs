use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use convection_incident_correlator::api;
use convection_incident_correlator::db;
use convection_incident_correlator::state::AppState;
use http_body_util::BodyExt;
use sqlx::sqlite::SqlitePoolOptions;
use sqlx::SqlitePool;
use tower::ServiceExt;

pub async fn setup_pool() -> SqlitePool {
    SqlitePoolOptions::new()
        .max_connections(1)
        .min_connections(1)
        .connect("sqlite::memory:")
        .await
        .expect("connect to in-memory db")
}

pub async fn setup_state() -> AppState {
    let pool = setup_pool().await;
    db::run_migrations(&pool).await.expect("run migrations");
    // Wipe seeded reports/incidents so each test starts from a clean slate.
    // The `rules` table is left intact.
    sqlx::query("DELETE FROM correlation_decisions")
        .execute(&pool)
        .await
        .expect("clean decisions");
    sqlx::query("DELETE FROM incident_reports")
        .execute(&pool)
        .await
        .expect("clean linkages");
    sqlx::query("DELETE FROM incidents")
        .execute(&pool)
        .await
        .expect("clean incidents");
    sqlx::query("DELETE FROM idempotency_records")
        .execute(&pool)
        .await
        .expect("clean idempotency");
    sqlx::query("DELETE FROM reports")
        .execute(&pool)
        .await
        .expect("clean reports");
    AppState::new(pool)
}

/// State with the seed migration data intact (the four Mudanjiang/Yanbian
/// reports). Used by the cross-midnight correlation test.
pub async fn setup_seeded_state() -> AppState {
    let pool = setup_pool().await;
    db::run_migrations(&pool).await.expect("run migrations");
    AppState::new(pool)
}

pub async fn setup_app() -> Router {
    let state = setup_state().await;
    api::router(state)
}

pub fn make_report_input(
    source: &str,
    time: &str,
    lng: f64,
    lat: f64,
    report_type: &str,
) -> convection_incident_correlator::domain::NewReport {
    convection_incident_correlator::domain::NewReport {
        code: None,
        source: source.to_string(),
        incident_time: time.to_string(),
        longitude: lng,
        latitude: lat,
        report_type: report_type.to_string(),
        description: String::new(),
        raw_payload: None,
        idempotency_key: None,
    }
}

async fn read_body(resp: axum::response::Response) -> serde_json::Value {
    let bytes = BodyExt::collect(resp.into_body())
        .await
        .expect("collect body")
        .to_bytes();
    serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null)
}

pub async fn post_json(
    app: &Router,
    uri: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    post_json_with_headers(app, uri, body, &[]).await
}

pub async fn post_json_with_headers(
    app: &Router,
    uri: &str,
    body: serde_json::Value,
    headers: &[(&str, &str)],
) -> (StatusCode, serde_json::Value) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header("content-type", "application/json");
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req = builder
        .body(Body::from(body.to_string()))
        .expect("build request");

    let resp = app.clone().oneshot(req).await.expect("send request");
    let status = resp.status();
    (status, read_body(resp).await)
}

pub async fn get_json(app: &Router, uri: &str) -> (StatusCode, serde_json::Value) {
    let req = Request::builder()
        .method(Method::GET)
        .uri(uri)
        .body(Body::empty())
        .expect("build request");

    let resp = app.clone().oneshot(req).await.expect("send request");
    let status = resp.status();
    (status, read_body(resp).await)
}
