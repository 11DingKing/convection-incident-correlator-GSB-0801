//! 测试公共设施：内存 SQLite + axum Router。
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use axum::body::Body;
use axum::response::Response;
use chrono::Utc;
use convection_incident_correlator::api;
use convection_incident_correlator::db::init_pool;
use convection_incident_correlator::db::repository::Repository;
use convection_incident_correlator::domain::models::{parse_rfc3339, Report, Rule};
use convection_incident_correlator::seed::SEED_REPORTS;
use convection_incident_correlator::service::AppState;
use tower::ServiceExt;

#[derive(Clone)]
pub struct TestApp {
    router: axum::Router,
    pub repo: Repository,
}

impl TestApp {
    pub async fn new() -> Self {
        let pool = init_pool("sqlite::memory:")
            .await
            .expect("init memory pool");
        let repo = Repository::new(pool);
        let rule = Rule::new("corr-v1".into(), 1800, 50_000.0);
        repo.upsert_rule_version("corr-v1", 1800, 50_000.0, "test")
            .await
            .expect("rule");
        let state = AppState::new(repo.clone(), rule);
        Self {
            router: api::app(state),
            repo,
        }
    }

    pub async fn seeded() -> Self {
        let app = Self::new().await;
        for s in SEED_REPORTS {
            let report = Report {
                id: s.id.to_owned(),
                source: s.source.to_owned(),
                category: s.category.to_owned(),
                description: s.description.to_owned(),
                lng: s.lng,
                lat: s.lat,
                occurred_at: parse_rfc3339(s.occurred_at).expect("seed time"),
                received_at: Utc::now(),
            };
            app.repo.insert_report(&report).await.expect("seed insert");
        }
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/api/correlate")
            .body(Body::empty())
            .unwrap();
        let _ = app.clone().oneshot(req).await;
        app
    }

    pub async fn oneshot(&self, req: axum::http::Request<Body>) -> Response {
        self.router.clone().oneshot(req).await.expect("oneshot")
    }
}
