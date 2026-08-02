//! 强对流事件关联后端入口。

use convection_incident_correlator::api;
use convection_incident_correlator::config::Config;
use convection_incident_correlator::db::init_pool;
use convection_incident_correlator::db::repository::Repository;
use convection_incident_correlator::domain::error::DomainError;
use convection_incident_correlator::seed;
use convection_incident_correlator::service::AppState;
use std::net::SocketAddr;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), DomainError> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cfg = Config::from_env()?;
    let pool = init_pool(&cfg.database_url).await?;
    let repo = Repository::new(pool);

    repo.upsert_rule_version(
        &cfg.rule.version,
        cfg.rule.window_seconds,
        cfg.rule.distance_meters,
        "haversine R=6371000m; anchor-based time/distance window, inclusive endpoints; deterministic tie-break by distance,time_delta,anchor_time,incident_id",
    )
    .await?;

    if cfg.seed {
        let n = seed::seed_if_empty(&repo).await?;
        if n > 0 {
            tracing::info!("seeded {n} reports");
            let state = AppState::new(repo.clone(), cfg.rule.clone());
            let r = state.run_auto_correlate().await?;
            tracing::info!(
                "initial auto-correlation processed {} report(s)",
                r.processed
            );
        }
    }

    let state = AppState::new(repo, cfg.rule.clone());
    let app = api::app(state);

    let addr: SocketAddr = cfg
        .listen_addr
        .parse()
        .map_err(|e| DomainError::Internal(format!("invalid listen addr: {e}")))?;
    tracing::info!("listening on http://{addr} (rule {})", cfg.rule.version);

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| DomainError::Internal(format!("bind: {e}")))?;
    axum::serve(listener, app)
        .await
        .map_err(|e| DomainError::Internal(format!("serve: {e}")))?;
    Ok(())
}
