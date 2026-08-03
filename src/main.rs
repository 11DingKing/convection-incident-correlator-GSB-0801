use std::net::SocketAddr;

use convection_incident_correlator::{api, config, db, state};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,convection_incident_correlator=debug".into()),
        )
        .init();

    let cfg = config::Config::from_env()?;
    let pool = db::build_pool(&cfg.database_url).await?;
    db::run_migrations(&pool).await?;

    let app_state = state::AppState::new(pool.clone());

    // Run one auto-correlation pass on startup so seeded reports are grouped
    // immediately. This is idempotent: already-linked reports are skipped.
    match app_state.run_autocorrelation().await {
        Ok(report) if report.processed > 0 => {
            tracing::info!(
                processed = report.processed,
                linked = report.linked,
                created_incidents = report.created_incidents,
                blocked = report.blocked,
                "startup auto-correlation complete"
            );
        }
        Ok(_) => tracing::debug!("startup auto-correlation: nothing to process"),
        Err(e) => tracing::warn!(error = %e, "startup auto-correlation failed"),
    }

    let app = api::router(app_state);

    let addr = SocketAddr::new(cfg.host.parse()?, cfg.port);
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(%addr, "convection incident correlator listening");
    tracing::info!(%addr, "Swagger UI at http://{addr}/docs");

    axum::serve(listener, app.into_make_service()).await?;
    Ok(())
}
