//! Binary entrypoint: initialize storage, seed reports, and serve the API.

use std::net::SocketAddr;

use convection_incident_correlator::{api, init_store, seed};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    if let Err(err) = run().await {
        // Top-level: log and exit non-zero. The domain layer itself never panics.
        tracing::error!(error = %err, code = err.code(), "fatal startup error");
        std::process::exit(1);
    }
}

async fn run() -> convection_incident_correlator::error::AppResult<()> {
    let database_url =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite://correlator.db".to_string());
    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string());

    let store = init_store(&database_url).await?;
    seed::seed(&store).await?;

    let app = api::router(store);

    let addr: SocketAddr = bind_addr.parse().map_err(|e| {
        convection_incident_correlator::error::AppError::Internal(format!(
            "invalid BIND_ADDR '{bind_addr}': {e}"
        ))
    })?;

    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "convection-incident-correlator listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutdown signal received");
}
