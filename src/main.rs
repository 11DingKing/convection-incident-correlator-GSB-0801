use std::path::PathBuf;

use convection_incident_correlator::{api, db, seed};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| "data/correlator.db".to_string());
    let db_file = PathBuf::from(&db_path);
    if let Some(parent) = db_file.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    let pool = db::connect(&db_file).await?;
    seed::seed(&pool).await?;
    tracing::info!(db = %db_path, "database ready, seed reports loaded");

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    tracing::info!(
        port,
        "listening; OpenAPI at /api-docs/openapi.json, Swagger UI at /docs"
    );
    axum::serve(listener, api::router(pool)).await?;
    Ok(())
}
