use std::str::FromStr;
use std::time::Duration;

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::SqlitePool;

pub mod models;
pub mod repos;

pub use models::*;
pub use repos::*;

/// Build a SQLite connection pool. Foreign keys are enforced, a busy timeout
/// is set so concurrent writes wait rather than failing immediately, and WAL
/// is used for file-based databases to improve reader/writer concurrency.
pub async fn build_pool(database_url: &str) -> anyhow::Result<SqlitePool> {
    let is_memory = database_url.contains(":memory:");

    let mut options = SqliteConnectOptions::from_str(database_url)?
        .create_if_missing(true)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(10));

    // WAL is not supported for in-memory databases (used by tests).
    if !is_memory {
        options = options.journal_mode(SqliteJournalMode::Wal);
    }

    let pool = SqlitePoolOptions::new()
        .max_connections(if is_memory { 1 } else { 8 })
        .connect_with(options)
        .await?;

    Ok(pool)
}

/// Run all embedded migrations.
pub async fn run_migrations(pool: &SqlitePool) -> anyhow::Result<()> {
    sqlx::migrate!("./migrations").run(pool).await?;
    Ok(())
}
