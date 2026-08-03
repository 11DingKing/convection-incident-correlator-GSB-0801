pub mod models;

use std::path::Path;
use std::time::Duration;

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::SqlitePool;

use crate::error::{internal_err, AppError};

/// 建立 SQLite 连接池并执行迁移。
/// WAL + busy_timeout：读写并发与写-写排队由数据库层保证。
pub async fn connect(db_file: &Path) -> Result<SqlitePool, AppError> {
    let opts = SqliteConnectOptions::new()
        .filename(db_file)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(Duration::from_secs(30))
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(8)
        .connect_with(opts)
        .await
        .map_err(internal_err)?;
    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .map_err(internal_err)?;
    Ok(pool)
}
