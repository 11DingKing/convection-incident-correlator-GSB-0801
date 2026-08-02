//! SQLite 连接池与迁移。

pub mod repository;

use crate::domain::error::{AppResult, DomainError};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::SqlitePool;
use std::str::FromStr;

pub async fn init_pool(database_url: &str) -> AppResult<SqlitePool> {
    // 支持 sqlite:: 内存库做测试
    let is_memory = database_url == "sqlite::memory:";
    let options = if is_memory {
        SqliteConnectOptions::from_str(database_url)
            .map_err(|e| DomainError::Database(e.to_string()))?
            .foreign_keys(true)
            .busy_timeout(std::time::Duration::from_secs(10))
    } else {
        if let Some(parent) =
            std::path::Path::new(database_url.trim_start_matches("sqlite://")).parent()
        {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| DomainError::Database(format!("create data dir: {e}")))?;
            }
        }
        SqliteConnectOptions::from_str(database_url)
            .map_err(|e| DomainError::Database(e.to_string()))?
            .foreign_keys(true)
            .busy_timeout(std::time::Duration::from_secs(10))
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
    };

    // 内存库强制单连接，否则每个连接看到不同的数据库副本，迁移对其他连接不可见。
    let pool = SqlitePoolOptions::new()
        .max_connections(if is_memory { 1 } else { 16 })
        .connect_with(options)
        .await
        .map_err(|e| DomainError::Database(e.to_string()))?;

    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .map_err(|e| DomainError::Database(format!("migration: {e}")))?;

    Ok(pool)
}
