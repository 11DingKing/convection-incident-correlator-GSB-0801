//! Convection Incident Correlator — library crate.
//!
//! Event-correlation backend for severe-convection incident reports across
//! Heilongjiang, Jilin and Inner Mongolia. See `README.md` and `openapi.yaml`.
//!
//! The domain layer (`domain`) never panics: `unwrap()` and `expect()` are denied by
//! lint below. Recoverable errors flow through `error::AppError` and carry stable codes.
#![deny(clippy::unwrap_used, clippy::expect_used)]

pub mod api;
pub mod domain;
pub mod error;
pub mod models;
pub mod seed;
pub mod store;

use error::AppResult;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::str::FromStr;
use store::Store;

/// Connect to SQLite (creating the file if needed), run migrations, and return a Store.
///
/// `url` is a SQLx SQLite URL, e.g. `sqlite://correlator.db` or `sqlite::memory:`.
pub async fn init_store(url: &str) -> AppResult<Store> {
    let options = SqliteConnectOptions::from_str(url)
        .map_err(|e| error::AppError::Internal(format!("invalid database url: {e}")))?
        .create_if_missing(true)
        .foreign_keys(true);

    // A single connection keeps an in-memory database alive for the process lifetime and
    // serializes writes; file-backed databases still benefit from the write mutex in Store.
    let pool = SqlitePoolOptions::new()
        .max_connections(if url.contains(":memory:") { 1 } else { 5 })
        .connect_with(options)
        .await?;

    sqlx::migrate!("./migrations").run(&pool).await?;

    Ok(Store::new(pool))
}
