use std::sync::Arc;

use sqlx::SqlitePool;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::db::{self, models::row_to_report};
use crate::domain::{NewReport, Report};
use crate::error::{AppError, AppResult, ErrorCode};

#[derive(Clone)]
pub struct ReportService {
    pool: SqlitePool,
    write_lock: Arc<Mutex<()>>,
}

impl ReportService {
    pub fn new(pool: SqlitePool, write_lock: Arc<Mutex<()>>) -> Self {
        Self { pool, write_lock }
    }

    /// Ingest a new report. Validates coordinates (longitude first, WGS84) and
    /// the RFC 3339 timestamp. If an idempotency key is provided and a report
    /// already exists with that key, the existing report is returned.
    pub async fn ingest(&self, input: NewReport) -> AppResult<Report> {
        // If an idempotency key is present, check for an existing report first
        // without taking the write lock (read-only).
        if let Some(ref key) = input.idempotency_key {
            if let Some(row) = db::get_report_by_idempotency_key(&self.pool, key).await? {
                return row_to_report(&row)
                    .ok_or_else(|| AppError::internal("stored report could not be parsed"));
            }
        }

        let report = input.validate()?;

        let _guard = self.write_lock.lock().await;
        let mut tx = self.pool.begin().await?;

        // Re-check idempotency under the lock to close the race window.
        if let Some(ref key) = report.idempotency_key {
            if let Some(row) = db::get_report_by_idempotency_key_tx(&mut tx, key).await? {
                return row_to_report(&row)
                    .ok_or_else(|| AppError::internal("stored report could not be parsed"));
            }
        }

        db::insert_report(&mut tx, &report).await?;
        tx.commit().await?;
        Ok(report)
    }

    pub async fn get(&self, id: Uuid) -> AppResult<Report> {
        let row = db::get_report(&self.pool, id).await?.ok_or_else(|| {
            AppError::new(ErrorCode::ReportNotFound, format!("report {id} not found"))
        })?;
        row_to_report(&row).ok_or_else(|| AppError::internal("stored report could not be parsed"))
    }

    pub async fn list(&self) -> AppResult<Vec<Report>> {
        let rows = db::list_reports(&self.pool).await?;
        Ok(rows.iter().filter_map(row_to_report).collect())
    }
}
