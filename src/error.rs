//! Typed, recoverable errors mapped to stable API error codes.
//!
//! Every variant carries a *stable* string code that never changes across releases,
//! so clients and tests can rely on it regardless of task-scheduling order.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

/// A recoverable application error. The domain layer never panics; it returns
/// these instead of calling `unwrap()` / `expect()`.
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("longitude out of WGS84 range [-180, 180]: {0}")]
    InvalidLongitude(f64),

    #[error("latitude out of WGS84 range [-90, 90]: {0}")]
    InvalidLatitude(f64),

    #[error("timestamp is not valid RFC 3339: {0}")]
    InvalidTimestamp(String),

    #[error("required field is missing or empty: {0}")]
    MissingField(&'static str),

    #[error("report not found: {0}")]
    ReportNotFound(String),

    #[error("incident not found: {0}")]
    IncidentNotFound(String),

    #[error("no correlation path from report {0} to its incident anchor")]
    NoExplanationPath(String),

    #[error("incident {0} is not active and cannot be split")]
    IncidentNotActive(String),

    #[error("split groups must exactly partition the incident's active members: {0}")]
    InvalidPartition(String),

    #[error("merge request is invalid: {0}")]
    InvalidMerge(String),

    #[error("merge is blocked by split protection: {0}")]
    MergeProtected(String),

    #[error("database error")]
    Database(#[from] sqlx::Error),

    #[error("migration error")]
    Migration(#[from] sqlx::migrate::MigrateError),

    #[error("io error")]
    Io(#[from] std::io::Error),

    #[error("internal error: {0}")]
    Internal(String),
}

impl AppError {
    /// The stable, machine-readable error code. Never reorder or rename these.
    pub fn code(&self) -> &'static str {
        match self {
            AppError::InvalidLongitude(_) => "VALIDATION_INVALID_LONGITUDE",
            AppError::InvalidLatitude(_) => "VALIDATION_INVALID_LATITUDE",
            AppError::InvalidTimestamp(_) => "VALIDATION_INVALID_TIMESTAMP",
            AppError::MissingField(_) => "VALIDATION_MISSING_FIELD",
            AppError::ReportNotFound(_) => "NOT_FOUND_REPORT",
            AppError::IncidentNotFound(_) => "NOT_FOUND_INCIDENT",
            AppError::NoExplanationPath(_) => "NOT_FOUND_EXPLANATION_PATH",
            AppError::IncidentNotActive(_) => "CONFLICT_INCIDENT_NOT_ACTIVE",
            AppError::InvalidPartition(_) => "VALIDATION_INVALID_PARTITION",
            AppError::InvalidMerge(_) => "VALIDATION_INVALID_MERGE",
            AppError::MergeProtected(_) => "CONFLICT_MERGE_PROTECTED",
            AppError::Database(_) => "INTERNAL_DATABASE",
            AppError::Migration(_) => "INTERNAL_MIGRATION",
            AppError::Io(_) => "INTERNAL_IO",
            AppError::Internal(_) => "INTERNAL",
        }
    }

    /// The HTTP status carrying this error. Deterministic per variant.
    pub fn status(&self) -> StatusCode {
        match self {
            AppError::InvalidLongitude(_)
            | AppError::InvalidLatitude(_)
            | AppError::InvalidTimestamp(_)
            | AppError::InvalidPartition(_)
            | AppError::InvalidMerge(_)
            | AppError::MissingField(_) => StatusCode::UNPROCESSABLE_ENTITY,
            AppError::ReportNotFound(_)
            | AppError::IncidentNotFound(_)
            | AppError::NoExplanationPath(_) => StatusCode::NOT_FOUND,
            AppError::IncidentNotActive(_) | AppError::MergeProtected(_) => StatusCode::CONFLICT,
            AppError::Database(_)
            | AppError::Migration(_)
            | AppError::Io(_)
            | AppError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

/// Wire representation of an error response body.
#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub code: &'static str,
    pub message: String,
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        // Log server-side faults with detail; return a stable, terse body to the client.
        if self.status().is_server_error() {
            tracing::error!(error = %self, code = self.code(), "request failed");
        }
        let body = ErrorBody {
            code: self.code(),
            message: self.to_string(),
        };
        (self.status(), Json(body)).into_response()
    }
}

pub type AppResult<T> = Result<T, AppError>;
