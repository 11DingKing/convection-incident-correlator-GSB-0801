//! 稳定错误码定义。所有可恢复错误统一使用这些码，保证错误码不随调度顺序漂移。

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    InvalidCoordinate,
    InvalidTime,
    InvalidId,
    MissingField,
    ReportNotFound,
    IncidentNotFound,
    ReportAlreadyExists,
    ReportAlreadyAssigned,
    SplitLockConflict,
    SplitProtectionViolation,
    IdempotencyConflict,
    DatabaseError,
    InternalError,
}

impl ErrorCode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidCoordinate => "INVALID_COORDINATE",
            Self::InvalidTime => "INVALID_TIME",
            Self::InvalidId => "INVALID_ID",
            Self::MissingField => "MISSING_FIELD",
            Self::ReportNotFound => "REPORT_NOT_FOUND",
            Self::IncidentNotFound => "INCIDENT_NOT_FOUND",
            Self::ReportAlreadyExists => "REPORT_ALREADY_EXISTS",
            Self::ReportAlreadyAssigned => "REPORT_ALREADY_ASSIGNED",
            Self::SplitLockConflict => "SPLIT_LOCK_CONFLICT",
            Self::SplitProtectionViolation => "SPLIT_PROTECTION_VIOLATION",
            Self::IdempotencyConflict => "IDEMPOTENCY_CONFLICT",
            Self::DatabaseError => "DATABASE_ERROR",
            Self::InternalError => "INTERNAL_ERROR",
        }
    }

    #[must_use]
    pub const fn http_status(self) -> StatusCode {
        match self {
            Self::InvalidCoordinate | Self::InvalidTime | Self::InvalidId | Self::MissingField => {
                StatusCode::BAD_REQUEST
            }
            Self::ReportNotFound | Self::IncidentNotFound => StatusCode::NOT_FOUND,
            Self::ReportAlreadyExists
            | Self::ReportAlreadyAssigned
            | Self::SplitLockConflict
            | Self::SplitProtectionViolation
            | Self::IdempotencyConflict => StatusCode::CONFLICT,
            Self::DatabaseError | Self::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub error_code: &'static str,
    pub message: String,
}

#[derive(Debug, thiserror::Error)]
pub enum DomainError {
    #[error("{0}")]
    InvalidCoordinate(String),
    #[error("{0}")]
    InvalidTime(String),
    #[error("{0}")]
    InvalidId(String),
    #[error("{0}")]
    MissingField(String),
    #[error("report not found: {0}")]
    ReportNotFound(String),
    #[error("incident not found: {0}")]
    IncidentNotFound(String),
    #[error("report already exists: {0}")]
    ReportAlreadyExists(String),
    #[error("report already assigned to an incident: {0}")]
    ReportAlreadyAssigned(String),
    #[error("report is locked out of incident by prior manual split")]
    SplitLockConflict,
    #[error("incidents cannot be merged: they were produced by the same split (command: {0})")]
    SplitProtectionViolation(String),
    #[error("idempotency key reused with different request body")]
    IdempotencyConflict,
    #[error("database error: {0}")]
    Database(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl DomainError {
    #[must_use]
    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::InvalidCoordinate(_) => ErrorCode::InvalidCoordinate,
            Self::InvalidTime(_) => ErrorCode::InvalidTime,
            Self::InvalidId(_) => ErrorCode::InvalidId,
            Self::MissingField(_) => ErrorCode::MissingField,
            Self::ReportNotFound(_) => ErrorCode::ReportNotFound,
            Self::IncidentNotFound(_) => ErrorCode::IncidentNotFound,
            Self::ReportAlreadyExists(_) => ErrorCode::ReportAlreadyExists,
            Self::ReportAlreadyAssigned(_) => ErrorCode::ReportAlreadyAssigned,
            Self::SplitLockConflict => ErrorCode::SplitLockConflict,
            Self::SplitProtectionViolation(_) => ErrorCode::SplitProtectionViolation,
            Self::IdempotencyConflict => ErrorCode::IdempotencyConflict,
            Self::Database(_) => ErrorCode::DatabaseError,
            Self::Internal(_) => ErrorCode::InternalError,
        }
    }
}

impl IntoResponse for DomainError {
    fn into_response(self) -> Response {
        let code = self.code();
        let body = ErrorBody {
            error_code: code.as_str(),
            message: self.to_string(),
        };
        (code.http_status(), Json(body)).into_response()
    }
}

pub type AppResult<T> = Result<T, DomainError>;

impl From<sqlx::Error> for DomainError {
    fn from(e: sqlx::Error) -> Self {
        match e {
            sqlx::Error::Database(db) if db.is_unique_violation() => {
                let msg = db.message().to_string();
                if msg.contains("uq_correlation_active_report") {
                    Self::ReportAlreadyAssigned("active correlation already exists".to_owned())
                } else if msg.contains("reports.") || msg.contains("PRIMARY") {
                    Self::ReportAlreadyExists("id already exists".to_owned())
                } else {
                    Self::Database(msg)
                }
            }
            other => Self::Database(other.to_string()),
        }
    }
}
