use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;
use serde_json::json;

use crate::domain::DomainError;

/// Stable, machine-readable error codes. These strings are part of the API
/// contract and must not change without a version bump.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    ValidationError,
    InvalidCoordinates,
    InvalidTime,
    ReportNotFound,
    IncidentNotFound,
    ReportAlreadyOwned,
    CorrelationBlocked,
    NotLinked,
    IdempotencyConflict,
    MergeBlockedBySplit,
    InternalError,
}

impl ErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorCode::ValidationError => "VALIDATION_ERROR",
            ErrorCode::InvalidCoordinates => "INVALID_COORDINATES",
            ErrorCode::InvalidTime => "INVALID_TIME",
            ErrorCode::ReportNotFound => "REPORT_NOT_FOUND",
            ErrorCode::IncidentNotFound => "INCIDENT_NOT_FOUND",
            ErrorCode::ReportAlreadyOwned => "REPORT_ALREADY_OWNED",
            ErrorCode::CorrelationBlocked => "CORRELATION_BLOCKED",
            ErrorCode::NotLinked => "NOT_LINKED",
            ErrorCode::IdempotencyConflict => "IDEMPOTENCY_CONFLICT",
            ErrorCode::MergeBlockedBySplit => "MERGE_BLOCKED_BY_SPLIT",
            ErrorCode::InternalError => "INTERNAL_ERROR",
        }
    }

    pub fn status(self) -> StatusCode {
        match self {
            ErrorCode::ValidationError | ErrorCode::InvalidCoordinates | ErrorCode::InvalidTime => {
                StatusCode::BAD_REQUEST
            }
            ErrorCode::ReportNotFound | ErrorCode::IncidentNotFound => StatusCode::NOT_FOUND,
            ErrorCode::ReportAlreadyOwned
            | ErrorCode::CorrelationBlocked
            | ErrorCode::NotLinked
            | ErrorCode::IdempotencyConflict
            | ErrorCode::MergeBlockedBySplit => StatusCode::CONFLICT,
            ErrorCode::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

#[derive(Debug)]
pub struct AppError {
    pub code: ErrorCode,
    pub message: String,
    pub details: Option<serde_json::Value>,
}

impl AppError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = Some(details);
        self
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InternalError, message)
    }
}

impl std::fmt::Display for AppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code.as_str(), self.message)
    }
}

impl std::error::Error for AppError {}

impl From<DomainError> for AppError {
    fn from(err: DomainError) -> Self {
        match err {
            DomainError::InvalidLongitude(v) => AppError::new(
                ErrorCode::InvalidCoordinates,
                format!("longitude {v} is outside [-180, 180]"),
            )
            .with_details(json!({ "field": "longitude", "value": v })),
            DomainError::InvalidLatitude(v) => AppError::new(
                ErrorCode::InvalidCoordinates,
                format!("latitude {v} is outside [-90, 90]"),
            )
            .with_details(json!({ "field": "latitude", "value": v })),
            DomainError::CoordinateOrder => AppError::new(
                ErrorCode::InvalidCoordinates,
                "coordinate order must be longitude then latitude (WGS84)",
            ),
            DomainError::InvalidTime(msg) => {
                AppError::new(ErrorCode::InvalidTime, format!("invalid RFC 3339 time: {msg}"))
            }
            DomainError::EmptySource | DomainError::EmptyReportType => {
                AppError::new(ErrorCode::ValidationError, err.to_string())
            }
            DomainError::EmptyIdempotencyKey => {
                AppError::new(ErrorCode::ValidationError, err.to_string())
            }
            DomainError::OutsideTimeWindow {
                diff_seconds,
                window_seconds,
            } => AppError::new(
                ErrorCode::ValidationError,
                format!(
                    "time difference {diff_seconds}s exceeds window of {window_seconds}s"
                ),
            ),
            DomainError::OutsideDistance {
                distance_m,
                threshold_m,
            } => AppError::new(
                ErrorCode::ValidationError,
                format!("distance {distance_m}m exceeds threshold of {threshold_m}m"),
            ),
            DomainError::CorrelationBlocked {
                report_id,
                incident_id,
            } => AppError::new(
                ErrorCode::CorrelationBlocked,
                format!(
                    "report {report_id} is blocked from incident {incident_id} by a prior manual split"
                ),
            )
            .with_details(json!({ "report_id": report_id, "incident_id": incident_id })),
            DomainError::ReportAlreadyOwned(id) => AppError::new(
                ErrorCode::ReportAlreadyOwned,
                format!("report {id} already has an active incident ownership"),
            )
            .with_details(json!({ "report_id": id })),
            DomainError::ReportNotFound(id) => {
                AppError::new(ErrorCode::ReportNotFound, format!("report {id} not found"))
            }
            DomainError::IncidentNotFound(id) => {
                AppError::new(ErrorCode::IncidentNotFound, format!("incident {id} not found"))
            }
            DomainError::RuleNotFound(v) => AppError::new(
                ErrorCode::InternalError,
                format!("active correlation rule {v} not found"),
            ),
            DomainError::NotLinked {
                report_id,
                incident_id,
            } => AppError::new(
                ErrorCode::NotLinked,
                format!("report {report_id} is not linked to incident {incident_id}"),
            )
            .with_details(json!({ "report_id": report_id, "incident_id": incident_id })),
            DomainError::EmptyIncident => {
                AppError::new(ErrorCode::ValidationError, "an incident must contain at least one report")
            }
        }
    }
}

impl From<sqlx::Error> for AppError {
    fn from(err: sqlx::Error) -> Self {
        // Map the unique-constraint violation on the single-active-ownership
        // index to a stable conflict code instead of a 500.
        if let sqlx::Error::Database(db_err) = &err {
            let message = db_err.message().to_string();
            if message.contains("idx_incident_reports_one_active")
                || message.contains("UNIQUE") && message.contains("incident_reports")
            {
                return AppError::new(
                    ErrorCode::ReportAlreadyOwned,
                    "report already has an active incident ownership",
                );
            }
            if message.contains("reports.idempotency_key")
                || message.contains("UNIQUE") && message.contains("reports")
            {
                return AppError::new(
                    ErrorCode::IdempotencyConflict,
                    "a report with this idempotency key already exists",
                );
            }
        }
        tracing::error!(?err, "database error");
        AppError::internal("a database error occurred")
    }
}

#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub error: ErrorPayload,
}

#[derive(Debug, Serialize)]
pub struct ErrorPayload {
    pub code: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let body = ErrorBody {
            error: ErrorPayload {
                code: self.code.as_str(),
                message: self.message,
                details: self.details,
            },
        };
        (self.code.status(), Json(body)).into_response()
    }
}

pub type AppResult<T> = Result<T, AppError>;
