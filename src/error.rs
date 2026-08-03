use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;

/// 统一错误响应体：{ "error": { "code", "message", "details"? } }
/// code 为稳定错误码，任何调度顺序下同一失败原因返回同一 code。
#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct ErrorBody {
    pub error: ErrorDetail,
}

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct ErrorDetail {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("invalid coordinates: {0}")]
    InvalidCoordinates(String),
    #[error("invalid time: {0}")]
    InvalidTime(String),
    #[error("missing Idempotency-Key header")]
    MissingIdempotencyKey,
    #[error("report not found: {0}")]
    ReportNotFound(String),
    #[error("event not found: {0}")]
    EventNotFound(String),
    #[error("report id already taken: {0}")]
    ReportIdTaken(String),
    #[error("report {report_id} already has an active assignment to event {event_id}")]
    ReportAlreadyAssigned { report_id: String, event_id: String },
    #[error("report {0} has no active assignment")]
    ReportNotInEvent(String),
    #[error("event {0} is not active (open) and cannot accept this operation")]
    EventNotActive(String),
    #[error("invalid split partition: {0}")]
    InvalidSplitPartition(String),
    #[error("merge refused by split protection: events {event_ids:?} share split family {family}")]
    MergeSplitProtected {
        family: String,
        event_ids: Vec<String>,
    },
    #[error("idempotency key {0} was already used with a different payload")]
    IdempotencyConflict(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl AppError {
    /// 稳定错误码，对外契约的一部分，不得随实现细节漂移。
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidRequest(_) => "INVALID_REQUEST",
            Self::InvalidCoordinates(_) => "INVALID_COORDINATES",
            Self::InvalidTime(_) => "INVALID_TIME",
            Self::MissingIdempotencyKey => "MISSING_IDEMPOTENCY_KEY",
            Self::ReportNotFound(_) => "REPORT_NOT_FOUND",
            Self::EventNotFound(_) => "EVENT_NOT_FOUND",
            Self::ReportIdTaken(_) => "REPORT_ID_TAKEN",
            Self::ReportAlreadyAssigned { .. } => "REPORT_ALREADY_ASSIGNED",
            Self::ReportNotInEvent(_) => "REPORT_NOT_IN_EVENT",
            Self::EventNotActive(_) => "EVENT_NOT_ACTIVE",
            Self::InvalidSplitPartition(_) => "INVALID_SPLIT_PARTITION",
            Self::MergeSplitProtected { .. } => "MERGE_SPLIT_PROTECTED",
            Self::IdempotencyConflict(_) => "IDEMPOTENCY_CONFLICT",
            Self::Internal(_) => "INTERNAL_ERROR",
        }
    }

    pub fn status(&self) -> StatusCode {
        match self {
            Self::InvalidRequest(_)
            | Self::InvalidCoordinates(_)
            | Self::InvalidTime(_)
            | Self::InvalidSplitPartition(_)
            | Self::MissingIdempotencyKey => StatusCode::BAD_REQUEST,
            Self::ReportNotFound(_) | Self::EventNotFound(_) => StatusCode::NOT_FOUND,
            Self::ReportIdTaken(_)
            | Self::ReportAlreadyAssigned { .. }
            | Self::ReportNotInEvent(_)
            | Self::EventNotActive(_)
            | Self::MergeSplitProtected { .. }
            | Self::IdempotencyConflict(_) => StatusCode::CONFLICT,
            Self::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn details(&self) -> Option<serde_json::Value> {
        match self {
            Self::ReportAlreadyAssigned {
                report_id,
                event_id,
            } => Some(serde_json::json!({
                "report_id": report_id,
                "event_id": event_id,
            })),
            Self::MergeSplitProtected { family, event_ids } => Some(serde_json::json!({
                "split_family_id": family,
                "event_ids": event_ids,
            })),
            _ => None,
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status = self.status();
        let body = ErrorBody {
            error: ErrorDetail {
                code: self.code().to_string(),
                message: self.to_string(),
                details: self.details(),
            },
        };
        (status, Json(body)).into_response()
    }
}

pub fn internal_err(e: impl std::fmt::Display) -> AppError {
    AppError::Internal(e.to_string())
}
