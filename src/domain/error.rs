use thiserror::Error;

/// Errors that originate in the domain layer. These are *recoverable* and must
/// never panic. The API layer maps each variant to a stable error code.
#[derive(Debug, Error, PartialEq)]
pub enum DomainError {
    #[error("longitude {0} is outside the valid range [-180, 180]")]
    InvalidLongitude(f64),

    #[error("latitude {0} is outside the valid range [-90, 90]")]
    InvalidLatitude(f64),

    #[error("coordinate order must be longitude then latitude (WGS84)")]
    CoordinateOrder,

    #[error("invalid RFC 3339 timestamp: {0}")]
    InvalidTime(String),

    #[error("report source must not be empty")]
    EmptySource,

    #[error("report type must not be empty")]
    EmptyReportType,

    #[error("idempotency key must not be empty when provided")]
    EmptyIdempotencyKey,

    #[error("time difference {diff_seconds}s exceeds window of {window_seconds}s")]
    OutsideTimeWindow {
        diff_seconds: i64,
        window_seconds: i64,
    },

    #[error("distance {distance_m}m exceeds threshold of {threshold_m}m")]
    OutsideDistance { distance_m: f64, threshold_m: f64 },

    #[error("report {report_id} is blocked from incident {incident_id} by a prior manual split")]
    CorrelationBlocked {
        report_id: String,
        incident_id: String,
    },

    #[error("report {0} already has an active incident ownership")]
    ReportAlreadyOwned(String),

    #[error("report {0} not found")]
    ReportNotFound(String),

    #[error("incident {0} not found")]
    IncidentNotFound(String),

    #[error("rule version {0} not found")]
    RuleNotFound(String),

    #[error("report {report_id} is not linked to incident {incident_id}")]
    NotLinked {
        report_id: String,
        incident_id: String,
    },

    #[error("an incident must contain at least one report")]
    EmptyIncident,
}

pub type DomainResult<T> = Result<T, DomainError>;
