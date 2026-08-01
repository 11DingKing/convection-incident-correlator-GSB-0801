pub mod correlation;
pub mod error;
pub mod geo;
pub mod types;

pub use error::{DomainError, DomainResult};
pub use geo::{haversine_m, Coordinates};
pub use types::{
    format_rfc3339_utc, parse_rfc3339, Candidate, CorrelationDecision, CorrelationRule,
    DecisionAction, Incident, IncidentStatus, NewReport, Report, ReportResponse,
};
