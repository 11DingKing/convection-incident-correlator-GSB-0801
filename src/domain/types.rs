use chrono::{DateTime, FixedOffset, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::error::{DomainError, DomainResult};
use super::geo::Coordinates;

/// A validated, normalized WGS84 coordinate pair (longitude first).
pub use super::geo::Coordinates as Wgs84;

/// Parse an RFC 3339 timestamp and normalize to UTC. Accepts any offset so
/// cross-midnight local times (e.g. 23:50 +08:00 and 00:20 +08:00 the next
/// day) are compared correctly as instants.
pub fn parse_rfc3339(input: &str) -> DomainResult<DateTime<Utc>> {
    let input = input.trim();
    if input.is_empty() {
        return Err(DomainError::InvalidTime("empty timestamp".to_string()));
    }
    let parsed: DateTime<FixedOffset> =
        DateTime::parse_from_rfc3339(input).map_err(|e| DomainError::InvalidTime(e.to_string()))?;
    Ok(parsed.with_timezone(&Utc))
}

/// Format a UTC timestamp as RFC 3339 with a `Z` suffix.
pub fn format_rfc3339_utc(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// A versioned correlation rule. Every decision records the rule version that
/// was active when the decision was made.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CorrelationRule {
    pub version: String,
    pub time_window_seconds: i64,
    pub distance_threshold_m: f64,
    pub description: String,
    pub active: bool,
}

impl CorrelationRule {
    /// Inclusive time-window check: a difference *equal* to the window is
    /// inside. This is required by the specification ("恰好等于阈值时视为可关联").
    pub fn is_time_within(&self, diff_seconds: i64) -> bool {
        diff_seconds.abs() <= self.time_window_seconds
    }

    /// Inclusive distance check: distance *equal* to the threshold is inside.
    pub fn is_distance_within(&self, distance_m: f64) -> bool {
        distance_m <= self.distance_threshold_m
    }
}

/// The action recorded for each correlation decision. Kept as a string enum in
/// the database but represented strongly in the domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionAction {
    AutoLinked,
    ManualLinked,
    ManualSplit,
    IncidentSplit,
    IncidentMerged,
    RejectedTime,
    RejectedDistance,
    BlockedSplit,
    NoCandidate,
    CreatedIncident,
}

impl DecisionAction {
    pub fn as_str(self) -> &'static str {
        match self {
            DecisionAction::AutoLinked => "auto_linked",
            DecisionAction::ManualLinked => "manual_linked",
            DecisionAction::ManualSplit => "manual_split",
            DecisionAction::IncidentSplit => "incident_split",
            DecisionAction::IncidentMerged => "incident_merged",
            DecisionAction::RejectedTime => "rejected_time",
            DecisionAction::RejectedDistance => "rejected_distance",
            DecisionAction::BlockedSplit => "blocked_split",
            DecisionAction::NoCandidate => "no_candidate",
            DecisionAction::CreatedIncident => "created_incident",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "auto_linked" => Some(DecisionAction::AutoLinked),
            "manual_linked" => Some(DecisionAction::ManualLinked),
            "manual_split" => Some(DecisionAction::ManualSplit),
            "incident_split" => Some(DecisionAction::IncidentSplit),
            "incident_merged" => Some(DecisionAction::IncidentMerged),
            "rejected_time" => Some(DecisionAction::RejectedTime),
            "rejected_distance" => Some(DecisionAction::RejectedDistance),
            "blocked_split" => Some(DecisionAction::BlockedSplit),
            "no_candidate" => Some(DecisionAction::NoCandidate),
            "created_incident" => Some(DecisionAction::CreatedIncident),
            _ => None,
        }
    }
}

impl std::str::FromStr for DecisionAction {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        DecisionAction::parse(s).ok_or(())
    }
}

/// Incoming report data before it has been persisted and assigned an ID.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewReport {
    #[serde(default)]
    pub code: Option<String>,
    pub source: String,
    pub incident_time: String,
    pub longitude: f64,
    pub latitude: f64,
    pub report_type: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub raw_payload: Option<serde_json::Value>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

impl NewReport {
    /// Validate and normalize the incoming report into a domain object.
    pub fn validate(self) -> DomainResult<Report> {
        if self.source.trim().is_empty() {
            return Err(DomainError::EmptySource);
        }
        if self.report_type.trim().is_empty() {
            return Err(DomainError::EmptyReportType);
        }
        if let Some(ref key) = self.idempotency_key {
            if key.trim().is_empty() {
                return Err(DomainError::EmptyIdempotencyKey);
            }
        }
        if let Some(ref code) = self.code {
            if code.trim().is_empty() {
                return Err(DomainError::EmptySource);
            }
        }
        let coords = Coordinates::new(self.longitude, self.latitude)?;
        let ts = parse_rfc3339(&self.incident_time)?;
        Ok(Report {
            id: Uuid::new_v4(),
            code: self.code,
            source: self.source,
            incident_time: ts,
            coords,
            report_type: self.report_type,
            description: self.description,
            raw_payload: self.raw_payload,
            idempotency_key: self.idempotency_key,
            created_at: Utc::now(),
        })
    }
}

/// A persisted report.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub id: Uuid,
    pub code: Option<String>,
    pub source: String,
    pub incident_time: DateTime<Utc>,
    pub coords: Coordinates,
    pub report_type: String,
    pub description: String,
    pub raw_payload: Option<serde_json::Value>,
    pub idempotency_key: Option<String>,
    pub created_at: DateTime<Utc>,
}

impl Report {
    /// Serialize the report in the wire format (RFC 3339 UTC, flat lng/lat).
    pub fn to_response(&self) -> ReportResponse {
        ReportResponse {
            id: self.id,
            code: self.code.clone(),
            source: self.source.clone(),
            incident_time: format_rfc3339_utc(self.incident_time),
            longitude: self.coords.longitude,
            latitude: self.coords.latitude,
            report_type: self.report_type.clone(),
            description: self.description.clone(),
            raw_payload: self.raw_payload.clone(),
            created_at: format_rfc3339_utc(self.created_at),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ReportResponse {
    pub id: Uuid,
    pub code: Option<String>,
    pub source: String,
    pub incident_time: String,
    pub longitude: f64,
    pub latitude: f64,
    pub report_type: String,
    pub description: String,
    pub raw_payload: Option<serde_json::Value>,
    pub created_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IncidentStatus {
    Active,
    Split,
    Merged,
    Superseded,
}

impl IncidentStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            IncidentStatus::Active => "active",
            IncidentStatus::Split => "split",
            IncidentStatus::Merged => "merged",
            IncidentStatus::Superseded => "superseded",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "active" => Some(IncidentStatus::Active),
            "split" => Some(IncidentStatus::Split),
            "merged" => Some(IncidentStatus::Merged),
            "superseded" => Some(IncidentStatus::Superseded),
            _ => None,
        }
    }
}

impl std::str::FromStr for IncidentStatus {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        IncidentStatus::parse(s).ok_or(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Incident {
    pub id: Uuid,
    pub status: IncidentStatus,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub split_from_incident_id: Option<Uuid>,
}

/// A scored candidate incident for a given report. The ordering fields are the
/// deterministic tie-breakers used when two incidents compete for the same
/// report: smaller distance first, then smaller absolute time difference, then
/// the lexicographically smaller incident id. This guarantees the chosen
/// incident does not depend on task scheduling order.
#[derive(Debug, Clone)]
pub struct Candidate {
    pub incident_id: Uuid,
    pub reference_report_id: Uuid,
    pub distance_m: f64,
    pub time_diff_seconds: i64,
    /// Tie-breaker: earlier incident creation wins.
    pub incident_created_at: DateTime<Utc>,
}

impl Candidate {
    /// Deterministic total ordering. Returns `Ordering::Less` when `self`
    /// should win over `other`.
    pub fn compare(&self, other: &Candidate) -> std::cmp::Ordering {
        self.distance_m
            .partial_cmp(&other.distance_m)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| {
                self.time_diff_seconds
                    .abs()
                    .cmp(&other.time_diff_seconds.abs())
            })
            .then_with(|| self.incident_created_at.cmp(&other.incident_created_at))
            .then_with(|| self.incident_id.cmp(&other.incident_id))
    }
}

/// A persisted audit record of a correlation decision.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CorrelationDecision {
    pub id: Uuid,
    pub report_id: Uuid,
    pub incident_id: Option<Uuid>,
    pub reference_report_id: Option<Uuid>,
    pub action: DecisionAction,
    pub distance_m: Option<f64>,
    pub time_diff_seconds: Option<i64>,
    pub rule_version: Option<String>,
    pub reasoning: String,
    pub idempotency_key: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cross_midnight_rfc3339() {
        let late = parse_rfc3339("2026-08-01T23:50:00+08:00").unwrap();
        let early = parse_rfc3339("2026-08-02T00:20:00+08:00").unwrap();
        let diff = (early - late).num_seconds();
        assert_eq!(diff, 1800, "cross-midnight diff must be 30 minutes");
    }

    #[test]
    fn parses_utc_z() {
        let ts = parse_rfc3339("2026-08-01T15:50:00Z").unwrap();
        assert_eq!(format_rfc3339_utc(ts), "2026-08-01T15:50:00Z");
    }

    #[test]
    fn rejects_empty_time() {
        assert!(matches!(
            parse_rfc3339("   "),
            Err(DomainError::InvalidTime(_))
        ));
    }

    #[test]
    fn boundary_time_is_inside_window() {
        let rule = CorrelationRule {
            version: "1.0.0".into(),
            time_window_seconds: 1800,
            distance_threshold_m: 50_000.0,
            description: String::new(),
            active: true,
        };
        assert!(rule.is_time_within(1800));
        assert!(rule.is_time_within(-1800));
        assert!(!rule.is_time_within(1801));
    }

    #[test]
    fn boundary_distance_is_inside() {
        let rule = CorrelationRule {
            version: "1.0.0".into(),
            time_window_seconds: 1800,
            distance_threshold_m: 50_000.0,
            description: String::new(),
            active: true,
        };
        assert!(rule.is_distance_within(50_000.0));
        assert!(!rule.is_distance_within(50_000.0 + 0.001));
    }

    #[test]
    fn candidate_ordering_is_deterministic() {
        let id_a = Uuid::parse_str("00000000-0000-0000-0000-00000000000a").unwrap();
        let id_b = Uuid::parse_str("00000000-0000-0000-0000-00000000000b").unwrap();
        let now = Utc::now();
        let closer = Candidate {
            incident_id: id_b,
            reference_report_id: Uuid::nil(),
            distance_m: 100.0,
            time_diff_seconds: 100,
            incident_created_at: now,
        };
        let farther = Candidate {
            incident_id: id_a,
            reference_report_id: Uuid::nil(),
            distance_m: 200.0,
            time_diff_seconds: 50,
            incident_created_at: now,
        };
        // Smaller distance wins even if time diff is larger.
        assert_eq!(closer.compare(&farther), std::cmp::Ordering::Less);
    }

    #[test]
    fn rejects_swap_guarded_constructor() {
        // 129.6 is not a valid latitude; the lat-lon constructor should reject
        // it as a coordinate-order error.
        let err = Coordinates::from_lat_lat(129.63, 44.58).unwrap_err();
        assert_eq!(err, DomainError::CoordinateOrder);
        // Correct ordering works.
        let c = Coordinates::from_lat_lat(44.58, 129.63).unwrap();
        assert_eq!(c.longitude, 129.63);
        assert_eq!(c.latitude, 44.58);
    }
}
