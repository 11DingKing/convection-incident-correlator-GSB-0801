//! Serde DTOs for the HTTP API.

use serde::{Deserialize, Serialize};

/// Incoming report ingestion payload.
///
/// `command_id` is optional; when provided it makes ingestion idempotent — repeating
/// the same command returns the originally stored response verbatim.
#[derive(Debug, Deserialize)]
pub struct IngestReport {
    /// Optional caller-supplied stable id. If omitted, a UUID is generated.
    #[serde(default)]
    pub id: Option<String>,
    pub source: String,
    pub category: String,
    /// WGS84 longitude (first).
    pub longitude: f64,
    /// WGS84 latitude (second).
    pub latitude: f64,
    /// RFC 3339 timestamp of observation.
    pub observed_at: String,
    #[serde(default)]
    pub command_id: Option<String>,
}

/// A stored report as returned by the API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportView {
    pub id: String,
    pub source: String,
    pub category: String,
    pub longitude: f64,
    pub latitude: f64,
    pub observed_at: String,
    /// The id of the report's currently-active incident, if any.
    pub active_incident_id: Option<String>,
}

/// One candidate correlation for a subject report.
#[derive(Debug, Serialize)]
pub struct Candidate {
    pub report_id: String,
    pub source: String,
    pub category: String,
    pub distance_m: f64,
    pub time_diff_s: i64,
    pub rule_version: &'static str,
    /// True when both thresholds are satisfied (inclusive) and the pair is not manually separated.
    pub correlatable: bool,
    /// True when a manual split has recorded a "must not auto-merge" cut for this pair.
    pub separated: bool,
}

#[derive(Debug, Serialize)]
pub struct CandidatesResponse {
    pub report_id: String,
    pub rule_version: &'static str,
    pub candidates: Vec<Candidate>,
}

/// Result of an auto-correlation pass.
#[derive(Debug, Serialize)]
pub struct CorrelateResponse {
    pub rule_version: &'static str,
    pub active_incident_count: usize,
    pub applied_edges: usize,
}

/// Incident detail: the anchor plus every active member report.
#[derive(Debug, Serialize)]
pub struct IncidentView {
    pub incident_id: String,
    pub kind: String,
    pub status: String,
    pub anchor_report_id: String,
    pub rule_version: String,
    pub members: Vec<ReportView>,
}

/// Manual partition-split request: split an active incident into two or more brand-new
/// active incidents whose report groups exactly partition the original's active members.
/// The original incident transitions to `superseded`. No report may be left unassigned.
#[derive(Debug, Deserialize)]
pub struct SplitRequest {
    pub incident_id: String,
    /// Disjoint groups of report ids that together cover every active member of the incident.
    pub groups: Vec<Vec<String>>,
    /// Required idempotency key; also seeds the deterministic new incident ids.
    pub command_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitResponse {
    pub parent_incident_id: String,
    pub parent_status: String,
    /// The new active incident ids, ordered deterministically (by earliest member, then id).
    pub new_incident_ids: Vec<String>,
    pub rule_version: String,
}

/// Merge two or more active incidents into a single new active incident.
/// Rejected with a stable error if any cross-incident report pair was manually separated
/// (i.e. the incidents came from a split), so split protection cannot be undone by a merge.
#[derive(Debug, Deserialize)]
pub struct MergeRequest {
    /// The active incidents to merge (order-independent).
    pub incident_ids: Vec<String>,
    /// Required idempotency key; also seeds the deterministic new incident id.
    pub command_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeResponse {
    /// The superseded source incidents, sorted for a stable, order-independent response.
    pub source_incident_ids: Vec<String>,
    pub new_incident_id: String,
    pub rule_version: String,
}

/// One audit record: which incident superseded which, under what command and rule.
#[derive(Debug, Serialize)]
pub struct LineageEntry {
    pub parent_incident_id: String,
    pub child_incident_id: String,
    pub command_id: String,
    pub rule_version: String,
    pub created_at: String,
}

/// Audit lineage for an incident: the parents it descended from and the children it was
/// superseded into. Preserves original + new incident ids, rule version and command id.
#[derive(Debug, Serialize)]
pub struct LineageResponse {
    pub incident_id: String,
    pub kind: String,
    pub status: String,
    pub rule_version: String,
    /// Records where this incident is the child (i.e. what it was formed from).
    pub descended_from: Vec<LineageEntry>,
    /// Records where this incident is the parent (i.e. what superseded it).
    pub superseded_into: Vec<LineageEntry>,
}

/// One hop along the explanation path.
#[derive(Debug, Serialize)]
pub struct ExplanationHop {
    pub from_report_id: String,
    pub to_report_id: String,
    pub distance_m: f64,
    pub time_diff_s: i64,
    pub rule_version: String,
}

/// Why a report belongs to its incident: the deterministic correlation path
/// from the report to its incident anchor.
#[derive(Debug, Serialize)]
pub struct ExplanationResponse {
    pub report_id: String,
    pub incident_id: String,
    pub incident_kind: String,
    pub anchor_report_id: String,
    pub hops: Vec<ExplanationHop>,
}
