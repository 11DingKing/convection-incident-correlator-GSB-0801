use std::sync::Arc;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::db::{self, models::row_to_report};
use crate::domain::correlation::evaluate_candidates;
use crate::domain::{CorrelationDecision, DecisionAction, Incident, Report};
use crate::error::{AppError, AppResult, ErrorCode};

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct DecisionSummary {
    pub report_id: Uuid,
    pub incident_id: Option<Uuid>,
    pub reference_report_id: Option<Uuid>,
    pub action: String,
    pub distance_m: Option<f64>,
    pub time_diff_seconds: Option<i64>,
    pub rule_version: Option<String>,
    pub reasoning: String,
}

impl From<CorrelationDecision> for DecisionSummary {
    fn from(d: CorrelationDecision) -> Self {
        Self {
            report_id: d.report_id,
            incident_id: d.incident_id,
            reference_report_id: d.reference_report_id,
            action: d.action.as_str().to_string(),
            distance_m: d.distance_m,
            time_diff_seconds: d.time_diff_seconds,
            rule_version: d.rule_version,
            reasoning: d.reasoning,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, utoipa::ToSchema)]
pub struct AutoCorrelationReport {
    pub processed: usize,
    pub linked: usize,
    pub created_incidents: usize,
    pub blocked: usize,
    pub decisions: Vec<DecisionSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct LinkResult {
    pub report_id: Uuid,
    pub incident_id: Uuid,
    pub action: String,
    pub decision: DecisionSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SplitResult {
    pub report_id: Uuid,
    pub old_incident_id: Uuid,
    pub new_incident_id: Uuid,
    pub action: String,
    pub decision: DecisionSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SplitIncidentGroup {
    pub reports: Vec<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SplitIncidentResult {
    pub original_incident_id: Uuid,
    pub new_incident_ids: Vec<Uuid>,
    pub action: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct MergeIncidentsResult {
    pub source_incident_ids: Vec<Uuid>,
    pub merged_incident_id: Uuid,
    pub action: String,
}

/// In-memory representation of an incident while auto-correlation is running.
/// As reports are linked, they are appended to the relevant bucket so later
/// reports in the same run can correlate against them.
struct Bucket {
    id: Uuid,
    created_at: chrono::DateTime<Utc>,
    reports: Vec<Report>,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct CandidatePreview {
    pub incident_id: Uuid,
    pub reference_report_id: Uuid,
    pub distance_m: f64,
    pub time_diff_seconds: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct CandidatesReport {
    pub report_id: Uuid,
    pub rule_version: String,
    pub time_window_seconds: i64,
    pub distance_threshold_m: f64,
    pub best_incident_id: Option<Uuid>,
    pub candidates: Vec<CandidatePreview>,
    pub blocked_incident_ids: Vec<Uuid>,
    pub result: String,
}

#[derive(Clone)]
pub struct CorrelationService {
    pool: SqlitePool,
    write_lock: Arc<Mutex<()>>,
}

impl CorrelationService {
    pub fn new(pool: SqlitePool, write_lock: Arc<Mutex<()>>) -> Self {
        Self { pool, write_lock }
    }

    /// Preview candidate incidents for a report without committing any
    /// changes. Returns the ranked list of candidates that fall within both
    /// the time and distance windows, plus blocked incident ids.
    pub async fn preview_candidates(&self, report_id: Uuid) -> AppResult<CandidatesReport> {
        // Read-only transaction for a consistent snapshot.
        let mut tx = self.pool.begin().await?;

        let report = db::get_report_tx(&mut tx, report_id)
            .await?
            .and_then(|r| row_to_report(&r))
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::ReportNotFound,
                    format!("report {report_id} not found"),
                )
            })?;

        let rule_row = db::get_active_rule_tx(&mut tx).await?;
        let rule = match rule_row {
            Some(r) => db::models::row_to_rule(&r),
            None => {
                return Err(AppError::new(
                    ErrorCode::InternalError,
                    "no active correlation rule configured",
                ))
            }
        };

        let incidents = db::list_active_incidents_with_reports(&mut tx).await?;
        let blocked_pairs = db::list_blocked_pairs(&mut tx).await?;
        tx.rollback().await?;

        let incident_refs: Vec<(Uuid, chrono::DateTime<Utc>, Vec<Report>)> = incidents
            .iter()
            .map(|(i, rs)| (i.id, i.created_at, rs.clone()))
            .collect();

        let blocked_incident_ids: Vec<Uuid> = blocked_pairs
            .iter()
            .filter(|(r, _)| *r == report_id)
            .map(|(_, i)| *i)
            .collect();

        let mut candidates = Vec::new();
        for (incident_id, created_at, reports) in &incident_refs {
            if blocked_incident_ids.contains(incident_id) {
                continue;
            }
            for reference in reports {
                let distance_m = crate::domain::haversine_m(report.coords, reference.coords);
                let time_diff_seconds =
                    (report.incident_time - reference.incident_time).num_seconds();
                if rule.is_time_within(time_diff_seconds) && rule.is_distance_within(distance_m) {
                    candidates.push(crate::domain::Candidate {
                        incident_id: *incident_id,
                        reference_report_id: reference.id,
                        distance_m,
                        time_diff_seconds,
                        incident_created_at: *created_at,
                    });
                }
            }
        }

        candidates.sort_by(|a, b| a.compare(b));

        let best = candidates.first().map(|c| c.incident_id);
        let result = if best.is_some() {
            "would_link".to_string()
        } else if !blocked_incident_ids.is_empty() {
            "blocked".to_string()
        } else {
            "would_create_incident".to_string()
        };

        Ok(CandidatesReport {
            report_id,
            rule_version: rule.version,
            time_window_seconds: rule.time_window_seconds,
            distance_threshold_m: rule.distance_threshold_m,
            best_incident_id: best,
            candidates: candidates
                .into_iter()
                .map(|c| CandidatePreview {
                    incident_id: c.incident_id,
                    reference_report_id: c.reference_report_id,
                    distance_m: c.distance_m,
                    time_diff_seconds: c.time_diff_seconds,
                })
                .collect(),
            blocked_incident_ids,
            result,
        })
    }

    /// Run auto-correlation over all unlinked reports. Deterministic: reports
    /// are processed in (incident_time, id) order and candidates are ranked by
    /// (distance, |time_diff|, incident_created_at, incident_id).
    pub async fn run_auto(&self) -> AppResult<AutoCorrelationReport> {
        let _guard = self.write_lock.lock().await;
        let mut tx = self.pool.begin().await?;

        let rule = {
            let row = db::get_active_rule_tx(&mut tx).await?;
            match row {
                Some(r) => db::models::row_to_rule(&r),
                None => {
                    return Err(AppError::new(
                        ErrorCode::InternalError,
                        "no active correlation rule configured",
                    ))
                }
            }
        };

        let incidents = db::list_active_incidents_with_reports(&mut tx).await?;
        let blocked_pairs = db::list_blocked_pairs(&mut tx).await?;
        let unlinked_rows = db::list_unlinked_reports(&mut tx).await?;

        let mut buckets: Vec<Bucket> = incidents
            .into_iter()
            .map(|(inc, reports)| Bucket {
                id: inc.id,
                created_at: inc.created_at,
                reports,
            })
            .collect();

        let unlinked: Vec<Report> = unlinked_rows.iter().filter_map(row_to_report).collect();

        let mut report = AutoCorrelationReport {
            processed: unlinked.len(),
            ..Default::default()
        };

        for rep in &unlinked {
            let incident_refs: Vec<(Uuid, chrono::DateTime<Utc>, Vec<Report>)> = buckets
                .iter()
                .map(|b| (b.id, b.created_at, b.reports.clone()))
                .collect();

            let eval = evaluate_candidates(rep, &incident_refs, &blocked_pairs, &rule);

            match eval.candidate {
                Some(candidate) => {
                    // Link to existing incident.
                    let linkage_id = Uuid::new_v4();
                    db::link_report(
                        &mut tx,
                        linkage_id,
                        candidate.incident_id,
                        rep.id,
                        "auto",
                        None,
                    )
                    .await?;
                    db::touch_incident(&mut tx, candidate.incident_id).await?;

                    let decision = CorrelationDecision {
                        id: Uuid::new_v4(),
                        report_id: rep.id,
                        incident_id: Some(candidate.incident_id),
                        reference_report_id: Some(candidate.reference_report_id),
                        action: DecisionAction::AutoLinked,
                        distance_m: Some(candidate.distance_m),
                        time_diff_seconds: Some(candidate.time_diff_seconds),
                        rule_version: Some(rule.version.clone()),
                        reasoning: eval.reason,
                        idempotency_key: None,
                        created_at: Utc::now(),
                    };
                    db::insert_decision(&mut tx, &decision).await?;
                    report.linked += 1;
                    report.decisions.push(DecisionSummary::from(decision));

                    // Append to the in-memory bucket so later reports in this
                    // run can correlate against this newly linked report.
                    if let Some(b) = buckets.iter_mut().find(|b| b.id == candidate.incident_id) {
                        b.reports.push(rep.clone());
                    }
                }
                None => {
                    if eval.action == DecisionAction::BlockedSplit {
                        report.blocked += 1;
                    }
                    // Create a new incident for this report.
                    let new_id = Uuid::new_v4();
                    db::create_incident(&mut tx, new_id).await?;
                    let linkage_id = Uuid::new_v4();
                    db::link_report(&mut tx, linkage_id, new_id, rep.id, "auto", None).await?;

                    let decision = CorrelationDecision {
                        id: Uuid::new_v4(),
                        report_id: rep.id,
                        incident_id: Some(new_id),
                        reference_report_id: None,
                        action: if eval.action == DecisionAction::BlockedSplit {
                            DecisionAction::BlockedSplit
                        } else {
                            DecisionAction::CreatedIncident
                        },
                        distance_m: None,
                        time_diff_seconds: None,
                        rule_version: Some(rule.version.clone()),
                        reasoning: eval.reason,
                        idempotency_key: None,
                        created_at: Utc::now(),
                    };
                    db::insert_decision(&mut tx, &decision).await?;
                    report.created_incidents += 1;
                    report.decisions.push(DecisionSummary::from(decision));

                    buckets.push(Bucket {
                        id: new_id,
                        created_at: Utc::now(),
                        reports: vec![rep.clone()],
                    });
                }
            }
        }

        tx.commit().await?;
        Ok(report)
    }

    /// Manually link a report to an incident. The report must not be actively
    /// owned by a *different* incident. Manual linking is permitted even if a
    /// prior split blocked auto-merging for that pair, since this is a
    /// deliberate operator action.
    pub async fn manual_link(
        &self,
        report_id: Uuid,
        incident_id: Uuid,
        idempotency_key: Option<&str>,
        request_fingerprint: &str,
    ) -> AppResult<LinkResult> {
        let _guard = self.write_lock.lock().await;

        if let Some(key) = idempotency_key {
            if let Some(existing) = db::get_idempotency_record(&self.pool, key).await? {
                return replay_or_conflict(&existing, request_fingerprint);
            }
        }

        let mut tx = self.pool.begin().await?;

        if let Some(key) = idempotency_key {
            if let Some(existing) = db::get_idempotency_record_tx(&mut tx, key).await? {
                return replay_or_conflict(&existing, request_fingerprint);
            }
        }

        let report = db::get_report_tx(&mut tx, report_id)
            .await?
            .and_then(|r| row_to_report(&r))
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::ReportNotFound,
                    format!("report {report_id} not found"),
                )
            })?;
        let incident = db::get_incident_tx(&mut tx, incident_id)
            .await?
            .and_then(|r| db::models::row_to_incident(&r))
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::IncidentNotFound,
                    format!("incident {incident_id} not found"),
                )
            })?;

        let active = db::get_active_linkage_tx(&mut tx, report_id).await?;
        if let Some(link) = &active {
            let current_incident = Uuid::parse_str(&link.incident_id)
                .map_err(|_| AppError::internal("stored incident id is not a valid UUID"))?;
            if current_incident != incident_id {
                return Err(AppError::new(
                    ErrorCode::ReportAlreadyOwned,
                    format!(
                        "report {report_id} is already linked to incident {current_incident}; split it first"
                    ),
                )
                .with_details(serde_json::json!({
                    "report_id": report_id,
                    "current_incident_id": current_incident,
                })));
            }
            // Already linked to the same incident: idempotent success.
            let rule_row = db::get_active_rule_tx(&mut tx).await?;
            let rule = match rule_row {
                Some(r) => db::models::row_to_rule(&r),
                None => {
                    return Err(AppError::new(
                        ErrorCode::InternalError,
                        "no active correlation rule configured",
                    ))
                }
            };
            let decision = CorrelationDecision {
                id: Uuid::new_v4(),
                report_id,
                incident_id: Some(incident_id),
                reference_report_id: None,
                action: DecisionAction::ManualLinked,
                distance_m: None,
                time_diff_seconds: None,
                rule_version: Some(rule.version),
                reasoning: format!(
                    "Report {report_id} is already linked to incident {incident_id}; no change."
                ),
                idempotency_key: idempotency_key.map(|s| s.to_string()),
                created_at: Utc::now(),
            };
            db::insert_decision(&mut tx, &decision).await?;
            db::touch_incident(&mut tx, incident_id).await?;
            tx.commit().await?;
            return Ok(LinkResult {
                report_id,
                incident_id,
                action: "already_linked".to_string(),
                decision: DecisionSummary::from(decision),
            });
        }

        let rule_row = db::get_active_rule_tx(&mut tx).await?;
        let rule = match rule_row {
            Some(r) => db::models::row_to_rule(&r),
            None => {
                return Err(AppError::new(
                    ErrorCode::InternalError,
                    "no active correlation rule configured",
                ))
            }
        };

        // Find the best reference report in the target incident for the audit
        // trail (closest distance, deterministic). This is evidence only; the
        // operator may manually link even outside the thresholds.
        let reference = find_best_reference(&report, &incident, &mut tx).await?;
        let (distance_m, time_diff_seconds) = match reference.as_ref() {
            Some((rep, _)) => {
                let d = crate::domain::haversine_m(report.coords, rep.coords);
                let t = (report.incident_time - rep.incident_time).num_seconds();
                (Some(d), Some(t))
            }
            None => (None, None),
        };

        let linkage_id = Uuid::new_v4();
        db::link_report(
            &mut tx,
            linkage_id,
            incident_id,
            report_id,
            "manual",
            idempotency_key,
        )
        .await?;
        db::touch_incident(&mut tx, incident_id).await?;

        let reasoning = match reference.as_ref() {
            Some((rep, _)) => format!(
                "Manual link of report {report_id} to incident {incident_id} (reference report {}, {:.1}m, {}s).",
                rep.id,
                distance_m.unwrap_or_default(),
                time_diff_seconds.unwrap_or_default()
            ),
            None => format!(
                "Manual link of report {report_id} to incident {incident_id} (incident had no other reports)."
            ),
        };

        let decision = CorrelationDecision {
            id: Uuid::new_v4(),
            report_id,
            incident_id: Some(incident_id),
            reference_report_id: reference.as_ref().map(|(r, _)| r.id),
            action: DecisionAction::ManualLinked,
            distance_m,
            time_diff_seconds,
            rule_version: Some(rule.version),
            reasoning,
            idempotency_key: idempotency_key.map(|s| s.to_string()),
            created_at: Utc::now(),
        };
        db::insert_decision(&mut tx, &decision).await?;

        let result = LinkResult {
            report_id,
            incident_id,
            action: "linked".to_string(),
            decision: DecisionSummary::from(decision.clone()),
        };

        if let Some(key) = idempotency_key {
            let body = serde_json::to_string(&result).unwrap_or_else(|_| "{}".to_string());
            db::insert_idempotency_record(&mut tx, key, request_fingerprint, 200, &body).await?;
        }

        tx.commit().await?;
        Ok(result)
    }

    /// Manually split a report from an incident. A new incident is created for
    /// the split-off report, and a `manual_split` decision is recorded that
    /// blocks future auto-correlation from merging the pair back together.
    pub async fn manual_split(
        &self,
        report_id: Uuid,
        incident_id: Uuid,
        idempotency_key: Option<&str>,
        request_fingerprint: &str,
    ) -> AppResult<SplitResult> {
        let _guard = self.write_lock.lock().await;

        if let Some(key) = idempotency_key {
            if let Some(existing) = db::get_idempotency_record(&self.pool, key).await? {
                return replay_or_conflict(&existing, request_fingerprint);
            }
        }

        let mut tx = self.pool.begin().await?;

        if let Some(key) = idempotency_key {
            if let Some(existing) = db::get_idempotency_record_tx(&mut tx, key).await? {
                return replay_or_conflict(&existing, request_fingerprint);
            }
        }

        let _report = db::get_report_tx(&mut tx, report_id)
            .await?
            .and_then(|r| row_to_report(&r))
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::ReportNotFound,
                    format!("report {report_id} not found"),
                )
            })?;
        let _incident = db::get_incident_tx(&mut tx, incident_id)
            .await?
            .and_then(|r| db::models::row_to_incident(&r))
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::IncidentNotFound,
                    format!("incident {incident_id} not found"),
                )
            })?;

        let active = db::get_active_linkage_tx(&mut tx, report_id).await?;
        match active {
            Some(link) => {
                let current = Uuid::parse_str(&link.incident_id)
                    .map_err(|_| AppError::internal("stored incident id is not a valid UUID"))?;
                if current != incident_id {
                    return Err(AppError::new(
                        ErrorCode::NotLinked,
                        format!(
                            "report {report_id} is not linked to incident {incident_id} (active link is to {current})"
                        ),
                    )
                    .with_details(serde_json::json!({
                        "report_id": report_id,
                        "requested_incident_id": incident_id,
                        "active_incident_id": current,
                    })));
                }
            }
            None => {
                return Err(AppError::new(
                    ErrorCode::NotLinked,
                    format!("report {report_id} is not actively linked to any incident"),
                )
                .with_details(serde_json::json!({ "report_id": report_id })));
            }
        }

        let rule_row = db::get_active_rule_tx(&mut tx).await?;
        let rule = match rule_row {
            Some(r) => db::models::row_to_rule(&r),
            None => {
                return Err(AppError::new(
                    ErrorCode::InternalError,
                    "no active correlation rule configured",
                ))
            }
        };

        let updated = db::deactivate_linkage(&mut tx, report_id, "manual_split").await?;
        if updated == 0 {
            return Err(AppError::new(
                ErrorCode::NotLinked,
                format!("report {report_id} had no active linkage to deactivate"),
            ));
        }

        let new_incident_id = Uuid::new_v4();
        db::create_incident(&mut tx, new_incident_id).await?;
        let linkage_id = Uuid::new_v4();
        db::link_report(
            &mut tx,
            linkage_id,
            new_incident_id,
            report_id,
            "manual",
            idempotency_key,
        )
        .await?;

        let decision = CorrelationDecision {
            id: Uuid::new_v4(),
            report_id,
            incident_id: Some(incident_id),
            reference_report_id: None,
            action: DecisionAction::ManualSplit,
            distance_m: None,
            time_diff_seconds: None,
            rule_version: Some(rule.version),
            reasoning: format!(
                "Manual split of report {report_id} from incident {incident_id}; new incident {new_incident_id} created. Auto re-merge is blocked for this pair."
            ),
            idempotency_key: idempotency_key.map(|s| s.to_string()),
            created_at: Utc::now(),
        };
        db::insert_decision(&mut tx, &decision).await?;

        let result = SplitResult {
            report_id,
            old_incident_id: incident_id,
            new_incident_id,
            action: "split".to_string(),
            decision: DecisionSummary::from(decision.clone()),
        };

        if let Some(key) = idempotency_key {
            let body = serde_json::to_string(&result).unwrap_or_else(|_| "{}".to_string());
            db::insert_idempotency_record(&mut tx, key, request_fingerprint, 200, &body).await?;
        }

        tx.commit().await?;
        Ok(result)
    }

    /// Split an entire incident into two or more new incidents. Every active
    /// report in the original incident must be assigned to exactly one group;
    /// no report is left without an ownership. The original incident is set to
    /// `superseded`. This operation is idempotent: repeating the same command
    /// with the same idempotency key returns the original new incident IDs.
    pub async fn split_incident(
        &self,
        incident_id: Uuid,
        groups: Vec<Vec<Uuid>>,
        idempotency_key: Option<&str>,
        request_fingerprint: &str,
    ) -> AppResult<SplitIncidentResult> {
        let _guard = self.write_lock.lock().await;

        if let Some(key) = idempotency_key {
            if let Some(existing) = db::get_idempotency_record(&self.pool, key).await? {
                return replay_or_conflict(&existing, request_fingerprint);
            }
        }

        let mut tx = self.pool.begin().await?;

        if let Some(key) = idempotency_key {
            if let Some(existing) = db::get_idempotency_record_tx(&mut tx, key).await? {
                return replay_or_conflict(&existing, request_fingerprint);
            }
        }

        // Validate the incident exists and is active.
        let incident_row = db::get_incident_tx(&mut tx, incident_id)
            .await?
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::IncidentNotFound,
                    format!("incident {incident_id} not found"),
                )
            })?;
        let incident = db::models::row_to_incident(&incident_row)
            .ok_or_else(|| AppError::internal("stored incident could not be parsed"))?;
        if incident.status != crate::domain::IncidentStatus::Active {
            return Err(AppError::new(
                ErrorCode::NotLinked,
                format!(
                    "incident {incident_id} is not active (status: {})",
                    incident.status.as_str()
                ),
            ));
        }

        // Validate at least two groups.
        if groups.len() < 2 {
            return Err(AppError::new(
                ErrorCode::ValidationError,
                "split requires at least two groups",
            ));
        }

        // Load all currently active linkages for this incident.
        let active_linkages = db::list_linkages_for_incident_tx(&mut tx, incident_id).await?;
        let active_report_ids: std::collections::HashSet<Uuid> = active_linkages
            .iter()
            .filter(|l| l.active == 1)
            .filter_map(|l| Uuid::parse_str(&l.report_id).ok())
            .collect();

        if active_report_ids.is_empty() {
            return Err(AppError::new(
                ErrorCode::NotLinked,
                format!("incident {incident_id} has no active reports to split"),
            ));
        }

        // Validate every group is non-empty.
        for (i, group) in groups.iter().enumerate() {
            if group.is_empty() {
                return Err(AppError::new(
                    ErrorCode::ValidationError,
                    format!("group {i} must not be empty"),
                ));
            }
        }

        // Validate groups cover exactly the active reports, with no duplicates
        // and no reports outside the incident.
        let mut assigned = std::collections::HashSet::new();
        for group in &groups {
            for rid in group {
                if !active_report_ids.contains(rid) {
                    return Err(AppError::new(
                        ErrorCode::NotLinked,
                        format!("report {rid} is not actively linked to incident {incident_id}"),
                    ));
                }
                if !assigned.insert(*rid) {
                    return Err(AppError::new(
                        ErrorCode::ValidationError,
                        format!("report {rid} appears in multiple groups"),
                    ));
                }
            }
        }
        if assigned.len() != active_report_ids.len() {
            return Err(AppError::new(
                ErrorCode::ValidationError,
                "groups must cover all active reports in the incident",
            ));
        }

        let rule_row = db::get_active_rule_tx(&mut tx).await?;
        let rule = match rule_row {
            Some(r) => db::models::row_to_rule(&r),
            None => {
                return Err(AppError::new(
                    ErrorCode::InternalError,
                    "no active correlation rule configured",
                ))
            }
        };

        // Deactivate all linkages for the original incident.
        let deactivated =
            db::deactivate_all_linkages_for_incident(&mut tx, incident_id, "incident_split")
                .await?;
        if deactivated == 0 {
            return Err(AppError::new(
                ErrorCode::NotLinked,
                "no active linkages found to split",
            ));
        }

        // Create new incidents and link reports. Each new incident records the
        // original as its split parent so future merges can detect siblings.
        let mut new_incident_ids = Vec::with_capacity(groups.len());
        for group in &groups {
            let new_id = Uuid::new_v4();
            db::create_incident_from_split(&mut tx, new_id, Some(incident_id)).await?;
            for rid in group {
                let linkage_id = Uuid::new_v4();
                db::link_report(&mut tx, linkage_id, new_id, *rid, "manual", idempotency_key)
                    .await?;
            }
            new_incident_ids.push(new_id);
        }

        // Supersede the original incident.
        db::set_incident_status(&mut tx, incident_id, "superseded").await?;

        // Record a decision for each report.
        for (group_idx, group) in groups.iter().enumerate() {
            let new_inc_id = new_incident_ids[group_idx];
            for rid in group {
                let decision = CorrelationDecision {
                    id: Uuid::new_v4(),
                    report_id: *rid,
                    incident_id: Some(new_inc_id),
                    reference_report_id: None,
                    action: DecisionAction::IncidentSplit,
                    distance_m: None,
                    time_diff_seconds: None,
                    rule_version: Some(rule.version.clone()),
                    reasoning: format!(
                        "Incident {incident_id} split into {} new incidents; report {rid} assigned to new incident {new_inc_id} (group {}).",
                        new_incident_ids.len(),
                        group_idx + 1
                    ),
                    idempotency_key: idempotency_key.map(|s| s.to_string()),
                    created_at: Utc::now(),
                };
                db::insert_decision(&mut tx, &decision).await?;
            }
        }

        let result = SplitIncidentResult {
            original_incident_id: incident_id,
            new_incident_ids,
            action: "split".to_string(),
        };

        if let Some(key) = idempotency_key {
            let body = serde_json::to_string(&result).unwrap_or_else(|_| "{}".to_string());
            db::insert_idempotency_record(&mut tx, key, request_fingerprint, 200, &body).await?;
        }

        tx.commit().await?;
        Ok(result)
    }

    /// Merge two active incidents into a new incident. Both source incidents
    /// are set to `superseded` and all their active reports are moved to the
    /// new incident. If both incidents are "split siblings" (they share the
    /// same non-null `split_from_incident_id`), the merge is rejected with
    /// `MERGE_BLOCKED_BY_SPLIT`. This operation is idempotent via the command
    /// ID; error responses are also replayed so out-of-order submission yields
    /// the same result.
    pub async fn merge_incidents(
        &self,
        incident_a: Uuid,
        incident_b: Uuid,
        command_id: Option<&str>,
        request_fingerprint: &str,
    ) -> AppResult<MergeIncidentsResult> {
        let _guard = self.write_lock.lock().await;

        if let Some(key) = command_id {
            if let Some(existing) = db::get_idempotency_record(&self.pool, key).await? {
                return replay_or_conflict(&existing, request_fingerprint);
            }
        }

        let mut tx = self.pool.begin().await?;

        if let Some(key) = command_id {
            if let Some(existing) = db::get_idempotency_record_tx(&mut tx, key).await? {
                return replay_or_conflict(&existing, request_fingerprint);
            }
        }

        if incident_a == incident_b {
            return Err(AppError::new(
                ErrorCode::ValidationError,
                "cannot merge an incident with itself",
            ));
        }

        // Load both incidents.
        let row_a = db::get_incident_tx(&mut tx, incident_a)
            .await?
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::IncidentNotFound,
                    format!("incident {incident_a} not found"),
                )
            })?;
        let inc_a = db::models::row_to_incident(&row_a)
            .ok_or_else(|| AppError::internal("stored incident could not be parsed"))?;
        let row_b = db::get_incident_tx(&mut tx, incident_b)
            .await?
            .ok_or_else(|| {
                AppError::new(
                    ErrorCode::IncidentNotFound,
                    format!("incident {incident_b} not found"),
                )
            })?;
        let inc_b = db::models::row_to_incident(&row_b)
            .ok_or_else(|| AppError::internal("stored incident could not be parsed"))?;

        if inc_a.status != crate::domain::IncidentStatus::Active {
            return Err(AppError::new(
                ErrorCode::NotLinked,
                format!(
                    "incident {incident_a} is not active (status: {})",
                    inc_a.status.as_str()
                ),
            ));
        }
        if inc_b.status != crate::domain::IncidentStatus::Active {
            return Err(AppError::new(
                ErrorCode::NotLinked,
                format!(
                    "incident {incident_b} is not active (status: {})",
                    inc_b.status.as_str()
                ),
            ));
        }

        // Split-sibling protection: if both incidents originated from the same
        // split, merging them is blocked.
        if let (Some(parent_a), Some(parent_b)) =
            (inc_a.split_from_incident_id, inc_b.split_from_incident_id)
        {
            if parent_a == parent_b {
                let err = AppError::new(
                    ErrorCode::MergeBlockedBySplit,
                    format!(
                        "merge blocked: incidents {incident_a} and {incident_b} were created from the same split ({parent_a}); re-merging split siblings is not allowed"
                    ),
                )
                .with_details(serde_json::json!({
                    "incident_a": incident_a,
                    "incident_b": incident_b,
                    "split_from_incident_id": parent_a,
                }));

                // Store the error response for idempotent replay.
                if let Some(key) = command_id {
                    let error_body = serde_json::json!({
                        "error": {
                            "code": err.code.as_str(),
                            "message": err.message,
                            "details": err.details,
                        }
                    });
                    let body =
                        serde_json::to_string(&error_body).unwrap_or_else(|_| "{}".to_string());
                    db::insert_idempotency_record(&mut tx, key, request_fingerprint, 409, &body)
                        .await?;
                    tx.commit().await?;
                }
                return Err(err);
            }
        }

        // Load active reports from both incidents.
        let linkages_a = db::list_linkages_for_incident_tx(&mut tx, incident_a).await?;
        let linkages_b = db::list_linkages_for_incident_tx(&mut tx, incident_b).await?;
        let report_ids_a: Vec<Uuid> = linkages_a
            .iter()
            .filter(|l| l.active == 1)
            .filter_map(|l| Uuid::parse_str(&l.report_id).ok())
            .collect();
        let report_ids_b: Vec<Uuid> = linkages_b
            .iter()
            .filter(|l| l.active == 1)
            .filter_map(|l| Uuid::parse_str(&l.report_id).ok())
            .collect();

        if report_ids_a.is_empty() || report_ids_b.is_empty() {
            return Err(AppError::new(
                ErrorCode::NotLinked,
                "both incidents must contain at least one active report",
            ));
        }

        let rule_row = db::get_active_rule_tx(&mut tx).await?;
        let rule = match rule_row {
            Some(r) => db::models::row_to_rule(&r),
            None => {
                return Err(AppError::new(
                    ErrorCode::InternalError,
                    "no active correlation rule configured",
                ))
            }
        };

        // Deactivate all linkages in both source incidents.
        db::deactivate_all_linkages_for_incident(&mut tx, incident_a, "incident_merged").await?;
        db::deactivate_all_linkages_for_incident(&mut tx, incident_b, "incident_merged").await?;

        // Create the merged incident. It inherits the split parent only if both
        // sources share one (which is already excluded above), so it has none.
        let merged_id = Uuid::new_v4();
        db::create_incident(&mut tx, merged_id).await?;

        let all_reports: Vec<Uuid> = report_ids_a
            .iter()
            .chain(report_ids_b.iter())
            .copied()
            .collect();
        for rid in &all_reports {
            let linkage_id = Uuid::new_v4();
            db::link_report(&mut tx, linkage_id, merged_id, *rid, "manual", command_id).await?;
        }

        // Supersede both source incidents.
        db::set_incident_status(&mut tx, incident_a, "superseded").await?;
        db::set_incident_status(&mut tx, incident_b, "superseded").await?;

        // Record an audit decision for every report.
        let source_ids = vec![incident_a, incident_b];
        for rid in &all_reports {
            let decision = CorrelationDecision {
                id: Uuid::new_v4(),
                report_id: *rid,
                incident_id: Some(merged_id),
                reference_report_id: None,
                action: DecisionAction::IncidentMerged,
                distance_m: None,
                time_diff_seconds: None,
                rule_version: Some(rule.version.clone()),
                reasoning: format!(
                    "Incidents {} and {} merged into new incident {}; report {} reassigned (command: {}).",
                    incident_a,
                    incident_b,
                    merged_id,
                    rid,
                    command_id.unwrap_or("n/a"),
                ),
                idempotency_key: command_id.map(|s| s.to_string()),
                created_at: Utc::now(),
            };
            db::insert_decision(&mut tx, &decision).await?;
        }

        let result = MergeIncidentsResult {
            source_incident_ids: source_ids,
            merged_incident_id: merged_id,
            action: "merged".to_string(),
        };

        if let Some(key) = command_id {
            let body = serde_json::to_string(&result).unwrap_or_else(|_| "{}".to_string());
            db::insert_idempotency_record(&mut tx, key, request_fingerprint, 200, &body).await?;
        }

        tx.commit().await?;
        Ok(result)
    }
}

/// Find the report inside an incident that is closest to `report` (distance,
/// then |time diff|, then id). Returns the reference report and distance.
async fn find_best_reference(
    report: &Report,
    incident: &Incident,
    tx: &mut sqlx::Transaction<'static, sqlx::Sqlite>,
) -> AppResult<Option<(Report, f64)>> {
    let rows = sqlx::query_as::<_, db::models::ReportRow>(
        r#"SELECT r.* FROM reports r
           JOIN incident_reports ir ON ir.report_id = r.id
           WHERE ir.incident_id = ?1 AND ir.active = 1
           ORDER BY r.incident_time ASC, r.id ASC"#,
    )
    .bind(incident.id.to_string())
    .fetch_all(&mut **tx)
    .await?;

    let mut best: Option<(Report, f64, i64)> = None;
    for row in &rows {
        let rep = match row_to_report(row) {
            Some(r) => r,
            None => continue,
        };
        let d = crate::domain::haversine_m(report.coords, rep.coords);
        let t = (report.incident_time - rep.incident_time)
            .num_seconds()
            .abs();
        let replace = match &best {
            None => true,
            Some((_, bd, bt)) => {
                d < *bd || (d == *bd && t < *bt) || (d == *bd && t == *bt && rep.id < report.id)
            }
        };
        if replace {
            best = Some((rep, d, t));
        }
    }
    Ok(best.map(|(r, d, _)| (r, d)))
}

/// Replay a stored idempotent response or reject a key reused with a different
/// request fingerprint. If the stored response has a non-200 status code, the
/// original error is reconstructed so that blocked merges are replayed as
/// errors.
fn replay_or_conflict<T: serde::de::DeserializeOwned>(
    existing: &db::models::IdempotencyRow,
    request_fingerprint: &str,
) -> AppResult<T> {
    if existing.request_hash != request_fingerprint {
        return Err(AppError::new(
            ErrorCode::IdempotencyConflict,
            "idempotency key was already used with a different request body",
        )
        .with_details(serde_json::json!({
            "idempotency_key": existing.idempotency_key,
        })));
    }
    if existing.status_code != 200 {
        // Reconstruct the stored error.
        let parsed: serde_json::Value =
            serde_json::from_str(&existing.response_body).unwrap_or(serde_json::Value::Null);
        let code_str = parsed
            .get("error")
            .and_then(|e| e.get("code"))
            .and_then(|c| c.as_str())
            .unwrap_or("INTERNAL_ERROR");
        let message = parsed
            .get("error")
            .and_then(|e| e.get("message"))
            .and_then(|m| m.as_str())
            .unwrap_or("replayed error response")
            .to_string();
        let details = parsed.get("error").and_then(|e| e.get("details")).cloned();
        let code = match code_str {
            "MERGE_BLOCKED_BY_SPLIT" => ErrorCode::MergeBlockedBySplit,
            "CORRELATION_BLOCKED" => ErrorCode::CorrelationBlocked,
            "REPORT_ALREADY_OWNED" => ErrorCode::ReportAlreadyOwned,
            "NOT_LINKED" => ErrorCode::NotLinked,
            "VALIDATION_ERROR" => ErrorCode::ValidationError,
            "IDEMPOTENCY_CONFLICT" => ErrorCode::IdempotencyConflict,
            _ => ErrorCode::InternalError,
        };
        let mut err = AppError::new(code, message);
        if let Some(d) = details {
            err = err.with_details(d);
        }
        return Err(err);
    }
    serde_json::from_str(&existing.response_body)
        .map_err(|e| AppError::internal(format!("failed to replay idempotent response: {e}")))
}
