//! Persistence + correlation engine over SQLite.
//!
//! Model
//! * Reports are raw source observations.
//! * Incidents are first-class, with a surrogate id, a `kind` (`auto`/`manual`) and a
//!   `status` (`active`/`superseded`).
//! * Every report has at most one *active* membership (a partial unique index enforces it).
//!
//! Determinism guarantees (independent of task-scheduling order):
//! * An auto incident's id is `auto::{anchor}`, where the anchor is the earliest report
//!   (minimum `observed_ms`, ties by id) in its connected component of correlatable edges.
//! * A manual split's new incident ids are `{command_id}::{k}`, with groups ordered by
//!   (earliest member time, min id); replaying the same `command_id` returns those ids.
//! * All writes are serialized by a single async mutex, and every command is idempotent
//!   through the `commands` ledger.
//!
//! Manual decisions are permanent: reports in a manual incident are *pinned* (excluded
//! from automatic correlation), and cross-group cuts are recorded in `separations`, so an
//! automatic pass can never re-merge what a split separated.

use std::collections::{BTreeMap, BTreeSet};

use chrono::Utc;
use sqlx::sqlite::SqlitePool;
use sqlx::Row;
use tokio::sync::Mutex;

use crate::domain::{metrics, parse_rfc3339, CorrelationMetrics, Position, RULE_VERSION};
use crate::error::{AppError, AppResult};
use crate::models::{
    Candidate, CandidatesResponse, ExplanationHop, ExplanationResponse, IncidentView, IngestReport,
    LineageEntry, LineageResponse, MergeResponse, ReportView, SplitResponse,
};

/// Application state shared across handlers.
#[derive(Clone)]
pub struct Store {
    pool: SqlitePool,
    /// Serializes all write transactions (SQLite is single-writer; this also gives us a
    /// deterministic command order under concurrency).
    write_lock: std::sync::Arc<Mutex<()>>,
}

/// A lightweight row used by the correlation engine.
#[derive(Debug, Clone)]
struct ReportRow {
    id: String,
    source: String,
    category: String,
    longitude: f64,
    latitude: f64,
    observed_at: String,
    observed_ms: i64,
}

impl ReportRow {
    fn position(&self) -> AppResult<Position> {
        Position::new(self.longitude, self.latitude)
    }
}

/// Canonicalize a pair of report ids as (lo, hi) with lo <= hi.
fn canonical(a: &str, b: &str) -> (String, String) {
    if a <= b {
        (a.to_string(), b.to_string())
    } else {
        (b.to_string(), a.to_string())
    }
}

impl Store {
    pub fn new(pool: SqlitePool) -> Self {
        Store {
            pool,
            write_lock: std::sync::Arc::new(Mutex::new(())),
        }
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    // ---- ingestion -------------------------------------------------------

    /// Ingest a report. Idempotent when `command_id` is supplied. A freshly ingested
    /// report starts in its own auto incident. Returns (view, created?).
    pub async fn ingest(&self, input: IngestReport) -> AppResult<(ReportView, bool)> {
        if input.source.trim().is_empty() {
            return Err(AppError::MissingField("source"));
        }
        if input.category.trim().is_empty() {
            return Err(AppError::MissingField("category"));
        }
        // Validate coordinates (this rejects lon/lat inversion) and timestamp up front.
        let _pos = Position::new(input.longitude, input.latitude)?;
        let ts = parse_rfc3339(&input.observed_at)?;
        let observed_ms = ts.timestamp_millis();

        let id = input
            .id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        let _guard = self.write_lock.lock().await;

        if let Some(cmd_id) = input.command_id.as_deref() {
            if let Some(stored) = self.replay_command(cmd_id).await? {
                let view = self.report_view(&stored).await?;
                return Ok((view, false));
            }
        }

        let now = Utc::now().to_rfc3339();
        let incident_id = format!("auto::{id}");
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO reports (id, source, category, longitude, latitude, observed_at, observed_ms, created_at)\n             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .bind(&id)
        .bind(&input.source)
        .bind(&input.category)
        .bind(input.longitude)
        .bind(input.latitude)
        .bind(&input.observed_at)
        .bind(observed_ms)
        .bind(&now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO incidents (id, kind, status, anchor_report_id, rule_version, created_at)\n             VALUES (?1, 'auto', 'active', ?2, ?3, ?4)",
        )
        .bind(&incident_id)
        .bind(&id)
        .bind(RULE_VERSION)
        .bind(&now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO incident_reports (incident_id, report_id, active, rule_version, joined_at)\n             VALUES (?1, ?2, 1, ?3, ?4)",
        )
        .bind(&incident_id)
        .bind(&id)
        .bind(RULE_VERSION)
        .bind(&now)
        .execute(&mut *tx)
        .await?;

        if let Some(cmd_id) = input.command_id.as_deref() {
            self.record_command(&mut tx, cmd_id, "ingest", 201, &id, &now)
                .await?;
        }
        tx.commit().await?;

        let view = self.report_view(&id).await?;
        Ok((view, true))
    }

    // ---- queries ---------------------------------------------------------

    async fn all_reports(&self) -> AppResult<Vec<ReportRow>> {
        let rows = sqlx::query(
            "SELECT id, source, category, longitude, latitude, observed_at, observed_ms\n             FROM reports ORDER BY observed_ms ASC, id ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(row_to_report).collect())
    }

    async fn get_report(&self, id: &str) -> AppResult<ReportRow> {
        let row = sqlx::query(
            "SELECT id, source, category, longitude, latitude, observed_at, observed_ms\n             FROM reports WHERE id = ?1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            Some(r) => Ok(row_to_report(r)),
            None => Err(AppError::ReportNotFound(id.to_string())),
        }
    }

    async fn active_incident_of(&self, report_id: &str) -> AppResult<Option<String>> {
        let row = sqlx::query(
            "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
        )
        .bind(report_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| r.get::<String, _>("incident_id")))
    }

    pub async fn report_view(&self, id: &str) -> AppResult<ReportView> {
        let r = self.get_report(id).await?;
        let active_incident_id = self.active_incident_of(id).await?;
        Ok(ReportView {
            id: r.id,
            source: r.source,
            category: r.category,
            longitude: r.longitude,
            latitude: r.latitude,
            observed_at: r.observed_at,
            active_incident_id,
        })
    }

    async fn report_view_row(&self, r: &ReportRow) -> AppResult<ReportView> {
        let active_incident_id = self.active_incident_of(&r.id).await?;
        Ok(ReportView {
            id: r.id.clone(),
            source: r.source.clone(),
            category: r.category.clone(),
            longitude: r.longitude,
            latitude: r.latitude,
            observed_at: r.observed_at.clone(),
            active_incident_id,
        })
    }

    async fn separated_pairs(&self) -> AppResult<BTreeSet<(String, String)>> {
        let rows = sqlx::query("SELECT report_lo, report_hi FROM separations")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    r.get::<String, _>("report_lo"),
                    r.get::<String, _>("report_hi"),
                )
            })
            .collect())
    }

    async fn pinned_reports(&self) -> AppResult<BTreeSet<String>> {
        let rows = sqlx::query(
            "SELECT ir.report_id AS rid FROM incident_reports ir\n             JOIN incidents i ON i.id = ir.incident_id\n             WHERE ir.active = 1 AND i.kind = 'manual'",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| r.get::<String, _>("rid"))
            .collect())
    }

    /// Candidate correlations for a subject report.
    pub async fn candidates(&self, subject_id: &str) -> AppResult<CandidatesResponse> {
        let subject = self.get_report(subject_id).await?;
        let subject_pos = subject.position()?;
        let reports = self.all_reports().await?;
        let separated = self.separated_pairs().await?;
        let pinned = self.pinned_reports().await?;

        let mut candidates = Vec::new();
        for r in reports.iter().filter(|r| r.id != subject.id) {
            let m = metrics(
                subject_pos,
                subject.observed_ms,
                r.position()?,
                r.observed_ms,
            );
            let pair = canonical(&subject.id, &r.id);
            let is_sep = separated.contains(&pair);
            let either_pinned = pinned.contains(&subject.id) || pinned.contains(&r.id);
            candidates.push(Candidate {
                report_id: r.id.clone(),
                source: r.source.clone(),
                category: r.category.clone(),
                distance_m: m.distance_m,
                time_diff_s: m.time_diff_s,
                rule_version: RULE_VERSION,
                correlatable: m.is_correlatable() && !is_sep && !either_pinned,
                separated: is_sep,
            });
        }
        candidates.sort_by(|a, b| {
            a.distance_m
                .partial_cmp(&b.distance_m)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.report_id.cmp(&b.report_id))
        });

        Ok(CandidatesResponse {
            report_id: subject.id,
            rule_version: RULE_VERSION,
            candidates,
        })
    }

    // ---- correlation engine ---------------------------------------------

    /// Recompute auto incidents among non-pinned reports and rebuild active memberships.
    /// Idempotent and order-independent. Returns (active_incident_count, applied_edges).
    pub async fn correlate(&self, command_id: Option<&str>) -> AppResult<(usize, usize)> {
        let _guard = self.write_lock.lock().await;

        if let Some(cmd_id) = command_id {
            if self.replay_command(cmd_id).await?.is_some() {
                return self.current_counts().await;
            }
        }

        let reports = self.all_reports().await?;
        let separated = self.separated_pairs().await?;
        let pinned = self.pinned_reports().await?;

        // Free reports: everything not pinned inside a manual incident.
        let free: Vec<&ReportRow> = reports.iter().filter(|r| !pinned.contains(&r.id)).collect();

        // Correlatable edges among free reports, excluding manually separated pairs.
        let edges = compute_edges(&free, &separated)?;
        let anchors = compute_anchors(&free, &edges);

        let now = Utc::now().to_rfc3339();
        let mut tx = self.pool.begin().await?;

        // Persist edges (canonical, single-directional, stable).
        for e in &edges {
            sqlx::query(
                "INSERT OR IGNORE INTO correlations (report_lo, report_hi, distance_m, time_diff_s, rule_version, created_at)\n                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )
            .bind(&e.lo)
            .bind(&e.hi)
            .bind(e.metrics.distance_m)
            .bind(e.metrics.time_diff_s)
            .bind(RULE_VERSION)
            .bind(&now)
            .execute(&mut *tx)
            .await?;
        }

        // Rebuild all auto incidents from scratch (manual incidents are left untouched).
        // Deleting cascades to their memberships, so free reports become unassigned, then
        // we reassign them deterministically below.
        sqlx::query("DELETE FROM incidents WHERE kind = 'auto'")
            .execute(&mut *tx)
            .await?;

        // Group free reports by anchor and create one auto incident per component.
        let mut by_anchor: BTreeMap<String, Vec<&ReportRow>> = BTreeMap::new();
        for r in &free {
            let anchor = anchors.get(&r.id).cloned().unwrap_or_else(|| r.id.clone());
            by_anchor.entry(anchor).or_default().push(r);
        }

        for (anchor, members) in &by_anchor {
            let incident_id = format!("auto::{anchor}");
            sqlx::query(
                "INSERT INTO incidents (id, kind, status, anchor_report_id, rule_version, created_at)\n                 VALUES (?1, 'auto', 'active', ?2, ?3, ?4)",
            )
            .bind(&incident_id)
            .bind(anchor)
            .bind(RULE_VERSION)
            .bind(&now)
            .execute(&mut *tx)
            .await?;

            for m in members {
                sqlx::query(
                    "INSERT INTO incident_reports (incident_id, report_id, active, rule_version, joined_at)\n                     VALUES (?1, ?2, 1, ?3, ?4)",
                )
                .bind(&incident_id)
                .bind(&m.id)
                .bind(RULE_VERSION)
                .bind(&now)
                .execute(&mut *tx)
                .await?;
            }
        }

        if let Some(cmd_id) = command_id {
            self.record_command(&mut tx, cmd_id, "correlate", 200, "", &now)
                .await?;
        }
        tx.commit().await?;

        self.current_counts().await
    }

    async fn current_counts(&self) -> AppResult<(usize, usize)> {
        let incidents: i64 = sqlx::query(
            "SELECT COUNT(DISTINCT incident_id) AS c FROM incident_reports WHERE active = 1",
        )
        .fetch_one(&self.pool)
        .await?
        .try_get("c")?;
        let edges: i64 = sqlx::query("SELECT COUNT(*) AS c FROM correlations")
            .fetch_one(&self.pool)
            .await?
            .try_get("c")?;
        Ok((incidents as usize, edges as usize))
    }

    // ---- manual partition split ------------------------------------------

    /// Split an active incident into two or more brand-new active incidents whose report
    /// groups exactly partition its active members. The original transitions to
    /// `superseded`. No report is left unassigned. Idempotent by `command_id`.
    pub async fn split(
        &self,
        incident_id: &str,
        groups: &[Vec<String>],
        command_id: &str,
    ) -> AppResult<SplitResponse> {
        let _guard = self.write_lock.lock().await;

        // Idempotent replay: return the originally created incident ids verbatim.
        if let Some(stored) = self.replay_command(command_id).await? {
            let resp: SplitResponse = serde_json::from_str(&stored)
                .map_err(|e| AppError::Internal(format!("corrupt command record: {e}")))?;
            return Ok(resp);
        }

        // The incident must exist and be active.
        let status: Option<String> = sqlx::query("SELECT status FROM incidents WHERE id = ?1")
            .bind(incident_id)
            .fetch_optional(&self.pool)
            .await?
            .map(|r| r.get::<String, _>("status"));
        match status.as_deref() {
            None => return Err(AppError::IncidentNotFound(incident_id.to_string())),
            Some("active") => {}
            Some(_) => return Err(AppError::IncidentNotActive(incident_id.to_string())),
        }

        // Current active members of the incident.
        let member_rows = sqlx::query(
            "SELECT r.id, r.source, r.category, r.longitude, r.latitude, r.observed_at, r.observed_ms\n             FROM incident_reports ir JOIN reports r ON r.id = ir.report_id\n             WHERE ir.incident_id = ?1 AND ir.active = 1",
        )
        .bind(incident_id)
        .fetch_all(&self.pool)
        .await?;
        let members: Vec<ReportRow> = member_rows.into_iter().map(row_to_report).collect();
        let member_ids: BTreeSet<String> = members.iter().map(|m| m.id.clone()).collect();
        let member_by_id: BTreeMap<String, ReportRow> =
            members.iter().map(|m| (m.id.clone(), m.clone())).collect();

        // Validate the partition.
        validate_partition(groups, &member_ids)?;

        // Order groups deterministically by (earliest member time, min member id).
        let mut ordered: Vec<Vec<String>> = groups.to_vec();
        for g in ordered.iter_mut() {
            g.sort();
        }
        ordered.sort_by_key(|g| group_key(g, &member_by_id));

        let now = Utc::now().to_rfc3339();
        let mut tx = self.pool.begin().await?;

        // Supersede the parent and deactivate its memberships.
        sqlx::query("UPDATE incidents SET status = 'superseded', superseded_at = ?1 WHERE id = ?2")
            .bind(&now)
            .bind(incident_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE incident_reports SET active = 0, left_at = ?1 WHERE incident_id = ?2 AND active = 1",
        )
        .bind(&now)
        .bind(incident_id)
        .execute(&mut *tx)
        .await?;

        // Create the new manual incidents.
        let mut new_incident_ids = Vec::new();
        for (idx, group) in ordered.iter().enumerate() {
            let new_id = format!("{command_id}::{}", idx + 1);
            let anchor = group
                .iter()
                .min_by_key(|id| {
                    member_by_id
                        .get(*id)
                        .map(|m| (m.observed_ms, m.id.clone()))
                        .unwrap_or((i64::MAX, (*id).clone()))
                })
                .cloned()
                .unwrap_or_else(|| new_id.clone());

            sqlx::query(
                "INSERT INTO incidents (id, kind, status, anchor_report_id, rule_version, created_at)\n                 VALUES (?1, 'manual', 'active', ?2, ?3, ?4)",
            )
            .bind(&new_id)
            .bind(&anchor)
            .bind(RULE_VERSION)
            .bind(&now)
            .execute(&mut *tx)
            .await?;

            for rid in group {
                sqlx::query(
                    "INSERT INTO incident_reports (incident_id, report_id, active, rule_version, joined_at)\n                     VALUES (?1, ?2, 1, ?3, ?4)",
                )
                .bind(&new_id)
                .bind(rid)
                .bind(RULE_VERSION)
                .bind(&now)
                .execute(&mut *tx)
                .await?;
            }

            sqlx::query(
                "INSERT INTO incident_lineage (parent_incident_id, child_incident_id, command_id, rule_version, created_at)\n                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )
            .bind(incident_id)
            .bind(&new_id)
            .bind(command_id)
            .bind(RULE_VERSION)
            .bind(&now)
            .execute(&mut *tx)
            .await?;

            new_incident_ids.push(new_id);
        }

        // Record cross-group separations so no automatic pass can re-merge these groups.
        for i in 0..ordered.len() {
            for j in (i + 1)..ordered.len() {
                for a in &ordered[i] {
                    for b in &ordered[j] {
                        let (lo, hi) = canonical(a, b);
                        sqlx::query(
                            "INSERT OR IGNORE INTO separations (report_lo, report_hi, command_id, created_at)\n                             VALUES (?1, ?2, ?3, ?4)",
                        )
                        .bind(&lo)
                        .bind(&hi)
                        .bind(command_id)
                        .bind(&now)
                        .execute(&mut *tx)
                        .await?;
                    }
                }
            }
        }

        let response = SplitResponse {
            parent_incident_id: incident_id.to_string(),
            parent_status: "superseded".to_string(),
            new_incident_ids,
            rule_version: RULE_VERSION.to_string(),
        };
        let payload = serde_json::to_string(&response)
            .map_err(|e| AppError::Internal(format!("failed to serialize response: {e}")))?;
        self.record_command(&mut tx, command_id, "split", 200, &payload, &now)
            .await?;

        tx.commit().await?;
        Ok(response)
    }

    // ---- manual merge ----------------------------------------------------

    /// Merge two or more active incidents into one new active incident. Rejected with a
    /// stable `CONFLICT_MERGE_PROTECTED` error if any cross-incident report pair was
    /// manually separated by a split, so split protection can never be undone by a merge.
    /// Idempotent by `command_id`; the new incident id is `{command_id}::merged`.
    /// Order-independent: the source list is de-duplicated and sorted before use.
    pub async fn merge(
        &self,
        incident_ids: &[String],
        command_id: &str,
    ) -> AppResult<MergeResponse> {
        let _guard = self.write_lock.lock().await;

        if let Some(stored) = self.replay_command(command_id).await? {
            let resp: MergeResponse = serde_json::from_str(&stored)
                .map_err(|e| AppError::Internal(format!("corrupt command record: {e}")))?;
            return Ok(resp);
        }

        // Normalize sources: de-duplicate and sort so the outcome is order-independent.
        let mut sources: Vec<String> = incident_ids.to_vec();
        sources.sort();
        sources.dedup();
        if sources.len() < 2 {
            return Err(AppError::InvalidMerge(
                "at least two distinct incidents are required".to_string(),
            ));
        }

        // All sources must exist and be active.
        for id in &sources {
            let status: Option<String> = sqlx::query("SELECT status FROM incidents WHERE id = ?1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?
                .map(|r| r.get::<String, _>("status"));
            match status.as_deref() {
                None => return Err(AppError::IncidentNotFound(id.clone())),
                Some("active") => {}
                Some(_) => return Err(AppError::IncidentNotActive(id.clone())),
            }
        }

        // Gather each source's active member reports.
        let mut members_by_incident: BTreeMap<String, Vec<ReportRow>> = BTreeMap::new();
        for id in &sources {
            let rows = sqlx::query(
                "SELECT r.id, r.source, r.category, r.longitude, r.latitude, r.observed_at, r.observed_ms\n                 FROM incident_reports ir JOIN reports r ON r.id = ir.report_id\n                 WHERE ir.incident_id = ?1 AND ir.active = 1",
            )
            .bind(id)
            .fetch_all(&self.pool)
            .await?;
            members_by_incident.insert(id.clone(), rows.into_iter().map(row_to_report).collect());
        }

        // Split protection: reject if any cross-incident report pair is manually separated.
        let separated = self.separated_pairs().await?;
        for i in 0..sources.len() {
            for j in (i + 1)..sources.len() {
                for a in &members_by_incident[&sources[i]] {
                    for b in &members_by_incident[&sources[j]] {
                        let pair = canonical(&a.id, &b.id);
                        if separated.contains(&pair) {
                            return Err(AppError::MergeProtected(format!(
                                "reports {} and {} were manually separated by a split",
                                pair.0, pair.1
                            )));
                        }
                    }
                }
            }
        }

        // Deterministic new incident id and anchor (earliest report across all sources).
        let new_id = format!("{command_id}::merged");
        let mut all_members: Vec<ReportRow> = members_by_incident
            .values()
            .flat_map(|v| v.iter().cloned())
            .collect();
        all_members.sort_by(|a, b| {
            a.observed_ms
                .cmp(&b.observed_ms)
                .then_with(|| a.id.cmp(&b.id))
        });
        let anchor = all_members
            .first()
            .map(|r| r.id.clone())
            .unwrap_or_else(|| new_id.clone());

        let now = Utc::now().to_rfc3339();
        let mut tx = self.pool.begin().await?;

        // Supersede each source and deactivate its memberships.
        for id in &sources {
            sqlx::query(
                "UPDATE incidents SET status = 'superseded', superseded_at = ?1 WHERE id = ?2",
            )
            .bind(&now)
            .bind(id)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE incident_reports SET active = 0, left_at = ?1 WHERE incident_id = ?2 AND active = 1",
            )
            .bind(&now)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        }

        // Create the merged incident (manual, active).
        sqlx::query(
            "INSERT INTO incidents (id, kind, status, anchor_report_id, rule_version, created_at)\n             VALUES (?1, 'manual', 'active', ?2, ?3, ?4)",
        )
        .bind(&new_id)
        .bind(&anchor)
        .bind(RULE_VERSION)
        .bind(&now)
        .execute(&mut *tx)
        .await?;

        for m in &all_members {
            sqlx::query(
                "INSERT INTO incident_reports (incident_id, report_id, active, rule_version, joined_at)\n                 VALUES (?1, ?2, 1, ?3, ?4)",
            )
            .bind(&new_id)
            .bind(&m.id)
            .bind(RULE_VERSION)
            .bind(&now)
            .execute(&mut *tx)
            .await?;
        }

        // Audit: one lineage record per (source -> merged), with rule version and command id.
        for id in &sources {
            sqlx::query(
                "INSERT INTO incident_lineage (parent_incident_id, child_incident_id, command_id, rule_version, created_at)\n                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )
            .bind(id)
            .bind(&new_id)
            .bind(command_id)
            .bind(RULE_VERSION)
            .bind(&now)
            .execute(&mut *tx)
            .await?;
        }

        let response = MergeResponse {
            source_incident_ids: sources.clone(),
            new_incident_id: new_id,
            rule_version: RULE_VERSION.to_string(),
        };
        let payload = serde_json::to_string(&response)
            .map_err(|e| AppError::Internal(format!("failed to serialize response: {e}")))?;
        self.record_command(&mut tx, command_id, "merge", 200, &payload, &now)
            .await?;

        tx.commit().await?;
        Ok(response)
    }

    /// Audit lineage for an incident: what it descended from and what superseded it.
    pub async fn lineage(&self, incident_id: &str) -> AppResult<LineageResponse> {
        let head = sqlx::query("SELECT kind, status, rule_version FROM incidents WHERE id = ?1")
            .bind(incident_id)
            .fetch_optional(&self.pool)
            .await?;
        let head = match head {
            Some(h) => h,
            None => return Err(AppError::IncidentNotFound(incident_id.to_string())),
        };

        let descended_from = self.lineage_rows("child_incident_id", incident_id).await?;
        let superseded_into = self.lineage_rows("parent_incident_id", incident_id).await?;

        Ok(LineageResponse {
            incident_id: incident_id.to_string(),
            kind: head.get::<String, _>("kind"),
            status: head.get::<String, _>("status"),
            rule_version: head.get::<String, _>("rule_version"),
            descended_from,
            superseded_into,
        })
    }

    async fn lineage_rows(&self, column: &str, incident_id: &str) -> AppResult<Vec<LineageEntry>> {
        // `column` is a fixed internal literal ("child_incident_id"/"parent_incident_id"),
        // never user input, so this format is safe and stable.
        let sql = format!(
            "SELECT parent_incident_id, child_incident_id, command_id, rule_version, created_at\n             FROM incident_lineage WHERE {column} = ?1\n             ORDER BY parent_incident_id ASC, child_incident_id ASC"
        );
        let rows = sqlx::query(&sql)
            .bind(incident_id)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| LineageEntry {
                parent_incident_id: r.get("parent_incident_id"),
                child_incident_id: r.get("child_incident_id"),
                command_id: r.get("command_id"),
                rule_version: r.get("rule_version"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    // ---- incident detail & explanation -----------------------------------

    pub async fn incident(&self, incident_id: &str) -> AppResult<IncidentView> {
        let head = sqlx::query(
            "SELECT kind, status, anchor_report_id, rule_version FROM incidents WHERE id = ?1",
        )
        .bind(incident_id)
        .fetch_optional(&self.pool)
        .await?;
        let head = match head {
            Some(h) => h,
            None => return Err(AppError::IncidentNotFound(incident_id.to_string())),
        };

        let rows = sqlx::query(
            "SELECT r.id, r.source, r.category, r.longitude, r.latitude, r.observed_at, r.observed_ms\n             FROM incident_reports ir JOIN reports r ON r.id = ir.report_id\n             WHERE ir.active = 1 AND ir.incident_id = ?1\n             ORDER BY r.observed_ms ASC, r.id ASC",
        )
        .bind(incident_id)
        .fetch_all(&self.pool)
        .await?;

        let mut members = Vec::new();
        for row in rows {
            let r = row_to_report(row);
            members.push(self.report_view_row(&r).await?);
        }

        Ok(IncidentView {
            incident_id: incident_id.to_string(),
            kind: head.get::<String, _>("kind"),
            status: head.get::<String, _>("status"),
            anchor_report_id: head.get::<String, _>("anchor_report_id"),
            rule_version: head.get::<String, _>("rule_version"),
            members,
        })
    }

    /// Explain why a report belongs to its active incident: the deterministic shortest
    /// correlation path (within the incident) from the report to its anchor.
    pub async fn explain(&self, report_id: &str) -> AppResult<ExplanationResponse> {
        let _ = self.get_report(report_id).await?;

        let row = sqlx::query(
            "SELECT i.id AS iid, i.kind AS kind, i.anchor_report_id AS anchor\n             FROM incident_reports ir JOIN incidents i ON i.id = ir.incident_id\n             WHERE ir.active = 1 AND ir.report_id = ?1",
        )
        .bind(report_id)
        .fetch_optional(&self.pool)
        .await?;
        let (incident_id, incident_kind, anchor) = match row {
            Some(r) => (
                r.get::<String, _>("iid"),
                r.get::<String, _>("kind"),
                r.get::<String, _>("anchor"),
            ),
            None => return Err(AppError::IncidentNotFound(report_id.to_string())),
        };

        if anchor == report_id {
            return Ok(ExplanationResponse {
                report_id: report_id.to_string(),
                incident_id,
                incident_kind,
                anchor_report_id: anchor,
                hops: Vec::new(),
            });
        }

        // Restrict the graph to the active members of this incident.
        let member_ids: BTreeSet<String> = sqlx::query(
            "SELECT report_id FROM incident_reports WHERE active = 1 AND incident_id = ?1",
        )
        .bind(&incident_id)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|r| r.get::<String, _>("report_id"))
        .collect();

        let edge_rows = sqlx::query(
            "SELECT report_lo, report_hi, distance_m, time_diff_s, rule_version FROM correlations",
        )
        .fetch_all(&self.pool)
        .await?;

        let mut adj: BTreeMap<String, Vec<EdgeTarget>> = BTreeMap::new();
        for row in edge_rows {
            let lo: String = row.get("report_lo");
            let hi: String = row.get("report_hi");
            if !member_ids.contains(&lo) || !member_ids.contains(&hi) {
                continue;
            }
            let dist: f64 = row.get("distance_m");
            let tdiff: i64 = row.get("time_diff_s");
            let rv: String = row.get("rule_version");
            adj.entry(lo.clone()).or_default().push(EdgeTarget {
                target: hi.clone(),
                distance_m: dist,
                time_diff_s: tdiff,
                rule_version: rv.clone(),
            });
            adj.entry(hi).or_default().push(EdgeTarget {
                target: lo,
                distance_m: dist,
                time_diff_s: tdiff,
                rule_version: rv,
            });
        }

        let path = bfs_path(&adj, report_id, &anchor)
            .ok_or_else(|| AppError::NoExplanationPath(report_id.to_string()))?;

        let mut hops = Vec::new();
        for w in path.windows(2) {
            let from = &w[0];
            let to = &w[1];
            if let Some(edge) = adj
                .get(from)
                .and_then(|nbrs| nbrs.iter().find(|t| &t.target == to))
            {
                hops.push(ExplanationHop {
                    from_report_id: from.clone(),
                    to_report_id: to.clone(),
                    distance_m: edge.distance_m,
                    time_diff_s: edge.time_diff_s,
                    rule_version: edge.rule_version.clone(),
                });
            }
        }

        Ok(ExplanationResponse {
            report_id: report_id.to_string(),
            incident_id,
            incident_kind,
            anchor_report_id: anchor,
            hops,
        })
    }

    // ---- idempotency helpers ---------------------------------------------

    async fn replay_command(&self, command_id: &str) -> AppResult<Option<String>> {
        let row = sqlx::query("SELECT response FROM commands WHERE command_id = ?1")
            .bind(command_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| r.get::<String, _>("response")))
    }

    async fn record_command(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        command_id: &str,
        kind: &str,
        status_code: i64,
        response: &str,
        now: &str,
    ) -> AppResult<()> {
        sqlx::query(
            "INSERT OR IGNORE INTO commands (command_id, kind, status_code, response, created_at)\n             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(command_id)
        .bind(kind)
        .bind(status_code)
        .bind(response)
        .bind(now)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }
}

// ---- free functions & helper types --------------------------------------

#[derive(Debug, Clone)]
struct Edge {
    lo: String,
    hi: String,
    metrics: CorrelationMetrics,
}

#[derive(Debug, Clone)]
struct EdgeTarget {
    target: String,
    distance_m: f64,
    time_diff_s: i64,
    rule_version: String,
}

fn row_to_report(row: sqlx::sqlite::SqliteRow) -> ReportRow {
    ReportRow {
        id: row.get("id"),
        source: row.get("source"),
        category: row.get("category"),
        longitude: row.get("longitude"),
        latitude: row.get("latitude"),
        observed_at: row.get("observed_at"),
        observed_ms: row.get("observed_ms"),
    }
}

/// Correlatable edges among the given reports, excluding manually separated pairs.
fn compute_edges(
    reports: &[&ReportRow],
    separated: &BTreeSet<(String, String)>,
) -> AppResult<Vec<Edge>> {
    let mut edges = Vec::new();
    for i in 0..reports.len() {
        for j in (i + 1)..reports.len() {
            let a = reports[i];
            let b = reports[j];
            let m = metrics(a.position()?, a.observed_ms, b.position()?, b.observed_ms);
            let (lo, hi) = canonical(&a.id, &b.id);
            if m.is_correlatable() && !separated.contains(&(lo.clone(), hi.clone())) {
                edges.push(Edge { lo, hi, metrics: m });
            }
        }
    }
    edges.sort_by(|x, y| x.lo.cmp(&y.lo).then_with(|| x.hi.cmp(&y.hi)));
    Ok(edges)
}

/// Union-find over connected components. The anchor of each component is its earliest
/// report (minimum `observed_ms`, ties by id). Deterministic regardless of edge order.
fn compute_anchors(reports: &[&ReportRow], edges: &[Edge]) -> BTreeMap<String, String> {
    let mut parent: BTreeMap<String, String> = BTreeMap::new();
    for r in reports {
        parent.insert(r.id.clone(), r.id.clone());
    }

    fn find(parent: &mut BTreeMap<String, String>, x: &str) -> String {
        let mut root = x.to_string();
        while let Some(p) = parent.get(&root) {
            if p == &root {
                break;
            }
            root = p.clone();
        }
        let mut cur = x.to_string();
        while let Some(p) = parent.get(&cur).cloned() {
            if p == cur {
                break;
            }
            parent.insert(cur.clone(), root.clone());
            cur = p;
        }
        root
    }

    for e in edges {
        let ra = find(&mut parent, &e.lo);
        let rb = find(&mut parent, &e.hi);
        if ra != rb {
            let (keep, drop) = if ra <= rb { (ra, rb) } else { (rb, ra) };
            parent.insert(drop, keep);
        }
    }

    let by_id: BTreeMap<&str, &ReportRow> = reports.iter().map(|r| (r.id.as_str(), *r)).collect();
    let mut anchor_for_root: BTreeMap<String, String> = BTreeMap::new();
    let ids: Vec<String> = reports.iter().map(|r| r.id.clone()).collect();
    for id in &ids {
        let root = find(&mut parent, id);
        let candidate = by_id[id.as_str()];
        let better = match anchor_for_root.get(&root) {
            None => true,
            Some(current) => {
                let cur = by_id[current.as_str()];
                (candidate.observed_ms, &candidate.id) < (cur.observed_ms, &cur.id)
            }
        };
        if better {
            anchor_for_root.insert(root, id.clone());
        }
    }

    let mut anchors = BTreeMap::new();
    for id in &ids {
        let root = find(&mut parent, id);
        let anchor = anchor_for_root
            .get(&root)
            .cloned()
            .unwrap_or_else(|| id.clone());
        anchors.insert(id.clone(), anchor);
    }
    anchors
}

/// Sort key for a group: (earliest member time, min member id).
fn group_key(group: &[String], by_id: &BTreeMap<String, ReportRow>) -> (i64, String) {
    let mut best_ms = i64::MAX;
    let mut best_id = String::new();
    for id in group {
        if let Some(r) = by_id.get(id) {
            if r.observed_ms < best_ms
                || (r.observed_ms == best_ms && (best_id.is_empty() || r.id < best_id))
            {
                best_ms = r.observed_ms;
                best_id = r.id.clone();
            }
        }
    }
    if best_id.is_empty() {
        if let Some(first) = group.iter().min() {
            best_id = first.clone();
        }
    }
    (best_ms, best_id)
}

/// Validate that `groups` exactly partition `member_ids`: at least two groups, non-empty,
/// pairwise disjoint, every id is a member, and the union covers every member.
fn validate_partition(groups: &[Vec<String>], member_ids: &BTreeSet<String>) -> AppResult<()> {
    if groups.len() < 2 {
        return Err(AppError::InvalidPartition(
            "at least two groups are required".to_string(),
        ));
    }
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for group in groups {
        if group.is_empty() {
            return Err(AppError::InvalidPartition("a group is empty".to_string()));
        }
        for id in group {
            if !member_ids.contains(id) {
                return Err(AppError::InvalidPartition(format!(
                    "report {id} is not an active member of the incident"
                )));
            }
            if !seen.insert(id.clone()) {
                return Err(AppError::InvalidPartition(format!(
                    "report {id} appears in more than one group"
                )));
            }
        }
    }
    if seen.len() != member_ids.len() {
        let missing: Vec<String> = member_ids.difference(&seen).cloned().collect();
        return Err(AppError::InvalidPartition(format!(
            "these members are left unassigned: {}",
            missing.join(", ")
        )));
    }
    Ok(())
}

/// Deterministic BFS shortest path; neighbors explored in sorted target-id order.
fn bfs_path(
    adj: &BTreeMap<String, Vec<EdgeTarget>>,
    start: &str,
    goal: &str,
) -> Option<Vec<String>> {
    use std::collections::VecDeque;
    let mut prev: BTreeMap<String, String> = BTreeMap::new();
    let mut visited: BTreeSet<String> = BTreeSet::new();
    let mut queue: VecDeque<String> = VecDeque::new();

    visited.insert(start.to_string());
    queue.push_back(start.to_string());

    while let Some(cur) = queue.pop_front() {
        if cur == goal {
            let mut path = vec![goal.to_string()];
            let mut c = goal.to_string();
            while let Some(p) = prev.get(&c) {
                path.push(p.clone());
                c = p.clone();
            }
            path.reverse();
            return Some(path);
        }
        if let Some(neighbors) = adj.get(&cur) {
            let mut sorted: Vec<&EdgeTarget> = neighbors.iter().collect();
            sorted.sort_by(|a, b| a.target.cmp(&b.target));
            for t in sorted {
                if !visited.contains(&t.target) {
                    visited.insert(t.target.clone());
                    prev.insert(t.target.clone(), cur.clone());
                    queue.push_back(t.target.clone());
                }
            }
        }
    }
    None
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn ids(v: &[&str]) -> BTreeSet<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn partition_requires_full_cover() {
        let members = ids(&["a", "b", "c"]);
        // Missing "c" is rejected.
        let err = validate_partition(&[vec!["a".into()], vec!["b".into()]], &members).unwrap_err();
        assert_eq!(err.code(), "VALIDATION_INVALID_PARTITION");
    }

    #[test]
    fn partition_rejects_overlap() {
        let members = ids(&["a", "b"]);
        let err = validate_partition(&[vec!["a".into(), "b".into()], vec!["b".into()]], &members)
            .unwrap_err();
        assert_eq!(err.code(), "VALIDATION_INVALID_PARTITION");
    }

    #[test]
    fn partition_accepts_exact_cover() {
        let members = ids(&["a", "b", "c"]);
        assert!(
            validate_partition(&[vec!["a".into()], vec!["b".into(), "c".into()]], &members).is_ok()
        );
    }
}
