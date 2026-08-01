//! Persistence + correlation engine over SQLite.
//!
//! Determinism guarantees:
//! * Incident identity is the *anchor* report — the earliest report (ties broken by
//!   ascending report id) in a connected component of correlatable edges. Recomputation
//!   is a pure function of `reports`, `correlations`, and `merge_locked` flags, so the
//!   final membership never depends on the order in which correlation/split tasks ran.
//! * All writes go through a single in-process async mutex, so concurrent commands are
//!   serialized into a well-defined order and the one-active-membership invariant
//!   (a partial unique index) can never be violated.
//! * Manually split (merge-locked) reports are excluded from edge computation as both
//!   subject and anchor, so an automatic pass can never re-merge them.

use std::collections::{BTreeMap, BTreeSet};

use chrono::Utc;
use sqlx::sqlite::SqlitePool;
use sqlx::Row;
use tokio::sync::Mutex;

use crate::domain::{
    metrics, parse_rfc3339, CorrelationMetrics, Position, MAX_DISTANCE_METERS,
    MAX_TIME_WINDOW_SECONDS, RULE_VERSION,
};
use crate::error::{AppError, AppResult};
use crate::models::{
    Candidate, CandidatesResponse, ExplanationHop, ExplanationResponse, IncidentView, IngestReport,
    ReportView,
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
    merge_locked: bool,
}

impl ReportRow {
    fn position(&self) -> AppResult<Position> {
        Position::new(self.longitude, self.latitude)
    }

    fn view(&self) -> ReportView {
        ReportView {
            id: self.id.clone(),
            source: self.source.clone(),
            category: self.category.clone(),
            longitude: self.longitude,
            latitude: self.latitude,
            observed_at: self.observed_at.clone(),
            merge_locked: self.merge_locked,
        }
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

    /// Ingest a report. Idempotent when `command_id` is supplied.
    /// Returns the stored report view and whether it was freshly created.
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

        // Idempotency: if this command already ran, replay its stored report id.
        if let Some(cmd_id) = input.command_id.as_deref() {
            if let Some(existing_id) = self.replay_command_report(cmd_id).await? {
                let view = self.report_view(&existing_id).await?;
                return Ok((view, false));
            }
        }

        let now = Utc::now().to_rfc3339();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO reports (id, source, category, longitude, latitude, observed_at, observed_ms, merge_locked, created_at)\n             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8)",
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

        // A freshly ingested report is its own incident (anchor = itself) until correlated.
        sqlx::query(
            "INSERT INTO incident_reports (report_id, anchor_report_id, active, rule_version, joined_at)\n             VALUES (?1, ?1, 1, ?2, ?3)",
        )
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
            "SELECT id, source, category, longitude, latitude, observed_at, observed_ms, merge_locked\n             FROM reports ORDER BY observed_ms ASC, id ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(row_to_report).collect())
    }

    async fn get_report(&self, id: &str) -> AppResult<ReportRow> {
        let row = sqlx::query(
            "SELECT id, source, category, longitude, latitude, observed_at, observed_ms, merge_locked\n             FROM reports WHERE id = ?1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            Some(r) => Ok(row_to_report(r)),
            None => Err(AppError::ReportNotFound(id.to_string())),
        }
    }

    pub async fn report_view(&self, id: &str) -> AppResult<ReportView> {
        Ok(self.get_report(id).await?.view())
    }

    /// Candidate correlations for a subject report: every other report, annotated with
    /// the exact distance, time diff, and whether the rule is satisfied.
    pub async fn candidates(&self, subject_id: &str) -> AppResult<CandidatesResponse> {
        let subject = self.get_report(subject_id).await?;
        let subject_pos = subject.position()?;
        let reports = self.all_reports().await?;

        let mut candidates = Vec::new();
        for r in reports.iter().filter(|r| r.id != subject.id) {
            let m = metrics(
                subject_pos,
                subject.observed_ms,
                r.position()?,
                r.observed_ms,
            );
            candidates.push(Candidate {
                report_id: r.id.clone(),
                source: r.source.clone(),
                category: r.category.clone(),
                distance_m: m.distance_m,
                time_diff_s: m.time_diff_s,
                rule_version: RULE_VERSION,
                correlatable: m.is_correlatable() && !r.merge_locked && !subject.merge_locked,
                merge_locked: r.merge_locked,
            });
        }
        // Deterministic ordering: closest first, then by id.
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

    /// Recompute all correlatable edges among non-locked reports and rebuild active
    /// memberships. Idempotent and order-independent. Returns (incident_count, applied_edges).
    pub async fn correlate(&self, command_id: Option<&str>) -> AppResult<(usize, usize)> {
        let _guard = self.write_lock.lock().await;

        if let Some(cmd_id) = command_id {
            if let Some(_replay) = self.replay_command_report(cmd_id).await? {
                // Already applied; recompute counts for a stable response without new writes.
                return self.current_counts().await;
            }
        }

        let reports = self.all_reports().await?;
        // Compute canonical correlatable edges between non-locked reports.
        let edges = self.compute_edges(&reports)?;

        let now = Utc::now().to_rfc3339();
        let mut tx = self.pool.begin().await?;

        // Persist edges (canonical lo<hi, INSERT OR IGNORE keeps it single-directional/stable).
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

        // Rebuild anchors from connected components (union by min id => deterministic).
        let anchors = compute_anchors(&reports, &edges);

        // Deactivate all current memberships, then write the recomputed ones.
        sqlx::query("UPDATE incident_reports SET active = 0, left_at = ?1 WHERE active = 1")
            .bind(&now)
            .execute(&mut *tx)
            .await?;

        for r in &reports {
            let anchor = anchors.get(&r.id).cloned().unwrap_or_else(|| r.id.clone());
            sqlx::query(
                "INSERT INTO incident_reports (report_id, anchor_report_id, active, rule_version, joined_at)\n                 VALUES (?1, ?2, 1, ?3, ?4)",
            )
            .bind(&r.id)
            .bind(&anchor)
            .bind(RULE_VERSION)
            .bind(&now)
            .execute(&mut *tx)
            .await?;
        }

        if let Some(cmd_id) = command_id {
            self.record_command(&mut tx, cmd_id, "correlate", 200, "", &now)
                .await?;
        }
        tx.commit().await?;

        let incident_count = anchors.values().collect::<BTreeSet<_>>().len().max(
            // components of size 1 (isolated reports) are their own incidents too
            distinct_incident_count(&reports, &anchors),
        );
        Ok((incident_count, edges.len()))
    }

    /// Compute canonical correlatable edges among non-locked reports.
    fn compute_edges(&self, reports: &[ReportRow]) -> AppResult<Vec<Edge>> {
        let active: Vec<&ReportRow> = reports.iter().filter(|r| !r.merge_locked).collect();
        let mut edges = Vec::new();
        for i in 0..active.len() {
            for j in (i + 1)..active.len() {
                let a = active[i];
                let b = active[j];
                let m = metrics(a.position()?, a.observed_ms, b.position()?, b.observed_ms);
                if m.is_correlatable() {
                    // canonical order: lexicographically smaller id is lo.
                    let (lo, hi) = if a.id <= b.id {
                        (a.id.clone(), b.id.clone())
                    } else {
                        (b.id.clone(), a.id.clone())
                    };
                    edges.push(Edge { lo, hi, metrics: m });
                }
            }
        }
        // Deterministic order independent of scheduling.
        edges.sort_by(|x, y| x.lo.cmp(&y.lo).then_with(|| x.hi.cmp(&y.hi)));
        Ok(edges)
    }

    async fn current_counts(&self) -> AppResult<(usize, usize)> {
        let anchors: i64 = sqlx::query(
            "SELECT COUNT(DISTINCT anchor_report_id) AS c FROM incident_reports WHERE active = 1",
        )
        .fetch_one(&self.pool)
        .await?
        .try_get("c")?;
        let edges: i64 = sqlx::query("SELECT COUNT(*) AS c FROM correlations")
            .fetch_one(&self.pool)
            .await?
            .try_get("c")?;
        Ok((anchors as usize, edges as usize))
    }

    // ---- manual split ----------------------------------------------------

    /// Manually split a report out into its own incident and lock it against any
    /// future automatic re-merge. Idempotent when `command_id` is supplied.
    pub async fn split(
        &self,
        report_id: &str,
        command_id: Option<&str>,
    ) -> AppResult<(String, bool)> {
        let _guard = self.write_lock.lock().await;

        // Ensure the report exists (stable NOT_FOUND otherwise).
        let _ = self.get_report(report_id).await?;

        if let Some(cmd_id) = command_id {
            if let Some(_replay) = self.replay_command_report(cmd_id).await? {
                // Already applied; return stable current state.
                return Ok((report_id.to_string(), true));
            }
        }

        let now = Utc::now().to_rfc3339();
        let mut tx = self.pool.begin().await?;

        // Lock against re-merge.
        sqlx::query("UPDATE reports SET merge_locked = 1 WHERE id = ?1")
            .bind(report_id)
            .execute(&mut *tx)
            .await?;

        // Remove any correlation edges touching this report so it cannot pull others in
        // or be pulled in by a later automatic pass.
        sqlx::query("DELETE FROM correlations WHERE report_lo = ?1 OR report_hi = ?1")
            .bind(report_id)
            .execute(&mut *tx)
            .await?;

        // Move it to its own incident (anchor = itself). Deactivate its current membership
        // first to preserve the one-active-membership invariant.
        sqlx::query(
            "UPDATE incident_reports SET active = 0, left_at = ?1 WHERE report_id = ?2 AND active = 1",
        )
        .bind(&now)
        .bind(report_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO incident_reports (report_id, anchor_report_id, active, rule_version, joined_at)\n             VALUES (?1, ?1, 1, ?2, ?3)",
        )
        .bind(report_id)
        .bind(RULE_VERSION)
        .bind(&now)
        .execute(&mut *tx)
        .await?;

        if let Some(cmd_id) = command_id {
            self.record_command(&mut tx, cmd_id, "split", 200, report_id, &now)
                .await?;
        }
        tx.commit().await?;

        Ok((report_id.to_string(), true))
    }

    // ---- incident detail & explanation -----------------------------------

    pub async fn incident(&self, incident_id: &str) -> AppResult<IncidentView> {
        // incident_id is the anchor report id.
        let rows = sqlx::query(
            "SELECT r.id, r.source, r.category, r.longitude, r.latitude, r.observed_at, r.observed_ms, r.merge_locked\n             FROM incident_reports ir JOIN reports r ON r.id = ir.report_id\n             WHERE ir.active = 1 AND ir.anchor_report_id = ?1\n             ORDER BY r.observed_ms ASC, r.id ASC",
        )
        .bind(incident_id)
        .fetch_all(&self.pool)
        .await?;

        if rows.is_empty() {
            return Err(AppError::IncidentNotFound(incident_id.to_string()));
        }

        let members: Vec<ReportView> = rows.into_iter().map(|r| row_to_report(r).view()).collect();
        Ok(IncidentView {
            incident_id: incident_id.to_string(),
            anchor_report_id: incident_id.to_string(),
            rule_version: RULE_VERSION.to_string(),
            members,
        })
    }

    /// Explain why a report belongs to its incident: the shortest correlation path from
    /// the report to its incident anchor, with the stored metrics for each hop.
    pub async fn explain(&self, report_id: &str) -> AppResult<ExplanationResponse> {
        let _ = self.get_report(report_id).await?;

        let anchor: Option<String> = sqlx::query(
            "SELECT anchor_report_id FROM incident_reports WHERE active = 1 AND report_id = ?1",
        )
        .bind(report_id)
        .fetch_optional(&self.pool)
        .await?
        .map(|r| r.get::<String, _>("anchor_report_id"));

        let anchor = match anchor {
            Some(a) => a,
            None => return Err(AppError::IncidentNotFound(report_id.to_string())),
        };

        // Trivial path: the report is its own anchor.
        if anchor == report_id {
            return Ok(ExplanationResponse {
                report_id: report_id.to_string(),
                incident_id: anchor.clone(),
                anchor_report_id: anchor,
                hops: Vec::new(),
            });
        }

        // Build the correlation graph (only edges within this incident matter).
        let edge_rows = sqlx::query(
            "SELECT report_lo, report_hi, distance_m, time_diff_s, rule_version FROM correlations",
        )
        .fetch_all(&self.pool)
        .await?;

        let mut adj: BTreeMap<String, Vec<EdgeTarget>> = BTreeMap::new();
        for row in edge_rows {
            let lo: String = row.get("report_lo");
            let hi: String = row.get("report_hi");
            let e = EdgeRow {
                distance_m: row.get("distance_m"),
                time_diff_s: row.get("time_diff_s"),
                rule_version: row.get("rule_version"),
            };
            adj.entry(lo.clone())
                .or_default()
                .push(EdgeRow::to_target(&e, hi.clone()));
            adj.entry(hi).or_default().push(EdgeRow::to_target(&e, lo));
        }

        // Deterministic BFS (neighbors visited in sorted id order) => stable shortest path.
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
            incident_id: anchor.clone(),
            anchor_report_id: anchor,
            hops,
        })
    }

    // ---- idempotency helpers ---------------------------------------------

    async fn replay_command_report(&self, command_id: &str) -> AppResult<Option<String>> {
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
struct EdgeRow {
    distance_m: f64,
    time_diff_s: i64,
    rule_version: String,
}

#[derive(Debug, Clone)]
struct EdgeTarget {
    target: String,
    distance_m: f64,
    time_diff_s: i64,
    rule_version: String,
}

impl EdgeRow {
    fn to_target(&self, target: String) -> EdgeTarget {
        EdgeTarget {
            target,
            distance_m: self.distance_m,
            time_diff_s: self.time_diff_s,
            rule_version: self.rule_version.clone(),
        }
    }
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
        merge_locked: row.get::<i64, _>("merge_locked") != 0,
    }
}

/// Union-find over connected components, assigning each report its incident anchor.
///
/// The anchor is the *earliest* report in the component (minimum `observed_ms`, ties
/// broken by ascending report id) — i.e. the onset of the convective process. The
/// union step itself roots by min id purely for structural determinism; the reported
/// anchor is derived afterward, so the result is independent of edge/scheduling order.
fn compute_anchors(reports: &[ReportRow], edges: &[Edge]) -> BTreeMap<String, String> {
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
        // path compression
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
            // union by min id keeps the structural root deterministic regardless of order.
            let (keep, drop) = if ra <= rb { (ra, rb) } else { (rb, ra) };
            parent.insert(drop, keep);
        }
    }

    // For each structural root, pick the earliest report (observed_ms, then id) as anchor.
    let by_id: BTreeMap<&str, &ReportRow> = reports.iter().map(|r| (r.id.as_str(), r)).collect();
    let mut anchor_for_root: BTreeMap<String, String> = BTreeMap::new();
    let ids: Vec<String> = reports.iter().map(|r| r.id.clone()).collect();
    for id in &ids {
        let root = find(&mut parent, id);
        let candidate = &by_id[id.as_str()];
        let better = match anchor_for_root.get(&root) {
            None => true,
            Some(current) => {
                let cur = &by_id[current.as_str()];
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

fn distinct_incident_count(reports: &[ReportRow], anchors: &BTreeMap<String, String>) -> usize {
    let mut set = BTreeSet::new();
    for r in reports {
        let a = anchors.get(&r.id).cloned().unwrap_or_else(|| r.id.clone());
        set.insert(a);
    }
    set.len()
}

/// Deterministic BFS shortest path; neighbors are explored in sorted target-id order.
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
            // reconstruct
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

// Re-export threshold constants for OpenAPI/docs consumers.
pub const DOC_MAX_DISTANCE_METERS: f64 = MAX_DISTANCE_METERS;
pub const DOC_MAX_TIME_WINDOW_SECONDS: i64 = MAX_TIME_WINDOW_SECONDS;
