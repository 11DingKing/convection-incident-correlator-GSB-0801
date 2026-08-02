//! 服务层：报告接入、确定性自动关联、候选查询、事件详情、解释、人工拆分/合并。

use crate::db::repository::{
    attach_report, create_incident_with_anchor, manual_attach, split_report, Repository,
};
use crate::domain::error::{AppResult, DomainError};
use crate::domain::geo::LatLng;
use crate::domain::models::{
    parse_rfc3339, to_rfc3339, Correlation, Incident, MatchDecision, MatchKind, Report, Rule,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::sync::Arc;
use tokio::sync::Mutex;
use utoipa::ToSchema;

#[derive(Clone)]
pub struct AppState {
    pub repo: Repository,
    pub rule: Arc<Rule>,
    correlation_lock: Arc<Mutex<()>>,
}

impl AppState {
    #[must_use]
    pub fn new(repo: Repository, rule: Rule) -> Self {
        Self {
            repo,
            rule: Arc::new(rule),
            correlation_lock: Arc::new(Mutex::new(())),
        }
    }
}

// ---------- 输入/输出 DTO ----------

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct CreateReport {
    pub id: String,
    pub source: String,
    pub category: String,
    #[serde(default)]
    pub description: String,
    pub lng: f64,
    pub lat: f64,
    pub occurred_at: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ReportView {
    pub id: String,
    pub source: String,
    pub category: String,
    pub description: String,
    pub lng: f64,
    pub lat: f64,
    pub occurred_at: String,
    pub received_at: String,
    pub incident_id: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct IncidentView {
    pub id: String,
    pub anchor_report_id: String,
    pub created_at: String,
    pub status: String,
    pub superseded_at: Option<String>,
    pub report_count: usize,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CorrelationView {
    pub report_id: String,
    pub incident_id: String,
    pub distance_meters: f64,
    pub time_delta_seconds: i64,
    pub rule_version: String,
    pub match_kind: String,
    pub active: bool,
    pub created_at: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct IncidentDetail {
    pub incident: IncidentView,
    pub reports: Vec<ReportView>,
    pub correlations: Vec<CorrelationView>,
}

#[derive(Debug, Serialize, Clone, ToSchema)]
pub struct Candidate {
    pub incident_id: String,
    pub anchor_report_id: String,
    pub anchor_occurred_at: String,
    pub distance_meters: f64,
    pub time_delta_seconds: i64,
    pub matched: bool,
    pub reasons: Vec<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CandidateResponse {
    pub report_id: String,
    pub candidates: Vec<Candidate>,
    pub selected_incident_id: Option<String>,
    pub rule_version: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CorrelationResult {
    pub report_id: String,
    pub incident_id: String,
    pub action: String,
    pub distance_meters: f64,
    pub time_delta_seconds: i64,
    pub rule_version: String,
    pub match_kind: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AutoCorrelateResponse {
    pub processed: usize,
    pub results: Vec<CorrelationResult>,
    pub rule_version: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ExplanationStep {
    pub step: String,
    pub detail: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ExplanationResponse {
    pub report_id: String,
    pub incident_id: Option<String>,
    pub rule_version: String,
    pub current_distance_meters: Option<f64>,
    pub current_time_delta_seconds: Option<i64>,
    pub match_kind: Option<String>,
    pub path: Vec<ExplanationStep>,
    pub candidates_considered: Vec<Candidate>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct SplitRequest {
    pub incident_id: String,
    pub report_id: String,
}

/// 批量拆分请求：把 `source_incident_id` 拆成若干新事件，每个 `groups[i]`
/// 是新事件包含的报告 ID 列表（组内最早报告自动成为锚点）。
#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct SplitBatchRequest {
    pub source_incident_id: String,
    pub groups: Vec<Vec<String>>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct SplitBatchResponse {
    pub source_incident_id: String,
    pub source_status: String,
    pub new_incidents: Vec<IncidentView>,
    pub idempotency_replayed: bool,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct ManualMergeRequest {
    pub incident_id: String,
    pub report_id: String,
}

// ---------- 报告接入 ----------

impl AppState {
    pub async fn ingest_report(&self, input: CreateReport) -> AppResult<ReportView> {
        if input.id.trim().is_empty() {
            return Err(DomainError::InvalidId("id must not be empty".into()));
        }
        if input.source.trim().is_empty() {
            return Err(DomainError::MissingField("source".into()));
        }
        if input.category.trim().is_empty() {
            return Err(DomainError::MissingField("category".into()));
        }
        // 经纬度校验（经度在前）
        let _ = LatLng::new(input.lng, input.lat)?;
        let occurred_at = parse_rfc3339(&input.occurred_at)?;

        let report = Report {
            id: input.id.clone(),
            source: input.source,
            category: input.category,
            description: input.description,
            lng: input.lng,
            lat: input.lat,
            occurred_at,
            received_at: Utc::now(),
        };
        self.repo.insert_report(&report).await?;
        self.view_report(&report).await
    }

    pub async fn list_reports(&self) -> AppResult<Vec<ReportView>> {
        let reports = self.repo.list_reports().await?;
        let mut out = Vec::with_capacity(reports.len());
        for r in &reports {
            out.push(self.view_report(r).await?);
        }
        Ok(out)
    }

    pub async fn get_report_view(&self, id: &str) -> AppResult<ReportView> {
        let r = self.repo.get_report(id).await?;
        self.view_report(&r).await
    }

    async fn view_report(&self, r: &Report) -> AppResult<ReportView> {
        let incident_id = self
            .repo
            .active_correlation(&r.id)
            .await?
            .map(|c| c.incident_id);
        Ok(ReportView {
            id: r.id.clone(),
            source: r.source.clone(),
            category: r.category.clone(),
            description: r.description.clone(),
            lng: r.lng,
            lat: r.lat,
            occurred_at: to_rfc3339(r.occurred_at),
            received_at: to_rfc3339(r.received_at),
            incident_id,
        })
    }

    // ---------- 候选关联（只读，不写库） ----------

    pub async fn candidates_for_report(&self, report_id: &str) -> AppResult<CandidateResponse> {
        let report = self.repo.get_report(report_id).await?;
        let (cands, selected) = self.compute_candidates(&report).await?;
        Ok(CandidateResponse {
            report_id: report.id,
            candidates: cands,
            selected_incident_id: selected,
            rule_version: self.rule.version.clone(),
        })
    }

    /// 计算报告的候选事件列表。排序：(距离升序, 时间差升序, 事件锚点时间升序, 事件 id 升序)。
    /// 只有同时满足时间窗和距离阈值的候选才算 matched。
    async fn compute_candidates(
        &self,
        report: &Report,
    ) -> AppResult<(Vec<Candidate>, Option<String>)> {
        let incidents = self.repo.list_incidents_filtered(true).await?;
        let mut out = Vec::with_capacity(incidents.len());

        for inc in &incidents {
            let anchor = self.repo.get_report(&inc.anchor_report_id).await?;
            let decision = self.rule.evaluate(&anchor, report)?;
            let locked = self.repo.has_split_lock(&inc.id, &report.id).await?;

            let mut reasons = Vec::new();
            if !decision.distance_ok {
                reasons.push(format!(
                    "distance {:.3}m exceeds threshold {}m",
                    decision.distance_meters, self.rule.distance_meters
                ));
            }
            if !decision.time_ok {
                reasons.push(format!(
                    "time delta {}s exceeds window {}s",
                    decision.time_delta_seconds, self.rule.window_seconds
                ));
            }
            if locked {
                reasons.push(
                    "manual split lock: report cannot auto-merge back into this incident"
                        .to_owned(),
                );
            }
            if decision.matched && !locked {
                reasons.push("within both distance and time window".to_owned());
            }

            out.push(Candidate {
                incident_id: inc.id.clone(),
                anchor_report_id: inc.anchor_report_id.clone(),
                anchor_occurred_at: to_rfc3339(anchor.occurred_at),
                distance_meters: decision.distance_meters,
                time_delta_seconds: decision.time_delta_seconds,
                matched: decision.matched && !locked,
                reasons,
            });
        }

        // 确定性排序：距离 → 时间差 → 锚点时间 → 事件 id
        out.sort_by(|a, b| {
            a.distance_meters
                .partial_cmp(&b.distance_meters)
                .unwrap_or(Ordering::Equal)
                .then_with(|| a.time_delta_seconds.cmp(&b.time_delta_seconds))
                .then_with(|| a.anchor_occurred_at.cmp(&b.anchor_occurred_at))
                .then_with(|| a.incident_id.cmp(&b.incident_id))
        });

        let selected = out
            .iter()
            .find(|c| c.matched)
            .map(|c| c.incident_id.clone());
        Ok((out, selected))
    }

    // ---------- 自动关联（写库，串行化） ----------

    pub async fn run_auto_correlate(&self) -> AppResult<AutoCorrelateResponse> {
        // 全局串行化：无论多少并发请求，一次只跑一个关联任务
        let _guard = self.correlation_lock.lock().await;
        self.auto_correlate_inner().await
    }

    async fn auto_correlate_inner(&self) -> AppResult<AutoCorrelateResponse> {
        let now = Utc::now();
        let all_reports = self.repo.list_reports().await?;

        // 收集所有未归属（无活动关联）的报告，按 (occurred_at, id) 确定性排序
        let mut unassigned: Vec<Report> = Vec::new();
        for r in &all_reports {
            if self.repo.active_correlation(&r.id).await?.is_none() {
                unassigned.push(r.clone());
            }
        }
        unassigned.sort_by(occurred_then_id);

        let mut results: Vec<CorrelationResult> = Vec::new();

        // 每次重新拉取活动事件列表（循环中可能新建；superseded 事件不作为候选）
        for report in &unassigned {
            let incidents = self.repo.list_incidents_filtered(true).await?;
            let mut matched: Option<(Incident, MatchDecision)> = None;

            // 候选按确定性顺序评估，携带锚点时间用于平局判定
            let mut evaluated: Vec<(Incident, Report, MatchDecision, bool)> = Vec::new();
            for inc in &incidents {
                let anchor = self.repo.get_report(&inc.anchor_report_id).await?;
                let decision = self.rule.evaluate(&anchor, report)?;
                let locked = self.repo.has_split_lock(&inc.id, &report.id).await?;
                let ok = decision.matched && !locked;
                evaluated.push((inc.clone(), anchor, decision, ok));
            }
            evaluated.sort_by(|a, b| {
                a.2.distance_meters
                    .partial_cmp(&b.2.distance_meters)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| a.2.time_delta_seconds.cmp(&b.2.time_delta_seconds))
                    .then_with(|| a.1.occurred_at.cmp(&b.1.occurred_at))
                    .then_with(|| a.0.id.cmp(&b.0.id))
            });
            for (inc, _anchor, decision, ok) in &evaluated {
                if *ok {
                    matched = Some((inc.clone(), decision.clone()));
                    break;
                }
            }

            if let Some((inc, decision)) = matched {
                let corr = attach_report(
                    self.repo.pool(),
                    &inc.id,
                    report,
                    decision.distance_meters,
                    decision.time_delta_seconds,
                    &self.rule.version,
                    MatchKind::Auto,
                    now,
                )
                .await?;
                results.push(CorrelationResult {
                    report_id: report.id.clone(),
                    incident_id: inc.id,
                    action: "merged".into(),
                    distance_meters: corr.distance_meters,
                    time_delta_seconds: corr.time_delta_seconds,
                    rule_version: self.rule.version.clone(),
                    match_kind: MatchKind::Auto.as_str().into(),
                });
            } else {
                // 无匹配：自成事件
                let (inc, corr) =
                    create_incident_with_anchor(self.repo.pool(), report, &self.rule.version, now)
                        .await?;
                results.push(CorrelationResult {
                    report_id: report.id.clone(),
                    incident_id: inc.id,
                    action: "created".into(),
                    distance_meters: corr.distance_meters,
                    time_delta_seconds: corr.time_delta_seconds,
                    rule_version: self.rule.version.clone(),
                    match_kind: MatchKind::Anchor.as_str().into(),
                });
            }
        }

        Ok(AutoCorrelateResponse {
            processed: results.len(),
            results,
            rule_version: self.rule.version.clone(),
        })
    }

    // ---------- 事件详情 ----------

    pub async fn list_incidents(&self) -> AppResult<Vec<IncidentView>> {
        let incidents = self.repo.list_incidents_filtered(false).await?;
        let mut out = Vec::with_capacity(incidents.len());
        for inc in incidents {
            let members = self.repo.list_incident_reports(&inc.id).await?;
            out.push(IncidentView {
                id: inc.id,
                anchor_report_id: inc.anchor_report_id,
                created_at: to_rfc3339(inc.created_at),
                status: inc.status.as_str().to_owned(),
                superseded_at: inc.superseded_at.map(to_rfc3339),
                report_count: members.len(),
            });
        }
        Ok(out)
    }

    pub async fn incident_detail(&self, id: &str) -> AppResult<IncidentDetail> {
        let inc = self.repo.get_incident(id).await?;
        let members = self.repo.list_incident_reports(&inc.id).await?;

        let mut reports = Vec::with_capacity(members.len());
        let mut correlations = Vec::with_capacity(members.len());
        for (corr, report) in &members {
            reports.push(ReportView {
                id: report.id.clone(),
                source: report.source.clone(),
                category: report.category.clone(),
                description: report.description.clone(),
                lng: report.lng,
                lat: report.lat,
                occurred_at: to_rfc3339(report.occurred_at),
                received_at: to_rfc3339(report.received_at),
                incident_id: Some(inc.id.clone()),
            });
            correlations.push(to_corr_view(corr));
        }

        Ok(IncidentDetail {
            incident: IncidentView {
                id: inc.id.clone(),
                anchor_report_id: inc.anchor_report_id,
                created_at: to_rfc3339(inc.created_at),
                status: inc.status.as_str().to_owned(),
                superseded_at: inc.superseded_at.map(to_rfc3339),
                report_count: members.len(),
            },
            reports,
            correlations,
        })
    }

    // ---------- 关联解释 ----------

    pub async fn explain(&self, report_id: &str) -> AppResult<ExplanationResponse> {
        let report = self.repo.get_report(report_id).await?;
        let (candidates, selected) = self.compute_candidates(&report).await?;
        let active = self.repo.active_correlation(report_id).await?;

        let mut path = Vec::new();
        path.push(ExplanationStep {
            step: "load_report".into(),
            detail: format!(
                "report {} from source '{}' at ({}, {}), occurred {}",
                report.id,
                report.source,
                report.lng,
                report.lat,
                to_rfc3339(report.occurred_at)
            ),
        });
        path.push(ExplanationStep {
            step: "rule".into(),
            detail: format!(
                "{}: window={}s distance={}m (both inclusive, haversine R={}m)",
                self.rule.version,
                self.rule.window_seconds,
                self.rule.distance_meters,
                crate::domain::geo::EARTH_RADIUS_M
            ),
        });

        for c in &candidates {
            path.push(ExplanationStep {
                step: "evaluate_candidate".into(),
                detail: format!(
                    "incident {} anchor {}: distance={:.3}m delta={}s matched={} reasons=[{}]",
                    c.incident_id,
                    c.anchor_report_id,
                    c.distance_meters,
                    c.time_delta_seconds,
                    c.matched,
                    c.reasons.join("; ")
                ),
            });
        }

        if let Some(sel) = &selected {
            path.push(ExplanationStep {
                step: "select".into(),
                detail: format!(
                    "deterministic tie-break selected incident {sel} (sorted by distance, time_delta, anchor time, id)"
                ),
            });
        } else {
            path.push(ExplanationStep {
                step: "select".into(),
                detail: "no candidate matched; report would form a new incident".into(),
            });
        }

        if let Some(act) = &active {
            path.push(ExplanationStep {
                step: "current_assignment".into(),
                detail: format!(
                    "currently assigned to incident {} via {} at distance={:.3}m delta={}s (rule {})",
                    act.incident_id,
                    act.match_kind.as_str(),
                    act.distance_meters,
                    act.time_delta_seconds,
                    act.rule_version
                ),
            });
        }

        Ok(ExplanationResponse {
            report_id: report.id,
            incident_id: active.as_ref().map(|c| c.incident_id.clone()),
            rule_version: self.rule.version.clone(),
            current_distance_meters: active.as_ref().map(|c| c.distance_meters),
            current_time_delta_seconds: active.as_ref().map(|c| c.time_delta_seconds),
            match_kind: active.map(|c| c.match_kind.as_str().to_owned()),
            path,
            candidates_considered: candidates,
        })
    }

    // ---------- 人工拆分/合并 ----------

    /// 批量拆分。持关联互斥锁，保证与自动关联、并发拆分互斥；
    /// 同幂等键重放直接返回首次结果（含两个新事件 ID）。
    pub async fn split_batch(
        &self,
        req: &SplitBatchRequest,
        idempotency_key: Option<&str>,
        idempotency_hash: &str,
        now: DateTime<Utc>,
    ) -> AppResult<SplitBatchResponse> {
        let _guard = self.correlation_lock.lock().await;

        // 锁内再检查一次幂等（双重检查）
        if let Some(key) = idempotency_key {
            if let Some((stored_hash, _status, body)) = self.repo.get_idempotency(key).await? {
                if stored_hash == idempotency_hash {
                    return parse_split_batch_response(&body, true);
                }
                return Err(DomainError::IdempotencyConflict);
            }
        }

        let outcome = crate::db::repository::batch_split(
            self.repo.pool(),
            &req.source_incident_id,
            &req.groups,
            &self.rule.version,
            now,
            idempotency_key,
            Some(idempotency_hash),
        )
        .await?;

        // 构建响应视图
        let mut new_views = Vec::with_capacity(outcome.new_incidents.len());
        for inc in &outcome.new_incidents {
            let members = self.repo.list_incident_reports(&inc.id).await?;
            new_views.push(IncidentView {
                id: inc.id.clone(),
                anchor_report_id: inc.anchor_report_id.clone(),
                created_at: to_rfc3339(inc.created_at),
                status: "active".to_owned(),
                superseded_at: None,
                report_count: members.len(),
            });
        }

        Ok(SplitBatchResponse {
            source_incident_id: outcome.source_incident_id,
            source_status: "superseded".to_owned(),
            new_incidents: new_views,
            idempotency_replayed: false,
        })
    }

    pub async fn split(&self, req: &SplitRequest, now: DateTime<Utc>) -> AppResult<IncidentView> {
        // 校验报告与事件存在
        let _report = self.repo.get_report(&req.report_id).await?;
        let _inc = self.repo.get_incident(&req.incident_id).await?;

        let new_inc = split_report(
            self.repo.pool(),
            &req.incident_id,
            &req.report_id,
            &self.rule.version,
            now,
        )
        .await?;
        let members = self.repo.list_incident_reports(&new_inc.id).await?;
        Ok(IncidentView {
            id: new_inc.id,
            anchor_report_id: new_inc.anchor_report_id,
            created_at: to_rfc3339(new_inc.created_at),
            status: "active".to_owned(),
            superseded_at: None,
            report_count: members.len(),
        })
    }

    pub async fn manual_merge(
        &self,
        req: &ManualMergeRequest,
        now: DateTime<Utc>,
    ) -> AppResult<CorrelationView> {
        let report = self.repo.get_report(&req.report_id).await?;
        let inc = self.repo.get_incident(&req.incident_id).await?;
        let anchor = self.repo.get_report(&inc.anchor_report_id).await?;

        // 若已在同一事件，幂等返回当前关联
        if let Some(active) = self.repo.active_correlation(&report.id).await? {
            if active.incident_id == inc.id {
                return Ok(to_corr_view(&active));
            }
            return Err(DomainError::ReportAlreadyAssigned(format!(
                "report {} already assigned to incident {}",
                report.id, active.incident_id
            )));
        }

        let corr = manual_attach(
            self.repo.pool(),
            &inc.id,
            &report,
            &anchor,
            &self.rule.version,
            now,
        )
        .await?;
        Ok(to_corr_view(&corr))
    }

    // ---------- 辅助 ----------

    pub async fn correlation_history(&self, report_id: &str) -> AppResult<Vec<CorrelationView>> {
        let hist = self.repo.correlation_history(report_id).await?;
        Ok(hist.iter().map(to_corr_view).collect())
    }
}

fn to_corr_view(c: &Correlation) -> CorrelationView {
    CorrelationView {
        report_id: c.report_id.clone(),
        incident_id: c.incident_id.clone(),
        distance_meters: c.distance_meters,
        time_delta_seconds: c.time_delta_seconds,
        rule_version: c.rule_version.clone(),
        match_kind: c.match_kind.as_str().to_owned(),
        active: c.active,
        created_at: to_rfc3339(c.created_at),
    }
}

fn occurred_then_id(a: &Report, b: &Report) -> Ordering {
    a.occurred_at
        .cmp(&b.occurred_at)
        .then_with(|| a.id.cmp(&b.id))
}

fn parse_split_batch_response(body: &str, replayed: bool) -> AppResult<SplitBatchResponse> {
    let mut resp: SplitBatchResponse = serde_json::from_str(body)
        .map_err(|e| DomainError::Internal(format!("corrupt idempotency payload: {e}")))?;
    resp.idempotency_replayed = replayed;
    Ok(resp)
}
