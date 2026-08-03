use std::collections::HashSet;

use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{json, Value};
use sqlx::{Sqlite, SqlitePool, Transaction};
use uuid::Uuid;

use crate::db::models::{AuditRow, EventRow, MemberRow, ReportRow};
use crate::domain::correlate::{
    best_hit_within_rule, cmp_event_candidate, nearest_hit, EventMeta, Hit, Obs,
};
use crate::domain::geo::valid_lon_lat;
use crate::domain::rule::current_rule;
use crate::error::{internal_err, AppError};

use super::dto::*;
use super::idem::{idempotency_commit, idempotency_gate, Idem};

// ---------- 通用辅助 ----------

fn idem_key(headers: &HeaderMap) -> Result<String, AppError> {
    headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or(AppError::MissingIdempotencyKey)
}

fn parse_time(s: &str) -> Result<DateTime<Utc>, AppError> {
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.to_utc())
        .map_err(|e| AppError::InvalidTime(format!("{s:?} is not RFC 3339: {e}")))
}

fn fmt_time(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn to_obs(r: &ReportRow) -> Result<Obs, AppError> {
    Ok(Obs {
        report_id: r.id.clone(),
        lon: r.lon,
        lat: r.lat,
        occurred_at: parse_time(&r.occurred_at)
            .map_err(|_| AppError::Internal(format!("corrupt occurred_at for {}", r.id)))?,
    })
}

fn report_dto(r: &ReportRow) -> ReportDto {
    ReportDto {
        id: r.id.clone(),
        source: r.source.clone(),
        kind: r.kind.clone(),
        lon: r.lon,
        lat: r.lat,
        occurred_at: r.occurred_at.clone(),
        created_at: r.created_at.clone(),
    }
}

fn event_dto(e: &EventRow) -> EventDto {
    EventDto {
        id: e.id.clone(),
        title: e.title.clone(),
        status: e.status.clone(),
        origin_event_id: e.origin_event_id.clone(),
        split_family_id: e.split_family_id.clone(),
        created_at: e.created_at.clone(),
    }
}

fn link_dto(m: &MemberRow) -> LinkDto {
    LinkDto {
        event_id: m.event_id.clone(),
        report_id: m.report_id.clone(),
        decided_by: m.decided_by.clone(),
        rule_version: m.rule_version.clone(),
        distance_m: m.distance_m,
        time_diff_s: m.time_diff_s,
        decided_at: m.decided_at.clone(),
    }
}

const REPORT_COLS: &str = "id, source, kind, lon, lat, occurred_at, idempotency_key, created_at";
const EVENT_COLS: &str = "id, title, status, origin_event_id, split_family_id, created_at";

async fn fetch_report(tx: &mut Transaction<'_, Sqlite>, id: &str) -> Result<ReportRow, AppError> {
    sqlx::query_as::<_, ReportRow>(&format!("SELECT {REPORT_COLS} FROM reports WHERE id = ?"))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal_err)?
        .ok_or_else(|| AppError::ReportNotFound(id.to_string()))
}

async fn fetch_event(tx: &mut Transaction<'_, Sqlite>, id: &str) -> Result<EventRow, AppError> {
    sqlx::query_as::<_, EventRow>(&format!("SELECT {EVENT_COLS} FROM events WHERE id = ?"))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal_err)?
        .ok_or_else(|| AppError::EventNotFound(id.to_string()))
}

async fn fetch_active_member(
    tx: &mut Transaction<'_, Sqlite>,
    report_id: &str,
) -> Result<Option<MemberRow>, AppError> {
    sqlx::query_as::<_, MemberRow>(
        "SELECT event_id, report_id, active, decided_by, rule_version, distance_m, time_diff_s, decided_at
         FROM event_members WHERE report_id = ? AND active = 1",
    )
    .bind(report_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal_err)
}

async fn is_excluded(tx: &mut Transaction<'_, Sqlite>, report_id: &str) -> Result<bool, AppError> {
    let row: Option<(String,)> =
        sqlx::query_as("SELECT report_id FROM split_exclusions WHERE report_id = ?")
            .bind(report_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal_err)?;
    Ok(row.is_some())
}

/// 事件当前活动成员的观测集合（关联计算的输入）。
async fn event_member_obs(
    tx: &mut Transaction<'_, Sqlite>,
    event_id: &str,
) -> Result<Vec<Obs>, AppError> {
    let rows = sqlx::query_as::<_, ReportRow>(&format!(
        "SELECT {REPORT_COLS} FROM reports r
             JOIN event_members m ON m.report_id = r.id
             WHERE m.event_id = ? AND m.active = 1
             ORDER BY r.occurred_at, r.id"
    ))
    .bind(event_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal_err)?;
    rows.iter().map(to_obs).collect()
}

/// 写入/刷新活动归属。唯一部分索引保证一条报告全库只有一个活动归属；
/// 若撞上唯一索引（并发防御），转为稳定的 REPORT_ALREADY_ASSIGNED。
async fn upsert_membership(
    tx: &mut Transaction<'_, Sqlite>,
    event_id: &str,
    report_id: &str,
    decided_by: &str,
    rule_version: &str,
    distance_m: Option<f64>,
    time_diff_s: Option<i64>,
) -> Result<(), AppError> {
    let result = sqlx::query(
        "INSERT INTO event_members
           (event_id, report_id, active, decided_by, rule_version, distance_m, time_diff_s, decided_at)
         VALUES (?, ?, 1, ?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
         ON CONFLICT (event_id, report_id) DO UPDATE SET
           active = 1,
           decided_by = excluded.decided_by,
           rule_version = excluded.rule_version,
           distance_m = excluded.distance_m,
           time_diff_s = excluded.time_diff_s,
           decided_at = excluded.decided_at",
    )
    .bind(event_id)
    .bind(report_id)
    .bind(decided_by)
    .bind(rule_version)
    .bind(distance_m)
    .bind(time_diff_s)
    .execute(&mut **tx)
    .await;

    match result {
        Ok(_) => Ok(()),
        Err(sqlx::Error::Database(db_err)) if db_err.is_unique_violation() => {
            let current = fetch_active_member(tx, report_id).await?;
            Err(match current {
                Some(m) => AppError::ReportAlreadyAssigned {
                    report_id: report_id.to_string(),
                    event_id: m.event_id,
                },
                None => AppError::Internal("unique violation without active member".into()),
            })
        }
        Err(e) => Err(internal_err(e)),
    }
}

/// 一次关联/拆分/合并决策的审计记录。
struct AuditEntry<'a> {
    report_id: &'a str,
    event_id: Option<&'a str>,
    from_event_id: Option<&'a str>,
    command_id: Option<&'a str>,
    action: &'a str,
    decided_by: &'a str,
    rule_version: &'a str,
    distance_m: Option<f64>,
    time_diff_s: Option<i64>,
    reason: Option<&'a str>,
}

async fn insert_audit(
    tx: &mut Transaction<'_, Sqlite>,
    entry: AuditEntry<'_>,
) -> Result<(), AppError> {
    sqlx::query(
        "INSERT INTO correlation_audit
           (report_id, event_id, from_event_id, command_id, action, decided_by, rule_version, distance_m, time_diff_s, reason)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(entry.report_id)
    .bind(entry.event_id)
    .bind(entry.from_event_id)
    .bind(entry.command_id)
    .bind(entry.action)
    .bind(entry.decided_by)
    .bind(entry.rule_version)
    .bind(entry.distance_m)
    .bind(entry.time_diff_s)
    .bind(entry.reason)
    .execute(&mut **tx)
    .await
    .map_err(internal_err)?;
    Ok(())
}

fn json_body<T: serde::Serialize>(v: &T) -> Result<Value, AppError> {
    serde_json::to_value(v).map_err(internal_err)
}

// ---------- 报告接入 ----------

#[utoipa::path(
    post,
    path = "/api/v1/reports",
    tag = "reports",
    request_body = CreateReportReq,
    params(("Idempotency-Key" = String, Header, description = "幂等键，重复提交同一命令返回首次响应")),
    responses(
        (status = 201, description = "报告已接入", body = ReportResp),
        (status = 200, description = "幂等重放", body = ReportResp),
        (status = 400, description = "校验失败", body = crate::error::ErrorBody),
        (status = 409, description = "ID 或幂等键冲突", body = crate::error::ErrorBody),
    )
)]
pub async fn create_report(
    State(pool): State<SqlitePool>,
    headers: HeaderMap,
    Json(req): Json<CreateReportReq>,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let key = idem_key(&headers)?;
    // 校验发生在占位之前：纯函数、无副作用，重复提交结果一致。
    if req.source.trim().is_empty() {
        return Err(AppError::InvalidRequest("source must not be empty".into()));
    }
    if req.kind.trim().is_empty() {
        return Err(AppError::InvalidRequest("kind must not be empty".into()));
    }
    if !valid_lon_lat(req.lon, req.lat) {
        return Err(AppError::InvalidCoordinates(
            "WGS84 coordinates required: lon in [-180,180], lat in [-90,90] (lon first, lat second)".into(),
        ));
    }
    let occurred = parse_time(&req.occurred_at)?;
    let report_id = match req.id.as_deref().map(str::trim) {
        Some("") => return Err(AppError::InvalidRequest("id must not be empty".into())),
        Some(id) => id.to_string(),
        None => format!("RPT-{}", Uuid::new_v4()),
    };
    let payload = json_body(&req)?;

    match idempotency_gate(&pool, &key, "POST /api/v1/reports", &payload).await? {
        Idem::Replay(status, body) => Ok((status, Json(body))),
        Idem::Proceed(mut tx) => {
            let result = create_report_in_tx(&mut tx, &report_id, &req, occurred).await;
            match result {
                Ok((status, body)) => {
                    idempotency_commit(tx, &key, status, &body).await?;
                    Ok((status, Json(body)))
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    Err(e)
                }
            }
        }
    }
}

async fn create_report_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    report_id: &str,
    req: &CreateReportReq,
    occurred: DateTime<Utc>,
) -> Result<(StatusCode, Value), AppError> {
    let exists: Option<(String,)> = sqlx::query_as("SELECT id FROM reports WHERE id = ?")
        .bind(report_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal_err)?;
    if exists.is_some() {
        return Err(AppError::ReportIdTaken(report_id.to_string()));
    }
    sqlx::query(
        "INSERT INTO reports (id, source, kind, lon, lat, occurred_at, idempotency_key)
         VALUES (?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(report_id)
    .bind(req.source.trim())
    .bind(req.kind.trim())
    .bind(req.lon)
    .bind(req.lat)
    .bind(fmt_time(occurred))
    .bind(format!("cmd-{report_id}"))
    .execute(&mut **tx)
    .await
    .map_err(internal_err)?;
    let row = fetch_report(tx, report_id).await?;
    let resp = ReportResp {
        report: report_dto(&row),
        current_event_id: None,
        excluded_from_auto: false,
    };
    Ok((StatusCode::CREATED, json_body(&resp)?))
}

// ---------- 报告查询 ----------

#[utoipa::path(
    get,
    path = "/api/v1/reports/{reportId}",
    tag = "reports",
    params(("reportId" = String, Path, description = "报告 ID")),
    responses(
        (status = 200, description = "报告详情", body = ReportResp),
        (status = 404, description = "报告不存在", body = crate::error::ErrorBody),
    )
)]
pub async fn get_report(
    State(pool): State<SqlitePool>,
    Path(report_id): Path<String>,
) -> Result<Json<ReportResp>, AppError> {
    let mut tx = pool.begin().await.map_err(internal_err)?;
    let row = fetch_report(&mut tx, &report_id).await?;
    let active = fetch_active_member(&mut tx, &report_id).await?;
    let excluded = is_excluded(&mut tx, &report_id).await?;
    tx.rollback().await.map_err(internal_err)?;
    Ok(Json(ReportResp {
        report: report_dto(&row),
        current_event_id: active.map(|m| m.event_id),
        excluded_from_auto: excluded,
    }))
}

// ---------- 候选关联 ----------

#[utoipa::path(
    get,
    path = "/api/v1/reports/{reportId}/candidates",
    tag = "correlation",
    params(("reportId" = String, Path, description = "报告 ID")),
    responses(
        (status = 200, description = "候选事件列表（确定性排序）", body = CandidatesResp),
        (status = 404, description = "报告不存在", body = crate::error::ErrorBody),
    )
)]
pub async fn get_candidates(
    State(pool): State<SqlitePool>,
    Path(report_id): Path<String>,
) -> Result<Json<CandidatesResp>, AppError> {
    let rule = current_rule();
    let mut tx = pool.begin().await.map_err(internal_err)?;
    let report = fetch_report(&mut tx, &report_id).await?;
    let obs = to_obs(&report)?;
    let current = fetch_active_member(&mut tx, &report_id).await?;
    let current_event_id = current.map(|m| m.event_id);

    let events = sqlx::query_as::<_, EventRow>(&format!(
        "SELECT {EVENT_COLS} FROM events WHERE status = 'open' ORDER BY created_at, id"
    ))
    .fetch_all(&mut *tx)
    .await
    .map_err(internal_err)?;

    let mut hits: Vec<(EventMeta, Hit)> = Vec::new();
    for e in &events {
        if Some(&e.id) == current_event_id.as_ref() {
            continue;
        }
        let members = event_member_obs(&mut tx, &e.id).await?;
        if let Some(hit) = best_hit_within_rule(&rule, &obs, &members) {
            hits.push((
                EventMeta {
                    event_id: e.id.clone(),
                    created_at: e.created_at.clone(),
                },
                hit,
            ));
        }
    }
    hits.sort_by(cmp_event_candidate);
    tx.rollback().await.map_err(internal_err)?;

    Ok(Json(CandidatesResp {
        report_id,
        rule_version: rule.version.to_string(),
        window_seconds: rule.window_seconds,
        threshold_m: rule.threshold_m,
        current_event_id,
        candidates: hits
            .into_iter()
            .map(|(meta, hit)| CandidateDto {
                event_id: meta.event_id,
                matched_report_id: hit.matched_report_id,
                distance_m: hit.distance_m,
                time_diff_s: hit.time_diff_s,
            })
            .collect(),
    }))
}

// ---------- 自动关联任务 ----------

struct EventState {
    row: EventRow,
    members: Vec<Obs>,
}

#[utoipa::path(
    post,
    path = "/api/v1/correlations/auto",
    tag = "correlation",
    params(("Idempotency-Key" = String, Header, description = "幂等键，重复提交同一命令返回首次响应")),
    responses(
        (status = 200, description = "自动关联执行结果", body = AutoCorrelateResp),
        (status = 400, description = "缺少幂等键", body = crate::error::ErrorBody),
        (status = 409, description = "幂等键冲突", body = crate::error::ErrorBody),
    )
)]
pub async fn auto_correlate(
    State(pool): State<SqlitePool>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let key = idem_key(&headers)?;
    let payload = json!({});
    match idempotency_gate(&pool, &key, "POST /api/v1/correlations/auto", &payload).await? {
        Idem::Replay(status, body) => Ok((status, Json(body))),
        Idem::Proceed(mut tx) => {
            let result = auto_correlate_in_tx(&mut tx, &key).await;
            match result {
                Ok((status, body)) => {
                    idempotency_commit(tx, &key, status, &body).await?;
                    Ok((status, Json(body)))
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    Err(e)
                }
            }
        }
    }
}

async fn auto_correlate_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    command_id: &str,
) -> Result<(StatusCode, Value), AppError> {
    let rule = current_rule();

    // 未归属且未被人工排除的报告，按 (发生时间, ID) 确定性顺序处理。
    let pending = sqlx::query_as::<_, ReportRow>(
        &format!(
            "SELECT {REPORT_COLS} FROM reports r
             WHERE NOT EXISTS (SELECT 1 FROM event_members m WHERE m.report_id = r.id AND m.active = 1)
               AND NOT EXISTS (SELECT 1 FROM split_exclusions s WHERE s.report_id = r.id)
             ORDER BY r.occurred_at, r.id"
        ),
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal_err)?;

    let skipped_excluded: Vec<String> = sqlx::query_as::<_, (String,)>(
        "SELECT s.report_id FROM split_exclusions s
         WHERE NOT EXISTS (SELECT 1 FROM event_members m WHERE m.report_id = s.report_id AND m.active = 1)
         ORDER BY s.report_id",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal_err)?
    .into_iter()
    .map(|(id,)| id)
    .collect();

    let event_rows = sqlx::query_as::<_, EventRow>(&format!(
        "SELECT {EVENT_COLS} FROM events WHERE status = 'open' ORDER BY created_at, id"
    ))
    .fetch_all(&mut **tx)
    .await
    .map_err(internal_err)?;

    let mut states: Vec<EventState> = Vec::new();
    for e in event_rows {
        let members = event_member_obs(tx, &e.id).await?;
        states.push(EventState { row: e, members });
    }

    let mut seeded_events: Vec<SeededEventDto> = Vec::new();
    let mut assigned: Vec<AssignedDto> = Vec::new();

    for report in &pending {
        let obs = to_obs(report)?;
        // 跨事件确定性择优：距离 → 时间差 → 事件创建时间 → 事件 ID。
        // 两个候选事件争抢同一报告时，胜出者由此键唯一决定，与调度顺序无关。
        let best = states
            .iter()
            .enumerate()
            .filter_map(|(idx, st)| {
                best_hit_within_rule(&rule, &obs, &st.members).map(|hit| {
                    (
                        idx,
                        EventMeta {
                            event_id: st.row.id.clone(),
                            created_at: st.row.created_at.clone(),
                        },
                        hit,
                    )
                })
            })
            .min_by(|(_, meta_a, hit_a), (_, meta_b, hit_b)| {
                cmp_event_candidate(
                    &(meta_a.clone(), hit_a.clone()),
                    &(meta_b.clone(), hit_b.clone()),
                )
            });

        match best {
            Some((idx, _, hit)) => {
                let event_id = states[idx].row.id.clone();
                upsert_membership(
                    tx,
                    &event_id,
                    &report.id,
                    "auto",
                    rule.version,
                    Some(hit.distance_m),
                    Some(hit.time_diff_s),
                )
                .await?;
                insert_audit(
                    tx,
                    AuditEntry {
                        report_id: &report.id,
                        event_id: Some(&event_id),
                        from_event_id: None,
                        command_id: Some(command_id),
                        action: "auto_assign",
                        decided_by: "auto",
                        rule_version: rule.version,
                        distance_m: Some(hit.distance_m),
                        time_diff_s: Some(hit.time_diff_s),
                        reason: None,
                    },
                )
                .await?;
                states[idx].members.push(obs);
                assigned.push(AssignedDto {
                    report_id: report.id.clone(),
                    event_id,
                    distance_m: hit.distance_m,
                    time_diff_s: hit.time_diff_s,
                });
            }
            None => {
                // 无候选事件：以该报告为种子创建新事件。
                let event_id = format!("EVT-{}", Uuid::new_v4());
                let title = format!("强对流过程（种子报告 {}）", report.id);
                sqlx::query("INSERT INTO events (id, title, status) VALUES (?, ?, 'open')")
                    .bind(&event_id)
                    .bind(&title)
                    .execute(&mut **tx)
                    .await
                    .map_err(internal_err)?;
                upsert_membership(tx, &event_id, &report.id, "auto", rule.version, None, None)
                    .await?;
                insert_audit(
                    tx,
                    AuditEntry {
                        report_id: &report.id,
                        event_id: Some(&event_id),
                        from_event_id: None,
                        command_id: Some(command_id),
                        action: "auto_seed_event",
                        decided_by: "auto",
                        rule_version: rule.version,
                        distance_m: None,
                        time_diff_s: None,
                        reason: None,
                    },
                )
                .await?;
                let row = fetch_event(tx, &event_id).await?;
                states.push(EventState {
                    row,
                    members: vec![obs],
                });
                seeded_events.push(SeededEventDto {
                    event_id,
                    report_id: report.id.clone(),
                });
            }
        }
    }

    let resp = AutoCorrelateResp {
        rule_version: rule.version.to_string(),
        window_seconds: rule.window_seconds,
        threshold_m: rule.threshold_m,
        seeded_events,
        assigned,
        skipped_excluded_report_ids: skipped_excluded,
    };
    Ok((StatusCode::OK, json_body(&resp)?))
}

// ---------- 人工关联 ----------

#[utoipa::path(
    post,
    path = "/api/v1/events/{eventId}/reports",
    tag = "correlation",
    request_body = ManualAssignReq,
    params(
        ("eventId" = String, Path, description = "事件 ID"),
        ("Idempotency-Key" = String, Header, description = "幂等键")
    ),
    responses(
        (status = 201, description = "人工关联完成", body = ManualAssignResp),
        (status = 200, description = "幂等重放", body = ManualAssignResp),
        (status = 404, description = "事件或报告不存在", body = crate::error::ErrorBody),
        (status = 409, description = "报告已有活动归属", body = crate::error::ErrorBody),
    )
)]
pub async fn manual_assign(
    State(pool): State<SqlitePool>,
    Path(event_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<ManualAssignReq>,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let key = idem_key(&headers)?;
    if req.report_id.trim().is_empty() {
        return Err(AppError::InvalidRequest(
            "report_id must not be empty".into(),
        ));
    }
    let payload = json_body(&req)?;
    let endpoint = format!("POST /api/v1/events/{event_id}/reports");
    match idempotency_gate(&pool, &key, &endpoint, &payload).await? {
        Idem::Replay(status, body) => Ok((status, Json(body))),
        Idem::Proceed(mut tx) => {
            let result = manual_assign_in_tx(&mut tx, &event_id, &req, &key).await;
            match result {
                Ok((status, body)) => {
                    idempotency_commit(tx, &key, status, &body).await?;
                    Ok((status, Json(body)))
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    Err(e)
                }
            }
        }
    }
}

async fn manual_assign_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    event_id: &str,
    req: &ManualAssignReq,
    command_id: &str,
) -> Result<(StatusCode, Value), AppError> {
    let rule = current_rule();
    fetch_event(tx, event_id).await?;
    let report = fetch_report(tx, &req.report_id).await?;

    if let Some(active) = fetch_active_member(tx, &req.report_id).await? {
        // 已归属（包括已归属本事件）一律报同一稳定错误码。
        return Err(AppError::ReportAlreadyAssigned {
            report_id: req.report_id.clone(),
            event_id: active.event_id,
        });
    }

    let obs = to_obs(&report)?;
    let members = event_member_obs(tx, event_id).await?;
    // 人工关联不受时间窗/阈值限制，但实际距离与时间差照常落库。
    let hit = nearest_hit(&obs, &members);
    let (distance_m, time_diff_s) = match &hit {
        Some(h) => (Some(h.distance_m), Some(h.time_diff_s)),
        None => (None, None),
    };

    // 人工明确指派后，该报告不再受拆分排除约束。
    sqlx::query("DELETE FROM split_exclusions WHERE report_id = ?")
        .bind(&req.report_id)
        .execute(&mut **tx)
        .await
        .map_err(internal_err)?;

    upsert_membership(
        tx,
        event_id,
        &req.report_id,
        "manual",
        rule.version,
        distance_m,
        time_diff_s,
    )
    .await?;
    insert_audit(
        tx,
        AuditEntry {
            report_id: &req.report_id,
            event_id: Some(event_id),
            from_event_id: None,
            command_id: Some(command_id),
            action: "manual_assign",
            decided_by: "manual",
            rule_version: rule.version,
            distance_m,
            time_diff_s,
            reason: req.reason.as_deref(),
        },
    )
    .await?;

    let member = sqlx::query_as::<_, MemberRow>(
        "SELECT event_id, report_id, active, decided_by, rule_version, distance_m, time_diff_s, decided_at
         FROM event_members WHERE event_id = ? AND report_id = ?",
    )
    .bind(event_id)
    .bind(&req.report_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal_err)?;

    let resp = ManualAssignResp {
        link: link_dto(&member),
    };
    Ok((StatusCode::CREATED, json_body(&resp)?))
}

// ---------- 人工拆分 ----------

#[utoipa::path(
    post,
    path = "/api/v1/reports/{reportId}/split",
    tag = "correlation",
    request_body = SplitReq,
    params(
        ("reportId" = String, Path, description = "报告 ID"),
        ("Idempotency-Key" = String, Header, description = "幂等键")
    ),
    responses(
        (status = 200, description = "拆分完成，报告进入自动排除", body = SplitResp),
        (status = 404, description = "报告不存在", body = crate::error::ErrorBody),
        (status = 409, description = "报告无活动归属", body = crate::error::ErrorBody),
    )
)]
pub async fn split_report(
    State(pool): State<SqlitePool>,
    Path(report_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<SplitReq>,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let key = idem_key(&headers)?;
    let payload = json_body(&req)?;
    let endpoint = format!("POST /api/v1/reports/{report_id}/split");
    match idempotency_gate(&pool, &key, &endpoint, &payload).await? {
        Idem::Replay(status, body) => Ok((status, Json(body))),
        Idem::Proceed(mut tx) => {
            let result = split_report_in_tx(&mut tx, &report_id, &req, &key).await;
            match result {
                Ok((status, body)) => {
                    idempotency_commit(tx, &key, status, &body).await?;
                    Ok((status, Json(body)))
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    Err(e)
                }
            }
        }
    }
}

async fn split_report_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    report_id: &str,
    req: &SplitReq,
    command_id: &str,
) -> Result<(StatusCode, Value), AppError> {
    let rule = current_rule();
    fetch_report(tx, report_id).await?;
    let active = fetch_active_member(tx, report_id)
        .await?
        .ok_or_else(|| AppError::ReportNotInEvent(report_id.to_string()))?;

    sqlx::query("UPDATE event_members SET active = 0 WHERE event_id = ? AND report_id = ?")
        .bind(&active.event_id)
        .bind(report_id)
        .execute(&mut **tx)
        .await
        .map_err(internal_err)?;

    // 进入排除表：后续自动任务不得再把该报告并入任何事件。
    sqlx::query(
        "INSERT INTO split_exclusions (report_id, reason) VALUES (?, ?)
         ON CONFLICT (report_id) DO UPDATE SET
           reason = excluded.reason,
           created_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
    )
    .bind(report_id)
    .bind(req.reason.as_deref())
    .execute(&mut **tx)
    .await
    .map_err(internal_err)?;

    // 拆分时保留原归属实际采用的距离、时间差与规则版本。
    insert_audit(
        tx,
        AuditEntry {
            report_id,
            event_id: Some(&active.event_id),
            from_event_id: None,
            command_id: Some(command_id),
            action: "manual_split",
            decided_by: "manual",
            rule_version: rule.version,
            distance_m: active.distance_m,
            time_diff_s: active.time_diff_s,
            reason: req.reason.as_deref(),
        },
    )
    .await?;

    let resp = SplitResp {
        report_id: report_id.to_string(),
        previous_event_id: active.event_id,
        excluded_from_auto: true,
    };
    Ok((StatusCode::OK, json_body(&resp)?))
}

// ---------- 事件详情 / 列表 ----------

#[utoipa::path(
    get,
    path = "/api/v1/events/{eventId}",
    tag = "events",
    params(("eventId" = String, Path, description = "事件 ID")),
    responses(
        (status = 200, description = "事件详情（含活动成员与关联依据）", body = EventDetailResp),
        (status = 404, description = "事件不存在", body = crate::error::ErrorBody),
    )
)]
pub async fn get_event(
    State(pool): State<SqlitePool>,
    Path(event_id): Path<String>,
) -> Result<Json<EventDetailResp>, AppError> {
    let mut tx = pool.begin().await.map_err(internal_err)?;
    let event = fetch_event(&mut tx, &event_id).await?;
    let members = sqlx::query_as::<_, MemberRow>(
        "SELECT event_id, report_id, active, decided_by, rule_version, distance_m, time_diff_s, decided_at
         FROM event_members WHERE event_id = ? AND active = 1 ORDER BY decided_at, report_id",
    )
    .bind(&event_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(internal_err)?;

    let mut member_dtos = Vec::new();
    for m in &members {
        let report = fetch_report(&mut tx, &m.report_id).await?;
        member_dtos.push(MemberDto {
            report: report_dto(&report),
            link: link_dto(m),
        });
    }
    tx.rollback().await.map_err(internal_err)?;

    Ok(Json(EventDetailResp {
        event: event_dto(&event),
        members: member_dtos,
    }))
}

#[utoipa::path(
    get,
    path = "/api/v1/events",
    tag = "events",
    responses((status = 200, description = "事件列表", body = EventListResp))
)]
pub async fn list_events(State(pool): State<SqlitePool>) -> Result<Json<EventListResp>, AppError> {
    let rows = sqlx::query_as::<_, EventRow>(&format!(
        "SELECT {EVENT_COLS} FROM events ORDER BY created_at, id"
    ))
    .fetch_all(&pool)
    .await
    .map_err(internal_err)?;

    let mut events = Vec::new();
    for e in &rows {
        let (count,): (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM event_members WHERE event_id = ? AND active = 1")
                .bind(&e.id)
                .fetch_one(&pool)
                .await
                .map_err(internal_err)?;
        events.push(EventSummaryDto {
            event: event_dto(e),
            active_member_count: count,
        });
    }
    Ok(Json(EventListResp { events }))
}

// ---------- 关联解释 ----------

#[utoipa::path(
    get,
    path = "/api/v1/reports/{reportId}/correlation",
    tag = "correlation",
    params(("reportId" = String, Path, description = "报告 ID")),
    responses(
        (status = 200, description = "关联解释（当前归属 + 全量审计历史）", body = ExplanationResp),
        (status = 404, description = "报告不存在", body = crate::error::ErrorBody),
    )
)]
pub async fn get_explanation(
    State(pool): State<SqlitePool>,
    Path(report_id): Path<String>,
) -> Result<Json<ExplanationResp>, AppError> {
    let rule = current_rule();
    let mut tx = pool.begin().await.map_err(internal_err)?;
    fetch_report(&mut tx, &report_id).await?;
    let active = fetch_active_member(&mut tx, &report_id).await?;
    let excluded = is_excluded(&mut tx, &report_id).await?;
    let history = sqlx::query_as::<_, AuditRow>(
        "SELECT seq, report_id, event_id, from_event_id, command_id, action, decided_by, rule_version, distance_m, time_diff_s, reason, decided_at
         FROM correlation_audit WHERE report_id = ? ORDER BY seq",
    )
    .bind(&report_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(internal_err)?;
    tx.rollback().await.map_err(internal_err)?;

    Ok(Json(ExplanationResp {
        report_id,
        rule_version: rule.version.to_string(),
        window_seconds: rule.window_seconds,
        threshold_m: rule.threshold_m,
        current_assignment: active.as_ref().map(link_dto),
        excluded_from_auto: excluded,
        history: history
            .iter()
            .map(|a| AuditDto {
                seq: a.seq,
                action: a.action.clone(),
                event_id: a.event_id.clone(),
                from_event_id: a.from_event_id.clone(),
                command_id: a.command_id.clone(),
                decided_by: a.decided_by.clone(),
                rule_version: a.rule_version.clone(),
                distance_m: a.distance_m,
                time_diff_s: a.time_diff_s,
                reason: a.reason.clone(),
                decided_at: a.decided_at.clone(),
            })
            .collect(),
    }))
}

// ---------- 事件级拆分 ----------

#[utoipa::path(
    post,
    path = "/api/v1/events/{eventId}/split",
    tag = "correlation",
    request_body = EventSplitReq,
    params(
        ("eventId" = String, Path, description = "待拆分的事件 ID"),
        ("Idempotency-Key" = String, Header, description = "幂等键；重复提交回放首次的两个新事件 ID")
    ),
    responses(
        (status = 201, description = "拆分完成：原事件 superseded，各部分成为新活动事件", body = EventSplitResp),
        (status = 200, description = "幂等重放", body = EventSplitResp),
        (status = 400, description = "分区不合法", body = crate::error::ErrorBody),
        (status = 404, description = "事件不存在", body = crate::error::ErrorBody),
        (status = 409, description = "事件已非活动状态", body = crate::error::ErrorBody),
    )
)]
pub async fn split_event(
    State(pool): State<SqlitePool>,
    Path(event_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<EventSplitReq>,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let key = idem_key(&headers)?;
    // 纯校验先行：分区结构必须非空（语义校验在事务内基于真实成员集进行）。
    if req.parts.len() < 2 {
        return Err(AppError::InvalidSplitPartition(
            "at least two non-empty parts are required".into(),
        ));
    }
    let payload = json_body(&req)?;
    let endpoint = format!("POST /api/v1/events/{event_id}/split");
    match idempotency_gate(&pool, &key, &endpoint, &payload).await? {
        Idem::Replay(status, body) => Ok((status, Json(body))),
        Idem::Proceed(mut tx) => {
            let result = split_event_in_tx(&mut tx, &event_id, &req, &key).await;
            match result {
                Ok((status, body)) => {
                    idempotency_commit(tx, &key, status, &body).await?;
                    Ok((status, Json(body)))
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    Err(e)
                }
            }
        }
    }
}

async fn split_event_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    event_id: &str,
    req: &EventSplitReq,
    command_id: &str,
) -> Result<(StatusCode, Value), AppError> {
    let rule = current_rule();
    let event = fetch_event(tx, event_id).await?;
    if event.status != "open" {
        // 已被拆分（superseded）或关闭的事件不可再拆分；同 Idempotency-Key
        // 的重放走幂等门，不会到达这里。
        return Err(AppError::EventNotActive(event_id.to_string()));
    }
    // 拆分家族：级联拆分时继承原家族，首次拆分时以原事件 ID 为家族。
    // 合并命令据此实施拆分保护（同族事件不得合并）。
    let split_family_id = event
        .split_family_id
        .clone()
        .unwrap_or_else(|| event.id.clone());

    // 原事件当前活动成员。
    let members = sqlx::query_as::<_, MemberRow>(
        "SELECT event_id, report_id, active, decided_by, rule_version, distance_m, time_diff_s, decided_at
         FROM event_members WHERE event_id = ? AND active = 1 ORDER BY decided_at, report_id",
    )
    .bind(event_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal_err)?;
    let member_ids: HashSet<&str> = members.iter().map(|m| m.report_id.as_str()).collect();

    // 分区校验：每部分非空、报告必须是活动成员、跨部分不重复、并集恰好覆盖全部活动成员。
    let mut covered: HashSet<&str> = HashSet::new();
    for (idx, part) in req.parts.iter().enumerate() {
        if part.report_ids.is_empty() {
            return Err(AppError::InvalidSplitPartition(format!(
                "part {idx} must not be empty"
            )));
        }
        for rid in &part.report_ids {
            if !member_ids.contains(rid.as_str()) {
                return Err(AppError::InvalidSplitPartition(format!(
                    "report {rid} is not an active member of event {event_id}"
                )));
            }
            if !covered.insert(rid.as_str()) {
                return Err(AppError::InvalidSplitPartition(format!(
                    "report {rid} appears in more than one part"
                )));
            }
        }
    }
    if covered.len() != member_ids.len() {
        return Err(AppError::InvalidSplitPartition(
            "parts must cover every active member exactly once".into(),
        ));
    }

    let mut new_events: Vec<NewEventDto> = Vec::new();
    for (idx, part) in req.parts.iter().enumerate() {
        // 先停用旧归属，再写入新归属（部分唯一索引要求同一报告全库至多一个活动归属）。
        for rid in &part.report_ids {
            sqlx::query("UPDATE event_members SET active = 0 WHERE event_id = ? AND report_id = ?")
                .bind(event_id)
                .bind(rid)
                .execute(&mut **tx)
                .await
                .map_err(internal_err)?;
        }

        let new_event_id = format!("EVT-{}", Uuid::new_v4());
        let title = format!("拆分自 {event_id}（第 {} 部分）", idx + 1);
        sqlx::query(
            "INSERT INTO events (id, title, status, origin_event_id, split_family_id)
             VALUES (?, ?, 'open', ?, ?)",
        )
        .bind(&new_event_id)
        .bind(&title)
        .bind(event_id)
        .bind(&split_family_id)
        .execute(&mut **tx)
        .await
        .map_err(internal_err)?;

        // 部分内成员按 (发生时间, ID) 确定性排序：首成员为新事件锚点（无距离/时间差），
        // 其余成员记录到部分内最近先行成员的实际距离与时间差。
        let mut part_reports = Vec::new();
        for rid in &part.report_ids {
            part_reports.push(fetch_report(tx, rid).await?);
        }
        part_reports.sort_by(|a, b| {
            a.occurred_at
                .cmp(&b.occurred_at)
                .then_with(|| a.id.cmp(&b.id))
        });

        let mut earlier: Vec<Obs> = Vec::new();
        for r in &part_reports {
            let obs = to_obs(r)?;
            let (distance_m, time_diff_s, action) = match nearest_hit(&obs, &earlier) {
                Some(hit) => (Some(hit.distance_m), Some(hit.time_diff_s), "split_move"),
                None => (None, None, "split_seed_event"),
            };
            upsert_membership(
                tx,
                &new_event_id,
                &r.id,
                "manual",
                rule.version,
                distance_m,
                time_diff_s,
            )
            .await?;
            insert_audit(
                tx,
                AuditEntry {
                    report_id: &r.id,
                    event_id: Some(&new_event_id),
                    from_event_id: Some(event_id),
                    command_id: Some(command_id),
                    action,
                    decided_by: "manual",
                    rule_version: rule.version,
                    distance_m,
                    time_diff_s,
                    reason: req.reason.as_deref(),
                },
            )
            .await?;
            earlier.push(obs);
        }
        new_events.push(NewEventDto {
            event_id: new_event_id,
            report_ids: part_reports.iter().map(|r| r.id.clone()).collect(),
        });
    }

    // 原事件进入 superseded：自动关联与候选查询只扫描 status='open' 的事件，
    // 因此它不会再被后续自动任务使用，拆分边界不会被自动合并跨越。
    sqlx::query("UPDATE events SET status = 'superseded' WHERE id = ?")
        .bind(event_id)
        .execute(&mut **tx)
        .await
        .map_err(internal_err)?;

    let resp = EventSplitResp {
        original_event_id: event_id.to_string(),
        original_status: "superseded".to_string(),
        reason: req.reason.clone(),
        rule_version: rule.version.to_string(),
        new_events,
    };
    Ok((StatusCode::CREATED, json_body(&resp)?))
}

// ---------- 事件合并 ----------

#[utoipa::path(
    post,
    path = "/api/v1/correlations/merge",
    tag = "correlation",
    request_body = EventMergeReq,
    params(("Idempotency-Key" = String, Header, description = "幂等键（命令 ID，写入审计）")),
    responses(
        (status = 201, description = "合并完成：源事件 superseded，成员迁入新活动事件", body = EventMergeResp),
        (status = 200, description = "幂等重放", body = EventMergeResp),
        (status = 400, description = "请求不合法", body = crate::error::ErrorBody),
        (status = 404, description = "事件不存在", body = crate::error::ErrorBody),
        (status = 409, description = "事件非活动 / 拆分保护拒绝", body = crate::error::ErrorBody),
    )
)]
pub async fn merge_events(
    State(pool): State<SqlitePool>,
    headers: HeaderMap,
    Json(req): Json<EventMergeReq>,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let key = idem_key(&headers)?;
    // 纯校验先行：至少两个互不重复的事件 ID。
    let distinct: HashSet<&str> = req.event_ids.iter().map(String::as_str).collect();
    if req.event_ids.len() < 2 || distinct.len() != req.event_ids.len() {
        return Err(AppError::InvalidRequest(
            "event_ids must contain at least two distinct event ids".into(),
        ));
    }
    let payload = json_body(&req)?;
    match idempotency_gate(&pool, &key, "POST /api/v1/correlations/merge", &payload).await? {
        Idem::Replay(status, body) => Ok((status, Json(body))),
        Idem::Proceed(mut tx) => {
            let result = merge_events_in_tx(&mut tx, &req, &key).await;
            match result {
                Ok((status, body)) => {
                    idempotency_commit(tx, &key, status, &body).await?;
                    Ok((status, Json(body)))
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    Err(e)
                }
            }
        }
    }
}

async fn merge_events_in_tx(
    tx: &mut Transaction<'_, Sqlite>,
    req: &EventMergeReq,
    command_id: &str,
) -> Result<(StatusCode, Value), AppError> {
    let rule = current_rule();
    // 确定性处理顺序：与调用方传入顺序无关。
    let mut event_ids = req.event_ids.clone();
    event_ids.sort();

    let mut events = Vec::with_capacity(event_ids.len());
    for id in &event_ids {
        let e = fetch_event(tx, id).await?;
        if e.status != "open" {
            return Err(AppError::EventNotActive(id.clone()));
        }
        events.push(e);
    }

    // 拆分保护：任意两个源事件共享同一拆分家族即拒绝（防止撤销人工拆分边界）。
    // 与执行顺序无关：家族集合校验是纯函数。
    let mut families: HashSet<&str> = HashSet::new();
    for e in &events {
        if let Some(f) = e.split_family_id.as_deref() {
            if !families.insert(f) {
                let conflicting: Vec<String> = events
                    .iter()
                    .filter(|x| x.split_family_id.as_deref() == Some(f))
                    .map(|x| x.id.clone())
                    .collect();
                return Err(AppError::MergeSplitProtected {
                    family: f.to_string(),
                    event_ids: conflicting,
                });
            }
        }
    }
    // 合并结果继承家族：恰好一个非空家族时继承，否则无家族。
    let merged_family: Option<String> = match families.len() {
        1 => events
            .iter()
            .find_map(|e| e.split_family_id.clone())
            .filter(|f| families.contains(f.as_str())),
        _ => None,
    };

    let merged_id = format!("EVT-{}", Uuid::new_v4());
    let title = format!("合并自 {}", event_ids.join(" + "));
    sqlx::query(
        "INSERT INTO events (id, title, status, origin_event_id, split_family_id)
         VALUES (?, ?, 'open', NULL, ?)",
    )
    .bind(&merged_id)
    .bind(&title)
    .bind(&merged_family)
    .execute(&mut **tx)
    .await
    .map_err(internal_err)?;

    // 全部源事件的活动成员，按 (发生时间, ID) 全局确定性排序后迁入：
    // 首成员为合并事件锚点（无距离/时间差），其余记录到最近先行成员的实际值。
    let mut all_members: Vec<(String, ReportRow)> = Vec::new(); // (源事件 ID, 报告)
    for e in &events {
        let rows = sqlx::query_as::<_, ReportRow>(&format!(
            "SELECT {REPORT_COLS} FROM reports r
                 JOIN event_members m ON m.report_id = r.id
                 WHERE m.event_id = ? AND m.active = 1"
        ))
        .bind(&e.id)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal_err)?;
        for r in rows {
            all_members.push((e.id.clone(), r));
        }
    }
    all_members.sort_by(|(_, a), (_, b)| {
        a.occurred_at
            .cmp(&b.occurred_at)
            .then_with(|| a.id.cmp(&b.id))
    });

    // 先停用源事件的全部旧归属（部分唯一索引：一条报告全库至多一个活动归属）。
    for e in &events {
        sqlx::query("UPDATE event_members SET active = 0 WHERE event_id = ? AND active = 1")
            .bind(&e.id)
            .execute(&mut **tx)
            .await
            .map_err(internal_err)?;
    }

    let mut earlier: Vec<Obs> = Vec::new();
    for (from_event_id, r) in &all_members {
        let obs = to_obs(r)?;
        let (distance_m, time_diff_s, action) = match nearest_hit(&obs, &earlier) {
            Some(hit) => (Some(hit.distance_m), Some(hit.time_diff_s), "merge_move"),
            None => (None, None, "merge_seed_event"),
        };
        upsert_membership(
            tx,
            &merged_id,
            &r.id,
            "manual",
            rule.version,
            distance_m,
            time_diff_s,
        )
        .await?;
        insert_audit(
            tx,
            AuditEntry {
                report_id: &r.id,
                event_id: Some(&merged_id),
                from_event_id: Some(from_event_id),
                command_id: Some(command_id),
                action,
                decided_by: "manual",
                rule_version: rule.version,
                distance_m,
                time_diff_s,
                reason: req.reason.as_deref(),
            },
        )
        .await?;
        earlier.push(obs);
    }

    // 源事件进入 superseded，不再参与自动关联。
    for e in &events {
        sqlx::query("UPDATE events SET status = 'superseded' WHERE id = ?")
            .bind(&e.id)
            .execute(&mut **tx)
            .await
            .map_err(internal_err)?;
    }

    let member_count = i64::try_from(all_members.len()).unwrap_or(i64::MAX);
    let resp = EventMergeResp {
        merged_event_id: merged_id,
        merged_from_event_ids: event_ids,
        member_count,
        reason: req.reason.clone(),
        rule_version: rule.version.to_string(),
    };
    Ok((StatusCode::CREATED, json_body(&resp)?))
}
