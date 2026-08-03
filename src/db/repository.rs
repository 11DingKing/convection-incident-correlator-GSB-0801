//! 仓储层：封装 SQL，强制事务边界与活动归属唯一约束。

use crate::domain::error::{AppResult, DomainError};
use crate::domain::models::{to_rfc3339, Correlation, Incident, MatchKind, Report};
use chrono::{DateTime, Utc};
use sqlx::{Row, SqlitePool};
use uuid::Uuid;

#[derive(Clone)]
pub struct Repository {
    pool: SqlitePool,
}

impl Repository {
    #[must_use]
    pub const fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn insert_report(&self, report: &Report) -> AppResult<()> {
        sqlx::query(
            r"
            INSERT INTO reports (id, source, category, description, lng, lat, occurred_at, received_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ",
        )
        .bind(&report.id)
        .bind(&report.source)
        .bind(&report.category)
        .bind(&report.description)
        .bind(report.lng)
        .bind(report.lat)
        .bind(to_rfc3339(report.occurred_at))
        .bind(to_rfc3339(report.received_at))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_report(&self, id: &str) -> AppResult<Report> {
        let row = sqlx::query(
            r"
            SELECT id, source, category, description, lng, lat, occurred_at, received_at
            FROM reports WHERE id = ?
            ",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| DomainError::ReportNotFound(id.to_owned()))?;
        row_to_report(&row)
    }

    pub async fn list_reports(&self) -> AppResult<Vec<Report>> {
        let rows = sqlx::query(
            r"
            SELECT id, source, category, description, lng, lat, occurred_at, received_at
            FROM reports ORDER BY occurred_at ASC, id ASC
            ",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(row_to_report).collect()
    }

    /// 获取报告当前活动归属（若有）。
    pub async fn active_correlation(&self, report_id: &str) -> AppResult<Option<Correlation>> {
        let row = sqlx::query(
            r"
            SELECT id, incident_id, report_id, distance_meters, time_delta_seconds,
                   rule_version, match_kind, active, created_at
            FROM correlations
            WHERE report_id = ? AND active = 1
            ",
        )
        .bind(report_id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|r| row_to_correlation(&r)).transpose()
    }

    pub async fn get_incident(&self, id: &str) -> AppResult<Incident> {
        let row = sqlx::query(
            r"
            SELECT id, anchor_report_id, created_at, status, superseded_at
            FROM incidents WHERE id = ?
            ",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| DomainError::IncidentNotFound(id.to_owned()))?;
        Ok(Incident {
            id: row.try_get("id")?,
            anchor_report_id: row.try_get("anchor_report_id")?,
            created_at: parse_dt(row.try_get("created_at")?)?,
            status: crate::domain::models::IncidentStatus::from_db(row.try_get("status")?)?,
            superseded_at: row
                .try_get::<Option<&str>, _>("superseded_at")?
                .map(parse_dt)
                .transpose()?,
        })
    }

    pub async fn list_incident_reports(
        &self,
        incident_id: &str,
    ) -> AppResult<Vec<(Correlation, Report)>> {
        // active 事件只看活动关联；superseded 事件展示其被作废前的历史关联。
        let rows = sqlx::query(
            r"
            SELECT c.id AS c_id, c.incident_id, c.report_id, c.distance_meters,
                   c.time_delta_seconds, c.rule_version, c.match_kind, c.active,
                   c.created_at AS c_created_at,
                   r.id AS r_id, r.source, r.category, r.description, r.lng, r.lat,
                   r.occurred_at, r.received_at
            FROM correlations c
            JOIN reports r ON r.id = c.report_id
            WHERE c.incident_id = ?
              AND c.active = CASE
                WHEN (SELECT status FROM incidents WHERE id = ?) = 'active' THEN 1
                ELSE 0
              END
            ORDER BY r.occurred_at ASC, r.id ASC
            ",
        )
        .bind(incident_id)
        .bind(incident_id)
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            let corr = Correlation {
                id: row.try_get("c_id")?,
                incident_id: row.try_get("incident_id")?,
                report_id: row.try_get("report_id")?,
                distance_meters: row.try_get("distance_meters")?,
                time_delta_seconds: row.try_get("time_delta_seconds")?,
                rule_version: row.try_get("rule_version")?,
                match_kind: MatchKind::from_db(row.try_get("match_kind")?)?,
                active: row.try_get::<bool, _>("active")?,
                created_at: parse_dt(row.try_get("c_created_at")?)?,
            };
            let report = Report {
                id: row.try_get("r_id")?,
                source: row.try_get("source")?,
                category: row.try_get("category")?,
                description: row.try_get("description")?,
                lng: row.try_get("lng")?,
                lat: row.try_get("lat")?,
                occurred_at: parse_dt(row.try_get("occurred_at")?)?,
                received_at: parse_dt(row.try_get("received_at")?)?,
            };
            out.push((corr, report));
        }
        Ok(out)
    }

    /// 列出事件。`active_only=true` 时只返回未被拆分作废的事件（供自动关联候选使用）。
    pub async fn list_incidents_filtered(&self, active_only: bool) -> AppResult<Vec<Incident>> {
        let sql = if active_only {
            r"SELECT id, anchor_report_id, created_at, status, superseded_at
               FROM incidents WHERE status = 'active' ORDER BY created_at ASC"
        } else {
            r"SELECT id, anchor_report_id, created_at, status, superseded_at
               FROM incidents ORDER BY created_at ASC"
        };
        let rows = sqlx::query(sql).fetch_all(&self.pool).await?;
        rows.iter()
            .map(|row| {
                Ok(Incident {
                    id: row.try_get("id")?,
                    anchor_report_id: row.try_get("anchor_report_id")?,
                    created_at: parse_dt(row.try_get("created_at")?)?,
                    status: crate::domain::models::IncidentStatus::from_db(row.try_get("status")?)?,
                    superseded_at: row
                        .try_get::<Option<&str>, _>("superseded_at")?
                        .map(parse_dt)
                        .transpose()?,
                })
            })
            .collect()
    }

    /// 判断是否存在人工拆分锁，阻止自动重新合并到同一事件。
    pub async fn has_split_lock(&self, incident_id: &str, report_id: &str) -> AppResult<bool> {
        let v: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM split_locks WHERE incident_id = ? AND report_id = ?",
        )
        .bind(incident_id)
        .bind(report_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(v > 0)
    }

    pub async fn correlation_history(&self, report_id: &str) -> AppResult<Vec<Correlation>> {
        let rows = sqlx::query(
            r"
            SELECT id, incident_id, report_id, distance_meters, time_delta_seconds,
                   rule_version, match_kind, active, created_at
            FROM correlations
            WHERE report_id = ?
            ORDER BY id ASC
            ",
        )
        .bind(report_id)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(row_to_correlation).collect()
    }

    pub async fn save_idempotency(
        &self,
        key: &str,
        request_hash: &str,
        status: u16,
        body: &str,
    ) -> AppResult<()> {
        sqlx::query(
            r"
            INSERT OR IGNORE INTO idempotency_keys
                (idempotency_key, request_hash, response_status, response_body, created_at)
            VALUES (?, ?, ?, ?, ?)
            ",
        )
        .bind(key)
        .bind(request_hash)
        .bind(i64::from(status))
        .bind(body)
        .bind(to_rfc3339(Utc::now()))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_idempotency(&self, key: &str) -> AppResult<Option<(String, u16, String)>> {
        let row = sqlx::query(
            r"
            SELECT request_hash, response_status, response_body
            FROM idempotency_keys WHERE idempotency_key = ?
            ",
        )
        .bind(key)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            Some(r) => {
                let status: i64 = r.try_get("response_status")?;
                Ok(Some((
                    r.try_get("request_hash")?,
                    u16::try_from(status)
                        .map_err(|_| DomainError::Internal("bad stored status".into()))?,
                    r.try_get("response_body")?,
                )))
            }
            None => Ok(None),
        }
    }

    pub async fn upsert_rule_version(
        &self,
        version: &str,
        window_seconds: i64,
        distance_meters: f64,
        description: &str,
    ) -> AppResult<()> {
        sqlx::query(
            r"
            INSERT INTO rule_versions (version, window_seconds, distance_meters, description, created_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(version) DO UPDATE SET
                window_seconds = excluded.window_seconds,
                distance_meters = excluded.distance_meters,
                description = excluded.description
            ",
        )
        .bind(version)
        .bind(window_seconds)
        .bind(distance_meters)
        .bind(description)
        .bind(to_rfc3339(Utc::now()))
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

fn parse_dt(s: &str) -> AppResult<DateTime<Utc>> {
    crate::domain::models::parse_rfc3339(s)
}

fn row_to_report(row: &sqlx::sqlite::SqliteRow) -> AppResult<Report> {
    Ok(Report {
        id: row.try_get("id")?,
        source: row.try_get("source")?,
        category: row.try_get("category")?,
        description: row.try_get("description")?,
        lng: row.try_get("lng")?,
        lat: row.try_get("lat")?,
        occurred_at: parse_dt(row.try_get("occurred_at")?)?,
        received_at: parse_dt(row.try_get("received_at")?)?,
    })
}

fn row_to_correlation(row: &sqlx::sqlite::SqliteRow) -> AppResult<Correlation> {
    Ok(Correlation {
        id: row.try_get("id")?,
        incident_id: row.try_get("incident_id")?,
        report_id: row.try_get("report_id")?,
        distance_meters: row.try_get("distance_meters")?,
        time_delta_seconds: row.try_get("time_delta_seconds")?,
        rule_version: row.try_get("rule_version")?,
        match_kind: MatchKind::from_db(row.try_get("match_kind")?)?,
        active: row.try_get::<bool, _>("active")?,
        created_at: parse_dt(row.try_get("created_at")?)?,
    })
}

/// 在单个事务中把报告并入事件。幂等：若已在同一事件则返回已有记录；
/// 若已在别的事件，返回 ReportAlreadyAssigned（由部分唯一索引兜底）。
#[allow(clippy::too_many_arguments)]
pub async fn attach_report(
    pool: &SqlitePool,
    incident_id: &str,
    report: &Report,
    distance_meters: f64,
    time_delta_seconds: i64,
    rule_version: &str,
    match_kind: MatchKind,
    now: DateTime<Utc>,
) -> AppResult<Correlation> {
    let mut tx = pool.begin().await?;

    // 若已存在活动归属且就是该事件，幂等返回
    let existing: Option<(i64,)> = sqlx::query_as(
        "SELECT id FROM correlations WHERE incident_id = ? AND report_id = ? AND active = 1",
    )
    .bind(incident_id)
    .bind(&report.id)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((id,)) = existing {
        tx.commit().await?;
        return Ok(Correlation {
            id,
            incident_id: incident_id.to_owned(),
            report_id: report.id.clone(),
            distance_meters,
            time_delta_seconds,
            rule_version: rule_version.to_owned(),
            match_kind,
            active: true,
            created_at: now,
        });
    }

    let id: i64 = sqlx::query(
        r"
        INSERT INTO correlations
            (incident_id, report_id, distance_meters, time_delta_seconds,
             rule_version, match_kind, active, created_at)
        VALUES (?, ?, ?, ?, ?, ?, 1, ?)
        ",
    )
    .bind(incident_id)
    .bind(&report.id)
    .bind(distance_meters)
    .bind(time_delta_seconds)
    .bind(rule_version)
    .bind(match_kind.as_str())
    .bind(to_rfc3339(now))
    .execute(&mut *tx)
    .await?
    .last_insert_rowid();

    tx.commit().await?;

    Ok(Correlation {
        id,
        incident_id: incident_id.to_owned(),
        report_id: report.id.clone(),
        distance_meters,
        time_delta_seconds,
        rule_version: rule_version.to_owned(),
        match_kind,
        active: true,
        created_at: now,
    })
}

/// 创建新事件，以 report 为锚点（match_kind=anchor, distance=0, delta=0）。
pub async fn create_incident_with_anchor(
    pool: &SqlitePool,
    report: &Report,
    rule_version: &str,
    now: DateTime<Utc>,
) -> AppResult<(Incident, Correlation)> {
    let incident_id = Uuid::new_v4().to_string();
    let mut tx = pool.begin().await?;

    sqlx::query("INSERT INTO incidents (id, anchor_report_id, created_at, status) VALUES (?, ?, ?, 'active')")
        .bind(&incident_id)
        .bind(&report.id)
        .bind(to_rfc3339(now))
        .execute(&mut *tx)
        .await?;

    let corr_id = sqlx::query(
        r"
        INSERT INTO correlations
            (incident_id, report_id, distance_meters, time_delta_seconds,
             rule_version, match_kind, active, created_at)
        VALUES (?, ?, 0.0, 0, ?, 'anchor', 1, ?)
        ",
    )
    .bind(&incident_id)
    .bind(&report.id)
    .bind(rule_version)
    .bind(to_rfc3339(now))
    .execute(&mut *tx)
    .await?
    .last_insert_rowid();

    tx.commit().await?;

    let incident = Incident {
        id: incident_id,
        anchor_report_id: report.id.clone(),
        created_at: now,
        status: crate::domain::models::IncidentStatus::Active,
        superseded_at: None,
    };
    let correlation = Correlation {
        id: corr_id,
        incident_id: incident.id.clone(),
        report_id: report.id.clone(),
        distance_meters: 0.0,
        time_delta_seconds: 0,
        rule_version: rule_version.to_owned(),
        match_kind: MatchKind::Anchor,
        active: true,
        created_at: now,
    };
    Ok((incident, correlation))
}

/// 人工拆分：把指定报告从事件中移除（作废活动关联），并写入 split_lock，
/// 使后续自动关联不会把该报告重新并入同一事件。被拆出的报告成为新事件锚点。
pub async fn split_report(
    pool: &SqlitePool,
    incident_id: &str,
    report_id: &str,
    rule_version: &str,
    now: DateTime<Utc>,
) -> AppResult<Incident> {
    let mut tx = pool.begin().await?;

    let existing: Option<(i64,)> = sqlx::query_as(
        "SELECT id FROM correlations WHERE incident_id = ? AND report_id = ? AND active = 1",
    )
    .bind(incident_id)
    .bind(report_id)
    .fetch_optional(&mut *tx)
    .await?;
    if existing.is_none() {
        return Err(DomainError::IncidentNotFound(format!(
            "active correlation for report {report_id} in incident {incident_id} not found"
        )));
    }

    sqlx::query(
        r"
        UPDATE correlations
        SET active = 0, superseded_at = ?
        WHERE incident_id = ? AND report_id = ? AND active = 1
        ",
    )
    .bind(to_rfc3339(now))
    .bind(incident_id)
    .bind(report_id)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "INSERT OR IGNORE INTO split_locks (incident_id, report_id, created_at) VALUES (?, ?, ?)",
    )
    .bind(incident_id)
    .bind(report_id)
    .bind(to_rfc3339(now))
    .execute(&mut *tx)
    .await?;

    let new_incident_id = Uuid::new_v4().to_string();
    sqlx::query("INSERT INTO incidents (id, anchor_report_id, created_at, status) VALUES (?, ?, ?, 'active')")
        .bind(&new_incident_id)
        .bind(report_id)
        .bind(to_rfc3339(now))
        .execute(&mut *tx)
        .await?;

    sqlx::query(
        r"
        INSERT INTO correlations
            (incident_id, report_id, distance_meters, time_delta_seconds,
             rule_version, match_kind, active, created_at)
        VALUES (?, ?, 0.0, 0, ?, 'anchor', 1, ?)
        ",
    )
    .bind(&new_incident_id)
    .bind(report_id)
    .bind(rule_version)
    .bind(to_rfc3339(now))
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(Incident {
        id: new_incident_id,
        anchor_report_id: report_id.to_owned(),
        created_at: now,
        status: crate::domain::models::IncidentStatus::Active,
        superseded_at: None,
    })
}

/// 人工合并：把报告并入已存在事件（绕过规则但仍写留痕）。
pub async fn manual_attach(
    pool: &SqlitePool,
    incident_id: &str,
    report: &Report,
    anchor: &Report,
    rule_version: &str,
    now: DateTime<Utc>,
) -> AppResult<Correlation> {
    let distance = crate::domain::geo::haversine_m(report.point()?, anchor.point()?);
    let delta = (report.occurred_at - anchor.occurred_at)
        .num_seconds()
        .abs();
    attach_report(
        pool,
        incident_id,
        report,
        distance,
        delta,
        rule_version,
        MatchKind::Manual,
        now,
    )
    .await
}

/// 批量拆分结果：原事件被置为 superseded，产生若干新事件。
pub struct BatchSplitOutcome {
    pub source_incident_id: String,
    pub new_incidents: Vec<Incident>,
}

/// 在单个事务里把一个活动事件拆成多个新事件：
/// - 校验 source 事件存在且为 active；
/// - 校验每个目标组的报告当前都归属 source 事件；
/// - source 事件置 superseded，其所有活动关联作废；
/// - 每个组以组内最早报告为锚点创建新事件，其余报告以 manual 留痕并入；
/// - 对每个被拆出的 (source, report) 写入 split_lock，阻止自动重并；
/// - 若提供幂等键，在同一事务里原子写入完整响应 JSON（含新事件 ID）。
///
/// 返回的 Incident 列表顺序与 groups 顺序一致。
pub async fn batch_split(
    pool: &SqlitePool,
    source_incident_id: &str,
    groups: &[Vec<String>],
    rule_version: &str,
    now: DateTime<Utc>,
    command_id: &str,
    idempotency_hash: Option<&str>,
) -> AppResult<BatchSplitOutcome> {
    let mut tx = pool.begin().await?;

    // 校验 source
    let source: Option<(String, String)> =
        sqlx::query_as("SELECT id, status FROM incidents WHERE id = ?")
            .bind(source_incident_id)
            .fetch_optional(&mut *tx)
            .await?;
    let (source_id, source_status) =
        source.ok_or_else(|| DomainError::IncidentNotFound(source_incident_id.to_owned()))?;
    if source_status != "active" {
        return Err(DomainError::IncidentNotFound(format!(
            "source incident {source_incident_id} is not active (status={source_status})"
        )));
    }

    // 收集所有组成员并校验当前归属
    let mut all_group_reports: Vec<(usize, String)> = Vec::new();
    for (idx, g) in groups.iter().enumerate() {
        if g.is_empty() {
            return Err(DomainError::MissingField(format!("group[{idx}] is empty")));
        }
        for rid in g {
            all_group_reports.push((idx, rid.clone()));
        }
    }
    if all_group_reports.is_empty() {
        return Err(DomainError::MissingField("groups".into()));
    }

    // 查询当前活动归属并校验
    let mut current_assignments: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    for (_, rid) in &all_group_reports {
        let inc_id: Option<String> = sqlx::query_scalar(
            "SELECT incident_id FROM correlations WHERE report_id = ? AND active = 1",
        )
        .bind(rid)
        .fetch_optional(&mut *tx)
        .await?;
        let inc_id = inc_id.ok_or_else(|| {
            DomainError::ReportNotFound(format!("report {rid} has no active assignment"))
        })?;
        if inc_id != source_id {
            return Err(DomainError::ReportAlreadyAssigned(format!(
                "report {rid} is assigned to {inc_id}, not source {source_id}"
            )));
        }
        current_assignments.insert(rid.clone(), inc_id);
    }
    let _ = current_assignments;

    // 拉取所有相关报告
    let placeholders = std::iter::repeat("?")
        .take(all_group_reports.len())
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT id, source, category, description, lng, lat, occurred_at, received_at \
         FROM reports WHERE id IN ({placeholders})"
    );
    let mut q = sqlx::query(&sql);
    for (_, rid) in &all_group_reports {
        q = q.bind(rid);
    }
    let rows = q.fetch_all(&mut *tx).await?;
    let mut report_map: std::collections::HashMap<String, Report> =
        std::collections::HashMap::new();
    for row in &rows {
        let r = Report {
            id: row.try_get("id")?,
            source: row.try_get("source")?,
            category: row.try_get("category")?,
            description: row.try_get("description")?,
            lng: row.try_get("lng")?,
            lat: row.try_get("lat")?,
            occurred_at: parse_dt(row.try_get("occurred_at")?)?,
            received_at: parse_dt(row.try_get("received_at")?)?,
        };
        report_map.insert(r.id.clone(), r);
    }

    // source 事件作废
    sqlx::query("UPDATE incidents SET status = 'superseded', superseded_at = ? WHERE id = ?")
        .bind(to_rfc3339(now))
        .bind(&source_id)
        .execute(&mut *tx)
        .await?;

    // source 的所有活动关联作废（不只是这些报告，保留历史）
    sqlx::query(
        "UPDATE correlations SET active = 0, superseded_at = ? WHERE incident_id = ? AND active = 1",
    )
    .bind(to_rfc3339(now))
    .bind(&source_id)
    .execute(&mut *tx)
    .await?;

    // 为每个组创建新事件
    let mut new_incidents: Vec<Incident> = Vec::with_capacity(groups.len());
    for group in groups {
        // 组内按 occurred_at, id 排序，选锚点
        let mut sorted_reports: Vec<&Report> = group
            .iter()
            .map(|rid| {
                report_map
                    .get(rid)
                    .ok_or_else(|| DomainError::ReportNotFound(rid.clone()))
            })
            .collect::<AppResult<Vec<_>>>()?;
        sorted_reports.sort_by(|a, b| {
            a.occurred_at
                .cmp(&b.occurred_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        let anchor = sorted_reports[0];

        let new_id = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO incidents (id, anchor_report_id, created_at, status) VALUES (?, ?, ?, 'active')",
        )
        .bind(&new_id)
        .bind(&anchor.id)
        .bind(to_rfc3339(now))
        .execute(&mut *tx)
        .await?;

        // 锚点关联
        sqlx::query(
            "INSERT INTO correlations \
                (incident_id, report_id, distance_meters, time_delta_seconds, \
                 rule_version, match_kind, active, created_at) \
             VALUES (?, ?, 0.0, 0, ?, 'anchor', 1, ?)",
        )
        .bind(&new_id)
        .bind(&anchor.id)
        .bind(rule_version)
        .bind(to_rfc3339(now))
        .execute(&mut *tx)
        .await?;

        // 其余报告以 manual 并入，留痕实际距离/时间差（相对新锚点）
        for r in sorted_reports.iter().skip(1) {
            let dist = crate::domain::geo::haversine_m(anchor.point()?, r.point()?);
            let delta = (r.occurred_at - anchor.occurred_at).num_seconds().abs();
            sqlx::query(
                "INSERT INTO correlations \
                    (incident_id, report_id, distance_meters, time_delta_seconds, \
                     rule_version, match_kind, active, created_at) \
                 VALUES (?, ?, ?, ?, ?, 'manual', 1, ?)",
            )
            .bind(&new_id)
            .bind(&r.id)
            .bind(dist)
            .bind(delta)
            .bind(rule_version)
            .bind(to_rfc3339(now))
            .execute(&mut *tx)
            .await?;
        }

        // 对每个组成员写 split_lock，阻止自动重并回 source
        for rid in group {
            sqlx::query(
                "INSERT OR IGNORE INTO split_locks (incident_id, report_id, created_at) \
                 VALUES (?, ?, ?)",
            )
            .bind(&source_id)
            .bind(rid)
            .bind(to_rfc3339(now))
            .execute(&mut *tx)
            .await?;
        }

        new_incidents.push(Incident {
            id: new_id,
            anchor_report_id: anchor.id.clone(),
            created_at: now,
            status: crate::domain::models::IncidentStatus::Active,
            superseded_at: None,
        });
    }

    // 写拆分谱系（用于合并保护）
    for inc in &new_incidents {
        sqlx::query(
            "INSERT OR IGNORE INTO split_lineage \
                (source_incident_id, new_incident_id, command_id, created_at) \
             VALUES (?, ?, ?, ?)",
        )
        .bind(&source_id)
        .bind(&inc.id)
        .bind(command_id)
        .bind(to_rfc3339(now))
        .execute(&mut *tx)
        .await?;
    }

    // 原子写入幂等记录（在同一事务内，body 已含新事件 ID）
    if let Some(hash) = idempotency_hash {
        let new_views: Vec<serde_json::Value> = new_incidents
            .iter()
            .map(|inc| {
                serde_json::json!({
                    "id": inc.id,
                    "anchor_report_id": inc.anchor_report_id,
                    "created_at": to_rfc3339(inc.created_at),
                    "status": "active",
                    "superseded_at": null,
                    "report_count": groups.iter()
                        .find(|g| g.contains(&inc.anchor_report_id))
                        .map_or(0, |g| g.len()),
                })
            })
            .collect();
        let body_obj = serde_json::json!({
            "source_incident_id": source_id,
            "source_status": "superseded",
            "new_incidents": new_views,
            "idempotency_replayed": false,
        });
        let body =
            serde_json::to_string(&body_obj).map_err(|e| DomainError::Internal(e.to_string()))?;
        sqlx::query(
            "INSERT OR IGNORE INTO idempotency_keys \
                (idempotency_key, request_hash, response_status, response_body, created_at) \
             VALUES (?, ?, 200, ?, ?)",
        )
        .bind(command_id)
        .bind(hash)
        .bind(&body)
        .bind(to_rfc3339(now))
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;

    Ok(BatchSplitOutcome {
        source_incident_id: source_id,
        new_incidents,
    })
}

/// 合并结果。
pub struct MergeOutcome {
    pub new_incident: Incident,
    pub source_incident_ids: Vec<String>,
}

/// 查询两个事件是否共享同一拆分来源（即它们由同一次 split 产生）。
/// 返回 Some(source_incident_id, split_command_id) 表示受保护。
pub async fn find_split_protection(
    pool: &SqlitePool,
    a: &str,
    b: &str,
) -> AppResult<Option<(String, String)>> {
    let row: Option<(String, String)> = sqlx::query_as(
        r"
        SELECT la.source_incident_id, la.command_id
        FROM split_lineage la
        JOIN split_lineage lb
          ON la.source_incident_id = lb.source_incident_id
        WHERE la.new_incident_id = ? AND lb.new_incident_id = ?
        LIMIT 1
        ",
    )
    .bind(a)
    .bind(b)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// 在单个事务里合并多个活动事件：
/// - 校验所有源事件存在且为 active；
/// - 校验不存在拆分保护（任意两个事件共享同一 split 来源则拒绝）；
/// - 选最早报告作为新事件锚点；
/// - 源事件置 superseded，其活动关联作废；
/// - 新事件中所有报告以 manual 留痕（相对新锚点的距离/时间差）；
/// - 写入 incident_merges / merge_sources 审计；
/// - 原子写入幂等记录（成功或失败均记录，保证乱序重放一致）。
pub async fn merge_incidents(
    pool: &SqlitePool,
    command_id: &str,
    incident_ids: &[String],
    rule_version: &str,
    now: DateTime<Utc>,
    request_hash: &str,
) -> AppResult<MergeOutcome> {
    if incident_ids.len() < 2 {
        return Err(DomainError::MissingField(
            "incident_ids must contain at least 2".into(),
        ));
    }

    let mut tx = pool.begin().await?;

    // 加载并校验源事件
    let mut source_incidents: Vec<Incident> = Vec::with_capacity(incident_ids.len());
    for id in incident_ids {
        let row = sqlx::query(
            "SELECT id, anchor_report_id, created_at, status, superseded_at \
             FROM incidents WHERE id = ?",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| DomainError::IncidentNotFound(id.clone()))?;
        let status: String = row.try_get("status")?;
        if status != "active" {
            return Err(DomainError::IncidentNotFound(format!(
                "incident {id} is not active (status={status})"
            )));
        }
        source_incidents.push(Incident {
            id: row.try_get("id")?,
            anchor_report_id: row.try_get("anchor_report_id")?,
            created_at: parse_dt(row.try_get("created_at")?)?,
            status: crate::domain::models::IncidentStatus::Active,
            superseded_at: None,
        });
    }

    // 拆分保护：任意两两检查
    for i in 0..source_incidents.len() {
        for j in (i + 1)..source_incidents.len() {
            let a = &source_incidents[i];
            let b = &source_incidents[j];
            if let Some((_src, split_cmd)) =
                find_split_protection_in_tx(&mut tx, &a.id, &b.id).await?
            {
                let err = DomainError::SplitProtectionViolation(split_cmd.clone());
                record_merge_audit_error(
                    &mut tx,
                    command_id,
                    rule_version,
                    request_hash,
                    &err,
                    now,
                    incident_ids,
                )
                .await?;
                tx.commit().await?;
                return Err(err);
            }
        }
    }

    // 收集所有源事件的活动报告
    let mut all_reports: Vec<Report> = Vec::new();
    for inc in &source_incidents {
        let rows = sqlx::query(
            r"
            SELECT r.id, r.source, r.category, r.description, r.lng, r.lat,
                   r.occurred_at, r.received_at
            FROM correlations c
            JOIN reports r ON r.id = c.report_id
            WHERE c.incident_id = ? AND c.active = 1
            ",
        )
        .bind(&inc.id)
        .fetch_all(&mut *tx)
        .await?;
        for row in &rows {
            all_reports.push(Report {
                id: row.try_get("id")?,
                source: row.try_get("source")?,
                category: row.try_get("category")?,
                description: row.try_get("description")?,
                lng: row.try_get("lng")?,
                lat: row.try_get("lat")?,
                occurred_at: parse_dt(row.try_get("occurred_at")?)?,
                received_at: parse_dt(row.try_get("received_at")?)?,
            });
        }
    }
    if all_reports.is_empty() {
        return Err(DomainError::IncidentNotFound(
            "no active reports in source incidents".into(),
        ));
    }

    // 选最早报告作为新锚点
    all_reports.sort_by(|a, b| {
        a.occurred_at
            .cmp(&b.occurred_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    let anchor = all_reports[0].clone();

    // 创建新事件
    let new_id = Uuid::new_v4().to_string();
    sqlx::query(
        "INSERT INTO incidents (id, anchor_report_id, created_at, status) \
         VALUES (?, ?, ?, 'active')",
    )
    .bind(&new_id)
    .bind(&anchor.id)
    .bind(to_rfc3339(now))
    .execute(&mut *tx)
    .await?;

    // 先作废源事件及其活动关联（必须在插入新关联前，避免违反部分唯一索引）
    for inc in &source_incidents {
        sqlx::query("UPDATE incidents SET status = 'superseded', superseded_at = ? WHERE id = ?")
            .bind(to_rfc3339(now))
            .bind(&inc.id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE correlations SET active = 0, superseded_at = ? \
             WHERE incident_id = ? AND active = 1",
        )
        .bind(to_rfc3339(now))
        .bind(&inc.id)
        .execute(&mut *tx)
        .await?;
    }

    // 新事件关联：锚点 anchor，其余 manual，留痕距离/时间差
    for r in &all_reports {
        let (dist, delta, kind) = if r.id == anchor.id {
            (0.0_f64, 0_i64, "anchor")
        } else {
            let d = crate::domain::geo::haversine_m(anchor.point()?, r.point()?);
            let dt = (r.occurred_at - anchor.occurred_at).num_seconds().abs();
            (d, dt, "manual")
        };
        sqlx::query(
            "INSERT INTO correlations \
                (incident_id, report_id, distance_meters, time_delta_seconds, \
                 rule_version, match_kind, active, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, 1, ?)",
        )
        .bind(&new_id)
        .bind(&r.id)
        .bind(dist)
        .bind(delta)
        .bind(rule_version)
        .bind(kind)
        .bind(to_rfc3339(now))
        .execute(&mut *tx)
        .await?;
    }

    // 写审计：响应体必须完整（含 new_incident），保证重放反序列化成功
    let resp_obj = serde_json::json!({
        "command_id": command_id,
        "new_incident_id": new_id,
        "new_incident": {
            "id": new_id,
            "anchor_report_id": anchor.id,
            "created_at": to_rfc3339(now),
            "status": "active",
            "superseded_at": null,
            "report_count": all_reports.len(),
        },
        "source_incident_ids": incident_ids,
        "rule_version": rule_version,
        "status": "success",
        "idempotency_replayed": false,
    });
    let resp_body =
        serde_json::to_string(&resp_obj).map_err(|e| DomainError::Internal(e.to_string()))?;

    sqlx::query(
        "INSERT OR IGNORE INTO incident_merges \
            (command_id, new_incident_id, rule_version, status, error_code, \
             request_hash, response_body, created_at) \
         VALUES (?, ?, ?, 'success', NULL, ?, ?, ?)",
    )
    .bind(command_id)
    .bind(&new_id)
    .bind(rule_version)
    .bind(request_hash)
    .bind(&resp_body)
    .bind(to_rfc3339(now))
    .execute(&mut *tx)
    .await?;

    for (pos, sid) in incident_ids.iter().enumerate() {
        sqlx::query(
            "INSERT OR IGNORE INTO merge_sources (command_id, source_incident_id, position) \
             VALUES (?, ?, ?)",
        )
        .bind(command_id)
        .bind(sid)
        .bind(i64::try_from(pos).unwrap_or(0))
        .execute(&mut *tx)
        .await?;
    }

    // 同步写通用幂等表（供重复请求快速命中）
    sqlx::query(
        "INSERT OR IGNORE INTO idempotency_keys \
            (idempotency_key, request_hash, response_status, response_body, created_at) \
         VALUES (?, ?, 200, ?, ?)",
    )
    .bind(command_id)
    .bind(request_hash)
    .bind(&resp_body)
    .bind(to_rfc3339(now))
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(MergeOutcome {
        new_incident: Incident {
            id: new_id,
            anchor_report_id: anchor.id,
            created_at: now,
            status: crate::domain::models::IncidentStatus::Active,
            superseded_at: None,
        },
        source_incident_ids: incident_ids.to_vec(),
    })
}

async fn find_split_protection_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    a: &str,
    b: &str,
) -> AppResult<Option<(String, String)>> {
    let row: Option<(String, String)> = sqlx::query_as(
        r"
        SELECT la.source_incident_id, la.command_id
        FROM split_lineage la
        JOIN split_lineage lb
          ON la.source_incident_id = lb.source_incident_id
        WHERE la.new_incident_id = ? AND lb.new_incident_id = ?
        LIMIT 1
        ",
    )
    .bind(a)
    .bind(b)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row)
}

async fn record_merge_audit_error(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    command_id: &str,
    rule_version: &str,
    request_hash: &str,
    err: &DomainError,
    now: DateTime<Utc>,
    incident_ids: &[String],
) -> AppResult<()> {
    let err_body = serde_json::json!({
        "error_code": err.code().as_str(),
        "message": err.to_string(),
        "command_id": command_id,
        "status": "error",
    });
    let body_str =
        serde_json::to_string(&err_body).map_err(|e| DomainError::Internal(e.to_string()))?;
    sqlx::query(
        "INSERT OR IGNORE INTO incident_merges \
            (command_id, new_incident_id, rule_version, status, error_code, \
             request_hash, response_body, created_at) \
         VALUES (?, NULL, ?, 'error', ?, ?, ?, ?)",
    )
    .bind(command_id)
    .bind(rule_version)
    .bind(err.code().as_str())
    .bind(request_hash)
    .bind(&body_str)
    .bind(to_rfc3339(now))
    .execute(&mut **tx)
    .await?;
    for (pos, sid) in incident_ids.iter().enumerate() {
        sqlx::query(
            "INSERT OR IGNORE INTO merge_sources (command_id, source_incident_id, position) \
             VALUES (?, ?, ?)",
        )
        .bind(command_id)
        .bind(sid)
        .bind(i64::try_from(pos).unwrap_or(0))
        .execute(&mut **tx)
        .await?;
    }
    // 同步写幂等表，状态 409
    sqlx::query(
        "INSERT OR IGNORE INTO idempotency_keys \
            (idempotency_key, request_hash, response_status, response_body, created_at) \
         VALUES (?, ?, 409, ?, ?)",
    )
    .bind(command_id)
    .bind(request_hash)
    .bind(&body_str)
    .bind(to_rfc3339(now))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// 读取合并审计记录（成功/失败均返回）。
pub async fn get_merge_audit(
    pool: &SqlitePool,
    command_id: &str,
) -> AppResult<Option<(String, Option<String>, String, String)>> {
    let row: Option<(String, Option<String>, String, String)> = sqlx::query_as(
        "SELECT status, error_code, rule_version, response_body \
         FROM incident_merges WHERE command_id = ?",
    )
    .bind(command_id)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}
