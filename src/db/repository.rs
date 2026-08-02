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
            SELECT id, anchor_report_id, created_at FROM incidents WHERE id = ?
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
        })
    }

    pub async fn list_incident_reports(
        &self,
        incident_id: &str,
    ) -> AppResult<Vec<(Correlation, Report)>> {
        let rows = sqlx::query(
            r"
            SELECT c.id AS c_id, c.incident_id, c.report_id, c.distance_meters,
                   c.time_delta_seconds, c.rule_version, c.match_kind, c.active,
                   c.created_at AS c_created_at,
                   r.id AS r_id, r.source, r.category, r.description, r.lng, r.lat,
                   r.occurred_at, r.received_at
            FROM correlations c
            JOIN reports r ON r.id = c.report_id
            WHERE c.incident_id = ? AND c.active = 1
            ORDER BY r.occurred_at ASC, r.id ASC
            ",
        )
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

    pub async fn list_incidents(&self) -> AppResult<Vec<Incident>> {
        let rows = sqlx::query(
            r"SELECT id, anchor_report_id, created_at FROM incidents ORDER BY created_at ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(Incident {
                    id: row.try_get("id")?,
                    anchor_report_id: row.try_get("anchor_report_id")?,
                    created_at: parse_dt(row.try_get("created_at")?)?,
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

    sqlx::query("INSERT INTO incidents (id, anchor_report_id, created_at) VALUES (?, ?, ?)")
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
    sqlx::query("INSERT INTO incidents (id, anchor_report_id, created_at) VALUES (?, ?, ?)")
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
