use chrono::Utc;
use sqlx::{Row, SqlitePool};
use uuid::Uuid;

use super::models::*;
use crate::domain::{format_rfc3339_utc, CorrelationDecision, CorrelationRule, Incident, Report};

type Tx = sqlx::Transaction<'static, sqlx::Sqlite>;

// ---------------------------------------------------------------------------
// Reports
// ---------------------------------------------------------------------------

pub async fn insert_report(tx: &mut Tx, report: &Report) -> Result<(), sqlx::Error> {
    let raw = report.raw_payload.as_ref().map(|v| v.to_string());
    sqlx::query(
        r#"INSERT INTO reports
           (id, code, source, incident_time, longitude, latitude, report_type,
            description, raw_payload, idempotency_key, created_at)
           VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"#,
    )
    .bind(report.id.to_string())
    .bind(&report.code)
    .bind(&report.source)
    .bind(format_rfc3339_utc(report.incident_time))
    .bind(report.coords.longitude)
    .bind(report.coords.latitude)
    .bind(&report.report_type)
    .bind(&report.description)
    .bind(raw)
    .bind(&report.idempotency_key)
    .bind(format_rfc3339_utc(report.created_at))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn get_report(pool: &SqlitePool, id: Uuid) -> Result<Option<ReportRow>, sqlx::Error> {
    sqlx::query_as::<_, ReportRow>("SELECT * FROM reports WHERE id = ?1")
        .bind(id.to_string())
        .fetch_optional(pool)
        .await
}

pub async fn get_report_tx(tx: &mut Tx, id: Uuid) -> Result<Option<ReportRow>, sqlx::Error> {
    sqlx::query_as::<_, ReportRow>("SELECT * FROM reports WHERE id = ?1")
        .bind(id.to_string())
        .fetch_optional(&mut **tx)
        .await
}

pub async fn get_report_by_code_tx(
    tx: &mut Tx,
    code: &str,
) -> Result<Option<ReportRow>, sqlx::Error> {
    sqlx::query_as::<_, ReportRow>("SELECT * FROM reports WHERE code = ?1")
        .bind(code)
        .fetch_optional(&mut **tx)
        .await
}

pub async fn get_report_by_idempotency_key(
    pool: &SqlitePool,
    key: &str,
) -> Result<Option<ReportRow>, sqlx::Error> {
    sqlx::query_as::<_, ReportRow>("SELECT * FROM reports WHERE idempotency_key = ?1")
        .bind(key)
        .fetch_optional(pool)
        .await
}

pub async fn get_report_by_idempotency_key_tx(
    tx: &mut Tx,
    key: &str,
) -> Result<Option<ReportRow>, sqlx::Error> {
    sqlx::query_as::<_, ReportRow>("SELECT * FROM reports WHERE idempotency_key = ?1")
        .bind(key)
        .fetch_optional(&mut **tx)
        .await
}

pub async fn list_reports(pool: &SqlitePool) -> Result<Vec<ReportRow>, sqlx::Error> {
    sqlx::query_as::<_, ReportRow>("SELECT * FROM reports ORDER BY incident_time ASC, id ASC")
        .fetch_all(pool)
        .await
}

/// Returns reports that have no active incident ownership, ordered by
/// incident_time then id for deterministic processing.
pub async fn list_unlinked_reports(tx: &mut Tx) -> Result<Vec<ReportRow>, sqlx::Error> {
    sqlx::query_as::<_, ReportRow>(
        r#"SELECT r.* FROM reports r
           LEFT JOIN incident_reports ir
             ON ir.report_id = r.id AND ir.active = 1
           WHERE ir.id IS NULL
           ORDER BY r.incident_time ASC, r.id ASC"#,
    )
    .fetch_all(&mut **tx)
    .await
}

// ---------------------------------------------------------------------------
// Incidents
// ---------------------------------------------------------------------------

pub async fn create_incident(tx: &mut Tx, id: Uuid) -> Result<(), sqlx::Error> {
    create_incident_from_split(tx, id, None).await
}

pub async fn create_incident_from_split(
    tx: &mut Tx,
    id: Uuid,
    split_from: Option<Uuid>,
) -> Result<(), sqlx::Error> {
    let now = format_rfc3339_utc(Utc::now());
    sqlx::query(
        r#"INSERT INTO incidents (id, status, created_at, updated_at, split_from_incident_id)
           VALUES (?1, 'active', ?2, ?2, ?3)"#,
    )
    .bind(id.to_string())
    .bind(now)
    .bind(split_from.map(|u| u.to_string()))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn touch_incident(tx: &mut Tx, id: Uuid) -> Result<(), sqlx::Error> {
    let now = format_rfc3339_utc(Utc::now());
    sqlx::query("UPDATE incidents SET updated_at = ?1 WHERE id = ?2")
        .bind(now)
        .bind(id.to_string())
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub async fn set_incident_status(tx: &mut Tx, id: Uuid, status: &str) -> Result<(), sqlx::Error> {
    let now = format_rfc3339_utc(Utc::now());
    sqlx::query("UPDATE incidents SET status = ?1, updated_at = ?2 WHERE id = ?3")
        .bind(status)
        .bind(now)
        .bind(id.to_string())
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub async fn get_incident(pool: &SqlitePool, id: Uuid) -> Result<Option<IncidentRow>, sqlx::Error> {
    sqlx::query_as::<_, IncidentRow>("SELECT * FROM incidents WHERE id = ?1")
        .bind(id.to_string())
        .fetch_optional(pool)
        .await
}

pub async fn get_incident_tx(tx: &mut Tx, id: Uuid) -> Result<Option<IncidentRow>, sqlx::Error> {
    sqlx::query_as::<_, IncidentRow>("SELECT * FROM incidents WHERE id = ?1")
        .bind(id.to_string())
        .fetch_optional(&mut **tx)
        .await
}

pub async fn list_incidents(pool: &SqlitePool) -> Result<Vec<IncidentRow>, sqlx::Error> {
    sqlx::query_as::<_, IncidentRow>("SELECT * FROM incidents ORDER BY created_at ASC, id ASC")
        .fetch_all(pool)
        .await
}

/// Fetch all active incidents together with their active reports. Used by the
/// correlation engine.
pub async fn list_active_incidents_with_reports(
    tx: &mut Tx,
) -> Result<Vec<(Incident, Vec<Report>)>, sqlx::Error> {
    let incidents = sqlx::query_as::<_, IncidentRow>(
        "SELECT * FROM incidents WHERE status = 'active' ORDER BY created_at ASC, id ASC",
    )
    .fetch_all(&mut **tx)
    .await?;

    let mut result = Vec::with_capacity(incidents.len());
    for inc_row in incidents {
        let incident = match row_to_incident(&inc_row) {
            Some(i) => i,
            None => continue,
        };
        let report_rows = sqlx::query_as::<_, ReportRow>(
            r#"SELECT r.* FROM reports r
               JOIN incident_reports ir ON ir.report_id = r.id
               WHERE ir.incident_id = ?1 AND ir.active = 1
               ORDER BY r.incident_time ASC, r.id ASC"#,
        )
        .bind(inc_row.id)
        .fetch_all(&mut **tx)
        .await?;

        let reports: Vec<Report> = report_rows.iter().filter_map(row_to_report).collect();
        result.push((incident, reports));
    }
    Ok(result)
}

// ---------------------------------------------------------------------------
// Incident <-> Report linkage
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn link_report(
    tx: &mut Tx,
    linkage_id: Uuid,
    incident_id: Uuid,
    report_id: Uuid,
    action: &str,
    idempotency_key: Option<&str>,
) -> Result<(), sqlx::Error> {
    let now = format_rfc3339_utc(Utc::now());
    sqlx::query(
        r#"INSERT INTO incident_reports
           (id, incident_id, report_id, active, assignment_action,
            assigned_at, idempotency_key)
           VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6)"#,
    )
    .bind(linkage_id.to_string())
    .bind(incident_id.to_string())
    .bind(report_id.to_string())
    .bind(action)
    .bind(now)
    .bind(idempotency_key)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn get_active_linkage(
    pool: &SqlitePool,
    report_id: Uuid,
) -> Result<Option<IncidentReportRow>, sqlx::Error> {
    sqlx::query_as::<_, IncidentReportRow>(
        "SELECT * FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(report_id.to_string())
    .fetch_optional(pool)
    .await
}

pub async fn get_active_linkage_tx(
    tx: &mut Tx,
    report_id: Uuid,
) -> Result<Option<IncidentReportRow>, sqlx::Error> {
    sqlx::query_as::<_, IncidentReportRow>(
        "SELECT * FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(report_id.to_string())
    .fetch_optional(&mut **tx)
    .await
}

pub async fn list_linkages_for_incident(
    pool: &SqlitePool,
    incident_id: Uuid,
) -> Result<Vec<IncidentReportRow>, sqlx::Error> {
    sqlx::query_as::<_, IncidentReportRow>(
        "SELECT * FROM incident_reports WHERE incident_id = ?1 ORDER BY assigned_at ASC, id ASC",
    )
    .bind(incident_id.to_string())
    .fetch_all(pool)
    .await
}

pub async fn list_linkages_for_incident_tx(
    tx: &mut Tx,
    incident_id: Uuid,
) -> Result<Vec<IncidentReportRow>, sqlx::Error> {
    sqlx::query_as::<_, IncidentReportRow>(
        "SELECT * FROM incident_reports WHERE incident_id = ?1 ORDER BY assigned_at ASC, id ASC",
    )
    .bind(incident_id.to_string())
    .fetch_all(&mut **tx)
    .await
}

/// Deactivate the active linkage for a report (manual split). Returns the
/// number of rows updated (0 or 1).
pub async fn deactivate_linkage(
    tx: &mut Tx,
    report_id: Uuid,
    reason: &str,
) -> Result<u64, sqlx::Error> {
    let now = format_rfc3339_utc(Utc::now());
    let res = sqlx::query(
        r#"UPDATE incident_reports
           SET active = 0, unassigned_at = ?1, unassign_reason = ?2
           WHERE report_id = ?3 AND active = 1"#,
    )
    .bind(now)
    .bind(reason)
    .bind(report_id.to_string())
    .execute(&mut **tx)
    .await?;
    Ok(res.rows_affected())
}

/// Deactivate all active linkages for an incident (used when the incident is
/// superseded by a split). Returns the number of rows updated.
pub async fn deactivate_all_linkages_for_incident(
    tx: &mut Tx,
    incident_id: Uuid,
    reason: &str,
) -> Result<u64, sqlx::Error> {
    let now = format_rfc3339_utc(Utc::now());
    let res = sqlx::query(
        r#"UPDATE incident_reports
           SET active = 0, unassigned_at = ?1, unassign_reason = ?2
           WHERE incident_id = ?3 AND active = 1"#,
    )
    .bind(now)
    .bind(reason)
    .bind(incident_id.to_string())
    .execute(&mut **tx)
    .await?;
    Ok(res.rows_affected())
}

/// Returns true if a `manual_split` decision exists for the given
/// (report, incident) pair. Used to block auto re-merging.
pub async fn is_pair_blocked(
    tx: &mut Tx,
    report_id: Uuid,
    incident_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let row = sqlx::query(
        r#"SELECT 1 AS n FROM correlation_decisions
           WHERE report_id = ?1 AND incident_id = ?2 AND action = 'manual_split'
           LIMIT 1"#,
    )
    .bind(report_id.to_string())
    .bind(incident_id.to_string())
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.is_some())
}

pub async fn list_blocked_pairs(tx: &mut Tx) -> Result<Vec<(Uuid, Uuid)>, sqlx::Error> {
    let rows = sqlx::query(
        r#"SELECT DISTINCT report_id, incident_id FROM correlation_decisions
           WHERE action = 'manual_split' AND incident_id IS NOT NULL"#,
    )
    .fetch_all(&mut **tx)
    .await?;
    let mut pairs = Vec::new();
    for row in rows {
        let rid: String = row.try_get("report_id")?;
        let iid: String = row.try_get("incident_id")?;
        if let (Ok(r), Ok(i)) = (Uuid::parse_str(&rid), Uuid::parse_str(&iid)) {
            pairs.push((r, i));
        }
    }
    Ok(pairs)
}

// ---------------------------------------------------------------------------
// Correlation decisions
// ---------------------------------------------------------------------------

pub async fn insert_decision(
    tx: &mut Tx,
    decision: &CorrelationDecision,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"INSERT INTO correlation_decisions
           (id, report_id, incident_id, reference_report_id, action,
            distance_m, time_diff_seconds, rule_version, reasoning,
            idempotency_key, created_at)
           VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"#,
    )
    .bind(decision.id.to_string())
    .bind(decision.report_id.to_string())
    .bind(decision.incident_id.map(|v| v.to_string()))
    .bind(decision.reference_report_id.map(|v| v.to_string()))
    .bind(decision.action.as_str())
    .bind(decision.distance_m)
    .bind(decision.time_diff_seconds)
    .bind(&decision.rule_version)
    .bind(&decision.reasoning)
    .bind(&decision.idempotency_key)
    .bind(format_rfc3339_utc(decision.created_at))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn list_decisions_for_report(
    pool: &SqlitePool,
    report_id: Uuid,
) -> Result<Vec<DecisionRow>, sqlx::Error> {
    sqlx::query_as::<_, DecisionRow>(
        "SELECT * FROM correlation_decisions WHERE report_id = ?1 ORDER BY created_at ASC, id ASC",
    )
    .bind(report_id.to_string())
    .fetch_all(pool)
    .await
}

pub async fn list_decisions_for_incident(
    pool: &SqlitePool,
    incident_id: Uuid,
) -> Result<Vec<DecisionRow>, sqlx::Error> {
    sqlx::query_as::<_, DecisionRow>(
        "SELECT * FROM correlation_decisions WHERE incident_id = ?1 ORDER BY created_at ASC, id ASC",
    )
    .bind(incident_id.to_string())
    .fetch_all(pool)
    .await
}

// ---------------------------------------------------------------------------
// Rules
// ---------------------------------------------------------------------------

pub async fn get_active_rule(pool: &SqlitePool) -> Result<Option<RuleRow>, sqlx::Error> {
    sqlx::query_as::<_, RuleRow>("SELECT * FROM rules WHERE active = 1 LIMIT 1")
        .fetch_optional(pool)
        .await
}

pub async fn get_active_rule_tx(tx: &mut Tx) -> Result<Option<RuleRow>, sqlx::Error> {
    sqlx::query_as::<_, RuleRow>("SELECT * FROM rules WHERE active = 1 LIMIT 1")
        .fetch_optional(&mut **tx)
        .await
}

pub async fn get_rule(pool: &SqlitePool, version: &str) -> Result<Option<RuleRow>, sqlx::Error> {
    sqlx::query_as::<_, RuleRow>("SELECT * FROM rules WHERE version = ?1")
        .bind(version)
        .fetch_optional(pool)
        .await
}

pub async fn ensure_rule(tx: &mut Tx, rule: &CorrelationRule) -> Result<(), sqlx::Error> {
    let now = format_rfc3339_utc(Utc::now());
    sqlx::query(
        r#"INSERT INTO rules (version, time_window_seconds, distance_threshold_m,
                              description, active, created_at)
           VALUES (?1, ?2, ?3, ?4, ?5, ?6)
           ON CONFLICT(version) DO UPDATE SET
             time_window_seconds = excluded.time_window_seconds,
             distance_threshold_m = excluded.distance_threshold_m,
             description = excluded.description"#,
    )
    .bind(&rule.version)
    .bind(rule.time_window_seconds)
    .bind(rule.distance_threshold_m)
    .bind(&rule.description)
    .bind(rule.active as i64)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Idempotency
// ---------------------------------------------------------------------------

pub async fn get_idempotency_record(
    pool: &SqlitePool,
    key: &str,
) -> Result<Option<IdempotencyRow>, sqlx::Error> {
    sqlx::query_as::<_, IdempotencyRow>(
        "SELECT * FROM idempotency_records WHERE idempotency_key = ?1",
    )
    .bind(key)
    .fetch_optional(pool)
    .await
}

pub async fn get_idempotency_record_tx(
    tx: &mut Tx,
    key: &str,
) -> Result<Option<IdempotencyRow>, sqlx::Error> {
    sqlx::query_as::<_, IdempotencyRow>(
        "SELECT * FROM idempotency_records WHERE idempotency_key = ?1",
    )
    .bind(key)
    .fetch_optional(&mut **tx)
    .await
}

pub async fn insert_idempotency_record(
    tx: &mut Tx,
    key: &str,
    request_hash: &str,
    status_code: i64,
    response_body: &str,
) -> Result<(), sqlx::Error> {
    let now = format_rfc3339_utc(Utc::now());
    sqlx::query(
        r#"INSERT INTO idempotency_records
           (idempotency_key, request_hash, status_code, response_body, created_at)
           VALUES (?1, ?2, ?3, ?4, ?5)"#,
    )
    .bind(key)
    .bind(request_hash)
    .bind(status_code)
    .bind(response_body)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
