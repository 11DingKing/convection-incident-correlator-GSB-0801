use axum::http::StatusCode;
use sqlx::{Sqlite, SqlitePool, Transaction};

use crate::db::models::IdempotencyRow;
use crate::error::{internal_err, AppError};

/// 幂等门结果：Proceed 表示当前请求获得执行权（事务内已占位），
/// Replay 表示同 key 同负载的命令此前已提交，直接回放首次响应。
pub enum Idem {
    Proceed(Transaction<'static, Sqlite>),
    Replay(StatusCode, serde_json::Value),
}

/// 所有写命令的统一入口。
///
/// 事务内的第一条语句就是对 idempotency_commands 的占位写入，
/// 它会把事务立即提升为写事务：并发的写命令因此在数据库层串行化，
/// 无论人工拆分/人工关联/自动任务以什么调度顺序到达，
/// 后提交者读到的都是先提交者的最终状态，错误码与解释路径不漂移。
pub async fn idempotency_gate(
    pool: &SqlitePool,
    key: &str,
    endpoint: &str,
    payload: &serde_json::Value,
) -> Result<Idem, AppError> {
    let payload_json = payload.to_string();
    let mut tx = pool.begin().await.map_err(internal_err)?;
    let inserted = sqlx::query(
        "INSERT INTO idempotency_commands (key, endpoint, payload_json, status_code, response_json)
         VALUES (?, ?, ?, -1, '')
         ON CONFLICT (key) DO NOTHING",
    )
    .bind(key)
    .bind(endpoint)
    .bind(&payload_json)
    .execute(&mut *tx)
    .await
    .map_err(internal_err)?;

    if inserted.rows_affected() == 1 {
        return Ok(Idem::Proceed(tx));
    }

    let row = sqlx::query_as::<_, IdempotencyRow>(
        "SELECT endpoint, payload_json, status_code, response_json
         FROM idempotency_commands WHERE key = ?",
    )
    .bind(key)
    .fetch_one(&mut *tx)
    .await
    .map_err(internal_err)?;
    tx.rollback().await.map_err(internal_err)?;

    if row.endpoint != endpoint || row.payload_json != payload_json {
        return Err(AppError::IdempotencyConflict(key.to_string()));
    }
    let status = StatusCode::from_u16(u16::try_from(row.status_code).unwrap_or(500))
        .map_err(|_| AppError::Internal(format!("bad stored status {}", row.status_code)))?;
    let body = serde_json::from_str(&row.response_json).map_err(internal_err)?;
    Ok(Idem::Replay(status, body))
}

/// 写命令成功后提交：把最终响应连同业务写入落在同一事务里，
/// 保证“要么命令生效且响应可回放，要么整体回滚”。
pub async fn idempotency_commit(
    mut tx: Transaction<'static, Sqlite>,
    key: &str,
    status: StatusCode,
    body: &serde_json::Value,
) -> Result<(), AppError> {
    sqlx::query("UPDATE idempotency_commands SET status_code = ?, response_json = ? WHERE key = ?")
        .bind(i64::from(status.as_u16()))
        .bind(body.to_string())
        .bind(key)
        .execute(&mut *tx)
        .await
        .map_err(internal_err)?;
    tx.commit().await.map_err(internal_err)
}
