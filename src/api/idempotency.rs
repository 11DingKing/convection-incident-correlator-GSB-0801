//! 幂等支持：写命令携带 `Idempotency-Key` 头时，相同 key 返回首次结果；
//! 同 key 不同 body 返回 IDEMPOTENCY_CONFLICT，保证重复提交不漂移。

use crate::domain::error::{AppResult, DomainError};
use crate::service::AppState;
use sha2::{Digest, Sha256};

/// 计算请求体哈希。
#[must_use]
pub fn hash_body(body: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(body);
    let digest = h.finalize();
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

/// 幂等检查：
/// - 无 key：返回 None，正常执行
/// - 有 key 且命中且 body 相同：返回已存 (status, body)
/// - 有 key 且命中但 body 不同：Err(IDEMPOTENCY_CONFLICT)
pub async fn check(
    state: &AppState,
    key: Option<&str>,
    body_hash: &str,
) -> AppResult<Option<(u16, String)>> {
    let Some(key) = key else { return Ok(None) };
    if key.trim().is_empty() {
        return Ok(None);
    }
    match state.repo.get_idempotency(key).await? {
        None => Ok(None),
        Some((stored_hash, status, body)) => {
            if stored_hash == body_hash {
                Ok(Some((status, body)))
            } else {
                Err(DomainError::IdempotencyConflict)
            }
        }
    }
}

pub async fn save(
    state: &AppState,
    key: Option<&str>,
    body_hash: &str,
    status: u16,
    body: &str,
) -> AppResult<()> {
    if let Some(key) = key {
        if !key.trim().is_empty() {
            state
                .repo
                .save_idempotency(key, body_hash, status, body)
                .await?;
        }
    }
    Ok(())
}
