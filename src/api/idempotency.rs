use axum::http::HeaderMap;

/// Extract an idempotency key from the `Idempotency-Key` header.
pub fn extract_idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Produce a stable fingerprint for a command payload. We don't need a
/// cryptographic hash here, just a deterministic string that changes when the
/// request changes. We use a simple deterministic representation.
pub fn fingerprint(canonical: &str) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    canonical.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}
