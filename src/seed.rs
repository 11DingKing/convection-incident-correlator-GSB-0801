//! Seed data: the initial reports used for demonstration and tests.
//!
//! Coordinates are WGS84, longitude first then latitude. Times are RFC 3339 in China
//! Standard Time (+08:00). Each report has an independent source and a stable id.
//!
//! * The Mudanjiang cluster (RPT-MDJ-0001/0002/0003) is spatially and temporally tight
//!   and correlates into one incident.
//! * The Yanbian pair (RPT-YB-0001/0002) is placed so that RPT-YB-0002 sits exactly
//!   1800 seconds after and exactly 5000 meters from RPT-YB-0001 — right on the inclusive
//!   thresholds — so the two correlate.

use crate::error::AppResult;
use crate::models::IngestReport;
use crate::store::Store;

/// Latitude due north of RPT-YB-0001 that yields a haversine distance of exactly 5000 m
/// (Earth radius 6_371_008.8 m). Verified numerically.
const YB_0002_LATITUDE: f64 = 42.949666017186;

/// The canonical seed reports, in ingestion order.
pub fn seed_reports() -> Vec<IngestReport> {
    vec![
        // Mudanjiang, tree fall — fire department, 23:50 the prior day.
        IngestReport {
            id: Some("RPT-MDJ-0001".to_string()),
            source: "fire_department".to_string(),
            category: "tree_fall".to_string(),
            longitude: 129.6186,
            latitude: 44.5514,
            observed_at: "2026-07-31T23:50:00+08:00".to_string(),
            command_id: Some("seed-RPT-MDJ-0001".to_string()),
        },
        // Mudanjiang, line fault — power grid, 00:20.
        IngestReport {
            id: Some("RPT-MDJ-0002".to_string()),
            source: "power_grid".to_string(),
            category: "line_fault".to_string(),
            longitude: 129.6321,
            latitude: 44.5702,
            observed_at: "2026-08-01T00:20:00+08:00".to_string(),
            command_id: Some("seed-RPT-MDJ-0002".to_string()),
        },
        // Mudanjiang, hail — public hotline, 00:21.
        IngestReport {
            id: Some("RPT-MDJ-0003".to_string()),
            source: "public_hotline".to_string(),
            category: "hail".to_string(),
            longitude: 129.6008,
            latitude: 44.5390,
            observed_at: "2026-08-01T00:21:00+08:00".to_string(),
            command_id: Some("seed-RPT-MDJ-0003".to_string()),
        },
        // Yanbian (Yanji), roof damage — hotline, 00:05.
        IngestReport {
            id: Some("RPT-YB-0001".to_string()),
            source: "public_hotline".to_string(),
            category: "roof_damage".to_string(),
            longitude: 129.5091,
            latitude: 42.9047,
            observed_at: "2026-08-01T00:05:00+08:00".to_string(),
            command_id: Some("seed-RPT-YB-0001".to_string()),
        },
        // Yanbian, second report — fire department, 00:35 (exactly +1800 s) and exactly
        // 5000 m due north of RPT-YB-0001. Both bounds are inclusive, so the pair correlates.
        IngestReport {
            id: Some("RPT-YB-0002".to_string()),
            source: "fire_department".to_string(),
            category: "flooding".to_string(),
            longitude: 129.5091,
            latitude: YB_0002_LATITUDE,
            observed_at: "2026-08-01T00:35:00+08:00".to_string(),
            command_id: Some("seed-RPT-YB-0002".to_string()),
        },
    ]
}

/// Insert the seed reports if they are not already present. Idempotent by command_id.
pub async fn seed(store: &Store) -> AppResult<()> {
    for report in seed_reports() {
        let _ = store.ingest(report).await?;
    }
    Ok(())
}
