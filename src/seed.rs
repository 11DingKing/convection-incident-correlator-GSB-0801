//! Seed data: the four initial reports from the prompt.
//!
//! Coordinates are WGS84, longitude first then latitude. Times are RFC 3339 in the
//! local China Standard Time offset (+08:00). Each report has an independent source
//! and a stable id. The Mudanjiang cluster (tree fall / line fault / hail) is
//! spatially and temporally tight; the Yanbian roof-damage report is a separate,
//! geographically distant process.

use crate::error::AppResult;
use crate::models::IngestReport;
use crate::store::Store;

/// The four canonical seed reports, in ingestion order.
pub fn seed_reports() -> Vec<IngestReport> {
    vec![
        // Mudanjiang, tree fall — fire department, 23:50 the prior day.
        IngestReport {
            id: Some("rpt-mdj-treefall".to_string()),
            source: "fire_department".to_string(),
            category: "tree_fall".to_string(),
            longitude: 129.6186,
            latitude: 44.5514,
            observed_at: "2026-07-31T23:50:00+08:00".to_string(),
            command_id: Some("seed-rpt-mdj-treefall".to_string()),
        },
        // Yanbian (Yanji), roof damage — hotline, 00:05.
        IngestReport {
            id: Some("rpt-yanbian-roof".to_string()),
            source: "public_hotline".to_string(),
            category: "roof_damage".to_string(),
            longitude: 129.5091,
            latitude: 42.9047,
            observed_at: "2026-08-01T00:05:00+08:00".to_string(),
            command_id: Some("seed-rpt-yanbian-roof".to_string()),
        },
        // Mudanjiang, line fault — power grid, 00:20.
        IngestReport {
            id: Some("rpt-mdj-linefault".to_string()),
            source: "power_grid".to_string(),
            category: "line_fault".to_string(),
            longitude: 129.6321,
            latitude: 44.5702,
            observed_at: "2026-08-01T00:20:00+08:00".to_string(),
            command_id: Some("seed-rpt-mdj-linefault".to_string()),
        },
        // Mudanjiang, hail — public hotline, 00:21.
        IngestReport {
            id: Some("rpt-mdj-hail".to_string()),
            source: "public_hotline".to_string(),
            category: "hail".to_string(),
            longitude: 129.6008,
            latitude: 44.5390,
            observed_at: "2026-08-01T00:21:00+08:00".to_string(),
            command_id: Some("seed-rpt-mdj-hail".to_string()),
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
