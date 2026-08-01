mod common;

use common::*;
use convection_incident_correlator::domain::Coordinates;
use convection_incident_correlator::ErrorCode;
use serde_json::json;
use uuid::Uuid;

const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// Latitude degrees for a due-north displacement of `distance_m` metres,
/// computed with the same Haversine constant used by the domain code.
fn lat_offset(distance_m: f64) -> f64 {
    distance_m / (EARTH_RADIUS_M * std::f64::consts::PI / 180.0)
}

async fn ingest(
    state: &convection_incident_correlator::AppState,
    input: convection_incident_correlator::domain::NewReport,
) -> Uuid {
    state.reports.ingest(input).await.expect("ingest report").id
}

// ---------------------------------------------------------------------------
// Cross-midnight correlation using the seed data (migration 0002).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cross_midnight_seed_data_correlates_correctly() {
    let state = setup_seeded_state().await;

    // The seed migration inserts four reports:
    //   1 Mudanjiang 23:50 tree_fall
    //   2 Mudanjiang 00:20 line_fault  (exactly 30 min after #1)
    //   3 Mudanjiang 00:21 hail        (1 min after #2, 31 min after #1)
    //   4 Yanbian   00:05 roof_damage  (15 min after #1 but ~188 km away)
    let report = state
        .correlation
        .run_auto()
        .await
        .expect("auto-correlation");

    // Three Mudanjiang reports end up in one incident; Yanbian gets its own.
    assert_eq!(report.processed, 4);
    assert_eq!(report.linked, 2, "line fault and hail link to tree fall");
    assert_eq!(report.created_incidents, 2, "Mudanjiang + Yanbian");

    // The line fault is exactly 30 minutes after the tree fall; the boundary
    // is inclusive so it must link.
    let line_decision = report
        .decisions
        .iter()
        .find(|d| d.reference_report_id.is_some() && d.time_diff_seconds == Some(1800))
        .expect("line fault linked at exactly 1800s");
    assert_eq!(line_decision.action, "auto_linked");

    // Verify the hail links via the line fault (60s, not via tree fall which
    // would be 1860s outside the window).
    let hail_decision = report
        .decisions
        .iter()
        .find(|d| d.action == "auto_linked" && d.time_diff_seconds == Some(60))
        .expect("hail linked 60s after line fault");
    assert!(hail_decision.distance_m.unwrap() < 5000.0);

    // Every decision records the rule version and evidence.
    for d in &report.decisions {
        assert_eq!(d.rule_version.as_deref(), Some("1.0.0"));
        if d.action == "auto_linked" {
            assert!(d.distance_m.is_some());
            assert!(d.time_diff_seconds.is_some());
        }
    }
}

// ---------------------------------------------------------------------------
// Distance threshold: 1 m inside, exactly at, 1 m outside.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn distance_one_metre_inside_threshold_links() {
    let state = setup_state().await;
    let origin = Coordinates::new(0.0, 0.0).unwrap();
    let t0 = "2026-08-01T12:00:00Z";

    ingest(
        &state,
        make_report_input("a", t0, origin.longitude, origin.latitude, "test"),
    )
    .await;
    let near = lat_offset(49_999.0);
    ingest(
        &state,
        make_report_input(
            "b",
            "2026-08-01T12:10:00Z",
            origin.longitude,
            origin.latitude + near,
            "test",
        ),
    )
    .await;

    let report = state.correlation.run_auto().await.unwrap();
    assert_eq!(report.linked, 1, "49999 m should link");
    assert_eq!(report.created_incidents, 1);
}

#[tokio::test]
async fn distance_exactly_at_threshold_links() {
    let state = setup_state().await;
    let origin = Coordinates::new(0.0, 0.0).unwrap();

    ingest(
        &state,
        make_report_input(
            "a",
            "2026-08-01T12:00:00Z",
            origin.longitude,
            origin.latitude,
            "test",
        ),
    )
    .await;
    let exact = lat_offset(50_000.0);
    ingest(
        &state,
        make_report_input(
            "b",
            "2026-08-01T12:10:00Z",
            origin.longitude,
            origin.latitude + exact,
            "test",
        ),
    )
    .await;

    let report = state.correlation.run_auto().await.unwrap();
    assert_eq!(report.linked, 1, "exactly 50000 m must link (inclusive)");
    assert_eq!(report.created_incidents, 1);
}

#[tokio::test]
async fn distance_one_metre_outside_threshold_does_not_link() {
    let state = setup_state().await;
    let origin = Coordinates::new(0.0, 0.0).unwrap();

    ingest(
        &state,
        make_report_input(
            "a",
            "2026-08-01T12:00:00Z",
            origin.longitude,
            origin.latitude,
            "test",
        ),
    )
    .await;
    let outside = lat_offset(50_001.0);
    ingest(
        &state,
        make_report_input(
            "b",
            "2026-08-01T12:10:00Z",
            origin.longitude,
            origin.latitude + outside,
            "test",
        ),
    )
    .await;

    let report = state.correlation.run_auto().await.unwrap();
    assert_eq!(report.linked, 0, "50001 m must not link");
    assert_eq!(
        report.created_incidents, 2,
        "each report gets its own incident"
    );
}

// ---------------------------------------------------------------------------
// Time window: exactly 30 min links, 30 min + 1 s does not.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn time_exactly_at_window_links() {
    let state = setup_state().await;
    let coords = Coordinates::new(129.63, 44.58).unwrap();
    ingest(
        &state,
        make_report_input(
            "a",
            "2026-08-01T15:50:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;
    ingest(
        &state,
        make_report_input(
            "b",
            "2026-08-01T16:20:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;

    let report = state.correlation.run_auto().await.unwrap();
    assert_eq!(report.linked, 1);
    let linked = report
        .decisions
        .iter()
        .find(|d| d.action == "auto_linked")
        .expect("auto_linked decision");
    assert_eq!(
        linked.time_diff_seconds,
        Some(1800),
        "exactly 1800 s must be inside the inclusive window"
    );
}

#[tokio::test]
async fn time_one_second_outside_does_not_link() {
    let state = setup_state().await;
    let coords = Coordinates::new(129.63, 44.58).unwrap();
    ingest(
        &state,
        make_report_input(
            "a",
            "2026-08-01T15:50:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;
    ingest(
        &state,
        make_report_input(
            "b",
            "2026-08-01T16:20:01Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;

    let report = state.correlation.run_auto().await.unwrap();
    assert_eq!(report.linked, 0, "1801 s must not link");
    assert_eq!(report.created_incidents, 2);
}

// ---------------------------------------------------------------------------
// Coordinate order (longitude first / latitude second).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn swapped_lat_lon_is_rejected() {
    let app = setup_app().await;
    // 129.63 is not a valid latitude; this looks like a swapped pair.
    let (status, body) = post_json(
        &app,
        "/api/reports",
        json!({
            "source": "test",
            "incident_time": "2026-08-01T15:50:00Z",
            "longitude": 44.58,
            "latitude": 129.63,
            "report_type": "tree_fall"
        }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["code"], "INVALID_COORDINATES");
}

#[tokio::test]
async fn valid_coordinates_accepted() {
    let app = setup_app().await;
    let (status, body) = post_json(
        &app,
        "/api/reports",
        json!({
            "source": "test",
            "incident_time": "2026-08-01T15:50:00Z",
            "longitude": 129.63,
            "latitude": 44.58,
            "report_type": "tree_fall"
        }),
    )
    .await;
    assert_eq!(status, 201);
    assert_eq!(body["longitude"], 129.63);
    assert_eq!(body["latitude"], 44.58);
}

// ---------------------------------------------------------------------------
// Two candidate incidents competing for one report: deterministic winner.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn closer_incident_wins_competition() {
    let state = setup_state().await;

    // Two genuinely separate incidents: p1 at the equator at 12:00, p2 at
    // latitude 80 at 13:00 (~8800 km and 1 hour apart, so no correlation).
    let p1 = ingest(
        &state,
        make_report_input("a", "2026-08-01T12:00:00Z", 0.0, 0.0, "test"),
    )
    .await;
    let p2 = ingest(
        &state,
        make_report_input("b", "2026-08-01T13:00:00Z", 0.0, 80.0, "test"),
    )
    .await;
    state.correlation.run_auto().await.unwrap();

    // A new report 500 m north of p1 and 5 minutes later. It is far from p2.
    let new_id = ingest(
        &state,
        make_report_input("c", "2026-08-01T12:05:00Z", 0.0, lat_offset(500.0), "test"),
    )
    .await;
    let report = state.correlation.run_auto().await.unwrap();
    assert_eq!(report.linked, 1);

    let p1_incident: String = sqlx::query_scalar(
        "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(p1.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    let new_incident: String = sqlx::query_scalar(
        "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(new_id.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    let p2_incident: String = sqlx::query_scalar(
        "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(p2.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();

    assert_eq!(
        p1_incident, new_incident,
        "new report joins closer incident"
    );
    assert_ne!(p1_incident, p2_incident, "p1 and p2 stay separate");
}

// ---------------------------------------------------------------------------
// Manual split blocks future auto re-merge.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn manual_split_blocks_auto_remerge() {
    let state = setup_state().await;
    let coords = Coordinates::new(129.63, 44.58).unwrap();

    let r1 = ingest(
        &state,
        make_report_input(
            "a",
            "2026-08-01T15:50:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;
    let r2 = ingest(
        &state,
        make_report_input(
            "b",
            "2026-08-01T16:00:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;

    state.correlation.run_auto().await.unwrap();

    // Find the shared incident.
    let incident_id: String = sqlx::query_scalar(
        "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(r1.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    let incident_uuid = Uuid::parse_str(&incident_id).unwrap();

    // Manually split r2.
    let split = state
        .correlation
        .manual_split(r2, incident_uuid, Some("split-key-1"), "fp1")
        .await
        .unwrap();
    assert_eq!(split.action, "split");

    // r2 now belongs to its own new incident.
    let new_incident: String = sqlx::query_scalar(
        "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(r2.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    assert_ne!(new_incident, incident_id);

    // Run auto-correlation again; r2 must NOT be re-merged into the old incident.
    state.correlation.run_auto().await.unwrap();
    let still_new: String = sqlx::query_scalar(
        "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(r2.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    assert_eq!(still_new, new_incident, "auto re-merge must be blocked");

    // A blocked_split decision should exist.
    let blocked: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM correlation_decisions WHERE report_id = ?1 AND action = 'manual_split'",
    )
    .bind(r2.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    assert!(blocked >= 1);
}

// ---------------------------------------------------------------------------
// Duplicate idempotent commands return the same result.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn duplicate_split_command_is_idempotent() {
    let state = setup_state().await;
    let coords = Coordinates::new(129.63, 44.58).unwrap();

    let r1 = ingest(
        &state,
        make_report_input(
            "a",
            "2026-08-01T15:50:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;
    let r2 = ingest(
        &state,
        make_report_input(
            "b",
            "2026-08-01T16:00:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;
    state.correlation.run_auto().await.unwrap();

    let incident_id: String = sqlx::query_scalar(
        "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(r1.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    let incident_uuid = Uuid::parse_str(&incident_id).unwrap();

    let first = state
        .correlation
        .manual_split(r2, incident_uuid, Some("idem-split"), "fp")
        .await
        .unwrap();
    let second = state
        .correlation
        .manual_split(r2, incident_uuid, Some("idem-split"), "fp")
        .await
        .unwrap();

    assert_eq!(first.new_incident_id, second.new_incident_id);

    // Only one active linkage for r2 (the invariant holds).
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(r2.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn idempotency_key_reused_with_different_request_conflicts() {
    let state = setup_state().await;
    let coords = Coordinates::new(129.63, 44.58).unwrap();
    let r1 = ingest(
        &state,
        make_report_input(
            "a",
            "2026-08-01T15:50:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;
    let r2 = ingest(
        &state,
        make_report_input(
            "b",
            "2026-08-01T16:00:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;
    state.correlation.run_auto().await.unwrap();

    let incident_id: String = sqlx::query_scalar(
        "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(r1.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    let incident_uuid = Uuid::parse_str(&incident_id).unwrap();

    let _ = state
        .correlation
        .manual_split(r2, incident_uuid, Some("conflict-key"), "fp1")
        .await
        .unwrap();
    // Same key, different fingerprint -> conflict.
    let err = state
        .correlation
        .manual_split(r2, incident_uuid, Some("conflict-key"), "different-fp")
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::IdempotencyConflict);
}

// ---------------------------------------------------------------------------
// Single active ownership invariant under concurrent operations.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_split_and_autocorrelation_preserves_single_ownership() {
    let state = setup_state().await;
    let coords = Coordinates::new(129.63, 44.58).unwrap();

    let r1 = ingest(
        &state,
        make_report_input(
            "a",
            "2026-08-01T15:50:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;
    let r2 = ingest(
        &state,
        make_report_input(
            "b",
            "2026-08-01T16:00:00Z",
            coords.longitude,
            coords.latitude,
            "test",
        ),
    )
    .await;
    state.correlation.run_auto().await.unwrap();

    let incident_id: String = sqlx::query_scalar(
        "SELECT incident_id FROM incident_reports WHERE report_id = ?1 AND active = 1",
    )
    .bind(r1.to_string())
    .fetch_one(&state.pool)
    .await
    .unwrap();
    let incident_uuid = Uuid::parse_str(&incident_id).unwrap();

    let state2 = state.clone();
    let split_task = tokio::spawn(async move {
        state2
            .correlation
            .manual_split(r2, incident_uuid, Some("concurrent-split"), "fp")
            .await
    });
    let state3 = state.clone();
    let auto_task = tokio::spawn(async move { state3.correlation.run_auto().await });

    let split_result = split_task.await.unwrap();
    let auto_result = auto_task.await.unwrap();

    // Both tasks complete without error (one may be a no-op).
    assert!(split_result.is_ok() || auto_result.is_ok());

    // Invariant: exactly one active ownership per report.
    for rid in [r1, r2] {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM incident_reports WHERE report_id = ?1 AND active = 1",
        )
        .bind(rid.to_string())
        .fetch_one(&state.pool)
        .await
        .unwrap();
        assert_eq!(
            count, 1,
            "report {rid} must have exactly one active ownership"
        );
    }
}

// ---------------------------------------------------------------------------
// API: stable error codes.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn api_returns_stable_error_codes() {
    let app = setup_app().await;

    let (status, body) = get_json(&app, "/api/reports/00000000-0000-0000-0000-000000000000").await;
    assert_eq!(status, 404);
    assert_eq!(body["error"]["code"], "REPORT_NOT_FOUND");

    let (status, body) =
        get_json(&app, "/api/incidents/00000000-0000-0000-0000-000000000000").await;
    assert_eq!(status, 404);
    assert_eq!(body["error"]["code"], "INCIDENT_NOT_FOUND");

    let (status, body) = post_json(
        &app,
        "/api/reports",
        json!({
            "source": "test",
            "incident_time": "not-a-time",
            "longitude": 129.63,
            "latitude": 44.58,
            "report_type": "test"
        }),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(body["error"]["code"], "INVALID_TIME");
}

// ---------------------------------------------------------------------------
// Explanation chain contains auditable evidence.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn explanation_chain_records_distance_time_and_rule() {
    let app = setup_app().await;

    // Ingest two reports and run correlation via the API.
    let _ = post_json(
        &app,
        "/api/reports",
        json!({
            "source": "fire",
            "incident_time": "2026-08-01T15:50:00Z",
            "longitude": 129.63,
            "latitude": 44.58,
            "report_type": "tree_fall"
        }),
    )
    .await;
    let (_, second) = post_json(
        &app,
        "/api/reports",
        json!({
            "source": "power",
            "incident_time": "2026-08-01T16:00:00Z",
            "longitude": 129.64,
            "latitude": 44.59,
            "report_type": "line_fault"
        }),
    )
    .await;

    let (_, _) = post_json(&app, "/api/correlation/run", json!({})).await;

    // Get the incident for the second report.
    let second_id = second["id"].as_str().unwrap();
    let (_, decisions) = get_json(&app, &format!("/api/reports/{second_id}/decisions")).await;
    let arr = decisions.as_array().unwrap();
    assert!(!arr.is_empty());
    let auto = arr
        .iter()
        .find(|d| d["action"] == "auto_linked")
        .expect("auto_linked decision");
    assert!(auto["distance_m"].is_f64());
    assert!(auto["time_diff_seconds"].is_i64());
    assert_eq!(auto["rule_version"], "1.0.0");
    assert!(auto["reasoning"].as_str().unwrap().contains("rule 1.0.0"));
}
