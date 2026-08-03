//! End-to-end scenario tests over an in-process HTTP server backed by a fresh
//! in-memory SQLite database per test.

use std::net::SocketAddr;

use convection_incident_correlator::{api, init_store};
use serde_json::{json, Value};

async fn start_server() -> String {
    let unique = uuid::Uuid::new_v4().simple().to_string();
    let url = format!("sqlite:file:memdb-{unique}?mode=memory&cache=shared");
    let store = init_store(&url).await.expect("init store");
    let app = api::router(store);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr: SocketAddr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

fn client() -> reqwest::Client {
    reqwest::Client::new()
}

async fn ingest(base: &str, body: Value) -> reqwest::Response {
    client()
        .post(format!("{base}/reports"))
        .json(&body)
        .send()
        .await
        .expect("ingest send")
}

async fn correlate(base: &str, command_id: Option<&str>) -> Value {
    let body = match command_id {
        Some(c) => json!({ "command_id": c }),
        None => json!({}),
    };
    client()
        .post(format!("{base}/correlate"))
        .json(&body)
        .send()
        .await
        .expect("correlate send")
        .json()
        .await
        .expect("correlate json")
}

async fn split(
    base: &str,
    incident_id: &str,
    groups: Value,
    command_id: &str,
) -> reqwest::Response {
    client()
        .post(format!("{base}/split"))
        .json(&json!({ "incident_id": incident_id, "groups": groups, "command_id": command_id }))
        .send()
        .await
        .expect("split send")
}

async fn merge(base: &str, incident_ids: Value, command_id: &str) -> reqwest::Response {
    client()
        .post(format!("{base}/merge"))
        .json(&json!({ "incident_ids": incident_ids, "command_id": command_id }))
        .send()
        .await
        .expect("merge send")
}

async fn get_json(base: &str, path: &str) -> (reqwest::StatusCode, Value) {
    let r = client()
        .get(format!("{base}{path}"))
        .send()
        .await
        .expect("get send");
    let status = r.status();
    let body = r.json().await.expect("get json");
    (status, body)
}

async fn active_incident(base: &str, report_id: &str) -> Option<String> {
    let (_s, v) = get_json(base, &format!("/reports/{report_id}")).await;
    v["active_incident_id"].as_str().map(|s| s.to_string())
}

/// Seed the Mudanjiang cluster (RPT-MDJ-0001/0002/0003) and the Yanbian pair.
async fn seed_all(base: &str) {
    let reports = vec![
        json!({"id":"RPT-MDJ-0001","source":"fire_department","category":"tree_fall","longitude":129.6186,"latitude":44.5514,"observed_at":"2026-07-31T23:50:00+08:00"}),
        json!({"id":"RPT-MDJ-0002","source":"power_grid","category":"line_fault","longitude":129.6321,"latitude":44.5702,"observed_at":"2026-08-01T00:20:00+08:00"}),
        json!({"id":"RPT-MDJ-0003","source":"public_hotline","category":"hail","longitude":129.6008,"latitude":44.5390,"observed_at":"2026-08-01T00:21:00+08:00"}),
        json!({"id":"RPT-YB-0001","source":"public_hotline","category":"roof_damage","longitude":129.5091,"latitude":42.9047,"observed_at":"2026-08-01T00:05:00+08:00"}),
        json!({"id":"RPT-YB-0002","source":"fire_department","category":"flooding","longitude":129.5091,"latitude":42.949666017186,"observed_at":"2026-08-01T00:35:00+08:00"}),
    ];
    for r in reports {
        assert_eq!(ingest(base, r).await.status(), 201);
    }
}

#[tokio::test]
async fn mudanjiang_cluster_correlates_and_yanbian_pair_correlates() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;

    // The three Mudanjiang reports share one incident.
    let i1 = active_incident(&base, "RPT-MDJ-0001").await.unwrap();
    let i2 = active_incident(&base, "RPT-MDJ-0002").await.unwrap();
    let i3 = active_incident(&base, "RPT-MDJ-0003").await.unwrap();
    assert_eq!(i1, i2);
    assert_eq!(i1, i3);
    assert_eq!(i1, "auto::RPT-MDJ-0001"); // anchor = earliest report

    // The Yanbian pair (exactly 1800 s / 5000 m apart) also correlates into one incident.
    let y1 = active_incident(&base, "RPT-YB-0001").await.unwrap();
    let y2 = active_incident(&base, "RPT-YB-0002").await.unwrap();
    assert_eq!(y1, y2);
    assert_eq!(y1, "auto::RPT-YB-0001");
    assert_ne!(i1, y1);
}

#[tokio::test]
async fn split_partitions_into_two_new_active_incidents_and_supersedes_original() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;

    let parent = active_incident(&base, "RPT-MDJ-0001").await.unwrap();

    // split-01: {0001} and {0002, 0003}.
    let resp = split(
        &base,
        &parent,
        json!([["RPT-MDJ-0001"], ["RPT-MDJ-0002", "RPT-MDJ-0003"]]),
        "split-01",
    )
    .await;
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.expect("json");

    assert_eq!(body["parent_status"], "superseded");
    let new_ids = body["new_incident_ids"].as_array().unwrap();
    assert_eq!(new_ids.len(), 2);
    // Deterministic ids seeded by the command id, ordered by earliest member.
    assert_eq!(new_ids[0], "split-01::1"); // contains 0001 (23:50, earliest)
    assert_eq!(new_ids[1], "split-01::2"); // contains 0002/0003

    // Parent is superseded.
    let (_s, parent_view) = get_json(&base, &format!("/incidents/{parent}")).await;
    assert_eq!(parent_view["status"], "superseded");

    // First new incident: only 0001, active, manual.
    let (_s, a) = get_json(&base, "/incidents/split-01::1").await;
    assert_eq!(a["status"], "active");
    assert_eq!(a["kind"], "manual");
    let a_members: Vec<&str> = a["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(a_members, vec!["RPT-MDJ-0001"]);

    // Second new incident: 0002 and 0003 (not left unassigned).
    let (_s, b) = get_json(&base, "/incidents/split-01::2").await;
    let mut b_members: Vec<&str> = b["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    b_members.sort();
    assert_eq!(b_members, vec!["RPT-MDJ-0002", "RPT-MDJ-0003"]);

    // Every report keeps exactly one active membership (none orphaned).
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0001").await.unwrap(),
        "split-01::1"
    );
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0002").await.unwrap(),
        "split-01::2"
    );
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0003").await.unwrap(),
        "split-01::2"
    );
}

#[tokio::test]
async fn split_survives_subsequent_auto_correlation() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;
    let parent = active_incident(&base, "RPT-MDJ-0001").await.unwrap();
    split(
        &base,
        &parent,
        json!([["RPT-MDJ-0001"], ["RPT-MDJ-0002", "RPT-MDJ-0003"]]),
        "split-01",
    )
    .await;

    // Repeated automatic passes must not re-merge the split groups.
    for _ in 0..3 {
        correlate(&base, None).await;
        assert_eq!(
            active_incident(&base, "RPT-MDJ-0001").await.unwrap(),
            "split-01::1"
        );
        assert_eq!(
            active_incident(&base, "RPT-MDJ-0002").await.unwrap(),
            "split-01::2"
        );
        assert_eq!(
            active_incident(&base, "RPT-MDJ-0003").await.unwrap(),
            "split-01::2"
        );
    }
}

#[tokio::test]
async fn duplicate_split_command_returns_same_two_new_ids() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;
    let parent = active_incident(&base, "RPT-MDJ-0001").await.unwrap();

    let groups = json!([["RPT-MDJ-0001"], ["RPT-MDJ-0002", "RPT-MDJ-0003"]]);
    let first: Value = split(&base, &parent, groups.clone(), "split-01")
        .await
        .json()
        .await
        .expect("json");

    // Replaying split-01 returns the first response verbatim (even though the parent is
    // now superseded and would otherwise be un-splittable).
    let again: Value = split(&base, &parent, groups, "split-01")
        .await
        .json()
        .await
        .expect("json");
    assert_eq!(first, again);
    assert_eq!(again["new_incident_ids"][0], "split-01::1");
    assert_eq!(again["new_incident_ids"][1], "split-01::2");
}

#[tokio::test]
async fn split_must_cover_all_members_no_orphan() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;
    let parent = active_incident(&base, "RPT-MDJ-0001").await.unwrap();

    // Leaving out 0003 is rejected — a report may not be pulled out into no incident.
    let resp = split(
        &base,
        &parent,
        json!([["RPT-MDJ-0001"], ["RPT-MDJ-0002"]]),
        "split-bad",
    )
    .await;
    assert_eq!(resp.status(), 422);
    let body: Value = resp.json().await.expect("json");
    assert_eq!(body["code"], "VALIDATION_INVALID_PARTITION");
}

#[tokio::test]
async fn concurrent_split_correlate_and_replay_keep_single_active_membership() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;
    let parent = active_incident(&base, "RPT-MDJ-0001").await.unwrap();
    let groups = json!([["RPT-MDJ-0001"], ["RPT-MDJ-0002", "RPT-MDJ-0003"]]);

    let mut handles = Vec::new();
    for i in 0..12 {
        let b = base.clone();
        let p = parent.clone();
        let g = groups.clone();
        handles.push(tokio::spawn(async move {
            match i % 3 {
                0 => {
                    let _ = split(&b, &p, g, "split-01").await;
                }
                1 => {
                    let _ = correlate(&b, Some("corr-pass")).await;
                }
                _ => {
                    let _ = correlate(&b, None).await;
                }
            }
        }));
    }
    for h in handles {
        let _ = h.await;
    }
    // A final unguarded correlate that would try to re-merge.
    correlate(&base, None).await;

    // Invariant: each report has exactly one active membership, and the split held.
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0001").await.unwrap(),
        "split-01::1"
    );
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0002").await.unwrap(),
        "split-01::2"
    );
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0003").await.unwrap(),
        "split-01::2"
    );

    // split-01::1 has exactly one member.
    let (_s, a) = get_json(&base, "/incidents/split-01::1").await;
    assert_eq!(a["members"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn yanbian_pair_is_exactly_at_thresholds() {
    let base = start_server().await;
    seed_all(&base).await;

    // Distance and time diff between the Yanbian pair are exactly at the inclusive bounds.
    let (_s, cands) = get_json(&base, "/reports/RPT-YB-0001/candidates").await;
    let c = cands["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["report_id"] == "RPT-YB-0002")
        .expect("candidate YB-0002");
    assert_eq!(c["time_diff_s"].as_i64().unwrap(), 1800);
    let dist = c["distance_m"].as_f64().unwrap();
    assert!((dist - 5000.0).abs() < 0.01, "distance ~5000 m, got {dist}");
    assert!(c["correlatable"].as_bool().unwrap());
}

#[tokio::test]
async fn lon_lat_inversion_is_rejected_with_stable_code() {
    let base = start_server().await;
    let resp = ingest(
        &base,
        json!({"id":"bad","source":"s","category":"c","longitude":44.55,"latitude":129.6,"observed_at":"2026-08-01T00:00:00+08:00"}),
    )
    .await;
    assert_eq!(resp.status(), 422);
    let body: Value = resp.json().await.expect("json");
    assert_eq!(body["code"], "VALIDATION_INVALID_LATITUDE");
}

#[tokio::test]
async fn explanation_is_stable_and_carries_metrics() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;

    let (_s, e) = get_json(&base, "/reports/RPT-MDJ-0003/explanation").await;
    assert_eq!(e["anchor_report_id"], "RPT-MDJ-0001");
    let hops = e["hops"].as_array().unwrap();
    for hop in hops {
        assert!(hop["distance_m"].as_f64().unwrap() <= 25_000.0);
        assert!(hop["time_diff_s"].as_i64().unwrap() <= 1800);
        assert_eq!(hop["rule_version"], "corr-v1");
    }
    // No drift after another pass.
    correlate(&base, None).await;
    let (_s, e2) = get_json(&base, "/reports/RPT-MDJ-0003/explanation").await;
    assert_eq!(e["anchor_report_id"], e2["anchor_report_id"]);
}

/// Perform the split-01 partition and return the parent incident id.
async fn do_split_01(base: &str) -> String {
    correlate(base, None).await;
    let parent = active_incident(base, "RPT-MDJ-0001").await.unwrap();
    let resp = split(
        base,
        &parent,
        json!([["RPT-MDJ-0001"], ["RPT-MDJ-0002", "RPT-MDJ-0003"]]),
        "split-01",
    )
    .await;
    assert_eq!(resp.status(), 200);
    parent
}

#[tokio::test]
async fn merge_02_is_blocked_by_split_protection_with_stable_code() {
    let base = start_server().await;
    seed_all(&base).await;
    do_split_01(&base).await;

    // Trying to re-merge the two incidents produced by split-01 must fail with a stable code.
    let resp = merge(&base, json!(["split-01::1", "split-01::2"]), "merge-02").await;
    assert_eq!(resp.status(), 409);
    let body: Value = resp.json().await.expect("json");
    assert_eq!(body["code"], "CONFLICT_MERGE_PROTECTED");

    // Memberships are untouched by the rejected merge.
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0001").await.unwrap(),
        "split-01::1"
    );
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0002").await.unwrap(),
        "split-01::2"
    );
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0003").await.unwrap(),
        "split-01::2"
    );
}

#[tokio::test]
async fn merge_02_rejection_is_stable_under_reordered_replays() {
    let base = start_server().await;
    seed_all(&base).await;
    do_split_01(&base).await;

    // Replay merge-02 with the incident order swapped: same stable rejection every time.
    for ids in [
        json!(["split-01::1", "split-01::2"]),
        json!(["split-01::2", "split-01::1"]),
        json!(["split-01::1", "split-01::2"]),
    ] {
        let resp = merge(&base, ids, "merge-02").await;
        assert_eq!(resp.status(), 409);
        let body: Value = resp.json().await.expect("json");
        assert_eq!(body["code"], "CONFLICT_MERGE_PROTECTED");
    }

    // A protected, rejected merge leaves no lineage and does not create an incident.
    let (status, _b) = get_json(&base, "/incidents/merge-02::merged").await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn merge_03_merges_two_unprotected_incidents() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;

    // Two independent, unprotected active incidents: the Mudanjiang cluster and the
    // Yanbian pair (no split ever separated them).
    let mdj = active_incident(&base, "RPT-MDJ-0001").await.unwrap();
    let yb = active_incident(&base, "RPT-YB-0001").await.unwrap();
    assert_ne!(mdj, yb);

    let resp = merge(&base, json!([mdj, yb]), "merge-03").await;
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.expect("json");
    assert_eq!(body["new_incident_id"], "merge-03::merged");
    // Sources are reported sorted (order-independent).
    let mut expected = vec![mdj.clone(), yb.clone()];
    expected.sort();
    let got: Vec<String> = body["source_incident_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert_eq!(got, expected);

    // All five reports now belong to the merged incident.
    for r in [
        "RPT-MDJ-0001",
        "RPT-MDJ-0002",
        "RPT-MDJ-0003",
        "RPT-YB-0001",
        "RPT-YB-0002",
    ] {
        assert_eq!(active_incident(&base, r).await.unwrap(), "merge-03::merged");
    }

    // The sources are superseded.
    let (_s, src) = get_json(&base, &format!("/incidents/{mdj}")).await;
    assert_eq!(src["status"], "superseded");
}

#[tokio::test]
async fn merge_03_is_stable_under_reordered_replays() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;
    let mdj = active_incident(&base, "RPT-MDJ-0001").await.unwrap();
    let yb = active_incident(&base, "RPT-YB-0001").await.unwrap();

    let first: Value = merge(&base, json!([mdj, yb]), "merge-03")
        .await
        .json()
        .await
        .expect("json");

    // Replay out of order — the response and memberships are identical.
    let again: Value = merge(&base, json!([yb, mdj]), "merge-03")
        .await
        .json()
        .await
        .expect("json");
    assert_eq!(first, again);

    for r in [
        "RPT-MDJ-0001",
        "RPT-MDJ-0002",
        "RPT-MDJ-0003",
        "RPT-YB-0001",
        "RPT-YB-0002",
    ] {
        assert_eq!(active_incident(&base, r).await.unwrap(), "merge-03::merged");
    }
}

#[tokio::test]
async fn merge_audit_lineage_preserves_ids_rule_and_command() {
    let base = start_server().await;
    seed_all(&base).await;
    correlate(&base, None).await;
    let mdj = active_incident(&base, "RPT-MDJ-0001").await.unwrap();
    let yb = active_incident(&base, "RPT-YB-0001").await.unwrap();
    merge(&base, json!([mdj, yb]), "merge-03").await;

    // The merged incident records both original incidents as parents, with rule + command.
    let (_s, lin) = get_json(&base, "/incidents/merge-03::merged/lineage").await;
    let descended: Vec<(String, String, String)> = lin["descended_from"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["parent_incident_id"].as_str().unwrap().to_string(),
                e["command_id"].as_str().unwrap().to_string(),
                e["rule_version"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let mut parents: Vec<String> = descended.iter().map(|d| d.0.clone()).collect();
    parents.sort();
    let mut expected = vec![mdj.clone(), yb.clone()];
    expected.sort();
    assert_eq!(parents, expected);
    for (_p, cmd, rv) in &descended {
        assert_eq!(cmd, "merge-03");
        assert_eq!(rv, "corr-v1");
    }
    // Each source incident points forward to the merged child.
    let (_s, src_lin) = get_json(&base, &format!("/incidents/{mdj}/lineage")).await;
    assert_eq!(
        src_lin["superseded_into"][0]["child_incident_id"],
        "merge-03::merged"
    );
    assert_eq!(src_lin["superseded_into"][0]["command_id"], "merge-03");
}

#[tokio::test]
async fn concurrent_reordered_replays_of_both_merges_keep_stable_state() {
    let base = start_server().await;
    seed_all(&base).await;
    do_split_01(&base).await;

    // Two more unprotected incidents for merge-03: the Yanbian pair is one active incident;
    // ingest a third standalone report far away to be the second.
    assert_eq!(
        ingest(
            &base,
            json!({"id":"RPT-HLBE-0001","source":"power_grid","category":"line_fault","longitude":124.0,"latitude":49.2,"observed_at":"2026-08-01T01:00:00+08:00"})
        )
        .await
        .status(),
        201
    );
    correlate(&base, None).await;
    let yb = active_incident(&base, "RPT-YB-0001").await.unwrap();
    let hlbe = active_incident(&base, "RPT-HLBE-0001").await.unwrap();

    // Fire reordered replays of merge-02 (must always be rejected) and merge-03
    // (must merge yb + hlbe) concurrently.
    let mut handles = Vec::new();
    for i in 0..16 {
        let b = base.clone();
        let yb = yb.clone();
        let hlbe = hlbe.clone();
        handles.push(tokio::spawn(async move {
            match i % 4 {
                0 => {
                    let _ = merge(&b, json!(["split-01::1", "split-01::2"]), "merge-02").await;
                }
                1 => {
                    let _ = merge(&b, json!(["split-01::2", "split-01::1"]), "merge-02").await;
                }
                2 => {
                    let _ = merge(&b, json!([yb, hlbe]), "merge-03").await;
                }
                _ => {
                    let _ = merge(&b, json!([hlbe, yb]), "merge-03").await;
                }
            }
        }));
    }
    for h in handles {
        let _ = h.await;
    }

    // Split protection held: the split-01 groups were never merged.
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0001").await.unwrap(),
        "split-01::1"
    );
    assert_eq!(
        active_incident(&base, "RPT-MDJ-0002").await.unwrap(),
        "split-01::2"
    );
    let (mstatus, _m) = get_json(&base, "/incidents/merge-02::merged").await;
    assert_eq!(mstatus, 404);

    // merge-03 applied exactly once, regardless of replay order.
    assert_eq!(
        active_incident(&base, "RPT-YB-0001").await.unwrap(),
        "merge-03::merged"
    );
    assert_eq!(
        active_incident(&base, "RPT-YB-0002").await.unwrap(),
        "merge-03::merged"
    );
    assert_eq!(
        active_incident(&base, "RPT-HLBE-0001").await.unwrap(),
        "merge-03::merged"
    );

    // Every report keeps exactly one active membership (spot-check the merged incident).
    let (_s, merged) = get_json(&base, "/incidents/merge-03::merged").await;
    let members: Vec<&str> = merged["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(members.len(), 3);
}
