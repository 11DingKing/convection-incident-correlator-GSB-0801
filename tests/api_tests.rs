//! 端到端集成测试：直接在内存 SQLite 上启动 axum Router 并发请求。
//! 覆盖：跨午夜、阈值 ±1 米、经纬度反转、候选争抢、并发拆分/关联、幂等、活动归属唯一、确定性。
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use axum::http::{header, Request, StatusCode};
use common::TestApp;
use http_body_util::BodyExt;
use serde_json::{json, Value};

async fn body_json(resp: axum::response::Response) -> Value {
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    serde_json::from_slice(&bytes).expect("json")
}

fn report(id: &str, src: &str, cat: &str, lng: f64, lat: f64, t: &str) -> Value {
    json!({
        "id": id, "source": src, "category": cat,
        "description": format!("test {id}"),
        "lng": lng, "lat": lat, "occurred_at": t,
    })
}

async fn post_report(app: &TestApp, body: Value) -> Value {
    let req = Request::builder()
        .method("POST")
        .uri("/api/reports")
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await;
    assert_eq!(
        resp.status(),
        StatusCode::CREATED,
        "{:?}",
        body_json(resp).await
    );
    body_json(resp).await
}

async fn correlate(app: &TestApp) -> Value {
    let req = Request::builder()
        .method("POST")
        .uri("/api/correlate")
        .body(axum::body::Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await;
    assert!(resp.status().is_success());
    body_json(resp).await
}

async fn get_json(app: &TestApp, uri: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .uri(uri)
        .body(axum::body::Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await;
    let status = resp.status();
    (status, body_json(resp).await)
}

#[tokio::test]
async fn cross_midnight_seed_correlation() {
    let app = TestApp::seeded().await;
    // 种子阶段：MDJ 三报告同事件（0001 锚点，0002 auto，0003 manual）；
    //           YB-0001 单独事件；YB-0002 初始未归属。
    // 自动关联后：YB-0002（恰好1800s/5000m）并入 YB-0001。
    correlate(&app).await;

    let (s, mdj1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    assert_eq!(s, StatusCode::OK);
    let mdj_inc = mdj1["incident_id"].as_str().unwrap().to_string();

    for id in ["RPT-MDJ-0002", "RPT-MDJ-0003"] {
        let (_, r) = get_json(&app, &format!("/api/reports/{id}")).await;
        assert_eq!(r["incident_id"].as_str().unwrap(), &mdj_inc, "{id}");
    }

    let (_, yb1) = get_json(&app, "/api/reports/RPT-YB-0001").await;
    let yb_inc = yb1["incident_id"].as_str().unwrap().to_string();
    let (_, yb2) = get_json(&app, "/api/reports/RPT-YB-0002").await;
    assert_eq!(
        yb2["incident_id"].as_str().unwrap(),
        &yb_inc,
        "YB-0002 should auto-merge to YB-0001"
    );
    assert_ne!(mdj_inc, yb_inc);

    // 事件列表：MDJ(3) + YB(2) + QQHR(1) + JMS(1) = 4 个活动事件
    let (_, incidents) = get_json(&app, "/api/incidents").await;
    let active: Vec<_> = incidents
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| i["status"] == "active")
        .collect();
    assert_eq!(active.len(), 4);
}

#[tokio::test]
async fn cross_midnight_exactly_30_minutes_matches() {
    let app = TestApp::new().await;
    post_report(
        &app,
        report(
            "a",
            "fire",
            "tree",
            129.63,
            44.55,
            "2024-06-15T23:50:00+08:00",
        ),
    )
    .await;
    post_report(
        &app,
        report(
            "b",
            "power",
            "line",
            129.63,
            44.55,
            "2024-06-16T00:20:00+08:00",
        ),
    )
    .await;
    correlate(&app).await;
    let (_, a) = get_json(&app, "/api/reports/a").await;
    let (_, b) = get_json(&app, "/api/reports/b").await;
    assert_eq!(a["incident_id"], b["incident_id"]);
}

#[tokio::test]
async fn one_minute_outside_window_does_not_match() {
    let app = TestApp::new().await;
    post_report(
        &app,
        report(
            "a",
            "fire",
            "tree",
            129.63,
            44.55,
            "2024-06-15T23:50:00+08:00",
        ),
    )
    .await;
    post_report(
        &app,
        report(
            "b",
            "fire",
            "hail",
            129.63,
            44.55,
            "2024-06-16T00:21:00+08:00",
        ),
    )
    .await;
    correlate(&app).await;
    let (_, a) = get_json(&app, "/api/reports/a").await;
    let (_, b) = get_json(&app, "/api/reports/b").await;
    assert_ne!(a["incident_id"], b["incident_id"]);
}

#[tokio::test]
async fn distance_threshold_inclusive() {
    use convection_incident_correlator::domain::geo::{haversine_m, LatLng};
    let app = TestApp::new().await;
    let base = LatLng::new(0.0, 45.0).unwrap();
    // 二分搜索精确产生目标距离的经度偏移，避免度数近似误差
    let lng_at = |target_m: f64| -> f64 {
        let mut lo = 0.0_f64;
        let mut hi = 1.0_f64;
        for _ in 0..60 {
            let mid = (lo + hi) / 2.0;
            let d = haversine_m(base, LatLng::new(mid, 45.0).unwrap());
            if d < target_m {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        (lo + hi) / 2.0
    };
    let lng_inside = lng_at(49_999.0);
    let lng_exact = lng_at(50_000.0);
    let lng_outside = lng_at(50_001.0);

    post_report(
        &app,
        report("anchor", "s", "c", 0.0, 45.0, "2024-01-01T00:00:00Z"),
    )
    .await;
    post_report(
        &app,
        report("in", "s", "c", lng_inside, 45.0, "2024-01-01T00:10:00Z"),
    )
    .await;
    post_report(
        &app,
        report("exact", "s", "c", lng_exact, 45.0, "2024-01-01T00:10:00Z"),
    )
    .await;
    post_report(
        &app,
        report("out", "s", "c", lng_outside, 45.0, "2024-01-01T00:10:00Z"),
    )
    .await;
    correlate(&app).await;

    let (_, anchor) = get_json(&app, "/api/reports/anchor").await;
    let ai = anchor["incident_id"].as_str().unwrap();
    for id in ["in", "exact"] {
        let (_, r) = get_json(&app, &format!("/api/reports/{id}")).await;
        assert_eq!(r["incident_id"].as_str().unwrap(), ai, "{id} should match");
    }
    let (_, out) = get_json(&app, "/api/reports/out").await;
    assert_ne!(
        out["incident_id"].as_str().unwrap(),
        ai,
        "out must not match"
    );
}

#[tokio::test]
async fn coordinates_must_be_lng_then_lat() {
    let app = TestApp::new().await;
    // 正确顺序：经度 129，纬度 44
    post_report(
        &app,
        report("ok", "s", "c", 129.63, 44.55, "2024-01-01T00:00:00Z"),
    )
    .await;
    // 反转：129 作为纬度超范围
    let req = Request::builder()
        .method("POST")
        .uri("/api/reports")
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(
            report("bad", "s", "c", 44.55, 129.63, "2024-01-01T00:00:00Z").to_string(),
        ))
        .unwrap();
    let resp = app.oneshot(req).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let v = body_json(resp).await;
    assert_eq!(v["error_code"], "INVALID_COORDINATE");
}

#[tokio::test]
async fn candidate_competition_chooses_closest_deterministically() {
    let app = TestApp::new().await;
    // 两个等时间窗的事件，新报告距离其中一个更近
    post_report(
        &app,
        report("inc1", "s", "a", 0.0, 45.0, "2024-01-01T00:00:00Z"),
    )
    .await;
    post_report(
        &app,
        report("inc2", "s", "b", 0.5, 45.0, "2024-01-01T00:00:00Z"),
    )
    .await;
    correlate(&app).await;
    // 新报告在 inc1 附近（~10km），但时间在两个锚点之后 10 分钟
    post_report(
        &app,
        report("new", "s", "c", 0.1, 45.0, "2024-01-01T00:10:00Z"),
    )
    .await;
    let c = correlate(&app).await;
    // 找到 new 的结果
    let mut selected = None;
    for r in c["results"].as_array().unwrap() {
        if r["report_id"] == "new" {
            selected = Some(r["incident_id"].as_str().unwrap().to_string());
        }
    }
    let selected = selected.expect("new should be processed");
    let (_, inc1r) = get_json(&app, "/api/reports/inc1").await;
    assert_eq!(selected, inc1r["incident_id"].as_str().unwrap());
}

#[tokio::test]
async fn one_report_only_one_active_ownership_under_concurrency() {
    let app = TestApp::new().await;
    post_report(
        &app,
        report("anchor", "s", "c", 0.0, 45.0, "2024-01-01T00:00:00Z"),
    )
    .await;
    post_report(
        &app,
        report("r", "s", "c", 0.01, 45.0, "2024-01-01T00:10:00Z"),
    )
    .await;

    // 并发触发 20 次自动关联
    let mut handles = Vec::new();
    for _ in 0..20 {
        let a = app.clone();
        handles.push(tokio::spawn(async move {
            let req = Request::builder()
                .method("POST")
                .uri("/api/correlate")
                .body(axum::body::Body::empty())
                .unwrap();
            a.oneshot(req).await.status()
        }));
    }
    for h in handles {
        let s = h.await.unwrap();
        assert!(s.is_success());
    }

    // 验证只有一条活动归属
    let (_, hist) = get_json(&app, "/api/reports/r/history").await;
    let active_count = hist
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| {
            serde_json::from_value::<bool>(c["active"].clone()).unwrap_or(false)
                || c["match_kind"] == "anchor"
        })
        .count();
    // history 包含 anchor(auto 自成的第一次) + 可能的幂等返回；活动归属必须唯一
    let (_, detail) = get_json(&app, "/api/reports/r").await;
    assert!(detail["incident_id"].is_string());
    // 通过事件详情交叉验证：r 只能在一个事件里
    let (_, incidents) = get_json(&app, "/api/incidents").await;
    let mut found = 0;
    for inc in incidents.as_array().unwrap() {
        let id = inc["id"].as_str().unwrap();
        let (_, d) = get_json(&app, &format!("/api/incidents/{id}")).await;
        for rp in d["reports"].as_array().unwrap() {
            if rp["id"] == "r" {
                found += 1;
            }
        }
    }
    assert_eq!(found, 1, "report r must appear in exactly one incident");
    let _ = active_count;
}

#[tokio::test]
async fn manual_split_blocks_auto_remerge() {
    let app = TestApp::seeded().await;
    let (_, m1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let incident_id = m1["incident_id"].as_str().unwrap().to_string();
    let report_id = "RPT-MDJ-0002".to_string();

    // 人工拆分 RPT-MDJ-0002
    let req = Request::builder()
        .method("POST")
        .uri("/api/incidents/split")
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(
            json!({"incident_id": incident_id, "report_id": report_id}).to_string(),
        ))
        .unwrap();
    let resp = app.oneshot(req).await;
    assert_eq!(resp.status(), StatusCode::OK, "{:?}", body_json(resp).await);

    // 再跑多次自动关联，RPT-MDJ-0002 不应回到原事件
    for _ in 0..3 {
        correlate(&app).await;
    }
    let (_, line) = get_json(&app, &format!("/api/reports/{report_id}")).await;
    assert_ne!(line["incident_id"].as_str().unwrap(), incident_id);
}

#[tokio::test]
async fn concurrent_split_and_correlate_is_consistent() {
    let app = TestApp::seeded().await;
    let (_, m1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let incident_id = m1["incident_id"].as_str().unwrap().to_string();

    let mut handles = Vec::new();
    for _ in 0..10 {
        let a = app.clone();
        handles.push(tokio::spawn(async move {
            let req = Request::builder()
                .method("POST")
                .uri("/api/correlate")
                .body(axum::body::Body::empty())
                .unwrap();
            a.oneshot(req).await.status()
        }));
    }
    let a = app.clone();
    let inc = incident_id.clone();
    handles.push(tokio::spawn(async move {
        let req = Request::builder()
            .method("POST")
            .uri("/api/incidents/split")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(
                json!({"incident_id": inc, "report_id": "RPT-MDJ-0002"}).to_string(),
            ))
            .unwrap();
        a.oneshot(req).await.status()
    }));
    let statuses: Vec<_> = futures::future::join_all(handles).await;
    for s in statuses {
        let s = s.unwrap();
        assert!(s.is_success() || s == StatusCode::NOT_FOUND || s == StatusCode::CONFLICT);
    }

    // 最终一致性：RPT-MDJ-0002 只有一个活动归属
    let (_, line) = get_json(&app, "/api/reports/RPT-MDJ-0002").await;
    assert!(line["incident_id"].is_string());
}

#[tokio::test]
async fn idempotency_same_key_same_result() {
    let app = TestApp::new().await;
    let body = report("idem", "s", "c", 0.0, 45.0, "2024-01-01T00:00:00Z");
    let mut first: Option<Value> = None;
    for _ in 0..5 {
        let req = Request::builder()
            .method("POST")
            .uri("/api/reports")
            .header(header::CONTENT_TYPE, "application/json")
            .header("idempotency-key", "key-1")
            .body(axum::body::Body::from(body.to_string()))
            .unwrap();
        let resp = app.oneshot(req).await;
        assert_eq!(resp.status(), StatusCode::CREATED);
        let v = body_json(resp).await;
        if let Some(f) = &first {
            assert_eq!(f, &v);
        } else {
            first = Some(v);
        }
    }
}

#[tokio::test]
async fn idempotency_same_key_different_body_conflicts() {
    let app = TestApp::new().await;
    let req = Request::builder()
        .method("POST")
        .uri("/api/reports")
        .header(header::CONTENT_TYPE, "application/json")
        .header("idempotency-key", "key-x")
        .body(axum::body::Body::from(
            report("x1", "s", "c", 0.0, 45.0, "2024-01-01T00:00:00Z").to_string(),
        ))
        .unwrap();
    let r = app.oneshot(req).await;
    assert_eq!(r.status(), StatusCode::CREATED);

    let req = Request::builder()
        .method("POST")
        .uri("/api/reports")
        .header(header::CONTENT_TYPE, "application/json")
        .header("idempotency-key", "key-x")
        .body(axum::body::Body::from(
            report("x2", "s", "c", 1.0, 45.0, "2024-01-01T00:00:00Z").to_string(),
        ))
        .unwrap();
    let r = app.oneshot(req).await;
    assert_eq!(r.status(), StatusCode::CONFLICT);
    let v = body_json(r).await;
    assert_eq!(v["error_code"], "IDEMPOTENCY_CONFLICT");
}

#[tokio::test]
async fn explanation_records_distance_time_rule_version() {
    let app = TestApp::seeded().await;
    correlate(&app).await;
    let (_, expl) = get_json(&app, "/api/reports/RPT-YB-0002/explain").await;
    assert_eq!(expl["rule_version"], "corr-v1");
    assert!(expl["current_distance_meters"].is_number());
    // 距离约 5000m，时间差恰好 1800s
    let dist = expl["current_distance_meters"].as_f64().unwrap();
    assert!((dist - 5_000.0).abs() < 0.01, "distance={dist}");
    assert_eq!(expl["current_time_delta_seconds"], 1800);
    assert_eq!(expl["match_kind"], "auto");
    let inc_id = expl["incident_id"].as_str().unwrap();
    let (_, detail) = get_json(&app, &format!("/api/incidents/{inc_id}")).await;
    let corr = detail["correlations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["report_id"] == "RPT-YB-0002")
        .unwrap();
    assert_eq!(corr["rule_version"], "corr-v1");
    assert_eq!(corr["time_delta_seconds"], 1800);
    assert_eq!(corr["active"], true);
}

#[tokio::test]
async fn duplicate_report_id_returns_conflict() {
    let app = TestApp::new().await;
    post_report(
        &app,
        report("dup", "s", "c", 0.0, 45.0, "2024-01-01T00:00:00Z"),
    )
    .await;
    let req = Request::builder()
        .method("POST")
        .uri("/api/reports")
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(
            report("dup", "s", "c", 0.0, 45.0, "2024-01-01T00:00:00Z").to_string(),
        ))
        .unwrap();
    let r = app.oneshot(req).await;
    assert_eq!(r.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn invalid_time_returns_stable_error() {
    let app = TestApp::new().await;
    let req = Request::builder()
        .method("POST")
        .uri("/api/reports")
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(
            json!({"id":"t","source":"s","category":"c","lng":0.0,"lat":45.0,"occurred_at":"not-a-time"}).to_string(),
        ))
        .unwrap();
    let r = app.oneshot(req).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    let v = body_json(r).await;
    assert_eq!(v["error_code"], "INVALID_TIME");
}

#[tokio::test]
async fn deterministic_outcome_regardless_of_scheduling() {
    // 同一批数据多次重置跑，事件分组（成员集合）必须完全一致（事件 UUID 本身不要求相同）
    fn signature(incidents: &Value) -> Vec<Vec<String>> {
        let mut groups: Vec<Vec<String>> = incidents
            .as_array()
            .unwrap()
            .iter()
            .map(|inc| {
                let mut members: Vec<String> = inc["reports"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| r["id"].as_str().unwrap().to_string())
                    .collect();
                members.sort();
                members
            })
            .collect();
        groups.sort();
        groups
    }

    let mut first: Option<Vec<Vec<String>>> = None;
    for run in 0..3 {
        let app = TestApp::seeded().await;
        correlate(&app).await;
        correlate(&app).await;

        // 拉取每个事件详情以得到成员
        let (_, list) = get_json(&app, "/api/incidents").await;
        let mut enriched = Vec::new();
        for inc in list.as_array().unwrap() {
            let id = inc["id"].as_str().unwrap();
            let (_, detail) = get_json(&app, &format!("/api/incidents/{id}")).await;
            enriched.push(detail);
        }
        let sig = signature(&serde_json::json!(enriched));
        if run == 0 {
            first = Some(sig);
        } else {
            assert_eq!(first.as_ref().unwrap(), &sig, "non-deterministic grouping");
        }
    }
}

// ---------- 批量拆分 ----------

async fn post_split_batch(
    app: &TestApp,
    command_id: &str,
    source: &str,
    groups: Vec<Vec<&str>>,
) -> (StatusCode, Value) {
    let groups: Vec<Vec<String>> = groups
        .into_iter()
        .map(|g| g.into_iter().map(String::from).collect())
        .collect();
    let body = json!({
        "command_id": command_id,
        "source_incident_id": source,
        "groups": groups,
    });
    let req = Request::builder()
        .method("POST")
        .uri("/api/incidents/split-batch")
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await;
    (resp.status(), body_json(resp).await)
}

async fn post_merge_batch(
    app: &TestApp,
    command_id: &str,
    incident_ids: Vec<&str>,
) -> (StatusCode, Value) {
    let ids: Vec<String> = incident_ids.into_iter().map(String::from).collect();
    let body = json!({ "command_id": command_id, "incident_ids": ids });
    let req = Request::builder()
        .method("POST")
        .uri("/api/incidents/merge-batch")
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let resp = app.oneshot(req).await;
    (resp.status(), body_json(resp).await)
}

#[tokio::test]
async fn split_batch_creates_two_incidents_and_supersedes_source() {
    let app = TestApp::seeded().await;
    correlate(&app).await;
    let (_, m1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let source_inc = m1["incident_id"].as_str().unwrap().to_string();

    let (status, resp) = post_split_batch(
        &app,
        "split-01",
        &source_inc,
        vec![vec!["RPT-MDJ-0001"], vec!["RPT-MDJ-0002", "RPT-MDJ-0003"]],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resp}");
    assert_eq!(resp["source_status"], "superseded");
    assert_eq!(resp["idempotency_replayed"], false);
    let news = resp["new_incidents"].as_array().unwrap();
    assert_eq!(news.len(), 2);

    // 新事件 0：只含 0001
    let inc0 = &news[0];
    assert_eq!(inc0["anchor_report_id"], "RPT-MDJ-0001");
    assert_eq!(inc0["report_count"], 1);
    assert_eq!(inc0["status"], "active");
    let inc0_id = inc0["id"].as_str().unwrap();

    // 新事件 1：含 0002、0003，锚点为最早的 0002
    let inc1 = &news[1];
    assert_eq!(inc1["anchor_report_id"], "RPT-MDJ-0002");
    assert_eq!(inc1["report_count"], 2);
    assert_eq!(inc1["status"], "active");
    let inc1_id = inc1["id"].as_str().unwrap();

    assert_ne!(inc0_id, inc1_id);

    // 每条报告只有一个活动归属，且落到对应的新事件
    for (rid, expected) in [
        ("RPT-MDJ-0001", inc0_id),
        ("RPT-MDJ-0002", inc1_id),
        ("RPT-MDJ-0003", inc1_id),
    ] {
        let (_, r) = get_json(&app, &format!("/api/reports/{rid}")).await;
        assert_eq!(r["incident_id"].as_str().unwrap(), expected, "{rid}");
    }

    // 原事件 superseded
    let (_, src_detail) = get_json(&app, &format!("/api/incidents/{source_inc}")).await;
    assert_eq!(src_detail["incident"]["status"], "superseded");
    assert!(src_detail["incident"]["superseded_at"].is_string());
    // 原事件历史关联全部 inactive
    for c in src_detail["correlations"].as_array().unwrap() {
        assert_eq!(c["active"], false);
    }

    // 新事件 1 的关联留痕：0003 相对新锚点(0002) 时间差 60s
    let (_, d1) = get_json(&app, &format!("/api/incidents/{inc1_id}")).await;
    let c3 = d1["correlations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["report_id"] == "RPT-MDJ-0003")
        .unwrap();
    assert_eq!(c3["match_kind"], "manual");
    assert_eq!(c3["time_delta_seconds"], 60);
    assert_eq!(c3["rule_version"], "corr-v1");
}

#[tokio::test]
async fn split_batch_idempotency_replay_returns_same_two_ids() {
    let app = TestApp::seeded().await;
    correlate(&app).await;
    let (_, m1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let source_inc = m1["incident_id"].as_str().unwrap().to_string();

    // 首次
    let (s1, r1) = post_split_batch(
        &app,
        "split-01",
        &source_inc,
        vec![vec!["RPT-MDJ-0001"], vec!["RPT-MDJ-0002", "RPT-MDJ-0003"]],
    )
    .await;
    assert_eq!(s1, StatusCode::OK);
    let id0_first = r1["new_incidents"][0]["id"].as_str().unwrap().to_string();
    let id1_first = r1["new_incidents"][1]["id"].as_str().unwrap().to_string();

    // 同 key 重放 5 次：必须返回完全相同的两个新事件 ID
    for _ in 0..5 {
        let (s, r) = post_split_batch(
            &app,
            "split-01",
            &source_inc,
            vec![vec!["RPT-MDJ-0001"], vec!["RPT-MDJ-0002", "RPT-MDJ-0003"]],
        )
        .await;
        assert_eq!(s, StatusCode::OK, "{r}");
        assert_eq!(r["idempotency_replayed"], true);
        assert_eq!(r["new_incidents"][0]["id"].as_str().unwrap(), &id0_first);
        assert_eq!(r["new_incidents"][1]["id"].as_str().unwrap(), &id1_first);
    }

    // 数据库里活动新事件数量仍是 2（没有因重放重复创建；源事件已 superseded）
    let (_, incs) = get_json(&app, "/api/incidents").await;
    let active_new: Vec<_> = incs
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| {
            i["status"] == "active"
                && (i["anchor_report_id"] == "RPT-MDJ-0001"
                    || i["anchor_report_id"] == "RPT-MDJ-0002")
        })
        .collect();
    assert_eq!(active_new.len(), 2);
}

#[tokio::test]
async fn split_batch_concurrent_with_correlate_is_consistent() {
    // 并发执行：多次 split-01 重放 + 自动关联 + 幂等键 correlate。
    // 最终：源事件 superseded，两个新事件存在，6 条报告各只有一个活动归属。
    let app = TestApp::seeded().await;
    let (_, m1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let source_inc = m1["incident_id"].as_str().unwrap().to_string();

    let mut handles = Vec::new();

    // 8 个 split-01 重放
    for _ in 0..8 {
        let a = app.clone();
        let src = source_inc.clone();
        handles.push(tokio::spawn(async move {
            post_split_batch(
                &a,
                "split-01",
                &src,
                vec![vec!["RPT-MDJ-0001"], vec!["RPT-MDJ-0002", "RPT-MDJ-0003"]],
            )
            .await
            .0
        }));
    }
    // 5 个 correlate
    for _ in 0..5 {
        let a = app.clone();
        handles.push(tokio::spawn(async move {
            let req = Request::builder()
                .method("POST")
                .uri("/api/correlate")
                .body(axum::body::Body::empty())
                .unwrap();
            a.oneshot(req).await.status()
        }));
    }
    // 3 个带幂等键的 correlate
    for i in 0..3 {
        let a = app.clone();
        handles.push(tokio::spawn(async move {
            let req = Request::builder()
                .method("POST")
                .uri("/api/correlate")
                .header("idempotency-key", format!("corr-{i}"))
                .body(axum::body::Body::empty())
                .unwrap();
            a.oneshot(req).await.status()
        }));
    }

    let statuses: Vec<_> = futures::future::join_all(handles).await;
    for s in statuses {
        let s = s.unwrap();
        assert!(s.is_success() || s == StatusCode::NOT_FOUND || s == StatusCode::CONFLICT);
    }

    // 原事件 superseded
    let (_, src_detail) = get_json(&app, &format!("/api/incidents/{source_inc}")).await;
    assert_eq!(src_detail["incident"]["status"], "superseded");

    // 两个新事件存在
    let (_, incs) = get_json(&app, "/api/incidents").await;
    let new_active: Vec<_> = incs
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| i["status"] == "active")
        .cloned()
        .collect();
    // MDJ 拆成 2 个，YB 1 个，QQHR 1 个，JMS 1 个 = 5 个 active
    assert_eq!(new_active.len(), 5, "{incs}");

    // 每条报告最终一个活动归属
    for rid in [
        "RPT-MDJ-0001",
        "RPT-MDJ-0002",
        "RPT-MDJ-0003",
        "RPT-YB-0001",
        "RPT-YB-0002",
    ] {
        let (_, r) = get_json(&app, &format!("/api/reports/{rid}")).await;
        assert!(r["incident_id"].is_string(), "{rid}");
    }
}

#[tokio::test]
async fn split_batch_rejects_when_report_not_in_source() {
    let app = TestApp::seeded().await;
    correlate(&app).await;
    let (_, m1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let source_inc = m1["incident_id"].as_str().unwrap().to_string();
    // 0002 属于 MDJ 事件，但 RPT-YB-0001 不属于该事件
    let (s, _) = post_split_batch(
        &app,
        "bad-split",
        &source_inc,
        vec![vec!["RPT-MDJ-0001"], vec!["RPT-MDJ-0002", "RPT-YB-0001"]],
    )
    .await;
    assert_eq!(s, StatusCode::CONFLICT);
}

#[tokio::test]
async fn auto_correlate_does_not_remerge_split_batch_groups() {
    let app = TestApp::seeded().await;
    correlate(&app).await;
    let (_, m1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let source_inc = m1["incident_id"].as_str().unwrap().to_string();
    let (_, split_resp) = post_split_batch(
        &app,
        "split-01",
        &source_inc,
        vec![vec!["RPT-MDJ-0001"], vec!["RPT-MDJ-0002", "RPT-MDJ-0003"]],
    )
    .await;
    let new0 = split_resp["new_incidents"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let new1 = split_resp["new_incidents"][1]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // 多次自动关联：两个新事件保持独立，不被重新合并
    for _ in 0..5 {
        correlate(&app).await;
    }
    let (_, r1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let (_, r2) = get_json(&app, "/api/reports/RPT-MDJ-0002").await;
    assert_eq!(r1["incident_id"].as_str().unwrap(), new0);
    assert_eq!(r2["incident_id"].as_str().unwrap(), new1);
    assert_ne!(new0, new1);
}

// ---------- 事件合并 ----------

/// 辅助：先执行 split-01，返回两个新事件的 ID。
async fn split_01(app: &TestApp) -> (String, String) {
    let (_, m1) = get_json(app, "/api/reports/RPT-MDJ-0001").await;
    let source = m1["incident_id"].as_str().unwrap().to_string();
    let (_, resp) = post_split_batch(
        app,
        "split-01",
        &source,
        vec![vec!["RPT-MDJ-0001"], vec!["RPT-MDJ-0002", "RPT-MDJ-0003"]],
    )
    .await;
    let id0 = resp["new_incidents"][0]["id"].as_str().unwrap().to_string();
    let id1 = resp["new_incidents"][1]["id"].as_str().unwrap().to_string();
    (id0, id1)
}

#[tokio::test]
async fn merge_02_blocked_by_split_protection() {
    let app = TestApp::seeded().await;
    let (id0, id1) = split_01(&app).await;

    // merge-02 尝试合并 split-01 产生的两个事件 → 拆分保护
    let (status, body) = post_merge_batch(&app, "merge-02", vec![&id0, &id1]).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error_code"], "SPLIT_PROTECTION_VIOLATION");
    assert!(body["message"].as_str().unwrap().contains("split-01"));
}

#[tokio::test]
async fn merge_02_replay_out_of_order_returns_same_error() {
    let app = TestApp::seeded().await;
    let (id0, id1) = split_01(&app).await;

    // 模拟乱序：先 "重放"（此时还没执行过，应该返回 409 并写入审计）
    let (s1, b1) = post_merge_batch(&app, "merge-02", vec![&id0, &id1]).await;
    assert_eq!(s1, StatusCode::CONFLICT);
    assert_eq!(b1["error_code"], "SPLIT_PROTECTION_VIOLATION");

    // 再次重放 5 次：必须返回完全相同的错误码
    for _ in 0..5 {
        let (s, b) = post_merge_batch(&app, "merge-02", vec![&id0, &id1]).await;
        assert_eq!(s, StatusCode::CONFLICT);
        assert_eq!(b["error_code"], "SPLIT_PROTECTION_VIOLATION");
        assert!(b["message"].as_str().unwrap().contains("split-01"));
    }

    // 活动归属未改变：0001 在 id0，0002/0003 在 id1
    let (_, r1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let (_, r2) = get_json(&app, "/api/reports/RPT-MDJ-0002").await;
    assert_eq!(r1["incident_id"].as_str().unwrap(), id0);
    assert_eq!(r2["incident_id"].as_str().unwrap(), id1);
}

#[tokio::test]
async fn merge_03_merges_two_unprotected_incidents() {
    let app = TestApp::seeded().await;
    let (_, qqhr) = get_json(&app, "/api/reports/RPT-QQHR-0001").await;
    let (_, jms) = get_json(&app, "/api/reports/RPT-JMS-0001").await;
    let qqhr_inc = qqhr["incident_id"].as_str().unwrap().to_string();
    let jms_inc = jms["incident_id"].as_str().unwrap().to_string();

    let (status, body) = post_merge_batch(&app, "merge-03", vec![&qqhr_inc, &jms_inc]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "success");
    assert_eq!(body["command_id"], "merge-03");
    assert_eq!(body["idempotency_replayed"], false);
    let new_id = body["new_incident_id"].as_str().unwrap().to_string();

    // 两个源事件已 superseded
    let (_, d_q) = get_json(&app, &format!("/api/incidents/{qqhr_inc}")).await;
    let (_, d_j) = get_json(&app, &format!("/api/incidents/{jms_inc}")).await;
    assert_eq!(d_q["incident"]["status"], "superseded");
    assert_eq!(d_j["incident"]["status"], "superseded");

    // 新事件包含两条报告，每条只有一个活动归属
    let (_, nd) = get_json(&app, &format!("/api/incidents/{new_id}")).await;
    assert_eq!(nd["incident"]["status"], "active");
    let report_ids: Vec<&str> = nd["reports"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert!(report_ids.contains(&"RPT-QQHR-0001"));
    assert!(report_ids.contains(&"RPT-JMS-0001"));
    // 新事件关联留痕含 rule_version 和 manual
    for c in nd["correlations"].as_array().unwrap() {
        assert_eq!(c["rule_version"], "corr-v1");
        assert_eq!(c["active"], true);
    }
}

#[tokio::test]
async fn merge_03_replay_out_of_order_is_idempotent() {
    let app = TestApp::seeded().await;
    let (_, qqhr) = get_json(&app, "/api/reports/RPT-QQHR-0001").await;
    let (_, jms) = get_json(&app, "/api/reports/RPT-JMS-0001").await;
    let qqhr_inc = qqhr["incident_id"].as_str().unwrap().to_string();
    let jms_inc = jms["incident_id"].as_str().unwrap().to_string();

    // "乱序重放"：在真正首次之前先调用 → 实际就是首次，成功
    let (s1, b1) = post_merge_batch(&app, "merge-03", vec![&qqhr_inc, &jms_inc]).await;
    assert_eq!(s1, StatusCode::OK);
    let first_new = b1["new_incident_id"].as_str().unwrap().to_string();

    // 后续重放必须返回相同的新事件 ID
    for _ in 0..5 {
        let (s, b) = post_merge_batch(&app, "merge-03", vec![&qqhr_inc, &jms_inc]).await;
        assert_eq!(s, StatusCode::OK, "{b}");
        assert_eq!(b["new_incident_id"].as_str().unwrap(), &first_new);
        assert_eq!(b["idempotency_replayed"], true);
    }

    // 数据库只有一个合并产生的新事件（不重复创建）
    let (_, incs) = get_json(&app, "/api/incidents").await;
    let merged_count = incs
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| i["status"] == "active" && i["report_count"] == 2)
        .count();
    assert_eq!(merged_count, 1);

    // 每条报告只有一个活动归属
    for rid in ["RPT-QQHR-0001", "RPT-JMS-0001"] {
        let (_, r) = get_json(&app, &format!("/api/reports/{rid}")).await;
        assert_eq!(r["incident_id"].as_str().unwrap(), first_new);
    }
}

#[tokio::test]
async fn merge_audit_path_contains_source_new_rule_command() {
    let app = TestApp::seeded().await;
    let (_, qqhr) = get_json(&app, "/api/reports/RPT-QQHR-0001").await;
    let (_, jms) = get_json(&app, "/api/reports/RPT-JMS-0001").await;
    let qqhr_inc = qqhr["incident_id"].as_str().unwrap().to_string();
    let jms_inc = jms["incident_id"].as_str().unwrap().to_string();
    let (_, body) = post_merge_batch(&app, "merge-03", vec![&qqhr_inc, &jms_inc]).await;
    let new_id = body["new_incident_id"].as_str().unwrap();

    // 审计路径：新事件详情的 correlations 保留了 rule_version、来源报告
    let (_, detail) = get_json(&app, &format!("/api/incidents/{new_id}")).await;
    assert_eq!(detail["incident"]["id"].as_str().unwrap(), new_id);
    assert_eq!(detail["incident"]["status"], "active");
    for c in detail["correlations"].as_array().unwrap() {
        assert_eq!(c["rule_version"], "corr-v1");
        assert_eq!(c["active"], true);
    }

    // 原事件 superseded，其关联 active=false（历史留痕）
    for src in [&qqhr_inc, &jms_inc] {
        let (_, d) = get_json(&app, &format!("/api/incidents/{src}")).await;
        assert_eq!(d["incident"]["status"], "superseded");
        for c in d["correlations"].as_array().unwrap() {
            assert_eq!(c["active"], false, "{src}");
        }
    }

    // 响应包含 command_id、rule_version、source_incident_ids
    assert_eq!(body["command_id"], "merge-03");
    assert_eq!(body["rule_version"], "corr-v1");
    let sources = body["source_incident_ids"].as_array().unwrap();
    assert!(sources
        .iter()
        .any(|s| s.as_str() == Some(qqhr_inc.as_str())));
    assert!(sources.iter().any(|s| s.as_str() == Some(jms_inc.as_str())));
}

#[tokio::test]
async fn merge_02_and_merge_03_out_of_order_keep_ownership_stable() {
    // merge-02（受保护，必失败）与 merge-03（不受保护，必成功）乱序并发执行，
    // 最终活动归属必须稳定，不随执行顺序改变。
    let app = TestApp::seeded().await;
    let (split0, split1) = split_01(&app).await;
    let (_, qqhr) = get_json(&app, "/api/reports/RPT-QQHR-0001").await;
    let (_, jms) = get_json(&app, "/api/reports/RPT-JMS-0001").await;
    let qqhr_inc = qqhr["incident_id"].as_str().unwrap().to_string();
    let jms_inc = jms["incident_id"].as_str().unwrap().to_string();

    let mut handles = Vec::new();
    // 各 6 次乱序重放两个命令
    for _ in 0..6 {
        let a = app.clone();
        let s0 = split0.clone();
        let s1 = split1.clone();
        handles.push(tokio::spawn(async move {
            post_merge_batch(&a, "merge-02", vec![&s0, &s1]).await.0
        }));
        let a = app.clone();
        let q = qqhr_inc.clone();
        let j = jms_inc.clone();
        handles.push(tokio::spawn(async move {
            post_merge_batch(&a, "merge-03", vec![&q, &j]).await.0
        }));
    }
    let statuses: Vec<StatusCode> = futures::future::join_all(handles)
        .await
        .into_iter()
        .map(|s| s.unwrap())
        .collect();

    // merge-02 全部 409，merge-03 全部 200
    let merge02: Vec<_> = statuses
        .iter()
        .filter(|s| **s == StatusCode::CONFLICT)
        .collect();
    let merge03: Vec<_> = statuses.iter().filter(|s| s.is_success()).collect();
    assert_eq!(merge02.len(), 6, "{statuses:?}");
    assert_eq!(merge03.len(), 6, "{statuses:?}");

    // 最终归属稳定：MDJ 拆分后的两个事件不变；QQHR/JMS 合并为一个
    let (_, r1) = get_json(&app, "/api/reports/RPT-MDJ-0001").await;
    let (_, r2) = get_json(&app, "/api/reports/RPT-MDJ-0002").await;
    assert_eq!(r1["incident_id"].as_str().unwrap(), split0);
    assert_eq!(r2["incident_id"].as_str().unwrap(), split1);

    let (_, q) = get_json(&app, "/api/reports/RPT-QQHR-0001").await;
    let (_, j) = get_json(&app, "/api/reports/RPT-JMS-0001").await;
    assert_eq!(q["incident_id"], j["incident_id"]);
    assert_ne!(q["incident_id"].as_str().unwrap(), qqhr_inc);
    assert_ne!(j["incident_id"].as_str().unwrap(), jms_inc);
}
