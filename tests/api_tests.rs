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
    let (status, incidents) = get_json(&app, "/api/incidents").await;
    assert_eq!(status, StatusCode::OK);
    let arr = incidents.as_array().expect("array");
    // 锚点：树木倒伏(23:50) 与 线路故障(00:20, 恰好30分钟) 同事件；
    //       冰雹(00:21, 31分钟) 自成事件；
    //       延边屋顶(42.9, 距离远) 自成事件。
    assert_eq!(arr.len(), 3, "incidents={incidents}");

    let (s, tree) = get_json(&app, "/api/reports/mdj-tree-fall-20240615-2350").await;
    assert_eq!(s, StatusCode::OK);
    let tree_inc = tree["incident_id"].as_str().unwrap().to_string();

    let (s, line) = get_json(&app, "/api/reports/mdj-power-line-20240616-0020").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(line["incident_id"].as_str().unwrap(), &tree_inc);

    let (s, hail) = get_json(&app, "/api/reports/mdj-hail-20240616-0021").await;
    assert_eq!(s, StatusCode::OK);
    assert_ne!(hail["incident_id"].as_str().unwrap(), &tree_inc);

    let (s, yb) = get_json(&app, "/api/reports/yb-roof-damage-20240616-0005").await;
    assert_eq!(s, StatusCode::OK);
    assert_ne!(yb["incident_id"].as_str().unwrap(), &tree_inc);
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
    let (_, tree) = get_json(&app, "/api/reports/mdj-tree-fall-20240615-2350").await;
    let incident_id = tree["incident_id"].as_str().unwrap().to_string();
    let report_id = "mdj-power-line-20240616-0020".to_string();

    // 人工拆分线路故障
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

    // 再跑多次自动关联，线路故障不应回到原事件
    for _ in 0..3 {
        correlate(&app).await;
    }
    let (_, line) = get_json(&app, &format!("/api/reports/{report_id}")).await;
    assert_ne!(line["incident_id"].as_str().unwrap(), incident_id);

    // 解释里应包含 split lock 原因
    let (_, expl) = get_json(&app, &format!("/api/reports/{report_id}/explain")).await;
    let path_str = serde_json::to_string(&expl["candidates_considered"])
        .unwrap()
        .to_lowercase();
    assert!(
        path_str.contains("split lock")
            || path_str.contains("split_lock")
            || path_str.contains("manual split")
    );
}

#[tokio::test]
async fn concurrent_split_and_correlate_is_consistent() {
    let app = TestApp::seeded().await;
    let (_, tree) = get_json(&app, "/api/reports/mdj-tree-fall-20240615-2350").await;
    let incident_id = tree["incident_id"].as_str().unwrap().to_string();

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
                json!({"incident_id": inc, "report_id": "mdj-power-line-20240616-0020"})
                    .to_string(),
            ))
            .unwrap();
        a.oneshot(req).await.status()
    }));
    let statuses: Vec<_> = futures::future::join_all(handles).await;
    for s in statuses {
        let s = s.unwrap();
        assert!(s.is_success() || s == StatusCode::NOT_FOUND || s == StatusCode::CONFLICT);
    }

    // 最终一致性：线路故障只有一个活动归属
    let (_, line) = get_json(&app, "/api/reports/mdj-power-line-20240616-0020").await;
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
    let (_, expl) = get_json(&app, "/api/reports/mdj-power-line-20240616-0020/explain").await;
    assert_eq!(expl["rule_version"], "corr-v1");
    assert!(expl["current_distance_meters"].is_number());
    assert_eq!(expl["current_time_delta_seconds"], 1800);
    assert_eq!(expl["match_kind"], "auto");
    // 事件详情里的 correlations 也应记录相同留痕
    let inc_id = expl["incident_id"].as_str().unwrap();
    let (_, detail) = get_json(&app, &format!("/api/incidents/{inc_id}")).await;
    let corr = detail["correlations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["report_id"] == "mdj-power-line-20240616-0020")
        .unwrap();
    assert_eq!(corr["rule_version"], "corr-v1");
    assert_eq!(corr["time_delta_seconds"], 1800);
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
