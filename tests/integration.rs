//! 集成测试：覆盖用户压测场景 —— 跨午夜、阈值内外各 1 米、经纬度反转、
//! 两个候选事件争抢同一报告、人工拆分与自动关联并发、同一命令重复提交。
#![allow(clippy::unwrap_used, clippy::expect_used)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use convection_incident_correlator::domain::geo::haversine_m;
use convection_incident_correlator::{api, db, seed};
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::util::ServiceExt;

const THRESHOLD_M: f64 = 5_000.0;
const EARTH_RADIUS_M: f64 = 6_371_000.0;

struct TestApp {
    app: Router,
    _dir: TempDir,
}

async fn setup() -> TestApp {
    let dir = tempfile::tempdir().unwrap();
    let pool = db::connect(&dir.path().join("test.db")).await.unwrap();
    seed::seed(&pool).await.unwrap();
    TestApp {
        app: api::router(pool),
        _dir: dir,
    }
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    key: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    if let Some(k) = key {
        builder = builder.header("idempotency-key", k);
    }
    let request = builder
        .body(Body::from(body.map(|b| b.to_string()).unwrap_or_default()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, value)
}

fn post_report(id: &str, lon: f64, lat: f64, occurred_at: &str) -> Value {
    json!({
        "id": id,
        "source": format!("src-{id}"),
        "kind": "test",
        "lon": lon,
        "lat": lat,
        "occurred_at": occurred_at,
    })
}

/// 与领域层同参数地摆放第二点：同经度、沿子午线精确 dist 米。
fn lat_offset_for(lon: f64, lat: f64, dist_m: f64) -> f64 {
    let _ = lon;
    lat + (dist_m / EARTH_RADIUS_M).to_degrees()
}

async fn run_auto(app: &Router, key: &str) -> (StatusCode, Value) {
    call(app, "POST", "/api/v1/correlations/auto", None, Some(key)).await
}

async fn active_event_of(app: &Router, report_id: &str) -> Option<String> {
    let (status, body) = call(
        app,
        "GET",
        &format!("/api/v1/reports/{report_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    body["current_event_id"].as_str().map(str::to_string)
}

// ---------- 场景 1：跨午夜 + 种子数据聚类 ----------

#[tokio::test]
async fn cross_midnight_seed_reports_cluster_into_one_event() {
    let t = setup().await;
    let (status, body) = run_auto(&t.app, "auto-1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["rule_version"], "convective-correlation/v1.0.0");

    // 牡丹江三条（23:50 / 次日00:20 / 次日00:21）应归入同一事件，
    // 延边 00:05 屋顶受损相距约 190km，应独立成事件。
    let e1 = active_event_of(&t.app, "RPT-MDJ-0001").await.unwrap();
    let e2 = active_event_of(&t.app, "RPT-MDJ-0002").await.unwrap();
    let e3 = active_event_of(&t.app, "RPT-MDJ-0003").await.unwrap();
    let e4 = active_event_of(&t.app, "RPT-YB-0001").await.unwrap();
    assert_eq!(e1, e2);
    assert_eq!(e2, e3);
    assert_ne!(e1, e4);

    // 23:50 → 次日00:20 恰好 1800 秒（含边界），跨午夜窗口成立。
    let (status, expl) = call(
        &t.app,
        "GET",
        "/api/v1/reports/RPT-MDJ-0002/correlation",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(expl["current_assignment"]["time_diff_s"], 1800);
    assert_eq!(
        expl["current_assignment"]["rule_version"],
        "convective-correlation/v1.0.0"
    );
    // 实际采用的距离必须与 haversine 一致。
    let recorded = expl["current_assignment"]["distance_m"].as_f64().unwrap();
    let expect = haversine_m(129.6000, 44.5800, 129.6050, 44.5815);
    assert!((recorded - expect).abs() < 1e-6);
}

// ---------- 场景 2：阈值内外各 1 米 + 恰好等于阈值 ----------

#[tokio::test]
async fn threshold_boundary_inside_outside_and_exact() {
    let t = setup().await;
    // 三个互相远离（约 55km）的独立簇，避免成员链式增长影响判定。
    // 每个簇：锚点 + 同经度沿子午线偏移 dist 米的第二点。
    let clusters = [
        ("IN", 45.0, THRESHOLD_M - 1.0, true),
        ("EXACT", 45.5, THRESHOLD_M, true),
        ("OUT", 46.0, THRESHOLD_M + 1.0, false),
    ];
    for (name, base_lat, dist, _) in &clusters {
        let (s, _) = call(
            &t.app,
            "POST",
            "/api/v1/reports",
            Some(post_report(
                &format!("BASE-{name}"),
                130.0,
                *base_lat,
                "2026-08-02T01:00:00+08:00",
            )),
            Some(&format!("k-base-{name}")),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
        let offset_lat = lat_offset_for(130.0, *base_lat, *dist);
        let (s, _) = call(
            &t.app,
            "POST",
            "/api/v1/reports",
            Some(post_report(
                &format!("D-{name}"),
                130.0,
                offset_lat,
                "2026-08-02T01:05:00+08:00",
            )),
            Some(&format!("k-d-{name}")),
        )
        .await;
        assert_eq!(s, StatusCode::CREATED);
    }

    let (s, _) = run_auto(&t.app, "auto-threshold").await;
    assert_eq!(s, StatusCode::OK);

    for (name, _, dist, should_join) in &clusters {
        let base_event = active_event_of(&t.app, &format!("BASE-{name}"))
            .await
            .unwrap();
        let event = active_event_of(&t.app, &format!("D-{name}")).await.unwrap();
        if *should_join {
            assert_eq!(event, base_event, "D-{name} at {dist}m should join");
        } else {
            assert_ne!(event, base_event, "D-{name} at {dist}m must not join");
        }
    }

    // 恰好等于阈值的报告：解释路径中记录的距离应 ≈ 5000 米。
    let (_, expl) = call(
        &t.app,
        "GET",
        "/api/v1/reports/D-EXACT/correlation",
        None,
        None,
    )
    .await;
    let d = expl["current_assignment"]["distance_m"].as_f64().unwrap();
    assert!((d - THRESHOLD_M).abs() < 1e-3, "recorded distance {d}");
}

// ---------- 场景 2b：RPT-YB-0002 闭区间回归（恰好 1800 秒 + 恰好 5000 米） ----------

#[tokio::test]
async fn yb_seed_pair_confirms_closed_interval_rule() {
    let t = setup().await;
    let (status, _) = run_auto(&t.app, "auto-yb").await;
    assert_eq!(status, StatusCode::OK);

    // 时间差恰好 1800 秒、球面距离恰好 5000 米 → 闭区间，必须归入同一事件。
    let e1 = active_event_of(&t.app, "RPT-YB-0001").await.unwrap();
    let e2 = active_event_of(&t.app, "RPT-YB-0002").await.unwrap();
    assert_eq!(e1, e2);

    // 解释路径：实际采用的距离 ≈ 5000 米、时间差 == 1800 秒、规则版本 v1.0.0。
    let (_, expl) = call(
        &t.app,
        "GET",
        "/api/v1/reports/RPT-YB-0002/correlation",
        None,
        None,
    )
    .await;
    let d = expl["current_assignment"]["distance_m"].as_f64().unwrap();
    assert!((d - THRESHOLD_M).abs() < 1e-3, "recorded distance {d}");
    assert_eq!(expl["current_assignment"]["time_diff_s"], 1800);
    assert_eq!(
        expl["current_assignment"]["rule_version"],
        "convective-correlation/v1.0.0"
    );
}

// ---------- 场景 3：经纬度反转与非法输入 ----------

#[tokio::test]
async fn lon_lat_reversal_is_rejected_with_stable_code() {
    let t = setup().await;
    // 牡丹江坐标写反：lon=44.58, lat=129.6 → lat 越界。
    let (status, body) = call(
        &t.app,
        "POST",
        "/api/v1/reports",
        Some(post_report(
            "SWAP",
            44.58,
            129.6,
            "2026-08-02T01:00:00+08:00",
        )),
        Some("k-swap"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "INVALID_COORDINATES");

    // 非法时间。
    let (status, body) = call(
        &t.app,
        "POST",
        "/api/v1/reports",
        Some(post_report("BADTIME", 130.0, 45.0, "2026-08-02 01:00")),
        Some("k-badtime"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "INVALID_TIME");

    // 缺幂等键。
    let (status, body) = call(
        &t.app,
        "POST",
        "/api/v1/reports",
        Some(post_report(
            "NOKEY",
            130.0,
            45.0,
            "2026-08-02T01:00:00+08:00",
        )),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "MISSING_IDEMPOTENCY_KEY");

    // 不存在的报告 / 事件。
    let (status, body) = call(&t.app, "GET", "/api/v1/reports/NOPE", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "REPORT_NOT_FOUND");
    let (status, body) = call(&t.app, "GET", "/api/v1/events/NOPE", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "EVENT_NOT_FOUND");
}

// ---------- 场景 4：两个候选事件争抢同一报告（确定性择优） ----------

#[tokio::test]
async fn competing_events_deterministic_winner() {
    let t = setup().await;
    // E1 锚点 (130.00, 45.00) 01:00；E2 锚点 (130.09, 45.00) 01:03，
    // 两事件相距约 7.1km（> 阈值），各自独立。
    for (id, lon, at, key) in [
        ("A1", 130.00, "2026-08-02T01:00:00+08:00", "k-a1"),
        ("A2", 130.09, "2026-08-02T01:03:00+08:00", "k-a2"),
    ] {
        call(
            &t.app,
            "POST",
            "/api/v1/reports",
            Some(post_report(id, lon, 45.0, at)),
            Some(key),
        )
        .await;
    }
    run_auto(&t.app, "auto-seeds").await;
    let e1 = active_event_of(&t.app, "A1").await.unwrap();
    let e2 = active_event_of(&t.app, "A2").await.unwrap();
    assert_ne!(e1, e2);

    // 争抢报告 X：距 E1 约 3.15km、距 E2 约 3.94km，时间均在 30 分钟内。
    call(
        &t.app,
        "POST",
        "/api/v1/reports",
        Some(post_report("X", 130.04, 45.0, "2026-08-02T01:05:00+08:00")),
        Some("k-x"),
    )
    .await;

    // 候选接口必须按确定性顺序返回两个候选。
    let (status, body) = call(&t.app, "GET", "/api/v1/reports/X/candidates", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let candidates = body["candidates"].as_array().unwrap();
    assert_eq!(candidates.len(), 2);
    assert_eq!(candidates[0]["event_id"], e1);
    assert_eq!(candidates[1]["event_id"], e2);
    assert!(candidates[0]["distance_m"].as_f64() < candidates[1]["distance_m"].as_f64());

    // 自动任务必须把 X 分给更近的 E1。
    run_auto(&t.app, "auto-x").await;
    assert_eq!(active_event_of(&t.app, "X").await.unwrap(), e1);

    // 已归属报告再被人工指派到另一事件 → 稳定冲突码。
    let (status, body) = call(
        &t.app,
        "POST",
        &format!("/api/v1/events/{e2}/reports"),
        Some(json!({ "report_id": "X" })),
        Some("k-steal"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "REPORT_ALREADY_ASSIGNED");
    assert_eq!(body["error"]["details"]["event_id"], e1);
}

// ---------- 场景 5：人工拆分后自动任务不得重新合并；拆分与自动并发 ----------

#[tokio::test]
async fn split_is_sticky_and_survives_concurrent_auto() {
    let t = setup().await;
    run_auto(&t.app, "auto-1").await;
    let event = active_event_of(&t.app, "RPT-MDJ-0002").await.unwrap();

    // 人工拆分与自动任务并发发生。
    let app1 = t.app.clone();
    let app2 = t.app.clone();
    let (split_res, auto_res) = tokio::join!(
        async move {
            call(
                &app1,
                "POST",
                "/api/v1/reports/RPT-MDJ-0002/split",
                Some(json!({ "reason": "值班员确认为两场过程" })),
                Some("k-split-1"),
            )
            .await
        },
        async move { run_auto(&app2, "auto-race").await }
    );
    assert_eq!(split_res.0, StatusCode::OK);
    assert!(auto_res.0 == StatusCode::OK);

    // 再跑一轮自动任务（排除并发执行顺序的偶然性）。
    run_auto(&t.app, "auto-after-split").await;

    // 拆分后的报告保持无归属，且被标记为自动排除。
    assert_eq!(active_event_of(&t.app, "RPT-MDJ-0002").await, None);
    let (_, body) = call(&t.app, "GET", "/api/v1/reports/RPT-MDJ-0002", None, None).await;
    assert_eq!(body["excluded_from_auto"], true);

    // 解释路径包含拆分记录，并保留原关联的距离/时间差/规则版本。
    let (_, expl) = call(
        &t.app,
        "GET",
        "/api/v1/reports/RPT-MDJ-0002/correlation",
        None,
        None,
    )
    .await;
    assert!(expl["current_assignment"].is_null());
    assert_eq!(expl["excluded_from_auto"], true);
    let history = expl["history"].as_array().unwrap();
    let split = history
        .iter()
        .find(|h| h["action"] == "manual_split")
        .unwrap();
    assert_eq!(split["event_id"], event);
    assert_eq!(split["rule_version"], "convective-correlation/v1.0.0");
    assert_eq!(split["time_diff_s"], 1800);
    assert!(split["distance_m"].as_f64().unwrap() > 0.0);

    // 拆分原因不影响其他成员：MDJ-0001/0003 仍归属原事件。
    assert_eq!(
        active_event_of(&t.app, "RPT-MDJ-0001").await.unwrap(),
        event
    );

    // 对无归属报告重复拆分 → 稳定错误码。
    let (status, body) = call(
        &t.app,
        "POST",
        "/api/v1/reports/RPT-MDJ-0002/split",
        Some(json!({ "reason": "again" })),
        Some("k-split-2"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "REPORT_NOT_IN_EVENT");

    // 人工可以显式重新指派（清除排除标记）。
    let (status, _) = call(
        &t.app,
        "POST",
        &format!("/api/v1/events/{event}/reports"),
        Some(json!({ "report_id": "RPT-MDJ-0002", "reason": "复核后确属同一过程" })),
        Some("k-reassign"),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        active_event_of(&t.app, "RPT-MDJ-0002").await.unwrap(),
        event
    );
}

// ---------- 场景 6：同一命令重复提交（含并发）—— 单活动归属 + 幂等回放 ----------

#[tokio::test]
async fn duplicate_commands_are_idempotent_under_concurrency() {
    let t = setup().await;
    // 建立目标事件。
    call(
        &t.app,
        "POST",
        "/api/v1/reports",
        Some(post_report("TGT", 130.0, 45.0, "2026-08-02T01:00:00+08:00")),
        Some("k-tgt"),
    )
    .await;
    run_auto(&t.app, "auto-tgt").await;
    let event = active_event_of(&t.app, "TGT").await.unwrap();

    // 待指派报告（自动任务之后才接入，保证无归属）。
    call(
        &t.app,
        "POST",
        "/api/v1/reports",
        Some(post_report(
            "DUP",
            130.01,
            45.0,
            "2026-08-02T01:10:00+08:00",
        )),
        Some("k-dup-report"),
    )
    .await;

    // 同一人工关联命令、同一幂等键，并发提交 8 次。
    let payload = json!({ "report_id": "DUP", "reason": "重复提交压测" });
    let uri = format!("/api/v1/events/{event}/reports");
    let mut handles = Vec::new();
    for _ in 0..8 {
        let app = t.app.clone();
        let uri = uri.clone();
        let payload = payload.clone();
        handles.push(tokio::spawn(async move {
            call(&app, "POST", &uri, Some(payload), Some("k-dup")).await
        }));
    }
    let mut results = Vec::new();
    for h in handles {
        results.push(h.await.unwrap());
    }

    // 全部成功：首次 201，其余为幂等重放（回放保留首次状态码 201）。
    for (status, body) in &results {
        assert_eq!(*status, StatusCode::CREATED, "body: {body}");
    }
    // 所有响应体完全一致（与执行/调度顺序无关）。
    let first = serde_json::to_string(&results[0].1).unwrap();
    for (_, body) in &results {
        assert_eq!(serde_json::to_string(body).unwrap(), first);
    }

    // 数据库中该报告恰有一个活动归属。
    let (status, detail) = call(
        &t.app,
        "GET",
        &format!("/api/v1/events/{event}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let members = detail["members"].as_array().unwrap();
    let tgt_members: Vec<_> = members
        .iter()
        .filter(|m| m["report"]["id"] == "DUP")
        .collect();
    assert_eq!(tgt_members.len(), 1);

    // 同一幂等键 + 不同负载 → 稳定冲突码。
    let (status, body) = call(
        &t.app,
        "POST",
        &uri,
        Some(json!({ "report_id": "RPT-MDJ-0001" })),
        Some("k-dup"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "IDEMPOTENCY_CONFLICT");
}

// ---------- 场景 7：并发自动任务之间不产生双归属 ----------

#[tokio::test]
async fn concurrent_auto_tasks_leave_single_assignment() {
    let t = setup().await;
    let mut handles = Vec::new();
    for i in 0..6 {
        let app = t.app.clone();
        handles.push(tokio::spawn(async move {
            run_auto(&app, &format!("auto-par-{i}")).await
        }));
    }
    for h in handles {
        let (status, _) = h.await.unwrap();
        assert_eq!(status, StatusCode::OK);
    }
    // 五条种子报告全部恰好一个活动归属。
    for id in [
        "RPT-MDJ-0001",
        "RPT-MDJ-0002",
        "RPT-MDJ-0003",
        "RPT-YB-0001",
        "RPT-YB-0002",
    ] {
        assert!(active_event_of(&t.app, id).await.is_some());
    }
    let e1 = active_event_of(&t.app, "RPT-MDJ-0001").await.unwrap();
    assert_eq!(active_event_of(&t.app, "RPT-MDJ-0002").await.unwrap(), e1);
    assert_eq!(active_event_of(&t.app, "RPT-MDJ-0003").await.unwrap(), e1);
}

// ---------- 场景 8：OpenAPI 文档可用 ----------

#[tokio::test]
async fn openapi_document_is_served() {
    let t = setup().await;
    let (status, body) = call(&t.app, "GET", "/api-docs/openapi.json", None, None).await;
    assert_eq!(status, StatusCode::OK);
    for path in [
        "/api/v1/reports",
        "/api/v1/reports/{reportId}/candidates",
        "/api/v1/reports/{reportId}/correlation",
        "/api/v1/reports/{reportId}/split",
        "/api/v1/events/{eventId}",
        "/api/v1/events/{eventId}/reports",
        "/api/v1/events/{eventId}/split",
        "/api/v1/correlations/auto",
        "/api/v1/correlations/merge",
    ] {
        assert!(body["paths"][path].is_object(), "missing path {path}");
    }
}

// ---------- 场景 9：事件级拆分 split-01 —— 可审计、可回放、并发安全 ----------

fn split01_payload() -> Value {
    json!({
        "reason": "值班员确认：23:50 树木倒伏与 00:20 线路故障/00:21 冰雹属两场过程",
        "parts": [
            { "report_ids": ["RPT-MDJ-0001"] },
            { "report_ids": ["RPT-MDJ-0002", "RPT-MDJ-0003"] }
        ]
    })
}

async fn event_status(app: &Router, event_id: &str) -> (String, Value) {
    let (status, body) = call(
        app,
        "GET",
        &format!("/api/v1/events/{event_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    (body["event"]["status"].as_str().unwrap().to_string(), body)
}

#[tokio::test]
async fn event_split_split01_audited_replayed_and_concurrent_safe() {
    let t = setup().await;
    run_auto(&t.app, "auto-1").await;
    let original = active_event_of(&t.app, "RPT-MDJ-0001").await.unwrap();

    // 拆分、自动关联、同一 Idempotency-Key 重放并发执行。
    let uri = format!("/api/v1/events/{original}/split");
    let app1 = t.app.clone();
    let app2 = t.app.clone();
    let app3 = t.app.clone();
    let uri1 = uri.clone();
    let uri3 = uri.clone();
    let (split_a, auto_race, split_b) = tokio::join!(
        async move {
            call(
                &app1,
                "POST",
                &uri1,
                Some(split01_payload()),
                Some("split-01"),
            )
            .await
        },
        async move { run_auto(&app2, "auto-race-split").await },
        async move {
            call(
                &app3,
                "POST",
                &uri3,
                Some(split01_payload()),
                Some("split-01"),
            )
            .await
        },
    );
    assert_eq!(auto_race.0, StatusCode::OK);

    // 重复 split-01 必须回放第一次的结果：状态码一致，两个新事件 ID 完全一致。
    assert_eq!(split_a.0, StatusCode::CREATED, "body: {}", split_a.1);
    assert_eq!(split_b.0, StatusCode::CREATED, "body: {}", split_b.1);
    assert_eq!(
        serde_json::to_string(&split_a.1).unwrap(),
        serde_json::to_string(&split_b.1).unwrap()
    );
    let resp = &split_a.1;
    assert_eq!(resp["original_event_id"], original);
    assert_eq!(resp["original_status"], "superseded");
    assert_eq!(resp["rule_version"], "convective-correlation/v1.0.0");
    let new_events = resp["new_events"].as_array().unwrap();
    assert_eq!(new_events.len(), 2);
    let part_a = new_events[0]["event_id"].as_str().unwrap();
    let part_b = new_events[1]["event_id"].as_str().unwrap();
    assert_eq!(new_events[0]["report_ids"], json!(["RPT-MDJ-0001"]));
    assert_eq!(
        new_events[1]["report_ids"],
        json!(["RPT-MDJ-0002", "RPT-MDJ-0003"])
    );

    // 原事件 superseded，不可继续自动关联；两个新事件为 open 且 origin 可追溯。
    let (status, _) = event_status(&t.app, &original).await;
    assert_eq!(status, "superseded");
    for (eid, expect_members) in [(part_a, 1_usize), (part_b, 2)] {
        let (status, detail) = event_status(&t.app, eid).await;
        assert_eq!(status, "open");
        assert_eq!(detail["event"]["origin_event_id"], original);
        assert_eq!(detail["members"].as_array().unwrap().len(), expect_members);
    }

    // 每条报告恰好一个活动归属，且归属符合拆分分区。
    assert_eq!(
        active_event_of(&t.app, "RPT-MDJ-0001").await.unwrap(),
        part_a
    );
    assert_eq!(
        active_event_of(&t.app, "RPT-MDJ-0002").await.unwrap(),
        part_b
    );
    assert_eq!(
        active_event_of(&t.app, "RPT-MDJ-0003").await.unwrap(),
        part_b
    );

    // 后续自动任务不得跨越拆分边界：两个新事件成员保持不变，无新增归属。
    let (_, auto_after) = run_auto(&t.app, "auto-after-split01").await;
    assert_eq!(auto_after["assigned"].as_array().unwrap().len(), 0);
    assert_eq!(auto_after["seeded_events"].as_array().unwrap().len(), 0);
    let (_, detail_a) = event_status(&t.app, part_a).await;
    assert_eq!(detail_a["members"].as_array().unwrap().len(), 1);

    // superseded 事件不出现在候选中：在牡丹江附近接入新报告，候选只含两个新事件。
    call(
        &t.app,
        "POST",
        "/api/v1/reports",
        Some(post_report(
            "MDJ-NEW",
            129.6040,
            44.5810,
            "2026-08-02T00:25:00+08:00",
        )),
        Some("k-mdj-new"),
    )
    .await;
    let (_, cand) = call(
        &t.app,
        "GET",
        "/api/v1/reports/MDJ-NEW/candidates",
        None,
        None,
    )
    .await;
    let cand_ids: Vec<&str> = cand["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["event_id"].as_str().unwrap())
        .collect();
    assert!(!cand_ids.contains(&original.as_str()));
    assert!(cand_ids.contains(&part_b));

    // 解释 API：从新事件追溯原事件、成员迁移、拆分原因与规则版本。
    let (_, expl) = call(
        &t.app,
        "GET",
        "/api/v1/reports/RPT-MDJ-0002/correlation",
        None,
        None,
    )
    .await;
    assert_eq!(expl["current_assignment"]["event_id"], part_b);
    let history = expl["history"].as_array().unwrap();
    let moved = history
        .iter()
        .find(|h| h["action"] == "split_move" || h["action"] == "split_seed_event")
        .expect("split audit entry missing");
    assert_eq!(moved["from_event_id"], original);
    assert_eq!(moved["event_id"], part_b);
    assert_eq!(moved["rule_version"], "convective-correlation/v1.0.0");
    assert!(moved["reason"].as_str().unwrap().contains("两场过程"));
    // RPT-MDJ-0002 是部分内锚点（最早），无距离；RPT-MDJ-0003 记录相对迁移距离/时间差。
    let expl3 = call(
        &t.app,
        "GET",
        "/api/v1/reports/RPT-MDJ-0003/correlation",
        None,
        None,
    )
    .await;
    let h3 = expl3.1["history"].as_array().unwrap();
    let moved3 = h3.iter().find(|h| h["action"] == "split_move").unwrap();
    assert_eq!(moved3["time_diff_s"], 60);
    assert!(moved3["distance_m"].as_f64().unwrap() > 0.0);

    // 用另一个幂等键对已 superseded 的原事件再拆分 → 稳定错误码。
    let (status, body) = call(
        &t.app,
        "POST",
        &uri,
        Some(split01_payload()),
        Some("split-02"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "EVENT_NOT_ACTIVE");

    // 分区不合法（漏掉 RPT-MDJ-0003）→ 稳定错误码；且无副作用。
    let (status, body) = call(
        &t.app,
        "POST",
        &format!("/api/v1/events/{part_b}/split"),
        Some(json!({
            "reason": "bad partition",
            "parts": [ { "report_ids": ["RPT-MDJ-0002"] }, { "report_ids": ["RPT-MDJ-0002"] } ]
        })),
        Some("split-03"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "INVALID_SPLIT_PARTITION");
    let (status, _) = event_status(&t.app, part_b).await;
    assert_eq!(status, "open");
}

// ---------- 场景 10：merge-02 拆分保护 + merge-03 合并，乱序重放顺序无关 ----------

async fn merge_cmd(
    app: &Router,
    key: &str,
    event_ids: &[&str],
    reason: &str,
) -> (StatusCode, Value) {
    call(
        app,
        "POST",
        "/api/v1/correlations/merge",
        Some(json!({ "event_ids": event_ids, "reason": reason })),
        Some(key),
    )
    .await
}

#[tokio::test]
async fn merge_split_protected_and_merge_unprotected_with_out_of_order_replays() {
    let t = setup().await;
    run_auto(&t.app, "auto-1").await;
    let original = active_event_of(&t.app, "RPT-MDJ-0001").await.unwrap();

    // split-01 产生两个受保护事件。
    let (s, split_resp) = call(
        &t.app,
        "POST",
        &format!("/api/v1/events/{original}/split"),
        Some(split01_payload()),
        Some("split-01"),
    )
    .await;
    assert_eq!(s, StatusCode::CREATED);
    let part_a = split_resp["new_events"][0]["event_id"]
        .as_str()
        .unwrap()
        .to_string();
    let part_b = split_resp["new_events"][1]["event_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 两个未受保护的活动事件（相距约 6.7km，自动任务各自成事件）。
    for (id, lon, at) in [
        ("N1", 135.00, "2026-08-02T03:00:00+08:00"),
        ("N2", 135.09, "2026-08-02T03:05:00+08:00"),
    ] {
        call(
            &t.app,
            "POST",
            "/api/v1/reports",
            Some(post_report(id, lon, 48.0, at)),
            Some(&format!("k-{id}")),
        )
        .await;
    }
    run_auto(&t.app, "auto-north").await;
    let e_n1 = active_event_of(&t.app, "N1").await.unwrap();
    let e_n2 = active_event_of(&t.app, "N2").await.unwrap();
    assert_ne!(e_n1, e_n2);

    // 乱序并发：merge-02（受保护，必败）、merge-03 重放、merge-02 重放、merge-03（首次）。
    let protected_pair = [part_a.as_str(), part_b.as_str()];
    let mergeable_pair = [e_n1.as_str(), e_n2.as_str()];
    let (m2_first, m3_replay, m2_replay, m3_first) = tokio::join!(
        merge_cmd(&t.app, "merge-02", &protected_pair, "试图撤销 split-01"),
        merge_cmd(
            &t.app,
            "merge-03",
            &mergeable_pair,
            "确认同一过程，予以合并"
        ),
        merge_cmd(&t.app, "merge-02", &protected_pair, "试图撤销 split-01"),
        merge_cmd(
            &t.app,
            "merge-03",
            &mergeable_pair,
            "确认同一过程，予以合并"
        ),
    );

    // merge-02：拆分保护稳定错误，两次结果一致（与执行顺序无关）。
    for (status, body) in [&m2_first, &m2_replay] {
        assert_eq!(*status, StatusCode::CONFLICT, "body: {body}");
        assert_eq!(body["error"]["code"], "MERGE_SPLIT_PROTECTED");
        assert_eq!(
            body["error"]["details"]["split_family_id"],
            Value::String(original.clone())
        );
    }
    assert_eq!(
        serde_json::to_string(&m2_first.1).unwrap(),
        serde_json::to_string(&m2_replay.1).unwrap()
    );

    // merge-03：两次返回逐字节一致（重放保留首次的 merged_event_id）。
    for (status, body) in [&m3_first, &m3_replay] {
        assert_eq!(*status, StatusCode::CREATED, "body: {body}");
    }
    assert_eq!(
        serde_json::to_string(&m3_first.1).unwrap(),
        serde_json::to_string(&m3_replay.1).unwrap()
    );
    let merged_id = m3_first.1["merged_event_id"].as_str().unwrap().to_string();
    let mut from_ids = m3_first.1["merged_from_event_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    from_ids.sort();
    let mut expect_ids = vec![e_n1.clone(), e_n2.clone()];
    expect_ids.sort();
    assert_eq!(from_ids, expect_ids);
    assert_eq!(m3_first.1["member_count"], 2);
    assert_eq!(m3_first.1["rule_version"], "convective-correlation/v1.0.0");

    // 源事件 superseded，合并事件 open。
    for eid in [&e_n1, &e_n2] {
        let (status, _) = event_status(&t.app, eid).await;
        assert_eq!(status, "superseded");
    }
    let (status, detail) = event_status(&t.app, &merged_id).await;
    assert_eq!(status, "open");
    assert_eq!(detail["members"].as_array().unwrap().len(), 2);

    // 活动归属不因执行顺序改变：牡丹江仍按 split-01 分区，N1/N2 在合并事件。
    assert_eq!(
        active_event_of(&t.app, "RPT-MDJ-0001").await.unwrap(),
        part_a
    );
    assert_eq!(
        active_event_of(&t.app, "RPT-MDJ-0002").await.unwrap(),
        part_b
    );
    assert_eq!(active_event_of(&t.app, "N1").await.unwrap(), merged_id);
    assert_eq!(active_event_of(&t.app, "N2").await.unwrap(), merged_id);

    // 审计路径保留原事件、新事件、规则版本与命令 ID。
    let (_, expl) = call(&t.app, "GET", "/api/v1/reports/N2/correlation", None, None).await;
    let history = expl["history"].as_array().unwrap();
    let merged = history
        .iter()
        .find(|h| h["action"] == "merge_move" || h["action"] == "merge_seed_event")
        .expect("merge audit entry missing");
    assert_eq!(merged["from_event_id"], e_n2);
    assert_eq!(merged["event_id"], merged_id);
    assert_eq!(merged["command_id"], "merge-03");
    assert_eq!(merged["rule_version"], "convective-correlation/v1.0.0");
    assert!(merged["reason"].as_str().unwrap().contains("合并"));
    // 受保护事件无 merge 审计（merge-02 被拒绝，未产生任何状态变化）。
    let (_, expl_a) = call(
        &t.app,
        "GET",
        "/api/v1/reports/RPT-MDJ-0001/correlation",
        None,
        None,
    )
    .await;
    assert!(expl_a["history"]
        .as_array()
        .unwrap()
        .iter()
        .all(|h| h["action"] != "merge_move" && h["action"] != "merge_seed_event"));

    // 合并涉及 superseded 事件（不同幂等键）→ 稳定错误码。
    let (status, body) = merge_cmd(&t.app, "merge-04", &[&original, &part_a], "x").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "EVENT_NOT_ACTIVE");

    // 合并请求不合法（不足两个事件）→ 稳定错误码。
    let (status, body) = merge_cmd(&t.app, "merge-05", &[&part_a], "x").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "INVALID_REQUEST");
}
