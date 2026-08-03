//! 种子数据：牡丹江 3 条同事件报告 + 延边 2 条（YB-0002 恰好 1800s/5000m）。
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
//!
//! 牡丹江事件：RPT-MDJ-0001（23:50，锚点）、RPT-MDJ-0002（次日00:20，恰好30分钟）、
//! RPT-MDJ-0003（次日00:21，31分钟）。为满足“同一活动事件包含 3 条”的演示场景，
//! 0003 在种子阶段以 manual 方式并入。
//!
//! 延边：RPT-YB-0001（00:05，自成事件），RPT-YB-0002（00:35，恰好1800秒后，
//! 距离 YB-0001 恰好 5000 米，初始未归属，等待自动关联）。

use crate::db::repository::Repository;
use crate::domain::error::AppResult;
use crate::domain::geo::{haversine_m, LatLng};
use crate::domain::models::{parse_rfc3339, Report};
use chrono::Utc;

const MDJ_LAT: f64 = 44.552_1;
const MDJ_LNG_0001: f64 = 129.632_8;
const YB_LAT: f64 = 42.891_3;
const YB_LNG_0001: f64 = 129.513_4;

/// 二分搜索在固定纬度 `lat` 上向东偏移 `target_meters` 米对应的经度。
fn lng_offset_for_distance(lat: f64, target_meters: f64) -> f64 {
    let base = LatLng::new(0.0, lat).expect("valid lat");
    let mut lo = 0.0_f64;
    let mut hi = 1.0_f64;
    for _ in 0..80 {
        let mid = (lo + hi) / 2.0;
        let p = LatLng::new(mid, lat).expect("valid lng");
        if haversine_m(base, p) < target_meters {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    (lo + hi) / 2.0
}

struct SeedReport {
    id: &'static str,
    source: &'static str,
    category: &'static str,
    description: &'static str,
    lng: f64,
    lat: f64,
    occurred_at: &'static str,
}

fn build_seed_reports() -> Vec<SeedReport> {
    let yb_lng_0002 = YB_LNG_0001 + lng_offset_for_distance(YB_LAT, 5_000.0);
    vec![
        SeedReport {
            id: "RPT-MDJ-0001",
            source: "119-fire",
            category: "tree_fall",
            description: "牡丹江市东安区树木倒伏压占道路",
            lng: MDJ_LNG_0001,
            lat: MDJ_LAT,
            occurred_at: "2024-06-15T23:50:00+08:00",
        },
        SeedReport {
            id: "RPT-MDJ-0002",
            source: "power-95598",
            category: "power_line_fault",
            description: "牡丹江市西安区 10kV 线路故障停电",
            lng: 129.601_7,
            lat: 44.582_5,
            occurred_at: "2024-06-16T00:20:00+08:00",
        },
        SeedReport {
            id: "RPT-MDJ-0003",
            source: "12345-hotline",
            category: "hail",
            description: "牡丹江市爱民区群众来电反映降冰雹",
            lng: 129.597_2,
            lat: 44.596_8,
            occurred_at: "2024-06-16T00:21:00+08:00",
        },
        SeedReport {
            id: "RPT-YB-0001",
            source: "119-fire",
            category: "roof_damage",
            description: "延边延吉市河南街道屋顶受损",
            lng: YB_LNG_0001,
            lat: YB_LAT,
            occurred_at: "2024-06-16T00:05:00+08:00",
        },
        SeedReport {
            id: "RPT-YB-0002",
            source: "power-95598",
            category: "power_line_fault",
            description: "延边延吉市线路故障（距 YB-0001 约5000米，30分钟后）",
            lng: yb_lng_0002,
            lat: YB_LAT,
            occurred_at: "2024-06-16T00:35:00+08:00",
        },
        // 两个独立、未受保护的活动事件，用于演示 merge-03（齐齐哈尔、佳木斯，距离远、时间错开）
        SeedReport {
            id: "RPT-QQHR-0001",
            source: "119-fire",
            category: "tree_fall",
            description: "齐齐哈尔市龙沙区树木倒伏",
            lng: 123.951_8,
            lat: 47.353_1,
            occurred_at: "2024-06-16T01:10:00+08:00",
        },
        SeedReport {
            id: "RPT-JMS-0001",
            source: "12345-hotline",
            category: "waterlogging",
            description: "佳木斯市向阳区路段积水",
            lng: 130.318_4,
            lat: 46.799_7,
            occurred_at: "2024-06-16T02:05:00+08:00",
        },
    ]
}

pub async fn seed_if_empty(repo: &Repository) -> AppResult<usize> {
    if !repo.list_reports().await?.is_empty() {
        return Ok(0);
    }
    let seeds = build_seed_reports();
    let n = seeds.len();

    // 1) 插入所有报告
    let mut reports: Vec<Report> = Vec::with_capacity(n);
    for s in &seeds {
        let report = Report {
            id: s.id.to_owned(),
            source: s.source.to_owned(),
            category: s.category.to_owned(),
            description: s.description.to_owned(),
            lng: s.lng,
            lat: s.lat,
            occurred_at: parse_rfc3339(s.occurred_at)?,
            received_at: Utc::now(),
        };
        repo.insert_report(&report).await?;
        reports.push(report);
    }

    // 2) 直接建牡丹江事件：0001 为锚点，0002 auto（30分钟内），0003 manual（31分钟，演示同事件）
    let mdj_anchor = reports
        .iter()
        .find(|r| r.id == "RPT-MDJ-0001")
        .expect("mdj-0001");
    let (mdj_inc, _) = crate::db::repository::create_incident_with_anchor(
        repo.pool(),
        mdj_anchor,
        "corr-v1",
        Utc::now(),
    )
    .await?;
    let mdj_0002 = reports
        .iter()
        .find(|r| r.id == "RPT-MDJ-0002")
        .expect("mdj-0002");
    let mdj_0003 = reports
        .iter()
        .find(|r| r.id == "RPT-MDJ-0003")
        .expect("mdj-0003");
    crate::db::repository::manual_attach(
        repo.pool(),
        &mdj_inc.id,
        mdj_0002,
        mdj_anchor,
        "corr-v1",
        Utc::now(),
    )
    .await?;
    // 0003 相对锚点 31 分钟，但仍以 manual 并入（人工判断为同一过程）
    crate::db::repository::manual_attach(
        repo.pool(),
        &mdj_inc.id,
        mdj_0003,
        mdj_anchor,
        "corr-v1",
        Utc::now(),
    )
    .await?;

    // 3) 延边 YB-0001 自成事件；YB-0002 暂不归属（由自动关联处理）
    let yb_0001 = reports
        .iter()
        .find(|r| r.id == "RPT-YB-0001")
        .expect("yb-0001");
    let _ = crate::db::repository::create_incident_with_anchor(
        repo.pool(),
        yb_0001,
        "corr-v1",
        Utc::now(),
    )
    .await?;

    // 4) 两个独立、未受保护的活动事件（用于 merge-03）
    for rid in ["RPT-QQHR-0001", "RPT-JMS-0001"] {
        let r = reports.iter().find(|x| x.id == rid).expect(rid);
        let _ = crate::db::repository::create_incident_with_anchor(
            repo.pool(),
            r,
            "corr-v1",
            Utc::now(),
        )
        .await?;
    }

    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yb_0002_is_exactly_5000m_and_1800s() {
        let seeds = build_seed_reports();
        let yb1 = seeds.iter().find(|s| s.id == "RPT-YB-0001").unwrap();
        let yb2 = seeds.iter().find(|s| s.id == "RPT-YB-0002").unwrap();
        let a = LatLng::new(yb1.lng, yb1.lat).unwrap();
        let b = LatLng::new(yb2.lng, yb2.lat).unwrap();
        let d = haversine_m(a, b);
        assert!(
            (d - 5_000.0).abs() < 0.01,
            "distance should be ~5000m, got {d}"
        );
        let t1 = parse_rfc3339(yb1.occurred_at).unwrap();
        let t2 = parse_rfc3339(yb2.occurred_at).unwrap();
        assert_eq!((t2 - t1).num_seconds(), 1800);
    }
}
