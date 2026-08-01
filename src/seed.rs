use chrono::DateTime;
use sqlx::SqlitePool;

use crate::domain::geo::EARTH_RADIUS_M;
use crate::error::{internal_err, AppError};

struct SeedReport {
    id: &'static str,
    source: &'static str,
    kind: &'static str,
    lon: f64,
    lat: f64,
    occurred_at: &'static str,
    idempotency_key: &'static str,
}

/// RPT-YB-0001 的经纬度与发生时间，RPT-YB-0002 以此为闭区间基准。
const YB1_LON: f64 = 129.5070;
const YB1_LAT: f64 = 42.8820;

fn seed_reports() -> Vec<SeedReport> {
    // RPT-YB-0002：与 RPT-YB-0001 时间差恰好 1800 秒（00:05 → 00:35），
    // 同经度沿子午线恰好 5000 米，用于验证时间窗与距离阈值均为闭区间。
    let yb2_lat = YB1_LAT + (5_000.0 / EARTH_RADIUS_M).to_degrees();
    vec![
        // 预置报告：牡丹江附近 23:50 树木倒伏（消防）、次日 00:20 线路故障（电力）、
        // 00:21 冰雹（热线），以及延边 00:05 屋顶受损（气象信息员）、00:35 广告牌坠落（市政热线）。
        // 每条均有独立来源、独立经纬度与独立 ID。可重复执行（按主键幂等）。
        SeedReport {
            id: "RPT-MDJ-0001",
            source: "mudanjiang-fire-119",
            kind: "tree_fall",
            lon: 129.6000,
            lat: 44.5800,
            occurred_at: "2026-08-01T23:50:00+08:00",
            idempotency_key: "seed-RPT-MDJ-0001",
        },
        SeedReport {
            id: "RPT-MDJ-0002",
            source: "state-grid-mudanjiang-power",
            kind: "line_fault",
            lon: 129.6050,
            lat: 44.5815,
            occurred_at: "2026-08-02T00:20:00+08:00",
            idempotency_key: "seed-RPT-MDJ-0002",
        },
        SeedReport {
            id: "RPT-MDJ-0003",
            source: "mudanjiang-city-hotline-12345",
            kind: "hail",
            lon: 129.6030,
            lat: 44.5825,
            occurred_at: "2026-08-02T00:21:00+08:00",
            idempotency_key: "seed-RPT-MDJ-0003",
        },
        SeedReport {
            id: "RPT-YB-0001",
            source: "yanbian-weather-spotter-net",
            kind: "roof_damage",
            lon: YB1_LON,
            lat: YB1_LAT,
            occurred_at: "2026-08-02T00:05:00+08:00",
            idempotency_key: "seed-RPT-YB-0001",
        },
        SeedReport {
            id: "RPT-YB-0002",
            source: "yanbian-city-hotline-12345",
            kind: "billboard_fall",
            lon: YB1_LON,
            lat: yb2_lat,
            occurred_at: "2026-08-02T00:35:00+08:00",
            idempotency_key: "seed-RPT-YB-0002",
        },
    ]
}

pub async fn seed(pool: &SqlitePool) -> Result<(), AppError> {
    for r in seed_reports() {
        // 入库统一归一化为 UTC 的 RFC 3339。
        let occurred_utc = DateTime::parse_from_rfc3339(r.occurred_at)
            .map_err(|e| AppError::Internal(format!("bad seed time {}: {e}", r.occurred_at)))?
            .to_utc()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        sqlx::query(
            "INSERT INTO reports (id, source, kind, lon, lat, occurred_at, idempotency_key)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(r.id)
        .bind(r.source)
        .bind(r.kind)
        .bind(r.lon)
        .bind(r.lat)
        .bind(occurred_utc)
        .bind(r.idempotency_key)
        .execute(pool)
        .await
        .map_err(internal_err)?;
    }
    Ok(())
}
