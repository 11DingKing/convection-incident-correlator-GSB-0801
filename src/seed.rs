//! 种子数据：2024-06-15 夜牡丹江/延边四条报告。
//! 每条独立来源、经纬度、ID；坐标 WGS84 经度在前。

use crate::db::repository::Repository;
use crate::domain::error::AppResult;
use crate::domain::models::{parse_rfc3339, Report};
use chrono::Utc;

pub struct SeedReport {
    pub id: &'static str,
    pub source: &'static str,
    pub category: &'static str,
    pub description: &'static str,
    pub lng: f64,
    pub lat: f64,
    pub occurred_at: &'static str,
}

pub const SEED_REPORTS: &[SeedReport] = &[
    SeedReport {
        id: "mdj-tree-fall-20240615-2350",
        source: "119-fire",
        category: "tree_fall",
        description: "牡丹江市东安区树木倒伏压占道路",
        lng: 129.632_8,
        lat: 44.552_1,
        occurred_at: "2024-06-15T23:50:00+08:00",
    },
    SeedReport {
        id: "mdj-power-line-20240616-0020",
        source: "power-95598",
        category: "power_line_fault",
        description: "牡丹江市西安区 10kV 线路故障停电",
        lng: 129.601_7,
        lat: 44.582_5,
        occurred_at: "2024-06-16T00:20:00+08:00",
    },
    SeedReport {
        id: "mdj-hail-20240616-0021",
        source: "12345-hotline",
        category: "hail",
        description: "牡丹江市爱民区群众来电反映降冰雹",
        lng: 129.597_2,
        lat: 44.596_8,
        occurred_at: "2024-06-16T00:21:00+08:00",
    },
    SeedReport {
        id: "yb-roof-damage-20240616-0005",
        source: "119-fire",
        category: "roof_damage",
        description: "延边延吉市河南街道屋顶受损",
        lng: 129.513_4,
        lat: 42.891_3,
        occurred_at: "2024-06-16T00:05:00+08:00",
    },
];

pub async fn seed_if_empty(repo: &Repository) -> AppResult<usize> {
    let existing = repo.list_reports().await?;
    if !existing.is_empty() {
        return Ok(0);
    }
    for s in SEED_REPORTS {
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
    }
    Ok(SEED_REPORTS.len())
}
