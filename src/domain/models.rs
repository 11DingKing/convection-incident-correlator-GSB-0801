//! 领域模型与关联规则（corr-v1）。

use crate::domain::error::{AppResult, DomainError};
use crate::domain::geo::{haversine_m, within_distance, LatLng};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Report {
    pub id: String,
    pub source: String,
    pub category: String,
    pub description: String,
    /// WGS84 经度在前
    pub lng: f64,
    pub lat: f64,
    pub occurred_at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
}

impl Report {
    pub fn point(&self) -> AppResult<LatLng> {
        LatLng::new(self.lng, self.lat)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum IncidentStatus {
    Active,
    Superseded,
}

impl IncidentStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Superseded => "superseded",
        }
    }

    pub fn from_db(s: &str) -> AppResult<Self> {
        match s {
            "active" => Ok(Self::Active),
            "superseded" => Ok(Self::Superseded),
            other => Err(DomainError::Internal(format!(
                "unknown incident status: {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Incident {
    pub id: String,
    pub anchor_report_id: String,
    pub created_at: DateTime<Utc>,
    pub status: IncidentStatus,
    pub superseded_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Correlation {
    pub id: i64,
    pub incident_id: String,
    pub report_id: String,
    pub distance_meters: f64,
    pub time_delta_seconds: i64,
    pub rule_version: String,
    pub match_kind: MatchKind,
    pub active: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MatchKind {
    /// 锚点报告（事件首报）
    Anchor,
    /// 自动匹配到锚点
    Auto,
    /// 人工合并
    Manual,
}

impl MatchKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Anchor => "anchor",
            Self::Auto => "auto",
            Self::Manual => "manual",
        }
    }

    pub fn from_db(s: &str) -> AppResult<Self> {
        match s {
            "anchor" => Ok(Self::Anchor),
            "auto" => Ok(Self::Auto),
            "manual" => Ok(Self::Manual),
            other => Err(DomainError::Internal(format!(
                "unknown match_kind: {other}"
            ))),
        }
    }
}

/// 关联规则配置。窗口与阈值含端点。
#[derive(Debug, Clone)]
pub struct Rule {
    pub version: String,
    pub window_seconds: i64,
    pub distance_meters: f64,
}

impl Rule {
    #[must_use]
    pub const fn new(version: String, window_seconds: i64, distance_meters: f64) -> Self {
        Self {
            version,
            window_seconds,
            distance_meters,
        }
    }

    /// 判断 candidate 相对于 anchor 是否可关联，并返回（距离米, 时间差秒，取非负绝对值）。
    pub fn evaluate(&self, anchor: &Report, candidate: &Report) -> AppResult<MatchDecision> {
        let a = anchor.point()?;
        let b = candidate.point()?;
        let distance = haversine_m(a, b);
        let time_delta = (candidate.occurred_at - anchor.occurred_at)
            .num_seconds()
            .abs();

        let dist_ok = within_distance(distance, self.distance_meters);
        let time_ok = time_delta <= self.window_seconds;
        Ok(MatchDecision {
            distance_meters: distance,
            time_delta_seconds: time_delta,
            distance_ok: dist_ok,
            time_ok,
            matched: dist_ok && time_ok,
        })
    }
}

#[derive(Debug, Clone)]
pub struct MatchDecision {
    pub distance_meters: f64,
    pub time_delta_seconds: i64,
    pub distance_ok: bool,
    pub time_ok: bool,
    pub matched: bool,
}

/// 格式化时间为 RFC3339 UTC（带 Z）。
#[must_use]
pub fn to_rfc3339(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// 解析 RFC3339，统一转 UTC。
pub fn parse_rfc3339(s: &str) -> AppResult<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| DomainError::InvalidTime(format!("invalid RFC3339 time '{s}': {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rep(id: &str, lng: f64, lat: f64, t: &str) -> AppResult<Report> {
        Ok(Report {
            id: id.to_owned(),
            source: "test".to_owned(),
            category: "test".to_owned(),
            description: String::new(),
            lng,
            lat,
            occurred_at: parse_rfc3339(t)?,
            received_at: Utc::now(),
        })
    }

    #[test]
    fn cross_midnight_within_window_matches() -> AppResult<()> {
        let anchor = rep("a", 129.63, 44.55, "2024-06-15T23:50:00+08:00")?;
        let cand = rep("b", 129.63, 44.55, "2024-06-16T00:20:00+08:00")?;
        let rule = Rule::new("corr-v1".into(), 1800, 50_000.0);
        let d = rule.evaluate(&anchor, &cand)?;
        assert!(d.matched);
        assert_eq!(d.time_delta_seconds, 1800);
        Ok(())
    }

    #[test]
    fn just_outside_window_does_not_match() -> AppResult<()> {
        let anchor = rep("a", 129.63, 44.55, "2024-06-15T23:50:00+08:00")?;
        let cand = rep("b", 129.63, 44.55, "2024-06-16T00:21:00+08:00")?;
        let rule = Rule::new("corr-v1".into(), 1800, 50_000.0);
        let d = rule.evaluate(&anchor, &cand)?;
        assert!(!d.matched);
        assert!(!d.time_ok);
        assert_eq!(d.time_delta_seconds, 1860);
        Ok(())
    }

    #[test]
    fn far_distance_does_not_match() -> AppResult<()> {
        let mdn = rep("mdn", 129.63, 44.55, "2024-06-15T23:50:00+08:00")?;
        let yb = rep("yb", 129.51, 42.90, "2024-06-16T00:05:00+08:00")?;
        let rule = Rule::new("corr-v1".into(), 1800, 50_000.0);
        let d = rule.evaluate(&mdn, &yb)?;
        assert!(!d.matched);
        assert!(!d.distance_ok);
        assert!(d.distance_meters > 50_000.0);
        Ok(())
    }
}
