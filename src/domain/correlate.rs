use std::cmp::Ordering;

use chrono::{DateTime, Utc};

use super::geo::haversine_m;
use super::rule::CorrelationRule;

/// 一次观测（报告）的关联计算视图：WGS84 经度在前、纬度在后，时间为 UTC。
#[derive(Debug, Clone)]
pub struct Obs {
    pub report_id: String,
    pub lon: f64,
    pub lat: f64,
    pub occurred_at: DateTime<Utc>,
}

/// 报告与事件内某一成员的命中结果：实际采用的距离与时间差。
#[derive(Debug, Clone)]
pub struct Hit {
    pub matched_report_id: String,
    pub distance_m: f64,
    pub time_diff_s: i64,
}

fn cmp_f64(a: f64, b: f64) -> Ordering {
    // 距离由已校验的有限坐标计算而来，不会出现 NaN；防御性回退保证确定性。
    a.partial_cmp(&b).unwrap_or(Ordering::Equal)
}

fn cmp_hit(a: &Hit, b: &Hit) -> Ordering {
    cmp_f64(a.distance_m, b.distance_m)
        .then_with(|| a.time_diff_s.cmp(&b.time_diff_s))
        .then_with(|| a.matched_report_id.cmp(&b.matched_report_id))
}

fn hit_of(obs: &Obs, member: &Obs) -> Hit {
    let time_diff_s = (obs.occurred_at - member.occurred_at).num_seconds().abs();
    let distance_m = haversine_m(obs.lon, obs.lat, member.lon, member.lat);
    Hit {
        matched_report_id: member.report_id.clone(),
        distance_m,
        time_diff_s,
    }
}

/// 规则约束内的最佳命中（自动关联用）。
/// 时间窗与距离阈值均含边界；无命中返回 None。并列时按
/// （距离, 时间差, 成员报告 ID）取确定性最小者。
pub fn best_hit_within_rule(rule: &CorrelationRule, obs: &Obs, members: &[Obs]) -> Option<Hit> {
    members
        .iter()
        .map(|m| hit_of(obs, m))
        .filter(|h| {
            h.time_diff_s <= rule.window_seconds && h.distance_m <= rule.threshold_m + rule.eps_m
        })
        .min_by(cmp_hit)
}

/// 无规则约束的最近命中（人工关联用：人工不受时间窗/阈值限制，
/// 但仍需把实际距离与时间差记录到归属与审计中）。
pub fn nearest_hit(obs: &Obs, members: &[Obs]) -> Option<Hit> {
    members.iter().map(|m| hit_of(obs, m)).min_by(cmp_hit)
}

/// 候选事件元信息，用于跨事件的确定性排序。
#[derive(Debug, Clone)]
pub struct EventMeta {
    pub event_id: String,
    pub created_at: String,
}

/// 跨事件候选排序键：距离 → 时间差 → 事件创建时间 → 事件 ID。
/// 保证两个候选事件争抢同一报告时结果唯一、与调度顺序无关。
pub fn cmp_event_candidate(a: &(EventMeta, Hit), b: &(EventMeta, Hit)) -> Ordering {
    cmp_hit(&a.1, &b.1)
        .then_with(|| a.0.created_at.cmp(&b.0.created_at))
        .then_with(|| a.0.event_id.cmp(&b.0.event_id))
}
