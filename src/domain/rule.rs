/// 关联规则。版本号随规则语义变更而升级，每次关联决策都会把版本落库。
pub const RULE_VERSION: &str = "convective-correlation/v1.0.0";
/// 自动关联时间窗：30 分钟（含边界，恰好 1800 秒可关联）。
pub const WINDOW_SECONDS: i64 = 30 * 60;
/// 自动关联距离阈值：5000 米（含边界，恰好等于阈值可关联）。
pub const THRESHOLD_M: f64 = 5_000.0;
/// 浮点比较保护带，仅用于吸收二进制浮点舍入误差，远小于 1 米业务粒度。
pub const DIST_EPS_M: f64 = 1e-6;

#[derive(Debug, Clone, Copy)]
pub struct CorrelationRule {
    pub version: &'static str,
    pub window_seconds: i64,
    pub threshold_m: f64,
    pub eps_m: f64,
}

impl CorrelationRule {
    pub const fn current() -> Self {
        Self {
            version: RULE_VERSION,
            window_seconds: WINDOW_SECONDS,
            threshold_m: THRESHOLD_M,
            eps_m: DIST_EPS_M,
        }
    }
}

pub const fn current_rule() -> CorrelationRule {
    CorrelationRule::current()
}
