//! 配置：从环境变量读取，带默认值。

use crate::domain::error::{AppResult, DomainError};
use crate::domain::models::Rule;

pub struct Config {
    pub listen_addr: String,
    pub database_url: String,
    pub rule: Rule,
    pub seed: bool,
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_owned())
}

impl Config {
    pub fn from_env() -> AppResult<Self> {
        let listen_addr = env_or("CIC_LISTEN_ADDR", "0.0.0.0:3000");
        let database_url = env_or(
            "CIC_DATABASE_URL",
            "sqlite://data/convection.db?mode=rwc",
        );
        let window_seconds: i64 = env_or("CIC_WINDOW_SECONDS", "1800")
            .parse()
            .map_err(|_| DomainError::Internal("CIC_WINDOW_SECONDS must be integer".into()))?;
        let distance_meters: f64 = env_or("CIC_DISTANCE_METERS", "50000")
            .parse()
            .map_err(|_| DomainError::Internal("CIC_DISTANCE_METERS must be number".into()))?;
        let rule_version = env_or("CIC_RULE_VERSION", "corr-v1");
        let seed = env_or("CIC_SEED", "true").eq_ignore_ascii_case("true");

        if window_seconds <= 0 {
            return Err(DomainError::Internal(
                "CIC_WINDOW_SECONDS must be positive".into(),
            ));
        }
        if !distance_meters.is_finite() || distance_meters <= 0.0 {
            return Err(DomainError::Internal(
                "CIC_DISTANCE_METERS must be positive finite".into(),
            ));
        }

        Ok(Self {
            listen_addr,
            database_url,
            rule: Rule::new(rule_version, window_seconds, distance_meters),
            seed,
        })
    }
}
