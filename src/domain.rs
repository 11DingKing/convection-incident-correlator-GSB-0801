//! Pure domain logic: WGS84 validation, geodesic distance, and the correlation rule.
//!
//! This module is deliberately free of I/O. It never calls `unwrap()` or `expect()`.

use crate::error::{AppError, AppResult};
use chrono::{DateTime, FixedOffset};

/// The correlation rule version. Bump on any change to thresholds or metric definitions.
/// Persisted with every applied correlation and membership so decisions stay auditable.
pub const RULE_VERSION: &str = "corr-v1";

/// Maximum time separation for automatic correlation. Inclusive: a diff of exactly
/// this value is still correlatable.
pub const MAX_TIME_WINDOW_SECONDS: i64 = 30 * 60;

/// Maximum ground distance for automatic correlation, in meters. Inclusive: a distance
/// exactly equal to the threshold is treated as correlatable.
pub const MAX_DISTANCE_METERS: f64 = 25_000.0;

/// A validated WGS84 position: longitude first, then latitude, per the project convention.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Position {
    pub longitude: f64,
    pub latitude: f64,
}

impl Position {
    /// Validate a longitude/latitude pair. Because latitude is constrained to
    /// [-90, 90], a lon/lat inversion (e.g. a longitude value of 129.6 placed in the
    /// latitude slot) is rejected here with a stable error code.
    pub fn new(longitude: f64, latitude: f64) -> AppResult<Self> {
        if !longitude.is_finite() || !(-180.0..=180.0).contains(&longitude) {
            return Err(AppError::InvalidLongitude(longitude));
        }
        if !latitude.is_finite() || !(-90.0..=90.0).contains(&latitude) {
            return Err(AppError::InvalidLatitude(latitude));
        }
        Ok(Position {
            longitude,
            latitude,
        })
    }
}

/// Mean Earth radius (meters), WGS84-consistent spherical approximation.
const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// Great-circle distance between two positions in meters (haversine).
/// Symmetric and independent of argument order.
pub fn distance_meters(a: Position, b: Position) -> f64 {
    let lat1 = a.latitude.to_radians();
    let lat2 = b.latitude.to_radians();
    let dlat = (b.latitude - a.latitude).to_radians();
    let dlon = (b.longitude - a.longitude).to_radians();

    let sin_dlat = (dlat / 2.0).sin();
    let sin_dlon = (dlon / 2.0).sin();
    let h = sin_dlat * sin_dlat + lat1.cos() * lat2.cos() * sin_dlon * sin_dlon;
    // clamp guards against tiny FP overshoot beyond 1.0 before asin.
    let h = h.clamp(0.0, 1.0);
    2.0 * EARTH_RADIUS_M * h.sqrt().asin()
}

/// Parse an RFC 3339 timestamp into a fixed-offset datetime, preserving the instant.
pub fn parse_rfc3339(raw: &str) -> AppResult<DateTime<FixedOffset>> {
    DateTime::parse_from_rfc3339(raw).map_err(|_| AppError::InvalidTimestamp(raw.to_string()))
}

/// The metrics that justify (or reject) an automatic correlation between two reports.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CorrelationMetrics {
    pub distance_m: f64,
    pub time_diff_s: i64,
}

impl CorrelationMetrics {
    /// Whether the two reports satisfy the automatic-correlation rule.
    /// Both bounds are inclusive (`<=`), so values exactly at the threshold correlate.
    pub fn is_correlatable(&self) -> bool {
        self.time_diff_s.abs() <= MAX_TIME_WINDOW_SECONDS && self.distance_m <= MAX_DISTANCE_METERS
    }
}

/// Compute correlation metrics between two reports. `time_diff_s` is a non-negative
/// absolute difference, so it correctly spans midnight and is order-independent.
pub fn metrics(a_pos: Position, a_ms: i64, b_pos: Position, b_ms: i64) -> CorrelationMetrics {
    CorrelationMetrics {
        distance_m: distance_meters(a_pos, b_pos),
        time_diff_s: (a_ms - b_ms).abs() / 1000,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn latitude_out_of_range_rejects_inversion() {
        // A longitude-like value (129.6) placed in the latitude slot is rejected.
        let err = Position::new(44.5, 129.6).unwrap_err();
        assert_eq!(err.code(), "VALIDATION_INVALID_LATITUDE");
    }

    #[test]
    fn threshold_distance_is_inclusive() {
        let m = CorrelationMetrics {
            distance_m: MAX_DISTANCE_METERS,
            time_diff_s: 0,
        };
        assert!(m.is_correlatable());
    }

    #[test]
    fn one_meter_over_distance_rejects() {
        let m = CorrelationMetrics {
            distance_m: MAX_DISTANCE_METERS + 1.0,
            time_diff_s: 0,
        };
        assert!(!m.is_correlatable());
    }

    #[test]
    fn threshold_time_is_inclusive_and_crosses_midnight() {
        // 23:50 to 00:20 next day = exactly 30 minutes.
        let a = parse_rfc3339("2026-08-01T23:50:00+08:00").unwrap();
        let b = parse_rfc3339("2026-08-02T00:20:00+08:00").unwrap();
        let m = metrics(
            Position::new(129.6, 44.5).unwrap(),
            a.timestamp_millis(),
            Position::new(129.6, 44.5).unwrap(),
            b.timestamp_millis(),
        );
        assert_eq!(m.time_diff_s, MAX_TIME_WINDOW_SECONDS);
        assert!(m.is_correlatable());
    }

    #[test]
    fn one_second_over_time_rejects() {
        let m = CorrelationMetrics {
            distance_m: 0.0,
            time_diff_s: MAX_TIME_WINDOW_SECONDS + 1,
        };
        assert!(!m.is_correlatable());
    }

    #[test]
    fn distance_is_symmetric() {
        let a = Position::new(129.6, 44.55).unwrap();
        let b = Position::new(129.5, 44.60).unwrap();
        assert!((distance_meters(a, b) - distance_meters(b, a)).abs() < 1e-9);
    }
}
