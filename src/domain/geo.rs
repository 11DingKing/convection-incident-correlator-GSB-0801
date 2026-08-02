//! WGS84 地理计算：Haversine 距离（米），经度在前。
//! 规则版本 corr-v1，地球平均半径 6_371_000 m。

use crate::domain::error::{DomainError, AppResult};

pub const EARTH_RADIUS_M: f64 = 6_371_000.0;
/// 距离阈值比较的容差，用于吸收浮点误差，同时不影响 ±1 米的压测。
pub const DISTANCE_EPSILON_M: f64 = 1e-6;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LatLng {
    /// WGS84 经度 (-180..=180)
    pub lng: f64,
    /// WGS84 纬度 (-90..=90)
    pub lat: f64,
}

impl LatLng {
    pub fn new(lng: f64, lat: f64) -> AppResult<Self> {
        if !lng.is_finite() || !lat.is_finite() {
            return Err(DomainError::InvalidCoordinate(
                "coordinate must be finite".to_owned(),
            ));
        }
        if !(-180.0..=180.0).contains(&lng) {
            return Err(DomainError::InvalidCoordinate(format!(
                "longitude out of range: {lng}"
            )));
        }
        if !(-90.0..=90.0).contains(&lat) {
            return Err(DomainError::InvalidCoordinate(format!(
                "latitude out of range: {lat}"
            )));
        }
        Ok(Self { lng, lat })
    }
}

/// Haversine 距离，单位米。输入顺序：(a 经度, a 纬度), (b 经度, b 纬度)。
#[must_use]
pub fn haversine_m(a: LatLng, b: LatLng) -> f64 {
    let lat1 = a.lat.to_radians();
    let lat2 = b.lat.to_radians();
    let dlat = lat2 - lat1;
    let dlng = (b.lng - a.lng).to_radians();
    let sin_dlat_2 = (dlat / 2.0).sin();
    let sin_dlng_2 = (dlng / 2.0).sin();
    let h = sin_dlat_2 * sin_dlat_2 + lat1.cos() * lat2.cos() * sin_dlng_2 * sin_dlng_2;
    // clamp 防止浮点误差略超 [0,1]
    let h = h.clamp(0.0, 1.0);
    2.0 * EARTH_RADIUS_M * h.sqrt().asin()
}

/// 距离阈值含端点比较：`distance <= threshold + EPSILON`。
#[must_use]
pub fn within_distance(distance_m: f64, threshold_m: f64) -> bool {
    distance_m <= threshold_m + DISTANCE_EPSILON_M
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn haversine_known_distance() -> AppResult<()> {
        let beijing = LatLng::new(116.397_4, 39.908_7)?;
        let shanghai = LatLng::new(121.473_7, 31.230_4)?;
        let d = haversine_m(beijing, shanghai);
        assert!((1_050_000.0..=1_090_000.0).contains(&d), "d={d}");
        Ok(())
    }

    #[test]
    fn zero_distance_same_point() -> AppResult<()> {
        let p = LatLng::new(129.6, 44.5)?;
        assert!(haversine_m(p, p).abs() < 1e-6);
        Ok(())
    }

    #[test]
    fn threshold_inclusive() {
        assert!(within_distance(50_000.0, 50_000.0));
        assert!(within_distance(50_000.0 + 1e-9, 50_000.0));
        assert!(!within_distance(50_001.0, 50_000.0));
        assert!(within_distance(49_999.0, 50_000.0));
    }

    #[test]
    fn rejects_bad_coordinates() {
        assert!(LatLng::new(181.0, 0.0).is_err());
        assert!(LatLng::new(0.0, 91.0).is_err());
        assert!(LatLng::new(f64::NAN, 0.0).is_err());
    }
}
