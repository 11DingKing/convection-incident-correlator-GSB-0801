use serde::{Deserialize, Serialize};

use super::error::{DomainError, DomainResult};

/// WGS84 coordinate pair. Field order is **longitude first, latitude second**,
/// matching the requirement. The `new` constructor validates ranges so it is
/// impossible to construct an out-of-range coordinate in the domain layer.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Coordinates {
    pub longitude: f64,
    pub latitude: f64,
}

impl Coordinates {
    pub fn new(longitude: f64, latitude: f64) -> DomainResult<Self> {
        if !longitude.is_finite() || !(-180.0..=180.0).contains(&longitude) {
            return Err(DomainError::InvalidLongitude(longitude));
        }
        if !latitude.is_finite() || !(-90.0..=90.0).contains(&latitude) {
            return Err(DomainError::InvalidLatitude(latitude));
        }
        Ok(Self {
            longitude,
            latitude,
        })
    }

    /// Guard against the classic longitude/latitude swap. Call this when
    /// ingesting data that is known to be (lat, lon) ordered; it rejects
    /// values that look like they were passed in the wrong order.
    pub fn from_lat_lat(latitude: f64, longitude: f64) -> DomainResult<Self> {
        if !(-90.0..=90.0).contains(&latitude) {
            // The first value is out of latitude range: caller likely passed
            // (longitude, latitude) to a (lat, lon) constructor.
            return Err(DomainError::CoordinateOrder);
        }
        Self::new(longitude, latitude)
    }
}

const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// Great-circle distance between two WGS84 points in metres, using the
/// haversine formula. Deterministic and dependency-free.
pub fn haversine_m(a: Coordinates, b: Coordinates) -> f64 {
    let lat1 = a.latitude.to_radians();
    let lat2 = b.latitude.to_radians();
    let d_lat = (b.latitude - a.latitude).to_radians();
    let d_lon = (b.longitude - a.longitude).to_radians();

    let sin_dlat = (d_lat / 2.0).sin();
    let sin_dlon = (d_lon / 2.0).sin();

    let h = sin_dlat * sin_dlat + lat1.cos() * lat2.cos() * sin_dlon * sin_dlon;
    let c = 2.0 * h.sqrt().asin();

    EARTH_RADIUS_M * c
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_out_of_range_longitude() {
        assert_eq!(
            Coordinates::new(181.0, 44.0).unwrap_err(),
            DomainError::InvalidLongitude(181.0)
        );
        assert_eq!(
            Coordinates::new(-180.1, 44.0).unwrap_err(),
            DomainError::InvalidLongitude(-180.1)
        );
    }

    #[test]
    fn rejects_out_of_range_latitude() {
        assert_eq!(
            Coordinates::new(129.0, 90.1).unwrap_err(),
            DomainError::InvalidLatitude(90.1)
        );
    }

    #[test]
    fn accepts_boundaries() {
        assert!(Coordinates::new(-180.0, -90.0).is_ok());
        assert!(Coordinates::new(180.0, 90.0).is_ok());
    }

    #[test]
    fn distance_same_point_is_zero() {
        let p = Coordinates::new(129.63, 44.58).unwrap();
        assert!(haversine_m(p, p).abs() < 1e-6);
    }

    #[test]
    fn distance_is_symmetric() {
        let a = Coordinates::new(129.63, 44.58).unwrap();
        let b = Coordinates::new(129.64, 44.59).unwrap();
        let d1 = haversine_m(a, b);
        let d2 = haversine_m(b, a);
        assert!((d1 - d2).abs() < 1e-6);
    }

    #[test]
    fn mudanjiang_to_yanbian_is_far() {
        let mdj = Coordinates::new(129.63, 44.58).unwrap();
        let yb = Coordinates::new(129.51, 42.89).unwrap();
        let d = haversine_m(mdj, yb);
        assert!(d > 180_000.0, "expected >180km, got {d}");
        assert!(d < 200_000.0, "expected <200km, got {d}");
    }

    #[test]
    fn one_degree_latitude_is_about_111km() {
        let a = Coordinates::new(0.0, 0.0).unwrap();
        let b = Coordinates::new(0.0, 1.0).unwrap();
        let d = haversine_m(a, b);
        assert!((d - 111_195.0).abs() < 200.0, "got {d}");
    }
}
