/// WGS84 平均地球半径（米）。
pub const EARTH_RADIUS_M: f64 = 6_371_000.0;

/// WGS84 球面距离（haversine），单位：米。
/// 输入顺序统一为（经度 lon, 纬度 lat）。
pub fn haversine_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let la1 = lat1.to_radians();
    let la2 = lat2.to_radians();
    let a = (dlat / 2.0).sin().powi(2) + la1.cos() * la2.cos() * (dlon / 2.0).sin().powi(2);
    2.0 * EARTH_RADIUS_M * a.sqrt().asin()
}

/// 经纬度合法性校验。lon ∈ [-180, 180]，lat ∈ [-90, 90]，且必须为有限数。
/// 经纬度写反时 lat 必然越界，会被此校验拒绝。
pub fn valid_lon_lat(lon: f64, lat: f64) -> bool {
    lon.is_finite()
        && lat.is_finite()
        && (-180.0..=180.0).contains(&lon)
        && (-90.0..=90.0).contains(&lat)
}
