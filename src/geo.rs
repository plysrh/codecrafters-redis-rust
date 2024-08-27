/// Earth radius in meters for distance calculations
const EARTH_RADIUS: f64 = 6372797.560856;

/// Encodes longitude and latitude coordinates into a geohash
/// 
/// # Arguments
/// * `longitude` - Longitude coordinate (-180.0 to 180.0)
/// * `latitude` - Latitude coordinate (-85.05112878 to 85.05112878)
/// 
/// # Returns
/// A 64-bit geohash representing the coordinates
pub fn encode_geohash(longitude: f64, latitude: f64) -> u64 {
  let mut lon_min = -180.0;
  let mut lon_max = 180.0;
  let mut lat_min = -85.05112878;
  let mut lat_max = 85.05112878;
  let mut geohash = 0u64;
  let mut is_even = true;

  for _ in 0..52 {
    if is_even {
      let mid = (lon_min + lon_max) / 2.0;
      if longitude > mid {
        geohash = geohash * 2 + 1;
        lon_min = mid;
      } else {
        geohash = geohash * 2;
        lon_max = mid;
      }
    } else {
      let mid = (lat_min + lat_max) / 2.0;
      if latitude > mid {
        geohash = geohash * 2 + 1;
        lat_min = mid;
      } else {
        geohash = geohash * 2;
        lat_max = mid;
      }
    }
    is_even = !is_even;
  }

  geohash
}

/// Decodes a geohash back into longitude and latitude coordinates
/// 
/// # Arguments
/// * `geohash` - The 64-bit geohash to decode
/// 
/// # Returns
/// A tuple containing (longitude, latitude)
pub fn decode_geohash(geohash: u64) -> (f64, f64) {
  let mut lon_min = -180.0;
  let mut lon_max = 180.0;
  let mut lat_min = -85.05112878;
  let mut lat_max = 85.05112878;
  let mut is_even = true;

  for i in (0..52).rev() {
    let bit = (geohash / 2u64.pow(i)) % 2;
    
    if is_even {
      let mid = (lon_min + lon_max) / 2.0;
      if bit == 1 {
        lon_min = mid;
      } else {
        lon_max = mid;
      }
    } else {
      let mid = (lat_min + lat_max) / 2.0;
      if bit == 1 {
        lat_min = mid;
      } else {
        lat_max = mid;
      }
    }
    is_even = !is_even;
  }

  ((lon_min + lon_max) / 2.0, (lat_min + lat_max) / 2.0)
}

/// Calculates the distance between two geographic points using the Haversine formula
/// 
/// # Arguments
/// * `lon1` - Longitude of first point
/// * `lat1` - Latitude of first point
/// * `lon2` - Longitude of second point
/// * `lat2` - Latitude of second point
/// 
/// # Returns
/// Distance in meters between the two points
pub fn calculate_distance(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
  let lat1_rad = lat1.to_radians();
  let lat2_rad = lat2.to_radians();
  let delta_lat_rad = (lat2 - lat1).to_radians();
  let delta_lon_rad = (lon2 - lon1).to_radians();
  
  let a = (delta_lat_rad / 2.0).sin().powi(2) +
    lat1_rad.cos() * lat2_rad.cos() * (delta_lon_rad / 2.0).sin().powi(2);
  let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());
  
  EARTH_RADIUS * c
}