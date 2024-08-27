use crate::geo::{calculate_distance, decode_geohash, encode_geohash};
use crate::types::{Lists, ReplicationOffset, SortedSetEntry, SortedSets, Store, StoreEntry, Streams};
use crate::utils::current_timestamp;

/// Processes a Redis command and returns the appropriate response
/// 
/// # Arguments
/// * `input` - The raw command input from the client
/// * `store` - Thread-safe key-value store
/// * `lists` - Thread-safe list storage
/// * `streams` - Thread-safe stream storage (unused in current implementation)
/// * `sorted_sets` - Thread-safe sorted set storage
/// * `repl_offset` - Thread-safe replication offset counter
/// 
/// # Returns
/// A Redis protocol formatted response string
pub async fn process_command(
  input: &str,
  store: &Store,
  lists: &Lists,
  _streams: &Streams,
  sorted_sets: &SortedSets,
  repl_offset: &ReplicationOffset,
) -> String {
  if !input.starts_with('*') {
    return "+OK\r\n".to_string();
  }

  let lines: Vec<&str> = input.split("\r\n").collect();
  
  if lines.len() < 3 {
    return "+OK\r\n".to_string();
  }

  match lines[2] {
    "PING" => handle_ping(),
    "ECHO" if lines.len() >= 5 => handle_echo(lines[4]),
    "SET" if lines.len() >= 7 => handle_set(&lines, store),
    "GET" if lines.len() >= 5 => handle_get(lines[4], store),
    "INCR" if lines.len() >= 5 => handle_incr(lines[4], store),
    "RPUSH" if lines.len() >= 7 => handle_rpush(&lines, lists),
    "LPUSH" if lines.len() >= 7 => handle_lpush(&lines, lists),
    "LLEN" if lines.len() >= 5 => handle_llen(lines[4], lists),
    "LPOP" if lines.len() >= 5 => handle_lpop(lines[4], lists),
    "LRANGE" if lines.len() >= 9 => handle_lrange(&lines, lists),
    "ZADD" if lines.len() >= 9 => handle_zadd(&lines, sorted_sets),
    "ZRANK" if lines.len() >= 7 => handle_zrank(&lines, sorted_sets),
    "GEOADD" if lines.len() >= 11 => handle_geoadd(&lines, sorted_sets),
    "GEOPOS" if lines.len() >= 5 => handle_geopos(&lines, sorted_sets),
    "GEODIST" if lines.len() >= 9 => handle_geodist(&lines, sorted_sets),
    "INFO" if lines.len() >= 5 && lines[4] == "replication" => handle_info_replication(),
    "REPLCONF" if lines.len() >= 5 && lines[4] == "GETACK" => handle_replconf_getack(repl_offset),
    "REPLCONF" => "+OK\r\n".to_string(),
    "PSYNC" => "+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n".to_string(),
    _ => "+OK\r\n".to_string(),
  }
}

/// Handles PING command
fn handle_ping() -> String {
  "+PONG\r\n".to_string()
}

/// Handles ECHO command
fn handle_echo(arg: &str) -> String {
  format!("${}\r\n{}\r\n", arg.len(), arg)
}

/// Handles SET command with optional expiration
fn handle_set(lines: &[&str], store: &Store) -> String {
  let key = lines[4].to_string();
  let value = lines[6].to_string();
  let mut expiry = None;
  
  if lines.len() >= 11 && lines[8] == "PX" {
    if let Ok(ms) = lines[10].parse::<u64>() {
      expiry = Some(current_timestamp() + ms);
    }
  }
  
  store.lock().unwrap().insert(key, StoreEntry { value, expiry });
  "+OK\r\n".to_string()
}

/// Handles GET command with expiration check
fn handle_get(key: &str, store: &Store) -> String {
  let store_guard = store.lock().unwrap();
  
  if let Some(entry) = store_guard.get(key) {
    if let Some(expiry) = entry.expiry {
      if current_timestamp() > expiry {
        return "$-1\r\n".to_string();
      }
    }
    format!("${}\r\n{}\r\n", entry.value.len(), entry.value)
  } else {
    "$-1\r\n".to_string()
  }
}

/// Handles INCR command for incrementing integer values
fn handle_incr(key: &str, store: &Store) -> String {
  let key = key.to_string();
  let mut store_guard = store.lock().unwrap();
  
  if let Some(entry) = store_guard.get_mut(&key) {
    if let Some(expiry) = entry.expiry {
      if current_timestamp() > expiry {
        store_guard.insert(key, StoreEntry { value: "1".to_string(), expiry: None });
        return ":1\r\n".to_string();
      }
    }
    
    if let Ok(current_value) = entry.value.parse::<i64>() {
      let new_value = current_value + 1;
      entry.value = new_value.to_string();
      format!(":{}\r\n", new_value)
    } else {
      "-ERR value is not an integer or out of range\r\n".to_string()
    }
  } else {
    store_guard.insert(key, StoreEntry { value: "1".to_string(), expiry: None });
    ":1\r\n".to_string()
  }
}

/// Handles RPUSH command for adding elements to the right of a list
fn handle_rpush(lines: &[&str], lists: &Lists) -> String {
  let key = lines[4].to_string();
  let mut lists_guard = lists.lock().unwrap();
  let list = lists_guard.entry(key).or_insert_with(Vec::new);
  
  for i in (6..lines.len() - 1).step_by(2) {
    if !lines[i].is_empty() {
      list.push(lines[i].to_string());
    }
  }
  
  format!(":{}\r\n", list.len())
}

/// Handles LPUSH command for adding elements to the left of a list
fn handle_lpush(lines: &[&str], lists: &Lists) -> String {
  let key = lines[4].to_string();
  let mut lists_guard = lists.lock().unwrap();
  let list = lists_guard.entry(key).or_insert_with(Vec::new);
  
  for i in (6..lines.len() - 1).step_by(2) {
    if !lines[i].is_empty() {
      list.insert(0, lines[i].to_string());
    }
  }
  
  format!(":{}\r\n", list.len())
}

/// Handles LLEN command for getting list length
fn handle_llen(key: &str, lists: &Lists) -> String {
  let lists_guard = lists.lock().unwrap();
  let length = lists_guard.get(key).map_or(0, |list| list.len());
  format!(":{}\r\n", length)
}

/// Handles LPOP command for removing and returning the leftmost element
fn handle_lpop(key: &str, lists: &Lists) -> String {
  let mut lists_guard = lists.lock().unwrap();
  
  if let Some(list) = lists_guard.get_mut(key) {
    if list.is_empty() {
      "$-1\r\n".to_string()
    } else {
      let element = list.remove(0);
      format!("${}\r\n{}\r\n", element.len(), element)
    }
  } else {
    "$-1\r\n".to_string()
  }
}

/// Handles LRANGE command for getting a range of elements from a list
fn handle_lrange(lines: &[&str], lists: &Lists) -> String {
  let key = lines[4];
  let start = lines[6].parse::<i32>().unwrap_or(0);
  let stop = lines[8].parse::<i32>().unwrap_or(-1);
  
  let lists_guard = lists.lock().unwrap();
  if let Some(list) = lists_guard.get(key) {
    let len = list.len() as i32;
    let start_idx = if start < 0 { (len + start).max(0) } else { start.min(len) } as usize;
    let stop_idx = if stop < 0 { (len + stop).max(-1) } else { stop.min(len - 1) } as usize;
    
    if start_idx >= list.len() || start_idx > stop_idx {
      "*0\r\n".to_string()
    } else {
      let elements: Vec<&String> = list[start_idx..=stop_idx.min(list.len() - 1)].iter().collect();
      let mut response = format!("*{}\r\n", elements.len());
      for element in elements {
        response.push_str(&format!("${}\r\n{}\r\n", element.len(), element));
      }
      response
    }
  } else {
    "*0\r\n".to_string()
  }
}

/// Handles ZADD command for adding elements to a sorted set
fn handle_zadd(lines: &[&str], sorted_sets: &SortedSets) -> String {
  let key = lines[4].to_string();
  let score = lines[6].parse::<f64>().unwrap_or(0.0);
  let member = lines[8].to_string();
  
  let mut sorted_sets_guard = sorted_sets.lock().unwrap();
  let sorted_set = sorted_sets_guard.entry(key).or_insert_with(Vec::new);
  
  if let Some(pos) = sorted_set.iter().position(|item| item.member == member) {
    sorted_set[pos].score = score;
    sorted_set.sort_by(|a, b| a.score.partial_cmp(&b.score).unwrap().then(a.member.cmp(&b.member)));
    ":0\r\n".to_string()
  } else {
    sorted_set.push(SortedSetEntry { member, score });
    sorted_set.sort_by(|a, b| a.score.partial_cmp(&b.score).unwrap().then(a.member.cmp(&b.member)));
    ":1\r\n".to_string()
  }
}

/// Handles ZRANK command for getting the rank of a member in a sorted set
fn handle_zrank(lines: &[&str], sorted_sets: &SortedSets) -> String {
  let key = lines[4];
  let member = lines[6];
  
  let sorted_sets_guard = sorted_sets.lock().unwrap();
  if let Some(sorted_set) = sorted_sets_guard.get(key) {
    if let Some(pos) = sorted_set.iter().position(|item| item.member == member) {
      format!(":{}\r\n", pos)
    } else {
      "$-1\r\n".to_string()
    }
  } else {
    "$-1\r\n".to_string()
  }
}

/// Handles GEOADD command for adding geospatial data
fn handle_geoadd(lines: &[&str], sorted_sets: &SortedSets) -> String {
  let key = lines[4].to_string();
  let longitude = lines[6].parse::<f64>().unwrap_or(0.0);
  let latitude = lines[8].parse::<f64>().unwrap_or(0.0);
  let member = lines[10].to_string();
  
  if longitude < -180.0 || longitude > 180.0 {
    return "-ERR invalid longitude\r\n".to_string();
  }
  
  if latitude < -85.05112878 || latitude > 85.05112878 {
    return "-ERR invalid latitude\r\n".to_string();
  }
  
  let score = encode_geohash(longitude, latitude) as f64;
  let mut sorted_sets_guard = sorted_sets.lock().unwrap();
  let sorted_set = sorted_sets_guard.entry(key).or_insert_with(Vec::new);
  
  if let Some(pos) = sorted_set.iter().position(|item| item.member == member) {
    sorted_set[pos].score = score;
    sorted_set.sort_by(|a, b| a.score.partial_cmp(&b.score).unwrap().then(a.member.cmp(&b.member)));
    ":0\r\n".to_string()
  } else {
    sorted_set.push(SortedSetEntry { member, score });
    sorted_set.sort_by(|a, b| a.score.partial_cmp(&b.score).unwrap().then(a.member.cmp(&b.member)));
    ":1\r\n".to_string()
  }
}

/// Handles GEOPOS command for getting positions of geospatial members
fn handle_geopos(lines: &[&str], sorted_sets: &SortedSets) -> String {
  let key = lines[4];
  let total_args = lines[0][1..].parse::<usize>().unwrap_or(0);
  let num_members = total_args - 2;
  
  let sorted_sets_guard = sorted_sets.lock().unwrap();
  let mut response = format!("*{}\r\n", num_members);
  
  for i in 0..num_members {
    let member_index = 6 + i * 2;
    if member_index < lines.len() {
      let member = lines[member_index];
      
      if let Some(sorted_set) = sorted_sets_guard.get(key) {
        if let Some(item) = sorted_set.iter().find(|item| item.member == member) {
          let (longitude, latitude) = decode_geohash(item.score as u64);
          let lon_str = longitude.to_string();
          let lat_str = latitude.to_string();
          response.push_str(&format!("*2\r\n${}\r\n{}\r\n${}\r\n{}\r\n", 
            lon_str.len(), lon_str, lat_str.len(), lat_str));
        } else {
          response.push_str("*-1\r\n");
        }
      } else {
        response.push_str("*-1\r\n");
      }
    }
  }
  
  response
}

/// Handles GEODIST command for calculating distance between geospatial members
fn handle_geodist(lines: &[&str], sorted_sets: &SortedSets) -> String {
  let key = lines[4];
  let member1 = lines[6];
  let member2 = lines[8];
  
  let sorted_sets_guard = sorted_sets.lock().unwrap();
  if let Some(sorted_set) = sorted_sets_guard.get(key) {
    let item1 = sorted_set.iter().find(|item| item.member == member1);
    let item2 = sorted_set.iter().find(|item| item.member == member2);
    
    if let (Some(item1), Some(item2)) = (item1, item2) {
      let (lon1, lat1) = decode_geohash(item1.score as u64);
      let (lon2, lat2) = decode_geohash(item2.score as u64);
      let distance = calculate_distance(lon1, lat1, lon2, lat2);
      let distance_str = distance.to_string();
      format!("${}\r\n{}\r\n", distance_str.len(), distance_str)
    } else {
      "$-1\r\n".to_string()
    }
  } else {
    "$-1\r\n".to_string()
  }
}

/// Handles INFO replication command
fn handle_info_replication() -> String {
  let info = "role:master\r\nmaster_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\nmaster_repl_offset:0";
  format!("${}\r\n{}\r\n", info.len(), info)
}

/// Handles REPLCONF GETACK command for replication
fn handle_replconf_getack(repl_offset: &ReplicationOffset) -> String {
  let offset = *repl_offset.lock().unwrap();
  format!("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n", offset.to_string().len(), offset)
}
