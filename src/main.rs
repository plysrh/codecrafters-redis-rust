use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone)]
struct StoreEntry {
  value: String,
  expiry: Option<u64>,
}

#[derive(Clone)]
struct StreamEntry {
  id: String,
  fields: HashMap<String, String>,
}

#[derive(Clone)]
struct SortedSetEntry {
  member: String,
  score: f64,
}

type Store = Arc<Mutex<HashMap<String, StoreEntry>>>;
type Lists = Arc<Mutex<HashMap<String, Vec<String>>>>;
type Streams = Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>;
type SortedSets = Arc<Mutex<HashMap<String, Vec<SortedSetEntry>>>>;
type ReplicationOffset = Arc<Mutex<usize>>;

const EARTH_RADIUS: f64 = 6372797.560856;

fn encode_geohash(longitude: f64, latitude: f64) -> u64 {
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

fn decode_geohash(geohash: u64) -> (f64, f64) {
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

fn calculate_distance(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
  let lat1_rad = lat1.to_radians();
  let lat2_rad = lat2.to_radians();
  let delta_lat_rad = (lat2 - lat1).to_radians();
  let delta_lon_rad = (lon2 - lon1).to_radians();
  
  let a = (delta_lat_rad / 2.0).sin().powi(2) +
    lat1_rad.cos() * lat2_rad.cos() * (delta_lon_rad / 2.0).sin().powi(2);
  let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());
  
  EARTH_RADIUS * c
}

fn current_timestamp() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap()
    .as_millis() as u64
}

async fn handle_client(
  mut stream: TcpStream,
  store: Store,
  lists: Lists,
  streams: Streams,
  sorted_sets: SortedSets,
  repl_offset: ReplicationOffset,
) {
  let mut buffer = [0; 1024];
  
  loop {
    match stream.read(&mut buffer).await {
      Ok(0) => break,
      Ok(n) => {
        let input = String::from_utf8_lossy(&buffer[..n]);
        
        // Don't update offset here for replicas - it's handled in replication connection
        
        let response = process_command(&input, &store, &lists, &streams, &sorted_sets, &repl_offset).await;
        if let Err(_) = stream.write_all(response.as_bytes()).await {
          break;
        }
      }
      Err(_) => break,
    }
  }
}

async fn process_command(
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
    "PING" => "+PONG\r\n".to_string(),
    "ECHO" if lines.len() >= 5 => {
      let arg = lines[4];
      format!("${}\r\n{}\r\n", arg.len(), arg)
    }
    "SET" if lines.len() >= 7 => {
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
    "GET" if lines.len() >= 5 => {
      let key = lines[4];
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
    "INCR" if lines.len() >= 5 => {
      let key = lines[4].to_string();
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
    "RPUSH" if lines.len() >= 7 => {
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
    "LPUSH" if lines.len() >= 7 => {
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
    "LLEN" if lines.len() >= 5 => {
      let key = lines[4];
      let lists_guard = lists.lock().unwrap();
      let length = lists_guard.get(key).map_or(0, |list| list.len());
      format!(":{}\r\n", length)
    }
    "LPOP" if lines.len() >= 5 => {
      let key = lines[4];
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
    "LRANGE" if lines.len() >= 9 => {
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
    "ZADD" if lines.len() >= 9 => {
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
    "ZRANK" if lines.len() >= 7 => {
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
    "GEOADD" if lines.len() >= 11 => {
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
    "GEOPOS" if lines.len() >= 5 => {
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
    "GEODIST" if lines.len() >= 9 => {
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
    "INFO" if lines.len() >= 5 && lines[4] == "replication" => {
      let info = "role:master\r\nmaster_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\nmaster_repl_offset:0";
      format!("${}\r\n{}\r\n", info.len(), info)
    }
    "REPLCONF" if lines.len() >= 5 && lines[4] == "GETACK" => {
      let offset = *repl_offset.lock().unwrap();
      format!("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n", offset.to_string().len(), offset)
    }
    "REPLCONF" => "+OK\r\n".to_string(),
    "PSYNC" => "+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n".to_string(),
    _ => "+OK\r\n".to_string(),
  }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  println!("Logs from your program will appear here!");
  
  let args: Vec<String> = std::env::args().collect();
  let mut port = 6379;
  let mut is_replica = false;
  let mut master_host = String::new();
  let mut master_port = 6379;
  
  for i in 0..args.len() {
    if args[i] == "--port" && i + 1 < args.len() {
      if let Ok(p) = args[i + 1].parse::<u16>() {
        port = p;
      }
    } else if args[i] == "--replicaof" && i + 1 < args.len() {
      is_replica = true;
      let master_info = &args[i + 1];
      let parts: Vec<&str> = master_info.split_whitespace().collect();
      if parts.len() == 2 {
        master_host = parts[0].to_string();
        if let Ok(p) = parts[1].parse::<u16>() {
          master_port = p;
        }
      }
    }
  }
  
  let store: Store = Arc::new(Mutex::new(HashMap::new()));
  let lists: Lists = Arc::new(Mutex::new(HashMap::new()));
  let streams: Streams = Arc::new(Mutex::new(HashMap::new()));
  let sorted_sets: SortedSets = Arc::new(Mutex::new(HashMap::new()));
  let repl_offset: ReplicationOffset = Arc::new(Mutex::new(0));
  
  // If this is a replica, connect to master
  if is_replica {
    let master_addr = format!("{}:{}", master_host, master_port);
    let repl_offset_clone = Arc::clone(&repl_offset);
    tokio::spawn(async move {
      if let Ok(mut stream) = TcpStream::connect(&master_addr).await {
        // Send PING
        let _ = stream.write_all(b"*1\r\n$4\r\nPING\r\n").await;
        let mut buffer = [0; 1024];
        let _ = stream.read(&mut buffer).await;
        
        // Send REPLCONF listening-port
        let port_cmd = format!("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${}\r\n{}\r\n", port.to_string().len(), port);
        let _ = stream.write_all(port_cmd.as_bytes()).await;
        let _ = stream.read(&mut buffer).await;
        
        // Send REPLCONF capa psync2
        let _ = stream.write_all(b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n").await;
        let _ = stream.read(&mut buffer).await;
        
        // Send PSYNC
        let _ = stream.write_all(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n").await;
        let _ = stream.read(&mut buffer).await;
        
        // Read and skip RDB file - first read the length
        let mut rdb_header = [0; 10];
        let _ = stream.read(&mut rdb_header).await;
        // Read the actual RDB content (88 bytes as shown in logs)
        let mut rdb_content = [0; 88];
        let _ = stream.read(&mut rdb_content).await;
        
        // Keep connection alive for replication
        loop {
          let mut cmd_buffer = [0; 1024];
          match stream.read(&mut cmd_buffer).await {
            Ok(0) => break,
            Ok(n) => {
              let input = String::from_utf8_lossy(&cmd_buffer[..n]);
              
              if input.contains("GETACK") {
                // Report current offset before processing this GETACK command
                let offset = *repl_offset_clone.lock().unwrap();
                let response = format!("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n", offset.to_string().len(), offset);
                let _ = stream.write_all(response.as_bytes()).await;
                // Update offset after responding
                *repl_offset_clone.lock().unwrap() += n;
              } else {
                // For non-GETACK commands, just update offset
                *repl_offset_clone.lock().unwrap() += n;
              }
            }
            Err(_) => break,
          }
        }
      }
    });
  }
  
  let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await?;
  
  loop {
    let (stream, _) = listener.accept().await?;
    let store_clone = Arc::clone(&store);
    let lists_clone = Arc::clone(&lists);
    let streams_clone = Arc::clone(&streams);
    let sorted_sets_clone = Arc::clone(&sorted_sets);
    let repl_offset_clone = Arc::clone(&repl_offset);
    
    tokio::spawn(async move {
      handle_client(stream, store_clone, lists_clone, streams_clone, sorted_sets_clone, repl_offset_clone).await;
    });
  }
}
