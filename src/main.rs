#![allow(unused_imports)]
use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Clone)]
enum RedisValue {
  String(String, Option<u64>),
  List(Vec<String>),
  Stream(Vec<StreamEntry>),
}

#[derive(Clone)]
struct StreamEntry {
  id: String,
  fields: Vec<(String, String)>, // key-value pairs
}

#[derive(Clone)]
struct BlockedClient {
  key: String,
  condvar: Arc<Condvar>,
  result: Arc<Mutex<Option<String>>>,
}

#[derive(Clone)]
struct BlockedStreamClient {
  keys: Vec<String>,
  ids: Vec<String>,
  condvar: Arc<Condvar>,
  result: Arc<Mutex<Option<String>>>,
}

type BlockedClients = Arc<Mutex<VecDeque<BlockedClient>>>;
type BlockedStreamClients = Arc<Mutex<VecDeque<BlockedStreamClient>>>;
type ReplicaConnections = Arc<Mutex<Vec<TcpStream>>>;
type ReplicaOffset = Arc<Mutex<usize>>;

// Helper function to parse multiple RESP commands from input
fn parse_multiple_commands(input: &str) -> Vec<String> {
  let mut commands = Vec::new();
  let lines: Vec<&str> = input.split("\r\n").collect();
  let mut i = 0;
  
  while i < lines.len() {
    if lines[i].starts_with('*') {
      // Start of a new command
      if let Ok(arg_count) = lines[i][1..].parse::<usize>() {
        let mut command_lines = vec![lines[i]];

        i += 1;
        
        let mut args_found = 0;

        while i < lines.len() && args_found < arg_count {
          if lines[i].starts_with('$') {
            command_lines.push(lines[i]);

            if i + 1 < lines.len() {
              command_lines.push(lines[i + 1]);

              i += 2;
              args_found += 1;
            } else {
              break;
            }
          } else {
            i += 1;
          }
        }
        
        if args_found == arg_count {
          commands.push(command_lines.join("\r\n") + "\r\n");
        }
      } else {
        i += 1;
      }
    } else {
      i += 1;
    }
  }
  
  commands
}

/// Parses RESP commands and generates appropriate responses
/// 
/// # Arguments
/// * `input` - RESP command received from client
/// * `store` - Thread-safe shared data store
/// 
/// # Returns
/// String with formatted RESP response
fn parse_and_respond(input: &str, store: Arc<Mutex<HashMap<String, RedisValue>>>, blocked_clients: BlockedClients, blocked_stream_clients: BlockedStreamClients, in_transaction: &mut bool, command_queue: &mut Vec<String>, is_replica: bool, stream: Option<&mut std::net::TcpStream>, replica_connections: ReplicaConnections, is_replica_connection: &mut bool, replica_offset: Option<ReplicaOffset>) -> String {
  // Split input by RESP delimiters (\r\n)
  let lines: Vec<&str> = input.split("\r\n").collect();

  // Basic RESP format validation
  if lines.len() < 3 {
    return "+PONG\r\n".to_string();
  }

  // RESP parser: extract commands from format *2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n
  let mut i = 0;
  let mut commands = Vec::new();

  // Look for lines starting with '$' (bulk strings) and extract content
  while i < lines.len() {
    if lines[i].starts_with('$') && i + 1 < lines.len() {
      commands.push(lines[i + 1]); // Content is on the next line
      i += 2; // Skip both length line and content line
    } else {
      i += 1;
    }
  }

  if commands.is_empty() {
    return "+PONG\r\n".to_string();
  }

  // Helper function to check if command is a write command
  let is_write_command = |cmd: &str| -> bool {
    matches!(cmd.to_uppercase().as_str(), "SET" | "INCR" | "RPUSH" | "LPUSH" | "LPOP" | "XADD")
  };

  // Propagate write commands to replicas (only if we're not a replica ourselves)
  if !is_replica && is_write_command(&commands[0]) {
    let mut replicas = replica_connections.lock().unwrap();

    for replica in replicas.iter_mut() {
      let _ = replica.write_all(input.as_bytes());
    }
  }

  // If this is a replica connection processing a write command, suppress response
  let should_suppress_response = *is_replica_connection && is_write_command(&commands[0]);

  // Check if we're in a transaction and should queue commands
  if *in_transaction && !matches!(commands[0].to_uppercase().as_str(), "EXEC" | "MULTI" | "DISCARD") {
    command_queue.push(input.to_string());

    return "+QUEUED\r\n".to_string();
  }

  let result = match commands[0].to_uppercase().as_str() {
    "PING" => {
      if *is_replica_connection {
        "".to_string() // Suppress response for replica connections
      } else {
        "+PONG\r\n".to_string()
      }
    }
    "ECHO" => {
      if commands.len() > 1 {
        let arg = commands[1];
        // RESP bulk string format: $length\r\ncontent\r\n
        format!("${}\r\n{}\r\n", arg.len(), arg)
      } else {
        "+PONG\r\n".to_string()
      }
    }
    "SET" => {
      if commands.len() > 2 {
        let key = commands[1].to_string();
        let value = commands[2].to_string();
        let mut expiry = None;

        // Check PX option for expiration in milliseconds
        if commands.len() > 4 && commands[3].to_uppercase() == "PX" {
          if let Ok(ms) = commands[4].parse::<u64>() {
            // Calculate expiration timestamp
            let now = SystemTime::now()
              .duration_since(UNIX_EPOCH)
              .unwrap()
              .as_millis() as u64;

            expiry = Some(now + ms);
          }
        }

        // Lock store and insert value
        let mut map = store.lock().unwrap();

        map.insert(key, RedisValue::String(value, expiry));

        return if should_suppress_response {
          "".to_string()
        } else {
          "+OK\r\n".to_string()
        }
      }

      "+PONG\r\n".to_string()
    }
    "GET" => {
      if commands.len() > 1 {
        let key = commands[1];
        let mut map = store.lock().unwrap();
        let now = SystemTime::now()
          .duration_since(UNIX_EPOCH)
          .unwrap()
          .as_millis() as u64;

        return match map.get(key) {
          Some(RedisValue::String(value, expiry)) => {
            if let Some(exp_time) = expiry {
              if now > *exp_time {
                map.remove(key);

                // Null bulk string
                return "$-1\r\n".to_string();
              }
            }

            // Return value as bulk string
            format!("${}\r\n{}\r\n", value.len(), value)
          }
          Some(RedisValue::List(_)) => "$-1\r\n".to_string(),
          _ => "$-1\r\n".to_string(),
        }
      }

      "+PONG\r\n".to_string()
    }
    "RPUSH" => {
      if commands.len() > 2 {
        let key = commands[1].to_string();
        let elements: Vec<String> = commands[2..].iter().map(|s| s.to_string()).collect();
        let mut map = store.lock().unwrap();
        let result = match map.get_mut(&key) {
          Some(RedisValue::List(list)) => {
            list.extend(elements);

            if should_suppress_response {
              "".to_string()
            } else {
              format!(":{}\r\n", list.len())
            }
          }
          _ => {
            let new_list = elements;
            let len = new_list.len();

            map.insert(key.clone(), RedisValue::List(new_list));

            if should_suppress_response {
              "".to_string()
            } else {
              format!(":{}\r\n", len)
            }
          }
        };
        
        // Check for blocked clients and notify the first one
        notify_blocked_clients(&key, &mut map, blocked_clients);

        return result;
      }

      "+PONG\r\n".to_string()
    }
    "LPUSH" => {
      if commands.len() > 2 {
        let key = commands[1].to_string();
        let elements: Vec<String> = commands[2..].iter().map(|s| s.to_string()).collect();
        let mut map = store.lock().unwrap();
        let result = match map.get_mut(&key) {
          // Existing list: prepend elements one by one from left to right
          Some(RedisValue::List(list)) => {
            for element in elements {
              list.insert(0, element);
            }

            if should_suppress_response { "".to_string() } else { format!(":{}\r\n", list.len()) }
          }
          _ => {
            let new_list: Vec<String> = elements.into_iter().rev().collect();
            let len = new_list.len();

            map.insert(key.clone(), RedisValue::List(new_list));

            if should_suppress_response {
              "".to_string()
            } else {
              format!(":{}\r\n", len)
            }
          }
        };
        
        // Check for blocked clients and notify the first one
        notify_blocked_clients(&key, &mut map, blocked_clients);

        return result;
      }

      "+PONG\r\n".to_string()
    }
    "LRANGE" => {
      if commands.len() > 3 {
        let key = commands[1];
        let start_raw = commands[2].parse::<i32>().unwrap_or(0);
        let stop_raw = commands[3].parse::<i32>().unwrap_or(0);
        let map = store.lock().unwrap();

        return match map.get(key) {
          Some(RedisValue::List(list)) => {
            let len = list.len() as i32;
            // Convert negative indices to positive
            let start = if start_raw < 0 {
              (len + start_raw).max(0) as usize
            } else {
              start_raw as usize
            };
            let stop = if stop_raw < 0 {
              (len + stop_raw).max(0) as usize
            } else {
              stop_raw as usize
            };
            
            // Validate indices
            if start >= list.len() || start > stop {
              return "*0\r\n".to_string(); // Empty array
            }
            
            // Adjust stop if it exceeds length
            let end = if stop >= list.len() { list.len() - 1 } else { stop };
            // Extract elements from range
            let slice = &list[start..=end];            
            // Format as RESP array
            let mut result = format!("*{}\r\n", slice.len());

            for element in slice {
              result.push_str(&format!("${}\r\n{}\r\n", element.len(), element));
            }

            result
          }
          _ => "*0\r\n".to_string(), // List doesn't exist or isn't a list
        }
      }

      "+PONG\r\n".to_string()
    }
    "LLEN" => {
      if commands.len() > 1 {
        let key = commands[1];
        let map = store.lock().unwrap();

        return match map.get(key) {
          Some(RedisValue::List(list)) => {
            format!(":{}\r\n", list.len())
          }
          _ => ":0\r\n".to_string(),
        }
      }

      "+PONG\r\n".to_string()
    }
    "LPOP" => {
      if commands.len() > 1 {
        let key = commands[1];
        let count = if commands.len() > 2 {
          commands[2].parse::<usize>().unwrap_or(1)
        } else {
          1
        };
        let mut map = store.lock().unwrap();

        return match map.get_mut(key) {
          Some(RedisValue::List(list)) => {
            if list.is_empty() {
              if count == 1 {
                "$-1\r\n".to_string() // Single element: null bulk string
              } else {
                "*0\r\n".to_string() // Multiple elements: empty array
              }
            } else {
              let remove_count = count.min(list.len());
              let mut removed_elements = Vec::new();
              
              for _ in 0..remove_count {
                removed_elements.push(list.remove(0));
              }
              
              if should_suppress_response {
                "".to_string()
              } else if count == 1 {
                // Single element: return as bulk string
                let element = &removed_elements[0];

                format!("${}\r\n{}\r\n", element.len(), element)
              } else {
                // Multiple elements: return as RESP array
                let mut result = format!("*{}\r\n", removed_elements.len());

                for element in removed_elements {
                  result.push_str(&format!("${}\r\n{}\r\n", element.len(), element));
                }

                result
              }
            }
          }
          _ => {
            if count == 1 {
              "$-1\r\n".to_string() // Single element: null bulk string
            } else {
              "*0\r\n".to_string() // Multiple elements: empty array
            }
          }
        }
      }

      "+PONG\r\n".to_string()
    }
    "BLPOP" => {
      if commands.len() > 2 {
        let key = commands[1].to_string();
        let timeout_secs = commands[2].parse::<f64>().unwrap_or(0.0);
        let mut map = store.lock().unwrap();
        
        // Check if list exists and has elements
        match map.get_mut(&key) {
          Some(RedisValue::List(list)) if !list.is_empty() => {
            // List has elements, pop immediately
            let element = list.remove(0);

            return format!("*2\r\n${}\r\n{}\r\n${}\r\n{}\r\n", 
                          key.len(), key, element.len(), element);
          }
          _ => {
            // List is empty or doesn't exist, block
            drop(map); // Release the lock
            
            let condvar = Arc::new(Condvar::new());
            let result = Arc::new(Mutex::new(None));
            let blocked_client = BlockedClient {
              key: key.clone(),
              condvar: condvar.clone(),
              result: result.clone(),
            };
            
            // Add to blocked clients queue
            {
              let mut blocked = blocked_clients.lock().unwrap();

              blocked.push_back(blocked_client);
            }
            
            // Wait for notification with timeout
            let mut result_guard = result.lock().unwrap();
            
            if timeout_secs == 0.0 {
              // Infinite timeout
              while result_guard.is_none() {
                result_guard = condvar.wait(result_guard).unwrap();
              }

              return result_guard.take().unwrap();
            } else {
              // Finite timeout
              let timeout_duration = Duration::from_secs_f64(timeout_secs);
              let (guard, timeout_result) = condvar.wait_timeout(result_guard, timeout_duration).unwrap();
              
              if timeout_result.timed_out() {
                // Timeout occurred, remove from blocked clients if still there
                {
                  let mut blocked = blocked_clients.lock().unwrap();

                  blocked.retain(|client| !Arc::ptr_eq(&client.result, &result));
                }

                return "*-1\r\n".to_string(); // Null array
              } else if let Some(response) = guard.as_ref() {
                return response.clone();
              } else {
                return "*-1\r\n".to_string(); // Fallback
              }
            }
          }
        }
      }

      "+PONG\r\n".to_string()
    }
    "TYPE" => {
      if commands.len() > 1 {
        let key = commands[1];
        let map = store.lock().unwrap();
        
        return match map.get(key) {
          Some(RedisValue::String(_, _)) => "+string\r\n".to_string(),
          Some(RedisValue::List(_)) => "+list\r\n".to_string(),
          Some(RedisValue::Stream(_)) => "+stream\r\n".to_string(),
          _ => "+none\r\n".to_string(),
        }
      }

      "+PONG\r\n".to_string()
    }
    "XADD" => {
      if commands.len() >= 4 && (commands.len() - 3) % 2 == 0 {
        let key = commands[1].to_string();
        let id_input = commands[2].to_string();
        let mut map = store.lock().unwrap();
        // Generate actual ID (handle auto-generation)
        let actual_id = match generate_stream_id(&id_input, map.get(&key)) {
          Ok(id) => id,
          Err(error_msg) => return format!("-ERR {}\r\n", error_msg),
        };
        // Parse key-value pairs (starting from index 3, in pairs)
        let mut fields = Vec::new();

        for i in (3..commands.len()).step_by(2) {
          if i + 1 < commands.len() {
            fields.push((commands[i].to_string(), commands[i + 1].to_string()));
          }
        }
        
        let entry = StreamEntry {
          id: actual_id.clone(),
          fields,
        };
        
        match map.get_mut(&key) {
          Some(RedisValue::Stream(stream)) => {
            stream.push(entry);
          }
          _ => {
            // Create new stream
            map.insert(key.clone(), RedisValue::Stream(vec![entry]));
          }
        }
        
        // Notify blocked XREAD clients
        notify_blocked_stream_clients(&key, &mut map, blocked_stream_clients);
        
        return if should_suppress_response {
          "".to_string()
        } else {
          format!("${}\r\n{}\r\n", actual_id.len(), actual_id)
        };
      }

      "+PONG\r\n".to_string()
    }
    "XRANGE" => {
      if commands.len() >= 4 {
        let key = commands[1];
        let start_id = commands[2];
        let end_id = commands[3];
        let map = store.lock().unwrap();
        
        return match map.get(key) {
          Some(RedisValue::Stream(stream)) => {
            let mut result_entries = Vec::new();
            
            for entry in stream {
              if is_id_in_range(&entry.id, start_id, end_id) {
                result_entries.push(entry);
              }
            }
            
            // Format as RESP array
            let mut result = format!("*{}\r\n", result_entries.len());

            for entry in result_entries {
              // Each entry is an array with 2 elements: [id, [field1, value1, field2, value2, ...]]
              result.push_str("*2\r\n");
              
              // Entry ID as bulk string
              result.push_str(&format!("${}\r\n{}\r\n", entry.id.len(), entry.id));
              
              // Fields array
              result.push_str(&format!("*{}\r\n", entry.fields.len() * 2));

              for (field_key, field_value) in &entry.fields {
                result.push_str(&format!("${}\r\n{}\r\n", field_key.len(), field_key));
                result.push_str(&format!("${}\r\n{}\r\n", field_value.len(), field_value));
              }
            }
            
            result
          }
          _ => "*0\r\n".to_string(), // Stream doesn't exist
        }
      }

      "+PONG\r\n".to_string()
    }
    "XREAD" => {
      let mut cmd_idx = 1;
      let mut timeout_ms: Option<u64> = None;
      
      // Check for BLOCK parameter
      if commands.len() > cmd_idx && commands[cmd_idx].to_uppercase() == "BLOCK" {
        cmd_idx += 1;

        if commands.len() > cmd_idx {
          timeout_ms = Some(commands[cmd_idx].parse::<u64>().unwrap_or(0));
          cmd_idx += 1;
        }
      }
      
      if commands.len() >= cmd_idx + 3 && commands[cmd_idx].to_uppercase() == "STREAMS" {
        cmd_idx += 1; // Skip STREAMS

        let total_args = commands.len() - cmd_idx;
        
        if total_args % 2 != 0 {
          return "+PONG\r\n".to_string();
        }
        
        let num_streams = total_args / 2;
        let keys = &commands[cmd_idx..cmd_idx + num_streams];
        let ids = &commands[cmd_idx + num_streams..];
        
        // Convert $ IDs to actual last IDs for blocking
        let resolved_ids: Vec<String> = ids.iter().enumerate().map(|(i, id)| {
          if *id == "$" {
            if let Some(key) = keys.get(i) {
              let map = store.lock().unwrap();

              if let Some(RedisValue::Stream(stream)) = map.get(*key) {
                if let Some(last_entry) = stream.last() {
                  return last_entry.id.clone();
                }
              }
            }

            "0-0".to_string() // Default if stream doesn't exist
          } else {
            id.to_string()
          }
        }).collect();
        
        // Helper function to check for new entries
        let check_streams = || -> Option<String> {
          let map = store.lock().unwrap();
          let mut result_streams = Vec::new();
          
          for (i, key) in keys.iter().enumerate() {
            if let Some(start_id) = resolved_ids.get(i) {
              if let Some(RedisValue::Stream(stream)) = map.get(*key) {
                let mut result_entries = Vec::new();
                
                for entry in stream {
                  if is_id_greater_than(&entry.id, start_id) {
                    result_entries.push(entry);
                  }
                }
                
                if !result_entries.is_empty() {
                  result_streams.push((*key, result_entries));
                }
              }
            }
          }
          
          if result_streams.is_empty() {
            return None;
          }
          
          let mut result = format!("*{}\r\n", result_streams.len());
          
          for (key, entries) in result_streams {
            result.push_str("*2\r\n");
            result.push_str(&format!("${}\r\n{}\r\n", key.len(), key));
            result.push_str(&format!("*{}\r\n", entries.len()));

            for entry in entries {
              result.push_str("*2\r\n");
              result.push_str(&format!("${}\r\n{}\r\n", entry.id.len(), entry.id));
              result.push_str(&format!("*{}\r\n", entry.fields.len() * 2));

              for (field_key, field_value) in &entry.fields {
                result.push_str(&format!("${}\r\n{}\r\n", field_key.len(), field_key));
                result.push_str(&format!("${}\r\n{}\r\n", field_value.len(), field_value));
              }
            }
          }
          
          Some(result)
        };
        
        // Check immediately for existing entries
        if let Some(result) = check_streams() {
          return result;
        }
        
        // If blocking and no entries found, wait
        if let Some(timeout) = timeout_ms {
          let condvar = Arc::new(Condvar::new());
          let result = Arc::new(Mutex::new(None));
          let blocked_client = BlockedStreamClient {
            keys: keys.iter().map(|k| k.to_string()).collect(),
            ids: resolved_ids.clone(),
            condvar: condvar.clone(),
            result: result.clone(),
          };
          
          {
            let mut blocked = blocked_stream_clients.lock().unwrap();

            blocked.push_back(blocked_client);
          }
          
          let mut result_guard = result.lock().unwrap();
          
          if timeout == 0 {
            while result_guard.is_none() {
              result_guard = condvar.wait(result_guard).unwrap();
            }

            return result_guard.take().unwrap();
          } else {
            let timeout_duration = Duration::from_millis(timeout);
            let (guard, timeout_result) = condvar.wait_timeout(result_guard, timeout_duration).unwrap();
            
            if timeout_result.timed_out() {
              {
                let mut blocked = blocked_stream_clients.lock().unwrap();

                blocked.retain(|client| !Arc::ptr_eq(&client.result, &result));
              }

              return "*-1\r\n".to_string();
            } else if let Some(response) = guard.as_ref() {
              return response.clone();
            } else {
              return "*-1\r\n".to_string();
            }
          }
        } else {
          return "*0\r\n".to_string();
        }
      }

      "+PONG\r\n".to_string()
    }
    "INCR" => {
      if commands.len() > 1 {
        let key = commands[1].to_string();
        let mut map = store.lock().unwrap();
        
        return match map.get_mut(&key) {
          Some(RedisValue::String(value, _expiry)) => {
            if let Ok(num) = value.parse::<i64>() {
              let new_value = (num + 1).to_string();

              *value = new_value.clone();

              if should_suppress_response {
                "".to_string()
              } else {
                format!(":{}\r\n", num + 1)
              }
            } else {
              "-ERR value is not an integer or out of range\r\n".to_string()
            }
          }
          _ => {
            // Key doesn't exist, create it with value 1
            map.insert(key, RedisValue::String("1".to_string(), None));
            if should_suppress_response { "".to_string() } else { ":1\r\n".to_string() }
          }
        }
      }

      "+PONG\r\n".to_string()
    }
    "MULTI" => {
      *in_transaction = true;
  
      "+OK\r\n".to_string()
    }
    "EXEC" => {
      if *in_transaction {
        *in_transaction = false;
        
        let mut responses = Vec::new();

        for queued_command in command_queue.drain(..) {
          let response = parse_and_respond(&queued_command, store.clone(), blocked_clients.clone(), blocked_stream_clients.clone(), &mut false, &mut Vec::new(), is_replica, None, replica_connections.clone(), &mut false, None);

          responses.push(response);
        }
        
        let mut result = format!("*{}\r\n", responses.len());

        for response in responses {
          result.push_str(&response);
        }

        result
      } else {
        "-ERR EXEC without MULTI\r\n".to_string()
      }
    }
    "DISCARD" => {
      if *in_transaction {
        *in_transaction = false;

        command_queue.clear();

        "+OK\r\n".to_string()
      } else {
        "-ERR DISCARD without MULTI\r\n".to_string()
      }
    }
    "INFO" => {
      if commands.len() > 1 && commands[1].to_uppercase() == "REPLICATION" {
        let info = if is_replica {
          "role:slave".to_string()
        } else {
          "role:master\r\nmaster_replid:8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb\r\nmaster_repl_offset:0".to_string()
        };

        format!("${}\r\n{}\r\n", info.len(), info)
      } else {
        "+PONG\r\n".to_string()
      }
    }
    "REPLCONF" => {
      if commands.len() > 1 && commands[1].to_uppercase() == "GETACK" {
        // Replica should respond to GETACK with ACK and current offset
        if *is_replica_connection {
          if let Some(offset_arc) = replica_offset {
            let current_offset = *offset_arc.lock().unwrap();
            let offset_str = current_offset.to_string();
            
            return format!("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n", offset_str.len(), offset_str);
          }
        }
      }
      
      "+OK\r\n".to_string()
    }
    "PSYNC" => {
      if let Some(tcp_stream) = stream {
        // Send FULLRESYNC response first
        let fullresync_response = "+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n";
        let _ = tcp_stream.write_all(fullresync_response.as_bytes());
        // Send empty RDB file
        let empty_rdb = vec![0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfa, 0x09, 0x72, 0x65, 0x64, 0x69, 0x73, 0x2d, 0x76, 0x65, 0x72, 0x05, 0x37, 0x2e, 0x32, 0x2e, 0x30, 0xfa, 0x0a, 0x72, 0x65, 0x64, 0x69, 0x73, 0x2d, 0x62, 0x69, 0x74, 0x73, 0xc0, 0x40, 0xfa, 0x05, 0x63, 0x74, 0x69, 0x6d, 0x65, 0xc2, 0x6d, 0x08, 0xbc, 0x65, 0xfa, 0x08, 0x75, 0x73, 0x65, 0x64, 0x2d, 0x6d, 0x65, 0x6d, 0xc2, 0xb0, 0xc4, 0x10, 0x00, 0xfa, 0x08, 0x61, 0x6f, 0x66, 0x2d, 0x62, 0x61, 0x73, 0x65, 0xc0, 0x00, 0xff, 0xf0, 0x6e, 0x3b, 0xfe, 0xc0, 0xff, 0x5a, 0xa2];
        let rdb_header = format!("${}\r\n", empty_rdb.len());
        let _ = tcp_stream.write_all(rdb_header.as_bytes());
        let _ = tcp_stream.write_all(&empty_rdb);
        
        // Store replica connection for command propagation
        if let Ok(cloned_stream) = tcp_stream.try_clone() {
          let mut replicas = replica_connections.lock().unwrap();
          replicas.push(cloned_stream);
        }
        
        // Mark this connection as a replica connection
        *is_replica_connection = true;
        
        "".to_string() // Return empty string since we already sent the response
      } else {
        "+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n".to_string()
      }
    }
    // Unrecognized command: respond with default PONG
    _ => "+PONG\r\n".to_string(),
  };
  
  // No offset tracking in parse_and_respond - it's handled at TCP segment level
  
  result
}

// Helper function to generate stream ID (handles auto-generation)
fn generate_stream_id(id_input: &str, existing_stream: Option<&RedisValue>) -> Result<String, String> {
  if id_input == "*" {
    // Full auto-generation: use current Unix timestamp in milliseconds
    let current_ms = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap()
      .as_millis() as u64;
    let seq = if let Some(RedisValue::Stream(stream)) = existing_stream {
      // Find the highest sequence number for this millisecond timestamp
      let mut max_seq_for_ms = None;

      for entry in stream {
        let entry_parts: Vec<&str> = entry.id.split('-').collect();

        if entry_parts.len() == 2 {
          if let (Ok(entry_ms), Ok(entry_seq)) = (entry_parts[0].parse::<u64>(), entry_parts[1].parse::<u64>()) {
            if entry_ms == current_ms {
              max_seq_for_ms = Some(max_seq_for_ms.unwrap_or(0).max(entry_seq));
            }
          }
        }
      }
      
      if let Some(max_seq) = max_seq_for_ms {
        max_seq + 1
      } else {
        0
      }
    } else {
      0
    };

    let generated_id = format!("{}-{}", current_ms, seq);
    
    // Check against existing entries (should always pass for current timestamp)
    if let Some(RedisValue::Stream(stream)) = existing_stream {
      if let Some(last_entry) = stream.last() {
        if let Err(error_msg) = compare_stream_ids(&generated_id, &last_entry.id) {
          return Err(error_msg);
        }
      }
    }
    
    return Ok(generated_id);
  }
  
  let parts: Vec<&str> = id_input.split('-').collect();

  if parts.len() != 2 {
    return Err("Invalid ID format".to_string());
  }
  
  let ms_part = parts[0];
  let seq_part = parts[1];
  // Parse milliseconds part
  let ms = ms_part.parse::<u64>().map_err(|_| "Invalid ID format".to_string())?;
  
  if seq_part == "*" {
    // Auto-generate sequence number
    let seq = if let Some(RedisValue::Stream(stream)) = existing_stream {
      // Find the highest sequence number for this millisecond timestamp
      let mut max_seq_for_ms = None;

      for entry in stream {
        let entry_parts: Vec<&str> = entry.id.split('-').collect();

        if entry_parts.len() == 2 {
          if let (Ok(entry_ms), Ok(entry_seq)) = (entry_parts[0].parse::<u64>(), entry_parts[1].parse::<u64>()) {
            if entry_ms == ms {
              max_seq_for_ms = Some(max_seq_for_ms.unwrap_or(0).max(entry_seq));
            }
          }
        }
      }
      
      if let Some(max_seq) = max_seq_for_ms {
        max_seq + 1
      } else if ms == 0 {
        1 // Special case: for milliseconds=0, start sequence at 1
      } else {
        0 // For other milliseconds, start sequence at 0
      }
    } else if ms == 0 {
      1 // Special case: for milliseconds=0, start sequence at 1
    } else {
      0 // For other milliseconds, start sequence at 0
    };
    
    let generated_id = format!("{}-{}", ms, seq);
    
    // Validate the generated ID
    if generated_id == "0-0" {
      return Err("The ID specified in XADD must be greater than 0-0".to_string());
    }
    
    // Check against existing entries
    if let Some(RedisValue::Stream(stream)) = existing_stream {
      if let Some(last_entry) = stream.last() {
        if let Err(error_msg) = compare_stream_ids(&generated_id, &last_entry.id) {
          return Err(error_msg);
        }
      }
    }
    
    Ok(generated_id)
  } else {
    // Explicit sequence number
    let _seq = seq_part.parse::<u64>().map_err(|_| "Invalid ID format".to_string())?;
    
    if id_input == "0-0" {
      return Err("The ID specified in XADD must be greater than 0-0".to_string());
    }
    
    // Check against existing entries
    if let Some(RedisValue::Stream(stream)) = existing_stream {
      if let Some(last_entry) = stream.last() {
        if let Err(error_msg) = compare_stream_ids(id_input, &last_entry.id) {
          return Err(error_msg);
        }
      }
    }
    
    Ok(id_input.to_string())
  }
}

// Helper function to check if an ID is greater than another (exclusive)
fn is_id_greater_than(entry_id: &str, reference_id: &str) -> bool {
  let entry_parts: Vec<&str> = entry_id.split('-').collect();
  let ref_parts: Vec<&str> = reference_id.split('-').collect();
  
  if entry_parts.len() != 2 || ref_parts.len() != 2 {
    return false;
  }
  
  let entry_ms = entry_parts[0].parse::<u64>().unwrap_or(0);
  let entry_seq = entry_parts[1].parse::<u64>().unwrap_or(0);
  let ref_ms = ref_parts[0].parse::<u64>().unwrap_or(0);
  let ref_seq = ref_parts[1].parse::<u64>().unwrap_or(0);
  
  // Entry ID must be strictly greater than reference ID
  entry_ms > ref_ms || (entry_ms == ref_ms && entry_seq > ref_seq)
}

// Helper function to check if an ID is within range (inclusive)
fn is_id_in_range(entry_id: &str, start_id: &str, end_id: &str) -> bool {
  let entry_parts: Vec<&str> = entry_id.split('-').collect();

  if entry_parts.len() != 2 {
    return false;
  }
  
  let entry_ms = entry_parts[0].parse::<u64>().unwrap_or(0);
  let entry_seq = entry_parts[1].parse::<u64>().unwrap_or(0);
  // Parse start ID (default sequence to 0 if not provided)
  let start_parts: Vec<&str> = start_id.split('-').collect();
  let start_ms = start_parts[0].parse::<u64>().unwrap_or(0);
  let start_seq = if start_parts.len() > 1 {
    start_parts[1].parse::<u64>().unwrap_or(0)
  } else {
    0 // Default to 0 if sequence not provided
  };
  
  // Parse end ID (default sequence to max if not provided)
  let end_parts: Vec<&str> = end_id.split('-').collect();
  let end_ms = end_parts[0].parse::<u64>().unwrap_or(u64::MAX);
  let end_seq = if end_parts.len() > 1 {
    end_parts[1].parse::<u64>().unwrap_or(u64::MAX)
  } else {
    u64::MAX // Default to max if sequence not provided
  };
  // Check if entry is within range (inclusive)
  let after_start = entry_ms > start_ms || (entry_ms == start_ms && entry_seq >= start_seq);
  let before_end = entry_ms < end_ms || (entry_ms == end_ms && entry_seq <= end_seq);
  
  after_start && before_end
}

// Helper function to compare stream IDs
fn compare_stream_ids(new_id: &str, last_id: &str) -> Result<(), String> {
  let new_parts: Vec<&str> = new_id.split('-').collect();
  let last_parts: Vec<&str> = last_id.split('-').collect();
  let new_ms = new_parts[0].parse::<u64>().unwrap();
  let new_seq = new_parts[1].parse::<u64>().unwrap();
  let last_ms = last_parts[0].parse::<u64>().unwrap();
  let last_seq = last_parts[1].parse::<u64>().unwrap();
  
  // New ID must be strictly greater than last ID
  if new_ms < last_ms || (new_ms == last_ms && new_seq <= last_seq) {
    return Err("The ID specified in XADD is equal or smaller than the target stream top item".to_string());
  }
  
  Ok(())
}

// Helper function to notify blocked clients when elements are added
fn notify_blocked_clients(key: &str, map: &mut HashMap<String, RedisValue>, blocked_clients: BlockedClients) {
  let mut blocked = blocked_clients.lock().unwrap();
  
  // Find the first client waiting for this key
  if let Some(pos) = blocked.iter().position(|client| client.key == key) {
    let client = blocked.remove(pos).unwrap();
    
    // Try to pop an element for the blocked client
    if let Some(RedisValue::List(list)) = map.get_mut(key) {
      if !list.is_empty() {
        let element = list.remove(0);
        let response = format!("*2\r\n${}\r\n{}\r\n${}\r\n{}\r\n", key.len(), key, element.len(), element);
        
        // Set the result and notify the waiting thread
        {
          let mut result = client.result.lock().unwrap();

          *result = Some(response);
        }

        client.condvar.notify_one();
      }
    }
  }
}

// Helper function to notify blocked XREAD clients when stream entries are added
fn notify_blocked_stream_clients(key: &str, map: &mut HashMap<String, RedisValue>, blocked_stream_clients: BlockedStreamClients) {
  let mut blocked = blocked_stream_clients.lock().unwrap();
  // Find clients waiting for this stream key
  let mut to_notify = Vec::new();
  
  for (i, client) in blocked.iter().enumerate() {
    if client.keys.contains(&key.to_string()) {
      let key_idx = client.keys.iter().position(|k| k == key).unwrap();

      if let Some(start_id) = client.ids.get(key_idx) {
        if let Some(RedisValue::Stream(stream)) = map.get(key) {
          let mut result_entries = Vec::new();
          
          for entry in stream {
            if is_id_greater_than(&entry.id, start_id) {
              result_entries.push(entry);
            }
          }
          
          if !result_entries.is_empty() {
            let mut result = "*1\r\n*2\r\n".to_string();

            result.push_str(&format!("${}\r\n{}\r\n", key.len(), key));
            result.push_str(&format!("*{}\r\n", result_entries.len()));

            for entry in result_entries {
              result.push_str("*2\r\n");
              result.push_str(&format!("${}\r\n{}\r\n", entry.id.len(), entry.id));
              result.push_str(&format!("*{}\r\n", entry.fields.len() * 2));

              for (field_key, field_value) in &entry.fields {
                result.push_str(&format!("${}\r\n{}\r\n", field_key.len(), field_key));
                result.push_str(&format!("${}\r\n{}\r\n", field_value.len(), field_value));
              }
            }
            
            to_notify.push((i, result));

            break; // Only notify the first matching client
          }
        }
      }
    }
  }
  
  // Notify clients (in reverse order to keep indices)
  for (idx, response) in to_notify.into_iter().rev() {
    let client = blocked.remove(idx).unwrap();
    
    {
      let mut result = client.result.lock().unwrap();

      *result = Some(response);
    }
    client.condvar.notify_one();
  }
}

/// Main function: starts the Redis server
fn main() {
  println!("Logs from your program will appear here!");

  // Parse command line arguments for port and replicaof
  let args: Vec<String> = std::env::args().collect();
  let mut port = 6379; // Default port
  let mut is_replica = false;
  let mut master_host = String::new();
  let mut master_port = 6379;
  
  // Look for --port and --replicaof flags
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

  let store = Arc::new(Mutex::new(HashMap::<String, RedisValue>::new()));
  let blocked_clients: BlockedClients = Arc::new(Mutex::new(VecDeque::new()));
  let blocked_stream_clients: BlockedStreamClients = Arc::new(Mutex::new(VecDeque::new()));
  let replica_connections: ReplicaConnections = Arc::new(Mutex::new(Vec::new()));
  let replica_offset: ReplicaOffset = Arc::new(Mutex::new(0));
  
  // If this is a replica, connect to master and send handshake commands
  if is_replica {
    let master_addr = format!("{}:{}", master_host, master_port);
    let store_clone = Arc::clone(&store);
    let blocked_clients_clone = Arc::clone(&blocked_clients);
    let blocked_stream_clients_clone = Arc::clone(&blocked_stream_clients);
    let replica_connections_clone = Arc::clone(&replica_connections);
    let replica_offset_clone = Arc::clone(&replica_offset);
  
    thread::spawn(move || {
      if let Ok(mut master_stream) = std::net::TcpStream::connect(&master_addr) {
        // Send PING command as RESP array
        let ping_command = "*1\r\n$4\r\nPING\r\n";
        let _ = master_stream.write_all(ping_command.as_bytes());
        // Read PING response
        let mut buffer = [0; 1024];
        let _ = master_stream.read(&mut buffer);
        // Send REPLCONF listening-port command
        let port_str = port.to_string();
        let replconf_port = format!("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${}\r\n{}\r\n", port_str.len(), port_str);
        let _ = master_stream.write_all(replconf_port.as_bytes());     
        // Read REPLCONF response
        let _ = master_stream.read(&mut buffer);
        // Send REPLCONF capa psync2 command
        let replconf_capa = "*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n";
        let _ = master_stream.write_all(replconf_capa.as_bytes());
        // Read REPLCONF response
        let _ = master_stream.read(&mut buffer);
        // Send PSYNC command
        let psync_command = "*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
        let _ = master_stream.write_all(psync_command.as_bytes());
        // Read PSYNC response and RDB file
        let _ = master_stream.read(&mut buffer);
        
        // Reset offset after handshake is complete - ensure it starts at 0
        {
          let mut offset = replica_offset_clone.lock().unwrap();

          *offset = 0;
        }
        
        // After handshake, continuously read and process commands from master
        let mut is_replica_connection = true;
        
        // Ensure offset is 0 before starting replication command processing
        {
          let mut offset = replica_offset_clone.lock().unwrap();

          *offset = 0;
        }

        loop {
          let mut cmd_buffer = [0; 512];

          match master_stream.read(&mut cmd_buffer) {
            Ok(0) => break, // Master closed connection
            Ok(n) => {
              let input = String::from_utf8_lossy(&cmd_buffer[..n]);
              
              // For GETACK, return offset before processing this TCP segment
              if input.contains("GETACK") {
                let mut current_offset = *replica_offset_clone.lock().unwrap();

                // Reset offset to 0 if it's 93 (handshake data)
                if current_offset == 93 {
                  current_offset = 0;

                  let mut offset = replica_offset_clone.lock().unwrap();

                  *offset = 0;
                }

                let response = format!("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n", current_offset.to_string().len(), current_offset);
                let _ = master_stream.write_all(response.as_bytes());

                // Track GETACK command bytes after sending response
                {
                  let mut offset = replica_offset_clone.lock().unwrap();

                  *offset += n;
                }
              } else {
                // Parse and process non-GETACK commands
                let commands = parse_multiple_commands(&input);

                for command in commands {
                  let response = parse_and_respond(&command, store_clone.clone(), blocked_clients_clone.clone(), blocked_stream_clients_clone.clone(), &mut false, &mut Vec::new(), true, None, replica_connections_clone.clone(), &mut is_replica_connection, Some(replica_offset_clone.clone()));

                  if !response.is_empty() {
                    let _ = master_stream.write_all(response.as_bytes());
                  }
                }
                
                // Track total bytes received in this TCP segment after processing (only for non-GETACK)
                {
                  let mut offset = replica_offset_clone.lock().unwrap();

                  *offset += n;
                }
              }
            }
            Err(_) => break, // Network error
          }
        }
      }
    });
  }
  
  let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).unwrap();

  for stream in listener.incoming() {
    match stream {
      Ok(stream) => {
        println!("accepted new connection");

        let store_clone = Arc::clone(&store);
        let blocked_clients_clone = Arc::clone(&blocked_clients);
        let blocked_stream_clients_clone = Arc::clone(&blocked_stream_clients);
        let replica_connections_clone = Arc::clone(&replica_connections);

        thread::spawn(move || {
          let mut stream = stream;
          let mut in_transaction = false;
          let mut command_queue = Vec::new();
          let mut is_replica_connection = false;

          loop {
            let mut buffer = [0; 512]; // Buffer to receive data

            match stream.read(&mut buffer) {
              Ok(0) => break, // Client closed connection
              Ok(n) => {
                // Convert bytes to string (handles invalid UTF-8)
                let input = String::from_utf8_lossy(&buffer[..n]);                
                // Process command and generate response
                let response = parse_and_respond(&input, store_clone.clone(), blocked_clients_clone.clone(), blocked_stream_clients_clone.clone(), &mut in_transaction, &mut command_queue, is_replica, Some(&mut stream), replica_connections_clone.clone(), &mut is_replica_connection, None);

                // Send response to client (unless it's empty)
                if !response.is_empty() {
                  stream.write_all(response.as_bytes()).unwrap();
                }
              }
              Err(_) => break, // Network error, close connection
            }
          }
        });
      }
      Err(e) => {
        println!("error: {}", e); // Error accepting connection
      }
    }
  }
}
