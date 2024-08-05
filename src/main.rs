#![allow(unused_imports)]
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
enum RedisValue {
  String(String, Option<u64>),
  List(Vec<String>),
}

fn parse_and_respond(input: &str, store: Arc<Mutex<HashMap<String, RedisValue>>>) -> String {
  let lines: Vec<&str> = input.split("\r\n").collect();

  if lines.len() < 3 {
    return "+PONG\r\n".to_string();
  }

  // Parse RESP array format: *2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n
  let mut i = 0;
  let mut commands = Vec::new();

  while i < lines.len() {
    if lines[i].starts_with('$') && i + 1 < lines.len() {
      commands.push(lines[i + 1]);

      i += 2;
    } else {
      i += 1;
    }
  }

  if commands.is_empty() {
    return "+PONG\r\n".to_string();
  }

  match commands[0].to_uppercase().as_str() {
    "PING" => "+PONG\r\n".to_string(),
    "ECHO" => {
      if commands.len() > 1 {
        let arg = commands[1];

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

        if commands.len() > 4 && commands[3].to_uppercase() == "PX" {
          if let Ok(ms) = commands[4].parse::<u64>() {
            let now = SystemTime::now()
              .duration_since(UNIX_EPOCH)
              .unwrap()
              .as_millis() as u64;

            expiry = Some(now + ms);
          }
        }

        let mut map = store.lock().unwrap();

        map.insert(key, RedisValue::String(value, expiry));

        return "+OK\r\n".to_string()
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

                return "$-1\r\n".to_string();
              }
            }

            format!("${}\r\n{}\r\n", value.len(), value)
          }
          Some(RedisValue::List(_)) => "$-1\r\n".to_string(),
          None => "$-1\r\n".to_string(),
        }
      }

       "+PONG\r\n".to_string()
    }
    "RPUSH" => {
      if commands.len() > 2 {
        let key = commands[1].to_string();
        let elements: Vec<String> = commands[2..].iter().map(|s| s.to_string()).collect();
        let mut map = store.lock().unwrap();

        return match map.get_mut(&key) {
          Some(RedisValue::List(list)) => {
            list.extend(elements);
            format!(":{}\r\n", list.len())
          }
          _ => {
            let new_list = elements;
            let len = new_list.len();

            map.insert(key, RedisValue::List(new_list));
            format!(":{}\r\n", len)
          }
        }
      }

      "+PONG\r\n".to_string()
    }
    _ => "+PONG\r\n".to_string(),
  }
}

fn main() {
  // You can use print statements as follows for debugging, they'll be visible when running tests.
  println!("Logs from your program will appear here!");

  // Uncomment the code below to pass the first stage
  let store = Arc::new(Mutex::new(HashMap::<String, RedisValue>::new()));
  let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

  for stream in listener.incoming() {
    match stream {
      Ok(stream) => {
        println!("accepted new connection");

        let store_clone = Arc::clone(&store);

        thread::spawn(move || {
          let mut stream = stream;

          loop {
            let mut buffer = [0; 512];

            match stream.read(&mut buffer) {
              Ok(0) => break, // Connection closed
              Ok(n) => {
                let input = String::from_utf8_lossy(&buffer[..n]);
                let response = parse_and_respond(&input, store_clone.clone());

                stream.write_all(response.as_bytes()).unwrap();
              }
              Err(_) => break,
            }
          }
        });
      }
      Err(e) => {
        println!("error: {}", e);
      }
    }
  }
}
