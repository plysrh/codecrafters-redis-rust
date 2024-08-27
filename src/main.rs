//! A Redis clone implementation in Rust
//! 
//! This is a toy Redis server that supports basic commands like PING, SET, GET,
//! list operations, sorted sets, and geospatial commands.

mod commands;
mod geo;
mod server;
mod types;
mod utils;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use types::{Lists, ReplicationOffset, SortedSets, Store, Streams};
use server::{connect_to_master, start_server};

/// Main entry point for the Redis server
/// 
/// Parses command line arguments to determine server configuration,
/// initializes data stores, and starts the server.
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  println!("Logs from your program will appear here!");
  
  let (port, is_replica, master_host, master_port) = parse_args();
  // Initialize data stores
  let store: Store = Arc::new(Mutex::new(HashMap::new()));
  let lists: Lists = Arc::new(Mutex::new(HashMap::new()));
  let streams: Streams = Arc::new(Mutex::new(HashMap::new()));
  let sorted_sets: SortedSets = Arc::new(Mutex::new(HashMap::new()));
  let repl_offset: ReplicationOffset = Arc::new(Mutex::new(0));
  
  // Connect to master if this is a replica
  if is_replica {
    let repl_offset_clone = repl_offset.clone();
    tokio::spawn(async move {
      connect_to_master(master_host, master_port, port, repl_offset_clone).await;
    });
  }
  
  // Start the server
  start_server(port, store, lists, streams, sorted_sets, repl_offset).await
}

/// Parses command line arguments for server configuration
/// 
/// # Returns
/// A tuple containing (port, is_replica, master_host, master_port)
fn parse_args() -> (u16, bool, String, u16) {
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
  
  (port, is_replica, master_host, master_port)
}
