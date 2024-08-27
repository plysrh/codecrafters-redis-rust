use crate::commands::process_command;
use crate::types::{Lists, ReplicationOffset, SortedSets, Store, Streams};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Handles a client connection and processes incoming commands
/// 
/// # Arguments
/// * `stream` - The TCP stream for the client connection
/// * `store` - Thread-safe key-value store
/// * `lists` - Thread-safe list storage
/// * `streams` - Thread-safe stream storage
/// * `sorted_sets` - Thread-safe sorted set storage
/// * `repl_offset` - Thread-safe replication offset counter
pub async fn handle_client(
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
        
        let response = process_command(&input, &store, &lists, &streams, &sorted_sets, &repl_offset).await;
        if stream.write_all(response.as_bytes()).await.is_err() {
          break;
        }
      }
      Err(_) => break,
    }
  }
}

/// Starts the Redis server and handles incoming connections
/// 
/// # Arguments
/// * `port` - Port number to bind the server to
/// * `store` - Thread-safe key-value store
/// * `lists` - Thread-safe list storage
/// * `streams` - Thread-safe stream storage
/// * `sorted_sets` - Thread-safe sorted set storage
/// * `repl_offset` - Thread-safe replication offset counter
pub async fn start_server(
  port: u16,
  store: Store,
  lists: Lists,
  streams: Streams,
  sorted_sets: SortedSets,
  repl_offset: ReplicationOffset,
) -> Result<(), Box<dyn std::error::Error>> {
  let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await?;
  
  loop {
    let (stream, _) = listener.accept().await?;
    let store_clone = store.clone();
    let lists_clone = lists.clone();
    let streams_clone = streams.clone();
    let sorted_sets_clone = sorted_sets.clone();
    let repl_offset_clone = repl_offset.clone();
    
    tokio::spawn(async move {
      handle_client(stream, store_clone, lists_clone, streams_clone, sorted_sets_clone, repl_offset_clone).await;
    });
  }
}

/// Establishes replication connection to master server
/// 
/// # Arguments
/// * `master_host` - Master server hostname
/// * `master_port` - Master server port
/// * `replica_port` - This replica's port number
/// * `repl_offset` - Thread-safe replication offset counter
pub async fn connect_to_master(
  master_host: String,
  master_port: u16,
  replica_port: u16,
  repl_offset: ReplicationOffset,
) {
  let master_addr = format!("{}:{}", master_host, master_port);
  
  if let Ok(mut stream) = TcpStream::connect(&master_addr).await {
    // Send PING
    let _ = stream.write_all(b"*1\r\n$4\r\nPING\r\n").await;
    let mut buffer = [0; 1024];
    let _ = stream.read(&mut buffer).await;
    
    // Send REPLCONF listening-port
    let port_cmd = format!("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${}\r\n{}\r\n", 
      replica_port.to_string().len(), replica_port);
    let _ = stream.write_all(port_cmd.as_bytes()).await;
    let _ = stream.read(&mut buffer).await;
    
    // Send REPLCONF capa psync2
    let _ = stream.write_all(b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n").await;
    let _ = stream.read(&mut buffer).await;
    
    // Send PSYNC
    let _ = stream.write_all(b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n").await;
    let _ = stream.read(&mut buffer).await;
    
    // Read and skip RDB file
    let mut rdb_header = [0; 10];
    let _ = stream.read(&mut rdb_header).await;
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
            let offset = *repl_offset.lock().unwrap();
            let response = format!("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{}\r\n", 
              offset.to_string().len(), offset);
            let _ = stream.write_all(response.as_bytes()).await;
          }
          *repl_offset.lock().unwrap() += n;
        }
        Err(_) => break,
      }
    }
  }
}