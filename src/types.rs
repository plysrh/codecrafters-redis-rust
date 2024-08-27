use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Represents a stored value with optional expiration time
#[derive(Clone)]
pub struct StoreEntry {
  pub value: String,
  pub expiry: Option<u64>,
}

/// Represents an entry in a Redis stream
#[derive(Clone)]
pub struct StreamEntry {
  pub id: String,
  pub fields: HashMap<String, String>,
}

/// Represents an entry in a Redis sorted set
#[derive(Clone)]
pub struct SortedSetEntry {
  pub member: String,
  pub score: f64,
}

/// Thread-safe key-value store for string values
pub type Store = Arc<Mutex<HashMap<String, StoreEntry>>>;

/// Thread-safe storage for Redis lists
pub type Lists = Arc<Mutex<HashMap<String, Vec<String>>>>;

/// Thread-safe storage for Redis streams
pub type Streams = Arc<Mutex<HashMap<String, Vec<StreamEntry>>>>;

/// Thread-safe storage for Redis sorted sets
pub type SortedSets = Arc<Mutex<HashMap<String, Vec<SortedSetEntry>>>>;

/// Thread-safe counter for replication offset
pub type ReplicationOffset = Arc<Mutex<usize>>;