//! Redis Clone Library
//! 
//! A modular implementation of a Redis-like server with support for:
//! - Basic key-value operations (GET, SET, INCR)
//! - List operations (LPUSH, RPUSH, LPOP, LRANGE, LLEN)
//! - Sorted set operations (ZADD, ZRANK)
//! - Geospatial operations (GEOADD, GEOPOS, GEODIST)
//! - Replication support

pub mod commands;
pub mod geo;
pub mod server;
pub mod types;
pub mod utils;