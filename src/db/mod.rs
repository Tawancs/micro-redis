pub mod value;

pub use value::RedisValue;

use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// The global database state, shared across all Tokio tasks.
pub struct Db {
    pub namespaces: [Mutex<Namespace>; 16],
}

/// A single logical database (0 through 15).
pub struct Namespace {
    pub entries: HashMap<Bytes, RedisValue>,
    pub waiters: HashMap<Bytes, Vec<Arc<Notify>>>,
}

impl Db {
    pub fn new() -> Arc<Self> {
        let namespaces = std::array::from_fn(|_| {
            Mutex::new(Namespace {
                entries: HashMap::new(),
                waiters: HashMap::new(),
            })
        });

        Arc::new(Db { namespaces })
    }
}