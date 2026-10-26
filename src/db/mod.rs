pub mod value;
pub mod strings;
pub mod keys;
pub mod lists;
pub mod errors;

#[cfg(test)]
mod test;

pub use value::RedisValue;


use bytes::Bytes;
use std::collections::{HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::Notify;

/// The global database state, shared across all Tokio tasks.
pub struct Db {
    pub(crate) namespaces: [Mutex<Namespace>; 16],
}

/// A single logical database (0 through 15).
pub struct Namespace {
    pub(crate) entries: HashMap<Bytes, RedisValue>,
    pub(crate) waiters: HashMap<Bytes, Vec<Arc<Notify>>>,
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

    pub(crate) fn lock_namespace(&self, index: usize) -> MutexGuard<'_, Namespace> {
        self.namespaces[index].lock().unwrap()
    }

    pub(crate) fn is_valid_index(&self, index: usize) -> bool {
        index < self.namespaces.len()
    }
}