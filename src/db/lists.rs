use bytes::Bytes;
use std::collections::VecDeque;
use std::sync::MutexGuard;

use crate::db::{Db, value::RedisValue, Namespace};

impl Db {
    /// Inserts values at the head of the list. Returns the new length.
    pub fn lpush(&self, db_index: usize, key: Bytes, values: Vec<Bytes>) -> Result<usize, String> {
        let mut namespace = self.lock_namespace(db_index);
        let entry = self.get_or_create_list(&mut namespace, key);
        
        entry.lpush(values)
    }

    /// Inserts values at the tail of the list. Returns the new length.
    pub fn rpush(&self, db_index: usize, key: Bytes, values: Vec<Bytes>) -> Result<usize, String> {
        let mut namespace = self.lock_namespace(db_index);
        let entry = self.get_or_create_list(&mut namespace, key);
        
        entry.rpush(values)
    }

    pub(crate) fn get_or_create_list<'a>(
        &self, 
        namespace: &'a mut MutexGuard<'_, Namespace>, 
        key: Bytes
    ) -> &'a mut RedisValue 
    {
        namespace.entries.entry(key)
                         .or_insert_with(|| RedisValue::List(VecDeque::new()))
    }
}