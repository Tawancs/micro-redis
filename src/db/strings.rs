use bytes::Bytes;
use crate::{db::{Db, value::RedisValue}};

impl Db {
    pub fn set(&self, db_index: usize, key: Bytes, value: Bytes){
        let mut namespace = self.namespaces[db_index].lock().unwrap();
        
        // Wrap the raw bytes in the RedisValue::String variant
        namespace.entries.insert(key, RedisValue::String(value));
    }

    pub fn get(&self, db_index: usize, key: &[u8]) -> Result<Option<Bytes>, String> {
        let namespace = self.namespaces[db_index].lock().unwrap();

        match namespace.entries.get(key) {
            Some(RedisValue::String(val)) => Ok(Some(val.clone())),
            Some(_) => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
            None => Ok(None),
        }
    }
}