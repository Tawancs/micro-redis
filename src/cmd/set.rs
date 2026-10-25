use bytes::Bytes;
use std::vec::IntoIter;

use crate::db::{Db, RedisValue};
use crate::frame::Frame;
use crate::cmd::command::Command;

#[derive(Debug)]
pub struct Set {
    key: Bytes,
    value: Bytes,
}

impl Set {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let key = Command::require_arg(iter, "SET", Command::extract_bytes)?;
        let value = Command::require_arg(iter, "SET", Command::extract_bytes)?;

        if iter.next().is_some() {
            return Err("ERR syntax error".to_string());
        }
        
        Ok(Set { key, value })
    }

    pub async fn execute(self, db: &Db, current_db: usize) -> Frame {        
        let mut namespace = db.namespaces[current_db].lock().unwrap();
        
        // Wrap the raw bytes in the RedisValue::String variant
        namespace.entries.insert(self.key, RedisValue::String(self.value));
        
        Frame::Simple("OK".to_string())
    }
}