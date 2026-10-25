use bytes::Bytes;
use std::vec::IntoIter;

use crate::frame::Frame;
use crate::db::{Db, RedisValue};
use crate::cmd::command::Command;

#[derive(Debug)]
pub struct Get {
    key: Bytes,
}

impl Get {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let key = Command::require_arg(iter, "GET", Command::extract_bytes)?;
        Ok(Get { key })
    }

    pub async fn execute(self, db: &Db, current_db: usize) -> Frame {
        // Lock only the specific logical database being queried
        let namespace = db.namespaces[current_db].lock().unwrap();

        match namespace.entries.get(&self.key) {
            Some(RedisValue::String(bytes)) => Frame::Bulk(bytes.clone()),
            Some(_) => Frame::Error("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
            None => Frame::Null,
        }
    }
}