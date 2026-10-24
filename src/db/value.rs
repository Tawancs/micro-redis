use bytes::Bytes;
use std::collections::{VecDeque, HashMap, HashSet};


/// Representation of Redis data types.
#[derive(Debug, Clone)]
pub enum RedisValue {
    String(Bytes),
    List(VecDeque<Bytes>),
    Set(HashSet<Bytes>),
    Hash(HashMap<Bytes, Bytes>), 
}

// will implement all mutations here
impl RedisValue {
    pub fn lpush(&mut self, val: Bytes) -> Result<(), &'static str> {
        match self {
            RedisValue::List(list) => {
                list.push_front(val);
                Ok(())
            }
            _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value"),
        }
    }
}