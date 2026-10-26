use bytes::Bytes;
use std::collections::{VecDeque, HashMap, HashSet};

use crate::db::errors::ERR_WRONGTYPE;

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
    /// Private helper that accepts a closure to define HOW to push the elements
    fn push_elements<F>(&mut self, values: Vec<Bytes>, mut push_op: F) -> Result<usize, String>
    where
        F: FnMut(&mut VecDeque<Bytes>, Bytes), 
    {
        match self {
            RedisValue::List(list) => {
                for val in values {
                    push_op(list, val); // Execute the passed behavior
                }
                Ok(list.len())
            }
            _ => Err(ERR_WRONGTYPE.to_string()),
        }
    }

    /// Pushes values to the front if it's a List, returns WRONGTYPE otherwise
    pub fn lpush(&mut self, values: Vec<Bytes>) -> Result<usize, String> {
        self.push_elements(values, |list, val| list.push_front(val))
    }

    /// Pushes values to the back if it's a List, returns WRONGTYPE otherwise
    pub fn rpush(&mut self, values: Vec<Bytes>) -> Result<usize, String> {
        self.push_elements(values, |list, val| list.push_back(val))
    }
}