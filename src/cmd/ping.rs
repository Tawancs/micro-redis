use bytes::Bytes;
use std::vec::IntoIter;

use crate::frame::Frame;
use crate::cmd::command::Command;

#[derive(Debug)]
pub struct Ping {
    message: Option<Bytes>,
}

impl Ping {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let message = match iter.next() {
            Some(frame) => Some(Command::extract_bytes(frame)?),
            None => None,
        };
        Ok(Ping { message })
    }

    pub async fn execute(self) -> Frame {
        match self.message {
            Some(msg) => Frame::Bulk(msg),
            None => Frame::Simple("PONG".to_string()),
        }
    }
}