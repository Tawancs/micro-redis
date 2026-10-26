use bytes::Bytes;
use std::vec::IntoIter;

use crate::frame::Frame;

use crate::db::Db;

use crate::cmd::ping;
use crate::cmd::get;
use crate::cmd::set;
use crate::cmd::select;
use crate::cmd::exists;
use crate::cmd::lpush;
use crate::cmd::rpush;

pub enum Command {
    Ping(ping::Ping) ,
    Get(get::Get),
    Set(set::Set),
    Exists(exists::Exists),
    Select(select::Select),
    LPush(lpush::LPush),
    RPush(rpush::RPush),
    Unknown(String),
}

impl Command {
   /// Translates a parsed RESP Frame into an executable Command.
   /// TODO: Add more commands (LPUSH, RPUSH, BLPOP, BRPOP).
    pub fn from_frame(frame: Frame) -> Result<Command, String> {
        let array = match frame {
            Frame::Array(arr) => arr,
            _ => return Err(Command::protocol_error("expected array frame")),
        };

        let mut iter = array.into_iter();

        let cmd_frame = Self::get_cmd_frame(&mut iter)?;
        // Convert the command name to a UTF-8 string to perform case-insensitive routing.
        let cmd_name = Self::extract_string(cmd_frame)?.to_uppercase();

        match cmd_name.as_str() {
            "PING" => Ok(Command::Ping(ping::Ping::parse(&mut iter)?)),
            "GET" => Ok(Command::Get(get::Get::parse(&mut iter)?)),
            "SET" => Ok(Command::Set(set::Set::parse(&mut iter)?)),
            "EXISTS" => Ok(Command::Exists(exists::Exists::parse(&mut iter)?)),
            "SELECT" => Ok(Command::Select(select::Select::parse(&mut iter)?)),
            "LPUSH" => Ok(Command::LPush(lpush::LPush::parse(&mut iter)?)),
            "RPUSH" => Ok(Command::RPush(rpush::RPush::parse(&mut iter)?)),
            _ => Ok(Command::Unknown(cmd_name)),
        }
    }

    /// Execute the command.
    pub async fn execute(self, db: &Db, current_db: &mut usize, is_new_session: bool) -> Frame {
        match self {
            Command::Ping(cmd) => cmd.execute().await,
            Command::Get(cmd) => cmd.execute(db, *current_db).await,
            Command::Set(cmd) => cmd.execute(db, *current_db).await,
            Command::Exists(cmd) => cmd.execute(db, *current_db).await,
            Command::Select(cmd) => cmd.execute(db, current_db, is_new_session).await,
            Command::LPush(cmd) => cmd.execute(db, *current_db).await,
            Command::RPush(cmd) => cmd.execute(db, *current_db).await,
            Command::Unknown(cmd_name) => Frame::Error(format!("ERR unknown command '{}'", cmd_name)),
        }
    }

    /// Helper: Gets the command frame from the iterator.
    fn get_cmd_frame(iter: &mut IntoIter<Frame>) -> Result<Frame, String> {
        match iter.next() {
            Some(frame) => Ok(frame),
            None => Err(Command::protocol_error("expected command name")),
        }
    }

    /// Helper: Extacts a UTF-8 String. Used ONLY for routing command names.
    pub(crate) fn extract_string(frame: Frame) -> Result<String, String> {
        match frame {
            Frame::Bulk(bytes) => {
                String::from_utf8(bytes.to_vec())
                    .map_err(|_| Command::protocol_error("invalid UTF-8"))
            }
            Frame::Simple(s) => Ok(s),
            _ => Err(Command::protocol_error("expected string payload")),
        }
    }

    /// Helper: Extracts raw Bytes. Used for 100% binary-safe keys and values.
    pub(crate) fn extract_bytes(frame: Frame) -> Result<Bytes, String> {
        match frame {
            Frame::Bulk(bytes) => Ok(bytes),
            _ => Err(Command::protocol_error("expected bulk string")),
        }
    }

    /// Helper: Requires an argument to be present and applies an extraction function.
    pub(crate) fn require_arg<F, T>(
        iter: &mut IntoIter<Frame>,
        cmd: &str,
        extractor: F,
    ) -> Result<T, String> where F: Fn(Frame) -> Result<T, String>,
    {
        match iter.next() {
            Some(frame) => extractor(frame),
            None => Err(Command::wrong_args(cmd)),
        }
    }

    fn protocol_error(msg: &str) -> String {
        format!("ERR Protocol error: {}", msg)
    }

    pub(crate) fn wrong_args(cmd: &str) -> String {
        format!("ERR wrong number of arguments for '{}' command", cmd.to_lowercase())
    }

    pub(crate) fn collect_remaining_args(iter: &mut IntoIter<Frame>) -> Result<Vec<Bytes>, String> {
        iter.map(Self::extract_bytes).collect()
    }
}