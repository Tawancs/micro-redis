use crate::db::Db;

use std::sync::Arc;
use bytes::BytesMut;
use tokio::net::TcpStream;

pub struct Connection {
    stream: TcpStream,
    buffer: BytesMut,
    current_db: usize,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            buffer: BytesMut::with_capacity(4096),
            current_db: 0,
        }
    }

    pub async fn handle(&mut self, db: Arc<Db>) {
        //TODO: The 300s timeout, RESP parsing, and execution loop lives here
    }
}