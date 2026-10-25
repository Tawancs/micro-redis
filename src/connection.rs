use std::sync::Arc;
use std::io::Cursor;
use bytes::{BytesMut, Buf};
use tokio::net::TcpStream;
use tokio::io::AsyncReadExt;
use tokio::time::{timeout, Duration}; 

use crate::db::Db;
use crate::frame::{Frame, ParseError};
use crate::cmd::command::Command;
pub struct Connection {
    stream: TcpStream,
    buffer: BytesMut,
    current_db: usize,
    is_new_session: bool,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            buffer: BytesMut::with_capacity(4096),
            current_db: 0,
            is_new_session: true,
        }
    }

    pub async fn handle(&mut self, db: Arc<Db>) {
        loop {
            // Parse a frame from the existing buffer
            match self.parse_frame() {
                Ok(Some(frame)) => {    
                    let command = match Command::from_frame(frame) {
                        Ok(cmd) => cmd,
                        Err(e) => {
                            eprintln!("Command parsing error: {:?}", e);
                            return; // Drop the connection to prevent buffer corruption
                        }
                    };
                    let _response = command.execute(&db, &mut self.current_db, self.is_new_session).await;
                    self.is_new_session = false;
                    // TODO: write connection response back to the client

                }
                Ok(None) => {
                    let read_future = self.stream.read_buf(&mut self.buffer);
                    
                    let bytes_read = match timeout(Duration::from_secs(300), read_future).await {
                        Ok(Ok(n)) => n, // Network data arrived in time
                        Ok(Err(e)) => {
                            eprintln!("Socket read error: {:?}", e);
                            return; 
                        }
                        Err(_) => {
                            // Timeout elapsed
                            println!("Connection timed out after 300s of inactivity. Disconnecting.");
                            return; 
                        }
                    };

                    if bytes_read == 0 {
                        println!("Client disconnected cleanly.");
                        return;
                    }
                }
                Err(e) => {
                    eprintln!("Protocol error: {:?}", e); // Invalid RESP data.
                    return; // Drop the connection to prevent buffer corruption
                }
            }
        }
    }

    fn parse_frame(&mut self) -> Result<Option<Frame>, ParseError> {
        let mut cursor = Cursor::new(&self.buffer[..]);
        
        match Frame::parse(&mut cursor) {
            Ok(frame) => {
                // Read the exact integer distance the cursor moved.
                let bytes_consumed = cursor.position() as usize;
                // Advance to the next unread byte in the buffer
                self.buffer.advance(bytes_consumed);
                
                Ok(Some(frame))
            }
            Err(ParseError::Incomplete) => Ok(None),
            Err(ParseError::Malformed(e)) => Err(ParseError::Malformed(e)),
        }
    }
}