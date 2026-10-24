use crate::connection::Connection;

use std::sync::Arc;
use tokio::net::TcpListener;

pub async fn run(listener: TcpListener) {
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        
        tokio::spawn(async move {
            // Hand off the raw socket to the connection module
            let mut connection = Connection::new(socket);
        });
    }
}