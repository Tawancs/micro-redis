mod cli;
mod connection;
mod server;
mod db;
mod frame;
mod command;

use clap::Parser;
use tokio::net::TcpListener;
use cli::Args;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Parse CLI arguments
    let args = Args::parse();
    let addr = format!("127.0.0.1:{}", args.port);

    // Bind the TCP listener to the specified port
    let listener = TcpListener::bind(&addr).await?;
    let db = db::Db::new();
    println!("Micro-Redis listening on {}", addr);

    server::run(listener, db).await;

    Ok(())
}