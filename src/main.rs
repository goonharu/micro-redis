use clap::Parser;
use micro_redis::server::{self, ServerConfig};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

/// A small Redis-compatible server (RESP2).
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// TCP port to listen on.
    #[arg(long, default_value_t = 6379)]
    port: u16,

    /// Address to bind. Use 0.0.0.0 to accept connections from other machines.
    #[arg(long, default_value = "127.0.0.1")]
    bind: String,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();

    // Quiet by default; `RUST_LOG=debug` for per-connection detail (D7b).
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let listener = TcpListener::bind((args.bind.as_str(), args.port)).await?;
    server::log_listening(&listener);
    // Ctrl+C kills the process immediately (D4e); no shutdown path needed.
    server::run(listener, ServerConfig::default()).await;
    Ok(())
}
