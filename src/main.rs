use std::io;
use std::process::ExitCode;

use clap::Parser;
use micro_redis::server::{self, ServerConfig};
use tokio::net::TcpListener;
use tracing::error;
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
async fn main() -> ExitCode {
    let args = Args::parse();

    // Quiet by default; `RUST_LOG=debug` for per-connection detail (D7b).
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let listener = match TcpListener::bind((args.bind.as_str(), args.port)).await {
        Ok(listener) => listener,
        Err(err) => {
            error!("{}", bind_error(&args, &err));
            return ExitCode::FAILURE;
        }
    };
    server::log_listening(&listener);
    // Ctrl+C kills the process immediately (D4e); no shutdown path needed.
    server::run(listener, ServerConfig::default()).await;
    ExitCode::SUCCESS
}

/// A readable reason the server cannot start (D4g).
fn bind_error(args: &Args, err: &io::Error) -> String {
    let addr = format!("{}:{}", args.bind, args.port);
    if err.kind() == io::ErrorKind::AddrInUse {
        format!(
            "cannot listen on {addr}: address already in use (another server, \
             perhaps a real Redis, has this port); pick another with --port"
        )
    } else {
        format!("cannot listen on {addr}: {err}")
    }
}
