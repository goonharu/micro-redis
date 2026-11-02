//! Accept loop (D4a): one task per connection, unique connection ids, and a
//! cap on simultaneous clients.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::SinkExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::codec::Framed;
use tracing::{debug, error, info, warn};

use crate::actor::{self, DbHandle};
use crate::connection;
use crate::resp::{Frame, RespCodec};

/// Redis's default `maxclients` (D4a).
pub const DEFAULT_MAX_CLIENTS: usize = 10_000;

/// How long the accept loop sleeps after a failed `accept` (D4a).
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// Server settings. Only the client cap is configurable (tests lower it).
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub max_clients: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_clients: DEFAULT_MAX_CLIENTS,
        }
    }
}

/// Globally unique connection id. Later used as the waiter id (D2a/D2d).
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) fn next_connection_id() -> u64 {
    NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed)
}

/// Run the accept loop on `listener`. Never returns: a failed accept is
/// logged and retried after a short pause (D4a).
pub async fn run(listener: TcpListener, config: ServerConfig) {
    let slots = Arc::new(Semaphore::new(config.max_clients));
    // The 16 DB actors live as long as this loop (D1); connections get clones
    // of the handles.
    let dbs: Arc<[DbHandle]> = actor::spawn_all().into();
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(err) => {
                // e.g. EMFILE ("too many open files"); keep serving.
                error!(%err, "accept failed; retrying");
                tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                continue;
            }
        };

        // The permit lives as long as the connection task, so the count of
        // live clients is exact and needs no manual decrement.
        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
            warn!(%peer, max = config.max_clients, "client cap reached; rejecting");
            tokio::spawn(reject_over_cap(stream));
            continue;
        };

        let id = next_connection_id();
        debug!(id, %peer, "connection accepted");
        let dbs = Arc::clone(&dbs);
        tokio::spawn(async move {
            connection::handle(id, stream, dbs).await;
            debug!(id, %peer, "connection closed");
            drop(permit);
        });
    }
}

/// Tell the client why it is being turned away, then close (D4a).
async fn reject_over_cap(stream: TcpStream) {
    let mut framed = Framed::new(stream, RespCodec::new());
    let reply = Frame::Error("ERR max number of clients reached".into());
    if let Err(err) = framed.send(reply).await {
        debug!(%err, "could not deliver over-cap error");
    }
}

/// Log where the server is listening.
pub fn log_listening(listener: &TcpListener) {
    match listener.local_addr() {
        Ok(addr) => info!(%addr, "listening"),
        Err(err) => warn!(%err, "listening (address unknown)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_ids_are_unique_and_increasing() {
        let a = next_connection_id();
        let b = next_connection_id();
        let c = next_connection_id();
        assert!(a < b && b < c);
    }

    #[test]
    fn default_cap_is_redis_default() {
        assert_eq!(ServerConfig::default().max_clients, 10_000);
    }
}
