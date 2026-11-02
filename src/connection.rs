//! One client connection: read commands, validate, reply, in order (S5).

use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tracing::{debug, error};

use crate::actor::{self, DbHandle};
use crate::resp::{Frame, RespCodec};
use crate::session::{Session, Step};

/// Serve one connection until the client disconnects or violates the
/// protocol. Commands are processed strictly in order, so pipelined input
/// works without extra code (S5). Everything that needs no data is decided
/// by the [`Session`]; data commands go to the current DB's actor (D1, D1c).
pub(crate) async fn handle(id: u64, stream: TcpStream, dbs: Arc<[DbHandle]>) {
    let mut framed = Framed::new(stream, RespCodec::new());
    let mut session = Session::new();
    while let Some(item) = framed.next().await {
        match item {
            Ok(args) => {
                let reply = match session.step(&args) {
                    Step::Reply(frame) => frame,
                    Step::Data(command) => match dbs.get(session.db()) {
                        Some(db) => actor::call(db, id, command).await.unwrap_or_else(|| {
                            error!(id, db = session.db(), "DB actor is gone");
                            Frame::Error("ERR internal error: database unavailable".into())
                        }),
                        None => Frame::Error("ERR internal error: database unavailable".into()),
                    },
                };
                if let Err(err) = framed.send(reply).await {
                    debug!(id, %err, "write failed");
                    return;
                }
            }
            Err(err) => {
                // Protocol error: reply, then close (D3b). I/O error: just close.
                if let Some(reply) = err.to_frame() {
                    let _ = framed.send(reply).await;
                }
                debug!(id, %err, "closing connection");
                return;
            }
        }
    }
}
