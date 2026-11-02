//! One client connection: read commands, validate, reply, in order (S5).

use std::collections::VecDeque;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_util::codec::Framed;
use tracing::{debug, error};

use crate::actor::{self, DbHandle};
use crate::db::{ClientId, Command};
use crate::resp::{CodecError, Frame, RespCodec};
use crate::session::{Session, Step};

/// Most commands held while a command is blocked (D4c). A client that sends
/// more is disconnected (D4f), as Redis drops clients over its input limit.
const MAX_QUEUED_WHILE_BLOCKED: usize = 1024;

/// Read buffer for input that is only discarded (D4f).
const DISCARD_BUFFER: usize = 4096;

type Conn = Framed<TcpStream, RespCodec>;

/// One decoded input: a command, or a protocol error that will close the
/// connection once its turn comes.
type Input = Result<Vec<Bytes>, CodecError>;

/// Input received but not processed yet, in arrival order.
struct Pending {
    queue: VecDeque<Input>,
    /// False once a protocol error is queued: the byte stream cannot be
    /// resynchronized (D3b), so nothing after it is parsed.
    readable: bool,
}

/// Serve one connection until the client disconnects or violates the
/// protocol. Commands are processed strictly in order, so pipelined input
/// works without extra code (S5). Everything that needs no data is decided
/// by the [`Session`]; data commands go to the current DB's actor (D1, D1c).
pub(crate) async fn handle(id: ClientId, stream: TcpStream, dbs: Arc<[DbHandle]>) {
    let mut conn = Framed::new(stream, RespCodec::new());
    let mut session = Session::new();
    let mut pending = Pending { queue: VecDeque::new(), readable: true };
    loop {
        // Input queued while blocked comes first (D4c).
        let input = match pending.queue.pop_front() {
            Some(input) => input,
            None => match conn.next().await {
                Some(input) => input,
                None => return, // EOF
            },
        };
        let args = match input {
            Ok(args) => args,
            Err(err) => {
                // Protocol error: reply, then close (D3b). I/O error: just close.
                if let Some(reply) = err.to_frame() {
                    let _ = conn.send(reply).await;
                }
                debug!(id, %err, "closing connection");
                return;
            }
        };
        let reply = match session.step(&args) {
            Step::Reply(frame) => frame,
            Step::Data(command) => {
                let Some(db) = dbs.get(session.db()) else {
                    error!(id, db = session.db(), "no such DB actor");
                    return;
                };
                if matches!(command, Command::BlockingPop { .. }) {
                    match block(id, db, command, &mut conn, &mut pending).await {
                        Some(frame) => frame,
                        None => return, // disconnected while blocked
                    }
                } else {
                    actor::call(db, id, command).await.unwrap_or_else(|| actor_gone(id))
                }
            }
        };
        if let Err(err) = conn.send(reply).await {
            debug!(id, %err, "write failed");
            return;
        }
    }
}

/// Run a blocking command: wait for its reply while still reading the socket,
/// so a disconnect is noticed (D2d) and later input is queued (D4c).
/// Returns the reply, or `None` if the client disconnected.
async fn block(
    id: ClientId,
    db: &DbHandle,
    command: Command,
    conn: &mut Conn,
    pending: &mut Pending,
) -> Option<Frame> {
    let Some(mut answer) = actor::submit(db, id, command).await else {
        return Some(actor_gone(id));
    };
    if let Some(reply) = wait_for_reply(id, &mut answer, conn, pending).await {
        return Some(reply);
    }
    // Disconnected. Close the reply channel first, so any send from now on
    // fails and the actor puts the element back (D2d)...
    answer.close();
    if let Ok(frame) = answer.try_recv() {
        // ...but if the reply was sent just before, the element is already
        // ours: try to deliver it (the client may only have half-closed).
        let _ = conn.send(frame).await;
        return None;
    }
    actor::cancel(db, id).await;
    None
}

/// Wait for a blocking command's reply while always watching the socket
/// (D4f), so a disconnect is never missed. Returns the reply, or `None` if
/// the client is gone or sent more than `MAX_QUEUED_WHILE_BLOCKED` commands.
async fn wait_for_reply(
    id: ClientId,
    answer: &mut oneshot::Receiver<Frame>,
    conn: &mut Conn,
    pending: &mut Pending,
) -> Option<Frame> {
    // Queue commands that arrive meanwhile (D4c).
    while pending.readable {
        tokio::select! {
            // A reply that is ready wins over new input.
            biased;
            reply = &mut *answer => return Some(reply.unwrap_or_else(|_| actor_gone(id))),
            input = conn.next() => match input {
                Some(Ok(_)) if pending.queue.len() >= MAX_QUEUED_WHILE_BLOCKED => {
                    debug!(id, "too many commands while blocked; disconnecting");
                    return None;
                }
                Some(Ok(args)) => pending.queue.push_back(Ok(args)),
                Some(Err(err @ CodecError::Protocol(_))) => {
                    // Answered when its turn comes, after the blocking reply.
                    pending.queue.push_back(Err(err));
                    pending.readable = false;
                }
                Some(Err(CodecError::Io(err))) => {
                    debug!(id, %err, "read failed while blocked");
                    return None;
                }
                None => return None, // EOF
            },
        }
    }
    // After a protocol error nothing more can be parsed, and the connection
    // closes after the error reply. Keep reading, only to see the EOF (D4f).
    let mut discard = [0u8; DISCARD_BUFFER];
    loop {
        tokio::select! {
            biased;
            reply = &mut *answer => return Some(reply.unwrap_or_else(|_| actor_gone(id))),
            read = conn.get_mut().read(&mut discard) => match read {
                Ok(0) => return None, // EOF
                Ok(_) => {}
                Err(err) => {
                    debug!(id, %err, "read failed while blocked");
                    return None;
                }
            },
        }
    }
}

fn actor_gone(id: ClientId) -> Frame {
    error!(id, "DB actor is gone");
    Frame::Error("ERR internal error: database unavailable".into())
}
