//! One client connection: read commands, validate, reply, in order (S5).

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tracing::debug;

use crate::command::{unknown_command, wrong_arity};
use crate::resp::{Frame, RespCodec};

/// Serve one connection until the client disconnects or violates the
/// protocol. Commands are processed strictly in order, so pipelined input
/// works without extra code (S5).
pub(crate) async fn handle(id: u64, stream: TcpStream) {
    let mut framed = Framed::new(stream, RespCodec::new());
    while let Some(item) = framed.next().await {
        match item {
            Ok(args) => {
                let reply = dispatch(&args);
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

/// Validate and answer one command that needs no database (D1c).
/// Data commands are wired to the DB actors in milestone 4.
fn dispatch(args: &[Bytes]) -> Frame {
    let Some((name, rest)) = args.split_first() else {
        // The decoder never yields an empty command; stay defensive anyway.
        return Frame::Error("ERR empty command".into());
    };
    if name.eq_ignore_ascii_case(b"PING") {
        return ping(rest);
    }
    unknown_command(name, rest)
}

/// `PING [message]` (D1b): `+PONG`, or the message echoed as a bulk string.
fn ping(args: &[Bytes]) -> Frame {
    match args {
        [] => Frame::Simple("PONG".into()),
        [message] => Frame::Bulk(message.clone()),
        _ => wrong_arity("ping"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
    }

    #[test]
    fn ping_without_argument() {
        assert_eq!(dispatch(&args(&["PING"])), Frame::Simple("PONG".into()));
    }

    #[test]
    fn ping_is_case_insensitive() {
        assert_eq!(dispatch(&args(&["pInG"])), Frame::Simple("PONG".into()));
    }

    #[test]
    fn ping_with_message_echoes_it() {
        assert_eq!(
            dispatch(&args(&["PING", "hello"])),
            Frame::Bulk(Bytes::from_static(b"hello"))
        );
    }

    #[test]
    fn ping_with_two_arguments_is_an_arity_error() {
        assert_eq!(
            dispatch(&args(&["PING", "a", "b"])),
            Frame::Error("ERR wrong number of arguments for 'ping' command".into())
        );
    }

    #[test]
    fn other_commands_are_unknown_until_wired_to_a_db() {
        assert_eq!(
            dispatch(&args(&["FOO", "a"])),
            Frame::Error("ERR unknown command 'FOO', with args beginning with: 'a' ".into())
        );
    }
}
