//! One client connection: read commands, validate, reply, in order (S5).

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tracing::debug;

use crate::resp::{Frame, RespCodec};

/// Longest slice of arguments echoed in an "unknown command" error.
const MAX_ECHOED_ARGS_BYTES: usize = 128;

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

fn wrong_arity(command: &str) -> Frame {
    Frame::Error(format!("ERR wrong number of arguments for '{command}' command"))
}

/// Redis 7 wording: `unknown command 'x', with args beginning with: 'a' 'b' `.
fn unknown_command(name: &Bytes, args: &[Bytes]) -> Frame {
    let mut echoed = String::new();
    for arg in args {
        let budget = MAX_ECHOED_ARGS_BYTES.saturating_sub(echoed.len());
        if budget == 0 {
            break;
        }
        // Truncate first: an argument can be up to 512 MB (D3c).
        let shown = &arg[..arg.len().min(budget)];
        echoed.push('\'');
        echoed.push_str(&String::from_utf8_lossy(shown));
        echoed.push_str("' ");
    }
    Frame::Error(format!(
        "ERR unknown command '{}', with args beginning with: {echoed}",
        String::from_utf8_lossy(name)
    ))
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
    fn unknown_command_echoes_name_and_args() {
        assert_eq!(
            dispatch(&args(&["FOO", "a", "b"])),
            Frame::Error(
                "ERR unknown command 'FOO', with args beginning with: 'a' 'b' ".into()
            )
        );
        assert_eq!(
            dispatch(&args(&["FOO"])),
            Frame::Error("ERR unknown command 'FOO', with args beginning with: ".into())
        );
    }

    #[test]
    fn echoed_args_are_bounded() {
        let long = "x".repeat(10_000);
        let Frame::Error(msg) = dispatch(&args(&["FOO", &long, &long])) else {
            panic!("expected an error frame");
        };
        // Prefix + at most 128 echoed bytes (+ quoting overhead, lossy UTF-8 slack).
        assert!(msg.len() < 400, "{}", msg.len());
    }
}
