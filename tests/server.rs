//! Integration tests: a real server on an OS-picked port, driven with raw bytes.
// Allowed in test files only (D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::time::Duration;

use micro_redis::server::{self, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn start(config: ServerConfig) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(server::run(listener, config));
    addr
}

/// Read exactly `expected.len()` bytes and compare.
async fn expect(stream: &mut TcpStream, expected: &[u8]) {
    let mut buf = vec![0u8; expected.len()];
    timeout(Duration::from_secs(5), stream.read_exact(&mut buf))
        .await
        .expect("timed out waiting for reply")
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&buf),
        String::from_utf8_lossy(expected)
    );
}

/// Assert the server closes the connection (EOF) with nothing more to say.
async fn expect_eof(stream: &mut TcpStream) {
    let mut rest = Vec::new();
    timeout(Duration::from_secs(5), stream.read_to_end(&mut rest))
        .await
        .expect("timed out waiting for close")
        .unwrap();
    assert!(rest.is_empty(), "unexpected extra bytes: {rest:?}");
}

const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

#[tokio::test]
async fn ping_gets_pong() {
    let addr = start(ServerConfig::default()).await;
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(PING).await.unwrap();
    expect(&mut c, b"+PONG\r\n").await;
}

#[tokio::test]
async fn ping_with_message_is_echoed() {
    let addr = start(ServerConfig::default()).await;
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(b"*2\r\n$4\r\nping\r\n$2\r\nhi\r\n").await.unwrap();
    expect(&mut c, b"$2\r\nhi\r\n").await;
}

#[tokio::test]
async fn unknown_command_keeps_connection_open() {
    let addr = start(ServerConfig::default()).await;
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(b"*2\r\n$3\r\nFOO\r\n$1\r\na\r\n").await.unwrap();
    expect(
        &mut c,
        b"-ERR unknown command 'FOO', with args beginning with: 'a' \r\n",
    )
    .await;
    c.write_all(PING).await.unwrap();
    expect(&mut c, b"+PONG\r\n").await;
}

#[tokio::test]
async fn pipelined_commands_reply_in_order() {
    let addr = start(ServerConfig::default()).await;
    let mut c = TcpStream::connect(addr).await.unwrap();
    let mut batch = Vec::new();
    batch.extend_from_slice(PING);
    batch.extend_from_slice(b"*2\r\n$4\r\nPING\r\n$1\r\nx\r\n");
    batch.extend_from_slice(b"*1\r\n$3\r\nBAD\r\n");
    batch.extend_from_slice(PING);
    c.write_all(&batch).await.unwrap();
    expect(
        &mut c,
        b"+PONG\r\n$1\r\nx\r\n-ERR unknown command 'BAD'\r\n+PONG\r\n",
    )
    .await;
}

fn encode_raw(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    out
}

#[tokio::test]
async fn unknown_command_error_is_byte_identical_to_redis_8_d3k() {
    // BUG-005. Every expected reply below was recorded from Redis 8.10.2.
    let x200 = vec![b'x'; 200];
    let x128 = "x".repeat(128);
    let y10k = vec![b'y'; 10_000];
    let z10k = vec![b'z'; 10_000];
    let y100 = vec![b'y'; 100];
    let z100 = vec![b'z'; 100];
    let cases: Vec<(Vec<&[u8]>, Vec<u8>)> = vec![
        // No args: Redis 8 drops the "with args" suffix.
        (vec![b"FOO"], b"-ERR unknown command 'FOO'\r\n".to_vec()),
        (vec![b"FOO", b""], b"-ERR unknown command 'FOO', with args beginning with: '' \r\n".to_vec()),
        // The name is capped at 128 bytes.
        (vec![&x200], format!("-ERR unknown command '{x128}'\r\n").into_bytes()),
        (
            vec![&x200, b"a"],
            format!("-ERR unknown command '{x128}', with args beginning with: 'a' \r\n").into_bytes(),
        ),
        // The args share one 128-byte budget, quotes included.
        (
            vec![b"FOO", &y10k, &z10k],
            format!("-ERR unknown command 'FOO', with args beginning with: '{}' \r\n", "y".repeat(128))
                .into_bytes(),
        ),
        (
            vec![b"FOO", &y100, &z100],
            format!(
                "-ERR unknown command 'FOO', with args beginning with: '{}' '{}' \r\n",
                "y".repeat(100),
                "z".repeat(25)
            )
            .into_bytes(),
        ),
        // C strings: everything from a NUL byte on is cut.
        (vec![b"ab\x00cd", b"z"], b"-ERR unknown command 'ab', with args beginning with: 'z' \r\n".to_vec()),
        (
            vec![b"FOO", b"a\x00b", b"c"],
            b"-ERR unknown command 'FOO', with args beginning with: 'a' 'c' \r\n".to_vec(),
        ),
        // CR and LF become spaces.
        (vec![b"a\r\nb", b"z"], b"-ERR unknown command 'a  b', with args beginning with: 'z' \r\n".to_vec()),
        // Non-UTF-8 bytes are echoed as they are.
        (
            vec![b"\xff\xfe", b"\xff"],
            b"-ERR unknown command '\xff\xfe', with args beginning with: '\xff' \r\n".to_vec(),
        ),
    ];
    let addr = start(ServerConfig::default()).await;
    let mut c = TcpStream::connect(addr).await.unwrap();
    for (command, expected) in cases {
        c.write_all(&encode_raw(&command)).await.unwrap();
        let mut got = vec![0u8; expected.len()];
        timeout(Duration::from_secs(5), c.read_exact(&mut got)).await.expect("timed out").unwrap();
        assert_eq!(got, expected, "{}", String::from_utf8_lossy(&expected));
    }
    c.write_all(PING).await.unwrap();
    expect(&mut c, b"+PONG\r\n").await;
}

#[tokio::test]
async fn command_split_across_writes_still_works() {
    let addr = start(ServerConfig::default()).await;
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.set_nodelay(true).unwrap();
    for byte in PING {
        c.write_all(&[*byte]).await.unwrap();
        c.flush().await.unwrap();
    }
    expect(&mut c, b"+PONG\r\n").await;
}

#[tokio::test]
async fn protocol_error_replies_then_closes() {
    let addr = start(ServerConfig::default()).await;
    let mut c = TcpStream::connect(addr).await.unwrap();
    c.write_all(b"PING\r\n").await.unwrap();
    expect(&mut c, b"-ERR Protocol error: expected '*', got 'P'\r\n").await;
    expect_eof(&mut c).await;
}

#[tokio::test]
async fn protocol_error_does_not_affect_other_clients() {
    let addr = start(ServerConfig::default()).await;
    let mut bad = TcpStream::connect(addr).await.unwrap();
    let mut good = TcpStream::connect(addr).await.unwrap();
    bad.write_all(b"*1\r\n$-5\r\n").await.unwrap();
    expect(&mut bad, b"-ERR Protocol error: invalid bulk length\r\n").await;
    good.write_all(PING).await.unwrap();
    expect(&mut good, b"+PONG\r\n").await;
}

#[tokio::test]
async fn client_over_the_cap_is_rejected_with_an_error() {
    let addr = start(ServerConfig { max_clients: 1 }).await;
    let mut first = TcpStream::connect(addr).await.unwrap();
    // Round-trip so the first connection is certainly accepted and counted.
    first.write_all(PING).await.unwrap();
    expect(&mut first, b"+PONG\r\n").await;

    let mut second = TcpStream::connect(addr).await.unwrap();
    expect(&mut second, b"-ERR max number of clients reached\r\n").await;
    expect_eof(&mut second).await;

    // The first client is unaffected.
    first.write_all(PING).await.unwrap();
    expect(&mut first, b"+PONG\r\n").await;
}

#[tokio::test]
async fn a_slot_frees_up_when_a_client_disconnects() {
    let addr = start(ServerConfig { max_clients: 1 }).await;
    let mut first = TcpStream::connect(addr).await.unwrap();
    first.write_all(PING).await.unwrap();
    expect(&mut first, b"+PONG\r\n").await;
    drop(first);

    // The server notices the close asynchronously; retry briefly.
    for _ in 0..50 {
        let mut next = TcpStream::connect(addr).await.unwrap();
        next.write_all(PING).await.unwrap();
        let mut buf = [0u8; 7];
        if timeout(Duration::from_secs(1), next.read_exact(&mut buf))
            .await
            .is_ok_and(|r| r.is_ok())
            && &buf == b"+PONG\r\n"
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("slot was never released after the first client disconnected");
}

#[tokio::test]
async fn many_clients_can_connect_at_once() {
    let addr = start(ServerConfig::default()).await;
    let mut tasks = Vec::new();
    // Kept under macOS's default listen backlog (128): a larger burst of
    // simultaneous connects is reset by the OS before the server sees it.
    for _ in 0..64 {
        tasks.push(tokio::spawn(async move {
            let mut c = TcpStream::connect(addr).await.unwrap();
            c.write_all(PING).await.unwrap();
            expect(&mut c, b"+PONG\r\n").await;
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}
