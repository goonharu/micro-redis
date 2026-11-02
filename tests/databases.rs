//! Integration tests for data commands, the 16 databases and the SELECT
//! rules (S1–S3), over real TCP with raw RESP bytes.
// Allowed in test files only (D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::time::Duration;

use micro_redis::server::{self, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn start() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(server::run(listener, ServerConfig::default()));
    addr
}

/// Encode a command as a RESP array of bulk strings.
fn encode(parts: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for part in parts {
        out.extend_from_slice(format!("${}\r\n{part}\r\n", part.len()).as_bytes());
    }
    out
}

struct Client(TcpStream);

impl Client {
    async fn connect(addr: SocketAddr) -> Self {
        Self(TcpStream::connect(addr).await.unwrap())
    }

    /// Send one command and check the exact reply bytes.
    async fn cmd(&mut self, parts: &[&str], expected: &str) {
        self.0.write_all(&encode(parts)).await.unwrap();
        let mut buf = vec![0u8; expected.len()];
        timeout(Duration::from_secs(5), self.0.read_exact(&mut buf))
            .await
            .expect("timed out waiting for reply")
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&buf), expected, "command {parts:?}");
    }
}

const OK: &str = "+OK\r\n";
const NIL: &str = "$-1\r\n";
const ONLY_FIRST: &str =
    "-ERR SELECT is only allowed as the first command of a session\r\n";

#[tokio::test]
async fn set_get_exists_over_the_wire() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["GET", "k"], NIL).await;
    c.cmd(&["EXISTS", "k"], ":0\r\n").await;
    c.cmd(&["SET", "k", "v"], OK).await;
    c.cmd(&["GET", "k"], "$1\r\nv\r\n").await;
    c.cmd(&["EXISTS", "k", "k", "nope"], ":2\r\n").await;
    c.cmd(&["SET", "k", "w"], OK).await;
    c.cmd(&["GET", "k"], "$1\r\nw\r\n").await;
}

#[tokio::test]
async fn empty_value_round_trips() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "k", ""], OK).await;
    c.cmd(&["GET", "k"], "$0\r\n\r\n").await;
}

#[tokio::test]
async fn data_command_arity_errors_keep_the_connection_open() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["GET"], "-ERR wrong number of arguments for 'get' command\r\n").await;
    c.cmd(&["SET", "k"], "-ERR wrong number of arguments for 'set' command\r\n").await;
    c.cmd(&["EXISTS"], "-ERR wrong number of arguments for 'exists' command\r\n").await;
    c.cmd(&["PING"], "+PONG\r\n").await;
}

#[tokio::test]
async fn connections_share_the_same_database() {
    let addr = start().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    a.cmd(&["SET", "shared", "yes"], OK).await;
    b.cmd(&["GET", "shared"], "$3\r\nyes\r\n").await;
}

#[tokio::test]
async fn databases_are_isolated() {
    let addr = start().await;
    let mut db0 = Client::connect(addr).await;
    let mut db5 = Client::connect(addr).await;
    db5.cmd(&["SELECT", "5"], OK).await;
    db0.cmd(&["SET", "k", "zero"], OK).await;
    db5.cmd(&["GET", "k"], NIL).await;
    db5.cmd(&["SET", "k", "five"], OK).await;
    db0.cmd(&["GET", "k"], "$4\r\nzero\r\n").await;
    db5.cmd(&["GET", "k"], "$4\r\nfive\r\n").await;
}

#[tokio::test]
async fn every_database_is_reachable_and_distinct() {
    let addr = start().await;
    for i in 0..16 {
        let mut c = Client::connect(addr).await;
        c.cmd(&["SELECT", &i.to_string()], OK).await;
        c.cmd(&["SET", "id", &i.to_string()], OK).await;
    }
    for i in 0..16 {
        let mut c = Client::connect(addr).await;
        c.cmd(&["SELECT", &i.to_string()], OK).await;
        let value = i.to_string();
        c.cmd(&["GET", "id"], &format!("${}\r\n{value}\r\n", value.len())).await;
    }
}

#[tokio::test]
async fn select_after_a_command_is_rejected_and_db_unchanged() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "k", "v"], OK).await;
    c.cmd(&["SELECT", "3"], ONLY_FIRST).await;
    // Still on DB 0: the key is still there, and the connection is open.
    c.cmd(&["GET", "k"], "$1\r\nv\r\n").await;
}

#[tokio::test]
async fn second_select_is_rejected_and_first_db_stays() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SELECT", "2"], OK).await;
    c.cmd(&["SET", "k", "in2"], OK).await;
    c.cmd(&["SELECT", "3"], ONLY_FIRST).await;
    c.cmd(&["GET", "k"], "$3\r\nin2\r\n").await;
}

#[tokio::test]
async fn ping_before_select_keeps_the_window_open() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["PING"], "+PONG\r\n").await;
    c.cmd(&["SELECT", "4"], OK).await;
    c.cmd(&["SET", "k", "v"], OK).await;
    let mut other = Client::connect(addr).await;
    other.cmd(&["GET", "k"], NIL).await;
}

#[tokio::test]
async fn failed_select_can_be_retried() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SELECT", "99"], "-ERR DB index is out of range\r\n").await;
    c.cmd(&["SELECT", "abc"], "-ERR value is not an integer or out of range\r\n").await;
    c.cmd(&["SELECT"], "-ERR wrong number of arguments for 'select' command\r\n").await;
    c.cmd(&["SELECT", "7"], OK).await;
    c.cmd(&["SET", "k", "v"], OK).await;
    let mut other = Client::connect(addr).await;
    other.cmd(&["SELECT", "7"], OK).await;
    other.cmd(&["GET", "k"], "$1\r\nv\r\n").await;
}

#[tokio::test]
async fn select_state_is_per_connection() {
    let addr = start().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    a.cmd(&["SET", "k", "v"], OK).await; // closes a's window
    b.cmd(&["SELECT", "1"], OK).await; // b's window is independent
    a.cmd(&["SELECT", "1"], ONLY_FIRST).await;
}

#[tokio::test]
async fn pipelined_select_then_commands() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    let mut batch = Vec::new();
    batch.extend(encode(&["SELECT", "9"]));
    batch.extend(encode(&["SET", "k", "v"]));
    batch.extend(encode(&["SELECT", "1"]));
    batch.extend(encode(&["GET", "k"]));
    c.0.write_all(&batch).await.unwrap();
    let expected = format!("{OK}{OK}{ONLY_FIRST}$1\r\nv\r\n");
    let mut buf = vec![0u8; expected.len()];
    timeout(Duration::from_secs(5), c.0.read_exact(&mut buf))
        .await
        .expect("timed out")
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&buf), expected);
}

#[tokio::test]
async fn many_clients_write_to_one_database_concurrently() {
    let addr = start().await;
    let mut tasks = Vec::new();
    for i in 0..32 {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            let key = format!("key{i}");
            c.cmd(&["SET", &key, "v"], OK).await;
            c.cmd(&["EXISTS", &key], ":1\r\n").await;
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let mut c = Client::connect(addr).await;
    let keys: Vec<String> = (0..32).map(|i| format!("key{i}")).collect();
    let mut parts = vec!["EXISTS"];
    parts.extend(keys.iter().map(String::as_str));
    c.cmd(&parts, ":32\r\n").await;
}
