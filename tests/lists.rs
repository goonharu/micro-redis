//! Integration tests for LPUSH / RPUSH and WRONGTYPE over real TCP.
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

const WRONGTYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

#[tokio::test]
async fn push_replies_with_the_list_length() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "l", "a"], ":1\r\n").await;
    c.cmd(&["LPUSH", "l", "b"], ":2\r\n").await;
    c.cmd(&["RPUSH", "l", "c", "d", "e"], ":5\r\n").await;
    c.cmd(&["LPUSH", "l", "x", "y"], ":7\r\n").await;
}

#[tokio::test]
async fn push_on_a_string_key_is_wrongtype_and_keeps_the_connection() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "s", "v"], "+OK\r\n").await;
    c.cmd(&["LPUSH", "s", "x"], WRONGTYPE).await;
    c.cmd(&["RPUSH", "s", "x"], WRONGTYPE).await;
    c.cmd(&["GET", "s"], "$1\r\nv\r\n").await;
}

#[tokio::test]
async fn get_on_a_list_key_is_wrongtype() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "l", "a"], ":1\r\n").await;
    c.cmd(&["GET", "l"], WRONGTYPE).await;
    c.cmd(&["EXISTS", "l"], ":1\r\n").await;
}

#[tokio::test]
async fn set_overwrites_a_list() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "k", "a"], ":1\r\n").await;
    c.cmd(&["SET", "k", "now-a-string"], "+OK\r\n").await;
    c.cmd(&["GET", "k"], "$12\r\nnow-a-string\r\n").await;
    c.cmd(&["LPUSH", "k", "a"], WRONGTYPE).await;
}

#[tokio::test]
async fn push_arity_errors() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["LPUSH"], "-ERR wrong number of arguments for 'lpush' command\r\n").await;
    c.cmd(&["LPUSH", "k"], "-ERR wrong number of arguments for 'lpush' command\r\n").await;
    c.cmd(&["RPUSH", "k"], "-ERR wrong number of arguments for 'rpush' command\r\n").await;
    // Nothing was created by the failed attempts.
    c.cmd(&["EXISTS", "k"], ":0\r\n").await;
}

#[tokio::test]
async fn lists_are_per_database() {
    let addr = start().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    b.cmd(&["SELECT", "3"], "+OK\r\n").await;
    a.cmd(&["RPUSH", "l", "x"], ":1\r\n").await;
    b.cmd(&["RPUSH", "l", "y"], ":1\r\n").await;
    a.cmd(&["RPUSH", "l", "z"], ":2\r\n").await;
}

#[tokio::test]
async fn concurrent_pushes_are_all_counted() {
    let addr = start().await;
    let mut tasks = Vec::new();
    for _ in 0..32 {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            // Each reply is a distinct length; read it ourselves.
            c.0.write_all(&encode(&["RPUSH", "l", "v"])).await.unwrap();
            let mut line = Vec::new();
            let mut byte = [0u8; 1];
            while !line.ends_with(b"\r\n") {
                c.0.read_exact(&mut byte).await.unwrap();
                line.push(byte[0]);
            }
            String::from_utf8(line).unwrap()
        }));
    }
    let mut lengths = Vec::new();
    for task in tasks {
        let reply = task.await.unwrap();
        lengths.push(reply.trim_start_matches(':').trim_end().parse::<u32>().unwrap());
    }
    lengths.sort_unstable();
    // The actor serializes pushes: lengths 1..=32 each appear exactly once.
    assert_eq!(lengths, (1..=32).collect::<Vec<u32>>());
}
