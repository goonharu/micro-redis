//! Integration tests for BLPOP / BRPOP over real TCP: serving, timeouts,
//! disconnects (D2d), input while blocked (D4c), argument errors (S4, D2h).
//! Timeouts are short and real (D5d).
// Allowed in test files only (D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use micro_redis::server::{self, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

/// Long enough for a command to reach its DB actor before the next step.
const SETTLE: Duration = Duration::from_millis(50);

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

fn popped(key: &str, value: &str) -> String {
    format!("*2\r\n${}\r\n{key}\r\n${}\r\n{value}\r\n", key.len(), value.len())
}

const NULL_ARRAY: &str = "*-1\r\n";

struct Client(TcpStream);

impl Client {
    async fn connect(addr: SocketAddr) -> Self {
        Self(TcpStream::connect(addr).await.unwrap())
    }

    async fn send(&mut self, parts: &[&str]) {
        self.0.write_all(&encode(parts)).await.unwrap();
    }

    async fn expect(&mut self, expected: &str) {
        let mut buf = vec![0u8; expected.len()];
        timeout(Duration::from_secs(5), self.0.read_exact(&mut buf))
            .await
            .expect("timed out waiting for reply")
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&buf), expected);
    }

    async fn cmd(&mut self, parts: &[&str], expected: &str) {
        self.send(parts).await;
        self.expect(expected).await;
    }

    /// Nothing arrives for `wait`: the client is still blocked.
    async fn expect_silence(&mut self, wait: Duration) {
        let mut byte = [0u8; 1];
        let read = timeout(wait, self.0.read(&mut byte)).await;
        assert!(read.is_err(), "expected no reply, got {read:?}");
    }

    async fn expect_closed(&mut self) {
        let mut byte = [0u8; 1];
        let read = timeout(Duration::from_secs(5), self.0.read(&mut byte)).await;
        assert_eq!(read.expect("timed out waiting for close").unwrap(), 0, "expected EOF");
    }
}

#[tokio::test]
async fn blpop_returns_at_once_when_the_list_has_elements() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["RPUSH", "k", "a", "b"], ":2\r\n").await;
    c.cmd(&["BLPOP", "k", "0"], &popped("k", "a")).await;
    c.cmd(&["BRPOP", "k", "0"], &popped("k", "b")).await;
    c.cmd(&["EXISTS", "k"], ":0\r\n").await;
}

#[tokio::test]
async fn a_blocked_client_is_served_by_a_push_from_another() {
    let addr = start().await;
    let mut waiter = Client::connect(addr).await;
    let mut pusher = Client::connect(addr).await;
    waiter.send(&["BLPOP", "k", "0"]).await;
    waiter.expect_silence(SETTLE).await;
    pusher.cmd(&["RPUSH", "k", "v"], ":1\r\n").await;
    waiter.expect(&popped("k", "v")).await;
    pusher.cmd(&["EXISTS", "k"], ":0\r\n").await;
}

#[tokio::test]
async fn brpop_waiter_takes_from_the_right() {
    let addr = start().await;
    let mut waiter = Client::connect(addr).await;
    let mut pusher = Client::connect(addr).await;
    waiter.send(&["BRPOP", "k", "0"]).await;
    sleep(SETTLE).await;
    pusher.cmd(&["RPUSH", "k", "a", "b", "c"], ":3\r\n").await;
    waiter.expect(&popped("k", "c")).await;
}

#[tokio::test]
async fn blpop_times_out_with_a_null_array() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    let started = Instant::now();
    c.cmd(&["BLPOP", "k", "0.2"], NULL_ARRAY).await;
    assert!(started.elapsed() >= Duration::from_millis(200));
    // The connection is usable afterwards.
    c.cmd(&["PING"], "+PONG\r\n").await;
}

#[tokio::test]
async fn a_client_can_block_again_after_timing_out() {
    // End to end for trap 3: a fired timer must not linger.
    let addr = start().await;
    let mut waiter = Client::connect(addr).await;
    let mut pusher = Client::connect(addr).await;
    waiter.cmd(&["BLPOP", "k", "0.1"], NULL_ARRAY).await;
    waiter.send(&["BLPOP", "k", "0"]).await;
    waiter.expect_silence(SETTLE).await;
    pusher.cmd(&["RPUSH", "k", "v"], ":1\r\n").await;
    waiter.expect(&popped("k", "v")).await;
}

#[tokio::test]
async fn waiters_are_served_first_come_first_served() {
    let addr = start().await;
    let mut first = Client::connect(addr).await;
    let mut second = Client::connect(addr).await;
    let mut pusher = Client::connect(addr).await;
    first.send(&["BLPOP", "k", "0"]).await;
    sleep(SETTLE).await;
    second.send(&["BLPOP", "k", "0"]).await;
    sleep(SETTLE).await;
    pusher.cmd(&["RPUSH", "k", "1", "2"], ":2\r\n").await;
    first.expect(&popped("k", "1")).await;
    second.expect(&popped("k", "2")).await;
}

#[tokio::test]
async fn a_disconnected_waiter_loses_no_element_d2d() {
    let addr = start().await;
    let mut gone = Client::connect(addr).await;
    gone.send(&["BLPOP", "k", "0"]).await;
    sleep(SETTLE).await;
    drop(gone);
    // Whether the push arrives before or after the Cancel, the element must
    // stay in the list.
    let mut pusher = Client::connect(addr).await;
    pusher.cmd(&["RPUSH", "k", "v"], ":1\r\n").await;
    pusher.cmd(&["BLPOP", "k", "0"], &popped("k", "v")).await;
}

#[tokio::test]
async fn a_push_right_after_a_disconnect_still_keeps_the_element_d2d() {
    // No pause between the disconnect and the push: exercises the race in
    // which the push may reach the actor before the Cancel.
    let addr = start().await;
    let mut pusher = Client::connect(addr).await;
    for round in 0..20 {
        let mut gone = Client::connect(addr).await;
        gone.send(&["BLPOP", "k", "0"]).await;
        sleep(Duration::from_millis(5)).await;
        drop(gone);
        let value = format!("v{round}");
        pusher.cmd(&["RPUSH", "k", &value], ":1\r\n").await;
        pusher.cmd(&["BLPOP", "k", "0"], &popped("k", &value)).await;
    }
}

#[tokio::test]
async fn commands_sent_while_blocked_run_after_the_reply_d4c() {
    let addr = start().await;
    let mut waiter = Client::connect(addr).await;
    let mut pusher = Client::connect(addr).await;
    let mut pipeline = encode(&["BLPOP", "k", "0"]);
    pipeline.extend(encode(&["PING"]));
    pipeline.extend(encode(&["SET", "x", "1"]));
    pipeline.extend(encode(&["GET", "x"]));
    waiter.0.write_all(&pipeline).await.unwrap();
    waiter.expect_silence(SETTLE).await;
    // The queued SET has not run yet.
    pusher.cmd(&["EXISTS", "x"], ":0\r\n").await;
    pusher.cmd(&["RPUSH", "k", "v"], ":1\r\n").await;
    let expected = format!("{}+PONG\r\n+OK\r\n$1\r\n1\r\n", popped("k", "v"));
    waiter.expect(&expected).await;
}

#[tokio::test]
async fn a_queued_blocking_command_blocks_in_its_turn() {
    let addr = start().await;
    let mut waiter = Client::connect(addr).await;
    let mut pusher = Client::connect(addr).await;
    let mut pipeline = encode(&["BLPOP", "a", "0"]);
    pipeline.extend(encode(&["BLPOP", "b", "0.1"]));
    waiter.0.write_all(&pipeline).await.unwrap();
    sleep(SETTLE).await;
    pusher.cmd(&["RPUSH", "a", "x"], ":1\r\n").await;
    waiter.expect(&popped("a", "x")).await;
    waiter.expect(NULL_ARRAY).await;
}

#[tokio::test]
async fn a_protocol_error_while_blocked_is_answered_in_order_then_closes() {
    let addr = start().await;
    let mut waiter = Client::connect(addr).await;
    let mut pusher = Client::connect(addr).await;
    let mut input = encode(&["BLPOP", "k", "0"]);
    input.extend(encode(&["PING"]));
    input.extend(b"garbage\r\n");
    waiter.0.write_all(&input).await.unwrap();
    waiter.expect_silence(SETTLE).await;
    pusher.cmd(&["RPUSH", "k", "v"], ":1\r\n").await;
    let expected = format!(
        "{}+PONG\r\n-ERR Protocol error: expected '*', got 'g'\r\n",
        popped("k", "v")
    );
    waiter.expect(&expected).await;
    waiter.expect_closed().await;
}

#[tokio::test]
async fn a_blocked_client_that_sent_garbage_then_left_loses_no_element_d4f() {
    // BUG-003: after a protocol error the connection stopped reading, so it
    // never saw the EOF and the element was handed to a dead client.
    let addr = start().await;
    let mut gone = Client::connect(addr).await;
    gone.send(&["BLPOP", "lost", "0"]).await;
    sleep(SETTLE).await;
    gone.0.write_all(b"!garbage\r\nmore garbage").await.unwrap();
    sleep(SETTLE).await;
    drop(gone);
    sleep(SETTLE).await;
    let mut pusher = Client::connect(addr).await;
    pusher.cmd(&["RPUSH", "lost", "precious"], ":1\r\n").await;
    pusher.cmd(&["EXISTS", "lost"], ":1\r\n").await;
}

/// Most commands a blocked client may send before it is disconnected (D4f).
const MAX_QUEUED: usize = 1024;

#[tokio::test]
async fn more_than_1024_commands_while_blocked_disconnect_the_client_d4f() {
    // BUG-003: with a full queue the connection stopped reading and never
    // saw the EOF. Now the client is dropped, and the element stays.
    let addr = start().await;
    let mut flooder = Client::connect(addr).await;
    let mut input = encode(&["BLPOP", "lost", "0"]);
    for _ in 0..=MAX_QUEUED {
        input.extend(encode(&["PING"]));
    }
    flooder.0.write_all(&input).await.unwrap();
    // Closed with no reply (EOF, or a reset since input was left unread).
    let mut buf = [0u8; 64];
    let read = timeout(Duration::from_secs(5), flooder.0.read(&mut buf)).await;
    match read.expect("timed out: the flooding client was not disconnected") {
        Ok(0) | Err(_) => {}
        Ok(n) => panic!("expected a close, got {:?}", String::from_utf8_lossy(&buf[..n])),
    }
    let mut pusher = Client::connect(addr).await;
    pusher.cmd(&["RPUSH", "lost", "precious"], ":1\r\n").await;
    pusher.cmd(&["EXISTS", "lost"], ":1\r\n").await;
}

#[tokio::test]
async fn exactly_1024_commands_while_blocked_are_all_answered_d4f() {
    let addr = start().await;
    let mut waiter = Client::connect(addr).await;
    let mut pusher = Client::connect(addr).await;
    let mut input = encode(&["BLPOP", "k", "0"]);
    for _ in 0..MAX_QUEUED {
        input.extend(encode(&["PING"]));
    }
    waiter.0.write_all(&input).await.unwrap();
    waiter.expect_silence(SETTLE).await;
    pusher.cmd(&["RPUSH", "k", "v"], ":1\r\n").await;
    let expected = popped("k", "v") + &"+PONG\r\n".repeat(MAX_QUEUED);
    waiter.expect(&expected).await;
    waiter.cmd(&["PING"], "+PONG\r\n").await;
}

#[tokio::test]
async fn blocking_uses_the_selected_database() {
    let addr = start().await;
    let mut waiter = Client::connect(addr).await;
    let mut other_db = Client::connect(addr).await;
    waiter.cmd(&["SELECT", "2"], "+OK\r\n").await;
    waiter.send(&["BLPOP", "k", "0.3"]).await;
    sleep(SETTLE).await;
    other_db.cmd(&["RPUSH", "k", "v"], ":1\r\n").await; // DB 0
    waiter.expect(NULL_ARRAY).await;
    other_db.cmd(&["EXISTS", "k"], ":1\r\n").await;
}

#[tokio::test]
async fn blpop_on_a_string_is_wrongtype() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "s", "v"], "+OK\r\n").await;
    c.cmd(
        &["BLPOP", "s", "0"],
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    )
    .await;
}

#[tokio::test]
async fn a_waiter_whose_earlier_key_became_a_string_gets_wrongtype_d2l() {
    // BUG-002, same replies as Redis 8.10.2: the SET wakes nobody, the push
    // answers the waiter with WRONGTYPE, and the element stays.
    let addr = start().await;
    let mut waiter = Client::connect(addr).await;
    let mut other = Client::connect(addr).await;
    waiter.send(&["BLPOP", "wa", "wb", "3"]).await;
    waiter.expect_silence(SETTLE).await;
    other.cmd(&["SET", "wa", "str"], "+OK\r\n").await;
    waiter.expect_silence(SETTLE).await;
    other.cmd(&["RPUSH", "wb", "x"], ":1\r\n").await;
    waiter.expect("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n").await;
    other.cmd(&["EXISTS", "wb"], ":1\r\n").await;
}

#[tokio::test]
async fn a_timeout_of_years_blocks_and_the_db_keeps_working_d2k() {
    // BUG-001: timeouts past DelayQueue's ~795-day limit used to kill the
    // DB actor.
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["SET", "before", "ok"], "+OK\r\n").await;
    let mut waiter = Client::connect(addr).await;
    waiter.send(&["BLPOP", "k", "100000000"]).await; // ~3.2 years
    waiter.expect_silence(SETTLE).await;
    let mut huge = Client::connect(addr).await;
    huge.send(&["BLPOP", "k", "9000000000000000"]).await; // Redis's range
    huge.expect_silence(SETTLE).await;
    c.cmd(&["GET", "before"], "$2\r\nok\r\n").await;
    c.cmd(&["RPUSH", "k", "a", "b"], ":2\r\n").await;
    waiter.expect(&popped("k", "a")).await;
    huge.expect(&popped("k", "b")).await;
}

#[tokio::test]
async fn argument_errors_s4_d2h() {
    let addr = start().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["BLPOP", "k"], "-ERR wrong number of arguments for 'blpop' command\r\n").await;
    c.cmd(
        &["BRPOP", "1", "2", "3", "4", "5", "6", "0"],
        "-ERR too many keys for 'brpop' command (max 5)\r\n",
    )
    .await;
    c.cmd(&["BLPOP", "k", "soon"], "-ERR timeout is not a float or out of range\r\n").await;
    c.cmd(&["BLPOP", "k", "-1"], "-ERR timeout is negative\r\n").await;
    c.cmd(&["BLPOP", "k", "inf"], "-ERR timeout is out of range\r\n").await;
    // Errors never block and keep the connection open.
    c.cmd(&["PING"], "+PONG\r\n").await;
}
