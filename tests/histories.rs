//! Concurrency tests over real TCP (D5c). Many clients run at once; every
//! operation is recorded as a Lecture 4-style history entry (client, invoke
//! time, response time, arguments, result) and the history is checked against
//! the required invariants:
//!
//! * conservation: every pushed element is popped exactly once (or, when
//!   clients vanish mid-flight, is accounted for by D2j);
//! * real-time order: a blocking pop that started after a push completed
//!   cannot time out while that element is still in the list;
//! * FIFO fairness: blocked clients on one key are served in arrival order.
//!
//! Intervals are measured from the client side (before the write, after the
//! full reply), so they contain the server-side linearization point and every
//! check below is sound: a violation means the server is not linearizable.
//! Full linearizability checking (Stateright) is the M10 bonus.
// Allowed in test files only (D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use micro_redis::server::{self, ServerConfig};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

/// Long enough for a command to reach its DB actor before the next step.
const SETTLE: Duration = Duration::from_millis(30);
const KEYS: [&str; 4] = ["k0", "k1", "k2", "k3"];

async fn start() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(server::run(listener, ServerConfig::default()));
    addr
}

// ---------------------------------------------------------------- history

// Fields not read by the checks still appear in failure messages via `Debug`.
#[allow(dead_code)]
#[derive(Debug, Clone)]
enum Call {
    Push { key: String, vals: Vec<String>, left: bool },
    Pop { keys: Vec<String>, left: bool, timeout_ms: u64 },
}

#[derive(Debug, Clone, PartialEq)]
enum Ret {
    Len(i64),
    Popped { key: String, val: String },
    TimedOut,
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
struct Op {
    client: usize,
    call: Call,
    ret: Ret,
    /// Nanoseconds since the test epoch, taken just before the request is written.
    invoke: u128,
    /// Nanoseconds since the test epoch, taken after the whole reply is read.
    response: u128,
}

#[derive(Clone)]
struct History {
    epoch: Instant,
    ops: Arc<Mutex<Vec<Op>>>,
}

impl History {
    fn new() -> Self {
        Self { epoch: Instant::now(), ops: Arc::new(Mutex::new(Vec::new())) }
    }

    fn now(&self) -> u128 {
        self.epoch.elapsed().as_nanos()
    }

    fn record(&self, op: Op) {
        self.ops.lock().unwrap().push(op);
    }

    fn snapshot(&self) -> Vec<Op> {
        self.ops.lock().unwrap().clone()
    }
}

// ------------------------------------------------------------ RESP client

#[allow(dead_code)]
#[derive(Debug)]
enum Reply {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Option<String>),
    Array(Vec<Reply>),
    NullArray,
}

struct Client {
    id: usize,
    stream: BufReader<TcpStream>,
}

impl Client {
    async fn connect(addr: SocketAddr, id: usize) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        Self { id, stream: BufReader::new(stream) }
    }

    async fn send(&mut self, parts: &[String]) {
        let mut out = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            out.extend_from_slice(format!("${}\r\n{part}\r\n", part.len()).as_bytes());
        }
        self.stream.get_mut().write_all(&out).await.unwrap();
    }

    async fn read_line(&mut self) -> String {
        let mut line = String::new();
        let n = timeout(Duration::from_secs(10), self.stream.read_line(&mut line))
            .await
            .expect("timed out waiting for a reply")
            .unwrap();
        assert!(n > 0, "server closed the connection");
        line.truncate(line.trim_end_matches("\r\n").len());
        line
    }

    /// One non-array reply (arrays here only hold bulk strings).
    async fn read_flat(&mut self) -> Reply {
        let line = self.read_line().await;
        let (tag, rest) = line.split_at(1);
        match tag {
            "+" => Reply::Simple(rest.to_string()),
            "-" => Reply::Error(rest.to_string()),
            ":" => Reply::Int(rest.parse().unwrap()),
            "$" => {
                let len: i64 = rest.parse().unwrap();
                if len < 0 {
                    return Reply::Bulk(None);
                }
                let mut buf = vec![0u8; len as usize + 2];
                self.stream.read_exact(&mut buf).await.unwrap();
                buf.truncate(len as usize);
                Reply::Bulk(Some(String::from_utf8(buf).unwrap()))
            }
            other => panic!("unexpected reply tag {other:?} in {line:?}"),
        }
    }

    async fn read_reply(&mut self) -> Reply {
        let peek = self.stream.fill_buf().await.unwrap();
        if peek.first() != Some(&b'*') {
            return self.read_flat().await;
        }
        let line = self.read_line().await;
        let n: i64 = line[1..].parse().unwrap();
        if n < 0 {
            return Reply::NullArray;
        }
        let mut items = Vec::new();
        for _ in 0..n {
            items.push(self.read_flat().await);
        }
        Reply::Array(items)
    }

    async fn ping(&mut self) {
        self.send(&["PING".to_string()]).await;
        assert!(matches!(self.read_reply().await, Reply::Simple(s) if s == "PONG"));
    }

    /// RPUSH / LPUSH, recorded in `history`.
    async fn push(&mut self, history: &History, left: bool, key: &str, vals: Vec<String>) -> i64 {
        let mut parts = vec![if left { "LPUSH" } else { "RPUSH" }.to_string(), key.to_string()];
        parts.extend(vals.iter().cloned());
        let invoke = history.now();
        self.send(&parts).await;
        let reply = self.read_reply().await;
        let response = history.now();
        let Reply::Int(len) = reply else { panic!("push replied {reply:?}") };
        history.record(Op {
            client: self.id,
            call: Call::Push { key: key.to_string(), vals, left },
            ret: Ret::Len(len),
            invoke,
            response,
        });
        len
    }

    /// BLPOP / BRPOP, recorded in `history`. `timeout_ms == 0` blocks forever.
    async fn pop(&mut self, history: &History, left: bool, keys: &[&str], timeout_ms: u64) -> Ret {
        let mut parts = vec![if left { "BLPOP" } else { "BRPOP" }.to_string()];
        parts.extend(keys.iter().map(|k| k.to_string()));
        parts.push(format!("{}", timeout_ms as f64 / 1000.0));
        let invoke = history.now();
        self.send(&parts).await;
        let reply = self.read_reply().await;
        let response = history.now();
        let ret = match reply {
            Reply::NullArray => Ret::TimedOut,
            Reply::Array(items) => match <[Reply; 2]>::try_from(items) {
                Ok([Reply::Bulk(Some(key)), Reply::Bulk(Some(val))]) => Ret::Popped { key, val },
                other => panic!("malformed pop reply {other:?}"),
            },
            other => panic!("pop replied {other:?}"),
        };
        history.record(Op {
            client: self.id,
            call: Call::Pop {
                keys: keys.iter().map(|k| k.to_string()).collect(),
                left,
                timeout_ms,
            },
            ret: ret.clone(),
            invoke,
            response,
        });
        ret
    }
}

// ------------------------------------------------------------------ rng

/// Tiny deterministic xorshift generator, so a failing run can be repeated.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// 1..=3 distinct keys, in random order.
    fn key_subset(&mut self) -> Vec<&'static str> {
        let mut pool = KEYS.to_vec();
        let n = 1 + self.below(3) as usize;
        let mut picked = Vec::new();
        for _ in 0..n {
            let i = self.below(pool.len() as u64) as usize;
            picked.push(pool.swap_remove(i));
        }
        picked
    }
}

// -------------------------------------------------------------- invariants

struct PushInfo {
    key: String,
    invoke: u128,
    response: u128,
}

/// Checks the history; returns every popped value with the index of the op
/// that popped it. At most `max_lost` pushed values may never have been popped
/// (conservation); it is 0 unless clients vanish, where D2j lets an element go
/// with a client that disappeared after the hand-over. Such never-popped
/// elements may be gone at any moment, so the real-time check ignores them
/// whenever `max_lost > 0`.
fn check(ops: &[Op], max_lost: usize) -> HashMap<String, usize> {
    // Index every pushed value (values are unique by construction).
    let mut pushed: HashMap<&str, PushInfo> = HashMap::new();
    for op in ops {
        if let (Call::Push { key, vals, .. }, Ret::Len(len)) = (&op.call, &op.ret) {
            assert!(*len >= vals.len() as i64, "push reply {len} shorter than its own batch: {op:?}");
            for v in vals {
                let info = PushInfo { key: key.clone(), invoke: op.invoke, response: op.response };
                assert!(pushed.insert(v, info).is_none(), "value {v} pushed twice");
            }
        }
    }

    // Conservation, part 1: every pop returns a real element, at most once,
    // from one of the keys it asked for, that was pushed before the pop ended.
    let mut popped: HashMap<String, usize> = HashMap::new();
    for (i, op) in ops.iter().enumerate() {
        let (Call::Pop { keys, .. }, Ret::Popped { key, val }) = (&op.call, &op.ret) else {
            continue;
        };
        assert!(keys.contains(key), "popped from a key it did not ask for: {op:?}");
        let info = pushed.get(val.as_str()).unwrap_or_else(|| panic!("popped unknown value {val}"));
        assert_eq!(&info.key, key, "value {val} came out of the wrong list");
        assert!(
            info.invoke < op.response,
            "value {val} was popped before its push was even invoked: {op:?}"
        );
        if let Some(prev) = popped.insert(val.clone(), i) {
            panic!("value {val} popped twice: {:?} and {op:?}", ops[prev]);
        }
    }

    // Conservation, part 2: nothing left behind.
    let missing: Vec<_> = pushed.keys().filter(|v| !popped.contains_key(**v)).collect();
    assert!(
        missing.len() <= max_lost,
        "{} elements were lost (allowed {max_lost}), e.g. {:?}",
        missing.len(),
        &missing[..missing.len().min(5)]
    );

    // Real-time order: a timeout needs every one of its keys empty at some
    // instant inside its interval. An element pushed (and acknowledged)
    // before the pop was invoked, and not popped by anyone who started after
    // this pop ended, is in the list for the whole interval.
    for op in ops {
        let (Call::Pop { keys, timeout_ms, .. }, Ret::TimedOut) = (&op.call, &op.ret) else {
            continue;
        };
        assert!(*timeout_ms > 0, "a timeout-0 pop returned a timeout: {op:?}");
        let waited = op.response - op.invoke;
        assert!(waited >= u128::from(*timeout_ms) * 1_000_000, "timed out early after {waited} ns: {op:?}");
        for (val, info) in &pushed {
            if !keys.contains(&info.key) || info.response >= op.invoke {
                continue;
            }
            let still_there = match popped.get(*val) {
                None => max_lost == 0,
                Some(&p) => ops[p].invoke > op.response,
            };
            assert!(!still_there, "real-time violation: {val} was in the list throughout, yet {op:?} timed out");
        }
    }
    popped
}

/// Pops everything left on the keys (50 ms timeout each round) via `client`.
async fn drain(client: &mut Client, history: &History) {
    loop {
        if client.pop(history, true, &KEYS, 50).await == Ret::TimedOut {
            break;
        }
    }
}

// ------------------------------------------------------------------ tests

/// Producers and consumers hammer four keys from many connections at once,
/// mixing LPUSH/RPUSH, BLPOP/BRPOP, multi-key waits and timeouts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_clients_conserve_elements_and_respect_real_time_order() {
    const PRODUCERS: usize = 8;
    const CONSUMERS: usize = 24;
    const PUSHES: usize = 150;

    let addr = start().await;
    let history = History::new();
    let done = Arc::new(AtomicBool::new(false));

    let mut consumers = Vec::new();
    for c in 0..CONSUMERS {
        let (history, done) = (history.clone(), done.clone());
        consumers.push(tokio::spawn(async move {
            let mut client = Client::connect(addr, 100 + c).await;
            let mut rng = Rng::new(100 + c as u64);
            loop {
                let keys = rng.key_subset();
                let left = rng.below(2) == 0;
                let ret = client.pop(&history, left, &keys, 150).await;
                if ret == Ret::TimedOut && done.load(Ordering::SeqCst) {
                    break;
                }
            }
        }));
    }

    let mut producers = Vec::new();
    for p in 0..PRODUCERS {
        let history = history.clone();
        producers.push(tokio::spawn(async move {
            let mut client = Client::connect(addr, p).await;
            let mut rng = Rng::new(p as u64);
            for seq in 0..PUSHES {
                let key = KEYS[rng.below(4) as usize];
                let n = 1 + rng.below(3);
                let vals = (0..n).map(|j| format!("p{p}-{seq}-{j}")).collect();
                client.push(&history, rng.below(2) == 0, key, vals).await;
                // Producers are slower than consumers, so most pops block.
                sleep(Duration::from_millis(1 + rng.below(3))).await;
            }
        }));
    }

    for p in producers {
        p.await.unwrap();
    }
    done.store(true, Ordering::SeqCst);
    for c in consumers {
        c.await.unwrap();
    }
    let mut drainer = Client::connect(addr, 999).await;
    drain(&mut drainer, &history).await;

    let ops = history.snapshot();
    let popped = check(&ops, 0);
    let blocked_then_served = ops
        .iter()
        .filter(|o| matches!(o.ret, Ret::Popped { .. }) && o.response - o.invoke > 5_000_000)
        .count();
    println!("{} ops, {} elements, {} pops that waited >5 ms", ops.len(), popped.len(), blocked_then_served);
}

/// Real-time order, deterministic shape: once a push has been acknowledged,
/// a pop started afterwards on another connection must find the element,
/// never a timeout — across many parallel client pairs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pop_started_after_an_acknowledged_push_never_times_out() {
    const PAIRS: usize = 32;
    const ROUNDS: usize = 20;

    let addr = start().await;
    let history = History::new();

    let mut tasks = Vec::new();
    for pair in 0..PAIRS {
        let history = history.clone();
        tasks.push(tokio::spawn(async move {
            // Each pair owns a key, so the element can only go to its popper.
            let key = format!("pair{pair}");
            let mut pusher = Client::connect(addr, pair).await;
            let mut popper = Client::connect(addr, 1000 + pair).await;
            for round in 0..ROUNDS {
                let val = format!("v{pair}-{round}");
                pusher.push(&history, round % 2 == 0, &key, vec![val.clone()]).await;
                let ret = popper.pop(&history, round % 3 == 0, &[&key], 2000).await;
                assert_eq!(ret, Ret::Popped { key: key.clone(), val });
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let popped = check(&history.snapshot(), 0);
    assert_eq!(popped.len(), PAIRS * ROUNDS);
}

impl Ret {
    fn popped(key: &str, val: &str) -> Self {
        Ret::Popped { key: key.to_string(), val: val.to_string() }
    }
}

/// FIFO fairness: on each key, waiters that blocked one after another are
/// served in that order, whether the elements arrive in one batch or one by
/// one. Many keys run in parallel on separate connections.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocked_waiters_are_served_in_arrival_order() {
    const KEYS_UNDER_TEST: usize = 8;
    const WAITERS: usize = 10;

    let addr = start().await;
    let history = History::new();

    let mut key_tasks = Vec::new();
    for k in 0..KEYS_UNDER_TEST {
        let history = history.clone();
        key_tasks.push(tokio::spawn(async move {
            let key = format!("fifo{k}");
            let batch = k % 2 == 0;
            // Waiters block one at a time, SETTLE apart, so arrival order is known.
            let mut waiters = Vec::new();
            for w in 0..WAITERS {
                let history = history.clone();
                let key = key.clone();
                let id = 10_000 + k * 100 + w;
                waiters.push(tokio::spawn(async move {
                    let mut client = Client::connect(addr, id).await;
                    client.pop(&history, w % 2 == 0, &[&key], 0).await
                }));
                sleep(SETTLE).await;
            }
            let mut pusher = Client::connect(addr, 20_000 + k).await;
            let vals: Vec<String> = (0..WAITERS).map(|i| format!("f{k}-{i}")).collect();
            if batch {
                // One RPUSH: element i is at index i, and each waiter takes
                // the head or tail depending on its side, so use only the
                // *count* of waiters served; order is checked below.
                pusher.push(&history, false, &key, vals).await;
            } else {
                for v in vals {
                    pusher.push(&history, false, &key, vec![v]).await;
                }
            }
            for w in waiters {
                w.await.unwrap();
            }
        }));
    }
    for t in key_tasks {
        t.await.unwrap();
    }

    let ops = history.snapshot();
    check(&ops, 0);

    for k in 0..KEYS_UNDER_TEST {
        let key = format!("fifo{k}");
        let mut waiters: Vec<&Op> = ops
            .iter()
            .filter(|o| matches!(&o.call, Call::Pop { keys, .. } if keys[0] == key))
            .collect();
        waiters.sort_by_key(|o| o.invoke);
        // Waiters were started SETTLE apart, so invoke order is arrival order.
        for pair in waiters.windows(2) {
            assert!(pair[1].invoke - pair[0].invoke > 1_000_000, "waiters not separated enough to know their order");
        }
        let served: Vec<&Ret> = waiters.iter().map(|o| &o.ret).collect();
        if k % 2 == 1 {
            // One element at a time: each push serves the head waiter, so
            // waiter i receives element i, whichever side it pops from.
            let expected: Vec<Ret> = (0..WAITERS).map(|i| Ret::popped(&key, &format!("f{k}-{i}"))).collect();
            let got: Vec<String> = served.iter().map(|r| format!("{r:?}")).collect();
            let want: Vec<String> = expected.iter().map(|r| format!("{r:?}")).collect();
            assert_eq!(got, want, "key {key}: waiters served out of arrival order");
        } else {
            // One batch of 10: waiters are served in order, each popping from
            // its own side of what is left. Replay that to get the expectation.
            let mut list: std::collections::VecDeque<String> = (0..WAITERS).map(|i| format!("f{k}-{i}")).collect();
            for (w, got) in served.iter().enumerate() {
                let val = if w % 2 == 0 { list.pop_front() } else { list.pop_back() }.unwrap();
                assert_eq!(format!("{got:?}"), format!("{:?}", Ret::popped(&key, &val)), "key {key}: waiter {w} out of order");
            }
        }
    }
}

/// D2d + D2j under load: clients vanish while blocked, concurrently with
/// pushes. No element is ever duplicated; an element can only be missing if it
/// was handed to a client that vanished before reading it, and each such
/// client can take at most one. The server stays healthy throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vanishing_clients_lose_at_most_one_element_each() {
    const VICTIMS: usize = 40;
    const PUSHES: usize = 300;

    let addr = start().await;
    let history = History::new();
    let done = Arc::new(AtomicBool::new(false));

    // Survivors keep consuming for the whole run.
    let mut survivors = Vec::new();
    for s in 0..4 {
        let (history, done) = (history.clone(), done.clone());
        survivors.push(tokio::spawn(async move {
            let mut client = Client::connect(addr, 100 + s).await;
            loop {
                let ret = client.pop(&history, s % 2 == 0, &["d"], 150).await;
                if ret == Ret::TimedOut && done.load(Ordering::SeqCst) {
                    break;
                }
            }
        }));
    }

    // Victims block on the same key, then drop the socket without reading.
    let mut victims = Vec::new();
    for v in 0..VICTIMS {
        victims.push(tokio::spawn(async move {
            let mut rng = Rng::new(500 + v as u64);
            sleep(Duration::from_millis(rng.below(150))).await;
            let mut client = Client::connect(addr, 500 + v).await;
            client.send(&["BLPOP".into(), "d".into(), "0".into()]).await;
            sleep(Duration::from_millis(rng.below(40))).await;
            drop(client);
        }));
    }

    let pusher_history = history.clone();
    let pusher = tokio::spawn(async move {
        let mut client = Client::connect(addr, 0).await;
        for seq in 0..PUSHES {
            client.push(&pusher_history, false, "d", vec![format!("d-{seq}")]).await;
            sleep(Duration::from_millis(1)).await;
        }
    });

    pusher.await.unwrap();
    for v in victims {
        v.await.unwrap();
    }
    done.store(true, Ordering::SeqCst);
    for s in survivors {
        s.await.unwrap();
    }
    let mut drainer = Client::connect(addr, 999).await;
    drain(&mut drainer, &history).await;
    drainer.ping().await;

    let ops = history.snapshot();
    let popped = check(&ops, VICTIMS);
    let lost = PUSHES - popped.len();
    assert!(lost <= VICTIMS, "{lost} elements missing but only {VICTIMS} clients vanished");
    // Everything missing must be accounted for: nothing is still in the list.
    let mut probe = Client::connect(addr, 1_000_000).await;
    let leftover = probe.pop(&history, true, &["d"], 50).await;
    assert_eq!(leftover, Ret::TimedOut, "the list should be empty after the drain");
    println!("{lost} of {PUSHES} elements went with vanished clients (D2j)");
}

// ------------------------------------------- the checker catches violations

fn push_op(val: &str, invoke: u128, response: u128) -> Op {
    Op {
        client: 0,
        call: Call::Push { key: "k".into(), vals: vec![val.into()], left: false },
        ret: Ret::Len(1),
        invoke,
        response,
    }
}

fn pop_op(ret: Ret, invoke: u128, response: u128) -> Op {
    Op { client: 1, call: Call::Pop { keys: vec!["k".into()], left: true, timeout_ms: 100 }, ret, invoke, response }
}

#[test]
fn checker_accepts_a_valid_history() {
    let ops = [push_op("a", 0, 10), pop_op(Ret::popped("k", "a"), 5, 20)];
    check(&ops, 0);
}

#[test]
#[should_panic(expected = "lost")]
fn checker_flags_a_lost_element() {
    check(&[push_op("a", 0, 10)], 0);
}

#[test]
#[should_panic(expected = "popped twice")]
fn checker_flags_a_duplicated_element() {
    let ops = [
        push_op("a", 0, 10),
        pop_op(Ret::popped("k", "a"), 20, 30),
        pop_op(Ret::popped("k", "a"), 40, 50),
    ];
    check(&ops, 0);
}

#[test]
#[should_panic(expected = "real-time violation")]
fn checker_flags_a_timeout_after_an_acknowledged_push() {
    // The push finished at 10; the pop started at 20 and timed out although
    // "a" was only popped at 500_000_000, long after the timed-out pop ended.
    let ops = [
        push_op("a", 0, 10),
        pop_op(Ret::TimedOut, 20, 200_000_000),
        pop_op(Ret::popped("k", "a"), 500_000_000, 500_000_100),
    ];
    check(&ops, 0);
}
