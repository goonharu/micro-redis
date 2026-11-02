//! Core tests for blocking pops (D2a–D2d): immediate pops, FIFO serving,
//! timeouts, cancels, dead clients, and a randomized simulation that checks
//! conservation and FIFO against a reference model after every step (D5c).
//! Time is a parameter, so nothing here waits (D5d).

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::oneshot::{self, error::TryRecvError};

use super::*;

/// Client id used for pushes; pushers never block.
const PUSHER: ClientId = 1_000_000;

type Answer = oneshot::Receiver<Frame>;

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

fn bs(items: &[&str]) -> Vec<Bytes> {
    items.iter().map(|s| b(s)).collect()
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// `[key, value]`, the reply of a successful BLPOP / BRPOP.
fn popped(key: &str, value: &str) -> Frame {
    Frame::Array(vec![Frame::Bulk(b(key)), Frame::Bulk(b(value))])
}

fn push(db: &mut Db, side: Side, key: &str, values: &[&str], now: Instant) -> (Frame, TimerChanges) {
    let (reply, mut answer) = oneshot::channel();
    let command = Command::Push { key: b(key), side, values: bs(values) };
    let timers = db.execute(PUSHER, command, reply, now);
    (answer.try_recv().expect("a push replies at once"), timers)
}

fn bpop(
    db: &mut Db,
    client: ClientId,
    side: Side,
    keys: &[&str],
    timeout: Option<Duration>,
    now: Instant,
) -> (Answer, TimerChanges) {
    let (reply, answer) = oneshot::channel();
    let command = Command::BlockingPop { keys: bs(keys), side, timeout };
    let timers = db.execute(client, command, reply, now);
    (answer, timers)
}

fn set(db: &mut Db, key: &str, value: &str, now: Instant) -> Frame {
    let (reply, mut answer) = oneshot::channel();
    db.execute(PUSHER, Command::Set { key: b(key), value: b(value) }, reply, now);
    answer.try_recv().expect("SET replies at once")
}

/// The client has no reply yet.
fn assert_waiting(answer: &mut Answer) {
    assert_eq!(answer.try_recv(), Err(TryRecvError::Empty), "expected the client to still wait");
}

fn reply_of(answer: &mut Answer) -> Frame {
    answer.try_recv().expect("expected a reply")
}

/// The list at `key`; empty when the key does not exist.
fn list_of(db: &Db, key: &str) -> Vec<Bytes> {
    match db.data.get(&b(key)) {
        Some(Value::List(list)) => list.iter().cloned().collect(),
        Some(Value::String(_)) => panic!("{key} holds a string"),
        None => Vec::new(),
    }
}

fn started(client: ClientId, deadline: Instant) -> TimerChanges {
    TimerChanges { start: Some((client, deadline)), stop: Vec::new() }
}

fn stopped(clients: &[ClientId]) -> TimerChanges {
    TimerChanges { start: None, stop: clients.to_vec() }
}

/// The structural invariants documented on [`Db`].
fn check_invariants(db: &Db) {
    for (key, value) in &db.data {
        if let Value::List(list) = value {
            assert!(!list.is_empty(), "empty list at {key:?}");
        }
    }
    for (key, queue) in &db.queues {
        assert!(!queue.is_empty(), "empty queue kept for {key:?}");
        let distinct: HashSet<_> = queue.iter().collect();
        assert_eq!(distinct.len(), queue.len(), "duplicate id in queue {key:?}");
        for id in queue {
            let waiter = db.waiters.get(id).unwrap_or_else(|| panic!("stale id {id} in queue {key:?}"));
            assert!(waiter.keys.contains(key), "id {id} queued on a key it does not wait for");
        }
        assert!(
            !matches!(db.data.get(key), Some(Value::List(_))),
            "{key:?} has both waiters and elements"
        );
    }
    for (id, waiter) in &db.waiters {
        let distinct: HashSet<_> = waiter.keys.iter().collect();
        assert_eq!(distinct.len(), waiter.keys.len(), "waiter {id} has duplicate keys");
        for key in &waiter.keys {
            assert!(
                db.queues.get(key).is_some_and(|q| q.contains(id)),
                "waiter {id} missing from the queue of {key:?}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Immediate pops: an element is ready, nothing blocks.
// ---------------------------------------------------------------------------

#[test]
fn blpop_pops_from_the_left_of_a_non_empty_list() {
    let mut db = Db::new();
    let t0 = Instant::now();
    push(&mut db, Side::Right, "k", &["a", "b"], t0);
    let (mut answer, timers) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    assert_eq!(reply_of(&mut answer), popped("k", "a"));
    assert_eq!(timers, TimerChanges::default());
    assert_eq!(list_of(&db, "k"), bs(&["b"]));
    check_invariants(&db);
}

#[test]
fn brpop_pops_from_the_right() {
    let mut db = Db::new();
    let t0 = Instant::now();
    push(&mut db, Side::Right, "k", &["a", "b"], t0);
    let (mut answer, _) = bpop(&mut db, 1, Side::Right, &["k"], None, t0);
    assert_eq!(reply_of(&mut answer), popped("k", "b"));
    assert_eq!(list_of(&db, "k"), bs(&["a"]));
}

#[test]
fn pop_takes_the_first_non_empty_key_in_argument_order() {
    let mut db = Db::new();
    let t0 = Instant::now();
    push(&mut db, Side::Right, "y", &["from-y"], t0);
    push(&mut db, Side::Right, "z", &["from-z"], t0);
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["x", "z", "y"], None, t0);
    assert_eq!(reply_of(&mut answer), popped("z", "from-z"));
    assert_eq!(list_of(&db, "y"), bs(&["from-y"]));
}

#[test]
fn popping_the_last_element_deletes_the_key() {
    let mut db = Db::new();
    let t0 = Instant::now();
    push(&mut db, Side::Left, "k", &["only"], t0);
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    assert_eq!(reply_of(&mut answer), popped("k", "only"));
    assert!(!db.data.contains_key(&b("k")), "empty lists must not exist (D2b)");
    check_invariants(&db);
}

#[test]
fn pop_on_a_string_key_is_wrongtype_and_does_not_block() {
    let mut db = Db::new();
    let t0 = Instant::now();
    set(&mut db, "s", "v", t0);
    let (mut answer, timers) = bpop(&mut db, 1, Side::Left, &["s"], Some(ms(100)), t0);
    assert_eq!(reply_of(&mut answer), Frame::Error(WRONGTYPE.into()));
    assert_eq!(timers, TimerChanges::default());
    assert!(db.waiters.is_empty() && db.queues.is_empty());
}

#[test]
fn keys_are_checked_in_order_for_wrongtype() {
    // As Redis: the first key that exists decides. A non-empty list before
    // the string wins; a missing key before the string does not.
    let mut db = Db::new();
    let t0 = Instant::now();
    set(&mut db, "s", "v", t0);
    push(&mut db, Side::Right, "l", &["x"], t0);
    let (mut first, _) = bpop(&mut db, 1, Side::Left, &["l", "s"], None, t0);
    assert_eq!(reply_of(&mut first), popped("l", "x"));
    let (mut second, _) = bpop(&mut db, 2, Side::Left, &["missing", "s"], None, t0);
    assert_eq!(reply_of(&mut second), Frame::Error(WRONGTYPE.into()));
    assert!(db.waiters.is_empty());
}

#[test]
fn immediate_pop_for_a_gone_client_puts_the_element_back() {
    // D2d: the client vanished while its BLPOP was in flight.
    let mut db = Db::new();
    let t0 = Instant::now();
    push(&mut db, Side::Right, "k", &["a", "b"], t0);
    let (reply, answer) = oneshot::channel();
    drop(answer);
    let command = Command::BlockingPop { keys: bs(&["k"]), side: Side::Left, timeout: None };
    let timers = db.execute(1, command, reply, t0);
    assert_eq!(timers, TimerChanges::default());
    assert_eq!(list_of(&db, "k"), bs(&["a", "b"]), "element restored to the same end");
    check_invariants(&db);
}

// ---------------------------------------------------------------------------
// Blocking and serving (D2a, D2b).
// ---------------------------------------------------------------------------

#[test]
fn pop_on_missing_keys_blocks_and_starts_a_timer() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, timers) = bpop(&mut db, 7, Side::Left, &["a", "b"], Some(ms(500)), t0);
    assert_waiting(&mut answer);
    assert_eq!(timers, started(7, t0 + ms(500)));
    assert_eq!(db.waiters.len(), 1);
    check_invariants(&db);
}

#[test]
fn timeout_zero_blocks_forever_without_a_timer() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, timers) = bpop(&mut db, 7, Side::Left, &["k"], None, t0);
    assert_waiting(&mut answer);
    assert_eq!(timers, TimerChanges::default());
}

#[test]
fn a_huge_timeout_waits_forever_instead_of_overflowing() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, timers) = bpop(&mut db, 7, Side::Left, &["k"], Some(Duration::MAX), t0);
    assert_waiting(&mut answer);
    assert_eq!(timers, TimerChanges::default());
}

#[test]
fn push_replies_length_before_serving_then_serves_the_waiter() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["k"], Some(ms(500)), t0);
    let (reply, timers) = push(&mut db, Side::Left, "k", &["a"], t0);
    assert_eq!(reply, Frame::Integer(1), "length after the push, before serving");
    assert_eq!(reply_of(&mut answer), popped("k", "a"));
    assert_eq!(timers, stopped(&[1]));
    assert!(!db.data.contains_key(&b("k")), "served the last element, key deleted");
    assert!(db.waiters.is_empty());
    check_invariants(&db);
}

#[test]
fn one_push_of_several_values_serves_several_waiters_in_fifo_order() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut first, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    let (mut second, _) = bpop(&mut db, 2, Side::Left, &["k"], None, t0);
    let (reply, timers) = push(&mut db, Side::Right, "k", &["a", "b", "c"], t0);
    assert_eq!(reply, Frame::Integer(3));
    assert_eq!(reply_of(&mut first), popped("k", "a"));
    assert_eq!(reply_of(&mut second), popped("k", "b"));
    assert_eq!(timers, stopped(&[1, 2]));
    assert_eq!(list_of(&db, "k"), bs(&["c"]));
    check_invariants(&db);
}

#[test]
fn waiters_are_served_in_arrival_order_across_pushes() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let mut answers: Vec<(ClientId, Answer)> = Vec::new();
    // Ids deliberately out of numeric order: FIFO is arrival order, not id order.
    for client in [5, 3, 9, 1] {
        answers.push((client, bpop(&mut db, client, Side::Left, &["k"], None, t0).0));
    }
    for (i, (client, answer)) in answers.iter_mut().enumerate() {
        let value = format!("v{i}");
        let (_, timers) = push(&mut db, Side::Right, "k", &[&value], t0);
        assert_eq!(reply_of(answer), popped("k", &value));
        assert_eq!(timers, stopped(&[*client]));
    }
}

#[test]
fn serving_stops_when_the_list_is_empty() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut first, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    let (mut second, _) = bpop(&mut db, 2, Side::Left, &["k"], None, t0);
    let (mut third, _) = bpop(&mut db, 3, Side::Left, &["k"], None, t0);
    push(&mut db, Side::Right, "k", &["a"], t0);
    assert_eq!(reply_of(&mut first), popped("k", "a"));
    assert_waiting(&mut second);
    assert_waiting(&mut third);
    check_invariants(&db);
    push(&mut db, Side::Right, "k", &["b"], t0);
    assert_eq!(reply_of(&mut second), popped("k", "b"));
    assert_waiting(&mut third);
}

#[test]
fn each_waiter_pops_from_its_own_side() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut left, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    let (mut right, _) = bpop(&mut db, 2, Side::Right, &["k"], None, t0);
    push(&mut db, Side::Right, "k", &["a", "b", "c"], t0);
    assert_eq!(reply_of(&mut left), popped("k", "a"));
    assert_eq!(reply_of(&mut right), popped("k", "c"));
    assert_eq!(list_of(&db, "k"), bs(&["b"]));
}

#[test]
fn a_waiter_sees_lpush_values_in_list_order() {
    // The push completes fully before serving (D2b): LPUSH a b c gives
    // [c, b, a], so a BLPOP waiter gets c.
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    push(&mut db, Side::Left, "k", &["a", "b", "c"], t0);
    assert_eq!(reply_of(&mut answer), popped("k", "c"));
    assert_eq!(list_of(&db, "k"), bs(&["b", "a"]));
}

#[test]
fn a_waiter_on_several_keys_is_served_by_a_push_to_any_of_them() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["x", "y", "z"], None, t0);
    push(&mut db, Side::Right, "y", &["v"], t0);
    assert_eq!(reply_of(&mut answer), popped("y", "v"), "reply names the key popped from");
}

#[test]
fn a_served_waiter_leaves_all_its_queues() {
    // Eager removal (D2a): no stale id may catch a later push.
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["x", "y"], None, t0);
    push(&mut db, Side::Right, "x", &["first"], t0);
    assert_eq!(reply_of(&mut answer), popped("x", "first"));
    assert!(db.queues.is_empty() && db.waiters.is_empty());
    let (_, timers) = push(&mut db, Side::Right, "y", &["second"], t0);
    assert_eq!(timers, TimerChanges::default());
    assert_eq!(list_of(&db, "y"), bs(&["second"]));
    check_invariants(&db);
}

#[test]
fn fifo_is_per_key_with_multi_key_waiters() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut a, _) = bpop(&mut db, 1, Side::Left, &["x", "y"], None, t0);
    let (mut bb, _) = bpop(&mut db, 2, Side::Left, &["y"], None, t0);
    let (mut c, _) = bpop(&mut db, 3, Side::Left, &["x"], None, t0);
    push(&mut db, Side::Right, "y", &["y1"], t0);
    assert_eq!(reply_of(&mut a), popped("y", "y1"), "1 arrived first on y");
    push(&mut db, Side::Right, "x", &["x1"], t0);
    assert_eq!(reply_of(&mut c), popped("x", "x1"), "1 left x's queue when served");
    assert_waiting(&mut bb);
    push(&mut db, Side::Right, "y", &["y2"], t0);
    assert_eq!(reply_of(&mut bb), popped("y", "y2"));
    check_invariants(&db);
}

#[test]
fn duplicate_keys_in_one_pop_are_registered_once() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["k", "k", "k"], None, t0);
    check_invariants(&db);
    push(&mut db, Side::Right, "k", &["a", "b"], t0);
    assert_eq!(reply_of(&mut answer), popped("k", "a"));
    assert_eq!(list_of(&db, "k"), bs(&["b"]), "served once, not once per listed key");
}

#[test]
fn a_push_to_another_key_wakes_nobody() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    let (_, timers) = push(&mut db, Side::Right, "other", &["a"], t0);
    assert_waiting(&mut answer);
    assert_eq!(timers, TimerChanges::default());
    assert_eq!(list_of(&db, "other"), bs(&["a"]));
}

#[test]
fn only_pushes_wake_waiters() {
    // A SET on a key with waiters does not wake them, and a later push is
    // WRONGTYPE, which wakes nobody either (D2b).
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    assert_eq!(set(&mut db, "k", "s", t0), Frame::Simple("OK".into()));
    assert_waiting(&mut answer);
    let (reply, timers) = push(&mut db, Side::Left, "k", &["a"], t0);
    assert_eq!(reply, Frame::Error(WRONGTYPE.into()));
    assert_eq!(timers, TimerChanges::default());
    assert_waiting(&mut answer);
    check_invariants(&db);
}

// ---------------------------------------------------------------------------
// Re-scanning a waiter's keys when serving it (D2l, BUG-002). Expected
// replies were checked against Redis 8.10.2.
// ---------------------------------------------------------------------------

#[test]
fn a_waiter_whose_earlier_key_became_a_string_gets_wrongtype_at_the_push() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["wa", "wb"], Some(ms(3000)), t0);
    assert_eq!(set(&mut db, "wa", "str", t0), Frame::Simple("OK".into()));
    assert_waiting(&mut answer); // the SET wakes nobody (D2b)
    let (reply, timers) = push(&mut db, Side::Right, "wb", &["x"], t0);
    assert_eq!(reply, Frame::Integer(1));
    assert_eq!(reply_of(&mut answer), Frame::Error(WRONGTYPE.into()));
    assert_eq!(timers, stopped(&[1]), "the waiter is removed");
    assert_eq!(list_of(&db, "wb"), bs(&["x"]), "the element stays");
    assert!(db.waiters.is_empty() && db.queues.is_empty());
    check_invariants(&db);
}

#[test]
fn after_a_wrongtype_waiter_the_next_waiter_is_served() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut first, _) = bpop(&mut db, 1, Side::Left, &["wa", "wb"], None, t0);
    let (mut second, _) = bpop(&mut db, 2, Side::Left, &["wb"], None, t0);
    set(&mut db, "wa", "str", t0);
    let (reply, timers) = push(&mut db, Side::Right, "wb", &["x"], t0);
    assert_eq!(reply, Frame::Integer(1));
    assert_eq!(reply_of(&mut first), Frame::Error(WRONGTYPE.into()));
    assert_eq!(reply_of(&mut second), popped("wb", "x"));
    assert_eq!(timers, stopped(&[1, 2]));
    assert!(!db.data.contains_key(&b("wb")));
    check_invariants(&db);
}

#[test]
fn a_string_at_a_later_key_does_not_stop_serving_from_an_earlier_one() {
    // Keys in argument order (D2g): the pushed key comes first, so it decides.
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["wa", "wb"], None, t0);
    set(&mut db, "wb", "str", t0);
    push(&mut db, Side::Right, "wa", &["x"], t0);
    assert_eq!(reply_of(&mut answer), popped("wa", "x"));
    check_invariants(&db);
}

#[test]
fn a_wrongtype_waiter_that_is_gone_loses_nothing() {
    let mut db = Db::new();
    let t0 = Instant::now();
    drop(bpop(&mut db, 1, Side::Left, &["wa", "wb"], None, t0).0);
    set(&mut db, "wa", "str", t0);
    let (_, timers) = push(&mut db, Side::Right, "wb", &["x"], t0);
    assert_eq!(timers, stopped(&[1]));
    assert_eq!(list_of(&db, "wb"), bs(&["x"]));
    check_invariants(&db);
}

// ---------------------------------------------------------------------------
// Timeouts (D2c).
// ---------------------------------------------------------------------------

#[test]
fn time_out_before_the_deadline_does_nothing() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["k"], Some(ms(100)), t0);
    assert!(!db.time_out(1, t0 + ms(99)));
    assert_waiting(&mut answer);
    check_invariants(&db);
}

#[test]
fn time_out_at_the_deadline_replies_null_array_and_removes_the_waiter() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["x", "y"], Some(ms(100)), t0);
    assert!(db.time_out(1, t0 + ms(100)));
    assert_eq!(reply_of(&mut answer), Frame::NullArray);
    assert!(db.waiters.is_empty() && db.queues.is_empty());
    push(&mut db, Side::Right, "y", &["kept"], t0 + ms(101));
    assert_eq!(list_of(&db, "y"), bs(&["kept"]));
}

#[test]
fn time_out_for_an_unknown_or_already_served_client_is_ignored() {
    let mut db = Db::new();
    let t0 = Instant::now();
    assert!(!db.time_out(42, t0));
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["k"], Some(ms(100)), t0);
    push(&mut db, Side::Right, "k", &["a"], t0);
    assert_eq!(reply_of(&mut answer), popped("k", "a"));
    assert!(!db.time_out(1, t0 + ms(100)), "a stale timer must not fire");
}

#[test]
fn a_stale_timer_does_not_cut_short_the_clients_next_wait() {
    // Client 1 is served, then blocks again with a longer timeout; its old
    // deadline passing must not time out the new wait.
    let mut db = Db::new();
    let t0 = Instant::now();
    let (_first, _) = bpop(&mut db, 1, Side::Left, &["k"], Some(ms(100)), t0);
    push(&mut db, Side::Right, "k", &["a"], t0);
    let (mut second, timers) = bpop(&mut db, 1, Side::Left, &["k"], Some(ms(500)), t0 + ms(10));
    assert_eq!(timers, started(1, t0 + ms(510)));
    assert!(!db.time_out(1, t0 + ms(100)));
    assert_waiting(&mut second);
}

#[test]
fn a_timed_out_waiter_keeps_the_others_in_fifo_order() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut first, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    let (mut second, _) = bpop(&mut db, 2, Side::Left, &["k"], Some(ms(10)), t0);
    let (mut third, _) = bpop(&mut db, 3, Side::Left, &["k"], None, t0);
    assert!(db.time_out(2, t0 + ms(10)));
    assert_eq!(reply_of(&mut second), Frame::NullArray);
    push(&mut db, Side::Right, "k", &["a", "b"], t0 + ms(20));
    assert_eq!(reply_of(&mut first), popped("k", "a"));
    assert_eq!(reply_of(&mut third), popped("k", "b"));
}

// ---------------------------------------------------------------------------
// Disconnects (D2d).
// ---------------------------------------------------------------------------

#[test]
fn cancel_removes_the_waiter_from_all_its_keys() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (_answer, _) = bpop(&mut db, 1, Side::Left, &["x", "y"], Some(ms(100)), t0);
    assert!(db.cancel(1));
    assert!(db.waiters.is_empty() && db.queues.is_empty());
    push(&mut db, Side::Right, "x", &["kept"], t0);
    assert_eq!(list_of(&db, "x"), bs(&["kept"]));
}

#[test]
fn a_late_cancel_is_ignored() {
    let mut db = Db::new();
    let t0 = Instant::now();
    assert!(!db.cancel(42), "never blocked");
    let (mut answer, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    push(&mut db, Side::Right, "k", &["a", "b"], t0);
    assert_eq!(reply_of(&mut answer), popped("k", "a"));
    assert!(!db.cancel(1), "already served");
    assert_eq!(list_of(&db, "k"), bs(&["b"]));
    check_invariants(&db);
}

#[test]
fn a_cancelled_waiter_keeps_the_others_in_fifo_order() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (mut first, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    let (_second, _) = bpop(&mut db, 2, Side::Left, &["k"], None, t0);
    let (mut third, _) = bpop(&mut db, 3, Side::Left, &["k"], None, t0);
    assert!(db.cancel(2));
    push(&mut db, Side::Right, "k", &["a", "b"], t0);
    assert_eq!(reply_of(&mut first), popped("k", "a"));
    assert_eq!(reply_of(&mut third), popped("k", "b"));
}

#[test]
fn a_push_skips_a_dead_waiter_and_gives_the_element_to_the_next() {
    // The push reaches the actor before the dead client's Cancel (D2d).
    let mut db = Db::new();
    let t0 = Instant::now();
    let (dead, _) = bpop(&mut db, 1, Side::Left, &["k"], Some(ms(100)), t0);
    let (mut live, _) = bpop(&mut db, 2, Side::Left, &["k"], Some(ms(100)), t0);
    drop(dead);
    let (reply, timers) = push(&mut db, Side::Right, "k", &["a"], t0);
    assert_eq!(reply, Frame::Integer(1));
    assert_eq!(reply_of(&mut live), popped("k", "a"));
    assert_eq!(timers, stopped(&[1, 2]), "the dead waiter is removed too");
    assert!(!db.cancel(1), "its Cancel arrives late and is ignored");
    check_invariants(&db);
}

#[test]
fn restored_elements_go_back_to_the_same_end_in_order() {
    let mut db = Db::new();
    let t0 = Instant::now();
    let (dead_left, _) = bpop(&mut db, 1, Side::Left, &["k"], None, t0);
    let (dead_right, _) = bpop(&mut db, 2, Side::Right, &["k"], None, t0);
    drop(dead_left);
    drop(dead_right);
    push(&mut db, Side::Right, "k", &["a", "b", "c"], t0);
    assert_eq!(list_of(&db, "k"), bs(&["a", "b", "c"]));
    assert!(db.waiters.is_empty() && db.queues.is_empty());
    check_invariants(&db);
}

#[test]
fn when_every_waiter_is_dead_the_pushed_elements_stay() {
    let mut db = Db::new();
    let t0 = Instant::now();
    for client in 1..=3 {
        drop(bpop(&mut db, client, Side::Left, &["k", "other"], None, t0).0);
    }
    let (reply, timers) = push(&mut db, Side::Left, "k", &["a"], t0);
    assert_eq!(reply, Frame::Integer(1));
    assert_eq!(timers, stopped(&[1, 2, 3]));
    assert_eq!(list_of(&db, "k"), bs(&["a"]));
    assert!(db.waiters.is_empty() && db.queues.is_empty(), "removed from 'other' too");
    check_invariants(&db);
}

#[test]
fn blocking_again_with_the_same_client_replaces_its_old_waiter() {
    // Cannot happen through a connection (one waiter per connection, D2a),
    // but the core must not leave a stale id behind if it ever does.
    let mut db = Db::new();
    let t0 = Instant::now();
    let (_old, _) = bpop(&mut db, 1, Side::Left, &["x"], Some(ms(100)), t0);
    let (mut new, timers) = bpop(&mut db, 1, Side::Left, &["y"], Some(ms(200)), t0);
    assert_eq!(timers, TimerChanges { start: Some((1, t0 + ms(200))), stop: vec![1] });
    check_invariants(&db);
    push(&mut db, Side::Right, "x", &["a"], t0);
    assert_eq!(list_of(&db, "x"), bs(&["a"]), "old wait on x is gone");
    push(&mut db, Side::Right, "y", &["b"], t0);
    assert_eq!(reply_of(&mut new), popped("y", "b"));
}

// ---------------------------------------------------------------------------
// Randomized simulation: conservation and FIFO (D5c, at the core level).
// ---------------------------------------------------------------------------

/// Small deterministic PRNG, so failures reproduce from the seed.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) as usize) % n
    }
}

const SIM_KEYS: [&str; 3] = ["a", "b", "c"];
const SIM_CLIENTS: usize = 6;

/// What a client slot is doing, as the test sees it.
enum Slot {
    Idle,
    /// Blocked and still connected.
    Blocked(Answer),
    /// Disconnected while blocked; its Cancel has not reached the core yet.
    Dead,
}

/// Reference model of one DB: lists, per-key FIFO queues, deadlines, and
/// the timers the shell would hold given the core's `TimerChanges`.
struct Sim {
    db: Db,
    rng: Lcg,
    now: Instant,
    ids: Vec<ClientId>,
    slots: Vec<Slot>,
    next_id: ClientId,
    lists: HashMap<Bytes, VecDeque<Bytes>>,
    queues: HashMap<Bytes, VecDeque<ClientId>>,
    /// Blocked (or dead but not yet removed) clients: side, keys, deadline.
    waiting: HashMap<ClientId, (Side, Vec<Bytes>, Option<Instant>)>,
    /// Timers as the shell would track them from `TimerChanges`.
    timers: HashMap<ClientId, Instant>,
    next_value: u64,
    pushed: HashSet<Bytes>,
    delivered: HashSet<Bytes>,
}

impl Sim {
    fn new(seed: u64) -> Self {
        Self {
            db: Db::new(),
            rng: Lcg(seed),
            now: Instant::now(),
            ids: (1..=SIM_CLIENTS as u64).collect(),
            slots: (0..SIM_CLIENTS).map(|_| Slot::Idle).collect(),
            next_id: SIM_CLIENTS as u64 + 1,
            lists: HashMap::new(),
            queues: HashMap::new(),
            waiting: HashMap::new(),
            timers: HashMap::new(),
            next_value: 0,
            pushed: HashSet::new(),
            delivered: HashSet::new(),
        }
    }

    fn apply_timers(&mut self, changes: TimerChanges) {
        for id in changes.stop {
            self.timers.remove(&id);
        }
        if let Some((id, deadline)) = changes.start {
            self.timers.insert(id, deadline);
        }
    }

    fn forget_waiter(&mut self, id: ClientId) {
        if let Some((_, keys, _)) = self.waiting.remove(&id) {
            for key in keys {
                if let Some(queue) = self.queues.get_mut(&key) {
                    queue.retain(|&c| c != id);
                    if queue.is_empty() {
                        self.queues.remove(&key);
                    }
                }
            }
        }
    }

    fn model_pop(&mut self, key: &Bytes, side: Side) -> Option<Bytes> {
        let list = self.lists.get_mut(key)?;
        let value = match side {
            Side::Left => list.pop_front(),
            Side::Right => list.pop_back(),
        };
        if list.is_empty() {
            self.lists.remove(key);
        }
        value
    }

    fn record_delivery(&mut self, frame: Frame, expected: Frame) {
        assert_eq!(frame, expected);
        if let Frame::Array(parts) = frame
            && let Some(Frame::Bulk(value)) = parts.get(1)
        {
            assert!(self.delivered.insert(value.clone()), "{value:?} delivered twice");
        }
    }

    fn step(&mut self) {
        match self.rng.below(10) {
            0..=2 => self.do_push(),
            3..=5 => self.do_block(),
            6 => self.do_kill(),
            7 => self.do_cancel(),
            _ => self.do_advance_time(),
        }
        self.check();
    }

    fn do_push(&mut self) {
        let key = b(SIM_KEYS[self.rng.below(SIM_KEYS.len())]);
        let side = if self.rng.below(2) == 0 { Side::Left } else { Side::Right };
        let count = 1 + self.rng.below(3);
        let values: Vec<Bytes> = (0..count)
            .map(|_| {
                self.next_value += 1;
                b(&format!("v{}", self.next_value))
            })
            .collect();
        self.pushed.extend(values.iter().cloned());

        // Model: push fully, then serve the key's queue in FIFO order.
        let list = self.lists.entry(key.clone()).or_default();
        for value in &values {
            match side {
                Side::Left => list.push_front(value.clone()),
                Side::Right => list.push_back(value.clone()),
            }
        }
        let expected_len = list.len() as i64;
        let mut expected: Vec<(ClientId, Frame)> = Vec::new();
        let mut removed_dead: Vec<ClientId> = Vec::new();
        let queue: Vec<ClientId> = self.queues.get(&key).map(|q| q.iter().copied().collect()).unwrap_or_default();
        for id in queue {
            if !self.lists.contains_key(&key) {
                break;
            }
            let (side, _, _) = self.waiting[&id];
            let slot = self.ids.iter().position(|&c| c == id).expect("waiting id has a slot");
            if matches!(self.slots[slot], Slot::Dead) {
                // Popped, send fails, restored to the same end: list unchanged.
                removed_dead.push(id);
            } else {
                let value = self.model_pop(&key, side).expect("list is non-empty");
                expected.push((id, Frame::Array(vec![Frame::Bulk(key.clone()), Frame::Bulk(value)])));
            }
            self.forget_waiter(id);
        }

        let (reply, mut answer) = oneshot::channel();
        let timers = self.db.execute(PUSHER, Command::Push { key, side, values }, reply, self.now);
        assert_eq!(answer.try_recv(), Ok(Frame::Integer(expected_len)));

        let mut expected_stop: Vec<ClientId> = expected.iter().map(|(id, _)| *id).collect();
        expected_stop.extend(&removed_dead);
        let mut actual_stop = timers.stop.clone();
        expected_stop.sort_unstable();
        actual_stop.sort_unstable();
        assert_eq!(actual_stop, expected_stop, "removed waiters");
        assert_eq!(timers.start, None);
        self.apply_timers(timers);

        for (id, frame) in expected {
            let slot = self.ids.iter().position(|&c| c == id).expect("served id has a slot");
            let Slot::Blocked(mut answer) = std::mem::replace(&mut self.slots[slot], Slot::Idle) else {
                panic!("served client {id} was not blocked");
            };
            let got = answer.try_recv().expect("served waiter got a reply");
            self.record_delivery(got, frame);
        }
        // Everyone else still blocked must still be waiting.
        for slot in &mut self.slots {
            if let Slot::Blocked(answer) = slot {
                assert_eq!(answer.try_recv(), Err(TryRecvError::Empty));
            }
        }
    }

    fn do_block(&mut self) {
        let Some(slot) = (0..SIM_CLIENTS).find(|&i| matches!(self.slots[i], Slot::Idle) && self.rng.below(2) == 0)
        else {
            return;
        };
        let id = self.ids[slot];
        let side = if self.rng.below(2) == 0 { Side::Left } else { Side::Right };
        let keys: Vec<Bytes> = (0..1 + self.rng.below(3)).map(|_| b(SIM_KEYS[self.rng.below(SIM_KEYS.len())])).collect();
        let timeout = match self.rng.below(3) {
            0 => None,
            _ => Some(ms(1 + self.rng.below(8) as u64)),
        };

        let (reply, mut answer) = oneshot::channel();
        let command = Command::BlockingPop { keys: keys.clone(), side, timeout };
        let timers = self.db.execute(id, command, reply, self.now);

        if let Some(key) = keys.iter().find(|k| self.lists.contains_key(*k)).cloned() {
            // Immediate pop: first non-empty key in argument order.
            let value = self.model_pop(&key, side).expect("non-empty");
            assert_eq!(timers, TimerChanges::default());
            let got = answer.try_recv().expect("immediate pop replies at once");
            self.record_delivery(got, Frame::Array(vec![Frame::Bulk(key), Frame::Bulk(value)]));
            return;
        }
        assert_eq!(answer.try_recv(), Err(TryRecvError::Empty), "must block");
        let deadline = timeout.map(|t| self.now + t);
        assert_eq!(timers, TimerChanges { start: deadline.map(|d| (id, d)), stop: Vec::new() });
        self.apply_timers(timers);
        let mut distinct: Vec<Bytes> = Vec::new();
        for key in keys {
            if !distinct.contains(&key) {
                self.queues.entry(key.clone()).or_default().push_back(id);
                distinct.push(key);
            }
        }
        self.waiting.insert(id, (side, distinct, deadline));
        self.slots[slot] = Slot::Blocked(answer);
    }

    /// A blocked client disconnects; its Cancel is delivered later (or never
    /// matters, if a push or timeout removes it first).
    fn do_kill(&mut self) {
        if let Some(slot) = (0..SIM_CLIENTS).find(|&i| matches!(self.slots[i], Slot::Blocked(_))) {
            self.slots[slot] = Slot::Dead;
        }
    }

    /// The Cancel of a dead client reaches the core; the slot then gets a new
    /// connection with a fresh id.
    fn do_cancel(&mut self) {
        let Some(slot) = (0..SIM_CLIENTS).find(|&i| matches!(self.slots[i], Slot::Dead)) else {
            return;
        };
        let id = self.ids[slot];
        let still_waiting = self.waiting.contains_key(&id);
        assert_eq!(self.db.cancel(id), still_waiting, "cancel of {id}");
        self.forget_waiter(id);
        self.timers.remove(&id); // the shell drops the timer on Cancel
        self.ids[slot] = self.next_id;
        self.next_id += 1;
        self.slots[slot] = Slot::Idle;
    }

    /// Time passes; every due timer fires, as the shell's DelayQueue would.
    /// Occasionally an early, stale fire is attempted too.
    fn do_advance_time(&mut self) {
        self.now += ms(self.rng.below(4) as u64);
        if let Some(&id) = self.timers.iter().find(|(_, d)| **d > self.now).map(|(id, _)| id) {
            assert!(!self.db.time_out(id, self.now), "early timer for {id} must not fire");
        }
        let mut due: Vec<(Instant, ClientId)> =
            self.timers.iter().filter(|(_, d)| **d <= self.now).map(|(&id, &d)| (d, id)).collect();
        due.sort_unstable();
        for (_, id) in due {
            self.timers.remove(&id);
            assert!(self.db.time_out(id, self.now), "due timer for {id} must fire");
            self.forget_waiter(id);
            if let Some(slot) = self.ids.iter().position(|&c| c == id)
                && let Slot::Blocked(answer) = &mut self.slots[slot]
            {
                assert_eq!(answer.try_recv(), Ok(Frame::NullArray));
                self.slots[slot] = Slot::Idle;
            }
        }
    }

    /// After every step: invariants, model agreement, conservation.
    fn check(&self) {
        check_invariants(&self.db);
        // Lists match the model exactly (order included).
        let mut core_lists: HashMap<Bytes, VecDeque<Bytes>> = HashMap::new();
        for (key, value) in &self.db.data {
            if let Value::List(list) = value {
                core_lists.insert(key.clone(), list.clone());
            }
        }
        assert_eq!(core_lists, self.lists, "lists diverge from the model");
        // Queues match the model exactly: FIFO order per key.
        let core_queues: HashMap<Bytes, VecDeque<ClientId>> = self.db.queues.clone();
        assert_eq!(core_queues, self.queues, "queues diverge from the model (FIFO)");
        // The shell's timers are exactly the waiters with a finite deadline.
        let with_deadline: HashMap<ClientId, Instant> = self
            .waiting
            .iter()
            .filter_map(|(&id, (_, _, d))| d.map(|d| (id, d)))
            .collect();
        assert_eq!(self.timers, with_deadline, "timer bookkeeping");
        // Conservation: every pushed element is delivered exactly once or
        // still in a list; nothing is invented.
        let remaining: Vec<Bytes> = core_lists.values().flatten().cloned().collect();
        let remaining_set: HashSet<Bytes> = remaining.iter().cloned().collect();
        assert_eq!(remaining_set.len(), remaining.len(), "an element is in a list twice");
        assert!(self.delivered.is_disjoint(&remaining_set), "delivered and still present");
        let accounted: HashSet<Bytes> = self.delivered.union(&remaining_set).cloned().collect();
        assert_eq!(accounted, self.pushed, "an element was lost or invented");
    }
}

#[test]
fn conservation_and_fifo_hold_under_random_operations() {
    for seed in 0..200 {
        let mut sim = Sim::new(seed);
        for _ in 0..300 {
            sim.step();
        }
    }
}
