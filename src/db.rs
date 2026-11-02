//! The synchronous `Db` core (D5a): data, blocked clients ("waiters") and
//! every command rule, with no sockets, tasks or clocks. The async actor is a
//! thin shell around [`Db::execute`], [`Db::time_out`] and [`Db::cancel`].
//!
//! Replies go out on oneshot channels. Sending on a oneshot is synchronous
//! and fails (handing the value back) when the client is gone, so the core
//! itself can apply D2d: an element is delivered to a live client or put back
//! in the list, never lost.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::oneshot;

use crate::resp::Frame;

/// Identifies a client; the connection id (D4a). Also the waiter id: a
/// connection has at most one waiter (D2a).
pub type ClientId = u64;

/// Where a command's reply goes.
pub type ReplySender = oneshot::Sender<Frame>;

/// What a key holds (D6b). New types (`Set`, `Hash`) can join this enum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    String(Bytes),
    /// Never empty: popping the last element deletes the key (D2b).
    List(VecDeque<Bytes>),
}

/// A validated, data-touching command (D1c: arity and syntax were already
/// checked by the connection task, so every variant here is well-formed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Get { key: Bytes },
    Set { key: Bytes, value: Bytes },
    /// At least one key; a key listed twice counts twice (as Redis).
    Exists { keys: Vec<Bytes> },
    /// LPUSH / RPUSH with at least one value.
    Push { key: Bytes, side: Side, values: Vec<Bytes> },
    /// BLPOP / BRPOP with 1–5 keys (S4). `timeout: None` waits forever
    /// (a timeout of 0, D2c).
    BlockingPop { keys: Vec<Bytes>, side: Side, timeout: Option<Duration> },
}

/// Which end of a list a command works on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

/// What the actor shell must do with its timers after one core call (D2e).
/// Stops are applied before the start.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct TimerChanges {
    /// A waiter was added with a finite deadline: start its timer.
    pub start: Option<(ClientId, Instant)>,
    /// Waiters removed in this call (served, or found dead): stop their timers.
    pub stop: Vec<ClientId>,
}

/// One blocked client (D2a).
#[derive(Debug)]
struct Waiter {
    /// Distinct keys, in argument order.
    keys: Vec<Bytes>,
    side: Side,
    /// `None` = wait forever.
    deadline: Option<Instant>,
    reply: ReplySender,
}

/// `[key, value]`: the reply of a successful BLPOP / BRPOP.
fn popped_frame(key: &Bytes, value: &Bytes) -> Frame {
    Frame::Array(vec![Frame::Bulk(key.clone()), Frame::Bulk(value.clone())])
}

/// Error text for an operation against the wrong kind of value.
pub const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// One database: data plus its blocked clients (D1, D2a).
///
/// Invariants, checked by the tests after every step:
/// - no list is empty (D2b);
/// - a client id is in a key's queue exactly when it is in `waiters` with that
///   key, and no queue is empty (eager removal, D2a);
/// - a key with waiters holds no elements (they would have been served).
#[derive(Debug, Default)]
pub struct Db {
    data: HashMap<Bytes, Value>,
    waiters: HashMap<ClientId, Waiter>,
    /// FIFO of waiting clients per key.
    queues: HashMap<Bytes, VecDeque<ClientId>>,
}

impl Db {
    pub fn new() -> Self {
        Self::default()
    }

    /// Run one command for `client` and answer on `reply` — now, or later if
    /// the command blocks. `now` is a parameter, not a clock read, so timeout
    /// behavior stays deterministic in tests (D5a, D5d).
    pub fn execute(
        &mut self,
        client: ClientId,
        command: Command,
        reply: ReplySender,
        now: Instant,
    ) -> TimerChanges {
        let frame = match command {
            Command::Get { key } => self.get(&key),
            Command::Set { key, value } => self.set(key, value),
            Command::Exists { keys } => self.exists(&keys),
            Command::Push { key, side, values } => {
                return self.push_and_serve(key, side, values, reply);
            }
            Command::BlockingPop { keys, side, timeout } => {
                return self.blocking_pop(client, keys, side, timeout, reply, now);
            }
        };
        // The client may have disconnected meanwhile; nothing to undo for
        // commands that hand out no list element.
        let _ = reply.send(frame);
        TimerChanges::default()
    }

    /// The timer of `client` fired (D2c). If it is still waiting and its
    /// deadline has passed, it gets `*-1` and is removed. Returns whether it
    /// timed out; a stale or early timer changes nothing.
    pub fn time_out(&mut self, client: ClientId, now: Instant) -> bool {
        // Only an unserved waiter can time out. Its `nil` linearizes at an
        // instant when all its keys were empty or missing: its registration
        // always qualifies; this instant does only if no key was SET since.
        let due = self
            .waiters
            .get(&client)
            .and_then(|waiter| waiter.deadline)
            .is_some_and(|deadline| deadline <= now);
        if !due {
            return false;
        }
        if let Some(waiter) = self.remove_waiter(client) {
            // Nothing was handed out, so a failed send loses nothing.
            let _ = waiter.reply.send(Frame::NullArray);
        }
        true
    }

    /// `client` disconnected while blocked (D2d): remove its waiter. A late
    /// cancel, for a waiter already served or timed out, is ignored.
    /// Returns whether a waiter was removed.
    pub fn cancel(&mut self, client: ClientId) -> bool {
        self.remove_waiter(client).is_some()
    }

    /// PUSH, reply with the length after the push, then serve that key's
    /// waiters (D2b).
    fn push_and_serve(
        &mut self,
        key: Bytes,
        side: Side,
        values: Vec<Bytes>,
        reply: ReplySender,
    ) -> TimerChanges {
        let frame = self.push(key.clone(), side, values);
        let pushed = matches!(frame, Frame::Integer(_));
        let _ = reply.send(frame);
        if !pushed {
            // WRONGTYPE (or an empty push): only a successful push wakes waiters.
            return TimerChanges::default();
        }
        TimerChanges { start: None, stop: self.serve(&key) }
    }

    /// Serve `key`'s waiters in FIFO order while its list has elements
    /// (D2b). Each waiter's keys are scanned again in argument order, as a
    /// fresh BLPOP would (D2l): if an earlier key now holds a string, that
    /// waiter gets WRONGTYPE and the element stays for the next one. A waiter
    /// whose client is gone gets nothing: the element goes back to the same
    /// end and the next waiter is tried (D2d). Every waiter handled here is
    /// removed; their ids are returned so their timers stop.
    fn serve(&mut self, key: &Bytes) -> Vec<ClientId> {
        let mut removed = Vec::new();
        while let Some(client) = self.queues.get(key).and_then(|queue| queue.front().copied()) {
            if !matches!(self.data.get(key), Some(Value::List(_))) {
                break; // the list is empty (or no list at all)
            }
            let Some(waiter) = self.remove_waiter(client) else {
                // Cannot happen (eager removal, D2a); drop a stale id defensively.
                self.unqueue(client, key);
                continue;
            };
            removed.push(client);
            // The first existing key decides (D2g). `key` holds a list, so
            // the scan stops there at the latest.
            let from = waiter.keys.iter().find(|k| self.data.contains_key(*k)).unwrap_or(key).clone();
            let Some(value) = self.pop(&from, waiter.side) else {
                // `from` holds a string. Nothing was handed out, so a failed
                // send loses nothing.
                let _ = waiter.reply.send(Frame::Error(WRONGTYPE.into()));
                continue;
            };
            if waiter.reply.send(popped_frame(&from, &value)).is_err() {
                self.restore(&from, waiter.side, value);
            }
        }
        removed
    }

    /// BLPOP / BRPOP: pop now if a key has elements, otherwise block (D2a–D2c).
    fn blocking_pop(
        &mut self,
        client: ClientId,
        keys: Vec<Bytes>,
        side: Side,
        timeout: Option<Duration>,
        reply: ReplySender,
        now: Instant,
    ) -> TimerChanges {
        if keys.is_empty() {
            // The parser guarantees 1–5 keys (S4); a keyless waiter could
            // never be served.
            let _ = reply.send(Frame::Error("ERR internal error: blocking pop without keys".into()));
            return TimerChanges::default();
        }
        // Keys in argument order: the first existing key decides (D2g).
        for key in &keys {
            match self.data.get(key) {
                None => continue,
                Some(Value::String(_)) => {
                    let _ = reply.send(Frame::Error(WRONGTYPE.into()));
                    return TimerChanges::default();
                }
                Some(Value::List(_)) => {
                    if let Some(value) = self.pop(key, side)
                        && reply.send(popped_frame(key, &value)).is_err()
                    {
                        // The caller never saw a reply: undo the pop (D2f).
                        self.restore(key, side, value);
                    }
                    return TimerChanges::default();
                }
            }
        }
        // Nothing to pop: block. A second wait by the same client replaces
        // the first (D2i).
        let replaced = self.remove_waiter(client).is_some();
        let mut distinct: Vec<Bytes> = Vec::with_capacity(keys.len());
        for key in keys {
            if !distinct.contains(&key) {
                distinct.push(key);
            }
        }
        for key in &distinct {
            self.queues.entry(key.clone()).or_default().push_back(client);
        }
        // A deadline too far away to represent means forever (D2h).
        let deadline = timeout.and_then(|timeout| now.checked_add(timeout));
        self.waiters.insert(client, Waiter { keys: distinct, side, deadline, reply });
        TimerChanges {
            start: deadline.map(|deadline| (client, deadline)),
            stop: if replaced { vec![client] } else { Vec::new() },
        }
    }

    /// Remove `client`'s waiter from the table and from every key queue it is
    /// in (eager removal, D2a).
    fn remove_waiter(&mut self, client: ClientId) -> Option<Waiter> {
        let waiter = self.waiters.remove(&client)?;
        for key in &waiter.keys {
            self.unqueue(client, key);
        }
        Some(waiter)
    }

    /// Take `client` out of `key`'s queue, dropping the queue once empty.
    fn unqueue(&mut self, client: ClientId, key: &Bytes) {
        if let Some(queue) = self.queues.get_mut(key) {
            // An id appears at most once per queue; a served waiter is at the
            // front, so this is usually O(1).
            if let Some(index) = queue.iter().position(|&id| id == client) {
                queue.remove(index);
            }
            if queue.is_empty() {
                self.queues.remove(key);
            }
        }
    }

    /// Pop one element from `side` of the list at `key`, deleting the key
    /// when the list becomes empty (D2b). `None` if there is no list.
    fn pop(&mut self, key: &Bytes, side: Side) -> Option<Bytes> {
        let Some(Value::List(list)) = self.data.get_mut(key) else {
            return None;
        };
        let value = match side {
            Side::Left => list.pop_front(),
            Side::Right => list.pop_back(),
        };
        if list.is_empty() {
            self.data.remove(key);
        }
        value
    }

    /// Put an undelivered element back where it was popped from (D2d).
    /// Called in the same step as the pop, so the key holds a list or nothing.
    fn restore(&mut self, key: &Bytes, side: Side, value: Bytes) {
        if let Value::List(list) =
            self.data.entry(key.clone()).or_insert_with(|| Value::List(VecDeque::new()))
        {
            match side {
                Side::Left => list.push_front(value),
                Side::Right => list.push_back(value),
            }
        }
    }

    fn get(&self, key: &Bytes) -> Frame {
        match self.data.get(key) {
            Some(Value::String(value)) => Frame::Bulk(value.clone()),
            Some(Value::List(_)) => Frame::Error(WRONGTYPE.into()),
            None => Frame::NullBulk,
        }
    }

    /// SET always succeeds and replaces whatever was there, whatever its type.
    fn set(&mut self, key: Bytes, value: Bytes) -> Frame {
        self.data.insert(key, Value::String(value));
        Frame::Simple("OK".into())
    }

    fn exists(&self, keys: &[Bytes]) -> Frame {
        let found = keys.iter().filter(|key| self.data.contains_key(*key)).count();
        Frame::Integer(i64::try_from(found).unwrap_or(i64::MAX))
    }

    /// LPUSH / RPUSH: create the list if the key is absent, error if it holds
    /// a string. Values are pushed one at a time, so `LPUSH k a b c` leaves
    /// `[c, b, a]`. The reply is the list length after the push (D2b).
    fn push(&mut self, key: Bytes, side: Side, values: Vec<Bytes>) -> Frame {
        // The parser guarantees at least one value; never create an empty
        // list even if that is violated (empty lists must not exist, D2b).
        if values.is_empty() {
            return Frame::Error("ERR internal error: push without values".into());
        }
        let list = match self.data.entry(key).or_insert_with(|| Value::List(VecDeque::new())) {
            Value::List(list) => list,
            Value::String(_) => return Frame::Error(WRONGTYPE.into()),
        };
        for value in values {
            match side {
                Side::Left => list.push_front(value),
                Side::Right => list.push_back(value),
            }
        }
        Frame::Integer(i64::try_from(list.len()).unwrap_or(i64::MAX))
    }
}

#[cfg(test)]
mod blocking_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn run(db: &mut Db, command: Command) -> Frame {
        let (reply, mut answer) = oneshot::channel();
        let timers = db.execute(1, command, reply, Instant::now());
        assert_eq!(timers, TimerChanges::default());
        answer.try_recv().expect("non-blocking commands reply at once")
    }

    fn get(db: &mut Db, key: &str) -> Frame {
        run(db, Command::Get { key: b(key) })
    }

    fn set(db: &mut Db, key: &str, value: &str) -> Frame {
        run(db, Command::Set { key: b(key), value: b(value) })
    }

    fn exists(db: &mut Db, keys: &[&str]) -> Frame {
        run(db, Command::Exists { keys: keys.iter().map(|k| b(k)).collect() })
    }

    fn ok() -> Frame {
        Frame::Simple("OK".into())
    }

    #[test]
    fn get_missing_key_is_null() {
        let mut db = Db::new();
        assert_eq!(get(&mut db, "nope"), Frame::NullBulk);
    }

    #[test]
    fn set_then_get() {
        let mut db = Db::new();
        assert_eq!(set(&mut db, "k", "v"), ok());
        assert_eq!(get(&mut db, "k"), Frame::Bulk(b("v")));
    }

    #[test]
    fn set_overwrites() {
        let mut db = Db::new();
        set(&mut db, "k", "one");
        assert_eq!(set(&mut db, "k", "two"), ok());
        assert_eq!(get(&mut db, "k"), Frame::Bulk(b("two")));
    }

    #[test]
    fn empty_value_and_empty_key_are_valid() {
        let mut db = Db::new();
        set(&mut db, "", "");
        assert_eq!(get(&mut db, ""), Frame::Bulk(b("")));
    }

    #[test]
    fn keys_and_values_are_binary_safe() {
        let mut db = Db::new();
        let key = Bytes::from_static(b"\x00\xff\r\n");
        let value = Bytes::from_static(b"\xfe\x00 value");
        run(&mut db, Command::Set { key: key.clone(), value: value.clone() });
        assert_eq!(run(&mut db, Command::Get { key }), Frame::Bulk(value));
    }

    #[test]
    fn keys_are_case_sensitive() {
        let mut db = Db::new();
        set(&mut db, "Key", "v");
        assert_eq!(get(&mut db, "key"), Frame::NullBulk);
    }

    #[test]
    fn exists_counts_present_keys() {
        let mut db = Db::new();
        set(&mut db, "a", "1");
        set(&mut db, "b", "2");
        assert_eq!(exists(&mut db, &["a"]), Frame::Integer(1));
        assert_eq!(exists(&mut db, &["zzz"]), Frame::Integer(0));
        assert_eq!(exists(&mut db, &["a", "b", "zzz"]), Frame::Integer(2));
    }

    #[test]
    fn exists_counts_duplicate_keys_each_time() {
        let mut db = Db::new();
        set(&mut db, "a", "1");
        assert_eq!(exists(&mut db, &["a", "a", "a"]), Frame::Integer(3));
    }

    #[test]
    fn exists_sees_empty_string_value() {
        let mut db = Db::new();
        set(&mut db, "k", "");
        assert_eq!(exists(&mut db, &["k"]), Frame::Integer(1));
    }

    #[test]
    fn get_on_a_list_is_wrongtype() {
        let mut db = Db::new();
        db.data.insert(b("l"), Value::List(VecDeque::from([b("x")])));
        assert_eq!(get(&mut db, "l"), Frame::Error(WRONGTYPE.into()));
    }

    #[test]
    fn exists_on_a_list_is_fine() {
        let mut db = Db::new();
        db.data.insert(b("l"), Value::List(VecDeque::from([b("x")])));
        assert_eq!(exists(&mut db, &["l"]), Frame::Integer(1));
    }

    #[test]
    fn set_replaces_a_list() {
        let mut db = Db::new();
        db.data.insert(b("l"), Value::List(VecDeque::from([b("x")])));
        assert_eq!(set(&mut db, "l", "now a string"), ok());
        assert_eq!(get(&mut db, "l"), Frame::Bulk(b("now a string")));
    }

    fn push(db: &mut Db, side: Side, key: &str, values: &[&str]) -> Frame {
        run(db, Command::Push { key: b(key), side, values: values.iter().map(|v| b(v)).collect() })
    }

    fn list_of(db: &Db, key: &str) -> Vec<Bytes> {
        match db.data.get(&b(key)) {
            Some(Value::List(list)) => list.iter().cloned().collect(),
            other => panic!("expected a list, got {other:?}"),
        }
    }

    fn bs(items: &[&str]) -> Vec<Bytes> {
        items.iter().map(|s| b(s)).collect()
    }

    #[test]
    fn push_creates_a_list_and_returns_its_length() {
        let mut db = Db::new();
        assert_eq!(push(&mut db, Side::Left, "l", &["a"]), Frame::Integer(1));
        assert_eq!(push(&mut db, Side::Right, "l", &["b"]), Frame::Integer(2));
        assert_eq!(list_of(&db, "l"), bs(&["a", "b"]));
    }

    #[test]
    fn rpush_appends_in_argument_order() {
        let mut db = Db::new();
        assert_eq!(push(&mut db, Side::Right, "l", &["a", "b", "c"]), Frame::Integer(3));
        assert_eq!(list_of(&db, "l"), bs(&["a", "b", "c"]));
    }

    #[test]
    fn lpush_with_several_values_reverses_them() {
        let mut db = Db::new();
        assert_eq!(push(&mut db, Side::Left, "l", &["a", "b", "c"]), Frame::Integer(3));
        assert_eq!(list_of(&db, "l"), bs(&["c", "b", "a"]));
    }

    #[test]
    fn mixed_pushes_keep_the_ends_straight() {
        let mut db = Db::new();
        push(&mut db, Side::Right, "l", &["m"]);
        push(&mut db, Side::Left, "l", &["l1", "l2"]);
        push(&mut db, Side::Right, "l", &["r1", "r2"]);
        assert_eq!(list_of(&db, "l"), bs(&["l2", "l1", "m", "r1", "r2"]));
    }

    #[test]
    fn push_on_a_string_is_wrongtype_and_changes_nothing() {
        let mut db = Db::new();
        set(&mut db, "s", "v");
        assert_eq!(push(&mut db, Side::Left, "s", &["x"]), Frame::Error(WRONGTYPE.into()));
        assert_eq!(push(&mut db, Side::Right, "s", &["x", "y"]), Frame::Error(WRONGTYPE.into()));
        assert_eq!(get(&mut db, "s"), Frame::Bulk(b("v")));
    }

    #[test]
    fn get_on_a_pushed_list_is_wrongtype() {
        let mut db = Db::new();
        push(&mut db, Side::Right, "l", &["a"]);
        assert_eq!(get(&mut db, "l"), Frame::Error(WRONGTYPE.into()));
    }

    #[test]
    fn exists_sees_a_pushed_list() {
        let mut db = Db::new();
        push(&mut db, Side::Left, "l", &["a"]);
        assert_eq!(exists(&mut db, &["l"]), Frame::Integer(1));
    }

    #[test]
    fn set_over_a_pushed_list_turns_later_pushes_into_wrongtype() {
        let mut db = Db::new();
        push(&mut db, Side::Left, "k", &["a"]);
        set(&mut db, "k", "s");
        assert_eq!(push(&mut db, Side::Left, "k", &["a"]), Frame::Error(WRONGTYPE.into()));
    }

    #[test]
    fn push_keeps_empty_and_binary_elements() {
        let mut db = Db::new();
        let weird = Bytes::from_static(b"\x00\r\n\xff");
        run(&mut db, Command::Push { key: b("l"), side: Side::Right, values: vec![b(""), weird.clone()] });
        assert_eq!(list_of(&db, "l"), vec![b(""), weird]);
    }

    #[test]
    fn push_without_values_never_creates_an_empty_list() {
        let mut db = Db::new();
        assert!(matches!(push(&mut db, Side::Left, "l", &[]), Frame::Error(_)));
        assert_eq!(exists(&mut db, &["l"]), Frame::Integer(0));
    }

    #[test]
    fn lists_in_different_keys_are_independent() {
        let mut db = Db::new();
        push(&mut db, Side::Left, "a", &["1"]);
        push(&mut db, Side::Left, "b", &["2"]);
        assert_eq!(list_of(&db, "a"), bs(&["1"]));
        assert_eq!(list_of(&db, "b"), bs(&["2"]));
    }

    #[test]
    fn databases_are_independent() {
        let mut db0 = Db::new();
        let mut db1 = Db::new();
        set(&mut db0, "k", "v");
        assert_eq!(get(&mut db1, "k"), Frame::NullBulk);
    }
}
