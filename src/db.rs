//! The synchronous `Db` core (D5a): data and every command rule, with no
//! sockets, tasks or clocks. The async actor (milestone 4) is a thin shell
//! around [`Db::execute`].

use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use bytes::Bytes;

use crate::resp::Frame;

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
}

/// Which end of a list a command works on. Shared by pushes now and by
/// BLPOP / BRPOP later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

/// What executing a command produced. An enum so milestone 6 can add
/// "blocked" and "also serve these waiters" without changing callers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Reply(Frame),
}

/// Error text for an operation against the wrong kind of value.
pub const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// One database: key → value.
#[derive(Debug, Default)]
pub struct Db {
    data: HashMap<Bytes, Value>,
}

impl Db {
    pub fn new() -> Self {
        Self::default()
    }

    /// Run one command. `now` is a parameter, not a clock read, so timeout
    /// behavior stays deterministic in tests (D5a, D5d). Plain GET/SET/EXISTS
    /// ignore it; blocking commands will use it.
    pub fn execute(&mut self, command: Command, _now: Instant) -> Outcome {
        let reply = match command {
            Command::Get { key } => self.get(&key),
            Command::Set { key, value } => self.set(key, value),
            Command::Exists { keys } => self.exists(&keys),
            Command::Push { key, side, values } => self.push(key, side, values),
        };
        Outcome::Reply(reply)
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
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn run(db: &mut Db, command: Command) -> Frame {
        let Outcome::Reply(frame) = db.execute(command, Instant::now());
        frame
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
