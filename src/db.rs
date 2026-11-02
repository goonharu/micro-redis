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

    #[test]
    fn databases_are_independent() {
        let mut db0 = Db::new();
        let mut db1 = Db::new();
        set(&mut db0, "k", "v");
        assert_eq!(get(&mut db1, "k"), Frame::NullBulk);
    }
}
