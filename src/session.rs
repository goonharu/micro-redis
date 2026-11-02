//! Per-connection session state and the rules that need no data (D1c, D4b):
//! PING, SELECT (S1–S3), arity and unknown commands. Pure and synchronous,
//! so every rule is unit-testable without sockets or actors.

use bytes::Bytes;

use crate::actor::NUM_DBS;
use crate::command::{self, wrong_arity};
use crate::db::Command;
use crate::resp::Frame;

/// Whether SELECT is still allowed (S2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The start-of-session window is open.
    Fresh,
    /// Closed: SELECT is rejected from now on.
    Active,
}

/// What the connection task should do with one command.
#[derive(Debug, PartialEq, Eq)]
pub enum Step {
    /// Answer immediately; nothing goes to a DB actor.
    Reply(Frame),
    /// Send this command to the connection's current DB actor.
    Data(Command),
}

/// Connection state: the phase and the index of the current DB (0 at start).
#[derive(Debug)]
pub struct Session {
    phase: Phase,
    db: usize,
}

impl Default for Session {
    fn default() -> Self {
        Self::new()
    }
}

impl Session {
    pub fn new() -> Self {
        Self { phase: Phase::Fresh, db: 0 }
    }

    /// Index of the DB that data commands go to.
    pub fn db(&self) -> usize {
        self.db
    }

    /// Decide what to do with one command, updating the session (S2).
    pub fn step(&mut self, args: &[Bytes]) -> Step {
        let Some((name, rest)) = args.split_first() else {
            // The decoder never yields an empty command; stay defensive anyway.
            return Step::Reply(Frame::Error("ERR empty command".into()));
        };
        // PING is exempt: it never closes the window (S2).
        if name.eq_ignore_ascii_case(b"PING") {
            return Step::Reply(ping(rest));
        }
        if name.eq_ignore_ascii_case(b"SELECT") {
            return Step::Reply(self.select(rest));
        }
        // Any other command closes the window, even one that turns out to be
        // invalid: S2 says "the first command that is not PING".
        self.phase = Phase::Active;
        match command::parse(args) {
            Ok(command) => Step::Data(command),
            Err(error) => Step::Reply(error),
        }
    }

    /// `SELECT index`: only while the window is open (S1–S3). A rejected or
    /// failed SELECT changes nothing, so it can be retried (S2).
    fn select(&mut self, args: &[Bytes]) -> Frame {
        let [index] = args else {
            return wrong_arity("select");
        };
        if self.phase == Phase::Active {
            return Frame::Error(
                "ERR SELECT is only allowed as the first command of a session".into(),
            );
        }
        let db = match parse_index(index) {
            Ok(db) => db,
            Err(error) => return Frame::Error(error.into()),
        };
        self.db = db;
        self.phase = Phase::Active;
        Frame::Simple("OK".into())
    }
}

/// `PING [message]` (D1b): `+PONG`, or the message echoed as a bulk string.
fn ping(args: &[Bytes]) -> Frame {
    match args {
        [] => Frame::Simple("PONG".into()),
        [message] => Frame::Bulk(message.clone()),
        _ => wrong_arity("ping"),
    }
}

/// Parse a DB index the way Redis does: a plain decimal integer
/// (optional `-`, no `+`, no spaces), then a range check.
fn parse_index(raw: &[u8]) -> Result<usize, &'static str> {
    const NOT_INT: &str = "ERR value is not an integer or out of range";
    let text = std::str::from_utf8(raw).map_err(|_| NOT_INT)?;
    if text.starts_with('+') {
        return Err(NOT_INT);
    }
    let n: i64 = text.parse().map_err(|_| NOT_INT)?;
    usize::try_from(n)
        .ok()
        .filter(|&i| i < NUM_DBS)
        .ok_or("ERR DB index is out of range")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
    }

    fn err(msg: &str) -> Step {
        Step::Reply(Frame::Error(msg.into()))
    }

    fn ok() -> Step {
        Step::Reply(Frame::Simple("OK".into()))
    }

    const ONLY_FIRST: &str = "ERR SELECT is only allowed as the first command of a session";

    fn is_data(step: &Step) -> bool {
        matches!(step, Step::Data(_))
    }

    #[test]
    fn starts_on_db_zero() {
        assert_eq!(Session::new().db(), 0);
    }

    #[test]
    fn select_as_first_command_switches_db() {
        let mut s = Session::new();
        assert_eq!(s.step(&args(&["SELECT", "5"])), ok());
        assert_eq!(s.db(), 5);
    }

    #[test]
    fn select_accepts_the_whole_range() {
        for i in 0..NUM_DBS {
            let mut s = Session::new();
            assert_eq!(s.step(&args(&["SELECT", &i.to_string()])), ok());
            assert_eq!(s.db(), i);
        }
    }

    #[test]
    fn select_is_case_insensitive() {
        let mut s = Session::new();
        assert_eq!(s.step(&args(&["sElEcT", "1"])), ok());
    }

    #[test]
    fn select_after_a_data_command_is_rejected_s1() {
        let mut s = Session::new();
        assert!(is_data(&s.step(&args(&["GET", "k"]))));
        assert_eq!(s.step(&args(&["SELECT", "3"])), err(ONLY_FIRST));
        assert_eq!(s.db(), 0, "current DB must be unchanged");
    }

    #[test]
    fn second_select_is_rejected_s3() {
        let mut s = Session::new();
        assert_eq!(s.step(&args(&["SELECT", "2"])), ok());
        assert_eq!(s.step(&args(&["SELECT", "3"])), err(ONLY_FIRST));
        assert_eq!(s.db(), 2, "first SELECT's DB must stay");
    }

    #[test]
    fn second_select_to_the_same_db_is_still_rejected() {
        let mut s = Session::new();
        s.step(&args(&["SELECT", "2"]));
        assert_eq!(s.step(&args(&["SELECT", "2"])), err(ONLY_FIRST));
    }

    #[test]
    fn ping_does_not_close_the_window_s2() {
        let mut s = Session::new();
        assert_eq!(s.step(&args(&["PING"])), Step::Reply(Frame::Simple("PONG".into())));
        assert_eq!(s.step(&args(&["PING", "x"])), Step::Reply(Frame::Bulk(Bytes::from_static(b"x"))));
        assert_eq!(s.step(&args(&["SELECT", "4"])), ok());
        assert_eq!(s.db(), 4);
    }

    #[test]
    fn ping_after_select_still_works() {
        let mut s = Session::new();
        s.step(&args(&["SELECT", "4"]));
        assert_eq!(s.step(&args(&["PING"])), Step::Reply(Frame::Simple("PONG".into())));
    }

    #[test]
    fn failed_select_out_of_range_can_be_retried_s2() {
        let mut s = Session::new();
        assert_eq!(s.step(&args(&["SELECT", "99"])), err("ERR DB index is out of range"));
        assert_eq!(s.step(&args(&["SELECT", "-1"])), err("ERR DB index is out of range"));
        assert_eq!(s.step(&args(&["SELECT", "16"])), err("ERR DB index is out of range"));
        assert_eq!(s.db(), 0);
        assert_eq!(s.step(&args(&["SELECT", "7"])), ok());
        assert_eq!(s.db(), 7);
    }

    #[test]
    fn failed_select_non_integer_can_be_retried_s2() {
        let mut s = Session::new();
        let not_int = "ERR value is not an integer or out of range";
        for bad in ["abc", "", "1.5", "+1", " 1", "1 ", "99999999999999999999"] {
            assert_eq!(s.step(&args(&["SELECT", bad])), err(not_int), "{bad:?}");
        }
        assert_eq!(s.step(&args(&["SELECT", "1"])), ok());
    }

    #[test]
    fn select_with_wrong_arity_can_be_retried() {
        let mut s = Session::new();
        let arity = err("ERR wrong number of arguments for 'select' command");
        assert_eq!(s.step(&args(&["SELECT"])), arity);
        assert_eq!(s.step(&args(&["SELECT", "1", "2"])), arity);
        assert_eq!(s.step(&args(&["SELECT", "1"])), ok());
    }

    #[test]
    fn arity_check_runs_before_the_window_check() {
        let mut s = Session::new();
        s.step(&args(&["SET", "k", "v"]));
        assert_eq!(
            s.step(&args(&["SELECT"])),
            err("ERR wrong number of arguments for 'select' command")
        );
    }

    #[test]
    fn an_invalid_command_still_closes_the_window() {
        let mut s = Session::new();
        assert!(matches!(s.step(&args(&["FOO"])), Step::Reply(Frame::Error(_))));
        assert_eq!(s.step(&args(&["SELECT", "1"])), err(ONLY_FIRST));
    }

    #[test]
    fn a_data_command_with_bad_arity_still_closes_the_window() {
        let mut s = Session::new();
        assert!(matches!(s.step(&args(&["GET"])), Step::Reply(Frame::Error(_))));
        assert_eq!(s.step(&args(&["SELECT", "1"])), err(ONLY_FIRST));
    }

    #[test]
    fn data_commands_are_forwarded() {
        let mut s = Session::new();
        assert_eq!(
            s.step(&args(&["SET", "k", "v"])),
            Step::Data(Command::Set {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
            })
        );
    }
}
