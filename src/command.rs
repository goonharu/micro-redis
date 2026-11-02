//! Command table (D6b): one entry per data command, mapping its name to a
//! parser that checks arity and builds a [`Command`]. Adding a command is one
//! table entry plus its logic in the `Db` core. Runs in the connection task
//! (D1c), before anything reaches a database actor.

use std::time::Duration;

use bytes::Bytes;

use crate::db::{Command, Side};
use crate::resp::Frame;

/// Longest command name echoed in an "unknown command" error (Redis `%.128s`).
const MAX_ECHOED_NAME_BYTES: usize = 128;

/// Longest slice of arguments, quotes included, echoed in that error.
const MAX_ECHOED_ARGS_BYTES: usize = 128;

/// Most keys a BLPOP / BRPOP may name (spec, S4).
pub const MAX_BLOCKING_KEYS: usize = 5;

/// Redis refuses float strings this long or longer (`MAX_LONG_DOUBLE_CHARS`).
const MAX_FLOAT_CHARS: usize = 5 * 1024;

/// Why a parser refused its arguments.
#[derive(Debug, PartialEq, Eq)]
enum Reject {
    /// Wrong argument count: the standard arity error.
    Arity,
    /// Any other error, sent as is.
    Reply(Frame),
}

/// Builds a command from the arguments after its name.
type Parser = fn(&[Bytes]) -> Result<Command, Reject>;

/// Command name (upper case) → parser. PING is not here: the connection
/// task answers it itself (D1b).
const TABLE: &[(&str, Parser)] = &[
    ("GET", |args| match args {
        [key] => Ok(Command::Get { key: key.clone() }),
        _ => Err(Reject::Arity),
    }),
    // SET takes no options (spec), so exactly key and value.
    ("SET", |args| match args {
        [key, value] => Ok(Command::Set { key: key.clone(), value: value.clone() }),
        _ => Err(Reject::Arity),
    }),
    ("EXISTS", |args| match args {
        [] => Err(Reject::Arity),
        keys => Ok(Command::Exists { keys: keys.to_vec() }),
    }),
    ("LPUSH", |args| parse_push(args, Side::Left)),
    ("RPUSH", |args| parse_push(args, Side::Right)),
    ("BLPOP", |args| parse_blocking_pop(args, Side::Left, "blpop")),
    ("BRPOP", |args| parse_blocking_pop(args, Side::Right, "brpop")),
];

/// `LPUSH|RPUSH key value [value ...]`
fn parse_push(args: &[Bytes], side: Side) -> Result<Command, Reject> {
    match args {
        [key, values @ ..] if !values.is_empty() => Ok(Command::Push {
            key: key.clone(),
            side,
            values: values.to_vec(),
        }),
        _ => Err(Reject::Arity),
    }
}

/// `BLPOP|BRPOP key [key ...] timeout`. Checks run in the S4 order:
/// arity → key count → timeout.
fn parse_blocking_pop(args: &[Bytes], side: Side, name: &str) -> Result<Command, Reject> {
    let [keys @ .., timeout] = args else {
        return Err(Reject::Arity);
    };
    if keys.is_empty() {
        return Err(Reject::Arity);
    }
    if keys.len() > MAX_BLOCKING_KEYS {
        return Err(Reject::Reply(Frame::Error(
            format!("ERR too many keys for '{name}' command (max {MAX_BLOCKING_KEYS})").into(),
        )));
    }
    let timeout = parse_timeout(timeout).map_err(|msg| Reject::Reply(Frame::Error(msg.into())))?;
    Ok(Command::BlockingPop { keys: keys.to_vec(), side, timeout })
}

/// Parse a BLPOP timeout in seconds as Redis does (D2h): a float, scaled to
/// milliseconds and rounded up; `0` (after rounding) means forever (`None`).
/// The error strings are Redis's (`getTimeoutFromObjectOrReply`).
///
/// Redis parses a C `long double`; Rust has only `f64`. The one visible
/// difference handled here: a tiny positive value that underflows `f64`
/// to zero (e.g. `1e-400`) still waits 1 ms, as in Redis.
pub(crate) fn parse_timeout(raw: &[u8]) -> Result<Option<Duration>, &'static str> {
    const NOT_FLOAT: &str = "ERR timeout is not a float or out of range";
    const OUT_OF_RANGE: &str = "ERR timeout is out of range";
    const NEGATIVE: &str = "ERR timeout is negative";

    if raw.is_empty() || raw.len() >= MAX_FLOAT_CHARS {
        return Err(NOT_FLOAT);
    }
    let text = std::str::from_utf8(raw).map_err(|_| NOT_FLOAT)?;
    let seconds: f64 = text.parse().map_err(|_| NOT_FLOAT)?;
    if seconds.is_nan() {
        return Err(NOT_FLOAT);
    }
    let mut millis = (seconds * 1000.0).ceil();
    if seconds == 0.0 && underflowed_positive(text) {
        millis = 1.0;
    }
    // 2^63 is the first f64 above i64::MAX.
    if millis >= 9_223_372_036_854_775_808.0 {
        return Err(OUT_OF_RANGE);
    }
    // In range now (or -inf, which saturates to i64::MIN: negative, as Redis).
    let millis = millis as i64;
    if millis < 0 {
        return Err(NEGATIVE);
    }
    Ok(u64::try_from(millis).ok().filter(|&ms| ms > 0).map(Duration::from_millis))
}

/// A literal that parsed to zero but has a non-zero digit before its
/// exponent, and no minus sign: a positive number too small for `f64`.
fn underflowed_positive(text: &str) -> bool {
    let mantissa = text.split(['e', 'E']).next().unwrap_or("");
    !text.starts_with('-') && mantissa.bytes().any(|c| matches!(c, b'1'..=b'9'))
}

/// Turn a raw argument list into a command, or the error reply to send.
pub fn parse(args: &[Bytes]) -> Result<Command, Frame> {
    let Some((name, rest)) = args.split_first() else {
        return Err(Frame::Error("ERR empty command".into()));
    };
    let Some((entry_name, parser)) = TABLE
        .iter()
        .find(|(entry, _)| name.eq_ignore_ascii_case(entry.as_bytes()))
    else {
        return Err(unknown_command(name, rest));
    };
    parser(rest).map_err(|reject| match reject {
        Reject::Arity => wrong_arity(&entry_name.to_ascii_lowercase()),
        Reject::Reply(frame) => frame,
    })
}

pub(crate) fn wrong_arity(command: &str) -> Frame {
    Frame::Error(format!("ERR wrong number of arguments for '{command}' command").into())
}

/// Redis 8's error, byte for byte (D3k): `unknown command 'x'`, followed by
/// `, with args beginning with: 'a' 'b' ` when there are args. As in Redis,
/// the name and args are echoed raw and read as C strings (cut at a NUL
/// byte); the name is capped at 128 bytes and the args share a 128-byte
/// budget, quotes included. The encoder turns CR/LF into spaces, as Redis.
pub(crate) fn unknown_command(name: &Bytes, args: &[Bytes]) -> Frame {
    let mut msg = b"ERR unknown command '".to_vec();
    msg.extend_from_slice(c_str(name, MAX_ECHOED_NAME_BYTES));
    msg.push(b'\'');
    if !args.is_empty() {
        msg.extend_from_slice(b", with args beginning with: ");
        let mut echoed = 0;
        for arg in args {
            if echoed >= MAX_ECHOED_ARGS_BYTES {
                break;
            }
            let shown = c_str(arg, MAX_ECHOED_ARGS_BYTES - echoed);
            msg.push(b'\'');
            msg.extend_from_slice(shown);
            msg.extend_from_slice(b"' ");
            echoed += shown.len() + 3;
        }
    }
    Frame::Error(msg.into())
}

/// C's `%.*s`: `bytes` up to its first NUL, at most `max` bytes. Only the
/// first `max` bytes are scanned; an argument can be up to 512 MB (D3c).
fn c_str(bytes: &[u8], max: usize) -> &[u8] {
    let head = &bytes[..bytes.len().min(max)];
    let end = head.iter().position(|&b| b == 0).unwrap_or(head.len());
    &head[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
    }

    fn arity_err(name: &str) -> Result<Command, Frame> {
        Err(Frame::Error(format!("ERR wrong number of arguments for '{name}' command").into()))
    }

    #[test]
    fn parses_get() {
        assert_eq!(
            parse(&args(&["GET", "k"])),
            Ok(Command::Get { key: Bytes::from_static(b"k") })
        );
    }

    #[test]
    fn parses_set() {
        assert_eq!(
            parse(&args(&["SET", "k", "v"])),
            Ok(Command::Set {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
            })
        );
    }

    #[test]
    fn parses_exists_with_one_or_many_keys() {
        assert_eq!(
            parse(&args(&["EXISTS", "a"])),
            Ok(Command::Exists { keys: args(&["a"]) })
        );
        assert_eq!(
            parse(&args(&["EXISTS", "a", "b", "a"])),
            Ok(Command::Exists { keys: args(&["a", "b", "a"]) })
        );
    }

    #[test]
    fn parses_pushes() {
        assert_eq!(
            parse(&args(&["LPUSH", "k", "a", "b"])),
            Ok(Command::Push { key: Bytes::from_static(b"k"), side: Side::Left, values: args(&["a", "b"]) })
        );
        assert_eq!(
            parse(&args(&["rpush", "k", "a"])),
            Ok(Command::Push { key: Bytes::from_static(b"k"), side: Side::Right, values: args(&["a"]) })
        );
    }

    #[test]
    fn push_needs_a_key_and_at_least_one_value() {
        assert_eq!(parse(&args(&["LPUSH"])), arity_err("lpush"));
        assert_eq!(parse(&args(&["LPUSH", "k"])), arity_err("lpush"));
        assert_eq!(parse(&args(&["RPUSH"])), arity_err("rpush"));
        assert_eq!(parse(&args(&["RPUSH", "k"])), arity_err("rpush"));
    }

    #[test]
    fn command_names_are_case_insensitive() {
        assert!(parse(&args(&["get", "k"])).is_ok());
        assert!(parse(&args(&["SeT", "k", "v"])).is_ok());
        assert!(parse(&args(&["exists", "k"])).is_ok());
    }

    #[test]
    fn wrong_argument_counts_are_arity_errors() {
        assert_eq!(parse(&args(&["GET"])), arity_err("get"));
        assert_eq!(parse(&args(&["GET", "a", "b"])), arity_err("get"));
        assert_eq!(parse(&args(&["SET"])), arity_err("set"));
        assert_eq!(parse(&args(&["SET", "k"])), arity_err("set"));
        assert_eq!(parse(&args(&["SET", "k", "v", "extra"])), arity_err("set"));
        assert_eq!(parse(&args(&["EXISTS"])), arity_err("exists"));
    }

    #[test]
    fn set_options_are_not_supported() {
        assert_eq!(parse(&args(&["SET", "k", "v", "EX", "10"])), arity_err("set"));
    }

    #[test]
    fn unknown_command_echoes_name_and_args() {
        assert_eq!(
            parse(&args(&["FOO", "a", "b"])),
            Err(Frame::Error(
                "ERR unknown command 'FOO', with args beginning with: 'a' 'b' ".into()
            ))
        );
        // Redis 8: no suffix without args (BUG-005).
        assert_eq!(parse(&args(&["FOO"])), Err(Frame::Error("ERR unknown command 'FOO'".into())));
    }

    #[test]
    fn unknown_command_name_is_capped_at_128_bytes() {
        let name = Bytes::from(vec![b'x'; 10_000]);
        let expected = format!("ERR unknown command '{}'", "x".repeat(128));
        assert_eq!(parse(&[name]), Err(Frame::Error(expected.into())));
    }

    fn err(msg: &str) -> Result<Command, Frame> {
        Err(Frame::Error(Bytes::copy_from_slice(msg.as_bytes())))
    }

    fn bpop(side: Side, keys: &[&str], timeout: Option<Duration>) -> Result<Command, Frame> {
        Ok(Command::BlockingPop { keys: args(keys), side, timeout })
    }

    const NOT_FLOAT: &str = "ERR timeout is not a float or out of range";
    const OUT_OF_RANGE: &str = "ERR timeout is out of range";
    const NEGATIVE: &str = "ERR timeout is negative";

    #[test]
    fn parses_blpop_and_brpop() {
        assert_eq!(
            parse(&args(&["BLPOP", "a", "b", "1.5"])),
            bpop(Side::Left, &["a", "b"], Some(Duration::from_millis(1500)))
        );
        assert_eq!(parse(&args(&["brpop", "k", "0"])), bpop(Side::Right, &["k"], None));
    }

    #[test]
    fn blocking_pop_needs_a_key_and_a_timeout() {
        assert_eq!(parse(&args(&["BLPOP"])), arity_err("blpop"));
        assert_eq!(parse(&args(&["BLPOP", "k"])), arity_err("blpop"));
        assert_eq!(parse(&args(&["BRPOP", "k"])), arity_err("brpop"));
    }

    #[test]
    fn blocking_pop_takes_at_most_five_keys_s4() {
        assert!(parse(&args(&["BLPOP", "1", "2", "3", "4", "5", "0"])).is_ok());
        assert_eq!(
            parse(&args(&["BLPOP", "1", "2", "3", "4", "5", "6", "0"])),
            err("ERR too many keys for 'blpop' command (max 5)")
        );
        assert_eq!(
            parse(&args(&["BRPOP", "1", "2", "3", "4", "5", "6", "0"])),
            err("ERR too many keys for 'brpop' command (max 5)")
        );
    }

    #[test]
    fn key_count_is_checked_before_the_timeout_s4() {
        assert_eq!(
            parse(&args(&["BLPOP", "1", "2", "3", "4", "5", "6", "nope"])),
            err("ERR too many keys for 'blpop' command (max 5)")
        );
    }

    #[test]
    fn timeouts_are_seconds_rounded_up_to_milliseconds() {
        let ms = |n| Ok(Some(Duration::from_millis(n)));
        assert_eq!(parse_timeout(b"1"), ms(1000));
        assert_eq!(parse_timeout(b"0.1"), ms(100));
        assert_eq!(parse_timeout(b"0.0001"), ms(1), "rounded up, as Redis's ceill");
        assert_eq!(parse_timeout(b"2.5e-1"), ms(250));
        assert_eq!(parse_timeout(b"+3"), ms(3000));
        assert_eq!(parse_timeout(b".5"), ms(500));
        assert_eq!(parse_timeout(b"5."), ms(5000));
        assert_eq!(parse_timeout(b"1e-400"), ms(1), "below f64's range, still positive");
        assert_eq!(parse_timeout(b"9e15"), ms(9_000_000_000_000_000_000));
    }

    #[test]
    fn zero_timeouts_mean_forever() {
        for zero in ["0", "0.0", "-0", "0e10", "-0.0001", "-1e-400"] {
            // A tiny negative rounds up to 0 ms, which Redis treats as forever.
            assert_eq!(parse_timeout(zero.as_bytes()), Ok(None), "{zero:?}");
        }
    }

    #[test]
    fn non_numeric_timeouts_are_rejected() {
        let long = "1".repeat(MAX_FLOAT_CHARS);
        for bad in ["", "abc", " 1", "1 ", "1s", "nan", "NaN", "1,5", ".", "e3", "--1", long.as_str()] {
            assert_eq!(parse_timeout(bad.as_bytes()), Err(NOT_FLOAT), "{bad:?}");
        }
        assert_eq!(parse_timeout(b"\xff"), Err(NOT_FLOAT));
    }

    #[test]
    fn negative_timeouts_are_rejected() {
        for bad in ["-1", "-0.5", "-0.002", "-inf", "-1e400"] {
            assert_eq!(parse_timeout(bad.as_bytes()), Err(NEGATIVE), "{bad:?}");
        }
    }

    #[test]
    fn huge_timeouts_are_out_of_range() {
        for bad in ["inf", "+inf", "infinity", "1e400", "9.3e15", "1e300"] {
            assert_eq!(parse_timeout(bad.as_bytes()), Err(OUT_OF_RANGE), "{bad:?}");
        }
    }

    #[test]
    fn bad_timeouts_reach_the_client_through_parse() {
        assert_eq!(parse(&args(&["BLPOP", "k", "x"])), err(NOT_FLOAT));
        assert_eq!(parse(&args(&["BRPOP", "k", "-1"])), err(NEGATIVE));
        assert_eq!(parse(&args(&["BLPOP", "k", "inf"])), err(OUT_OF_RANGE));
    }

    #[test]
    fn echoed_args_are_bounded() {
        let long = "x".repeat(10_000);
        let Err(Frame::Error(msg)) = parse(&args(&["FOO", &long, &long])) else {
            panic!("expected an error frame");
        };
        // Prefix + at most 128 echoed bytes (+ quoting overhead, lossy UTF-8 slack).
        assert!(msg.len() < 400, "{}", msg.len());
    }
}
