//! Command table (D6b): one entry per data command, mapping its name to a
//! parser that checks arity and builds a [`Command`]. Adding a command is one
//! table entry plus its logic in the `Db` core. Runs in the connection task
//! (D1c), before anything reaches a database actor.

use bytes::Bytes;

use crate::db::{Command, Side};
use crate::resp::Frame;

/// Longest slice of arguments echoed in an "unknown command" error.
const MAX_ECHOED_ARGS_BYTES: usize = 128;

/// Builds a command from the arguments after its name. `None` means the
/// argument count is wrong.
type Parser = fn(&[Bytes]) -> Option<Command>;

/// Command name (upper case) → parser. PING is not here: the connection
/// task answers it itself (D1b).
const TABLE: &[(&str, Parser)] = &[
    ("GET", |args| match args {
        [key] => Some(Command::Get { key: key.clone() }),
        _ => None,
    }),
    // SET takes no options (spec), so exactly key and value.
    ("SET", |args| match args {
        [key, value] => Some(Command::Set { key: key.clone(), value: value.clone() }),
        _ => None,
    }),
    ("EXISTS", |args| match args {
        [] => None,
        keys => Some(Command::Exists { keys: keys.to_vec() }),
    }),
    ("LPUSH", |args| parse_push(args, Side::Left)),
    ("RPUSH", |args| parse_push(args, Side::Right)),
];

/// `LPUSH|RPUSH key value [value ...]`
fn parse_push(args: &[Bytes], side: Side) -> Option<Command> {
    match args {
        [key, values @ ..] if !values.is_empty() => Some(Command::Push {
            key: key.clone(),
            side,
            values: values.to_vec(),
        }),
        _ => None,
    }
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
    parser(rest).ok_or_else(|| wrong_arity(&entry_name.to_ascii_lowercase()))
}

pub(crate) fn wrong_arity(command: &str) -> Frame {
    Frame::Error(format!("ERR wrong number of arguments for '{command}' command"))
}

/// Redis 7 wording: `unknown command 'x', with args beginning with: 'a' 'b' `.
pub(crate) fn unknown_command(name: &Bytes, args: &[Bytes]) -> Frame {
    let mut echoed = String::new();
    for arg in args {
        let budget = MAX_ECHOED_ARGS_BYTES.saturating_sub(echoed.len());
        if budget == 0 {
            break;
        }
        // Truncate first: an argument can be up to 512 MB (D3c).
        let shown = &arg[..arg.len().min(budget)];
        echoed.push('\'');
        echoed.push_str(&String::from_utf8_lossy(shown));
        echoed.push_str("' ");
    }
    Frame::Error(format!(
        "ERR unknown command '{}', with args beginning with: {echoed}",
        String::from_utf8_lossy(name)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
    }

    fn arity_err(name: &str) -> Result<Command, Frame> {
        Err(Frame::Error(format!(
            "ERR wrong number of arguments for '{name}' command"
        )))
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
        assert_eq!(
            parse(&args(&["FOO"])),
            Err(Frame::Error("ERR unknown command 'FOO', with args beginning with: ".into()))
        );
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
