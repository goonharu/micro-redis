//! RESP2 codec (D3): a `tokio_util::codec` Decoder + Encoder pair.
//!
//! - Decoder `Item = Vec<Bytes>`: a client command as its arguments (D3f).
//! - Encoder `Item = Frame`: any RESP2 reply (D3f).

mod decode;
mod encode;
mod error;
mod frame;

pub use error::CodecError;
pub use frame::Frame;

/// Maximum size of one bulk string: 512 MB (D3c).
pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024;
/// Maximum number of elements in a request array (D3c).
pub const MAX_ARRAY_LEN: usize = 1_048_576;

/// Parse a decimal integer exactly as Redis's `string2ll` does (D3k): an
/// optional `-`, then digits without a leading zero (`0` alone is fine).
/// No `+`, no spaces, no `-0`, and it must fit an `i64`. Used for RESP
/// lengths and for the SELECT index.
pub fn parse_integer(raw: &[u8]) -> Option<i64> {
    let digits = raw.strip_prefix(b"-").unwrap_or(raw);
    let well_formed = match digits {
        [b'0'] => digits.len() == raw.len(), // "0", but not "-0"
        [b'1'..=b'9', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
        _ => false,
    };
    if !well_formed {
        return None;
    }
    // Only ASCII digits and `-` remain; std's parse handles the i64 range.
    std::str::from_utf8(raw).ok()?.parse().ok()
}

/// Stateful RESP2 codec. The decoder remembers its progress through a
/// partially received command, so bytes are never re-parsed.
#[derive(Debug, Default)]
pub struct RespCodec {
    state: decode::State,
}

impl RespCodec {
    pub fn new() -> Self {
        Self::default()
    }
}

#[cfg(test)]
mod tests {
    use super::parse_integer;

    #[test]
    fn parse_integer_follows_redis_string2ll() {
        for (raw, n) in [("0", 0), ("7", 7), ("-1", -1), ("10", 10), ("-9223372036854775808", i64::MIN)] {
            assert_eq!(parse_integer(raw.as_bytes()), Some(n), "{raw:?}");
        }
        assert_eq!(parse_integer(b"9223372036854775807"), Some(i64::MAX));
        for bad in [
            "", "-", "+1", " 1", "1 ", "00", "007", "-0", "-01", "1.0", "1e3", "abc",
            "9223372036854775808", "-9223372036854775809",
        ] {
            assert_eq!(parse_integer(bad.as_bytes()), None, "{bad:?}");
        }
        assert_eq!(parse_integer(b"\xff"), None);
    }
}
