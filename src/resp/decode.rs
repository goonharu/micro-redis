use bytes::{Buf, Bytes, BytesMut};
use tokio_util::codec::Decoder;

use super::{CodecError, MAX_ARRAY_LEN, MAX_BULK_LEN, RespCodec, parse_integer};

/// Initial capacity for the argument vector. Never derived from the
/// client-declared count (D3j); the vector grows as bulk strings arrive.
const INITIAL_ARGS_CAPACITY: usize = 16;
/// A header line (`*<n>\r\n` / `$<n>\r\n`) never needs more than this many
/// bytes; a longer line without CRLF is garbage, not a slow client.
const MAX_HEADER_LINE: usize = 64;

/// Decoder progress through the command currently being received.
#[derive(Debug, Default)]
pub(super) struct State {
    /// Bulk strings still expected; `None` while waiting for an array header.
    remaining: Option<usize>,
    /// Arguments received so far.
    args: Vec<Bytes>,
    /// Declared length of the bulk string being received; `None` while
    /// waiting for its `$` header.
    bulk_len: Option<usize>,
}

impl Decoder for RespCodec {
    type Item = Vec<Bytes>;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let st = &mut self.state;
        loop {
            let Some(remaining) = st.remaining else {
                // Waiting for an array header: `*<count>\r\n`.
                let Some(line) = take_header(src, b'*', "invalid multibulk length")? else {
                    return Ok(None);
                };
                match parse_integer(&line) {
                    // `*0` and `*-1` (and below) are skipped silently (D3i).
                    Some(n) if n <= 0 => {}
                    Some(n) if n as u64 <= MAX_ARRAY_LEN as u64 => {
                        st.remaining = Some(n as usize);
                        st.args = Vec::with_capacity((n as usize).min(INITIAL_ARGS_CAPACITY));
                    }
                    _ => return Err(CodecError::protocol("invalid multibulk length")),
                }
                continue;
            };

            let Some(len) = st.bulk_len else {
                // Waiting for a bulk header: `$<len>\r\n`.
                let Some(line) = take_header(src, b'$', "invalid bulk length")? else {
                    return Ok(None);
                };
                match parse_integer(&line) {
                    // Negative (`$-1`) is invalid inside a request (D3i).
                    Some(n) if n >= 0 && n as u64 <= MAX_BULK_LEN as u64 => {
                        st.bulk_len = Some(n as usize);
                    }
                    _ => return Err(CodecError::protocol("invalid bulk length")),
                }
                continue;
            };

            // Bulk payload plus trailing CRLF. We wait for the bytes to
            // actually arrive; nothing is reserved from the declared length.
            if src.len() < len + 2 {
                return Ok(None);
            }
            if &src[len..len + 2] != b"\r\n" {
                return Err(CodecError::protocol("invalid bulk length"));
            }
            st.args.push(src.split_to(len).freeze());
            src.advance(2);
            st.bulk_len = None;

            if remaining == 1 {
                st.remaining = None;
                return Ok(Some(std::mem::take(&mut st.args)));
            }
            st.remaining = Some(remaining - 1);
        }
    }
}

/// Consume one header line starting with `prefix`, returning the bytes
/// between the prefix and the CRLF. `Ok(None)` means "need more bytes".
fn take_header(
    src: &mut BytesMut,
    prefix: u8,
    too_long_msg: &'static str,
) -> Result<Option<Bytes>, CodecError> {
    let Some(&first) = src.first() else {
        return Ok(None);
    };
    if first != prefix {
        return Err(CodecError::protocol(format!(
            "expected '{}', got '{}'",
            prefix as char, first as char
        )));
    }
    let Some(pos) = src.windows(2).position(|w| w == b"\r\n") else {
        if src.len() > MAX_HEADER_LINE {
            return Err(CodecError::protocol(too_long_msg));
        }
        return Ok(None);
    };
    if pos > MAX_HEADER_LINE {
        return Err(CodecError::protocol(too_long_msg));
    }
    let line = src.split_to(pos + 2).freeze();
    Ok(Some(line.slice(1..pos)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn decode_all(input: &[u8]) -> Result<Vec<Vec<Bytes>>, CodecError> {
        let mut codec = RespCodec::new();
        let mut buf = BytesMut::from(input);
        let mut out = vec![];
        while let Some(cmd) = codec.decode(&mut buf)? {
            out.push(cmd);
        }
        Ok(out)
    }

    fn protocol_msg(input: &[u8]) -> String {
        match decode_all(input) {
            Err(CodecError::Protocol(m)) => m,
            other => panic!("expected protocol error, got {other:?}"),
        }
    }

    #[test]
    fn decodes_simple_command() {
        let got = decode_all(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n").unwrap();
        assert_eq!(got, vec![vec![b("GET"), b("foo")]]);
    }

    #[test]
    fn decodes_empty_bulk_arg() {
        let got = decode_all(b"*2\r\n$3\r\nSET\r\n$0\r\n\r\n").unwrap();
        assert_eq!(got, vec![vec![b("SET"), b("")]]);
    }

    #[test]
    fn is_binary_safe() {
        let got = decode_all(b"*2\r\n$3\r\nGET\r\n$5\r\na\r\n\x00\xff\r\n").unwrap();
        assert_eq!(got[0][1].as_ref(), b"a\r\n\x00\xff");
    }

    #[test]
    fn pipelined_commands_decode_in_order() {
        let got = decode_all(b"*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n").unwrap();
        assert_eq!(got, vec![vec![b("PING")], vec![b("GET"), b("k")]]);
    }

    #[test]
    fn works_when_split_at_every_byte() {
        let input = b"*3\r\n$5\r\nLPUSH\r\n$1\r\nk\r\n$4\r\n\r\n\r\n\r\n*1\r\n$4\r\nPING\r\n";
        for split in 0..=input.len() {
            let mut codec = RespCodec::new();
            let mut buf = BytesMut::new();
            let mut out = vec![];
            for chunk in [&input[..split], &input[split..]] {
                buf.extend_from_slice(chunk);
                while let Some(cmd) = codec.decode(&mut buf).unwrap() {
                    out.push(cmd);
                }
            }
            assert_eq!(
                out,
                vec![vec![b("LPUSH"), b("k"), b("\r\n\r\n")], vec![b("PING")]],
                "split at {split}"
            );
        }
    }

    #[test]
    fn works_fed_one_byte_at_a_time() {
        let input = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
        let mut codec = RespCodec::new();
        let mut buf = BytesMut::new();
        let mut out = vec![];
        for byte in input {
            buf.extend_from_slice(&[*byte]);
            while let Some(cmd) = codec.decode(&mut buf).unwrap() {
                out.push(cmd);
            }
        }
        assert_eq!(out, vec![vec![b("GET"), b("foo")]]);
        assert!(buf.is_empty());
    }

    #[test]
    fn incomplete_input_returns_none_and_keeps_state() {
        let mut codec = RespCodec::new();
        let mut buf = BytesMut::from(&b"*2\r\n$3\r\nGET\r\n$3\r\nfo"[..]);
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        buf.extend_from_slice(b"o\r\n");
        assert_eq!(
            codec.decode(&mut buf).unwrap(),
            Some(vec![b("GET"), b("foo")])
        );
    }

    #[test]
    fn empty_arrays_are_skipped_silently() {
        let got = decode_all(b"*0\r\n*-1\r\n*1\r\n$4\r\nPING\r\n").unwrap();
        assert_eq!(got, vec![vec![b("PING")]]);
        // Only empty arrays: no command, no error.
        assert_eq!(decode_all(b"*0\r\n*-1\r\n").unwrap(), Vec::<Vec<Bytes>>::new());
    }

    #[test]
    fn null_bulk_inside_request_is_an_error() {
        assert_eq!(
            protocol_msg(b"*2\r\n$3\r\nGET\r\n$-1\r\n"),
            "invalid bulk length"
        );
    }

    #[test]
    fn inline_commands_are_rejected() {
        assert_eq!(protocol_msg(b"PING\r\n"), "expected '*', got 'P'");
        // Rejected on the first byte, without waiting for a full line.
        assert_eq!(protocol_msg(b"G"), "expected '*', got 'G'");
    }

    #[test]
    fn non_bulk_element_is_rejected() {
        assert_eq!(
            protocol_msg(b"*1\r\n:5\r\n"),
            "expected '$', got ':'"
        );
        assert_eq!(
            protocol_msg(b"*1\r\n+OK\r\n"),
            "expected '$', got '+'"
        );
    }

    #[test]
    fn invalid_counts_are_rejected() {
        for input in [
            &b"*abc\r\n"[..],
            b"*\r\n",
            b"*+1\r\n",
            b"* 1\r\n",
            b"*1.5\r\n",
            b"*99999999999999999999\r\n",
            b"*1048577\r\n",
        ] {
            assert_eq!(protocol_msg(input), "invalid multibulk length", "{input:?}");
        }
        for input in [
            &b"*1\r\n$abc\r\n"[..],
            b"*1\r\n$\r\n",
            b"*1\r\n$-2\r\n",
            b"*1\r\n$536870913\r\n", // 512 MB + 1
            b"*1\r\n$99999999999999999999\r\n",
        ] {
            assert_eq!(protocol_msg(input), "invalid bulk length", "{input:?}");
        }
    }

    #[test]
    fn lengths_are_parsed_as_strictly_as_redis_d3k() {
        // BUG-004: Redis's string2ll allows no leading zeros and no `-0`.
        for input in [&b"*01\r\n$4\r\nPING\r\n"[..], b"*-0\r\n", b"*00\r\n", b"*-01\r\n"] {
            assert_eq!(protocol_msg(input), "invalid multibulk length", "{input:?}");
        }
        for input in [&b"*1\r\n$04\r\nPING\r\n"[..], b"*1\r\n$-0\r\n\r\n", b"*1\r\n$00\r\n\r\n"] {
            assert_eq!(protocol_msg(input), "invalid bulk length", "{input:?}");
        }
        // Plain zero and normal values still work.
        assert_eq!(decode_all(b"*0\r\n*1\r\n$0\r\n\r\n").unwrap(), vec![vec![b("")]]);
        assert_eq!(decode_all(b"*1\r\n$10\r\n0123456789\r\n").unwrap(), vec![vec![b("0123456789")]]);
    }

    #[test]
    fn limits_are_inclusive() {
        // Max array length is accepted (and simply waits for more bytes).
        let mut codec = RespCodec::new();
        let mut buf = BytesMut::from(&b"*1048576\r\n"[..]);
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        // Max bulk length is accepted.
        let mut codec = RespCodec::new();
        let mut buf = BytesMut::from(&b"*1\r\n$536870912\r\n"[..]);
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
    }

    #[test]
    fn declared_sizes_are_never_preallocated() {
        let mut codec = RespCodec::new();
        let mut buf = BytesMut::from(&b"*1048576\r\n$536870912\r\nabc"[..]);
        assert_eq!(codec.decode(&mut buf).unwrap(), None);
        assert!(codec.state.args.capacity() <= INITIAL_ARGS_CAPACITY);
        assert!(buf.capacity() < 1024 * 1024);
    }

    #[test]
    fn overlong_header_line_is_rejected() {
        let mut input = b"*".to_vec();
        input.extend(std::iter::repeat_n(b'1', 100));
        assert_eq!(protocol_msg(&input), "invalid multibulk length");
    }

    #[test]
    fn missing_crlf_after_bulk_is_rejected() {
        assert_eq!(
            protocol_msg(b"*1\r\n$3\r\nabcXY"),
            "invalid bulk length"
        );
    }

    #[test]
    fn garbage_never_panics() {
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let alphabet = b"*$\r\n0123456789-+abc\x00\xff";
        for _ in 0..2000 {
            let len = (next() % 40) as usize;
            let input: Vec<u8> = (0..len)
                .map(|_| alphabet[(next() % alphabet.len() as u64) as usize])
                .collect();
            let _ = decode_all(&input);
        }
    }
}
