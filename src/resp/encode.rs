use bytes::{BufMut, BytesMut};
use tokio_util::codec::Encoder;

use super::{CodecError, Frame, RespCodec};

impl Encoder<Frame> for RespCodec {
    type Error = CodecError;

    fn encode(&mut self, item: Frame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        write_frame(&item, dst);
        Ok(())
    }
}

fn write_frame(frame: &Frame, dst: &mut BytesMut) {
    match frame {
        Frame::Simple(s) => write_line(b'+', s.as_bytes(), dst),
        Frame::Error(s) => write_line(b'-', s, dst),
        Frame::Integer(n) => {
            dst.put_u8(b':');
            dst.extend_from_slice(n.to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
        }
        Frame::Bulk(b) => {
            dst.put_u8(b'$');
            dst.extend_from_slice(b.len().to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
            dst.extend_from_slice(b);
            dst.extend_from_slice(b"\r\n");
        }
        Frame::NullBulk => dst.extend_from_slice(b"$-1\r\n"),
        Frame::NullArray => dst.extend_from_slice(b"*-1\r\n"),
        Frame::Array(items) => {
            dst.put_u8(b'*');
            dst.extend_from_slice(items.len().to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
            for item in items {
                write_frame(item, dst);
            }
        }
    }
}

/// Write a single-line frame. CR/LF inside the text would break framing, so
/// they are replaced by spaces (as Redis does for error strings).
fn write_line(prefix: u8, text: &[u8], dst: &mut BytesMut) {
    dst.put_u8(prefix);
    for &byte in text {
        dst.put_u8(if byte == b'\r' || byte == b'\n' { b' ' } else { byte });
    }
    dst.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn enc(frame: Frame) -> Vec<u8> {
        let mut codec = RespCodec::new();
        let mut buf = BytesMut::new();
        codec.encode(frame, &mut buf).unwrap();
        buf.to_vec()
    }

    #[test]
    fn simple_string() {
        assert_eq!(enc(Frame::Simple("OK".into())), b"+OK\r\n");
    }

    #[test]
    fn error() {
        assert_eq!(
            enc(Frame::Error("ERR unknown command".into())),
            b"-ERR unknown command\r\n"
        );
    }

    #[test]
    fn integers() {
        assert_eq!(enc(Frame::Integer(42)), b":42\r\n");
        assert_eq!(enc(Frame::Integer(0)), b":0\r\n");
        assert_eq!(enc(Frame::Integer(-7)), b":-7\r\n");
        assert_eq!(
            enc(Frame::Integer(i64::MIN)),
            b":-9223372036854775808\r\n"
        );
    }

    #[test]
    fn bulk_strings() {
        assert_eq!(enc(Frame::Bulk(Bytes::from_static(b"foo"))), b"$3\r\nfoo\r\n");
        assert_eq!(enc(Frame::Bulk(Bytes::new())), b"$0\r\n\r\n");
    }

    #[test]
    fn bulk_is_binary_safe() {
        assert_eq!(
            enc(Frame::Bulk(Bytes::from_static(b"a\r\n\x00\xff"))),
            b"$5\r\na\r\n\x00\xff\r\n"
        );
    }

    #[test]
    fn nulls() {
        assert_eq!(enc(Frame::NullBulk), b"$-1\r\n");
        assert_eq!(enc(Frame::NullArray), b"*-1\r\n");
    }

    #[test]
    fn arrays() {
        assert_eq!(enc(Frame::Array(vec![])), b"*0\r\n");
        assert_eq!(
            enc(Frame::Array(vec![
                Frame::Bulk(Bytes::from_static(b"k")),
                Frame::Bulk(Bytes::from_static(b"v")),
            ])),
            b"*2\r\n$1\r\nk\r\n$1\r\nv\r\n"
        );
    }

    #[test]
    fn nested_and_mixed_arrays() {
        assert_eq!(
            enc(Frame::Array(vec![
                Frame::Integer(1),
                Frame::NullBulk,
                Frame::Array(vec![Frame::Simple("x".into())]),
            ])),
            b"*3\r\n:1\r\n$-1\r\n*1\r\n+x\r\n"
        );
    }

    #[test]
    fn line_frames_cannot_inject_crlf() {
        assert_eq!(enc(Frame::Simple("a\r\nb".into())), b"+a  b\r\n");
        assert_eq!(enc(Frame::Error("ERR x\ny".into())), b"-ERR x y\r\n");
    }

    #[test]
    fn protocol_error_reply_matches_redis() {
        let err = CodecError::protocol("invalid bulk length");
        let frame = err.to_frame().unwrap();
        assert_eq!(enc(frame), b"-ERR Protocol error: invalid bulk length\r\n");
    }

    #[test]
    fn multiple_frames_append_in_order() {
        let mut codec = RespCodec::new();
        let mut buf = BytesMut::new();
        codec.encode(Frame::Simple("PONG".into()), &mut buf).unwrap();
        codec.encode(Frame::Integer(1), &mut buf).unwrap();
        assert_eq!(&buf[..], b"+PONG\r\n:1\r\n");
    }
}
