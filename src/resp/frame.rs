use bytes::Bytes;

/// Every RESP2 reply type (D3f).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// `+OK\r\n`
    Simple(String),
    /// `-ERR message\r\n` (the text includes the error prefix, e.g. `WRONGTYPE …`).
    /// Bytes, not a `String`: like Redis, some errors echo client input as is.
    Error(Bytes),
    /// `:42\r\n`
    Integer(i64),
    /// `$3\r\nfoo\r\n`
    Bulk(Bytes),
    /// Null bulk string: `$-1\r\n`
    NullBulk,
    /// Null array: `*-1\r\n`
    NullArray,
    /// `*2\r\n…`
    Array(Vec<Frame>),
}
