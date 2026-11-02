use bytes::Bytes;
use tokio_util::codec::Decoder;

use super::{CodecError, RespCodec};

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

    fn decode(&mut self, _src: &mut bytes::BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let _ = &self.state;
        Ok(None)
    }
}
