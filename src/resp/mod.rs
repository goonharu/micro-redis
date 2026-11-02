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
