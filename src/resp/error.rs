use std::io;

use super::Frame;

/// Codec errors (D3g).
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// Malformed RESP. Reply with [`CodecError::to_frame`], then close the
    /// connection: the byte stream cannot be resynchronized (D3b).
    #[error("Protocol error: {0}")]
    Protocol(String),
    /// Required by tokio-util's `Decoder`/`Encoder`. Just close.
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl CodecError {
    pub(super) fn protocol(msg: impl Into<String>) -> Self {
        Self::Protocol(msg.into())
    }

    /// The reply to send before closing, for a protocol error: `-ERR Protocol error: …`.
    pub fn to_frame(&self) -> Option<Frame> {
        match self {
            Self::Protocol(_) => Some(Frame::Error(format!("ERR {self}").into())),
            Self::Io(_) => None,
        }
    }
}
