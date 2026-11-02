use bytes::BytesMut;
use tokio_util::codec::Encoder;

use super::{CodecError, Frame, RespCodec};

impl Encoder<Frame> for RespCodec {
    type Error = CodecError;

    fn encode(&mut self, _item: Frame, _dst: &mut BytesMut) -> Result<(), Self::Error> {
        Ok(())
    }
}
