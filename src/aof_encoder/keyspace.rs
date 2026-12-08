use bytes::Bytes;

use crate::{
    aof_encoder::{AofContent, AofEncoder},
    domain::command::DelCommand,
    error::Frame,
};

impl DelCommand {
    pub(crate) fn aof_bytes(&self) -> Vec<u8> {
        let mut frames = Vec::with_capacity(self.keys.len() + 1);
        frames.push(Frame::Bulk(Bytes::from_static(b"DEL")));
        frames.extend(
            self.keys
                .iter()
                .map(|key| Frame::Bulk(Bytes::copy_from_slice(key.as_bytes()))),
        );
        Frame::Array(frames).serialize()
    }
}

impl AofEncoder for DelCommand {
    async fn encode_aof(&self, ctx: AofContent<'_>) -> Result<(), String> {
        ctx.aof_tx
            .send(self.aof_bytes())
            .await
            .map_err(|error| error.to_string())
    }
}
