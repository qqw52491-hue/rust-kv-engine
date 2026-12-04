use bytes::Bytes;

use crate::{
    aof_encoder::{AofContent, AofEncoder, parse_int_from_bytes},
    error::{Expiration, Frame, MSetCommand, SetCommand},
    executor::calculate_expiration_timestamp_ms,
};

impl AofEncoder for SetCommand {
    async fn encode_aof<'a>(
        &self,
        // 2. 将这个生命周期 'ctx 应用到 CommandContext 的引用上
        ctx: AofContent<'a>,
    ) -> Result<(), String> {
        let mut frame_vec = vec![crate::error::Frame::Bulk(Bytes::from_static(b"SET"))];
        frame_vec.push(crate::error::Frame::Bulk(Bytes::copy_from_slice(
            self.key.as_bytes(),
        )));
        frame_vec.push(crate::error::Frame::Bulk(Bytes::from(self.value.clone())));
        if let Some(expiration) = &self.expiration {
            let (option, timestamp): (&[u8], u64) = match expiration {
                Expiration::EXAT(seconds) => (b"EXAT", *seconds),
                Expiration::PXAT(ms) => (b"PXAT", *ms),
                Expiration::EX(_) | Expiration::PX(_) => {
                    (b"PXAT", calculate_expiration_timestamp_ms(expiration))
                }
            };
            frame_vec.push(Frame::Bulk(Bytes::from_static(option)));
            frame_vec.push(Frame::Bulk(parse_int_from_bytes(timestamp)));
        }
        ctx.aof_tx
            .send(Frame::Array(frame_vec).serialize())
            .await
            .map_err(|e| format!("发送AOF消息失败: {}", e))
    }
}

impl MSetCommand {
    pub(crate) fn aof_bytes(&self) -> Vec<u8> {
        let mut frame_vec = vec![Frame::Bulk(Bytes::from_static(b"MSET"))];
        for (key, val) in &self.keys_and_values {
            frame_vec.push(Frame::Bulk(Bytes::copy_from_slice(key.as_bytes())));
            frame_vec.push(Frame::Bulk(val.clone()));
        }
        Frame::Array(frame_vec).serialize()
    }
}

impl AofEncoder for MSetCommand {
    async fn encode_aof<'a>(&self, ctx: AofContent<'a>) -> Result<(), String> {
        ctx.aof_tx
            .send(self.aof_bytes())
            .await
            .map_err(|e| format!("发送AOF消息失败: {}", e))
    }
}
