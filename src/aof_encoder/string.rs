use bytes::Bytes;
use itoa::Buffer;

use crate::{
    aof_encoder::{AofContent, AofEncoder},
    error::{Expiration, Frame, MSetCommand, SetCommand},
    executor::calculate_expiration_timestamp_ms,
};

impl SetCommand {
    pub(crate) fn aof_bytes(&self, expiration: Option<&Expiration>) -> Vec<u8> {
        let mut output = Vec::with_capacity(self.key.len() + self.value.len() + 64);
        append_set_record(&mut output, self.key.as_bytes(), &self.value, expiration);
        output
    }
}

pub(crate) fn append_set_record(
    output: &mut Vec<u8>,
    key: &[u8],
    value: &[u8],
    expiration: Option<&Expiration>,
) {
    output.extend_from_slice(if expiration.is_some() {
        b"*5\r\n$3\r\nSET\r\n"
    } else {
        b"*3\r\n$3\r\nSET\r\n"
    });
    append_bulk(output, key);
    append_bulk(output, value);
    if let Some(expiration) = expiration {
        let (option, timestamp): (&[u8], u64) = match expiration {
            Expiration::EXAT(seconds) => (b"EXAT", *seconds),
            Expiration::PXAT(ms) => (b"PXAT", *ms),
            Expiration::EX(_) | Expiration::PX(_) => {
                (b"PXAT", calculate_expiration_timestamp_ms(expiration))
            }
        };
        append_bulk(output, option);
        append_bulk(output, Buffer::new().format(timestamp).as_bytes());
    }
}

fn append_bulk(output: &mut Vec<u8>, bytes: &[u8]) {
    output.push(b'$');
    output.extend_from_slice(Buffer::new().format(bytes.len()).as_bytes());
    output.extend_from_slice(b"\r\n");
    output.extend_from_slice(bytes);
    output.extend_from_slice(b"\r\n");
}

impl AofEncoder for SetCommand {
    async fn encode_aof<'a>(&self, ctx: AofContent<'a>) -> Result<(), String> {
        ctx.aof_tx
            .send(self.aof_bytes(self.expiration.as_ref()))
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
