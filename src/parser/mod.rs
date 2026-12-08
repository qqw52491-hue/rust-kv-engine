use std::vec::IntoIter;

use bytes::Bytes;

use crate::error::{Command, Frame, KvError};
mod common;
mod hash;
mod keyspace;
pub mod json;
mod list;
pub mod string;
pub mod zset;
/// 尝试从一个 Frame 中提取出 Bulk String 并转换为 String
pub fn extract_bulk_string(frame: Option<Frame>) -> Result<String, KvError> {
    match frame {
        Some(Frame::Bulk(bytes)) => {
            String::from_utf8(bytes.into()).map_err(|e| KvError::ProtocolError(e.to_string()))
        }
        _ => Err(KvError::ProtocolError("期望参数是批量字符串".into())),
    }
}

/// 尝试从一个 Frame 中提取出 Bulk String 并转换为 String
fn extract_bulk_integer(frame: Option<Frame>) -> Result<i64, KvError> {
    extract_bulk_string(frame)?
        .parse::<i64>()
        .map_err(|e| KvError::ProtocolError(e.to_string()))
}

/// 尝试从一个 Frame 中提取出 Bulk Bytes
fn extract_bulk_bytes(frame: Option<Frame>) -> Result<Bytes, KvError> {
    match frame {
        Some(Frame::Bulk(bytes)) => Ok(bytes),
        _ => Err(KvError::ProtocolError("期望参数是批量字符串".into())),
    }
}

pub trait Parser {
    fn parse(itor: IntoIter<Frame>, command_name: String) -> Result<Command, KvError>;
}
