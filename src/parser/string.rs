use std::{sync::Arc, vec::IntoIter};

use crate::{
    error::{Command, Expiration, Frame, GetCommand, KvError, SetCommand, SetCondition},
    parser::{Parser, extract_bulk_bytes, extract_bulk_integer, extract_bulk_string},
};

impl Parser for SetCommand {
    fn parse(mut itor: IntoIter<Frame>, _command_name: String) -> Result<Command, KvError> {
        let key = extract_bulk_string(itor.next())?;
        let value = extract_bulk_bytes(itor.next())?;
        let mut expiration: Option<Expiration> = None;
        let mut condition: Option<SetCondition> = None;
        while let Some(frame) = itor.next() {
            match frame {
                Frame::Bulk(ref bytes) if bytes.eq_ignore_ascii_case(b"PX") => {
                    if let Some(time_frame) = itor.next() {
                        let time = extract_bulk_integer(Some(time_frame))?;
                        if time <= 0 {
                            return Err(KvError::ProtocolError("PX 过期时间必须大于 0".into()));
                        }
                        expiration = Some(Expiration::PX(time as u64));
                    } else {
                        return Err(KvError::ProtocolError("PX 需要一个时间参数".into()));
                    }
                }
                Frame::Bulk(ref bytes) if bytes.eq_ignore_ascii_case(b"EX") => {
                    if let Some(time_frame) = itor.next() {
                        let time = extract_bulk_integer(Some(time_frame))?;
                        if time <= 0 {
                            return Err(KvError::ProtocolError("EX 过期时间必须大于 0".into()));
                        }
                        expiration = Some(Expiration::EX(time as u64));
                    } else {
                        return Err(KvError::ProtocolError("EX 需要一个时间参数".into()));
                    }
                }
                Frame::Bulk(ref bytes) if bytes.eq_ignore_ascii_case(b"PXAT") => {
                    if let Some(time_frame) = itor.next() {
                        // AOF records preserve the full absolute deadline used by the store.
                        let time = extract_bulk_string(Some(time_frame))?
                            .parse::<u64>()
                            .map_err(|_| KvError::ProtocolError("PXAT 需要有效的时间戳".into()))?;
                        if time == 0 {
                            return Err(KvError::ProtocolError("PXAT 过期时间必须大于 0".into()));
                        }
                        expiration = Some(Expiration::PXAT(time));
                    } else {
                        return Err(KvError::ProtocolError("PXAT 需要一个时间参数".into()));
                    }
                }
                Frame::Bulk(ref bytes) if bytes.eq_ignore_ascii_case(b"EXAT") => {
                    if let Some(time_frame) = itor.next() {
                        let time = extract_bulk_integer(Some(time_frame))?;
                        if time <= 0 {
                            return Err(KvError::ProtocolError("EXAT 过期时间必须大于 0".into()));
                        }
                        expiration = Some(Expiration::EXAT(time as u64));
                    } else {
                        return Err(KvError::ProtocolError("EXAT 需要一个时间参数".into()));
                    }
                }
                Frame::Bulk(ref bytes) if bytes.eq_ignore_ascii_case(b"NX") => {
                    if condition.is_some() {
                        return Err(KvError::ProtocolError("只能指定 NX 或 XX 中的一个".into()));
                    }
                    condition = Some(SetCondition::NX);
                }
                Frame::Bulk(ref bytes) if bytes.eq_ignore_ascii_case(b"XX") => {
                    if condition.is_some() {
                        return Err(KvError::ProtocolError("只能指定 NX 或 XX 中的一个".into()));
                    }
                    condition = Some(SetCondition::XX);
                }
                _ => {
                    return Err(KvError::ProtocolError("未知的参数".into()));
                }
            }
        }
        Ok(Command::Set(SetCommand {
            key: Arc::new(key),
            value,
            expiration,
            condition,
        }))
    }
}

impl Parser for GetCommand {
    fn parse(mut itor: IntoIter<Frame>, _command_name: String) -> Result<Command, KvError> {
        let key = extract_bulk_string(itor.next())?;
        Ok(Command::Get(GetCommand { key: Arc::new(key) }))
    }
}

use crate::domain::MGetCommand;
use crate::domain::MSetCommand;

impl Parser for MSetCommand {
    fn parse(mut itor: IntoIter<Frame>, _command_name: String) -> Result<Command, KvError> {
        let mut keys_and_values = Vec::new();
        while let Some(key_frame) = itor.next() {
            let key = extract_bulk_string(Some(key_frame))?;
            if let Ok(value) = extract_bulk_bytes(itor.next()) {
                keys_and_values.push((Arc::new(key), value));
            } else {
                return Err(KvError::ProtocolError("mset value 缺失".into()));
            }
        }
        if keys_and_values.is_empty() {
            return Err(KvError::ProtocolError("mset 参数错误".into()));
        }
        Ok(Command::MSet(MSetCommand { keys_and_values }))
    }
}

impl Parser for MGetCommand {
    fn parse(mut itor: IntoIter<Frame>, _command_name: String) -> Result<Command, KvError> {
        let mut keys = Vec::new();
        while let Ok(key) = extract_bulk_string(itor.next()) {
            keys.push(Arc::new(key));
        }
        if keys.is_empty() {
            return Err(KvError::ProtocolError("mget 参数错误".into()));
        }
        Ok(Command::MGet(MGetCommand { keys }))
    }
}
