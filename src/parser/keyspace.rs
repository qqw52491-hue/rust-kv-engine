use std::{sync::Arc, vec::IntoIter};

use crate::{
    domain::command::{DelCommand, IncrByCommand, TtlCommand},
    error::{Command, Frame, KvError},
    parser::{Parser, extract_bulk_integer, extract_bulk_string},
};

impl Parser for DelCommand {
    fn parse(args: IntoIter<Frame>, _: String) -> Result<Command, KvError> {
        if args.len() == 0 {
            return Err(KvError::ProtocolError("DEL 需要至少一个键".into()));
        }

        let keys = args
            .map(|frame| extract_bulk_string(Some(frame)).map(Arc::new))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Command::Del(DelCommand { keys }))
    }
}

impl Parser for TtlCommand {
    fn parse(mut args: IntoIter<Frame>, _: String) -> Result<Command, KvError> {
        if args.len() != 1 {
            return Err(KvError::ProtocolError("TTL 需要一个键".into()));
        }
        let key = Arc::new(extract_bulk_string(args.next())?);
        Ok(Command::Ttl(TtlCommand { key }))
    }
}

impl Parser for IncrByCommand {
    fn parse(mut args: IntoIter<Frame>, name: String) -> Result<Command, KvError> {
        let explicit_delta = name == "INCRBY";
        if args.len() != 1 + usize::from(explicit_delta) {
            return Err(KvError::ProtocolError(format!("{name} 参数数量错误")));
        }
        let key = Arc::new(extract_bulk_string(args.next())?);
        let delta = if explicit_delta {
            extract_bulk_integer(args.next())?
        } else {
            1
        };
        Ok(Command::IncrBy(IncrByCommand { key, delta }))
    }
}
