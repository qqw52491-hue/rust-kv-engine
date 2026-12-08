use std::sync::{Arc, OnceLock};

use crate::Db;
use crate::context::ConnectionContent;
use crate::error::{Command, Frame, KvError};
use crate::executor::{CommandContext, Executor};
use crate::replication::Replication;

static COMMANDS_TOTAL: OnceLock<metrics::Counter> = OnceLock::new();

pub fn init_command_metrics() {
    COMMANDS_TOTAL.get_or_init(|| metrics::counter!("kv_commands_total"));
}

pub(crate) fn record_commands(count: u64) {
    if let Some(counter) = COMMANDS_TOTAL.get() {
        counter.increment(count);
    } else {
        metrics::counter!("kv_commands_total").increment(count);
    }
}

// 假定：Command: Clone
pub async fn execute_command(command: Command, db: &Db) -> Result<Frame, KvError> {
    let ctx = CommandContext::Recovery { db: db.clone() };
    command.execute(ctx).await
}

macro_rules! delegate_execute {
    ($self:expr, $ctx:expr, [ $($variant:ident),+ $(,)? ]) => {
        match $self {
            $( Command::$variant(c) => c.execute($ctx).await, )+
        }
    };
}

impl Executor for Command {
    async fn execute(&self, ctx: CommandContext) -> Result<Frame, KvError> {
        record_commands(1);

        delegate_execute!(
            self,
            ctx,
            [
                Get,
                Set,
                Del,
                Ttl,
                IncrBy,
                Ping,
                Unimplement,
                EvalCommand,
                LPush,
                LPop,
                BLPop,
                HSet,
                HGet,
                HDel,
                MSet,
                MGet,
                Multi,
                Exec,
                MultiGroup,
                JsonSet,
                JsonGet,
                ZAdd,
                ZScore,
                ZRank,
                ZRange,
                ZRem
            ]
        )
    }
}

impl Executor for Vec<Command> {
    async fn execute(&self, _ctx: CommandContext) -> Result<Frame, KvError> {
        Ok(Frame::Null)
    }
}

pub async fn execute_command_normal(
    command: Command,
    db: &Db,
    connect_content: &Arc<ConnectionContent>,
) -> Result<Frame, KvError> {
    if let Some(Replication::Replica(replica)) = &connect_content.replication {
        return replica.execute(command).await;
    }

    let ctx = CommandContext::Normal {
        db: db.clone(),
        connect_content: Arc::clone(connect_content),
    };

    let frame: Frame = command.execute(ctx).await?;

    Ok(frame)
}

impl Frame {
    pub fn serialize(&self) -> Vec<u8> {
        match self {
            Frame::Simple(s) => format!("+{}\r\n", s).into_bytes(),
            Frame::Error(s) => format!("-{}\r\n", s).into_bytes(),
            Frame::Integer(i) => format!(":{}\r\n", i).into_bytes(),
            Frame::Null => b"$-1\r\n".to_vec(),
            Frame::Bulk(bytes) => {
                let mut length_buffer = itoa::Buffer::new();
                let length = length_buffer.format(bytes.len());
                let mut buf = Vec::with_capacity(5 + length.len() + bytes.len());
                buf.push(b'$');
                buf.extend_from_slice(length.as_bytes());
                buf.extend_from_slice(b"\r\n");
                buf.extend_from_slice(bytes);
                buf.extend_from_slice(b"\r\n");
                buf
            }
            Frame::Array(frames) => {
                let mut buf = format!("*{}\r\n", frames.len()).into_bytes();
                for frame in frames {
                    buf.extend_from_slice(&frame.serialize());
                }
                buf
            }
        }
    }
}
