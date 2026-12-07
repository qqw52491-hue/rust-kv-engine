use bytes::Bytes;
use itoa::Buffer;

use crate::{
    context::ConnectionContent,
    core_time::get_cached_time_ms,
    db::{Db, LockedDb},
    error::{Command, Frame, KvError},
    lua::lua_work::CURRENT_ENV,
    replication::master::{REPLICATION_HUB, broadcast_bytes_to_slaves},
};
use std::sync::Arc;

#[macro_export]
macro_rules! get_write_lock {
    ($ctx:expr, $key:expr, $own_lock:ident, $sessions_guard:ident) => {
        match &$ctx {
            crate::executor::CommandContext::Lua { lua_sessions } => {
                let shard_index = crate::db::eviction::MemoryCache::get_shard_index($key);
                $sessions_guard = lua_sessions.lock().await;
                match $sessions_guard.get_mut(&shard_index) {
                    Some(lock) => lock,
                    None => return Err(crate::error::KvError::ProtocolError(
                        format!("脚本访问了未在 KEYS 中声明的 key（shard {}）", shard_index)
                    )),
                }
            }
            crate::executor::CommandContext::Normal { db, .. }
            | crate::executor::CommandContext::Recovery { db } => {
                $own_lock = db.store.lock_write($key).await;
                &mut $own_lock
            }
        }
    };
}

#[macro_export]
macro_rules! get_read_lock {
    ($ctx:expr, $key:expr, $own_lock:ident, $sessions_guard:ident) => {
        match &$ctx {
            crate::executor::CommandContext::Lua { lua_sessions } => {
                let shard_index = crate::db::eviction::MemoryCache::get_shard_index($key);
                $sessions_guard = lua_sessions.lock().await;
                match $sessions_guard.get_mut(&shard_index) {
                    Some(lock) => lock,
                    None => return Err(crate::error::KvError::ProtocolError(
                        format!("脚本访问了未在 KEYS 中声明的 key（shard {}）", shard_index)
                    )),
                }
            }
            crate::executor::CommandContext::Normal { db, .. }
            | crate::executor::CommandContext::Recovery { db } => {
                $own_lock = db.store.lock_read($key).await;
                &mut $own_lock
            }
        }
    };
}

mod common;
pub mod hash;
pub mod json;
pub mod list;
#[cfg(test)]
mod list_test;
pub(crate) mod set_batch;
mod string;
pub mod zset;

#[derive(Clone)]
pub enum CommandContext {
    Normal {
        db: Db,
        connect_content: Arc<ConnectionContent>,
    },
    Lua {
        lua_sessions: Arc<tokio::sync::Mutex<std::collections::HashMap<usize, LockedDb>>>,
    },
    Recovery {
        db: Db,
    },
}

impl CommandContext {
    /// 记录已经生效的写入。需要保持写入顺序时，调用方应在释放写锁前调用。
    pub async fn send_aof(&self, cmd: Command) {
        let connect_content = match self {
            Self::Normal { connect_content, .. } => connect_content,
            Self::Lua { .. } => {
                CURRENT_ENV.with_borrow_mut(|current| {
                    let env = current.as_mut().expect("Lua 命令需要执行环境");
                    env.lua_aof_buffer.push(cmd);
                });
                return;
            }
            Self::Recovery { .. } => return,
        };

        let (tx, mut rx) = tokio::sync::mpsc::channel(10);
        if let Err(e) = cmd
            .encode_aof_command(crate::aof_encoder::AofContent {
                aof_tx: &tx,
                shutdown_tx: &connect_content.shutdown_tx,
            })
            .await
        {
            eprintln!("AOF Append Failed: {}", e);
        }

        while let Ok(msg) = rx.try_recv() {
            let _ = connect_content.aof_tx.send(msg.clone()).await;
            crate::replication::master::broadcast_bytes_to_slaves(msg);
        }
    }
}

fn publish_aof(permit: tokio::sync::mpsc::Permit<'_, Vec<u8>>, bytes: Vec<u8>) {
    if REPLICATION_HUB.receiver_count() == 0 {
        permit.send(bytes);
    } else {
        permit.send(bytes.clone());
        broadcast_bytes_to_slaves(bytes);
    }
}

pub trait Executor {
    fn execute(
        &self,
        ctx: CommandContext,
    ) -> impl std::future::Future<Output = Result<Frame, KvError>> + Send;
}

pub fn calculate_expiration_timestamp_ms(expiration: &crate::error::Expiration) -> u64 {
    let now = get_cached_time_ms();
    match expiration {
        crate::error::Expiration::PX(ms) => now + ms,
        crate::error::Expiration::EX(s) => now + s * 1000,
        crate::error::Expiration::EXAT(s) => s.saturating_mul(1000),
        crate::error::Expiration::PXAT(ms) => *ms,
    }
}

pub fn parse_int_from_bytes(i: i64) -> Bytes {
    let mut buffer = Buffer::new();
    let printed_str = buffer.format(i);
    Bytes::copy_from_slice(printed_str.as_bytes())
}

pub fn bytes_to_i64_fast(b: &Bytes) -> Option<i64> {
    let result = lexical_core::parse::<i64>(b);
    result.ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exat_seconds_are_converted_to_milliseconds() {
        assert_eq!(
            calculate_expiration_timestamp_ms(&crate::error::Expiration::EXAT(1_700_000_000)),
            1_700_000_000_000
        );
    }

    #[test]
    fn pxat_is_already_in_milliseconds() {
        assert_eq!(
            calculate_expiration_timestamp_ms(&crate::error::Expiration::PXAT(1_700_000_000_123)),
            1_700_000_000_123
        );
    }
}
