use std::collections::HashMap;

use tokio::sync::MutexGuard;

use crate::{
    context::CONN_STATE,
    core_time::get_cached_time_ms,
    db::{
        LockedDb,
        eviction::{MemoryCache, traits::KvOperator},
    },
    domain::command::{DelCommand, TtlCommand},
    error::{Command, Frame, KvError},
    executor::{CommandContext, Executor},
};

type ShardMap = HashMap<usize, LockedDb>;

pub(super) enum WriteShards<'a> {
    Owned(ShardMap),
    Lua(MutexGuard<'a, ShardMap>),
}

impl<'a> WriteShards<'a> {
    pub(super) async fn lock(
        ctx: &'a CommandContext,
        mut indices: Vec<usize>,
    ) -> Result<Self, KvError> {
        indices.sort_unstable();
        indices.dedup();

        match ctx {
            CommandContext::Normal { db, .. } | CommandContext::Recovery { db } => {
                let db_index = CONN_STATE.with(|state| state.selected_db);
                let mut shards = HashMap::with_capacity(indices.len());
                for index in indices {
                    shards.insert(index, db.store.get_lock_write(db_index, index).await);
                }
                Ok(Self::Owned(shards))
            }
            CommandContext::Lua { lua_sessions } => {
                let shards = lua_sessions.lock().await;
                for index in indices {
                    if !shards.contains_key(&index) {
                        return Err(KvError::ProtocolError(format!(
                            "脚本访问了未在 KEYS 中声明的 key（shard {index}）"
                        )));
                    }
                }
                Ok(Self::Lua(shards))
            }
        }
    }

    pub(super) fn map(&mut self) -> &mut ShardMap {
        match self {
            Self::Owned(shards) => shards,
            Self::Lua(shards) => shards,
        }
    }
}

impl Executor for DelCommand {
    async fn execute(&self, ctx: CommandContext) -> Result<Frame, KvError> {
        let indices: Vec<_> = self.keys.iter().map(MemoryCache::get_shard_index).collect();
        let prepared_aof = match &ctx {
            CommandContext::Normal {
                connect_content, ..
            } => Some((&connect_content.aof_tx, self.aof_bytes())),
            _ => None,
        };

        let mut locks = WriteShards::lock(&ctx, indices.clone()).await?;
        let aof = if let Some((sender, bytes)) = prepared_aof {
            let permit = sender
                .reserve()
                .await
                .map_err(|_| KvError::ProtocolError("AOF 写入队列已关闭".into()))?;
            Some((permit, bytes))
        } else {
            None
        };

        let now = get_cached_time_ms();
        let shards = locks.map();
        let mut deleted = 0;
        for (key, index) in self.keys.iter().zip(indices) {
            let shard = shards.get_mut(&index).expect("DEL 已取得该分片写锁");
            if let Some(entry) = shard.take(key)
                && entry.expires_at.is_none_or(|deadline| deadline >= now)
            {
                deleted += 1;
            }
        }

        if deleted != 0 {
            if let Some((permit, bytes)) = aof {
                permit.send(bytes);
            } else if matches!(&ctx, CommandContext::Lua { .. }) {
                ctx.write_aof(Command::Del(self.clone())).await?;
            }
        }

        Ok(Frame::Integer(deleted))
    }
}

impl Executor for TtlCommand {
    async fn execute(&self, ctx: CommandContext) -> Result<Frame, KvError> {
        let mut own_lock;
        let mut sessions_guard;
        let shard = get_read_lock!(ctx, &self.key, own_lock, sessions_guard);
        let seconds = match shard.select(&self.key) {
            None => -2,
            Some(entry) => match entry.expires_at {
                None => -1,
                Some(deadline) => {
                    let now = get_cached_time_ms();
                    if deadline < now {
                        -2
                    } else {
                        ((deadline - now).saturating_add(500) / 1_000) as i64
                    }
                }
            },
        };
        Ok(Frame::Integer(seconds))
    }
}
