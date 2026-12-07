use std::collections::HashMap;

use bytes::Bytes;

use crate::{
    context::CONN_STATE,
    db::eviction::{MemoryCache, traits::KvOperator},
    error::{Command, Expiration, Frame, GetCommand, KvError, SetCommand},
    executor::{
        CommandContext, Executor, bytes_to_i64_fast, calculate_expiration_timestamp_ms,
        parse_int_from_bytes,
    },
    types::{Element, Value, ValueEntry},
};

impl Executor for SetCommand {
    async fn execute(&self, ctx: CommandContext) -> Result<Frame, KvError> {
        let expires_at = self
            .expiration
            .as_ref()
            .map(calculate_expiration_timestamp_ms);
        //再这里创建value
        let value_obj = match bytes_to_i64_fast(&self.value) {
            Some(i) => ValueEntry::new(Value::Simple(Element::Int(i)), expires_at),
            None => ValueEntry::new(Value::Simple(Element::String(self.value.clone())), expires_at),
        };

        if self.condition.is_none()
            && self.expiration.is_none()
            && let CommandContext::Normal { connect_content, .. } = &ctx
            && let Some(batcher) = &connect_content.set_batcher
        {
            let db_index = CONN_STATE.with(|state| state.selected_db);
            batcher.submit(db_index, self, value_obj).await?;
            return Ok(Frame::Simple("OK".into()));
        }

        // 回放沿用与内存写入相同的过期截止时间。
        let expiration = match &self.expiration {
            Some(Expiration::EXAT(seconds)) => Some(Expiration::EXAT(*seconds)),
            _ => expires_at.map(Expiration::PXAT),
        };
        let aof = if let CommandContext::Normal { connect_content, .. } = &ctx {
            Some((connect_content, self.aof_bytes(expiration.as_ref())))
        } else {
            None
        };

        {
            let mut own_lock;
            let mut sessions_guard;
            let map = get_write_lock!(ctx, &self.key, own_lock, sessions_guard);

            // Check NX / XX condition
            if let Some(condition) = &self.condition {
                let exists = map.select(&self.key).is_some();
                match condition {
                    crate::error::SetCondition::NX if exists => {
                        return Ok(Frame::Null); // Key already exists, NX fails, return nil
                    }
                    crate::error::SetCondition::XX if !exists => {
                        return Ok(Frame::Null); // Key doesn't exist, XX fails, return nil
                    }
                    _ => {}
                }
            }

            // 写锁保持到入队结束，使同一分片的日志顺序与内存写入顺序一致。
            let aof = if let Some((connect_content, bytes)) = aof {
                let permit = connect_content
                    .aof_tx
                    .reserve()
                    .await
                    .map_err(|_| KvError::ProtocolError("AOF 写入队列已关闭".into()))?;
                Some((permit, bytes))
            } else {
                None
            };
            map.insert(self.key.clone(), value_obj);
            if let Some((permit, bytes)) = aof {
                permit.send(bytes);
            } else if matches!(&ctx, CommandContext::Lua { .. }) {
                ctx.send_aof(Command::Set(SetCommand {
                    key: self.key.clone(),
                    value: self.value.clone(),
                    expiration,
                    condition: None,
                }))
                .await;
            }
        };

        Ok(Frame::Simple("OK".to_string()))
    }
}

impl Executor for GetCommand {
    async fn execute(&self, ctx: CommandContext) -> Result<Frame, KvError> {
        let mut own_lock;
        let mut sessions_guard;
        let map = get_read_lock!(ctx, &self.key, own_lock, sessions_guard);
        match map.select(&self.key).map(|entry| &entry.data) {
            Some(Value::Simple(Element::String(bytes))) => Ok(Frame::Bulk(bytes.clone())),
            Some(Value::Simple(Element::Int(value))) => {
                Ok(Frame::Bulk(parse_int_from_bytes(*value)))
            }
            _ => Ok(Frame::Null),
        }
    }
}

use crate::domain::MSetCommand;

impl Executor for MSetCommand {
    async fn execute(&self, ctx: CommandContext) -> Result<Frame, KvError> {
        let writes: Vec<_> = self
            .keys_and_values
            .iter()
            .map(|(key, value)| {
                let element = match bytes_to_i64_fast(value) {
                    Some(i) => Element::Int(i),
                    None => Element::String(value.clone()),
                };
                (
                    MemoryCache::get_shard_index(key),
                    key,
                    ValueEntry::new(Value::Simple(element), None),
                )
            })
            .collect();
        let mut shard_indices: Vec<_> = writes.iter().map(|(shard, _, _)| *shard).collect();
        shard_indices.sort_unstable();
        shard_indices.dedup();

        let mut owned_shards;
        let mut lua_shards;
        let shards = match &ctx {
            CommandContext::Normal { db, .. } | CommandContext::Recovery { db } => {
                let db_index = CONN_STATE.with(|state| state.selected_db);
                owned_shards = HashMap::with_capacity(shard_indices.len());
                for shard in shard_indices {
                    owned_shards.insert(shard, db.store.get_lock_write(db_index, shard).await);
                }
                &mut owned_shards
            }
            CommandContext::Lua { lua_sessions } => {
                lua_shards = lua_sessions.lock().await;
                for shard in shard_indices {
                    if !lua_shards.contains_key(&shard) {
                        return Err(KvError::ProtocolError(format!(
                            "脚本访问了未在 KEYS 中声明的 key（shard {shard}）"
                        )));
                    }
                }
                &mut *lua_shards
            }
        };

        // 先预留 AOF 队列容量，再同步写入并入队，最后才释放分片锁。
        let aof = if let CommandContext::Normal { connect_content, .. } = &ctx {
            let permit = connect_content
                .aof_tx
                .reserve()
                .await
                .map_err(|_| KvError::ProtocolError("AOF 写入队列已关闭".into()))?;
            Some((permit, self.aof_bytes()))
        } else {
            None
        };

        for (shard, key, entry) in writes {
            shards
                .get_mut(&shard)
                .expect("MSET 已取得该分片写锁")
                .insert(key.clone(), entry);
        }

        if let Some((permit, bytes)) = aof {
            permit.send(bytes);
        } else if matches!(&ctx, CommandContext::Lua { .. }) {
            ctx.send_aof(Command::MSet(self.clone())).await;
        }

        Ok(Frame::Simple("OK".into()))
    }
}

use crate::domain::MGetCommand;

impl Executor for MGetCommand {
    async fn execute(&self, ctx: CommandContext) -> Result<Frame, KvError> {
        let mut results = Vec::new();
        // MGET 不需要提前排序防死锁，因为读锁允许并发读取，
        // 且按给定顺序返回结果是必须的，不需要 sort_by 改变顺序。

        for key in &self.keys {
            let mut own_lock;
            let mut sessions_guard;
            let map = get_read_lock!(ctx, key, own_lock, sessions_guard);
            let value = map.select(key);

            let frame = match value {
                Some(entry) => {
                    let data = entry.data.clone();
                    match data {
                        Value::Simple(Element::String(bytes)) => Frame::Bulk(bytes),
                        Value::Simple(Element::Int(i)) => {
                            let bytes = parse_int_from_bytes(i);
                            Frame::Bulk(Bytes::from(bytes))
                        }
                        _ => Frame::Null, // MGET 获取非字符串类型时返回 Null
                    }
                }
                None => Frame::Null,
            };
            results.push(frame);
        }

        Ok(Frame::Array(results))
    }
}
