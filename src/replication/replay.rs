use std::borrow::Cow;
use std::error::Error;
use std::sync::Arc;

use crate::context::CONN_STATE;
use crate::core_aof::ReplayEntry;
use crate::core_execute::record_commands;
use crate::db::{Db, eviction::MemoryCache, eviction::traits::KvOperator};
use crate::error::{Command, SetCommand};
use crate::types::ValueEntry;

const MAX_BATCH_SIZE: usize = 8;

struct Write {
    key: Arc<String>,
    value: ValueEntry,
}

pub(super) struct ReplicaReplay {
    pending: Vec<Vec<Write>>,
    active: Vec<usize>,
}

impl ReplicaReplay {
    pub(super) fn new(shards: usize) -> Self {
        Self {
            pending: (0..shards)
                .map(|_| Vec::with_capacity(MAX_BATCH_SIZE))
                .collect(),
            active: Vec::with_capacity(shards),
        }
    }

    // The replica holds its database write lock across this replay and journal append.
    pub(super) async fn apply(
        &mut self,
        entries: &mut Vec<ReplayEntry>,
        db: &Db,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        let db_index = CONN_STATE.with(|state| state.selected_db);
        for entry in entries.drain(..) {
            match entry {
                ReplayEntry::Command(Command::Set(set))
                    if set.condition.is_none() && set.expiration.is_none() =>
                {
                    let index = MemoryCache::get_shard_index(&set.key);
                    let writes = &mut self.pending[index];
                    if writes.is_empty() {
                        self.active.push(index);
                    } else if writes.len() == MAX_BATCH_SIZE {
                        apply_shard(db, db_index, index, writes).await;
                    }
                    writes.push(Write {
                        key: set.key,
                        value: SetCommand::value_entry(Cow::Owned(set.value), None),
                    });
                }
                // Flush before a command can depend on another shard or a Lua group can apply.
                entry => {
                    self.flush(db, db_index).await;
                    entry.apply(db).await?;
                }
            }
        }
        self.flush(db, db_index).await;
        Ok(())
    }

    async fn flush(&mut self, db: &Db, db_index: usize) {
        for index in self.active.drain(..) {
            apply_shard(db, db_index, index, &mut self.pending[index]).await;
        }
    }
}

async fn apply_shard(db: &Db, db_index: usize, index: usize, writes: &mut Vec<Write>) {
    record_commands(writes.len() as u64);
    let mut shard = db.store.get_lock_write(db_index, index).await;
    for Write { key, value } in writes.drain(..) {
        shard.insert(key, value);
    }
}
