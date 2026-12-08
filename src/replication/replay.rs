use std::borrow::Cow;
use std::error::Error;
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::mpsc;

use crate::context::CONN_STATE;
use crate::core_aof::ReplayEntry;
use crate::core_execute::record_commands;
use crate::db::{Db, eviction::MemoryCache, eviction::traits::KvOperator};
use crate::error::{Command, SetCommand};
use crate::types::ValueEntry;

const MAX_BATCH_SIZE: usize = 8;
const WORKER_COUNT: usize = 4;

struct Write {
    key: Arc<String>,
    value: ValueEntry,
}

struct RoutedSet {
    shard: usize,
    key: Arc<String>,
    value: Bytes,
}

struct ReplayJob {
    db: Db,
    db_index: usize,
    writes: Vec<RoutedSet>,
}

struct ReplayWorker {
    jobs: mpsc::Sender<ReplayJob>,
    finished: mpsc::Receiver<Vec<RoutedSet>>,
    pending: Vec<RoutedSet>,
}

impl ReplayWorker {
    fn start(shards_per_worker: usize) -> Self {
        let (jobs, mut incoming) = mpsc::channel::<ReplayJob>(1);
        let (completed, finished) = mpsc::channel(1);
        tokio::spawn(async move {
            let mut batches = ShardBatches::new(shards_per_worker);
            while let Some(mut job) = incoming.recv().await {
                batches.apply(&job.db, job.db_index, &mut job.writes).await;
                if completed.send(job.writes).await.is_err() {
                    break;
                }
            }
        });
        Self {
            jobs,
            finished,
            pending: Vec::new(),
        }
    }
}

pub(super) struct ReplicaReplay {
    workers: [ReplayWorker; WORKER_COUNT],
}

impl ReplicaReplay {
    pub(super) fn new(shards: usize) -> Self {
        let shards_per_worker = shards.div_ceil(WORKER_COUNT);
        Self {
            workers: std::array::from_fn(|_| ReplayWorker::start(shards_per_worker)),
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
                    let shard = MemoryCache::get_shard_index(&set.key);
                    self.workers[shard % WORKER_COUNT].pending.push(RoutedSet {
                        shard,
                        key: set.key,
                        value: set.value,
                    });
                }
                // Flush before a command can depend on another shard or a Lua group can apply.
                entry => {
                    self.flush(db, db_index).await?;
                    entry.apply(db).await?;
                }
            }
        }
        self.flush(db, db_index).await?;
        Ok(())
    }

    async fn flush(&mut self, db: &Db, db_index: usize) -> io::Result<()> {
        let mut in_flight = [false; WORKER_COUNT];
        let mut worker_stopped = false;
        for (worker, sent) in self.workers.iter_mut().zip(&mut in_flight) {
            if worker.pending.is_empty() {
                continue;
            }
            let job = ReplayJob {
                db: db.clone(),
                db_index,
                writes: std::mem::take(&mut worker.pending),
            };
            *sent = worker.jobs.send(job).await.is_ok();
            worker_stopped |= !*sent;
        }

        // Drain every dispatched job before the coordinator can discard the database on error.
        for (worker, sent) in self.workers.iter_mut().zip(in_flight) {
            if sent {
                match worker.finished.recv().await {
                    Some(writes) => worker.pending = writes,
                    None => worker_stopped = true,
                }
            }
        }
        if worker_stopped {
            return Err(io::Error::other("replica replay worker stopped"));
        }
        Ok(())
    }
}

struct ShardBatches {
    pending: Vec<Vec<Write>>,
    active: Vec<usize>,
}

impl ShardBatches {
    fn new(shards: usize) -> Self {
        Self {
            pending: (0..shards)
                .map(|_| Vec::with_capacity(MAX_BATCH_SIZE))
                .collect(),
            active: Vec::with_capacity(shards),
        }
    }

    async fn apply(&mut self, db: &Db, db_index: usize, writes: &mut Vec<RoutedSet>) {
        for RoutedSet { shard, key, value } in writes.drain(..) {
            let batch = &mut self.pending[shard / WORKER_COUNT];
            if batch.is_empty() {
                self.active.push(shard);
            } else if batch.len() == MAX_BATCH_SIZE {
                apply_shard(db, db_index, shard, batch).await;
            }
            batch.push(Write {
                key,
                value: SetCommand::value_entry(Cow::Owned(value), None),
            });
        }
        for shard in self.active.drain(..) {
            apply_shard(db, db_index, shard, &mut self.pending[shard / WORKER_COUNT]).await;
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
