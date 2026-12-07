use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

use crate::{
    Db,
    aof_encoder::append_set_record,
    core_aof::AofMessage,
    db::eviction::{MemoryCache, traits::KvOperator},
    error::{KvError, SetCommand},
    types::ValueEntry,
};

use super::publish_aof;

const MAX_BATCH_SIZE: usize = 8;
const SHARD_QUEUE_CAPACITY: usize = 128;

struct PendingSet {
    key: Arc<String>,
    value: ValueEntry,
    raw_value: Bytes,
    reply: oneshot::Sender<Result<(), KvError>>,
}

pub(crate) struct SetBatcher {
    queues: Vec<Vec<OnceLock<mpsc::Sender<PendingSet>>>>,
    db: Db,
    aof_tx: mpsc::Sender<AofMessage>,
}

impl SetBatcher {
    pub(crate) fn new(db: &Db, aof_tx: &mpsc::Sender<AofMessage>) -> Self {
        let queues = db
            .store
            .store
            .iter()
            .map(|cache| cache.message.iter().map(|_| OnceLock::new()).collect())
            .collect();
        Self {
            queues,
            db: db.clone(),
            aof_tx: aof_tx.clone(),
        }
    }

    pub(super) async fn submit(
        &self,
        db_index: usize,
        command: &SetCommand,
        value: ValueEntry,
    ) -> Result<(), KvError> {
        let shard_index = MemoryCache::get_shard_index(&command.key);
        let queue = self.queues[db_index][shard_index].get_or_init(|| {
            let (tx, rx) = mpsc::channel(SHARD_QUEUE_CAPACITY);
            tokio::spawn(run_queue(
                self.db.clone(),
                db_index,
                shard_index,
                self.aof_tx.clone(),
                rx,
            ));
            tx
        });
        let (reply, result) = oneshot::channel();
        queue
            .send(PendingSet {
                key: command.key.clone(),
                value,
                raw_value: command.value.clone(),
                reply,
            })
            .await
            .map_err(|_| KvError::ProtocolError("SET 分片队列已关闭".into()))?;
        result
            .await
            .map_err(|_| KvError::ProtocolError("SET 分片任务已退出".into()))?
    }
}

async fn run_queue(
    db: Db,
    db_index: usize,
    shard_index: usize,
    aof_tx: mpsc::Sender<AofMessage>,
    mut rx: mpsc::Receiver<PendingSet>,
) {
    let mut batch = Vec::with_capacity(MAX_BATCH_SIZE);
    let mut replies = Vec::with_capacity(MAX_BATCH_SIZE);
    // 收到第一条后取当前已就绪的请求，最多 8 条。
    while rx.recv_many(&mut batch, MAX_BATCH_SIZE).await != 0 {
        let capacity = batch
            .iter()
            .map(|write| write.key.len() + write.raw_value.len() + 32)
            .sum();
        let mut log = Vec::with_capacity(capacity);
        for write in &batch {
            append_set_record(&mut log, write.key.as_bytes(), &write.raw_value, None);
        }

        let mut shard = db.store.get_lock_write(db_index, shard_index).await;
        let Ok(permit) = aof_tx.reserve().await else {
            drop(shard);
            for write in batch.drain(..) {
                let _ = write
                    .reply
                    .send(Err(KvError::ProtocolError("AOF 写入队列已关闭".into())));
            }
            continue;
        };

        for write in batch.drain(..) {
            shard.insert(write.key, write.value);
            replies.push(write.reply);
        }
        publish_aof(permit, log);
        drop(shard);
        for reply in replies.drain(..) {
            let _ = reply.send(Ok(()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::EvictionType,
        error::Frame,
        types::{Element, Value},
    };

    fn pending(
        key: &Arc<String>,
        value: i64,
    ) -> (PendingSet, oneshot::Receiver<Result<(), KvError>>) {
        let (reply, result) = oneshot::channel();
        (
            PendingSet {
                key: key.clone(),
                value: ValueEntry::new(Value::Simple(Element::Int(value)), None),
                raw_value: Bytes::from(value.to_string()),
                reply,
            },
            result,
        )
    }

    #[tokio::test]
    async fn takes_ready_writes_in_order_with_an_eight_record_limit() {
        let db = Db::new(&EvictionType::LRU);
        let key = Arc::new("hot-key".to_string());
        let shard = MemoryCache::get_shard_index(&key);
        let (tx, rx) = mpsc::channel(16);
        let (aof_tx, mut logs) = mpsc::channel(2);
        let mut replies = Vec::new();
        let mut frames = Vec::new();
        for value in 0..10 {
            let (write, reply) = pending(&key, value);
            replies.push(reply);
            frames.push(
                Frame::Array(vec![
                    Frame::Bulk(Bytes::from_static(b"SET")),
                    Frame::Bulk(Bytes::from_static(b"hot-key")),
                    Frame::Bulk(write.raw_value.clone()),
                ])
                .serialize(),
            );
            assert!(tx.try_send(write).is_ok());
        }
        drop(tx);
        run_queue(db.clone(), 0, shard, aof_tx, rx).await;

        for reply in replies {
            reply.await.unwrap().unwrap();
        }
        assert_eq!(logs.try_recv().unwrap(), frames[..8].concat());
        assert_eq!(logs.try_recv().unwrap(), frames[8..].concat());
        assert!(logs.try_recv().is_err());
        let mut active = db.store.get_lock_read(0, shard).await;
        assert!(matches!(
            &active.select(&key).unwrap().data,
            Value::Simple(Element::Int(9))
        ));
    }

    #[tokio::test]
    async fn closed_aof_queue_leaves_the_batch_unapplied() {
        let db = Db::new(&EvictionType::LRU);
        let key = Arc::new("closed-batch".to_string());
        let shard = MemoryCache::get_shard_index(&key);
        let (tx, rx) = mpsc::channel(1);
        let (aof_tx, logs) = mpsc::channel(1);
        drop(logs);

        let (write, result) = pending(&key, 1);
        assert!(tx.try_send(write).is_ok());
        drop(tx);
        run_queue(db.clone(), 0, shard, aof_tx, rx).await;

        assert!(result.await.unwrap().is_err());
        assert!(
            db.store
                .get_lock_read(0, shard)
                .await
                .select(&key)
                .is_none()
        );
    }
}
