use std::error::Error;

use std::io::{self, Read, Write};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::{mpsc::Receiver, watch};

use crate::Db;
use crate::config::{AofFsync, CONFIG};
use crate::core_execute::execute_command;
use crate::core_explain::parse_frame;
use crate::error::Command;

// 定义管道里传递的消息类型，这里就是序列化后的命令
pub type AofMessage = Vec<u8>;

pub(crate) async fn aof_writer_task(
    mut rx: Receiver<AofMessage>,
    path: &str,
    published: Option<watch::Sender<u64>>,
) -> io::Result<()> {
    let mut file = BufWriter::new(
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await?,
    );
    let mut offset = file.get_ref().metadata().await?.len();
    let mut buffer: Vec<AofMessage> = Vec::with_capacity(5000);
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));

    loop {
        tokio::select! {
            msg_opt = rx.recv() => {
                let Some(first_msg) = msg_opt else {
                    break;
                };
                buffer.push(first_msg);
                while buffer.len() < 5000 {
                    match rx.try_recv() {
                        Ok(msg) => buffer.push(msg),
                        Err(_) => break,
                    }
                }

                for msg in &buffer {
                    file.write_all(msg).await?;
                    offset += msg.len() as u64;
                }
                file.flush().await?;
                if CONFIG.aof_fsync == AofFsync::Always {
                    file.get_ref().sync_data().await?;
                }
                // Readers may stream only bytes from fully written batches.
                if let Some(published) = &published {
                    published.send_replace(offset);
                }
                buffer.clear();
            }
            _ = interval.tick() => {
                if CONFIG.aof_fsync == AofFsync::EverySec {
                    file.get_ref().sync_data().await?;
                }
            }
        }
    }

    file.get_ref().sync_data().await?;
    println!("AOF 任务已安全退出，停机前数据已同步到磁盘。");
    Ok(())
}

pub(crate) const MAX_AOF_FRAME_SIZE: usize = 512 * 1024 * 1024;

#[derive(Default)]
pub(crate) struct AofReplay {
    transaction: Option<Vec<Command>>,
}

pub(crate) enum ReplayEntry {
    Command(Command),
    Transaction(Vec<Command>),
}

impl AofReplay {
    pub(crate) fn push(&mut self, command: Command) -> io::Result<Option<ReplayEntry>> {
        match command {
            Command::Multi(_) if self.transaction.is_none() => {
                self.transaction = Some(Vec::new());
                Ok(None)
            }
            Command::Multi(_) => Err(io::Error::new(io::ErrorKind::InvalidData, "nested AOF MULTI")),
            Command::Exec(_) => self
                .transaction
                .take()
                .map(|commands| Some(ReplayEntry::Transaction(commands)))
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "AOF EXEC without MULTI")),
            command => {
                if let Some(commands) = &mut self.transaction {
                    commands.push(command);
                    Ok(None)
                } else {
                    Ok(Some(ReplayEntry::Command(command)))
                }
            }
        }
    }
}

impl ReplayEntry {
    pub(crate) async fn apply(self, db: &Db) -> Result<(), Box<dyn Error + Send + Sync>> {
        let commands = match self {
            Self::Command(command) => {
                execute_command(command, db).await?;
                return Ok(());
            }
            Self::Transaction(commands) => commands,
        };
        for command in commands {
            execute_command(command, db).await?;
        }
        Ok(())
    }
}

pub async fn explain_execute_aofcommand(
    path: &str,
    db: &mut Db,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    replay_aof(&mut file, db, MAX_AOF_FRAME_SIZE).await
}

async fn replay_aof(
    file: &mut std::fs::File,
    db: &Db,
    buffer_size: usize,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let total_size = file.metadata()?.len();
    if total_size == 0 {
        return Ok(());
    }

    println!(
        "开始恢复 AOF 文件，总大小 {:.2} MB",
        total_size as f64 / 1024.0 / 1024.0
    );

    let mut file_data = vec![0; buffer_size];
    let mut tail_length = 0;
    let mut parsed_offset = 0_u64;
    let mut committed_offset = 0_u64;
    let mut replay = AofReplay::default();
    let mut last_progress = 0;

    loop {
        if tail_length == file_data.len() {
            return Err(format!("单条 AOF 命令超过 {buffer_size} 字节的缓冲上限").into());
        }

        let bytes_read = file.read(&mut file_data[tail_length..])?;
        if bytes_read == 0 {
            break;
        }

        let size = tail_length + bytes_read;
        let mut consumed = 0;
        while consumed < size {
            let Some((frame, frame_size)) = parse_frame(&file_data[consumed..size])? else {
                break;
            };

            consumed += frame_size;
            parsed_offset += frame_size as u64;
            if let Some(entry) = replay.push(Command::try_from(frame)?)? {
                entry.apply(db).await?;
                committed_offset = parsed_offset;
            }

            let progress = (parsed_offset as f64 / total_size as f64 * 100.0) as usize;
            let progress = progress.min(100);
            if progress > last_progress {
                last_progress = progress;
                let bar_len = progress / 2;
                print!(
                    "\rAOF 恢复进度 [{}{}] {}%",
                    "=".repeat(bar_len),
                    " ".repeat(50 - bar_len),
                    progress
                );
                io::stdout().flush()?;
            }
        }

        tail_length = size - consumed;
        file_data.copy_within(consumed..size, 0);
    }

    println!();
    if committed_offset < total_size {
        // 去掉整组未提交事务或不完整命令，后续写入可以从有效边界继续追加。
        file.set_len(committed_offset)?;
        file.sync_all()?;
        println!(
            "已截断 AOF 文件尾部 {} 字节，保留完整写入",
            total_size - committed_offset
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::EvictionType;
    use crate::context::{CONN_STATE, ConnectionContent, ConnectionState};
    use crate::core_execute::execute_command_normal;
    use crate::db::eviction::MemoryCache;
    use crate::db::eviction::traits::KvOperator;
    use crate::error::{Expiration, Frame};
    use crate::lua::lua_work::start_multi_lua_actor;
    use bytes::Bytes;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::sync::{broadcast, mpsc};

    fn test_connection() -> (Arc<ConnectionContent>, mpsc::Receiver<AofMessage>) {
        let (aof_tx, rx) = mpsc::channel(16);
        let (shutdown_tx, _) = broadcast::channel(1);
        let (_, receivce_lua) = flume::bounded(1);
        let connection = Arc::new(ConnectionContent {
            aof_tx,
            set_batcher: None,
            replication: None,
            shutdown_tx,
            lua_sender: start_multi_lua_actor(1, 16),
            receivce_lua,
        });
        (connection, rx)
    }

    fn command_frame(args: &[&str]) -> Frame {
        Frame::Array(
            args.iter()
                .map(|arg| Frame::Bulk(Bytes::copy_from_slice(arg.as_bytes())))
                .collect(),
        )
    }

    fn command(args: &[&str]) -> Command {
        Command::try_from(command_frame(args)).unwrap()
    }

    fn connection_state() -> ConnectionState {
        ConnectionState {
            selected_db: 0,
            client_address: None,
        }
    }

    #[tokio::test]
    async fn set_ex_logs_the_same_millisecond_deadline_as_memory() {
        let (connection, mut rx) = test_connection();
        let db = Db::new(&EvictionType::LRU);
        let key = Arc::new("session".to_string());

        CONN_STATE.scope(connection_state(), async {
            execute_command_normal(command(&["SET", "session", "value", "EX", "60"]), &db, &connection)
                .await
                .unwrap();
            let expires_at = db.store.lock_read(&key).await.select(&key).unwrap().expires_at;
            let aof = rx.try_recv().unwrap();
            let (frame, consumed) = parse_frame(&aof).unwrap().unwrap();
            assert_eq!(consumed, aof.len());
            let cmd = Command::try_from(frame).unwrap();
            assert!(matches!(
                &cmd,
                Command::Set(set) if matches!(set.expiration, Some(Expiration::PXAT(ms)) if Some(ms) == expires_at)
            ));

            let recovered = Db::new(&EvictionType::LRU);
            execute_command(cmd, &recovered).await.unwrap();
            let recovered_expires_at = recovered
                .store
                .lock_read(&key)
                .await
                .select(&key)
                .unwrap()
                .expires_at;
            assert_eq!(recovered_expires_at, expires_at);
        }).await;
    }

    #[tokio::test]
    async fn increment_logs_the_result_and_preserves_the_expiry() {
        let (connection, mut rx) = test_connection();
        let db = Db::new(&EvictionType::LRU);
        let key = Arc::new("counter".to_string());

        CONN_STATE
            .scope(connection_state(), async {
                execute_command_normal(
                    command(&["SET", "counter", "7", "EX", "60"]),
                    &db,
                    &connection,
                )
                .await
                .unwrap();
                let deadline = db.store.lock_read(&key).await.select(&key).unwrap().expires_at;
                rx.try_recv().unwrap();

                assert_eq!(
                    execute_command_normal(command(&["INCRBY", "counter", "-2"]), &db, &connection)
                        .await
                        .unwrap(),
                    Frame::Integer(5)
                );
                let aof = rx.try_recv().unwrap();
                let (frame, size) = parse_frame(&aof).unwrap().unwrap();
                assert_eq!(size, aof.len());
                let record = Command::try_from(frame).unwrap();
                assert!(matches!(
                    &record,
                    Command::Set(set) if set.value == "5"
                        && matches!(set.expiration, Some(Expiration::PXAT(at)) if Some(at) == deadline)
                ));

                let recovered = Db::new(&EvictionType::LRU);
                execute_command(record, &recovered).await.unwrap();
                assert_eq!(
                    recovered.store.lock_read(&key).await.select(&key).unwrap().expires_at,
                    deadline
                );
                assert_eq!(
                    execute_command_normal(command(&["GET", "counter"]), &recovered, &connection)
                        .await
                        .unwrap(),
                    Frame::Bulk(Bytes::from_static(b"5"))
                );

                let overflow = command(&["INCRBY", "counter", "9223372036854775807"]);
                assert!(matches!(
                    execute_command_normal(overflow, &db, &connection).await.unwrap(),
                    Frame::Error(_)
                ));
                assert_eq!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty));
                assert_eq!(
                    execute_command_normal(command(&["GET", "counter"]), &db, &connection)
                        .await
                        .unwrap(),
                    Frame::Bulk(Bytes::from_static(b"5"))
                );
            })
            .await;
    }

    #[tokio::test]
    async fn lua_counter_and_delete_replay_together() {
        let (connection, mut rx) = test_connection();
        let db = Db::new(&EvictionType::LRU);

        CONN_STATE
            .scope(connection_state(), async {
                let recovered = Db::new(&EvictionType::LRU);
                let initial = command(&["MSET", "counter", "7", "discard", "x"]);
                execute_command(initial.clone(), &recovered).await.unwrap();
                execute_command_normal(initial, &db, &connection).await.unwrap();
                rx.try_recv().unwrap();
                let script = "local value = redis.call('INCR', KEYS[1]); redis.call('DEL', KEYS[2]); return value";
                let cmd = command(&["EVAL", script, "2", "counter", "discard"]);
                assert_eq!(
                    execute_command_normal(cmd, &db, &connection).await.unwrap(),
                    Frame::Integer(8)
                );

                let aof = rx.try_recv().unwrap();
                let expected = [
                    command_frame(&["MULTI"]).serialize(),
                    command_frame(&["SET", "counter", "8"]).serialize(),
                    command_frame(&["DEL", "discard"]).serialize(),
                    command_frame(&["EXEC"]).serialize(),
                ]
                .concat();
                assert_eq!(aof, expected);

                let mut remaining = aof.as_slice();
                let mut replay = AofReplay::default();
                while !remaining.is_empty() {
                    let (frame, size) = parse_frame(remaining).unwrap().unwrap();
                    if let Some(record) = replay.push(Command::try_from(frame).unwrap()).unwrap() {
                        record.apply(&recovered).await.unwrap();
                    }
                    remaining = &remaining[size..];
                }
                for store in [&db, &recovered] {
                    assert_eq!(
                        execute_command(command(&["MGET", "counter", "discard"]), store)
                            .await
                            .unwrap(),
                        Frame::Array(vec![Frame::Bulk(Bytes::from_static(b"8")), Frame::Null])
                    );
                }
            })
            .await;
    }

    #[tokio::test]
    async fn set_does_not_enqueue_prepared_records_for_failed_conditions() {
        let (connection, mut rx) = test_connection();
        let db = Db::new(&EvictionType::LRU);
        let initial = ["SET", "existing", "old"];

        CONN_STATE
            .scope(connection_state(), async {
                execute_command_normal(command(&initial), &db, &connection)
                    .await
                    .unwrap();

                for args in [
                    ["SET", "existing", "new", "NX"],
                    ["SET", "missing", "new", "XX"],
                ] {
                    assert_eq!(
                        execute_command_normal(command(&args), &db, &connection)
                            .await
                            .unwrap(),
                        Frame::Null
                    );
                }

                assert_eq!(rx.try_recv().unwrap(), command_frame(&initial).serialize());
                assert_eq!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty));
            })
            .await;
    }

    #[tokio::test]
    async fn set_holds_its_shard_until_aof_enqueue() {
        let (connection, mut rx) = test_connection();
        let db = Db::new(&EvictionType::LRU);
        let first = ["SET", "ordered-set", "first"];
        let second = ["SET", "ordered-set", "second"];
        let shard = MemoryCache::get_shard_index(&first[1]);
        let lock = &db.store.store[0].message[shard];
        let capacity = connection.aof_tx.max_capacity();
        for _ in 0..capacity {
            connection.aof_tx.try_send(Vec::new()).unwrap();
        }

        CONN_STATE
            .scope(connection_state(), async {
                let mut first_write =
                    Box::pin(execute_command_normal(command(&first), &db, &connection));
                assert!(futures::poll!(&mut first_write).is_pending());
                assert!(lock.try_read().is_err());

                let mut second_write =
                    Box::pin(execute_command_normal(command(&second), &db, &connection));
                assert!(futures::poll!(&mut second_write).is_pending());

                for _ in 0..capacity {
                    assert!(rx.try_recv().unwrap().is_empty());
                }
                let (first_reply, second_reply) =
                    tokio::time::timeout(std::time::Duration::from_secs(2), async {
                        tokio::try_join!(first_write, second_write)
                    })
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(first_reply, Frame::Simple("OK".into()));
                assert_eq!(second_reply, Frame::Simple("OK".into()));

                for args in [first, second] {
                    assert_eq!(rx.try_recv().unwrap(), command_frame(&args).serialize());
                }
                assert_eq!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty));
            })
            .await;
    }

    #[tokio::test]
    async fn lua_aof_replays_only_applied_conditional_writes() {
        let (connection, mut rx) = test_connection();
        let db = Db::new(&EvictionType::LRU);

        CONN_STATE
            .scope(connection_state(), async {
                execute_command_normal(command(&["SET", "existing", "old"]), &db, &connection)
                    .await
                    .unwrap();
                let ignored = command(&[
                    "EVAL",
                    "return redis.call('SET', KEYS[1], 'ignored', 'NX')",
                    "1",
                    "existing",
                ]);
                assert_eq!(
                    execute_command_normal(ignored, &db, &connection)
                        .await
                        .unwrap(),
                    Frame::Null
                );
                let mut aof = rx.try_recv().unwrap();
                assert!(matches!(
                    rx.try_recv(),
                    Err(mpsc::error::TryRecvError::Empty)
                ));

                let mixed = command(&[
                    "EVAL",
                    "redis.call('SET', KEYS[1], 'ignored', 'NX'); \
                 redis.call('SET', KEYS[2], 'ignored', 'XX'); \
                 return redis.call('SET', KEYS[3], 'created', 'NX')",
                    "3",
                    "existing",
                    "missing",
                    "new",
                ]);
                assert_eq!(
                    execute_command_normal(mixed, &db, &connection)
                        .await
                        .unwrap(),
                    Frame::Simple("OK".into())
                );
                aof.extend(rx.try_recv().unwrap());
                let unique = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos();
                let path = std::env::temp_dir().join(format!("kv-aof-lua-{unique}.aof"));
                tokio::fs::write(&path, aof).await.unwrap();
                let mut recovered = Db::new(&EvictionType::LRU);
                let result =
                    explain_execute_aofcommand(path.to_str().unwrap(), &mut recovered).await;
                tokio::fs::remove_file(path).await.unwrap();
                result.unwrap();

                for (key, expected) in [
                    ("existing", Frame::Bulk(Bytes::from_static(b"old"))),
                    ("missing", Frame::Null),
                    ("new", Frame::Bulk(Bytes::from_static(b"created"))),
                ] {
                    assert_eq!(
                        execute_command(command(&["GET", key]), &db).await.unwrap(),
                        expected
                    );
                    assert_eq!(
                        execute_command(command(&["GET", key]), &recovered)
                            .await
                            .unwrap(),
                        expected
                    );
                }
            })
            .await;
    }

    #[tokio::test]
    async fn mset_holds_all_shards_until_aof_enqueue() {
        if CONFIG.num_shards < 2 {
            return;
        }
        let keys: Vec<_> = (0..1024)
            .map(|index| format!("mset-regression-{index:04}"))
            .collect();
        let pair = keys
            .windows(2)
            .find(|pair| {
                MemoryCache::get_shard_index(&pair[0]) < MemoryCache::get_shard_index(&pair[1])
            })
            .unwrap();
        let (lower, higher) = (&pair[0], &pair[1]);
        let lower_shard = MemoryCache::get_shard_index(lower);
        let higher_shard = MemoryCache::get_shard_index(higher);
        let (connection, mut rx) = test_connection();
        let db = Db::new(&EvictionType::LRU);
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("kv-aof-mset-{unique}.aof"));
        let path_str = path.to_str().unwrap();

        CONN_STATE
            .scope(connection_state(), async {
                let higher_guard = db.store.get_lock_write(0, higher_shard).await;
                let lower_lock = &db.store.store[0].message[lower_shard];
                let mset_args = ["MSET", higher, "first", lower, "group", higher, "last"];
                let set_args = ["SET", lower, "following"];
                let mut mset = Box::pin(execute_command_normal(
                    command(&mset_args),
                    &db,
                    &connection,
                ));
                assert!(futures::poll!(&mut mset).is_pending());
                // 参数顺序与分片顺序相反，等待高分片时仍应持有低分片。
                assert!(lower_lock.try_read().is_err());

                let queue_capacity = connection.aof_tx.max_capacity();
                for _ in 0..queue_capacity {
                    connection.aof_tx.try_send(Vec::new()).unwrap();
                }
                drop(higher_guard);
                assert!(futures::poll!(&mut mset).is_pending());
                assert!(lower_lock.try_read().is_err());

                let mut set = Box::pin(execute_command_normal(
                    command(&set_args),
                    &db,
                    &connection,
                ));
                assert!(futures::poll!(&mut set).is_pending());
                for _ in 0..queue_capacity {
                    assert!(rx.try_recv().unwrap().is_empty());
                }
                let (mset_reply, set_reply) = tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    async { tokio::try_join!(mset, set) },
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(mset_reply, Frame::Simple("OK".into()));
                assert_eq!(set_reply, Frame::Simple("OK".into()));

                drop(connection);
                aof_writer_task(rx, path_str, None).await.unwrap();
                assert_eq!(
                    tokio::fs::read(&path).await.unwrap(),
                    [
                        command_frame(&mset_args).serialize(),
                        command_frame(&set_args).serialize(),
                    ]
                    .concat()
                );
                let mut recovered = Db::new(&EvictionType::LRU);
                explain_execute_aofcommand(path_str, &mut recovered)
                    .await
                    .unwrap();
                for current in [&db, &recovered] {
                    for (key, value) in [(lower, b"following".as_slice()), (higher, b"last")] {
                        assert_eq!(
                            execute_command(command(&["GET", key]), current)
                                .await
                                .unwrap(),
                            Frame::Bulk(Bytes::copy_from_slice(value))
                        );
                    }
                }
            })
            .await;
        tokio::fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn mset_leaves_all_keys_untouched_if_aof_queue_is_closed() {
        let (connection, rx) = test_connection();
        let db = Db::new(&EvictionType::LRU);

        CONN_STATE
            .scope(connection_state(), async {
                execute_command_normal(command(&["SET", "existing", "old"]), &db, &connection)
                    .await
                    .unwrap();
                drop(rx);

                let result = execute_command_normal(
                    command(&["MSET", "existing", "modified", "missing", "created"]),
                    &db,
                    &connection,
                )
                .await;
                assert!(result.is_err());

                for (key, expected) in [
                    ("existing", Frame::Bulk(Bytes::from_static(b"old"))),
                    ("missing", Frame::Null),
                ] {
                    assert_eq!(
                        execute_command(command(&["GET", key]), &db).await.unwrap(),
                        expected
                    );
                }
            })
            .await;
    }

    #[tokio::test]
    async fn recovery_repairs_torn_tail_before_future_appends() {
        let set = |key, value| command_frame(&["SET", key, value]).serialize();
        let multi = command_frame(&["MULTI"]).serialize();
        let exec = command_frame(&["EXEC"]).serialize();
        let committed = [
            set("normal", "value"),
            multi.clone(),
            set("lua-committed", "value"),
            exec.clone(),
        ]
        .concat();
        let uncommitted = [multi, set("discarded", "value")].concat();
        let standalone = set("discarded", "value");
        let appended = set("after-repair", "kept");
        let cases = [
            uncommitted.clone(),
            [uncommitted.as_slice(), &exec[..exec.len() - 1]].concat(),
            standalone[..standalone.len() - 1].to_vec(),
        ];
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();

        for (index, tail) in cases.iter().enumerate() {
            let path = std::env::temp_dir().join(format!("kv-aof-repair-{unique}-{index}.aof"));
            tokio::fs::write(&path, [committed.as_slice(), tail].concat())
                .await
                .unwrap();
            let path_str = path.to_str().unwrap();

            CONN_STATE
                .scope(connection_state(), async {
                    let first = Db::new(&EvictionType::LRU);
                    {
                        let mut file = std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(path_str)
                            .unwrap();
                        // 小缓冲区使事务和命令跨越多个读取块。
                        replay_aof(&mut file, &first, 48).await.unwrap();
                    }
                    assert_eq!(tokio::fs::read(&path).await.unwrap(), committed);
                    assert_eq!(
                        execute_command(command(&["GET", "discarded"]), &first)
                            .await
                            .unwrap(),
                        Frame::Null
                    );

                    let (tx, rx) = mpsc::channel(1);
                    tx.send(appended.clone()).await.unwrap();
                    drop(tx);
                    aof_writer_task(rx, path_str, None).await.unwrap();

                    let mut recovered = Db::new(&EvictionType::LRU);
                    explain_execute_aofcommand(path_str, &mut recovered)
                        .await
                        .unwrap();
                    assert_eq!(
                        tokio::fs::read(&path).await.unwrap(),
                        [committed.as_slice(), appended.as_slice()].concat()
                    );
                    for (key, expected) in [
                        ("normal", Frame::Bulk(Bytes::from_static(b"value"))),
                        ("lua-committed", Frame::Bulk(Bytes::from_static(b"value"))),
                        ("after-repair", Frame::Bulk(Bytes::from_static(b"kept"))),
                        ("discarded", Frame::Null),
                    ] {
                        assert_eq!(
                            execute_command(command(&["GET", key]), &recovered)
                                .await
                                .unwrap(),
                            expected
                        );
                    }
                })
                .await;

            tokio::fs::remove_file(path).await.unwrap();
        }
    }

    #[tokio::test]
    async fn recovery_creates_an_empty_aof_on_first_start() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("kv-aof-first-start-{unique}.aof"));
        let mut db = Db::new(&EvictionType::LRU);
        explain_execute_aofcommand(path.to_str().unwrap(), &mut db)
            .await
            .unwrap();
        assert_eq!(tokio::fs::metadata(&path).await.unwrap().len(), 0);
        tokio::fs::remove_file(path).await.unwrap();
    }

    #[tokio::test]
    async fn writer_drains_channel_after_all_senders_are_dropped() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("kv-aof-{unique}.aof"));
        let path_string = path.to_string_lossy().into_owned();
        let writer_path = path_string.clone();
        let (tx, rx) = mpsc::channel(4);

        let writer = tokio::spawn(async move {
            aof_writer_task(rx, &writer_path, None).await.unwrap();
        });
        tx.send(b"first".to_vec()).await.unwrap();
        tx.send(b"second".to_vec()).await.unwrap();
        drop(tx);

        writer.await.unwrap();
        assert_eq!(tokio::fs::read(&path).await.unwrap(), b"firstsecond");
        tokio::fs::remove_file(path).await.unwrap();
    }
}
