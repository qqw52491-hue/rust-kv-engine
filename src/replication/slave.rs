use std::error::Error;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{RwLock, broadcast, mpsc};
use tokio::task::JoinSet;

use crate::config::CONFIG;
use crate::context::{CONN_STATE, ConnectionState};
use crate::core_aof::{AofReplay, MAX_AOF_FRAME_SIZE, ReplayEntry};
use crate::core_execute::execute_command;
use crate::core_explain::parse_frame;
use crate::db::Db;
use crate::error::{Command, Frame, KvError};

use super::journal::ReplicaJournal;
use super::replay::ReplicaReplay;

type ReplicationError = Box<dyn Error + Send + Sync>;

const REPLICA_READ_SIZE: usize = 64 * 1024;
const REPLICA_QUEUE_DEPTH: usize = 4;

struct ReplicaBatch {
    entries: Vec<ReplayEntry>,
    bytes: Bytes,
}

#[derive(Clone)]
pub(crate) struct Replica(Arc<RwLock<ReplicaData>>);

struct ReplicaData {
    db: Db,
    ready: bool,
}

impl ReplicaData {
    fn invalidate(&mut self) {
        self.ready = false;
        self.db = Db::new(&CONFIG.eviction_type);
    }
}

struct Checkpoint {
    id: String,
    offset: u64,
    ready_at: u64,
    journal: ReplicaJournal,
}

impl Replica {
    pub(crate) fn new() -> Self {
        Self(Arc::new(RwLock::new(ReplicaData {
            db: Db::new(&CONFIG.eviction_type),
            ready: false,
        })))
    }

    pub(crate) async fn execute(&self, command: Command) -> Result<Frame, KvError> {
        match command {
            Command::Ping(_) => {
                let data = self.0.read().await;
                return execute_command(command, &data.db).await;
            }
            Command::Get(_)
            | Command::MGet(_)
            | Command::Ttl(_)
            | Command::HGet(_)
            | Command::JsonGet(_)
            | Command::ZScore(_)
            | Command::ZRank(_)
            | Command::ZRange(_) => {}
            _ => return Ok(Frame::Error("READONLY replica accepts only reads".into())),
        }

        let data = self.0.read().await;
        if !data.ready {
            return Ok(Frame::Error("LOADING replica is synchronizing".into()));
        }
        execute_command(command, &data.db).await
    }

    pub(crate) async fn run(self, address: &str, mut shutdown: broadcast::Receiver<()>) {
        let mut checkpoint = None;
        let state = ConnectionState {
            selected_db: 0,
            client_address: None,
        };
        CONN_STATE
            .scope(state, async {
                loop {
                    match self.sync(address, &mut checkpoint, &mut shutdown).await {
                        Ok(()) => break,
                        Err(error) => tracing::warn!(%address, %error, "replica disconnected"),
                    }
                    tokio::select! {
                        error = wait_sync_failure(&mut checkpoint) => {
                            self.0.write().await.invalidate();
                            checkpoint = None;
                            tracing::error!(%error, "failed to sync replica AOF");
                        }
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        _ = shutdown.recv() => break,
                    }
                }
                if let Some(point) = checkpoint
                    && let Err(error) = point.journal.finish().await
                {
                    tracing::error!(%error, "failed to sync replica AOF at shutdown");
                }
            })
            .await;
    }

    async fn sync(
        &self,
        address: &str,
        checkpoint: &mut Option<Checkpoint>,
        shutdown: &mut broadcast::Receiver<()>,
    ) -> Result<(), ReplicationError> {
        let (id, offset) = checkpoint
            .as_ref()
            .map_or_else(|| ("?".to_owned(), 0), |p| (p.id.clone(), p.offset));
        let (socket, header) = tokio::select! {
            biased;
            error = wait_sync_failure(checkpoint) => {
                self.0.write().await.invalidate();
                *checkpoint = None;
                return Err(error.into());
            }
            result = connect_upstream(address, id, offset) => result?,
            _ = shutdown.recv() => return Ok(()),
        };
        let (status, id, offset) = parse_status(&header)?;
        match status {
            "+FULLRESYNC" => {
                let mut data = self.0.write().await;
                if checkpoint.take().is_some() {
                    data.invalidate();
                }
                data.ready = false;
                let mut journal = ReplicaJournal::begin().await?;
                if offset == 0 {
                    journal.append(&[], true).await?;
                    data.ready = true;
                }
                *checkpoint = Some(Checkpoint {
                    id: id.into(),
                    offset: 0,
                    ready_at: offset,
                    journal,
                });
            }
            "+CONTINUE"
                if checkpoint
                    .as_ref()
                    .is_some_and(|p| p.id == id && p.offset == offset) => {}
            _ => return Err(invalid_data("unexpected PSYNC response").into()),
        }
        tracing::info!(%status, %id, %offset, "replica synchronized stream position");

        let point = checkpoint
            .as_mut()
            .expect("PSYNC must establish a checkpoint");
        let (decoded, mut batches) = mpsc::channel(REPLICA_QUEUE_DEPTH);
        let mut reader = JoinSet::new();
        reader.spawn(read_batches(socket, decoded));
        let mut replay = ReplicaReplay::new(CONFIG.num_shards);
        loop {
            let next = tokio::select! {
                biased;
                error = point.journal.wait_sync_failure() => {
                    self.0.write().await.invalidate();
                    *checkpoint = None;
                    return Err(error.into());
                }
                _ = shutdown.recv() => return Ok(()),
                batch = batches.recv() => batch,
            };
            let Some(mut batch) = next else {
                // Replay all complete batches before reconnecting at the applied offset.
                return reader
                    .join_next()
                    .await
                    .expect("replica reader was spawned")?;
            };

            let mut data = self.0.write().await;
            let offset = point.offset + batch.bytes.len() as u64;
            let ready = offset >= point.ready_at;
            let result = async {
                replay.apply(&mut batch.entries, &data.db).await?;
                point.journal.append(&batch.bytes, ready).await?;
                Ok::<(), ReplicationError>(())
            }
            .await;
            if let Err(error) = result {
                data.invalidate();
                *checkpoint = None;
                return Err(error);
            }
            point.offset = offset;
            data.ready = ready;
        }
    }
}

async fn read_batches(
    mut socket: BufReader<TcpStream>,
    decoded: mpsc::Sender<ReplicaBatch>,
) -> Result<(), ReplicationError> {
    let mut replay = AofReplay::default();
    let mut buf = BytesMut::with_capacity(REPLICA_READ_SIZE);
    let mut cursor = 0;
    loop {
        let read = socket
            .read_buf(&mut (&mut buf).limit(REPLICA_READ_SIZE))
            .await?;
        if read == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        }

        let mut committed = 0;
        let mut entries = Vec::new();
        while let Some((frame, size)) = parse_frame(&buf[cursor..])? {
            cursor += size;
            if let Some(entry) = replay.push(Command::try_from(frame)?)? {
                entries.push(entry);
                committed = cursor;
            }
        }
        if buf.len() - cursor >= MAX_AOF_FRAME_SIZE {
            return Err(invalid_data("AOF frame exceeds the replay limit").into());
        }
        if committed == 0 {
            continue;
        }

        // Keep incomplete frames and transactions local, and forward the original AOF bytes.
        let bytes = buf.split_to(committed).freeze();
        cursor -= committed;
        if decoded.send(ReplicaBatch { entries, bytes }).await.is_err() {
            return Ok(());
        }
    }
}

async fn connect_upstream(
    address: &str,
    id: String,
    offset: u64,
) -> io::Result<(BufReader<TcpStream>, String)> {
    let socket = TcpStream::connect(address).await?;
    socket.set_nodelay(true)?;
    let mut socket = BufReader::new(socket);
    let request = Frame::Array(vec![
        Frame::Bulk(Bytes::from_static(b"PSYNC")),
        Frame::Bulk(Bytes::from(id)),
        Frame::Bulk(Bytes::from(offset.to_string())),
    ]);
    socket.write_all(&request.serialize()).await?;

    let mut header = String::new();
    // The buffered reader retains any AOF bytes that arrived with the short status line.
    (&mut socket).take(256).read_line(&mut header).await?;
    Ok((socket, header))
}

async fn wait_sync_failure(checkpoint: &mut Option<Checkpoint>) -> io::Error {
    match checkpoint {
        Some(point) => point.journal.wait_sync_failure().await,
        None => std::future::pending().await,
    }
}

fn parse_status(header: &str) -> Result<(&str, &str, u64), io::Error> {
    let mut fields = header
        .strip_suffix("\r\n")
        .ok_or_else(|| invalid_data("incomplete PSYNC status"))?
        .split_ascii_whitespace();
    if let (Some(status), Some(id), Some(offset), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
        && let Ok(offset) = offset.parse()
    {
        return Ok((status, id, offset));
    }
    Err(invalid_data("invalid PSYNC status"))
}

fn invalid_data(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
