use std::error::Error;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{RwLock, broadcast};

use crate::config::CONFIG;
use crate::context::{CONN_STATE, ConnectionState};
use crate::core_aof::{AofReplay, MAX_AOF_FRAME_SIZE};
use crate::core_execute::execute_command;
use crate::core_explain::parse_frame;
use crate::db::Db;
use crate::error::{Command, Frame, KvError};

type ReplicationError = Box<dyn Error + Send + Sync>;

#[derive(Clone)]
pub(crate) struct Replica(Arc<RwLock<ReplicaData>>);

struct ReplicaData {
    db: Db,
    ready: bool,
}

struct Checkpoint {
    id: String,
    offset: u64,
    ready_at: u64,
}

impl Replica {
    pub(crate) fn new(db: Db) -> Self {
        Self(Arc::new(RwLock::new(ReplicaData { db, ready: false })))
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
                    tokio::select! {
                        result = self.sync(address, &mut checkpoint) => {
                            if let Err(error) = result {
                                tracing::warn!(%address, %error, "replica disconnected");
                            }
                        }
                        _ = shutdown.recv() => break,
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        _ = shutdown.recv() => break,
                    }
                }
            })
            .await;
    }

    async fn sync(
        &self,
        address: &str,
        checkpoint: &mut Option<Checkpoint>,
    ) -> Result<(), ReplicationError> {
        let socket = TcpStream::connect(address).await?;
        socket.set_nodelay(true)?;
        let mut socket = BufReader::new(socket);
        let (id, offset) = checkpoint
            .as_ref()
            .map_or(("?", 0), |point| (point.id.as_str(), point.offset));
        let request = Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"PSYNC")),
            Frame::Bulk(Bytes::copy_from_slice(id.as_bytes())),
            Frame::Bulk(Bytes::from(offset.to_string())),
        ]);
        socket.write_all(&request.serialize()).await?;

        let mut header = String::new();
        // A response fits in a short status line; the buffered reader retains any AOF bytes.
        (&mut socket).take(256).read_line(&mut header).await?;
        let (status, id, offset) = parse_status(&header)?;
        match status {
            "+FULLRESYNC" => {
                let mut data = self.0.write().await;
                if checkpoint.is_some() {
                    data.db = Db::new(&CONFIG.eviction_type);
                }
                data.ready = offset == 0;
                *checkpoint = Some(Checkpoint {
                    id: id.into(),
                    offset: 0,
                    ready_at: offset,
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
        let mut parsed = point.offset;
        let mut replay = AofReplay::default();
        let mut buf = BytesMut::with_capacity(64 * 1024);
        loop {
            while let Some((frame, size)) = parse_frame(&buf)? {
                let entry = replay.push(Command::try_from(frame)?)?;
                buf.advance(size);
                parsed += size as u64;
                if let Some(entry) = entry {
                    let mut data = self.0.write().await;
                    // Reads cannot observe an unfinished Lua transaction.
                    if let Err(error) = entry.apply(&data.db).await {
                        data.ready = false;
                        // A failed apply could leave a partial group in memory.
                        data.db = Db::new(&CONFIG.eviction_type);
                        *checkpoint = None;
                        return Err(error);
                    }
                    point.offset = parsed;
                    data.ready = parsed >= point.ready_at;
                }
            }
            if buf.len() >= MAX_AOF_FRAME_SIZE {
                return Err(invalid_data("AOF frame exceeds the replay limit").into());
            }
            if socket.read_buf(&mut buf).await? == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
        }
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
