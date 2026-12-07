use std::io::{self, SeekFrom};

use rand::random;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, watch};

use crate::core_explain::parse_frame;
use crate::error::{Frame, KvError};

pub(crate) struct PsyncRequest {
    id: String,
    offset: u64,
}

impl PsyncRequest {
    pub(crate) fn parse(buf: &[u8]) -> Result<Option<Self>, KvError> {
        // Check the first command name without scanning ordinary client payloads.
        if !buf
            .get(..15)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"*3\r\n$5\r\nPSYNC\r\n"))
        {
            return Ok(None);
        }
        let Some((Frame::Array(args), _)) = parse_frame(buf)? else {
            return Ok(None);
        };
        if let [_, Frame::Bulk(id), Frame::Bulk(offset)] = args.as_slice()
            && let Ok(id) = std::str::from_utf8(id)
            && let Ok(offset) = std::str::from_utf8(offset)
            && let Ok(offset) = offset.parse()
        {
            return Ok(Some(Self {
                id: id.into(),
                offset,
            }));
        }
        Err(KvError::ProtocolError("invalid PSYNC arguments".into()))
    }
}

pub(crate) struct Primary {
    path: String,
    id: String,
    published: watch::Receiver<u64>,
}

impl Primary {
    pub(crate) fn new(path: String, offset: u64) -> (Self, watch::Sender<u64>) {
        let (tx, published) = watch::channel(offset);
        let id = format!("{:032x}", random::<u128>());
        (
            Self {
                path,
                id,
                published,
            },
            tx,
        )
    }

    pub(crate) async fn serve(
        &self,
        mut socket: TcpStream,
        request: PsyncRequest,
        mut shutdown: broadcast::Receiver<()>,
    ) -> io::Result<()> {
        let (mut reader, writer) = socket.split();
        tokio::select! {
            result = self.stream(writer, request) => result,
            // An idle replica can disconnect while the AOF is unchanged.
            _ = reader.read_u8() => Ok(()),
            _ = shutdown.recv() => Ok(()),
        }
    }

    async fn stream(
        &self,
        mut socket: tokio::net::tcp::WriteHalf<'_>,
        request: PsyncRequest,
    ) -> io::Result<()> {
        let mut published = self.published.clone();
        let end = *published.borrow();
        let (status, mut offset, target) = if request.id == self.id && request.offset <= end {
            ("CONTINUE", request.offset, request.offset)
        } else {
            ("FULLRESYNC", 0, end)
        };

        let mut file = File::open(&self.path).await?;
        file.seek(SeekFrom::Start(offset)).await?;
        socket
            .write_all(format!("+{status} {} {target}\r\n", self.id).as_bytes())
            .await?;

        let mut buf = vec![0; 64 * 1024];
        loop {
            let end = *published.borrow_and_update();
            while offset < end {
                let count = (end - offset).min(buf.len() as u64) as usize;
                file.read_exact(&mut buf[..count]).await?;
                socket.write_all(&buf[..count]).await?;
                offset += count as u64;
            }
            if published.changed().await.is_err() {
                return Ok(());
            }
        }
    }
}
