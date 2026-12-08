use std::future::pending;
use std::io;
use std::time::Duration;

use tokio::fs::File;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use crate::config::{AofFsync, CONFIG};

enum SyncRequest {
    Full(oneshot::Sender<()>),
    Finish,
}

struct PeriodicSync {
    requests: mpsc::Sender<SyncRequest>,
    task: JoinHandle<io::Result<()>>,
}

pub(crate) struct AofSync(Option<PeriodicSync>);

impl AofSync {
    pub(crate) async fn start(file: &File) -> io::Result<Self> {
        if CONFIG.aof_fsync != AofFsync::EverySec {
            return Ok(Self(None));
        }

        // The clone follows the same inode through rename, with its own Tokio I/O state.
        let file = file.try_clone().await?;
        let (requests, mut rx) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let period = Duration::from_secs(1);
            let mut tick = interval_at(Instant::now() + period, period);
            tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    request = rx.recv() => match request {
                        Some(SyncRequest::Full(done)) => {
                            file.sync_all().await?;
                            let _ = done.send(());
                        }
                        Some(SyncRequest::Finish) => return file.sync_data().await,
                        None => return Ok(()),
                    },
                    _ = tick.tick() => file.sync_data().await?,
                }
            }
        });
        Ok(Self(Some(PeriodicSync { requests, task })))
    }

    pub(crate) async fn wait_failure(&mut self) -> io::Error {
        let Some(worker) = &mut self.0 else {
            return pending().await;
        };
        let result = (&mut worker.task).await;
        self.0 = None;
        match result {
            Ok(Err(error)) => error,
            Ok(Ok(())) => io::Error::other("AOF sync task stopped unexpectedly"),
            Err(error) => io::Error::other(error),
        }
    }

    pub(crate) async fn sync_all(&mut self, file: &File) -> io::Result<()> {
        let Some(worker) = &self.0 else {
            return file.sync_all().await;
        };
        let (done, result) = oneshot::channel();
        if worker.requests.send(SyncRequest::Full(done)).await.is_err() || result.await.is_err() {
            return Err(self.wait_failure().await);
        }
        Ok(())
    }

    pub(crate) async fn finish(self, file: &File) -> io::Result<()> {
        if let Some(worker) = self.0 {
            let _ = worker.requests.send(SyncRequest::Finish).await;
            worker.task.await.map_err(io::Error::other)?
        } else {
            file.sync_data().await
        }
    }
}
