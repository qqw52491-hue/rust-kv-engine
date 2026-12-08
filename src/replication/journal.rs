use std::io;
use std::path::Path;

use tokio::fs::{self, File, OpenOptions};
use tokio::io::AsyncWriteExt;

use crate::config::{AofFsync, CONFIG};

pub(crate) fn lock_aof(path: &str) -> io::Result<std::fs::File> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(format!("{path}.lock"))?;
    file.try_lock().map_err(io::Error::from)?;
    Ok(file)
}

pub(crate) fn ready_path(path: &str) -> String {
    format!("{path}.replica.aof")
}

fn syncing_path(path: &str) -> String {
    format!("{path}.syncing.aof")
}

pub(crate) struct ReplicaJournal {
    file: File,
    published: bool,
}

impl ReplicaJournal {
    pub(crate) async fn begin() -> io::Result<Self> {
        let path = &CONFIG.aof_file_path;
        match fs::remove_file(ready_path(path)).await {
            Ok(()) => sync_directory(path).await?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(syncing_path(path))
            .await?;
        Ok(Self {
            file,
            published: false,
        })
    }

    pub(crate) async fn append(&mut self, bytes: &[u8], ready: bool) -> io::Result<()> {
        if !bytes.is_empty() {
            self.file.write_all(bytes).await?;
            self.file.flush().await?;
        }

        if !self.published && ready {
            self.file.sync_all().await?;
            let path = &CONFIG.aof_file_path;
            fs::rename(syncing_path(path), ready_path(path)).await?;
            sync_directory(path).await?;
            self.published = true;
        } else if !bytes.is_empty() && CONFIG.aof_fsync == AofFsync::Always {
            self.sync().await?;
        }
        Ok(())
    }

    pub(crate) async fn sync(&self) -> io::Result<()> {
        self.file.sync_data().await
    }
}

pub(crate) async fn install_promoted_aof(path: &str, source: &str) -> io::Result<()> {
    OpenOptions::new()
        .write(true)
        .open(source)
        .await?
        .sync_all()
        .await?;
    if fs::try_exists(path).await? {
        let backup = format!(
            "{path}.before-promotion-{:032x}.aof",
            rand::random::<u128>()
        );
        fs::hard_link(path, &backup).await?;
        sync_directory(path).await?;
        println!("旧主库 AOF 已保留在 {backup}");
    }
    fs::rename(source, path).await?;
    sync_directory(path).await
}

async fn sync_directory(path: &str) -> io::Result<()> {
    if cfg!(unix) {
        let directory = Path::new(path)
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(directory).await?.sync_all().await?;
    }
    Ok(())
}
