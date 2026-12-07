use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast::Receiver;
use tokio::task::JoinHandle;

// 1. 定义一个全局、原子性的 u64，用于存储缓存的毫秒级时间戳
pub static CACHED_TIME_MS: AtomicU64 = AtomicU64::new(0);

// 一个辅助函数，方便获取当前系统时间的毫秒戳
fn system_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

// 在您的服务器启动时，只执行一次
pub fn start_time_caching_task(mut shutdown: Receiver<()>) -> JoinHandle<()> {
    CACHED_TIME_MS.store(system_time_ms(), Ordering::Relaxed);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(10)) => {
                    CACHED_TIME_MS.store(system_time_ms(), Ordering::Relaxed);
                }
                _ = shutdown.recv() => break,
            }
        }
    })
}

// --- 在您处理命令的逻辑中 ---

// 任何需要时间戳的地方，不再调用 system_time_ms()，而是调用这个函数
pub fn get_cached_time_ms() -> u64 {
    CACHED_TIME_MS.load(Ordering::Relaxed)
}
