use std::env;
use std::path::Path;

pub const DEFAULT_SHM_DIR: &str = "/dev/shm/aeron-tme-c";

pub const L3_IPC_CHANNEL: &str = "aeron:ipc?term-length=64m|alias=l3-ipc";
pub const L3_IPC_STREAM_ID: i32 = 1001;

pub const L3_MDC_CHANNEL: &str =
    "aeron:udp?control-mode=dynamic|control=localhost:40123|fc=tagged,g:101/0|term-length=64m|alias=l3-mdc";
pub const L3_MDC_STREAM_ID: i32 = 1002;

pub const BOOK_L2_IPC_CHANNEL: &str = "aeron:ipc?term-length=64m|alias=book-l2-ipc";
pub const BOOK_L2_IPC_STREAM_ID: i32 = 2001;

pub const MOLD_UDP_HOST: &str = "127.0.0.1";
pub const MOLD_UDP_FEED_PORT: u16 = 30100;
pub const MOLD_UDP_NAK_PORT: u16 = 30101;
pub const SNAPSHOT_TCP_PORT: u16 = 30102;

#[must_use]
pub fn resolve_aeron_dir() -> String {
    if let Ok(dir) = env::var("AERON_DIR")
        && !dir.trim().is_empty()
    {
        return dir;
    }
    if Path::new("/dev/shm").is_dir() {
        return DEFAULT_SHM_DIR.to_owned();
    }
    env::temp_dir()
        .join("aeron-tme-c")
        .to_string_lossy()
        .into_owned()
}
