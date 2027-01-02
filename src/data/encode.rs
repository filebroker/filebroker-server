pub mod avatar;
pub mod hls;
pub mod metadata;
pub mod output;
pub mod preview;
pub mod probe;
pub mod thumb;

use regex::Regex;
use rusty_pool::ThreadPool;
use std::{collections::HashSet, sync::LazyLock};
use tokio::sync::Semaphore;

use crate::{CONCURRENT_VIDEO_TRANSCODE_LIMIT, error::Error};

const NETWORK_IO_TIMEOUT_US: &str = "60000000";

pub static ENCODE_POOL: LazyLock<ThreadPool> = LazyLock::new(|| {
    rusty_pool::Builder::new()
        .name(String::from("encode_pool"))
        .build()
});

pub static VIDEO_TRANSCODE_SEMAPHORE: LazyLock<Semaphore> = LazyLock::new(|| {
    let limit = CONCURRENT_VIDEO_TRANSCODE_LIMIT.unwrap_or_else(|| {
        let num_cpus = num_cpus::get();
        (num_cpus / 2).clamp(1, 8)
    });
    log::info!("CONCURRENT_VIDEO_TRANSCODE_LIMIT set to {limit}");
    Semaphore::new(limit)
});

pub static VIDEO_PREVIEW_SEMAPHORE: LazyLock<Semaphore> = LazyLock::new(|| {
    let limit = std::env::var("FILEBROKER_CONCURRENT_VIDEO_PREVIEW_LIMIT")
        .map(|value| {
            value
                .parse::<std::num::NonZeroUsize>()
                .expect("FILEBROKER_CONCURRENT_VIDEO_PREVIEW_LIMIT must be a positive integer")
                .get()
        })
        .unwrap_or_else(|_| num_cpus::get() * 2);
    log::info!("CONCURRENT_VIDEO_PREVIEW_LIMIT set to {limit}");
    Semaphore::new(limit)
});

pub static SUBMITTED_HLS_TRANSCODINGS: LazyLock<parking_lot::Mutex<HashSet<String>>> =
    LazyLock::new(|| parking_lot::Mutex::new(HashSet::new()));

pub static EXIF_DATE_FORMAT_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(\d+):(\d+):(\d+) (\d+):(\d+)(:\d+(?:\.\d+)?)?((?:[+-]\d+:?\d+)|Z)?")
        .expect("Failed to compile EXIF date format regex")
});

pub async fn spawn_encode_task_blocking<R: Send + 'static>(
    task: impl FnOnce() -> Result<R, Error> + Send + 'static,
) -> Result<R, Error> {
    let join_handle = ENCODE_POOL.evaluate(task);

    join_handle
        .receiver
        .await
        .unwrap_or_else(|_| Err(Error::CancellationError))
}
