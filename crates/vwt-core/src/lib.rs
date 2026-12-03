#![forbid(unsafe_code)]

//! Core functionality for VWT Flow.

mod download;
mod queue;

pub use download::{
    BandwidthLimiter, DownloadControl, DownloadError, DownloadOutcome, DownloadProgress,
    DownloadSummary, StopReason, download_to, download_with_control, parse_download_url,
    partial_download_path, suggested_filename, validate_sha256,
};
pub use queue::{
    DownloadEntry, DownloadPackage, DownloadQueue, DownloadState, QueueError, QueueEvent,
    QueueSettings,
};
