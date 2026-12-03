#![forbid(unsafe_code)]

//! Core functionality for VWT Flow.

mod download;

pub use download::{
    DownloadError, DownloadProgress, DownloadSummary, download_to, parse_download_url,
    suggested_filename,
};
