use reqwest::{Client, StatusCode, Url, header};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    fmt, fs,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    net::IpAddr,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const BUFFER_SIZE: usize = 64 * 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(250);
const READ_TIMEOUT: Duration = Duration::from_millis(500);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
const READ_STALL_TIMEOUT: Duration = Duration::from_secs(30);
const LIMITER_POLL_INTERVAL: Duration = Duration::from_millis(100);
const STOP_RUNNING: u8 = 0;
const STOP_PAUSE: u8 = 1;
const STOP_CANCEL: u8 = 2;
const MAX_FILE_NAME_CHARS: usize = 180;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownloadProgress {
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
    pub speed_bytes_per_second: u64,
    pub eta_seconds: Option<u64>,
}

#[test]
fn computes_eta_only_when_size_and_speed_are_known() {
    assert_eq!(make_progress(500, Some(1_000), 100).eta_seconds, Some(5));
    assert_eq!(make_progress(500, None, 100).eta_seconds, None);
    assert_eq!(make_progress(500, Some(1_000), 0).eta_seconds, None);
}

#[test]
fn preexisting_pause_and_cancel_controls_stop_before_network_io() {
    let directory = tempfile::tempdir().unwrap();
    let destination = directory.path().join("file.bin");
    let limiter = BandwidthLimiter::new(0);
    let pause = DownloadControl::default();
    pause.pause();
    let cancel = DownloadControl::default();
    cancel.cancel();

    assert_eq!(
        download_with_control(
            "https://example.com/file.bin",
            &destination,
            None,
            &pause,
            &limiter,
            |_| {},
        )
        .unwrap(),
        DownloadOutcome::Paused
    );
    assert_eq!(
        download_with_control(
            "https://example.com/file.bin",
            &destination,
            None,
            &cancel,
            &limiter,
            |_| {},
        )
        .unwrap(),
        DownloadOutcome::Cancelled
    );
    assert!(!destination.exists());
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadSummary {
    pub destination: PathBuf,
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
    pub cleanup_warning: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownloadOutcome {
    Completed(DownloadSummary),
    Paused,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    Running,
    Pause,
    Cancel,
}

#[derive(Debug, Clone)]
pub struct DownloadControl(Arc<AtomicU8>);

impl Default for DownloadControl {
    fn default() -> Self {
        Self(Arc::new(AtomicU8::new(STOP_RUNNING)))
    }
}

impl DownloadControl {
    /// Request a pause. A pending cancellation is never overwritten.
    pub fn pause(&self) {
        let _ = self.0.compare_exchange(
            STOP_RUNNING,
            STOP_PAUSE,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Request cancellation. Cancellation is sticky and cannot be undone by pause.
    pub fn cancel(&self) {
        self.0.store(STOP_CANCEL, Ordering::Release);
    }

    pub fn reason(&self) -> StopReason {
        match self.0.load(Ordering::Acquire) {
            STOP_PAUSE => StopReason::Pause,
            STOP_CANCEL => StopReason::Cancel,
            _ => StopReason::Running,
        }
    }
}

/// Global token-bucket-like rate limiter shared by download workers.
///
/// Reservations are refunded when a transfer stops or when the rate limit is
/// changed, so pausing or raising the limit wakes waiting transfers promptly.
pub struct BandwidthLimiter {
    bytes_per_second: AtomicU64,
    next_available_at: Mutex<Instant>,
}

impl BandwidthLimiter {
    pub fn new(bytes_per_second: u64) -> Self {
        Self {
            bytes_per_second: AtomicU64::new(bytes_per_second),
            next_available_at: Mutex::new(Instant::now()),
        }
    }

    pub fn set_limit(&self, bytes_per_second: u64) {
        self.bytes_per_second
            .store(bytes_per_second, Ordering::Release);
    }

    fn refund(&self, remaining: Duration, now: Instant) {
        let mut next_available_at = self
            .next_available_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *next_available_at = (*next_available_at)
            .checked_sub(remaining)
            .unwrap_or(now)
            .max(now);
    }

    fn wait_for(&self, bytes: usize, control: &DownloadControl) {
        if bytes == 0 {
            return;
        }
        loop {
            if control.reason() != StopReason::Running {
                return;
            }
            let rate = self.bytes_per_second.load(Ordering::Acquire);
            if rate == 0 {
                return;
            }

            let duration = Duration::from_secs_f64(bytes as f64 / rate as f64);
            let now = Instant::now();
            let deadline = {
                let mut next_available_at = self
                    .next_available_at
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let start = (*next_available_at).max(now);
                let deadline = start + duration;
                *next_available_at = deadline;
                deadline
            };

            loop {
                if control.reason() != StopReason::Running {
                    let now = Instant::now();
                    self.refund(deadline.saturating_duration_since(now), now);
                    return;
                }
                if self.bytes_per_second.load(Ordering::Acquire) != rate {
                    let now = Instant::now();
                    self.refund(deadline.saturating_duration_since(now), now);
                    break;
                }
                let now = Instant::now();
                if now >= deadline {
                    return;
                }
                thread::sleep((deadline - now).min(LIMITER_POLL_INTERVAL));
            }
        }
    }
}

#[derive(Debug)]
pub enum DownloadError {
    InvalidUrl(String),
    UnsupportedScheme,
    CredentialsNotAllowed,
    InvalidDestination,
    DestinationAlreadyExists,
    InvalidPartialFile(PathBuf),
    PartialConflict(PathBuf),
    InvalidChecksum,
    ChecksumMismatch { expected: String, actual: String },
    Request(reqwest::Error),
    NetworkTimeout,
    HttpStatus(StatusCode),
    InvalidRangeResponse,
    InvalidResponse(String),
    IncompleteResponse { downloaded: u64, expected: u64 },
    Io(io::Error),
    Finalize(io::Error),
    Runtime(io::Error),
}

impl DownloadError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Request(error) => error.is_timeout() || error.is_connect() || error.is_body(),
            Self::NetworkTimeout | Self::IncompleteResponse { .. } => true,
            Self::HttpStatus(status) => {
                status.is_server_error()
                    || *status == StatusCode::REQUEST_TIMEOUT
                    || *status == StatusCode::TOO_MANY_REQUESTS
            }
            _ => false,
        }
    }
}

impl fmt::Display for DownloadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUrl(reason) => write!(formatter, "Invalid download URL: {reason}"),
            Self::UnsupportedScheme => {
                formatter.write_str("Only HTTP and HTTPS download URLs are supported.")
            }
            Self::CredentialsNotAllowed => {
                formatter.write_str("URLs containing embedded credentials are not allowed.")
            }
            Self::InvalidDestination => {
                formatter.write_str("Choose a destination file name without a reserved extension.")
            }
            Self::DestinationAlreadyExists => {
                formatter.write_str("The destination file already exists; it was not overwritten.")
            }
            Self::InvalidPartialFile(path) => {
                write!(
                    formatter,
                    "The partial download is not a regular file: {}",
                    path.display()
                )
            }
            Self::PartialConflict(path) => write!(
                formatter,
                "A partial download exists that does not belong to this URL: {}. Remove it manually to start over.",
                path.display()
            ),
            Self::InvalidChecksum => {
                formatter.write_str("SHA-256 checksums must contain exactly 64 hexadecimal digits.")
            }
            Self::ChecksumMismatch { expected, actual } => write!(
                formatter,
                "SHA-256 verification failed (expected {expected}, received {actual})."
            ),
            Self::Request(error) => write!(formatter, "The download request failed: {error}"),
            Self::NetworkTimeout => {
                formatter.write_str("The server did not respond before the timeout.")
            }
            Self::HttpStatus(status) => {
                write!(formatter, "The server returned HTTP status {status}.")
            }
            Self::InvalidRangeResponse => {
                formatter.write_str("The server returned an invalid byte-range response.")
            }
            Self::InvalidResponse(reason) => {
                write!(formatter, "The server returned an unexpected response: {reason}")
            }
            Self::IncompleteResponse {
                downloaded,
                expected,
            } => write!(
                formatter,
                "The download ended early ({downloaded} of {expected} bytes received)."
            ),
            Self::Io(error) => write!(formatter, "A local file operation failed: {error}"),
            Self::Finalize(error) => {
                write!(
                    formatter,
                    "Could not safely finalize the downloaded file: {error}"
                )
            }
            Self::Runtime(error) => {
                write!(formatter, "Could not start the download runtime: {error}")
            }
        }
    }
}

impl Error for DownloadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Request(error) => Some(error),
            Self::Io(error) | Self::Finalize(error) | Self::Runtime(error) => Some(error),
            _ => None,
        }
    }
}

pub fn parse_download_url(input: &str) -> Result<Url, DownloadError> {
    let url =
        Url::parse(input.trim()).map_err(|error| DownloadError::InvalidUrl(error.to_string()))?;

    if !matches!(url.scheme(), "http" | "https") {
        return Err(DownloadError::UnsupportedScheme);
    }

    if url.host_str().is_none() {
        return Err(DownloadError::InvalidUrl(
            "a host name is required".to_owned(),
        ));
    }

    if !url.username().is_empty() || url.password().is_some() {
        return Err(DownloadError::CredentialsNotAllowed);
    }

    Ok(url)
}

pub fn validate_sha256(checksum: &str) -> Result<String, DownloadError> {
    let normalized = checksum.trim().to_ascii_lowercase();
    if normalized.len() != 64 || !normalized.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(DownloadError::InvalidChecksum);
    }
    Ok(normalized)
}

pub fn suggested_filename(url: &Url) -> String {
    let raw = url
        .path_segments()
        .and_then(|mut segments| segments.next_back())
        .filter(|name| !name.is_empty())
        .map(percent_decode)
        .unwrap_or_else(|| "download".to_owned());
    sanitize_file_name(&raw).unwrap_or_else(|| "download".to_owned())
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let (Some(high), Some(low)) = (hex_value(bytes[index + 1]), hex_value(bytes[index + 2]))
            {
                output.push((high << 4) | low);
                index += 3;
                continue;
            }
        }
        output.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&output).into_owned()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn sanitize_file_name(input: &str) -> Option<String> {
    let mut name = input
        .chars()
        .map(|character| {
            if character.is_control() || matches!(character, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
                '_'
            } else {
                character
            }
        })
        .collect::<String>();
    name = name
        .trim_end_matches(|character| character == ' ' || character == '.')
        .to_owned();
    if name.is_empty() {
        return None;
    }

    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    if matches!(
        stem.as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    ) {
        name.insert(0, '_');
    }

    if name.chars().count() > MAX_FILE_NAME_CHARS {
        name = name.chars().take(MAX_FILE_NAME_CHARS).collect();
        name = name
            .trim_end_matches(|character| character == ' ' || character == '.')
            .to_owned();
    }
    if name.is_empty() { None } else { Some(name) }
}

pub fn partial_download_path(destination: &Path) -> Result<PathBuf, DownloadError> {
    let Some(file_name) = destination.file_name() else {
        return Err(DownloadError::InvalidDestination);
    };
    let mut partial_name = file_name.to_os_string();
    partial_name.push(".vwt-part");
    Ok(destination.with_file_name(partial_name))
}

pub fn partial_metadata_path(partial_path: &Path) -> PathBuf {
    let mut meta_name = partial_path.as_os_str().to_os_string();
    meta_name.push(".meta");
    PathBuf::from(meta_name)
}

fn validate_destination(destination: &Path) -> Result<(), DownloadError> {
    let Some(file_name) = destination.file_name().and_then(|name| name.to_str()) else {
        return Err(DownloadError::InvalidDestination);
    };
    let lower = file_name.to_ascii_lowercase();
    if lower.ends_with(".vwt-part") || lower.ends_with(".vwt-part.meta") {
        return Err(DownloadError::InvalidDestination);
    }
    Ok(())
}

pub fn download_to(
    input: &str,
    destination: &Path,
    on_progress: impl FnMut(DownloadProgress),
) -> Result<DownloadSummary, DownloadError> {
    let control = DownloadControl::default();
    let limiter = BandwidthLimiter::new(0);
    match download_with_control(input, destination, None, &control, &limiter, on_progress)? {
        DownloadOutcome::Completed(summary) => Ok(summary),
        DownloadOutcome::Paused | DownloadOutcome::Cancelled => {
            unreachable!("the default download control never stops")
        }
    }
}

pub fn download_with_control(
    input: &str,
    destination: &Path,
    expected_sha256: Option<&str>,
    control: &DownloadControl,
    limiter: &BandwidthLimiter,
    mut on_progress: impl FnMut(DownloadProgress),
) -> Result<DownloadOutcome, DownloadError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(DownloadError::Runtime)?;
    runtime.block_on(download_with_control_async(
        input,
        destination,
        expected_sha256,
        control,
        limiter,
        &mut on_progress,
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PartialMeta {
    url: String,
    etag: Option<String>,
    last_modified: Option<String>,
    total: Option<u64>,
}

fn encode_partial_meta(meta: &PartialMeta) -> String {
    format!(
        "vwt-part-meta-v1\nurl={}\netag={}\nlast_modified={}\ntotal={}\n",
        sanitize_meta_value(&meta.url),
        meta.etag.as_deref().map(sanitize_meta_value).unwrap_or_default(),
        meta.last_modified
            .as_deref()
            .map(sanitize_meta_value)
            .unwrap_or_default(),
        meta.total.map(|value| value.to_string()).unwrap_or_default(),
    )
}

fn sanitize_meta_value(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if character == '\n' || character == '\r' {
                ' '
            } else {
                character
            }
        })
        .collect()
}

fn parse_partial_meta(content: &str) -> Option<PartialMeta> {
    let mut lines = content.lines();
    if lines.next()? != "vwt-part-meta-v1" {
        return None;
    }
    let mut url = None;
    let mut etag = None;
    let mut last_modified = None;
    let mut total = None;
    for line in lines {
        let (key, value) = line.split_once('=')?;
        match key {
            "url" => url = Some(value.to_owned()),
            "etag" => etag = (!value.is_empty()).then(|| value.to_owned()),
            "last_modified" => last_modified = (!value.is_empty()).then(|| value.to_owned()),
            "total" => {
                total = if value.is_empty() {
                    None
                } else {
                    Some(value.parse().ok()?)
                };
            }
            _ => {}
        }
    }
    Some(PartialMeta {
        url: url.filter(|value| !value.is_empty())?,
        etag,
        last_modified,
        total,
    })
}

fn read_partial_meta(path: &Path) -> Option<PartialMeta> {
    parse_partial_meta(&fs::read_to_string(path).ok()?)
}

fn write_partial_meta(path: &Path, meta: &PartialMeta) -> Result<(), DownloadError> {
    let mut temporary_name = path.as_os_str().to_os_string();
    temporary_name.push(".tmp");
    let temporary_path = PathBuf::from(temporary_name);
    fs::write(&temporary_path, encode_partial_meta(meta)).map_err(DownloadError::Io)?;
    if fs::rename(&temporary_path, path).is_err() {
        let _ = fs::remove_file(path);
        fs::rename(&temporary_path, path).map_err(DownloadError::Io)?;
    }
    Ok(())
}

struct ByteRange {
    start: u64,
    end: u64,
    total: u64,
}

fn parse_byte_range(value: &str) -> Option<ByteRange> {
    let rest = value.trim().strip_prefix("bytes ")?;
    let (range, total) = rest.split_once('/')?;
    let total: u64 = total.trim().parse().ok()?;
    let (start, end) = range.split_once('-')?;
    let start: u64 = start.trim().parse().ok()?;
    let end: u64 = end.trim().parse().ok()?;
    if end < start || end >= total {
        return None;
    }
    Some(ByteRange { start, end, total })
}

fn parse_unsatisfied_range(value: &str) -> Option<u64> {
    let rest = value.trim().strip_prefix("bytes ")?;
    let total = rest.strip_prefix("*/")?;
    total.trim().parse().ok()
}

fn response_header(response: &reqwest::Response, name: &str) -> Option<String> {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

enum OpenResult {
    Response {
        response: Option<reqwest::Response>,
        offset: u64,
        total_bytes: Option<u64>,
    },
    AlreadyComplete {
        total_bytes: u64,
    },
    Stopped,
}

fn build_client() -> Result<Client, DownloadError> {
    let redirect_policy = reqwest::redirect::Policy::custom(|attempt| {
        if attempt.previous().len() >= 10 {
            return attempt.error(io::Error::new(
                io::ErrorKind::InvalidData,
                "too many redirects",
            ));
        }
        let next = attempt.url();
        if !matches!(next.scheme(), "http" | "https") {
            return attempt.error(io::Error::new(
                io::ErrorKind::InvalidData,
                "redirect to an unsupported scheme",
            ));
        }
        if !next.username().is_empty() || next.password().is_some() {
            return attempt.error(io::Error::new(
                io::ErrorKind::InvalidData,
                "redirect contains embedded credentials",
            ));
        }
        if let Some(previous) = attempt.previous().last() {
            if previous.scheme() == "https" && next.scheme() != "https" {
                return attempt.error(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "redirect downgrades HTTPS to HTTP",
                ));
            }
            if previous.host_str() != next.host_str()
                && next.host_str().is_some_and(host_is_private)
            {
                return attempt.error(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "redirect targets a private address",
                ));
            }
        }
        attempt.follow()
    });

    Client::builder()
        .connect_timeout(REQUEST_TIMEOUT)
        .redirect(redirect_policy)
        .build()
        .map_err(|error| DownloadError::Request(error.without_url()))
}

fn host_is_private(host: &str) -> bool {
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(address)) => {
            address.is_private()
                || address.is_loopback()
                || address.is_link_local()
                || address.is_unspecified()
        }
        Ok(IpAddr::V6(address)) => address.is_loopback() || address.is_unspecified(),
        Err(_) => false,
    }
}

async fn download_with_control_async(
    input: &str,
    destination: &Path,
    expected_sha256: Option<&str>,
    control: &DownloadControl,
    limiter: &BandwidthLimiter,
    on_progress: &mut impl FnMut(DownloadProgress),
) -> Result<DownloadOutcome, DownloadError> {
    let url = parse_download_url(input)?;
    let expected_sha256 = expected_sha256.map(validate_sha256).transpose()?;
    validate_destination(destination)?;
    let partial_path = partial_download_path(destination)?;
    let metadata_path = partial_metadata_path(&partial_path);

    if control.reason() != StopReason::Running {
        return Ok(outcome_for_stop(control.reason()));
    }

    match fs::symlink_metadata(destination) {
        Ok(metadata) if metadata.is_dir() => return Err(DownloadError::InvalidDestination),
        Ok(_) => return Err(DownloadError::DestinationAlreadyExists),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(DownloadError::Io(error)),
    }

    let partial_existed = match fs::symlink_metadata(&partial_path) {
        Ok(metadata) => {
            if !metadata.file_type().is_file() {
                return Err(DownloadError::InvalidPartialFile(partial_path));
            }
            true
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(DownloadError::Io(error)),
    };

    let mut meta = if partial_existed {
        let Some(existing) = read_partial_meta(&metadata_path) else {
            return Err(DownloadError::PartialConflict(partial_path));
        };
        if existing.url != url.as_str() {
            return Err(DownloadError::PartialConflict(partial_path));
        }
        existing
    } else {
        PartialMeta {
            url: url.as_str().to_owned(),
            etag: None,
            last_modified: None,
            total: None,
        }
    };

    if !partial_existed {
        write_partial_meta(&metadata_path, &meta)?;
    }

    let client = build_client()?;
    let mut partial_file = open_partial_file(&partial_path)?;
    let offset = partial_file.metadata().map_err(DownloadError::Io)?.len();
    let opened = open_response(
        &client,
        &url,
        &mut partial_file,
        offset,
        &mut meta,
        &metadata_path,
        control,
    )
    .await?;

    let (mut response, mut offset, mut total_bytes, already_complete) = match opened {
        OpenResult::Stopped => return Ok(outcome_for_stop(control.reason())),
        OpenResult::AlreadyComplete { total_bytes } => (None, offset, Some(total_bytes), true),
        OpenResult::Response {
            response,
            offset,
            total_bytes,
        } => (response, offset, total_bytes, false),
    };

    if control.reason() != StopReason::Running {
        return Ok(outcome_for_stop(control.reason()));
    }

    let mut downloaded_bytes = offset;
    let mut interval_start = Instant::now();
    let mut interval_bytes = 0_u64;
    let mut last_speed = 0_u64;

    if !already_complete {
        let Some(active_response) = response.as_mut() else {
            return Err(DownloadError::InvalidResponse(
                "missing response body".to_owned(),
            ));
        };
        partial_file
            .seek(SeekFrom::Start(offset))
            .map_err(DownloadError::Io)?;
        let mut last_activity = Instant::now();

        loop {
            match control.reason() {
                StopReason::Pause | StopReason::Cancel => {
                    let outcome = outcome_for_stop(control.reason());
                    partial_file.flush().map_err(DownloadError::Io)?;
                    on_progress(make_progress(downloaded_bytes, total_bytes, 0));
                    return Ok(outcome);
                }
                StopReason::Running => {}
            }

            let chunk = match tokio::time::timeout(READ_TIMEOUT, active_response.chunk()).await {
                Err(_) => match control.reason() {
                    StopReason::Pause => {
                        let outcome = DownloadOutcome::Paused;
                        partial_file.flush().map_err(DownloadError::Io)?;
                        on_progress(make_progress(downloaded_bytes, total_bytes, 0));
                        return Ok(outcome);
                    }
                    StopReason::Cancel => {
                        let outcome = DownloadOutcome::Cancelled;
                        partial_file.flush().map_err(DownloadError::Io)?;
                        on_progress(make_progress(downloaded_bytes, total_bytes, 0));
                        return Ok(outcome);
                    }
                    StopReason::Running if last_activity.elapsed() >= READ_STALL_TIMEOUT => {
                        return Err(DownloadError::NetworkTimeout);
                    }
                    StopReason::Running => continue,
                },
                Ok(Err(error)) => {
                    if control.reason() != StopReason::Running {
                        partial_file.flush().map_err(DownloadError::Io)?;
                        return Ok(outcome_for_stop(control.reason()));
                    }
                    return Err(DownloadError::Request(error.without_url()));
                }
                Ok(Ok(None)) => break,
                Ok(Ok(Some(chunk))) => chunk,
            };

            last_activity = Instant::now();
            let bytes_read = chunk.len();
            limiter.wait_for(bytes_read, control);
            if control.reason() != StopReason::Running {
                partial_file.flush().map_err(DownloadError::Io)?;
                on_progress(make_progress(downloaded_bytes, total_bytes, 0));
                return Ok(outcome_for_stop(control.reason()));
            }
            partial_file
                .write_all(&chunk)
                .map_err(DownloadError::Io)?;
            last_activity = Instant::now();
            downloaded_bytes = downloaded_bytes.saturating_add(bytes_read as u64);
            interval_bytes = interval_bytes.saturating_add(bytes_read as u64);

            let elapsed = interval_start.elapsed();
            if elapsed >= PROGRESS_INTERVAL {
                last_speed = (interval_bytes as f64 / elapsed.as_secs_f64()) as u64;
                on_progress(make_progress(downloaded_bytes, total_bytes, last_speed));
                interval_start = Instant::now();
                interval_bytes = 0;
            }
        }

        partial_file.flush().map_err(DownloadError::Io)?;
        partial_file.sync_all().map_err(DownloadError::Io)?;
    }

    if let Some(total) = total_bytes
        && downloaded_bytes != total
    {
        return Err(DownloadError::IncompleteResponse {
            downloaded: downloaded_bytes,
            expected: total,
        });
    }

    if control.reason() != StopReason::Running {
        return Ok(outcome_for_stop(control.reason()));
    }

    if let Some(expected_sha256) = expected_sha256 {
        let Some(actual_sha256) = hash_open_file(&mut partial_file, control)? else {
            return Ok(outcome_for_stop(control.reason()));
        };
        if actual_sha256 != expected_sha256 {
            let _ = cleanup_partial_files(&partial_path);
            return Err(DownloadError::ChecksumMismatch {
                expected: expected_sha256,
                actual: actual_sha256,
            });
        }
    }

    if control.reason() != StopReason::Running {
        return Ok(outcome_for_stop(control.reason()));
    }

    partial_file.sync_all().map_err(DownloadError::Io)?;
    drop(partial_file);

    if destination.try_exists().map_err(DownloadError::Io)? {
        return Err(DownloadError::DestinationAlreadyExists);
    }
    finalize_partial(&partial_path, destination)?;
    let cleanup_warning = cleanup_partial_files(&partial_path);

    let speed = if interval_start.elapsed().is_zero() {
        last_speed
    } else {
        (interval_bytes as f64 / interval_start.elapsed().as_secs_f64()) as u64
    };
    on_progress(make_progress(downloaded_bytes, total_bytes, speed));

    Ok(DownloadOutcome::Completed(DownloadSummary {
        destination: destination.to_owned(),
        downloaded_bytes,
        total_bytes,
        cleanup_warning,
    }))
}

fn finalize_partial(partial_path: &Path, destination: &Path) -> Result<(), DownloadError> {
    match fs::hard_link(partial_path, destination) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            Err(DownloadError::DestinationAlreadyExists)
        }
        Err(_link_error) => {
            let mut source = File::open(partial_path).map_err(DownloadError::Finalize)?;
            let mut destination_file = match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(destination)
            {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    return Err(DownloadError::DestinationAlreadyExists);
                }
                Err(error) => return Err(DownloadError::Finalize(error)),
            };
            let copy_result = (|| -> io::Result<()> {
                io::copy(&mut source, &mut destination_file)?;
                destination_file.sync_all()?;
                Ok(())
            })();
            if let Err(error) = copy_result {
                drop(destination_file);
                let _ = fs::remove_file(destination);
                return Err(DownloadError::Finalize(error));
            }
            Ok(())
        }
    }
}

fn cleanup_partial_files(partial_path: &Path) -> Option<String> {
    let mut problems = Vec::new();
    for path in [
        partial_path.to_path_buf(),
        partial_metadata_path(partial_path),
    ] {
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => problems.push(format!("{}: {error}", path.display())),
        }
    }
    if problems.is_empty() {
        None
    } else {
        Some(format!(
            "The partial file could not be removed: {}",
            problems.join("; ")
        ))
    }
}

fn outcome_for_stop(reason: StopReason) -> DownloadOutcome {
    match reason {
        StopReason::Pause => DownloadOutcome::Paused,
        StopReason::Cancel => DownloadOutcome::Cancelled,
        StopReason::Running => unreachable!("a running control is not a stop reason"),
    }
}

fn make_progress(
    downloaded_bytes: u64,
    total_bytes: Option<u64>,
    speed_bytes_per_second: u64,
) -> DownloadProgress {
    let eta_seconds = total_bytes
        .filter(|total| *total > downloaded_bytes)
        .filter(|_| speed_bytes_per_second > 0)
        .map(|total| (total - downloaded_bytes) / speed_bytes_per_second);
    DownloadProgress {
        downloaded_bytes,
        total_bytes,
        speed_bytes_per_second,
        eta_seconds,
    }
}

fn open_partial_file(path: &Path) -> Result<File, DownloadError> {
    match OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) => {
            let metadata = fs::symlink_metadata(path).map_err(DownloadError::Io)?;
            if !metadata.file_type().is_file() {
                return Err(DownloadError::InvalidPartialFile(path.to_owned()));
            }
            Ok(file)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(DownloadError::Io),
        Err(error) => Err(DownloadError::Io(error)),
    }
}

async fn send_request(
    request: reqwest::RequestBuilder,
    control: &DownloadControl,
) -> Result<Option<reqwest::Response>, DownloadError> {
    let started_at = Instant::now();
    let request = request.send();
    tokio::pin!(request);

    loop {
        if control.reason() != StopReason::Running {
            return Ok(None);
        }
        match tokio::time::timeout(READ_TIMEOUT, &mut request).await {
            Err(_) if started_at.elapsed() >= REQUEST_TIMEOUT => {
                return Err(DownloadError::NetworkTimeout);
            }
            Err(_) => {}
            Ok(Err(error)) if error.is_timeout() => {
                return Err(DownloadError::NetworkTimeout);
            }
            Ok(Err(error)) => {
                return Err(DownloadError::Request(error.without_url()));
            }
            Ok(Ok(response)) => return Ok(Some(response)),
        }
    }
}

fn accept_fresh_response(
    response: reqwest::Response,
    partial_file: &mut File,
    meta: &mut PartialMeta,
    metadata_path: &Path,
) -> Result<OpenResult, DownloadError> {
    if response.status() != StatusCode::OK {
        return if response.status().is_success() {
            Err(DownloadError::InvalidResponse(format!(
                "expected HTTP 200 OK, got {}",
                response.status()
            )))
        } else {
            Err(DownloadError::HttpStatus(response.status()))
        };
    }
    partial_file.set_len(0).map_err(DownloadError::Io)?;
    partial_file
        .seek(SeekFrom::Start(0))
        .map_err(DownloadError::Io)?;
    let total = response.content_length();
    meta.etag = response_header(&response, "etag");
    meta.last_modified = response_header(&response, "last-modified");
    meta.total = total;
    write_partial_meta(metadata_path, meta)?;
    Ok(OpenResult::Response {
        response: Some(response),
        offset: 0,
        total_bytes: total,
    })
}

async fn open_fresh_response(
    client: &Client,
    url: &Url,
    partial_file: &mut File,
    meta: &mut PartialMeta,
    metadata_path: &Path,
    control: &DownloadControl,
) -> Result<OpenResult, DownloadError> {
    let Some(response) = send_request(client.get(url.clone()), control).await? else {
        return Ok(OpenResult::Stopped);
    };
    accept_fresh_response(response, partial_file, meta, metadata_path)
}

#[allow(clippy::too_many_arguments)]
async fn open_response(
    client: &Client,
    url: &Url,
    partial_file: &mut File,
    offset: u64,
    meta: &mut PartialMeta,
    metadata_path: &Path,
    control: &DownloadControl,
) -> Result<OpenResult, DownloadError> {
    let validator = meta
        .etag
        .as_deref()
        .filter(|value| !value.trim_start().starts_with("W/"))
        .or(meta.last_modified.as_deref());
    let can_resume = offset > 0 && validator.is_some();
    if !can_resume {
        return open_fresh_response(client, url, partial_file, meta, metadata_path, control).await;
    }

    let mut request = client
        .get(url.clone())
        .header(header::RANGE, format!("bytes={offset}-"));
    if let Some(validator) = validator {
        request = request.header(header::IF_RANGE, validator);
    }
    let Some(response) = send_request(request, control).await? else {
        return Ok(OpenResult::Stopped);
    };

    match response.status() {
        StatusCode::PARTIAL_CONTENT => {
            let Some(range) = response_header(&response, "content-range")
                .as_deref()
                .and_then(parse_byte_range)
            else {
                return Err(DownloadError::InvalidRangeResponse);
            };
            if range.start != offset {
                return Err(DownloadError::InvalidRangeResponse);
            }
            if response
                .content_length()
                .is_some_and(|length| length != range.end - range.start + 1)
            {
                return Err(DownloadError::InvalidRangeResponse);
            }
            if meta.total.is_some_and(|known| known != range.total) {
                return open_fresh_response(client, url, partial_file, meta, metadata_path, control)
                    .await;
            }
            let response_etag = response_header(&response, "etag");
            let response_last_modified = response_header(&response, "last-modified");
            let validator_changed = meta
                .etag
                .as_deref()
                .zip(response_etag.as_deref())
                .is_some_and(|(known, received)| known != received)
                || meta
                    .last_modified
                    .as_deref()
                    .zip(response_last_modified.as_deref())
                    .is_some_and(|(known, received)| known != received);
            if validator_changed {
                return open_fresh_response(client, url, partial_file, meta, metadata_path, control)
                    .await;
            }
            meta.etag = response_etag.or_else(|| meta.etag.clone());
            meta.last_modified = response_last_modified.or_else(|| meta.last_modified.clone());
            meta.total = Some(range.total);
            write_partial_meta(metadata_path, meta)?;
            partial_file
                .seek(SeekFrom::Start(offset))
                .map_err(DownloadError::Io)?;
            Ok(OpenResult::Response {
                response: Some(response),
                offset,
                total_bytes: Some(range.total),
            })
        }
        StatusCode::OK => accept_fresh_response(response, partial_file, meta, metadata_path),
        StatusCode::RANGE_NOT_SATISFIABLE => {
            if let Some(total) = response_header(&response, "content-range")
                .as_deref()
                .and_then(parse_unsatisfied_range)
            {
                if total == offset && meta.total.is_none_or(|known| known == total) {
                    return Ok(OpenResult::AlreadyComplete { total_bytes: total });
                }
            }
            open_fresh_response(client, url, partial_file, meta, metadata_path, control).await
        }
        status if !status.is_success() => Err(DownloadError::HttpStatus(status)),
        _ => open_fresh_response(client, url, partial_file, meta, metadata_path, control).await,
    }
}

fn hash_open_file(file: &mut File, control: &DownloadControl) -> Result<Option<String>, DownloadError> {
    file.seek(SeekFrom::Start(0)).map_err(DownloadError::Io)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; BUFFER_SIZE];
    loop {
        if control.reason() != StopReason::Running {
            return Ok(None);
        }
        let bytes_read = file.read(&mut buffer).map_err(DownloadError::Io)?;
        if bytes_read == 0 {
            break;
        }
        hasher.update(&buffer[..bytes_read]);
    }
    Ok(Some(format_digest(&hasher.finalize())))
}

fn format_digest(digest: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut formatted = String::with_capacity(digest.len() * 2);
    for byte in digest {
        formatted.push(HEX[(byte >> 4) as usize] as char);
        formatted.push(HEX[(byte & 0x0f) as usize] as char);
    }
    formatted
}

#[cfg(test)]
fn write_test_partial(destination: &Path, url: &str, etag: &str, bytes: &[u8]) -> PathBuf {
    let partial_path = partial_download_path(destination).unwrap();
    let metadata_path = partial_metadata_path(&partial_path);
    fs::write(&partial_path, bytes).unwrap();
    write_partial_meta(
        &metadata_path,
        &PartialMeta {
            url: url.to_owned(),
            etag: Some(etag.to_owned()),
            last_modified: None,
            total: None,
        },
    )
    .unwrap();
    partial_path
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        io::{Read, Write},
        net::TcpListener,
        thread::{self, JoinHandle},
    };

    #[test]
    fn parses_http_and_https_urls_and_trims_whitespace() {
        assert_eq!(
            parse_download_url(" https://example.com/file.zip ")
                .unwrap()
                .scheme(),
            "https"
        );
        assert_eq!(
            parse_download_url("http://example.com/file.zip")
                .unwrap()
                .scheme(),
            "http"
        );
    }

    #[test]
    fn rejects_unsupported_schemes_and_embedded_credentials() {
        assert!(matches!(
            parse_download_url("ftp://example.com/file.zip"),
            Err(DownloadError::UnsupportedScheme)
        ));
        assert!(matches!(
            parse_download_url("https://user:secret@example.com/file.zip"),
            Err(DownloadError::CredentialsNotAllowed)
        ));
    }

    #[test]
    fn validates_sha256_case_and_length() {
        let checksum = "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD";
        assert_eq!(
            validate_sha256(checksum).unwrap(),
            checksum.to_ascii_lowercase()
        );
        assert!(matches!(
            validate_sha256("not-a-hash"),
            Err(DownloadError::InvalidChecksum)
        ));
    }

    #[test]
    fn suggests_a_sanitized_decoded_name_from_the_url_path_or_uses_a_fallback() {
        let file_url =
            parse_download_url("https://example.com/files/archive%20final.zip?token=hidden").unwrap();
        let root_url = parse_download_url("https://example.com/").unwrap();
        let reserved_url = parse_download_url("https://example.com/CON.txt").unwrap();
        let unsafe_url = parse_download_url("https://example.com/bad%3Aname%3F.bin").unwrap();
        assert_eq!(suggested_filename(&file_url), "archive final.zip");
        assert_eq!(suggested_filename(&root_url), "download");
        assert_eq!(suggested_filename(&reserved_url), "_CON.txt");
        assert_eq!(suggested_filename(&unsafe_url), "bad_name_.bin");
    }

    #[test]
    fn parses_strict_byte_ranges_and_rejects_malformed_values() {
        let range = parse_byte_range("bytes 5-10/11").unwrap();
        assert_eq!((range.start, range.end, range.total), (5, 10, 11));
        assert!(parse_byte_range("bytes 5-10/*").is_none());
        assert!(parse_byte_range("bytes 5-10/10").is_none());
        assert!(parse_byte_range("bytes 5-/11").is_none());
        assert_eq!(parse_unsatisfied_range("bytes */11"), Some(11));
        assert_eq!(parse_unsatisfied_range("bytes */"), None);
    }

    #[test]
    fn pause_never_overwrites_a_pending_cancel() {
        let control = DownloadControl::default();
        control.pause();
        control.cancel();
        control.pause();
        assert_eq!(control.reason(), StopReason::Cancel);
    }

    #[test]
    fn downloads_response_body_to_destination_and_reports_progress() {
        let (url, server) = serve_response("200 OK", &[], b"download data");
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        let mut progress = Vec::new();
        let control = DownloadControl::default();
        let limiter = BandwidthLimiter::new(0);

        let result =
            download_with_control(&url, &destination, None, &control, &limiter, |update| {
                progress.push(update)
            })
            .unwrap();
        server.join().unwrap();

        let DownloadOutcome::Completed(summary) = result else {
            panic!("download should have completed");
        };
        assert_eq!(fs::read(&destination).unwrap(), b"download data");
        assert_eq!(summary.downloaded_bytes, 13);
        assert_eq!(summary.total_bytes, Some(13));
        assert_eq!(progress.last().unwrap().downloaded_bytes, 13);
    }

    #[test]
    fn resumes_a_partial_file_when_the_server_honors_ranges_and_validator() {
        let (url, server) = serve_response_with_request_check(
            "206 Partial Content",
            &["Content-Range: bytes 5-10/11", "ETag: \"v1\""],
            b"second",
            |request| request.contains("range: bytes=5-"),
        );
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        let partial_path = write_test_partial(&destination, &url, "\"v1\"", b"first");

        let result = download_to(&url, &destination, |_| {}).unwrap();
        server.join().unwrap();

        assert_eq!(fs::read(&destination).unwrap(), b"firstsecond");
        assert_eq!(result.downloaded_bytes, 11);
        assert!(!partial_path.exists());
        assert!(!partial_metadata_path(&partial_path).exists());
    }

    #[test]
    fn restarts_instead_of_appending_when_ranges_are_ignored() {
        let (url, server) = serve_response("200 OK", &["ETag: \"v2\""], b"fresh complete file");
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        let _partial_path = write_test_partial(&destination, &url, "\"v1\"", b"old partial");

        download_to(&url, &destination, |_| {}).unwrap();
        server.join().unwrap();

        assert_eq!(fs::read(&destination).unwrap(), b"fresh complete file");
    }

    #[test]
    fn rejects_incomplete_range_responses_without_publishing() {
        let (url, server) = serve_response(
            "206 Partial Content",
            &["Content-Range: bytes 5-10/11", "ETag: \"v1\""],
            b"sec",
        );
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        write_test_partial(&destination, &url, "\"v1\"", b"first");

        let result = download_to(&url, &destination, |_| {});
        server.join().unwrap();

        assert!(matches!(
            result,
            Err(DownloadError::IncompleteResponse {
                downloaded: 8,
                expected: 11
            })
        ));
        assert!(!destination.exists());
    }

    #[test]
    fn rejects_malformed_content_range_without_publishing() {
        let (url, server) = serve_response(
            "206 Partial Content",
            &["Content-Range: bytes 5-/11", "ETag: \"v1\""],
            b"second",
        );
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        write_test_partial(&destination, &url, "\"v1\"", b"first");

        let result = download_to(&url, &destination, |_| {});
        server.join().unwrap();

        assert!(matches!(result, Err(DownloadError::InvalidRangeResponse)));
        assert!(!destination.exists());
    }

    #[test]
    fn refuses_to_reuse_a_partial_file_without_matching_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        let partial_path = partial_download_path(&destination).unwrap();
        fs::write(&partial_path, b"foreign data").unwrap();

        let result = download_to("http://127.0.0.1:1/file.bin", &destination, |_| {});

        assert!(matches!(result, Err(DownloadError::PartialConflict(_))));
        assert_eq!(fs::read(&partial_path).unwrap(), b"foreign data");
    }

    #[test]
    fn resumes_a_complete_partial_when_the_server_reports_416() {
        let (url, server) = serve_response("416 Range Not Satisfiable", &["Content-Range: bytes */11"], b"");
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        write_test_partial(&destination, &url, "\"v1\"", b"firstsecond");

        let result = download_to(&url, &destination, |_| {}).unwrap();
        server.join().unwrap();

        assert_eq!(fs::read(&destination).unwrap(), b"firstsecond");
        assert_eq!(result.downloaded_bytes, 11);
    }

    #[test]
    fn verifies_sha256_before_finalizing_the_destination() {
        let (url, server) = serve_response("200 OK", &[], b"abc");
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        let control = DownloadControl::default();
        let limiter = BandwidthLimiter::new(0);
        let checksum = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

        let result = download_with_control(
            &url,
            &destination,
            Some(checksum),
            &control,
            &limiter,
            |_| {},
        )
        .unwrap();
        server.join().unwrap();

        assert!(matches!(result, DownloadOutcome::Completed(_)));
        assert_eq!(fs::read(destination).unwrap(), b"abc");
    }

    #[test]
    fn rejects_checksum_mismatch_without_creating_the_destination() {
        let (url, server) = serve_response("200 OK", &[], b"abc");
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        let control = DownloadControl::default();
        let limiter = BandwidthLimiter::new(0);

        let result = download_with_control(
            &url,
            &destination,
            Some(&"0".repeat(64)),
            &control,
            &limiter,
            |_| {},
        );
        server.join().unwrap();

        assert!(matches!(
            result,
            Err(DownloadError::ChecksumMismatch { .. })
        ));
        assert!(!destination.exists());
        assert!(!partial_download_path(&destination).unwrap().exists());
    }

    #[test]
    fn rejects_http_errors_without_creating_a_destination() {
        let (url, server) = serve_response("404 Not Found", &[], b"missing");
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("missing.bin");

        let result = download_to(&url, &destination, |_| {});
        server.join().unwrap();

        assert!(matches!(
            result,
            Err(DownloadError::HttpStatus(StatusCode::NOT_FOUND))
        ));
        assert!(!destination.exists());
    }

    #[test]
    fn does_not_overwrite_an_existing_destination() {
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("existing.bin");
        fs::write(&destination, b"keep this").unwrap();

        let result = download_to("http://127.0.0.1:1/file.bin", &destination, |_| {});

        assert!(matches!(
            result,
            Err(DownloadError::DestinationAlreadyExists)
        ));
        assert_eq!(fs::read(destination).unwrap(), b"keep this");
    }

    fn serve_response(status: &str, headers: &[&str], body: &[u8]) -> (String, JoinHandle<()>) {
        serve_response_with_request_check(status, headers, body, |_| true)
    }

    fn serve_response_with_request_check(
        status: &str,
        headers: &[&str],
        body: &[u8],
        check_request: impl FnOnce(&str) -> bool + Send + 'static,
    ) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let mut response = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        for header in headers {
            response.push_str(header);
            response.push_str("\r\n");
        }
        response.push_str("\r\n");
        let mut response = response.into_bytes();
        response.extend_from_slice(body);

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = vec![0_u8; 4096];
            let bytes_read = stream.read(&mut request).unwrap();
            let request_text = String::from_utf8_lossy(&request[..bytes_read]).to_ascii_lowercase();
            assert!(
                check_request(&request_text),
                "unexpected request: {request_text}"
            );
            stream.write_all(&response).unwrap();
        });

        (format!("http://{address}/file.bin"), server)
    }
}
