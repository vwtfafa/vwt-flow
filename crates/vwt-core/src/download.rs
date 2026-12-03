use reqwest::{Client, StatusCode, Url, header};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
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
const STOP_RUNNING: u8 = 0;
const STOP_PAUSE: u8 = 1;
const STOP_CANCEL: u8 = 2;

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
    pub fn pause(&self) {
        self.0.store(STOP_PAUSE, Ordering::Release);
    }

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

    fn wait_for(&self, bytes: usize, control: &DownloadControl) {
        let rate = self.bytes_per_second.load(Ordering::Acquire);
        if rate == 0 {
            return;
        }

        let duration = Duration::from_secs_f64(bytes as f64 / rate as f64);
        let mut next_available_at = self
            .next_available_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        let start = (*next_available_at).max(now);
        *next_available_at = start + duration;
        drop(next_available_at);

        let deadline = start + duration;
        while Instant::now() < deadline {
            if control.reason() != StopReason::Running {
                return;
            }
            let now = Instant::now();
            if now < deadline {
                thread::sleep((deadline - now).min(READ_TIMEOUT));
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
    InvalidChecksum,
    ChecksumMismatch { expected: String, actual: String },
    Request(reqwest::Error),
    NetworkTimeout,
    HttpStatus(StatusCode),
    InvalidRangeResponse,
    Io(io::Error),
    Finalize(io::Error),
    Runtime(io::Error),
}

impl DownloadError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Request(_) => true,
            Self::NetworkTimeout => true,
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
                formatter.write_str("Choose a destination file, not a folder.")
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
    url.path_segments()
        .and_then(|mut segments| segments.next_back())
        .filter(|name| !name.is_empty())
        .unwrap_or("download")
        .to_owned()
}

pub fn partial_download_path(destination: &Path) -> Result<PathBuf, DownloadError> {
    let Some(file_name) = destination.file_name() else {
        return Err(DownloadError::InvalidDestination);
    };
    let mut partial_name = file_name.to_os_string();
    partial_name.push(".vwt-part");
    Ok(destination.with_file_name(partial_name))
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
    let partial_path = partial_download_path(destination)?;

    if control.reason() != StopReason::Running {
        return Ok(outcome_for_stop(control.reason()));
    }

    if destination.try_exists().map_err(DownloadError::Io)? {
        return Err(DownloadError::DestinationAlreadyExists);
    }

    let client = Client::builder()
        .connect_timeout(REQUEST_TIMEOUT)
        .redirect(reqwest::redirect::Policy::limited(10))
        .build()
        .map_err(|error| DownloadError::Request(error.without_url()))?;

    let mut partial_file = open_partial_file(&partial_path)?;
    let offset = partial_file.metadata().map_err(DownloadError::Io)?.len();
    let Some((mut response, offset, total_bytes)) =
        open_response(&client, &url, &mut partial_file, offset, control).await?
    else {
        return Ok(outcome_for_stop(control.reason()));
    };
    if control.reason() != StopReason::Running {
        return Ok(outcome_for_stop(control.reason()));
    }

    partial_file
        .seek(SeekFrom::Start(offset))
        .map_err(DownloadError::Io)?;
    let mut downloaded_bytes = offset;
    let mut interval_start = Instant::now();
    let mut interval_bytes = 0_u64;
    let mut last_speed = 0_u64;
    let mut last_activity = Instant::now();

    loop {
        match control.reason() {
            StopReason::Pause => return Ok(DownloadOutcome::Paused),
            StopReason::Cancel => return Ok(DownloadOutcome::Cancelled),
            StopReason::Running => {}
        }

        let chunk = match tokio::time::timeout(READ_TIMEOUT, response.chunk()).await {
            Err(_) => match control.reason() {
                StopReason::Pause => return Ok(DownloadOutcome::Paused),
                StopReason::Cancel => return Ok(DownloadOutcome::Cancelled),
                StopReason::Running if last_activity.elapsed() >= READ_STALL_TIMEOUT => {
                    return Err(DownloadError::NetworkTimeout);
                }
                StopReason::Running => continue,
            },
            Ok(Err(error)) => return Err(DownloadError::Request(error.without_url())),
            Ok(Ok(None)) => break,
            Ok(Ok(Some(chunk))) => chunk,
        };
        last_activity = Instant::now();
        let bytes_read = chunk.len();

        partial_file.write_all(&chunk).map_err(DownloadError::Io)?;
        downloaded_bytes = downloaded_bytes.saturating_add(bytes_read as u64);
        interval_bytes = interval_bytes.saturating_add(bytes_read as u64);
        limiter.wait_for(bytes_read, control);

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
    drop(partial_file);

    if let Some(expected_sha256) = expected_sha256 {
        let actual_sha256 = hash_file(&partial_path)?;
        if actual_sha256 != expected_sha256 {
            return Err(DownloadError::ChecksumMismatch {
                expected: expected_sha256,
                actual: actual_sha256,
            });
        }
    }

    if destination.try_exists().map_err(DownloadError::Io)? {
        return Err(DownloadError::DestinationAlreadyExists);
    }
    fs::hard_link(&partial_path, destination).map_err(DownloadError::Finalize)?;
    let cleanup_warning = fs::remove_file(&partial_path)
        .err()
        .map(|error| format!("The partial file could not be removed: {error}"));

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

async fn open_response(
    client: &Client,
    url: &Url,
    partial_file: &mut File,
    offset: u64,
    control: &DownloadControl,
) -> Result<Option<(reqwest::Response, u64, Option<u64>)>, DownloadError> {
    let mut request = client.get(url.clone());
    if offset > 0 {
        request = request.header(header::RANGE, format!("bytes={offset}-"));
    }
    let Some(response) = send_request(request, control).await? else {
        return Ok(None);
    };

    if offset > 0 {
        if response.status() == StatusCode::PARTIAL_CONTENT {
            if let Some((range_start, total)) = parse_content_range(&response)
                && range_start == offset
            {
                let total = total.or_else(|| {
                    response
                        .content_length()
                        .map(|remaining| offset.saturating_add(remaining))
                });
                return Ok(Some((response, offset, total)));
            }
        } else if response.status() == StatusCode::OK {
            partial_file.set_len(0).map_err(DownloadError::Io)?;
            let total = response.content_length();
            return Ok(Some((response, 0, total)));
        } else if response.status() != StatusCode::RANGE_NOT_SATISFIABLE
            && !response.status().is_success()
        {
            return Err(DownloadError::HttpStatus(response.status()));
        }

        partial_file.set_len(0).map_err(DownloadError::Io)?;
        let Some(response) = send_request(client.get(url.clone()), control).await? else {
            return Ok(None);
        };
        if !response.status().is_success() {
            return Err(DownloadError::HttpStatus(response.status()));
        }
        let total = response.content_length();
        return Ok(Some((response, 0, total)));
    }

    if !response.status().is_success() {
        return Err(DownloadError::HttpStatus(response.status()));
    }
    let total = if response.status() == StatusCode::PARTIAL_CONTENT {
        let Some((range_start, total)) = parse_content_range(&response) else {
            return Err(DownloadError::InvalidRangeResponse);
        };
        if range_start != 0 {
            return Err(DownloadError::InvalidRangeResponse);
        }
        total
    } else {
        response.content_length()
    };
    Ok(Some((response, 0, total)))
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

fn parse_content_range(response: &reqwest::Response) -> Option<(u64, Option<u64>)> {
    let value = response
        .headers()
        .get(header::CONTENT_RANGE)?
        .to_str()
        .ok()?;
    let range = value.strip_prefix("bytes ")?;
    let (range, total) = range.split_once('/')?;
    let (start, _) = range.split_once('-')?;
    Some((start.parse().ok()?, total.parse().ok()))
}

fn hash_file(path: &Path) -> Result<String, DownloadError> {
    let mut file = File::open(path).map_err(DownloadError::Io)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; BUFFER_SIZE];
    loop {
        let bytes_read = file.read(&mut buffer).map_err(DownloadError::Io)?;
        if bytes_read == 0 {
            break;
        }
        hasher.update(&buffer[..bytes_read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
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
    fn suggests_a_name_from_the_url_path_or_uses_a_fallback() {
        let file_url =
            parse_download_url("https://example.com/files/archive.zip?token=hidden").unwrap();
        let root_url = parse_download_url("https://example.com/").unwrap();
        assert_eq!(suggested_filename(&file_url), "archive.zip");
        assert_eq!(suggested_filename(&root_url), "download");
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
    fn resumes_a_partial_file_when_the_server_honors_ranges() {
        let (url, server) = serve_response(
            "206 Partial Content",
            &["Content-Range: bytes 5-10/11"],
            b"second",
        );
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        let partial_path = partial_download_path(&destination).unwrap();
        fs::write(&partial_path, b"first").unwrap();

        let result = download_to(&url, &destination, |_| {}).unwrap();
        server.join().unwrap();

        assert_eq!(fs::read(&destination).unwrap(), b"firstsecond");
        assert_eq!(result.downloaded_bytes, 11);
        assert!(!partial_path.exists());
    }

    #[test]
    fn restarts_instead_of_appending_when_ranges_are_ignored() {
        let (url, server) = serve_response("200 OK", &[], b"fresh complete file");
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        let partial_path = partial_download_path(&destination).unwrap();
        fs::write(&partial_path, b"old partial").unwrap();

        download_to(&url, &destination, |_| {}).unwrap();
        server.join().unwrap();

        assert_eq!(fs::read(&destination).unwrap(), b"fresh complete file");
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
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).unwrap();
            stream.write_all(&response).unwrap();
        });

        (format!("http://{address}/file.bin"), server)
    }
}
