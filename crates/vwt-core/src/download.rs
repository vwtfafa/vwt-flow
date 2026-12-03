use reqwest::{StatusCode, Url, blocking::Client};
use std::{
    error::Error,
    fmt,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const BUFFER_SIZE: usize = 64 * 1024;
const PROGRESS_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownloadProgress {
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadSummary {
    pub destination: PathBuf,
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
}

#[derive(Debug)]
pub enum DownloadError {
    InvalidUrl(String),
    UnsupportedScheme,
    CredentialsNotAllowed,
    InvalidDestination,
    DestinationAlreadyExists,
    Request(reqwest::Error),
    ResponseRead(io::Error),
    HttpStatus(StatusCode),
    Io(io::Error),
    Persist(tempfile::PersistError),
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
            Self::Request(error) => write!(formatter, "The download request failed: {error}"),
            Self::ResponseRead(error) => {
                write!(formatter, "Could not read the server response: {error}")
            }
            Self::HttpStatus(status) => {
                write!(formatter, "The server returned HTTP status {status}.")
            }
            Self::Io(error) => write!(formatter, "A local file operation failed: {error}"),
            Self::Persist(error) => {
                write!(formatter, "Could not safely finalize the downloaded file: {error}")
            }
        }
    }
}

impl Error for DownloadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Request(error) => Some(error),
            Self::ResponseRead(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::Persist(error) => Some(error),
            _ => None,
        }
    }
}

pub fn parse_download_url(input: &str) -> Result<Url, DownloadError> {
    let url = Url::parse(input.trim())
        .map_err(|error| DownloadError::InvalidUrl(error.to_string()))?;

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

pub fn suggested_filename(url: &Url) -> String {
    url.path_segments()
        .and_then(|mut segments| segments.next_back())
        .filter(|name| !name.is_empty())
        .unwrap_or("download")
        .to_owned()
}

pub fn download_to(
    input: &str,
    destination: &Path,
    mut on_progress: impl FnMut(DownloadProgress),
) -> Result<DownloadSummary, DownloadError> {
    let url = parse_download_url(input)?;
    let Some(_) = destination.file_name() else {
        return Err(DownloadError::InvalidDestination);
    };

    if destination.try_exists().map_err(DownloadError::Io)? {
        return Err(DownloadError::DestinationAlreadyExists);
    }

    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut temporary_file = tempfile::NamedTempFile::new_in(parent).map_err(DownloadError::Io)?;
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::limited(10))
        .build()
        .map_err(|error| DownloadError::Request(error.without_url()))?;
    let mut response = client
        .get(url)
        .send()
        .map_err(|error| DownloadError::Request(error.without_url()))?;

    if !response.status().is_success() {
        return Err(DownloadError::HttpStatus(response.status()));
    }

    let total_bytes = response.content_length();
    let mut downloaded_bytes = 0_u64;
    let mut buffer = [0_u8; BUFFER_SIZE];
    let mut last_progress = Instant::now();

    loop {
        let bytes_read = response
            .read(&mut buffer)
            .map_err(DownloadError::ResponseRead)?;
        if bytes_read == 0 {
            break;
        }

        temporary_file
            .write_all(&buffer[..bytes_read])
            .map_err(DownloadError::Io)?;
        downloaded_bytes += bytes_read as u64;

        if last_progress.elapsed() >= PROGRESS_INTERVAL {
            on_progress(DownloadProgress {
                downloaded_bytes,
                total_bytes,
            });
            last_progress = Instant::now();
        }
    }

    temporary_file.flush().map_err(DownloadError::Io)?;
    temporary_file
        .as_file()
        .sync_all()
        .map_err(DownloadError::Io)?;
    temporary_file
        .persist_noclobber(destination)
        .map_err(DownloadError::Persist)?;

    let summary = DownloadSummary {
        destination: destination.to_owned(),
        downloaded_bytes,
        total_bytes,
    };
    on_progress(DownloadProgress {
        downloaded_bytes,
        total_bytes,
    });

    Ok(summary)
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
            parse_download_url(" https://example.com/file.zip ").unwrap().scheme(),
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
    fn suggests_a_name_from_the_url_path_or_uses_a_fallback() {
        let file_url = parse_download_url("https://example.com/files/archive.zip?token=hidden")
            .unwrap();
        let root_url = parse_download_url("https://example.com/").unwrap();

        assert_eq!(suggested_filename(&file_url), "archive.zip");
        assert_eq!(suggested_filename(&root_url), "download");
    }

    #[test]
    fn downloads_response_body_to_destination_and_reports_progress() {
        let (url, server) = serve_response("200 OK", b"download data");
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("file.bin");
        let mut progress = Vec::new();

        let result = download_to(&url, &destination, |update| progress.push(update)).unwrap();
        server.join().unwrap();

        assert_eq!(fs::read(&destination).unwrap(), b"download data");
        assert_eq!(result.downloaded_bytes, 13);
        assert_eq!(result.total_bytes, Some(13));
        assert_eq!(
            progress.last(),
            Some(&DownloadProgress {
                downloaded_bytes: 13,
                total_bytes: Some(13),
            })
        );
    }

    #[test]
    fn rejects_http_errors_without_creating_a_destination() {
        let (url, server) = serve_response("404 Not Found", b"missing");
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

    fn serve_response(status: &str, body: &[u8]) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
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
