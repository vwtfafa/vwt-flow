use crate::{
    BandwidthLimiter, DownloadControl, DownloadOutcome, DownloadProgress, download_with_control,
    parse_download_url, partial_download_path, validate_sha256,
};
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    collections::HashMap,
    error::Error,
    fmt, fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const DATABASE_VERSION: i64 = 2;
const MAX_CONCURRENT_DOWNLOADS: usize = 16;
const MAX_RETRIES: u32 = 10;
const MAX_PACKAGE_NAME_LENGTH: usize = 80;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadState {
    Queued,
    Downloading,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

impl DownloadState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Downloading => "downloading",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn parse(value: &str) -> rusqlite::Result<Self> {
        match value {
            "queued" => Ok(Self::Queued),
            "downloading" => Ok(Self::Downloading),
            "paused" => Ok(Self::Paused),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            _ => Err(rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unknown persisted download state: {value}"),
                )),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadEntry {
    pub id: i64,
    pub url: String,
    pub destination: PathBuf,
    pub state: DownloadState,
    pub progress: DownloadProgress,
    pub expected_sha256: Option<String>,
    pub retry_count: u32,
    pub error: Option<String>,
    pub package_id: Option<i64>,
    pub package_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadPackage {
    pub id: i64,
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueSettings {
    pub max_concurrent_downloads: usize,
    pub max_retries: u32,
    pub bandwidth_limit_bytes_per_second: u64,
}

impl Default for QueueSettings {
    fn default() -> Self {
        Self {
            max_concurrent_downloads: 3,
            max_retries: 3,
            bandwidth_limit_bytes_per_second: 0,
        }
    }
}

impl QueueSettings {
    pub fn validate(self) -> Result<Self, QueueError> {
        if !(1..=MAX_CONCURRENT_DOWNLOADS).contains(&self.max_concurrent_downloads) {
            return Err(QueueError::Invalid(format!(
                "Concurrent downloads must be between 1 and {MAX_CONCURRENT_DOWNLOADS}."
            )));
        }
        if self.max_retries > MAX_RETRIES {
            return Err(QueueError::Invalid(format!(
                "Retries must be between 0 and {MAX_RETRIES}."
            )));
        }
        if self.bandwidth_limit_bytes_per_second > i64::MAX as u64 {
            return Err(QueueError::Invalid(
                "The bandwidth limit is too large.".to_owned(),
            ));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone)]
pub enum QueueEvent {
    Snapshot {
        downloads: Vec<DownloadEntry>,
        packages: Vec<DownloadPackage>,
        settings: QueueSettings,
    },
    Error(String),
}

#[derive(Debug)]
pub enum QueueError {
    Database(rusqlite::Error),
    Io(io::Error),
    Invalid(String),
    Closed,
}

impl fmt::Display for QueueError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(error) => write!(formatter, "Queue database error: {error}"),
            Self::Io(error) => write!(formatter, "Queue file error: {error}"),
            Self::Invalid(message) => formatter.write_str(message),
            Self::Closed => formatter.write_str("The download queue is no longer available."),
        }
    }
}

impl Error for QueueError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Database(error) => Some(error),
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for QueueError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Database(error)
    }
}

impl From<io::Error> for QueueError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub struct DownloadQueue {
    command_sender: Sender<Command>,
    event_receiver: Receiver<QueueEvent>,
}

impl DownloadQueue {
    pub fn open(database_path: &Path) -> Result<Self, QueueError> {
        if let Some(parent) = database_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }

        let mut store = Store::open(database_path)?;
        let downloads = store.load_downloads()?;
        let packages = store.load_packages()?;
        let settings = store.load_settings()?;
        let (command_sender, command_receiver) = mpsc::channel();
        let (event_sender, event_receiver) = mpsc::channel();
        let manager = QueueManager::new(
            store,
            downloads,
            packages,
            settings,
            command_receiver,
            event_sender,
        );
        thread::Builder::new()
            .name("vwt-download-queue".to_owned())
            .spawn(move || manager.run())?;

        Ok(Self {
            command_sender,
            event_receiver,
        })
    }

    pub fn add(
        &self,
        url: &str,
        destination: &Path,
        expected_sha256: Option<&str>,
    ) -> Result<(), QueueError> {
        self.add_to_package(url, destination, expected_sha256, None)
    }

    pub fn add_to_package(
        &self,
        url: &str,
        destination: &Path,
        expected_sha256: Option<&str>,
        package_id: Option<i64>,
    ) -> Result<(), QueueError> {
        let url = parse_download_url(url)
            .map_err(|error| QueueError::Invalid(error.to_string()))?
            .to_string();
        partial_download_path(destination)
            .map_err(|error| QueueError::Invalid(error.to_string()))?;
        let checksum = expected_sha256
            .map(validate_sha256)
            .transpose()
            .map_err(|error| QueueError::Invalid(error.to_string()))?;
        if destination.try_exists()? {
            return Err(QueueError::Invalid(
                "The selected destination file already exists.".to_owned(),
            ));
        }
        self.send(Command::Add {
            url,
            destination: destination.to_owned(),
            expected_sha256: checksum,
            package_id,
        })
    }

    pub fn create_package(&self, name: &str) -> Result<(), QueueError> {
        let name = name.trim();
        if name.is_empty()
            || name.chars().count() > MAX_PACKAGE_NAME_LENGTH
            || name.chars().any(char::is_control)
        {
            return Err(QueueError::Invalid(format!(
                "Package names must contain 1-{MAX_PACKAGE_NAME_LENGTH} printable characters."
            )));
        }
        self.send(Command::CreatePackage(name.to_owned()))
    }

    pub fn pause(&self, id: i64) -> Result<(), QueueError> {
        self.send(Command::Pause(id))
    }

    pub fn resume(&self, id: i64) -> Result<(), QueueError> {
        self.send(Command::Resume(id))
    }

    pub fn cancel(&self, id: i64) -> Result<(), QueueError> {
        self.send(Command::Cancel(id))
    }

    pub fn retry(&self, id: i64) -> Result<(), QueueError> {
        self.send(Command::Retry(id))
    }

    pub fn remove(&self, id: i64) -> Result<(), QueueError> {
        self.send(Command::Remove(id))
    }

    pub fn update_settings(&self, settings: QueueSettings) -> Result<(), QueueError> {
        self.send(Command::UpdateSettings(settings.validate()?))
    }

    pub fn try_recv_event(&self) -> Result<QueueEvent, TryRecvError> {
        self.event_receiver.try_recv()
    }

    fn send(&self, command: Command) -> Result<(), QueueError> {
        self.command_sender
            .send(command)
            .map_err(|_| QueueError::Closed)
    }
}

impl Drop for DownloadQueue {
    fn drop(&mut self) {
        let _ = self.command_sender.send(Command::Shutdown);
    }
}

enum Command {
    Add {
        url: String,
        destination: PathBuf,
        expected_sha256: Option<String>,
        package_id: Option<i64>,
    },
    CreatePackage(String),
    Pause(i64),
    Resume(i64),
    Cancel(i64),
    Retry(i64),
    Remove(i64),
    UpdateSettings(QueueSettings),
    Shutdown,
}

enum WorkerEvent {
    Progress {
        id: i64,
        progress: DownloadProgress,
    },
    Finished {
        id: i64,
        result: Result<DownloadOutcome, (String, bool)>,
    },
}

struct ActiveWorker {
    control: DownloadControl,
    join_handle: JoinHandle<()>,
}

struct Store {
    connection: Connection,
}

impl Store {
    fn open(path: &Path) -> Result<Self, QueueError> {
        let mut connection = Connection::open(path)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version > DATABASE_VERSION {
            return Err(QueueError::Invalid(format!(
                "Queue database version {version} is newer than supported version {DATABASE_VERSION}."
            )));
        }
        connection.execute_batch(
            "
            PRAGMA foreign_keys = ON;
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS downloads (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT NOT NULL,
                destination TEXT NOT NULL UNIQUE,
                state TEXT NOT NULL,
                downloaded_bytes INTEGER NOT NULL DEFAULT 0 CHECK (downloaded_bytes >= 0),
                total_bytes INTEGER CHECK (total_bytes IS NULL OR total_bytes >= 0),
                speed_bytes_per_second INTEGER NOT NULL DEFAULT 0 CHECK (speed_bytes_per_second >= 0),
                eta_seconds INTEGER CHECK (eta_seconds IS NULL OR eta_seconds >= 0),
                expected_sha256 TEXT,
                retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
                error TEXT,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE IF NOT EXISTS queue_settings (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                max_concurrent_downloads INTEGER NOT NULL,
                max_retries INTEGER NOT NULL,
                bandwidth_limit_bytes_per_second INTEGER NOT NULL
            );
            ",
        )?;
        if version < 2 {
            let transaction = connection.transaction()?;
            transaction.execute_batch(
                "
                CREATE TABLE IF NOT EXISTS packages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL UNIQUE COLLATE NOCASE,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE downloads
                    ADD COLUMN package_id INTEGER REFERENCES packages(id);
                ",
            )?;
            transaction.pragma_update(None, "user_version", DATABASE_VERSION)?;
            transaction.commit()?;
        }

        Ok(Self { connection })
    }

    fn load_downloads(&mut self) -> Result<Vec<DownloadEntry>, QueueError> {
        self.connection.execute(
            "UPDATE downloads SET state = 'queued' WHERE state = 'downloading'",
            [],
        )?;
        let mut statement = self.connection.prepare(
            "SELECT d.id, d.url, d.destination, d.state, d.downloaded_bytes, d.total_bytes,
                    d.speed_bytes_per_second, d.eta_seconds, d.expected_sha256, d.retry_count,
                    d.error, d.package_id, p.name
             FROM downloads d LEFT JOIN packages p ON p.id = d.package_id
             ORDER BY d.id",
        )?;
        let rows = statement.query_map([], row_to_download)?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(QueueError::from)
    }

    fn load_packages(&self) -> Result<Vec<DownloadPackage>, QueueError> {
        let mut statement = self
            .connection
            .prepare("SELECT id, name FROM packages ORDER BY name COLLATE NOCASE")?;
        let rows = statement.query_map([], |row| {
            Ok(DownloadPackage {
                id: row.get(0)?,
                name: row.get(1)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(QueueError::from)
    }

    fn load_settings(&mut self) -> Result<QueueSettings, QueueError> {
        let persisted = self
            .connection
            .query_row(
                "SELECT max_concurrent_downloads, max_retries, bandwidth_limit_bytes_per_second
                 FROM queue_settings WHERE id = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?;
        let Some((concurrency, retries, bandwidth)) = persisted else {
            let defaults = QueueSettings::default();
            self.save_settings(defaults)?;
            return Ok(defaults);
        };
        let settings = QueueSettings {
            max_concurrent_downloads: usize::try_from(concurrency).map_err(|_| {
                QueueError::Invalid("Stored concurrent-download setting is invalid.".to_owned())
            })?,
            max_retries: u32::try_from(retries)
                .map_err(|_| QueueError::Invalid("Stored retry setting is invalid.".to_owned()))?,
            bandwidth_limit_bytes_per_second: u64::try_from(bandwidth).map_err(|_| {
                QueueError::Invalid("Stored bandwidth setting is invalid.".to_owned())
            })?,
        };
        settings.validate()
    }

    fn save_settings(&mut self, settings: QueueSettings) -> Result<(), QueueError> {
        self.connection.execute(
            "INSERT INTO queue_settings
                (id, max_concurrent_downloads, max_retries, bandwidth_limit_bytes_per_second)
             VALUES (1, ?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET
                max_concurrent_downloads = excluded.max_concurrent_downloads,
                max_retries = excluded.max_retries,
                bandwidth_limit_bytes_per_second = excluded.bandwidth_limit_bytes_per_second",
            params![
                settings.max_concurrent_downloads as i64,
                settings.max_retries as i64,
                settings.bandwidth_limit_bytes_per_second as i64
            ],
        )?;
        Ok(())
    }

    fn insert(
        &mut self,
        url: &str,
        destination: &Path,
        expected_sha256: Option<&str>,
        package_id: Option<i64>,
    ) -> Result<DownloadEntry, QueueError> {
        self.connection.execute(
            "INSERT INTO downloads (url, destination, state, expected_sha256, package_id)
             VALUES (?1, ?2, 'queued', ?3, ?4)",
            params![
                url,
                destination.to_string_lossy().as_ref(),
                expected_sha256,
                package_id
            ],
        )?;
        let id = self.connection.last_insert_rowid();
        self.get(id)
    }

    fn create_package(&mut self, name: &str) -> Result<DownloadPackage, QueueError> {
        self.connection
            .execute("INSERT INTO packages (name) VALUES (?1)", [name])?;
        Ok(DownloadPackage {
            id: self.connection.last_insert_rowid(),
            name: name.to_owned(),
        })
    }

    fn get(&self, id: i64) -> Result<DownloadEntry, QueueError> {
        self.connection
            .query_row(
                "SELECT d.id, d.url, d.destination, d.state, d.downloaded_bytes, d.total_bytes,
                        d.speed_bytes_per_second, d.eta_seconds, d.expected_sha256, d.retry_count,
                        d.error, d.package_id, p.name
                 FROM downloads d LEFT JOIN packages p ON p.id = d.package_id
                 WHERE d.id = ?1",
                [id],
                row_to_download,
            )
            .map_err(QueueError::from)
    }

    fn set_state(
        &mut self,
        id: i64,
        state: DownloadState,
        retry_count: u32,
        error: Option<&str>,
    ) -> Result<(), QueueError> {
        let changed = self.connection.execute(
            "UPDATE downloads SET state = ?1, retry_count = ?2, error = ?3 WHERE id = ?4",
            params![state.as_str(), retry_count as i64, error, id],
        )?;
        if changed == 0 {
            return Err(QueueError::Invalid(format!(
                "Download {id} no longer exists."
            )));
        }
        Ok(())
    }

    fn set_progress(&mut self, id: i64, progress: DownloadProgress) -> Result<(), QueueError> {
        self.connection.execute(
            "UPDATE downloads SET downloaded_bytes = ?1, total_bytes = ?2,
                 speed_bytes_per_second = ?3, eta_seconds = ?4 WHERE id = ?5",
            params![
                sqlite_integer(progress.downloaded_bytes),
                progress.total_bytes.map(sqlite_integer),
                sqlite_integer(progress.speed_bytes_per_second),
                progress.eta_seconds.map(sqlite_integer),
                id
            ],
        )?;
        Ok(())
    }

    fn delete(&mut self, id: i64) -> Result<(), QueueError> {
        let changed = self
            .connection
            .execute("DELETE FROM downloads WHERE id = ?1", [id])?;
        if changed == 0 {
            return Err(QueueError::Invalid(format!(
                "Download {id} no longer exists."
            )));
        }
        Ok(())
    }
}

fn sqlite_integer(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn row_to_download(row: &rusqlite::Row<'_>) -> rusqlite::Result<DownloadEntry> {
    let raw_state: String = row.get(3)?;
    let downloaded_bytes: i64 = row.get(4)?;
    let total_bytes: Option<i64> = row.get(5)?;
    let speed_bytes_per_second: i64 = row.get(6)?;
    let eta_seconds: Option<i64> = row.get(7)?;
    let retry_count: i64 = row.get(9)?;

    Ok(DownloadEntry {
        id: row.get(0)?,
        url: row.get(1)?,
        destination: PathBuf::from(row.get::<_, String>(2)?),
        state: DownloadState::parse(&raw_state)?,
        progress: DownloadProgress {
            downloaded_bytes: nonnegative_integer(downloaded_bytes, 4)?,
            total_bytes: total_bytes
                .map(|value| nonnegative_integer(value, 5))
                .transpose()?,
            speed_bytes_per_second: nonnegative_integer(speed_bytes_per_second, 6)?,
            eta_seconds: eta_seconds
                .map(|value| nonnegative_integer(value, 7))
                .transpose()?,
        },
        expected_sha256: row.get(8)?,
        retry_count: u32::try_from(retry_count).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                9,
                rusqlite::types::Type::Integer,
                Box::new(error),
            )
        })?,
        error: row.get(10)?,
        package_id: row.get(11)?,
        package_name: row.get(12)?,
    })
}

fn nonnegative_integer(value: i64, column: usize) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Integer,
            Box::new(error),
        )
    })
}

struct QueueManager {
    store: Store,
    downloads: Vec<DownloadEntry>,
    packages: Vec<DownloadPackage>,
    settings: QueueSettings,
    commands: Receiver<Command>,
    events: Sender<QueueEvent>,
    worker_events: Receiver<WorkerEvent>,
    worker_event_sender: Sender<WorkerEvent>,
    active: HashMap<i64, ActiveWorker>,
    retry_at: HashMap<i64, Instant>,
    progress_saved_at: HashMap<i64, Instant>,
    limiter: Arc<BandwidthLimiter>,
    shutting_down: bool,
    dirty: bool,
}

impl QueueManager {
    fn new(
        store: Store,
        downloads: Vec<DownloadEntry>,
        packages: Vec<DownloadPackage>,
        settings: QueueSettings,
        commands: Receiver<Command>,
        events: Sender<QueueEvent>,
    ) -> Self {
        let (worker_event_sender, worker_events) = mpsc::channel();
        Self {
            store,
            downloads,
            packages,
            settings,
            commands,
            events,
            worker_events,
            worker_event_sender,
            active: HashMap::new(),
            retry_at: HashMap::new(),
            progress_saved_at: HashMap::new(),
            limiter: Arc::new(BandwidthLimiter::new(
                settings.bandwidth_limit_bytes_per_second,
            )),
            shutting_down: false,
            dirty: true,
        }
    }

    fn run(mut self) {
        let mut last_snapshot = Instant::now() - Duration::from_secs(1);
        loop {
            match self.commands.recv_timeout(Duration::from_millis(100)) {
                Ok(command) => {
                    if let Err(error) = self.handle_command(command) {
                        self.publish_error(error.to_string());
                    }
                }
                Err(RecvTimeoutError::Disconnected) => self.begin_shutdown(),
                Err(RecvTimeoutError::Timeout) => {}
            }

            loop {
                match self.worker_events.try_recv() {
                    Ok(event) => {
                        if let Err(error) = self.handle_worker_event(event) {
                            self.publish_error(error.to_string());
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => break,
                }
            }

            if self.shutting_down {
                self.pause_workers();
            } else if let Err(error) = self.start_ready_downloads() {
                self.publish_error(error.to_string());
            }

            if self.dirty && last_snapshot.elapsed() >= Duration::from_millis(200) {
                if self.publish_snapshot().is_err() {
                    self.begin_shutdown();
                }
                last_snapshot = Instant::now();
            }

            if self.shutting_down && self.active.is_empty() {
                break;
            }
        }
    }

    fn handle_command(&mut self, command: Command) -> Result<(), QueueError> {
        match command {
            Command::Add {
                url,
                destination,
                expected_sha256,
                package_id,
            } => {
                let entry = self.store.insert(
                    &url,
                    &destination,
                    expected_sha256.as_deref(),
                    package_id,
                )?;
                self.downloads.push(entry);
                self.dirty = true;
            }
            Command::CreatePackage(name) => {
                let package = self.store.create_package(&name)?;
                self.packages.push(package);
                self.dirty = true;
            }
            Command::Pause(id) => {
                if let Some(worker) = self.active.get(&id) {
                    worker.control.pause();
                } else if self.state_of(id) == Some(DownloadState::Queued) {
                    self.change_inactive_state(id, DownloadState::Paused)?;
                }
            }
            Command::Resume(id) => {
                if self.state_of(id) == Some(DownloadState::Paused) {
                    self.retry_at.remove(&id);
                    self.change_inactive_state(id, DownloadState::Queued)?;
                }
            }
            Command::Cancel(id) => {
                if let Some(worker) = self.active.get(&id) {
                    worker.control.cancel();
                } else if matches!(
                    self.state_of(id),
                    Some(DownloadState::Queued | DownloadState::Paused | DownloadState::Failed)
                ) {
                    self.change_inactive_state(id, DownloadState::Cancelled)?;
                }
            }
            Command::Retry(id) => {
                if matches!(
                    self.state_of(id),
                    Some(DownloadState::Failed | DownloadState::Cancelled)
                ) {
                    self.retry_at.remove(&id);
                    self.change_state(id, DownloadState::Queued, 0, None)?;
                }
            }
            Command::Remove(id) => self.remove_download(id)?,
            Command::UpdateSettings(settings) => {
                self.settings = settings.validate()?;
                self.store.save_settings(self.settings)?;
                self.limiter
                    .set_limit(self.settings.bandwidth_limit_bytes_per_second);
                self.dirty = true;
            }
            Command::Shutdown => self.begin_shutdown(),
        }
        Ok(())
    }

    fn handle_worker_event(&mut self, event: WorkerEvent) -> Result<(), QueueError> {
        match event {
            WorkerEvent::Progress { id, progress } => {
                let Some(entry) = self.downloads.iter_mut().find(|entry| entry.id == id) else {
                    return Ok(());
                };
                entry.progress = progress;
                let persist_at = self
                    .progress_saved_at
                    .entry(id)
                    .or_insert_with(Instant::now);
                if persist_at.elapsed() >= Duration::from_secs(1) {
                    self.store.set_progress(id, progress)?;
                    *persist_at = Instant::now();
                }
                self.dirty = true;
            }
            WorkerEvent::Finished { id, result } => {
                if let Some(worker) = self.active.remove(&id) {
                    worker.join_handle.join().map_err(|_| {
                        QueueError::Invalid(format!("Download worker {id} panicked."))
                    })?;
                }
                self.progress_saved_at.remove(&id);
                match result {
                    Ok(DownloadOutcome::Completed(summary)) => {
                        if let Some(entry) = self.downloads.iter_mut().find(|entry| entry.id == id)
                        {
                            entry.progress.downloaded_bytes = summary.downloaded_bytes;
                            entry.progress.total_bytes = summary.total_bytes;
                            entry.state = DownloadState::Completed;
                            entry.error = summary.cleanup_warning;
                            self.store.set_progress(id, entry.progress)?;
                            self.store.set_state(
                                id,
                                entry.state,
                                entry.retry_count,
                                entry.error.as_deref(),
                            )?;
                        }
                    }
                    Ok(DownloadOutcome::Paused) => {
                        let state = if self.shutting_down {
                            DownloadState::Queued
                        } else {
                            DownloadState::Paused
                        };
                        self.change_state(id, state, self.retry_count(id), None)?;
                    }
                    Ok(DownloadOutcome::Cancelled) => {
                        self.change_state(
                            id,
                            DownloadState::Cancelled,
                            self.retry_count(id),
                            None,
                        )?;
                    }
                    Err((message, retryable)) => {
                        let retry_count = self.retry_count(id);
                        if retryable && retry_count < self.settings.max_retries {
                            let next_retry = retry_count + 1;
                            let delay_seconds = 2_u64.pow(next_retry.min(5));
                            let retry_message = format!(
                                "{message} Retrying ({next_retry}/{}) in {delay_seconds}s.",
                                self.settings.max_retries
                            );
                            self.change_state(
                                id,
                                DownloadState::Queued,
                                next_retry,
                                Some(&retry_message),
                            )?;
                            self.retry_at
                                .insert(id, Instant::now() + Duration::from_secs(delay_seconds));
                        } else {
                            self.change_state(
                                id,
                                DownloadState::Failed,
                                retry_count,
                                Some(&message),
                            )?;
                        }
                    }
                }
                self.dirty = true;
            }
        }
        Ok(())
    }

    fn start_ready_downloads(&mut self) -> Result<(), QueueError> {
        while self.active.len() < self.settings.max_concurrent_downloads {
            let now = Instant::now();
            let next = self.downloads.iter().find(|entry| {
                entry.state == DownloadState::Queued
                    && self
                        .retry_at
                        .get(&entry.id)
                        .is_none_or(|retry_at| *retry_at <= now)
            });
            let Some(entry) = next.cloned() else {
                break;
            };
            self.retry_at.remove(&entry.id);
            self.change_state(
                entry.id,
                DownloadState::Downloading,
                entry.retry_count,
                entry.error.as_deref(),
            )?;

            let control = DownloadControl::default();
            let worker_control = control.clone();
            let worker_events = self.worker_event_sender.clone();
            let limiter = Arc::clone(&self.limiter);
            let id = entry.id;
            let retry_count = entry.retry_count;
            let url = entry.url;
            let destination = entry.destination;
            let expected_sha256 = entry.expected_sha256;
            let worker = thread::Builder::new()
                .name(format!("vwt-download-{id}"))
                .spawn(move || {
                    let result = download_with_control(
                        &url,
                        &destination,
                        expected_sha256.as_deref(),
                        &worker_control,
                        &limiter,
                        |progress| {
                            let _ = worker_events.send(WorkerEvent::Progress { id, progress });
                        },
                    )
                    .map_err(|error| {
                        let retryable = error.is_retryable();
                        (error.to_string(), retryable)
                    });
                    let _ = worker_events.send(WorkerEvent::Finished { id, result });
                });
            match worker {
                Ok(join_handle) => {
                    self.active.insert(
                        id,
                        ActiveWorker {
                            control,
                            join_handle,
                        },
                    );
                }
                Err(error) => {
                    self.change_state(
                        id,
                        DownloadState::Failed,
                        retry_count,
                        Some(&error.to_string()),
                    )?;
                }
            }
        }
        Ok(())
    }

    fn change_inactive_state(&mut self, id: i64, state: DownloadState) -> Result<(), QueueError> {
        let retry_count = self.retry_count(id);
        self.change_state(id, state, retry_count, None)
    }

    fn change_state(
        &mut self,
        id: i64,
        state: DownloadState,
        retry_count: u32,
        error: Option<&str>,
    ) -> Result<(), QueueError> {
        self.store.set_state(id, state, retry_count, error)?;
        let Some(entry) = self.downloads.iter_mut().find(|entry| entry.id == id) else {
            return Err(QueueError::Invalid(format!(
                "Download {id} no longer exists."
            )));
        };
        entry.state = state;
        entry.retry_count = retry_count;
        entry.error = error.map(str::to_owned);
        self.dirty = true;
        Ok(())
    }

    fn state_of(&self, id: i64) -> Option<DownloadState> {
        self.downloads
            .iter()
            .find(|entry| entry.id == id)
            .map(|entry| entry.state)
    }

    fn retry_count(&self, id: i64) -> u32 {
        self.downloads
            .iter()
            .find(|entry| entry.id == id)
            .map_or(0, |entry| entry.retry_count)
    }

    fn remove_download(&mut self, id: i64) -> Result<(), QueueError> {
        if self.active.contains_key(&id) {
            return Err(QueueError::Invalid(
                "Pause or cancel the download before removing it.".to_owned(),
            ));
        }
        let Some(entry) = self.downloads.iter().find(|entry| entry.id == id) else {
            return Err(QueueError::Invalid(format!(
                "Download {id} no longer exists."
            )));
        };
        let partial_path = partial_download_path(&entry.destination)
            .map_err(|error| QueueError::Invalid(error.to_string()))?;
        match fs::remove_file(&partial_path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(QueueError::Io(error)),
        }
        self.store.delete(id)?;
        self.downloads.retain(|entry| entry.id != id);
        self.retry_at.remove(&id);
        self.dirty = true;
        Ok(())
    }

    fn begin_shutdown(&mut self) {
        self.shutting_down = true;
        self.pause_workers();
    }

    fn pause_workers(&self) {
        for worker in self.active.values() {
            worker.control.pause();
        }
    }

    fn publish_snapshot(&mut self) -> Result<(), ()> {
        self.events
            .send(QueueEvent::Snapshot {
                downloads: self.downloads.clone(),
                packages: self.packages.clone(),
                settings: self.settings,
            })
            .map_err(|_| ())?;
        self.dirty = false;
        Ok(())
    }

    fn publish_error(&mut self, error: String) {
        if self.events.send(QueueEvent::Error(error)).is_err() {
            self.begin_shutdown();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
    };

    #[test]
    fn persists_settings_and_downloads_across_reopening() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("queue.sqlite3");
        let mut store = Store::open(&database_path).unwrap();
        let settings = QueueSettings {
            max_concurrent_downloads: 4,
            max_retries: 5,
            bandwidth_limit_bytes_per_second: 512_000,
        };
        store.save_settings(settings).unwrap();
        store
            .insert(
                "https://example.com/archive.zip",
                Path::new("archive.zip"),
                None,
                None,
            )
            .unwrap();
        drop(store);

        let mut reopened = Store::open(&database_path).unwrap();
        assert_eq!(reopened.load_settings().unwrap(), settings);
        let downloads = reopened.load_downloads().unwrap();
        assert_eq!(downloads.len(), 1);
        assert_eq!(downloads[0].state, DownloadState::Queued);
        assert_eq!(downloads[0].url, "https://example.com/archive.zip");
    }

    #[test]
    fn interrupted_downloads_are_queued_after_restart() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("queue.sqlite3");
        let mut store = Store::open(&database_path).unwrap();
        let entry = store
            .insert(
                "https://example.com/file.bin",
                Path::new("file.bin"),
                None,
                None,
            )
            .unwrap();
        store
            .set_state(entry.id, DownloadState::Downloading, 0, None)
            .unwrap();
        drop(store);

        let mut reopened = Store::open(&database_path).unwrap();
        let downloads = reopened.load_downloads().unwrap();

        assert_eq!(downloads[0].state, DownloadState::Queued);
    }

    #[test]
    fn persists_named_packages_and_download_membership() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("queue.sqlite3");
        let mut store = Store::open(&database_path).unwrap();
        let package = store.create_package("Course files").unwrap();
        store
            .insert(
                "https://example.com/lecture.pdf",
                Path::new("lecture.pdf"),
                None,
                Some(package.id),
            )
            .unwrap();
        drop(store);

        let mut reopened = Store::open(&database_path).unwrap();
        let packages = reopened.load_packages().unwrap();
        let downloads = reopened.load_downloads().unwrap();

        assert_eq!(packages, vec![package]);
        assert_eq!(downloads[0].package_id, Some(packages[0].id));
        assert_eq!(downloads[0].package_name.as_deref(), Some("Course files"));
    }

    #[test]
    fn migrates_existing_v1_queue_databases() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("queue.sqlite3");
        let connection = Connection::open(&database_path).unwrap();
        connection
            .execute_batch(
                "
                CREATE TABLE downloads (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT NOT NULL,
                    destination TEXT NOT NULL UNIQUE,
                    state TEXT NOT NULL,
                    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
                    total_bytes INTEGER,
                    speed_bytes_per_second INTEGER NOT NULL DEFAULT 0,
                    eta_seconds INTEGER,
                    expected_sha256 TEXT,
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    error TEXT,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                INSERT INTO downloads (url, destination, state)
                    VALUES ('https://example.com/old.bin', 'old.bin', 'queued');
                PRAGMA user_version = 1;
                ",
            )
            .unwrap();
        drop(connection);

        let mut migrated = Store::open(&database_path).unwrap();
        let downloads = migrated.load_downloads().unwrap();
        let version: i64 = migrated
            .connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();

        assert_eq!(version, DATABASE_VERSION);
        assert_eq!(downloads.len(), 1);
        assert_eq!(downloads[0].package_id, None);
        assert_eq!(downloads[0].url, "https://example.com/old.bin");
    }

    #[test]
    fn validates_queue_settings() {
        assert!(
            QueueSettings {
                max_concurrent_downloads: 0,
                ..QueueSettings::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            QueueSettings {
                max_concurrent_downloads: MAX_CONCURRENT_DOWNLOADS + 1,
                ..QueueSettings::default()
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn queue_downloads_a_file_and_persists_its_completed_state() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let body = b"queued download";
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buffer = [0; 512];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let bytes_read = stream.read(&mut buffer).unwrap();
                assert_ne!(bytes_read, 0, "client closed before sending HTTP headers");
                request.extend_from_slice(&buffer[..bytes_read]);
            }
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .unwrap();
            stream.write_all(body).unwrap();
        });

        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("queue.sqlite3");
        let destination = directory.path().join("download.bin");
        let queue = DownloadQueue::open(&database_path).unwrap();
        queue
            .add(&format!("http://{address}/file.bin"), &destination, None)
            .unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        let completed = loop {
            assert!(Instant::now() < deadline, "download did not complete");
            match queue.try_recv_event() {
                Ok(QueueEvent::Snapshot { downloads, .. }) => {
                    if let Some(entry) = downloads
                        .into_iter()
                        .find(|entry| entry.destination == destination)
                    {
                        if entry.state == DownloadState::Completed {
                            break entry;
                        }
                        assert_ne!(
                            entry.state,
                            DownloadState::Failed,
                            "download failed: {:?}",
                            entry.error
                        );
                    }
                }
                Ok(QueueEvent::Error(error)) => panic!("queue error: {error}"),
                Err(TryRecvError::Disconnected) => panic!("queue stopped unexpectedly"),
                Err(TryRecvError::Empty) => thread::sleep(Duration::from_millis(10)),
            }
        };
        assert_eq!(completed.progress.downloaded_bytes, body.len() as u64);
        assert_eq!(fs::read(&destination).unwrap(), body);
        drop(queue);
        server.join().unwrap();

        let mut store = Store::open(&database_path).unwrap();
        let downloads = store.load_downloads().unwrap();
        assert_eq!(downloads.len(), 1);
        assert_eq!(downloads[0].state, DownloadState::Completed);
        assert_eq!(downloads[0].progress.downloaded_bytes, body.len() as u64);
    }
}
