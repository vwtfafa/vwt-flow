#![forbid(unsafe_code)]

//! Isolated adapter for BitTorrent transfers.
//!
//! The caller must provide and keep alive a Tokio runtime for the lifetime of
//! the engine, and must not invoke these async operations on a UI thread.
//! `TorrentWorker` owns a dedicated runtime for synchronous callers and
//! delivers nonblocking request results and periodic snapshots.
//! Opening an engine starts outbound torrent networking. DHT and tracker
//! communication are enabled by default, while the inbound peer listener and
//! local service discovery are disabled. Connected peers may still receive
//! uploaded data while a torrent is active.

mod worker;

pub use worker::{TorrentRequest, TorrentResponse, TorrentWorker, TorrentWorkerEvent};

use std::{collections::HashSet, fmt::Write as _, num::NonZeroU32, path::PathBuf, sync::Arc};

use anyhow::Result;
use librqbit::{
    AddTorrent, AddTorrentOptions, DhtSessionConfig, ManagedTorrent, Session, SessionOptions,
    TorrentStatsState, api::TorrentIdOrHash, limits::LimitsConfig,
};
use thiserror::Error;
use url::Url;

#[derive(Debug, Error)]
pub enum TorrentError {
    #[error("invalid or unsupported magnet link; a BitTorrent v1 BTIH hash is required")]
    InvalidMagnet,
    #[error("torrent {0:?} was not found")]
    NotFound(TorrentId),
    #[error("torrent metadata is not available yet")]
    MetadataUnavailable,
    #[error("torrent identifier cannot be represented on this platform")]
    InvalidTorrentId,
    #[error("torrent engine did not return a managed torrent")]
    MissingManagedTorrent,
    #[error("torrent engine requires an active Tokio runtime")]
    RuntimeUnavailable,
    #[error("torrent worker is no longer available")]
    WorkerUnavailable,
    #[error("torrent engine operation failed")]
    Engine(#[from] anyhow::Error),
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct TorrentId(u64);

impl TorrentId {
    pub fn get(self) -> u64 {
        self.0
    }

    fn from_engine_id(id: usize) -> Result<Self, TorrentError> {
        u64::try_from(id)
            .map(Self)
            .map_err(|_| TorrentError::InvalidTorrentId)
    }

    fn to_engine_id(self) -> Result<usize, TorrentError> {
        usize::try_from(self.0).map_err(|_| TorrentError::InvalidTorrentId)
    }
}

#[derive(Clone, Debug)]
pub enum TorrentSource {
    Magnet(String),
    TorrentFile(PathBuf),
}

#[derive(Clone, Debug)]
pub struct TorrentSettings {
    pub download_directory: PathBuf,
    pub dht_enabled: bool,
    pub trackers_enabled: bool,
    pub download_limit_bytes_per_second: Option<NonZeroU32>,
    pub upload_limit_bytes_per_second: Option<NonZeroU32>,
}

impl TorrentSettings {
    pub fn new(download_directory: PathBuf) -> Self {
        Self {
            download_directory,
            dht_enabled: true,
            trackers_enabled: true,
            download_limit_bytes_per_second: None,
            upload_limit_bytes_per_second: None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct AddTorrentSettings {
    pub paused: bool,
    pub selected_files: Option<Vec<usize>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TorrentState {
    Initializing,
    Downloading,
    Seeding,
    Paused,
    Error,
}

#[derive(Clone, Debug)]
pub struct TorrentSnapshot {
    pub id: TorrentId,
    pub name: Option<String>,
    pub info_hash: String,
    pub state: TorrentState,
    pub downloaded_bytes: u64,
    pub uploaded_bytes: u64,
    pub total_bytes: u64,
    pub output_directory: PathBuf,
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
pub struct TorrentFileSnapshot {
    pub index: usize,
    pub relative_path: String,
    pub size_bytes: u64,
    pub selected: bool,
}

#[derive(Clone)]
pub struct TorrentEngine {
    session: Arc<Session>,
}

impl TorrentEngine {
    pub async fn open(settings: TorrentSettings) -> Result<Self, TorrentError> {
        tokio::runtime::Handle::try_current().map_err(|_| TorrentError::RuntimeUnavailable)?;

        let mut session_options = SessionOptions::default();
        if settings.dht_enabled {
            session_options.dht = Some(DhtSessionConfig {
                persistence: None,
                ..DhtSessionConfig::default()
            });
        } else {
            session_options.dht = None;
        }
        session_options.disable_trackers = !settings.trackers_enabled;
        session_options.disable_local_service_discovery = true;
        session_options.fastresume = false;
        session_options.listen = None;
        session_options.persistence = None;
        session_options.ratelimits = LimitsConfig {
            download_bps: settings.download_limit_bytes_per_second,
            upload_bps: settings.upload_limit_bytes_per_second,
        };

        let session = Session::new_with_opts(settings.download_directory, session_options).await?;
        Ok(Self { session })
    }

    pub async fn add_torrent(
        &self,
        source: TorrentSource,
        settings: AddTorrentSettings,
    ) -> Result<TorrentSnapshot, TorrentError> {
        let options = AddTorrentOptions {
            paused: settings.paused,
            only_files: settings.selected_files,
            overwrite: false,
            ..AddTorrentOptions::default()
        };

        let response = match source {
            TorrentSource::Magnet(magnet) => {
                validate_magnet(&magnet)?;
                self.session
                    .add_torrent(AddTorrent::from_url(magnet), Some(options))
                    .await?
            }
            TorrentSource::TorrentFile(path) => {
                let path = path.to_string_lossy();
                let source = AddTorrent::from_local_filename(path.as_ref())?;
                self.session.add_torrent(source, Some(options)).await?
            }
        };

        let handle = response
            .into_handle()
            .ok_or(TorrentError::MissingManagedTorrent)?;
        snapshot(handle.id(), handle.as_ref())
    }

    pub fn list_torrents(&self) -> Result<Vec<TorrentSnapshot>, TorrentError> {
        self.session.with_torrents(|torrents| {
            torrents
                .map(|(id, torrent)| snapshot(id, torrent.as_ref()))
                .collect::<Result<Vec<_>, _>>()
        })
    }

    pub fn list_files(&self, id: TorrentId) -> Result<Vec<TorrentFileSnapshot>, TorrentError> {
        let torrent = self.get_torrent(id)?;
        let selected = torrent
            .only_files()
            .map(|indices| indices.into_iter().collect::<HashSet<_>>());

        torrent
            .with_metadata(|metadata| {
                metadata
                    .file_infos
                    .iter()
                    .enumerate()
                    .map(|(index, file)| TorrentFileSnapshot {
                        index,
                        relative_path: file.relative_filename.to_string_lossy().into_owned(),
                        size_bytes: file.len,
                        selected: selected
                            .as_ref()
                            .is_none_or(|indices| indices.contains(&index)),
                    })
                    .collect()
            })
            .map_err(|_| TorrentError::MetadataUnavailable)
    }

    pub async fn set_selected_files(
        &self,
        id: TorrentId,
        selected_files: Vec<usize>,
    ) -> Result<(), TorrentError> {
        let torrent = self.get_torrent(id)?;
        let selected_files: HashSet<usize> = selected_files.into_iter().collect();
        self.session
            .update_only_files(&torrent, &selected_files)
            .await?;
        Ok(())
    }

    pub async fn pause(&self, id: TorrentId) -> Result<(), TorrentError> {
        let torrent = self.get_torrent(id)?;
        self.session.pause(&torrent).await?;
        Ok(())
    }

    pub async fn resume(&self, id: TorrentId) -> Result<(), TorrentError> {
        let torrent = self.get_torrent(id)?;
        self.session.unpause(&torrent).await?;
        Ok(())
    }

    pub async fn remove(&self, id: TorrentId, delete_files: bool) -> Result<(), TorrentError> {
        self.session
            .delete(TorrentIdOrHash::Id(id.to_engine_id()?), delete_files)
            .await?;
        Ok(())
    }

    pub fn set_rate_limits(
        &self,
        download_bytes_per_second: Option<NonZeroU32>,
        upload_bytes_per_second: Option<NonZeroU32>,
    ) {
        self.session
            .ratelimits
            .set_download_bps(download_bytes_per_second);
        self.session
            .ratelimits
            .set_upload_bps(upload_bytes_per_second);
    }

    pub async fn shutdown(&self) {
        self.session.stop().await;
    }

    fn get_torrent(&self, id: TorrentId) -> Result<Arc<ManagedTorrent>, TorrentError> {
        self.session
            .get(TorrentIdOrHash::Id(id.to_engine_id()?))
            .ok_or(TorrentError::NotFound(id))
    }
}

fn snapshot(id: usize, torrent: &ManagedTorrent) -> Result<TorrentSnapshot, TorrentError> {
    let stats = torrent.stats();
    let state = match stats.state {
        TorrentStatsState::Initializing { paused: true } | TorrentStatsState::Paused => {
            TorrentState::Paused
        }
        TorrentStatsState::Initializing { paused: false } => TorrentState::Initializing,
        TorrentStatsState::Live if stats.finished => TorrentState::Seeding,
        TorrentStatsState::Live => TorrentState::Downloading,
        TorrentStatsState::Error => TorrentState::Error,
    };

    let info_hash = torrent.info_hash();
    Ok(TorrentSnapshot {
        id: TorrentId::from_engine_id(id)?,
        name: torrent.name(),
        info_hash: format_info_hash(&info_hash.0),
        state,
        downloaded_bytes: stats.progress_bytes,
        uploaded_bytes: stats.uploaded_bytes,
        total_bytes: stats.total_bytes,
        output_directory: torrent.output_folder().to_path_buf(),
        error: stats.error,
    })
}

fn format_info_hash(bytes: &[u8]) -> String {
    let mut formatted = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut formatted, "{byte:02x}").expect("writing to a String cannot fail");
    }
    formatted
}

fn validate_magnet(magnet: &str) -> Result<(), TorrentError> {
    let parsed = Url::parse(magnet).map_err(|_| TorrentError::InvalidMagnet)?;
    if parsed.scheme() != "magnet"
        || !parsed.query_pairs().any(|(key, value)| {
            key == "xt"
                && value
                    .strip_prefix("urn:btih:")
                    .is_some_and(is_supported_v1_hash)
        })
    {
        return Err(TorrentError::InvalidMagnet);
    }

    Ok(())
}

fn is_supported_v1_hash(hash: &str) -> bool {
    (hash.len() == 40 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
        || (hash.len() == 32
            && hash.bytes().all(|byte| {
                let byte = byte.to_ascii_uppercase();
                (b'A'..=b'H').contains(&byte)
                    || (b'J'..=b'K').contains(&byte)
                    || (b'M'..=b'N').contains(&byte)
                    || (b'P'..=b'T').contains(&byte)
                    || (b'V'..=b'Z').contains(&byte)
                    || (b'2'..=b'7').contains(&byte)
            }))
}

#[cfg(test)]
mod tests {
    use super::{TorrentError, format_info_hash, validate_magnet};

    #[test]
    fn formats_info_hash_as_lowercase_hex() {
        assert_eq!(format_info_hash(&[0x00, 0x0f, 0xab, 0xff]), "000fabff");
    }

    #[test]
    fn accepts_v1_hex_and_base32_magnets() {
        assert!(
            validate_magnet("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567").is_ok()
        );
        assert!(
            validate_magnet("magnet:?xt=urn:btih:JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP&dn=example")
                .is_ok()
        );
    }

    #[test]
    fn rejects_non_magnet_and_unverified_v2_magnets() {
        assert!(matches!(
            validate_magnet("https://example.test/file.torrent"),
            Err(TorrentError::InvalidMagnet)
        ));
        assert!(matches!(
            validate_magnet("magnet:?xt=urn:btmh:1220abcd"),
            Err(TorrentError::InvalidMagnet)
        ));
    }

    #[test]
    fn rejects_malformed_v1_hashes() {
        assert!(matches!(
            validate_magnet("magnet:?xt=urn:btih:not-a-hash"),
            Err(TorrentError::InvalidMagnet)
        ));
        assert!(matches!(
            validate_magnet("magnet:?xt=urn:btih:IBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP"),
            Err(TorrentError::InvalidMagnet)
        ));
    }
}
