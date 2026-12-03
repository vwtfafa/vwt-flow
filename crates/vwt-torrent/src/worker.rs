use std::{
    num::NonZeroU32,
    sync::mpsc::{self, Receiver, SyncSender, TryRecvError},
    thread,
    time::Duration,
};

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::{
    AddTorrentSettings, TorrentEngine, TorrentError, TorrentFileSnapshot, TorrentId,
    TorrentSettings, TorrentSnapshot, TorrentSource,
};

type Reply = mpsc::Sender<Result<TorrentResponse, TorrentError>>;

enum Command {
    AddTorrent {
        source: TorrentSource,
        settings: AddTorrentSettings,
        reply: Reply,
    },
    ListTorrents {
        reply: Reply,
    },
    ListFiles {
        id: TorrentId,
        reply: Reply,
    },
    SetSelectedFiles {
        id: TorrentId,
        selected_files: Vec<usize>,
        reply: Reply,
    },
    Pause {
        id: TorrentId,
        reply: Reply,
    },
    Resume {
        id: TorrentId,
        reply: Reply,
    },
    Remove {
        id: TorrentId,
        delete_files: bool,
        reply: Reply,
    },
    SetRateLimits {
        download_bytes_per_second: Option<NonZeroU32>,
        upload_bytes_per_second: Option<NonZeroU32>,
        reply: Reply,
    },
    Shutdown,
}

pub enum TorrentResponse {
    Added(TorrentSnapshot),
    Torrents(Vec<TorrentSnapshot>),
    Files(Vec<TorrentFileSnapshot>),
    Complete,
}

pub enum TorrentWorkerEvent {
    Ready,
    Snapshot(Vec<TorrentSnapshot>),
    StartupFailed(String),
    SnapshotFailed(String),
}

pub struct TorrentRequest {
    receiver: Receiver<Result<TorrentResponse, TorrentError>>,
}

impl TorrentRequest {
    pub fn try_recv(&self) -> Result<Result<TorrentResponse, TorrentError>, TryRecvError> {
        self.receiver.try_recv()
    }
}

pub struct TorrentWorker {
    commands: UnboundedSender<Command>,
    events: Receiver<TorrentWorkerEvent>,
}

impl TorrentWorker {
    pub fn start(settings: TorrentSettings) -> Result<Self, TorrentError> {
        let (commands, command_receiver) = tokio::sync::mpsc::unbounded_channel();
        let (event_sender, events) = mpsc::sync_channel(2);

        thread::Builder::new()
            .name("vwt-torrent-worker".to_owned())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ =
                            event_sender.send(TorrentWorkerEvent::StartupFailed(error.to_string()));
                        return;
                    }
                };
                runtime.block_on(run_worker(settings, command_receiver, event_sender));
            })
            .map_err(|error| TorrentError::Engine(error.into()))?;

        Ok(Self { commands, events })
    }

    pub fn add_torrent(
        &self,
        source: TorrentSource,
        settings: AddTorrentSettings,
    ) -> Result<TorrentRequest, TorrentError> {
        self.request(|reply| Command::AddTorrent {
            source,
            settings,
            reply,
        })
    }

    pub fn list_torrents(&self) -> Result<TorrentRequest, TorrentError> {
        self.request(|reply| Command::ListTorrents { reply })
    }

    pub fn list_files(&self, id: TorrentId) -> Result<TorrentRequest, TorrentError> {
        self.request(|reply| Command::ListFiles { id, reply })
    }

    pub fn set_selected_files(
        &self,
        id: TorrentId,
        selected_files: Vec<usize>,
    ) -> Result<TorrentRequest, TorrentError> {
        self.request(|reply| Command::SetSelectedFiles {
            id,
            selected_files,
            reply,
        })
    }

    pub fn pause(&self, id: TorrentId) -> Result<TorrentRequest, TorrentError> {
        self.request(|reply| Command::Pause { id, reply })
    }

    pub fn resume(&self, id: TorrentId) -> Result<TorrentRequest, TorrentError> {
        self.request(|reply| Command::Resume { id, reply })
    }

    pub fn remove(
        &self,
        id: TorrentId,
        delete_files: bool,
    ) -> Result<TorrentRequest, TorrentError> {
        self.request(|reply| Command::Remove {
            id,
            delete_files,
            reply,
        })
    }

    pub fn set_rate_limits(
        &self,
        download_bytes_per_second: Option<NonZeroU32>,
        upload_bytes_per_second: Option<NonZeroU32>,
    ) -> Result<TorrentRequest, TorrentError> {
        self.request(|reply| Command::SetRateLimits {
            download_bytes_per_second,
            upload_bytes_per_second,
            reply,
        })
    }

    pub fn try_recv_event(&self) -> Result<TorrentWorkerEvent, TryRecvError> {
        self.events.try_recv()
    }

    fn request(
        &self,
        build_command: impl FnOnce(Reply) -> Command,
    ) -> Result<TorrentRequest, TorrentError> {
        let (reply, receiver) = mpsc::channel();
        self.commands
            .send(build_command(reply))
            .map_err(|_| TorrentError::WorkerUnavailable)?;
        Ok(TorrentRequest { receiver })
    }
}

impl Drop for TorrentWorker {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::Shutdown);
    }
}

async fn run_worker(
    settings: TorrentSettings,
    mut commands: UnboundedReceiver<Command>,
    events: SyncSender<TorrentWorkerEvent>,
) {
    let engine = match TorrentEngine::open(settings).await {
        Ok(engine) => std::sync::Arc::new(engine),
        Err(error) => {
            let _ = events.send(TorrentWorkerEvent::StartupFailed(error.to_string()));
            return;
        }
    };
    let _ = events.send(TorrentWorkerEvent::Ready);

    let mut snapshot_interval = tokio::time::interval(Duration::from_millis(500));
    loop {
        tokio::select! {
            _ = snapshot_interval.tick() => {
                match engine.list_torrents() {
                    Ok(snapshots) => {
                        let _ = events.try_send(TorrentWorkerEvent::Snapshot(snapshots));
                    }
                    Err(error) => {
                        let _ = events.try_send(TorrentWorkerEvent::SnapshotFailed(error.to_string()));
                    }
                }
            }
            command = commands.recv() => {
                match command {
                    Some(Command::Shutdown) | None => {
                        engine.shutdown().await;
                        break;
                    }
                    Some(command) => {
                        let engine = engine.clone();
                        tokio::spawn(async move {
                            execute_command(&engine, command).await;
                        });
                    }
                }
            }
        }
    }
}

async fn execute_command(engine: &TorrentEngine, command: Command) {
    match command {
        Command::AddTorrent {
            source,
            settings,
            reply,
        } => {
            let result = engine
                .add_torrent(source, settings)
                .await
                .map(TorrentResponse::Added);
            let _ = reply.send(result);
        }
        Command::ListTorrents { reply } => {
            let result = engine.list_torrents().map(TorrentResponse::Torrents);
            let _ = reply.send(result);
        }
        Command::ListFiles { id, reply } => {
            let result = engine.list_files(id).map(TorrentResponse::Files);
            let _ = reply.send(result);
        }
        Command::SetSelectedFiles {
            id,
            selected_files,
            reply,
        } => {
            let result = engine
                .set_selected_files(id, selected_files)
                .await
                .map(|()| TorrentResponse::Complete);
            let _ = reply.send(result);
        }
        Command::Pause { id, reply } => {
            let result = engine.pause(id).await.map(|()| TorrentResponse::Complete);
            let _ = reply.send(result);
        }
        Command::Resume { id, reply } => {
            let result = engine.resume(id).await.map(|()| TorrentResponse::Complete);
            let _ = reply.send(result);
        }
        Command::Remove {
            id,
            delete_files,
            reply,
        } => {
            let result = engine
                .remove(id, delete_files)
                .await
                .map(|()| TorrentResponse::Complete);
            let _ = reply.send(result);
        }
        Command::SetRateLimits {
            download_bytes_per_second,
            upload_bytes_per_second,
            reply,
        } => {
            engine.set_rate_limits(download_bytes_per_second, upload_bytes_per_second);
            let _ = reply.send(Ok(TorrentResponse::Complete));
        }
        Command::Shutdown => {}
    }
}
