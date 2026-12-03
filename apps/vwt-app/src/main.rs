use eframe::egui;
use std::{env, path::PathBuf, sync::mpsc::TryRecvError, time::Duration};
use vwt_core::{
    DownloadEntry, DownloadQueue, DownloadState, QueueEvent, QueueSettings, parse_download_url,
    suggested_filename,
};

fn main() -> eframe::Result {
    let queue = database_path().and_then(|path| {
        DownloadQueue::open(&path).map_err(|error| error.to_string())
    });
    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "VWT Flow",
        options,
        Box::new(move |_creation_context| Ok(Box::new(VwtApp::new(queue)))),
    )
}

fn database_path() -> Result<PathBuf, String> {
    let data_directory = if cfg!(windows) {
        env::var_os("LOCALAPPDATA")
            .or_else(|| env::var_os("APPDATA"))
            .map(PathBuf::from)
    } else {
        env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/share")))
    }
    .ok_or_else(|| "Could not locate the per-user application data directory.".to_owned())?;

    Ok(data_directory.join("VWT Flow").join("downloads.sqlite3"))
}

struct VwtApp {
    queue: Option<DownloadQueue>,
    downloads: Vec<DownloadEntry>,
    settings: QueueSettings,
    url: String,
    checksum: String,
    max_concurrent_downloads: String,
    max_retries: String,
    bandwidth_limit_kib: String,
    status: String,
}

impl VwtApp {
    fn new(queue: Result<DownloadQueue, String>) -> Self {
        let settings = QueueSettings::default();
        let status = queue.as_ref().err().cloned().unwrap_or_default();
        let mut app = Self {
            queue: queue.ok(),
            downloads: Vec::new(),
            settings,
            url: String::new(),
            checksum: String::new(),
            max_concurrent_downloads: String::new(),
            max_retries: String::new(),
            bandwidth_limit_kib: String::new(),
            status,
        };
        app.sync_settings_inputs();
        app
    }

    fn sync_settings_inputs(&mut self) {
        self.max_concurrent_downloads = self.settings.max_concurrent_downloads.to_string();
        self.max_retries = self.settings.max_retries.to_string();
        self.bandwidth_limit_kib =
            (self.settings.bandwidth_limit_bytes_per_second / 1024).to_string();
    }

    fn add_download(&mut self) {
        let url = match parse_download_url(&self.url) {
            Ok(url) => url,
            Err(error) => {
                self.status = error.to_string();
                return;
            }
        };
        let filename = suggested_filename(&url);
        let Some(destination) = rfd::FileDialog::new()
            .set_title("Save downloaded file")
            .set_file_name(filename)
            .save_file()
        else {
            return;
        };

        let Some(queue) = &self.queue else {
            self.status = "The download queue is unavailable.".to_owned();
            return;
        };
        match queue.add(
            &self.url,
            &destination,
            (!self.checksum.trim().is_empty()).then_some(self.checksum.trim()),
        ) {
            Ok(()) => {
                self.status = "Added to the download queue.".to_owned();
                self.url.clear();
                self.checksum.clear();
            }
            Err(error) => self.status = error.to_string(),
        }
    }

    fn apply_settings(&mut self) {
        let settings = (|| {
            let max_concurrent_downloads = self
                .max_concurrent_downloads
                .trim()
                .parse::<usize>()
                .map_err(|_| "Enter a valid concurrent-download limit.".to_owned())?;
            let max_retries = self
                .max_retries
                .trim()
                .parse::<u32>()
                .map_err(|_| "Enter a valid retry limit.".to_owned())?;
            let bandwidth_limit_kib = self
                .bandwidth_limit_kib
                .trim()
                .parse::<u64>()
                .map_err(|_| "Enter a valid bandwidth limit.".to_owned())?;
            let bandwidth_limit_bytes_per_second = bandwidth_limit_kib
                .checked_mul(1024)
                .ok_or_else(|| "The bandwidth limit is too large.".to_owned())?;
            QueueSettings {
                max_concurrent_downloads,
                max_retries,
                bandwidth_limit_bytes_per_second,
            }
            .validate()
            .map_err(|error| error.to_string())
        })();

        let settings = match settings {
            Ok(settings) => settings,
            Err(error) => {
                self.status = error;
                return;
            }
        };
        let Some(queue) = &self.queue else {
            self.status = "The download queue is unavailable.".to_owned();
            return;
        };
        match queue.update_settings(settings) {
            Ok(()) => self.status = "Settings saved.".to_owned(),
            Err(error) => self.status = error.to_string(),
        }
    }

    fn send_action(&mut self, id: i64, action: DownloadAction) {
        let Some(queue) = &self.queue else {
            self.status = "The download queue is unavailable.".to_owned();
            return;
        };
        let result = match action {
            DownloadAction::Pause => queue.pause(id),
            DownloadAction::Resume => queue.resume(id),
            DownloadAction::Cancel => queue.cancel(id),
            DownloadAction::Retry => queue.retry(id),
            DownloadAction::Remove => queue.remove(id),
        };
        if let Err(error) = result {
            self.status = error.to_string();
        }
    }

    fn poll_queue(&mut self, context: &egui::Context) {
        let Some(queue) = &self.queue else {
            return;
        };
        let mut events = Vec::new();
        let mut disconnected = false;
        loop {
            match queue.try_recv_event() {
                Ok(event) => events.push(event),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    disconnected = true;
                    break;
                }
            }
        }
        for event in events {
            match event {
                QueueEvent::Snapshot {
                    downloads,
                    settings,
                } => {
                    self.downloads = downloads;
                    if self.settings != settings {
                        self.settings = settings;
                        self.sync_settings_inputs();
                    }
                }
                QueueEvent::Error(error) => self.status = error,
            }
        }
        if disconnected {
            self.queue = None;
            self.status = "The download queue stopped unexpectedly.".to_owned();
        }
        if self.queue.is_some() {
            context.request_repaint_after(Duration::from_millis(200));
        }
    }

    fn show_download(&mut self, ui: &mut egui::Ui, entry: &DownloadEntry) {
        ui.group(|ui| {
            ui.horizontal(|ui| {
                ui.strong(
                    entry
                        .destination
                        .file_name()
                        .unwrap_or_default()
                        .to_string_lossy(),
                );
                ui.label(state_label(entry.state));
                if entry.retry_count > 0 {
                    ui.label(format!("Retries: {}", entry.retry_count));
                }
            });
            ui.label(&entry.url);

            if let Some(total_bytes) = entry.progress.total_bytes.filter(|total| *total > 0) {
                let fraction =
                    (entry.progress.downloaded_bytes as f64 / total_bytes as f64).clamp(0.0, 1.0);
                ui.add(
                    egui::ProgressBar::new(fraction as f32)
                        .desired_width(420.0)
                        .text(format!(
                            "{} / {}",
                            format_bytes(entry.progress.downloaded_bytes),
                            format_bytes(total_bytes)
                        )),
                );
            } else if entry.progress.downloaded_bytes > 0 {
                ui.label(format!(
                    "{} downloaded",
                    format_bytes(entry.progress.downloaded_bytes)
                ));
            }

            if entry.state == DownloadState::Downloading {
                ui.label(format!(
                    "{} / s",
                    format_bytes(entry.progress.speed_bytes_per_second)
                ));
                if let Some(seconds) = entry.progress.eta_seconds {
                    ui.label(format!("ETA: {}", format_duration(seconds)));
                }
            }
            if let Some(error) = &entry.error {
                ui.colored_label(egui::Color32::LIGHT_RED, error);
            }

            ui.horizontal(|ui| {
                let mut action = None;
                match entry.state {
                    DownloadState::Queued | DownloadState::Downloading => {
                        if ui.button("Pause").clicked() {
                            action = Some(DownloadAction::Pause);
                        }
                        if ui.button("Cancel").clicked() {
                            action = Some(DownloadAction::Cancel);
                        }
                    }
                    DownloadState::Paused => {
                        if ui.button("Resume").clicked() {
                            action = Some(DownloadAction::Resume);
                        }
                        if ui.button("Cancel").clicked() {
                            action = Some(DownloadAction::Cancel);
                        }
                    }
                    DownloadState::Failed | DownloadState::Cancelled => {
                        if ui.button("Retry").clicked() {
                            action = Some(DownloadAction::Retry);
                        }
                        if ui.button("Remove").clicked() {
                            action = Some(DownloadAction::Remove);
                        }
                    }
                    DownloadState::Completed => {
                        if ui.button("Remove").clicked() {
                            action = Some(DownloadAction::Remove);
                        }
                    }
                }
                if let Some(action) = action {
                    self.send_action(entry.id, action);
                }
            });
        });
    }
}

#[derive(Clone, Copy)]
enum DownloadAction {
    Pause,
    Resume,
    Cancel,
    Retry,
    Remove,
}

impl eframe::App for VwtApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.poll_queue(ui.ctx());

        egui::CentralPanel::default().show(ui, |ui| {
            ui.heading("VWT Flow");
            ui.label("HTTP/HTTPS download queue");
            ui.separator();

            ui.horizontal(|ui| {
                ui.label("URL");
                ui.add(
                    egui::TextEdit::singleline(&mut self.url)
                        .desired_width(460.0)
                        .hint_text("https://example.com/file.zip"),
                );
                if ui.button("Add download").clicked() {
                    self.add_download();
                }
            });
            ui.horizontal(|ui| {
                ui.label("SHA-256 (optional)");
                ui.add(
                    egui::TextEdit::singleline(&mut self.checksum)
                        .desired_width(460.0)
                        .hint_text("64 hexadecimal characters"),
                );
            });

            ui.collapsing("Queue settings", |ui| {
                egui::Grid::new("queue-settings")
                    .num_columns(2)
                    .show(ui, |ui| {
                        ui.label("Concurrent downloads (1-16)");
                        ui.text_edit_singleline(&mut self.max_concurrent_downloads);
                        ui.end_row();
                        ui.label("Retries (0-10)");
                        ui.text_edit_singleline(&mut self.max_retries);
                        ui.end_row();
                        ui.label("Bandwidth limit (KiB/s; 0 = unlimited)");
                        ui.text_edit_singleline(&mut self.bandwidth_limit_kib);
                        ui.end_row();
                    });
                if ui.button("Save settings").clicked() {
                    self.apply_settings();
                }
            });

            if !self.status.is_empty() {
                ui.add_space(6.0);
                ui.label(&self.status);
            }
            ui.separator();
            egui::ScrollArea::vertical().show(ui, |ui| {
                for entry in self.downloads.clone() {
                    self.show_download(ui, &entry);
                    ui.add_space(4.0);
                }
            });
        });
    }
}

fn state_label(state: DownloadState) -> &'static str {
    match state {
        DownloadState::Queued => "Queued",
        DownloadState::Downloading => "Downloading",
        DownloadState::Paused => "Paused",
        DownloadState::Completed => "Completed",
        DownloadState::Failed => "Failed",
        DownloadState::Cancelled => "Cancelled",
    }
}

fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["B", "KiB", "MiB", "GiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

fn format_duration(seconds: u64) -> String {
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let seconds = seconds % 60;
    if hours > 0 {
        format!("{hours}h {minutes}m")
    } else if minutes > 0 {
        format!("{minutes}m {seconds}s")
    } else {
        format!("{seconds}s")
    }
}
