use eframe::egui;
use std::{
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
    time::Duration,
};
use vwt_core::{
    DownloadProgress, DownloadSummary, download_to, parse_download_url, suggested_filename,
};

fn main() -> eframe::Result {
    let options = eframe::NativeOptions::default();
    eframe::run_native(
        "VWT Flow",
        options,
        Box::new(|_creation_context| Ok(Box::<VwtApp>::default())),
    )
}

#[derive(Default)]
struct VwtApp {
    url: String,
    status: String,
    progress: Option<DownloadProgress>,
    download_events: Option<Receiver<DownloadEvent>>,
}

enum DownloadEvent {
    Progress(DownloadProgress),
    Finished(Result<DownloadSummary, String>),
}

impl VwtApp {
    fn start_download(&mut self) {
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

        let url = self.url.clone();
        let (sender, receiver) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("vwt-download".to_owned())
            .spawn(move || {
                let progress_sender = sender.clone();
                let result = download_to(&url, &destination, |progress| {
                    let _ = progress_sender.send(DownloadEvent::Progress(progress));
                })
                .map_err(|error| error.to_string());
                let _ = sender.send(DownloadEvent::Finished(result));
            });

        match worker {
            Ok(_) => {
                self.progress = None;
                self.status = "Downloading...".to_owned();
                self.download_events = Some(receiver);
            }
            Err(error) => self.status = format!("Could not start download: {error}"),
        }
    }

    fn poll_download_events(&mut self, context: &egui::Context) {
        let Some(receiver) = self.download_events.as_ref() else {
            return;
        };

        let mut events = Vec::new();
        let mut disconnected = false;
        loop {
            match receiver.try_recv() {
                Ok(event) => events.push(event),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    disconnected = true;
                    break;
                }
            }
        }

        let mut finished = false;
        for event in events {
            match event {
                DownloadEvent::Progress(progress) => self.progress = Some(progress),
                DownloadEvent::Finished(result) => {
                    self.status = match result {
                        Ok(summary) => format!(
                            "Saved {} bytes to {}",
                            summary.downloaded_bytes,
                            summary.destination.display()
                        ),
                        Err(error) => format!("Download failed: {error}"),
                    };
                    finished = true;
                }
            }
        }

        if finished || disconnected {
            if disconnected && !finished {
                self.status = "The download worker stopped unexpectedly.".to_owned();
            }
            self.download_events = None;
        } else {
            context.request_repaint_after(Duration::from_millis(100));
        }
    }
}

impl eframe::App for VwtApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.poll_download_events(ui.ctx());

        egui::CentralPanel::default().show(ui, |ui| {
            ui.heading("VWT Flow");
            ui.label("Direct downloads");
            ui.separator();

            ui.horizontal(|ui| {
                ui.label("URL");
                ui.add(
                    egui::TextEdit::singleline(&mut self.url)
                        .desired_width(420.0)
                        .hint_text("https://example.com/file.zip"),
                );
                let downloading = self.download_events.is_some();
                if ui
                    .add_enabled(!downloading, egui::Button::new("Download"))
                    .clicked()
                {
                    self.start_download();
                }
            });

            if let Some(progress) = self.progress {
                if let Some(total_bytes) = progress.total_bytes.filter(|total| *total > 0) {
                    let fraction =
                        (progress.downloaded_bytes as f64 / total_bytes as f64).clamp(0.0, 1.0);
                    ui.add(
                        egui::ProgressBar::new(fraction as f32)
                            .text(format!(
                                "{} / {} bytes",
                                progress.downloaded_bytes, total_bytes
                            )),
                    );
                } else {
                    ui.label(format!("{} bytes downloaded", progress.downloaded_bytes));
                }
            }

            if !self.status.is_empty() {
                ui.add_space(8.0);
                ui.label(&self.status);
            }
        });
    }
}
