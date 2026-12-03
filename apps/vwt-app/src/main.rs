use eframe::egui;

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
}

impl eframe::App for VwtApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        egui::CentralPanel::default().show_inside(ui, |ui| {
            ui.heading("VWT Flow");
            ui.label("Direct downloads");
            ui.separator();

            ui.horizontal(|ui| {
                ui.label("URL");
                ui.text_edit_singleline(&mut self.url);
                ui.add_enabled(false, egui::Button::new("Add download"));
            });

            ui.add_space(12.0);
            ui.label("The download queue will appear here.");
        });
    }
}
