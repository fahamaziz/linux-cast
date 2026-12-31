use gtk4::prelude::*;
use libadwaita as adw;
use tokio::runtime::Runtime;
use tracing::info;

use crate::ui::window::MainWindow;

pub const APP_ID: &str = "org.linuxcast.LinuxCast";

/// Top-level GTK4/libadwaita application wrapper.
pub struct LinuxCastApp {
    app: adw::Application,
}

impl LinuxCastApp {
    pub fn new(runtime: Runtime) -> Self {
        let app = adw::Application::builder().application_id(APP_ID).build();

        let runtime = std::sync::Arc::new(runtime);
        app.connect_activate(move |app| {
            info!("activating LinuxCast main window");
            if let Some(window) = app.active_window() {
                window.present();
                return;
            }
            let window = MainWindow::new(app, runtime.clone());
            window.present();
        });

        Self { app }
    }

    pub fn run(&self) -> gtk4::glib::ExitCode {
        self.app.run()
    }
}
