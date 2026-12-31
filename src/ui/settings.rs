use std::cell::RefCell;
use std::rc::Rc;

use libadwaita as adw;
use libadwaita::prelude::*;
use tracing::error;

use crate::config::{AppConfig, EncoderPreference, ResolutionPreset};

/// Native libadwaita preferences page backed by XDG config persistence.
pub struct SettingsView {
    pub root: adw::PreferencesPage,
}

impl SettingsView {
    pub fn new(config: Rc<RefCell<AppConfig>>, on_toast: Rc<dyn Fn(&str)>) -> Self {
        let page = adw::PreferencesPage::builder()
            .title("Settings")
            .icon_name("preferences-system-symbolic")
            .build();

        // Video group
        let video_group = adw::PreferencesGroup::builder()
            .title("Video Stream")
            .description("Target output parameters for Miracast encoding")
            .build();

        let res_model = gtk4::StringList::new(&[
            ResolutionPreset::P1080.label(),
            ResolutionPreset::P720.label(),
            ResolutionPreset::P480.label(),
        ]);
        let res_row = adw::ComboRow::builder()
            .title("Resolution")
            .model(&res_model)
            .selected(config.borrow().resolution.to_index())
            .build();

        let fps_adj = gtk4::Adjustment::new(config.borrow().fps as f64, 15.0, 60.0, 5.0, 15.0, 0.0);
        let fps_row = adw::SpinRow::builder()
            .title("Frame Rate (FPS)")
            .subtitle("15 to 60 frames per second")
            .adjustment(&fps_adj)
            .build();

        let bitrate_adj = gtk4::Adjustment::new(
            config.borrow().bitrate_kbps as f64,
            500.0,
            25_000.0,
            500.0,
            2000.0,
            0.0,
        );
        let bitrate_row = adw::SpinRow::builder()
            .title("Video Bitrate (kbps)")
            .subtitle("500 to 25,000 kbps")
            .adjustment(&bitrate_adj)
            .build();

        let enc_model = gtk4::StringList::new(&[
            EncoderPreference::Auto.label(),
            EncoderPreference::HardwareVaapi.label(),
            EncoderPreference::SoftwareX264.label(),
            EncoderPreference::SoftwareOpenH264.label(),
        ]);
        let enc_row = adw::ComboRow::builder()
            .title("H.264 Encoder")
            .model(&enc_model)
            .selected(config.borrow().encoder_preference.to_index())
            .build();

        video_group.add(&res_row);
        video_group.add(&fps_row);
        video_group.add(&bitrate_row);
        video_group.add(&enc_row);

        // Audio & Discovery group
        let general_group = adw::PreferencesGroup::builder()
            .title("Audio &amp; Discovery")
            .build();

        let audio_row = adw::SwitchRow::builder()
            .title("Stream Desktop Audio")
            .subtitle("Capture system audio via PipeWire / PulseAudio when supported")
            .active(config.borrow().audio_enabled)
            .build();

        let auto_discover_row = adw::SwitchRow::builder()
            .title("Auto-discover on Startup")
            .subtitle("Scan for wireless displays automatically when the app opens")
            .active(config.borrow().auto_discover_on_startup)
            .build();

        general_group.add(&audio_row);
        general_group.add(&auto_discover_row);

        // Config path info group
        let storage_group = adw::PreferencesGroup::builder()
            .title("Configuration Storage")
            .build();
        let path_text = AppConfig::default_config_path()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|_| "Unavailable".to_string());
        let path_row = adw::ActionRow::builder()
            .title("XDG Config File")
            .subtitle(&path_text)
            .build();
        storage_group.add(&path_row);

        page.add(&video_group);
        page.add(&general_group);
        page.add(&storage_group);

        // Wire persistence handlers
        let save_cfg = |cfg: &AppConfig, toast: &Rc<dyn Fn(&str)>| {
            if let Err(e) = cfg.save() {
                error!(error = %e, "failed to save configuration");
                toast(&format!("Failed to save settings: {e}"));
            }
        };

        {
            let cfg = config.clone();
            let toast = on_toast.clone();
            res_row.connect_selected_notify(move |row| {
                let mut c = cfg.borrow_mut();
                c.resolution = ResolutionPreset::from_index(row.selected());
                save_cfg(&c, &toast);
            });
        }
        {
            let cfg = config.clone();
            let toast = on_toast.clone();
            fps_row.connect_value_notify(move |row| {
                let mut c = cfg.borrow_mut();
                c.fps = row.value().round() as u32;
                save_cfg(&c, &toast);
            });
        }
        {
            let cfg = config.clone();
            let toast = on_toast.clone();
            bitrate_row.connect_value_notify(move |row| {
                let mut c = cfg.borrow_mut();
                c.bitrate_kbps = row.value().round() as u32;
                save_cfg(&c, &toast);
            });
        }
        {
            let cfg = config.clone();
            let toast = on_toast.clone();
            enc_row.connect_selected_notify(move |row| {
                let mut c = cfg.borrow_mut();
                c.encoder_preference = EncoderPreference::from_index(row.selected());
                save_cfg(&c, &toast);
            });
        }
        {
            let cfg = config.clone();
            let toast = on_toast.clone();
            audio_row.connect_active_notify(move |row| {
                let mut c = cfg.borrow_mut();
                c.audio_enabled = row.is_active();
                save_cfg(&c, &toast);
            });
        }
        {
            let cfg = config.clone();
            let toast = on_toast.clone();
            auto_discover_row.connect_active_notify(move |row| {
                let mut c = cfg.borrow_mut();
                c.auto_discover_on_startup = row.is_active();
                save_cfg(&c, &toast);
            });
        }

        Self { root: page }
    }
}
