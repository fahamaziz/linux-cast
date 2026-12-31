use linux_cast::application_state::{AppState, ApplicationStateMachine, StateEvent};
use linux_cast::config::{AppConfig, EncoderPreference, ResolutionPreset};

#[test]
fn state_machine_rejects_disconnect_when_idle() {
    let mut sm = ApplicationStateMachine::new();
    assert!(sm.transition(StateEvent::BeginDisconnect).is_err());
    assert_eq!(sm.state(), &AppState::Idle);
}

#[test]
fn config_persists_all_fields() {
    let unique = format!(
        "linux-cast-it-{}-{}.toml",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let path = std::env::temp_dir().join(unique);

    let cfg = AppConfig {
        resolution: ResolutionPreset::P480,
        fps: 24,
        bitrate_kbps: 2500,
        audio_enabled: false,
        encoder_preference: EncoderPreference::HardwareVaapi,
        auto_discover_on_startup: true,
    };
    cfg.save_to_path(&path).unwrap();
    let reloaded = AppConfig::load_from_path(&path).unwrap();
    assert_eq!(cfg, reloaded);

    let _ = std::fs::remove_file(path);
}
