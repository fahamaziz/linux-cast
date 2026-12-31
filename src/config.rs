use std::fs;
use std::path::{Path, PathBuf};

use directories::ProjectDirs;
use serde::{Deserialize, Serialize};
use tracing::{debug, info};

use crate::error::{AppError, AppResult};

/// Supported video output resolution presets for Miracast streaming.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResolutionPreset {
    P1080,
    P720,
    P480,
}

impl ResolutionPreset {
    pub fn label(self) -> &'static str {
        match self {
            Self::P1080 => "1920 × 1080 (Full HD)",
            Self::P720 => "1280 × 720 (HD)",
            Self::P480 => "854 × 480 (SD)",
        }
    }

    pub fn dimensions(self) -> (u32, u32) {
        match self {
            Self::P1080 => (1920, 1080),
            Self::P720 => (1280, 720),
            Self::P480 => (854, 480),
        }
    }

    pub fn from_index(idx: u32) -> Self {
        match idx {
            0 => Self::P1080,
            1 => Self::P720,
            _ => Self::P480,
        }
    }

    pub fn to_index(self) -> u32 {
        match self {
            Self::P1080 => 0,
            Self::P720 => 1,
            Self::P480 => 2,
        }
    }
}

/// Preferred H.264 video encoder selection strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EncoderPreference {
    Auto,
    HardwareVaapi,
    SoftwareX264,
    SoftwareOpenH264,
}

impl EncoderPreference {
    pub fn label(self) -> &'static str {
        match self {
            Self::Auto => "Automatic (prefer hardware VA-API)",
            Self::HardwareVaapi => "Hardware (VA-API H.264)",
            Self::SoftwareX264 => "Software (x264)",
            Self::SoftwareOpenH264 => "Software (OpenH264)",
        }
    }

    pub fn from_index(idx: u32) -> Self {
        match idx {
            0 => Self::Auto,
            1 => Self::HardwareVaapi,
            2 => Self::SoftwareX264,
            _ => Self::SoftwareOpenH264,
        }
    }

    pub fn to_index(self) -> u32 {
        match self {
            Self::Auto => 0,
            Self::HardwareVaapi => 1,
            Self::SoftwareX264 => 2,
            Self::SoftwareOpenH264 => 3,
        }
    }
}

/// Persistent user configuration stored under the XDG config directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub resolution: ResolutionPreset,
    pub fps: u32,
    pub bitrate_kbps: u32,
    pub audio_enabled: bool,
    pub encoder_preference: EncoderPreference,
    pub auto_discover_on_startup: bool,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            resolution: ResolutionPreset::P1080,
            fps: 30,
            bitrate_kbps: 6000,
            audio_enabled: true,
            encoder_preference: EncoderPreference::Auto,
            auto_discover_on_startup: false,
        }
    }
}

impl AppConfig {
    /// Validate configuration bounds so invalid values are caught early.
    pub fn validate(&self) -> AppResult<()> {
        if !(15..=60).contains(&self.fps) {
            return Err(AppError::Config(format!(
                "fps {} out of supported range (15..=60)",
                self.fps
            )));
        }
        if !(500..=25_000).contains(&self.bitrate_kbps) {
            return Err(AppError::Config(format!(
                "bitrate_kbps {} out of supported range (500..=25000)",
                self.bitrate_kbps
            )));
        }
        Ok(())
    }

    /// Resolve the XDG configuration file path (`$XDG_CONFIG_HOME/linuxcast/config.toml`).
    pub fn default_config_path() -> AppResult<PathBuf> {
        let dirs = ProjectDirs::from("org", "linuxcast", "LinuxCast").ok_or_else(|| {
            AppError::Config("unable to determine XDG configuration directory".to_string())
        })?;
        Ok(dirs.config_dir().join("config.toml"))
    }

    /// Load configuration from the default XDG path, returning defaults if the file does not exist.
    pub fn load() -> AppResult<Self> {
        let path = Self::default_config_path()?;
        Self::load_from_path(&path)
    }

    /// Save configuration to the default XDG path.
    pub fn save(&self) -> AppResult<()> {
        let path = Self::default_config_path()?;
        self.save_to_path(&path)
    }

    /// Load configuration from an explicit path.
    pub fn load_from_path(path: &Path) -> AppResult<Self> {
        if !path.exists() {
            debug!(?path, "config file not found; using defaults");
            return Ok(Self::default());
        }
        let raw = fs::read_to_string(path)?;
        let cfg: Self = toml::from_str(&raw)
            .map_err(|e| AppError::Config(format!("failed to parse {}: {e}", path.display())))?;
        cfg.validate()?;
        info!(?path, "loaded configuration");
        Ok(cfg)
    }

    /// Save configuration to an explicit path, creating parent directories if needed.
    pub fn save_to_path(&self, path: &Path) -> AppResult<()> {
        self.validate()?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let serialized = toml::to_string_pretty(self)
            .map_err(|e| AppError::Config(format!("failed to serialize config: {e}")))?;
        fs::write(path, serialized)?;
        debug!(?path, "saved configuration");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        let cfg = AppConfig::default();
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.resolution.dimensions(), (1920, 1080));
    }

    #[test]
    fn invalid_fps_and_bitrate_are_rejected() {
        let bad_fps = AppConfig {
            fps: 5,
            ..Default::default()
        };
        assert!(bad_fps.validate().is_err());

        let bad_bitrate = AppConfig {
            bitrate_kbps: 100,
            ..Default::default()
        };
        assert!(bad_bitrate.validate().is_err());
    }

    #[test]
    fn config_round_trip_to_temp_file() {
        let unique = format!(
            "linux-cast-test-{}-{}.toml",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let path = std::env::temp_dir().join(unique);

        let original = AppConfig {
            resolution: ResolutionPreset::P720,
            fps: 60,
            bitrate_kbps: 8000,
            audio_enabled: false,
            encoder_preference: EncoderPreference::SoftwareX264,
            auto_discover_on_startup: true,
        };

        original.save_to_path(&path).expect("save config");
        let loaded = AppConfig::load_from_path(&path).expect("load config");
        assert_eq!(original, loaded);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn missing_file_returns_defaults() {
        let path = std::env::temp_dir().join("linux-cast-nonexistent-config-12345.toml");
        let loaded = AppConfig::load_from_path(&path).expect("load missing config");
        assert_eq!(loaded, AppConfig::default());
    }
}
