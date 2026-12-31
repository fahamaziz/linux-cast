use thiserror::Error;

/// Typed application error covering configuration, state transitions, D-Bus, and media subsystems.
#[derive(Debug, Error)]
pub enum AppError {
    #[error("configuration error: {0}")]
    Config(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid state transition from {from} on event {event}")]
    InvalidStateTransition { from: String, event: String },

    #[error("D-Bus error: {0}")]
    DBus(#[from] zbus::Error),

    #[error("GStreamer initialization error: {0}")]
    GStreamerInit(String),

    #[error("NetworkManager is unavailable on the system D-Bus")]
    NetworkManagerUnavailable,

    #[error("Wi-Fi is disabled in NetworkManager")]
    WifiDisabled,

    #[error("no Wi-Fi Direct (P2P) capable device found")]
    NoP2pDevice,

    #[error("discovery is already running")]
    DiscoveryAlreadyRunning,

    #[error("operation timed out: {0}")]
    Timeout(String),

    #[error("invalid peer: {0}")]
    InvalidPeer(String),

    #[error("peer is no longer available: {0}")]
    PeerUnavailable(String),

    #[error("a Wi-Fi Direct connection attempt is already in progress")]
    ConnectionAlreadyInProgress,

    #[error("Wi-Fi Direct connection failed: {0}")]
    ConnectionFailed(String),

    #[error("screen capture permission denied or cancelled by user")]
    PermissionDenied,

    #[error("screen capture error: {0}")]
    CaptureFailed(String),

    #[error("media pipeline error: {0}")]
    PipelineFailed(String),
}

pub type AppResult<T> = Result<T, AppError>;
