use async_trait::async_trait;
use serde::Serialize;

use crate::error::AppResult;

/// Wi-Fi Display (WFD) device role decoded from WFD Information Elements (subelement ID 0).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum WfdRole {
    Source,
    PrimarySink,
    SecondarySink,
    DualRole,
}

impl WfdRole {
    pub fn label(self) -> &'static str {
        match self {
            Self::Source => "WFD Source",
            Self::PrimarySink => "Miracast Primary Sink",
            Self::SecondarySink => "Miracast Secondary Sink",
            Self::DualRole => "Miracast Dual-Role",
        }
    }

    pub fn is_sink(self) -> bool {
        matches!(
            self,
            Self::PrimarySink | Self::SecondarySink | Self::DualRole
        )
    }
}

/// Decoded WFD Device Information subelement (when advertised by the peer).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WfdDeviceInfo {
    pub role: WfdRole,
    pub session_available: bool,
    pub control_port: u16,
    pub max_throughput_mbps: u16,
}

/// Connection/availability state of a discovered peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum PeerConnectionState {
    Discovered,
    Connecting,
    Connected,
    Unavailable,
}

impl PeerConnectionState {
    pub fn label(self) -> &'static str {
        match self {
            Self::Discovered => "Available",
            Self::Connecting => "Connecting",
            Self::Connected => "Connected",
            Self::Unavailable => "Unavailable",
        }
    }
}

/// A real wireless display/P2P peer discovered by a [`DisplayProvider`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DiscoveredPeer {
    /// Canonical provider-scoped identifier (e.g. D-Bus object path).
    pub id: String,
    /// Provider name (e.g. "NetworkManager Wi-Fi Direct").
    pub provider: String,
    /// Human-readable device name reported by the peer.
    pub name: String,
    /// Hardware MAC address if exposed by the backend.
    pub hw_address: Option<String>,
    /// Manufacturer string if exposed.
    pub manufacturer: Option<String>,
    /// Model string if exposed.
    pub model: Option<String>,
    /// Raw WFD Information Elements bytes, if advertised.
    pub wfd_ies: Vec<u8>,
    /// Parsed WFD Device Information subelement, if present and valid.
    pub wfd_info: Option<WfdDeviceInfo>,
    /// Signal strength percentage (0..=100) if reported.
    pub signal_strength: Option<u8>,
    /// Current connection state.
    pub connection_state: PeerConnectionState,
}

impl DiscoveredPeer {
    /// Returns true only when the peer advertises WFD IEs (does not assume all P2P peers are Miracast).
    pub fn has_wfd_support(&self) -> bool {
        !self.wfd_ies.is_empty()
    }

    /// Returns true if WFD IEs explicitly advertise a sink role.
    pub fn is_miracast_sink(&self) -> bool {
        self.wfd_info
            .as_ref()
            .map(|info| info.role.is_sink())
            .unwrap_or(false)
    }

    /// Deduplication key: prefers normalized MAC address when available, otherwise `id`.
    pub fn dedup_key(&self) -> String {
        if let Some(mac) = &self.hw_address {
            let trimmed = mac.trim();
            if !trimmed.is_empty() {
                return format!("mac:{}", trimmed.to_ascii_lowercase());
            }
        }
        format!("id:{}", self.id)
    }
}

/// Low-level events emitted by a [`DisplayProvider`].
#[derive(Debug, Clone)]
pub enum ProviderEvent {
    PeerUpserted(DiscoveredPeer),
    PeerRemoved { id: String },
    Stopped { reason: Option<String> },
    Error(String),
}

/// Abstraction for discovery backends (Wi-Fi Direct now; MICE / Chromecast in future phases).
#[async_trait]
pub trait DisplayProvider: Send + Sync {
    fn name(&self) -> &'static str;

    /// Begin active discovery and emit [`ProviderEvent`]s to `tx`.
    async fn start_discovery(&self, tx: async_channel::Sender<ProviderEvent>) -> AppResult<()>;

    /// Stop active discovery cleanly.
    async fn stop_discovery(&self) -> AppResult<()>;
}
