use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde::Serialize;
use tokio::sync::{watch, Mutex};
use tokio::time::timeout;
use tracing::{debug, error, info, warn};
use zbus::{MatchRule, MessageStream, ObjectPath, OwnedObjectPath, OwnedVariant, Variant};

use crate::discovery::{DiscoveredPeer, DiscoveryManager};
use crate::error::{AppError, AppResult};

const NM_SERVICE: &str = "org.freedesktop.NetworkManager";
const NM_PATH: &str = "/org/freedesktop/NetworkManager";
const NM_IFACE: &str = "org.freedesktop.NetworkManager";
const NM_DEVICE_IFACE: &str = "org.freedesktop.NetworkManager.Device";
const NM_P2P_IFACE: &str = "org.freedesktop.NetworkManager.Device.WifiP2P";
const NM_ACTIVE_IFACE: &str = "org.freedesktop.NetworkManager.Connection.Active";
const NM_IP4_IFACE: &str = "org.freedesktop.NetworkManager.IP4Config";
const NM_DEVICE_TYPE_WIFI_P2P: u32 = 30;
const DBUS_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(45);

/// Wi-Fi Direct connection lifecycle states (Phase 3A).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum P2pConnectionState {
    Disconnected,
    Preparing,
    Connecting,
    Negotiating,
    GroupFormed,
    WaitingForAddress,
    Connected,
    Disconnecting,
    Failed { reason: String },
}

impl Default for P2pConnectionState {
    fn default() -> Self {
        Self::Disconnected
    }
}

impl fmt::Display for P2pConnectionState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disconnected => write!(f, "Disconnected"),
            Self::Preparing => write!(f, "Preparing"),
            Self::Connecting => write!(f, "Connecting"),
            Self::Negotiating => write!(f, "Negotiating"),
            Self::GroupFormed => write!(f, "GroupFormed"),
            Self::WaitingForAddress => write!(f, "WaitingForAddress"),
            Self::Connected => write!(f, "Connected"),
            Self::Disconnecting => write!(f, "Disconnecting"),
            Self::Failed { reason } => write!(f, "Failed({reason})"),
        }
    }
}

impl P2pConnectionState {
    pub fn label(&self) -> String {
        match self {
            Self::Disconnected => "Disconnected".to_string(),
            Self::Preparing => "Preparing Wi-Fi Direct…".to_string(),
            Self::Connecting => "Connecting to peer…".to_string(),
            Self::Negotiating => "Negotiating P2P / WPS…".to_string(),
            Self::GroupFormed => "Wi-Fi Direct group formed".to_string(),
            Self::WaitingForAddress => "Waiting for IP configuration…".to_string(),
            Self::Connected => "Connected (P2P IP ready)".to_string(),
            Self::Disconnecting => "Disconnecting…".to_string(),
            Self::Failed { reason } => format!("Failed: {reason}"),
        }
    }

    pub fn is_active_or_busy(&self) -> bool {
        !matches!(self, Self::Disconnected | Self::Failed { .. })
    }
}

/// Validated state machine for Wi-Fi Direct P2P connections.
#[derive(Debug, Default)]
pub struct P2pConnectionStateMachine {
    state: P2pConnectionState,
}

impl P2pConnectionStateMachine {
    pub fn new() -> Self {
        Self {
            state: P2pConnectionState::Disconnected,
        }
    }

    pub fn state(&self) -> &P2pConnectionState {
        &self.state
    }

    pub fn transition(&mut self, next: P2pConnectionState) -> AppResult<&P2pConnectionState> {
        let valid = match (&self.state, &next) {
            // Starting a new connection
            (
                P2pConnectionState::Disconnected | P2pConnectionState::Failed { .. },
                P2pConnectionState::Preparing,
            ) => true,
            // Forward progress
            (P2pConnectionState::Preparing, P2pConnectionState::Connecting) => true,
            (
                P2pConnectionState::Connecting,
                P2pConnectionState::Negotiating
                | P2pConnectionState::GroupFormed
                | P2pConnectionState::WaitingForAddress,
            ) => true,
            (
                P2pConnectionState::Negotiating,
                P2pConnectionState::GroupFormed | P2pConnectionState::WaitingForAddress,
            ) => true,
            (P2pConnectionState::GroupFormed, P2pConnectionState::WaitingForAddress) => true,
            (
                P2pConnectionState::WaitingForAddress | P2pConnectionState::GroupFormed,
                P2pConnectionState::Connected,
            ) => true,
            // Disconnecting from any active state
            (
                P2pConnectionState::Preparing
                | P2pConnectionState::Connecting
                | P2pConnectionState::Negotiating
                | P2pConnectionState::GroupFormed
                | P2pConnectionState::WaitingForAddress
                | P2pConnectionState::Connected,
                P2pConnectionState::Disconnecting,
            ) => true,
            (P2pConnectionState::Disconnecting, P2pConnectionState::Disconnected) => true,
            // Failure from any non-Disconnected state
            (_, P2pConnectionState::Failed { .. }) => true,
            // Reset
            (P2pConnectionState::Failed { .. }, P2pConnectionState::Disconnected) => true,
            // Idempotent same-state update
            (a, b) if a == b => true,
            _ => false,
        };

        if !valid {
            return Err(AppError::InvalidStateTransition {
                from: self.state.to_string(),
                event: next.to_string(),
            });
        }

        self.state = next;
        Ok(&self.state)
    }
}

/// Role of the local device in the formed Wi-Fi Direct group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum P2pGroupRole {
    GroupOwner,
    Client,
    Unknown,
}

impl P2pGroupRole {
    pub fn label(self) -> &'static str {
        match self {
            Self::GroupOwner => "Group Owner",
            Self::Client => "P2P Client",
            Self::Unknown => "Unknown",
        }
    }
}

/// Real IP configuration detected on the Wi-Fi Direct group interface.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct P2pIpInfo {
    pub interface: String,
    pub local_ip: String,
    pub prefix: u32,
    pub gateway: Option<String>,
    pub peer_ip: Option<String>,
    pub role: P2pGroupRole,
}

/// Events emitted by [`NmP2pConnectionManager`] to the UI.
#[derive(Debug, Clone)]
pub enum P2pConnectionEvent {
    StateChanged(P2pConnectionState),
    IpConfigured(P2pIpInfo),
    Error(String),
}

struct ActiveConnectionSession {
    active_conn_path: OwnedObjectPath,
    stop_tx: watch::Sender<bool>,
    conn: zbus::Connection,
    discovery: Option<Arc<DiscoveryManager>>,
    monitor_handle: Option<tokio::task::JoinHandle<()>>,
}

/// Manages real Wi-Fi Direct connections via NetworkManager's D-Bus API.
pub struct NmP2pConnectionManager {
    session: Arc<Mutex<Option<ActiveConnectionSession>>>,
    state_machine: Arc<Mutex<P2pConnectionStateMachine>>,
}

impl Default for NmP2pConnectionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl NmP2pConnectionManager {
    pub fn new() -> Self {
        Self {
            session: Arc::new(Mutex::new(None)),
            state_machine: Arc::new(Mutex::new(P2pConnectionStateMachine::new())),
        }
    }

    pub async fn current_state(&self) -> P2pConnectionState {
        self.state_machine.lock().await.state().clone()
    }

    /// Initiate a real Wi-Fi Direct connection to `peer`.
    /// Keeps `discovery` alive throughout the P2P connection (diagnostic experiment for
    /// NetworkManager `peer-not-found` behavior) and stops discovery only on disconnect/shutdown.
    pub async fn connect(
        &self,
        peer: DiscoveredPeer,
        discovery: Option<Arc<DiscoveryManager>>,
        ui_tx: async_channel::Sender<P2pConnectionEvent>,
    ) -> AppResult<()> {
        validate_peer(&peer)?;

        {
            let mut guard = self.session.lock().await;
            if guard.is_some() {
                return Err(AppError::ConnectionAlreadyInProgress);
            }
            let mut sm = self.state_machine.lock().await;
            sm.transition(P2pConnectionState::Preparing)?;
            let _ = ui_tx
                .send(P2pConnectionEvent::StateChanged(sm.state().clone()))
                .await;
            // Reserve slot immediately so concurrent calls cannot race
            let (dummy_tx, _) = watch::channel(false);
            *guard = Some(ActiveConnectionSession {
                active_conn_path: OwnedObjectPath::try_from("/").expect("root path"),
                stop_tx: dummy_tx,
                conn: timeout(DBUS_TIMEOUT, zbus::Connection::system())
                    .await
                    .map_err(|_| AppError::Timeout("connecting to system D-Bus".into()))??,
                discovery: discovery.clone(),
                monitor_handle: None,
            });
        }

        match self.connect_inner(peer, discovery, ui_tx.clone()).await {
            Ok(()) => Ok(()),
            Err(e) => {
                {
                    let mut guard = self.session.lock().await;
                    *guard = None;
                }
                let reason = e.to_string();
                let mut sm = self.state_machine.lock().await;
                let _ = sm.transition(P2pConnectionState::Failed {
                    reason: reason.clone(),
                });
                let _ = ui_tx
                    .send(P2pConnectionEvent::StateChanged(sm.state().clone()))
                    .await;
                let _ = ui_tx.send(P2pConnectionEvent::Error(reason)).await;
                Err(e)
            }
        }
    }

    async fn connect_inner(
        &self,
        peer: DiscoveredPeer,
        discovery: Option<Arc<DiscoveryManager>>,
        ui_tx: async_channel::Sender<P2pConnectionEvent>,
    ) -> AppResult<()> {
        let conn = timeout(DBUS_TIMEOUT, zbus::Connection::system())
            .await
            .map_err(|_| AppError::Timeout("connecting to system D-Bus".into()))??;

        let p2p_path = find_p2p_device(&conn).await?;
        ensure_peer_still_present(&conn, p2p_path.as_str(), &peer.id).await?;

        // Build NetworkManager wifi-p2p volatile connection settings
        let mut conn_section: HashMap<&str, Variant<'_>> = HashMap::new();
        let conn_id = format!("Wi-Fi P2P - {}", peer.name);
        conn_section.insert("type", Variant::from("wifi-p2p"));
        conn_section.insert("id", Variant::from(conn_id.as_str()));
        conn_section.insert("autoconnect", Variant::from(false));

        let mut p2p_section: HashMap<&str, Variant<'_>> = HashMap::new();
        if let Some(mac) = &peer.hw_address {
            p2p_section.insert("peer", Variant::from(mac.as_str()));
        }
        // Advertise our WFD Source IE (subelement 0: WFD Source, session available, port 7236, 200 Mbps)
        let source_wfd_ie: Vec<u8> = vec![0x00, 0x00, 0x06, 0x00, 0x10, 0x1C, 0x44, 0x00, 0xC8];
        p2p_section.insert("wfd-ies", Variant::from(source_wfd_ie));
        // 0 = default WPS mode supported by NetworkManager / wpa_supplicant
        p2p_section.insert("wps-method", Variant::from(0u32));

        let mut ipv4_section: HashMap<&str, Variant<'_>> = HashMap::new();
        ipv4_section.insert("method", Variant::from("auto"));

        let mut settings: HashMap<&str, HashMap<&str, Variant<'_>>> = HashMap::new();
        settings.insert("connection", conn_section);
        settings.insert("wifi-p2p", p2p_section);
        settings.insert("ipv4", ipv4_section);

        let mut opts: HashMap<&str, Variant<'_>> = HashMap::new();
        opts.insert("persist", Variant::from("volatile"));

        let specific_object = ObjectPath::try_from(peer.id.as_str())
            .map_err(|e| AppError::InvalidPeer(format!("invalid D-Bus object path: {e}")))?;

        // Subscribe to Device.StateChanged and PeerRemoved BEFORE activating
        let dev_state_rule = MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .sender(NM_SERVICE)
            .interface(NM_DEVICE_IFACE)
            .member("StateChanged")
            .path(p2p_path.as_str())
            .build()?;
        let mut dev_state_stream =
            MessageStream::for_match_rule(dev_state_rule, &conn, std::num::NonZeroUsize::new(32))
                .await?;

        let peer_removed_rule = MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .sender(NM_SERVICE)
            .interface(NM_P2P_IFACE)
            .member("PeerRemoved")
            .path(p2p_path.as_str())
            .build()?;
        let mut peer_removed_stream = MessageStream::for_match_rule(
            peer_removed_rule,
            &conn,
            std::num::NonZeroUsize::new(32),
        )
        .await?;

        self.set_state(P2pConnectionState::Connecting, &ui_tx).await;

        info!(
            peer = %peer.name,
            peer_path = %peer.id,
            p2p_device = %p2p_path,
            "calling AddAndActivateConnection2 (keeping P2P discovery active until group forms)"
        );
        let reply = timeout(
            DBUS_TIMEOUT,
            conn.call_method(
                Some(NM_SERVICE),
                NM_PATH,
                Some(NM_IFACE),
                "AddAndActivateConnection2",
                &(settings, p2p_path.as_ref(), specific_object, opts),
            ),
        )
        .await
        .map_err(|_| AppError::Timeout("NetworkManager AddAndActivateConnection2".into()))??;

        let (settings_path, active_conn_path, _result): (
            OwnedObjectPath,
            OwnedObjectPath,
            HashMap<String, OwnedVariant>,
        ) = reply.body().deserialize()?;

        info!(
            settings_path = %settings_path,
            active_conn = %active_conn_path,
            peer_path = %peer.id,
            "AddAndActivateConnection2 succeeded; monitoring activation"
        );

        let active_state_rule = MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .sender(NM_SERVICE)
            .interface(NM_ACTIVE_IFACE)
            .member("StateChanged")
            .path(active_conn_path.as_str())
            .build()?;
        let mut active_state_stream = MessageStream::for_match_rule(
            active_state_rule,
            &conn,
            std::num::NonZeroUsize::new(32),
        )
        .await?;

        let (stop_tx, mut stop_rx) = watch::channel(false);

        let session_ref = self.session.clone();
        let sm_ref = self.state_machine.clone();
        let conn_bg = conn.clone();
        let p2p_bg = p2p_path;
        let active_bg = active_conn_path.clone();
        let target_peer_path = peer.id;
        let discovery_bg = discovery.clone();

        let monitor_handle = tokio::spawn(async move {
            let deadline = tokio::time::sleep(CONNECT_TIMEOUT);
            tokio::pin!(deadline);
            let mut connected = false;
            let mut group_formed = false;
            let mut group_iface: Option<String> = None;

            loop {
                tokio::select! {
                    _ = &mut deadline, if !connected => {
                        let reason = "Timed out waiting for Wi-Fi Direct group/IP".to_string();
                        warn!(peer_path = %target_peer_path, "{reason}");
                        let _ = deactivate_connection(&conn_bg, active_bg.as_str()).await;
                        emit_state(&sm_ref, P2pConnectionState::Failed { reason: reason.clone() }, &ui_tx).await;
                        let _ = ui_tx.send(P2pConnectionEvent::Error(reason)).await;
                        break;
                    }
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            debug!("P2P connection monitor stopping on disconnect request");
                            break;
                        }
                    }
                    maybe_msg = peer_removed_stream.next() => {
                        if let Some(Ok(msg)) = maybe_msg {
                            if let Ok(removed_path) = msg.body().deserialize::<OwnedObjectPath>() {
                                let discovery_active = match &discovery_bg {
                                    Some(d) => d.is_running().await,
                                    None => false,
                                };
                                info!(
                                    removed_peer = %removed_path,
                                    target_peer = %target_peer_path,
                                    group_formed,
                                    connected,
                                    discovery_active,
                                    "PeerRemoved observed during connection"
                                );
                                if removed_path.as_str() == target_peer_path && !group_formed {
                                    let reason = format!(
                                        "Target peer disappeared before group formation ({removed_path})"
                                    );
                                    error!(peer_path = %target_peer_path, "{reason}");
                                    let _ = deactivate_connection(&conn_bg, active_bg.as_str()).await;
                                    emit_state(&sm_ref, P2pConnectionState::Failed { reason: reason.clone() }, &ui_tx).await;
                                    let _ = ui_tx.send(P2pConnectionEvent::Error(reason)).await;
                                    break;
                                }
                            }
                        }
                    }
                    maybe_msg = dev_state_stream.next() => {
                        if let Some(Ok(msg)) = maybe_msg {
                            if let Ok((new_state, old_state, reason_code)) =
                                msg.body().deserialize::<(u32, u32, u32)>()
                            {
                                info!(old_state, new_state, reason_code, p2p_device = %p2p_bg, "NM P2P Device StateChanged");
                                match new_state {
                                    40 => emit_state(&sm_ref, P2pConnectionState::Preparing, &ui_tx).await,
                                    50 => emit_state(&sm_ref, P2pConnectionState::Connecting, &ui_tx).await,
                                    60 => emit_state(&sm_ref, P2pConnectionState::Negotiating, &ui_tx).await,
                                    70 => {
                                        group_formed = true;
                                        if let Some(iface) = get_str_prop(&conn_bg, p2p_bg.as_str(), NM_DEVICE_IFACE, "IpInterface").await {
                                            info!(interface = %iface, "P2P group interface created");
                                            group_iface = Some(iface);
                                        }
                                        emit_state(&sm_ref, P2pConnectionState::GroupFormed, &ui_tx).await;
                                        emit_state(&sm_ref, P2pConnectionState::WaitingForAddress, &ui_tx).await;
                                    }
                                    80 | 90 => emit_state(&sm_ref, P2pConnectionState::WaitingForAddress, &ui_tx).await,
                                    100 => {
                                        match fetch_ip_info(&conn_bg, p2p_bg.as_str(), active_bg.as_str()).await {
                                            Ok(ip_info) => {
                                                connected = true;
                                                group_formed = true;
                                                group_iface = Some(ip_info.interface.clone());
                                                let discovery_active = match &discovery_bg {
                                                    Some(d) => d.is_running().await,
                                                    None => false,
                                                };
                                                info!(
                                                    interface = %ip_info.interface,
                                                    local_ip = %ip_info.local_ip,
                                                    prefix = ip_info.prefix,
                                                    peer_ip = ?ip_info.peer_ip,
                                                    role = ?ip_info.role,
                                                    discovery_active,
                                                    "Wi-Fi Direct P2P connected with verified IP (keeping discovery alive)"
                                                );
                                                emit_state(&sm_ref, P2pConnectionState::Connected, &ui_tx).await;
                                                let _ = ui_tx.send(P2pConnectionEvent::IpConfigured(ip_info)).await;
                                            }
                                            Err(e) => {
                                                let reason = format!("Group activated but IP detection failed: {e}");
                                                error!(error = %e, "{reason}");
                                                emit_state(&sm_ref, P2pConnectionState::Failed { reason: reason.clone() }, &ui_tx).await;
                                                let _ = ui_tx.send(P2pConnectionEvent::Error(reason)).await;
                                                break;
                                            }
                                        }
                                    }
                                    110 => emit_state(&sm_ref, P2pConnectionState::Disconnecting, &ui_tx).await,
                                    120 => {
                                        let reason = format!("Wi-Fi Direct negotiation/connection failed (NM reason {reason_code})");
                                        error!(reason_code, "{reason}");
                                        emit_state(&sm_ref, P2pConnectionState::Failed { reason: reason.clone() }, &ui_tx).await;
                                        let _ = ui_tx.send(P2pConnectionEvent::Error(reason)).await;
                                        break;
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                    maybe_msg = active_state_stream.next() => {
                        if let Some(Ok(msg)) = maybe_msg {
                            if let Ok((state, reason_code)) = msg.body().deserialize::<(u32, u32)>() {
                                info!(state, reason_code, active_conn = %active_bg, "NM ActiveConnection StateChanged");
                                if state == 4 {
                                    if let Some(iface) = group_iface.take() {
                                        info!(interface = %iface, "P2P group interface deactivated/removed");
                                    }
                                    if connected {
                                        emit_state(&sm_ref, P2pConnectionState::Disconnected, &ui_tx).await;
                                    } else {
                                        let reason = format!("Connection deactivated before completion (NM reason {reason_code})");
                                        error!(reason_code, "{reason}");
                                        emit_state(&sm_ref, P2pConnectionState::Failed { reason: reason.clone() }, &ui_tx).await;
                                        let _ = ui_tx.send(P2pConnectionEvent::Error(reason)).await;
                                    }
                                    break;
                                }
                            }
                        }
                    }
                }
            }

            let mut guard = session_ref.lock().await;
            *guard = None;
        });

        {
            let mut guard = self.session.lock().await;
            *guard = Some(ActiveConnectionSession {
                active_conn_path,
                stop_tx,
                conn,
                discovery,
                monitor_handle: Some(monitor_handle),
            });
        }

        Ok(())
    }

    async fn set_state(
        &self,
        next: P2pConnectionState,
        ui_tx: &async_channel::Sender<P2pConnectionEvent>,
    ) {
        emit_state(&self.state_machine, next, ui_tx).await;
    }

    /// Disconnect the active Wi-Fi Direct group/connection cleanly and stop discovery if attached.
    /// Always transitions the P2P state machine back to `Disconnected` upon cleanup.
    pub async fn disconnect(
        &self,
        ui_tx: Option<&async_channel::Sender<P2pConnectionEvent>>,
    ) -> AppResult<()> {
        let session = {
            let mut guard = self.session.lock().await;
            guard.take()
        };

        if let Some(s) = session {
            info!(active_conn = %s.active_conn_path, "disconnecting Wi-Fi Direct P2P session");
            {
                let mut sm = self.state_machine.lock().await;
                let _ = sm.transition(P2pConnectionState::Disconnecting);
                if let Some(tx) = ui_tx {
                    let _ = tx
                        .send(P2pConnectionEvent::StateChanged(sm.state().clone()))
                        .await;
                }
            }

            let _ = s.stop_tx.send(true);
            if let Some(handle) = s.monitor_handle {
                let _ = timeout(Duration::from_secs(2), handle).await;
            }

            if s.active_conn_path.as_str() != "/" {
                deactivate_connection(&s.conn, s.active_conn_path.as_str()).await?;
            }
            if let Some(disc) = &s.discovery {
                if disc.is_running().await {
                    info!("stopping P2P discovery during explicit disconnect/shutdown");
                    if let Err(e) = disc.stop().await {
                        warn!(error = %e, "failed to stop P2P discovery during disconnect");
                    }
                }
            }

            {
                let mut sm = self.state_machine.lock().await;
                if sm.transition(P2pConnectionState::Disconnected).is_err() {
                    sm.state = P2pConnectionState::Disconnected;
                }
                if let Some(tx) = ui_tx {
                    let _ = tx
                        .send(P2pConnectionEvent::StateChanged(sm.state().clone()))
                        .await;
                }
            }
            info!("disconnected Wi-Fi Direct P2P session; state reset to Disconnected");
        } else {
            let mut sm = self.state_machine.lock().await;
            if *sm.state() != P2pConnectionState::Disconnected {
                info!(prev_state = %sm.state(), "resetting idle P2P state machine to Disconnected");
                sm.state = P2pConnectionState::Disconnected;
                if let Some(tx) = ui_tx {
                    let _ = tx
                        .send(P2pConnectionEvent::StateChanged(sm.state().clone()))
                        .await;
                }
            }
        }
        Ok(())
    }

    /// Shutdown hook for application exit.
    pub async fn shutdown(&self) {
        if let Err(e) = self.disconnect(None).await {
            error!(error = %e, "failed to disconnect P2P session on shutdown");
        }
    }
}

async fn emit_state(
    sm: &Arc<Mutex<P2pConnectionStateMachine>>,
    next: P2pConnectionState,
    ui_tx: &async_channel::Sender<P2pConnectionEvent>,
) {
    let mut guard = sm.lock().await;
    if guard.transition(next.clone()).is_ok() {
        let _ = ui_tx
            .send(P2pConnectionEvent::StateChanged(guard.state().clone()))
            .await;
    } else {
        // Force-sync in case NetworkManager skipped an intermediate state
        guard.state = next;
        let _ = ui_tx
            .send(P2pConnectionEvent::StateChanged(guard.state().clone()))
            .await;
    }
}

fn validate_peer(peer: &DiscoveredPeer) -> AppResult<()> {
    if !peer.id.starts_with("/org/freedesktop/NetworkManager/") {
        return Err(AppError::InvalidPeer(format!(
            "unexpected peer object path: {}",
            peer.id
        )));
    }
    if peer.hw_address.as_deref().unwrap_or("").trim().is_empty() {
        return Err(AppError::InvalidPeer(
            "peer does not expose a hardware MAC address".to_string(),
        ));
    }
    Ok(())
}

async fn find_p2p_device(conn: &zbus::Connection) -> AppResult<OwnedObjectPath> {
    let reply = timeout(
        DBUS_TIMEOUT,
        conn.call_method(Some(NM_SERVICE), NM_PATH, Some(NM_IFACE), "GetDevices", &()),
    )
    .await
    .map_err(|_| AppError::Timeout("NetworkManager GetDevices".into()))??;

    let devices: Vec<OwnedObjectPath> = reply.body().deserialize()?;
    for dev_path in devices {
        if let Ok(Ok(msg)) = timeout(
            DBUS_TIMEOUT,
            conn.call_method(
                Some(NM_SERVICE),
                dev_path.as_str(),
                Some("org.freedesktop.DBus.Properties"),
                "Get",
                &(NM_DEVICE_IFACE, "DeviceType"),
            ),
        )
        .await
        {
            if let Ok(val) = msg.body().deserialize::<OwnedVariant>() {
                if u32::try_from(val) == Ok(NM_DEVICE_TYPE_WIFI_P2P) {
                    return Ok(dev_path);
                }
            }
        }
    }
    Err(AppError::NoP2pDevice)
}

async fn ensure_peer_still_present(
    conn: &zbus::Connection,
    p2p_path: &str,
    peer_id: &str,
) -> AppResult<()> {
    let reply = timeout(
        DBUS_TIMEOUT,
        conn.call_method(
            Some(NM_SERVICE),
            p2p_path,
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &(NM_P2P_IFACE, "Peers"),
        ),
    )
    .await
    .map_err(|_| AppError::Timeout("reading WifiP2P.Peers".into()))??;

    let val: OwnedVariant = reply.body().deserialize()?;
    let peers = Vec::<OwnedObjectPath>::try_from(val).unwrap_or_default();
    if peers.iter().any(|p| p.as_str() == peer_id) {
        Ok(())
    } else {
        Err(AppError::PeerUnavailable(peer_id.to_string()))
    }
}

async fn deactivate_connection(conn: &zbus::Connection, active_path: &str) -> AppResult<()> {
    let obj = ObjectPath::try_from(active_path)
        .map_err(|e| AppError::ConnectionFailed(format!("invalid active path: {e}")))?;
    match timeout(
        DBUS_TIMEOUT,
        conn.call_method(
            Some(NM_SERVICE),
            NM_PATH,
            Some(NM_IFACE),
            "DeactivateConnection",
            &(obj,),
        ),
    )
    .await
    {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => {
            debug!(error = %e, "DeactivateConnection returned error (may already be deactivated)");
            Ok(())
        }
        Err(_) => Err(AppError::Timeout(
            "NetworkManager DeactivateConnection".into(),
        )),
    }
}

async fn fetch_ip_info(
    conn: &zbus::Connection,
    p2p_path: &str,
    active_conn_path: &str,
) -> AppResult<P2pIpInfo> {
    let iface = get_str_prop(conn, p2p_path, NM_DEVICE_IFACE, "IpInterface")
        .await
        .or(get_str_prop(conn, p2p_path, NM_DEVICE_IFACE, "Interface").await)
        .unwrap_or_else(|| "p2p".to_string());

    let ip4_path = get_obj_prop(conn, active_conn_path, NM_ACTIVE_IFACE, "Ip4Config")
        .await
        .or(get_obj_prop(conn, p2p_path, NM_DEVICE_IFACE, "Ip4Config").await)
        .ok_or_else(|| AppError::ConnectionFailed("No IP4Config object exposed".into()))?;

    let addr_reply = timeout(
        DBUS_TIMEOUT,
        conn.call_method(
            Some(NM_SERVICE),
            ip4_path.as_str(),
            Some("org.freedesktop.DBus.Properties"),
            "GetAll",
            &(NM_IP4_IFACE,),
        ),
    )
    .await
    .map_err(|_| AppError::Timeout("reading IP4Config".into()))??;

    let props: HashMap<String, OwnedVariant> = addr_reply.body().deserialize()?;
    let (local_ip, prefix, gateway) = parse_ip4_props(&props)?;

    let (role, peer_ip) = if let Some(gw) = &gateway {
        if gw != &local_ip {
            (P2pGroupRole::Client, Some(gw.clone()))
        } else {
            let remote = read_dhcp_lease_ip(&iface).or_else(|| read_arp_peer_ip(&iface, &local_ip));
            (P2pGroupRole::GroupOwner, remote)
        }
    } else {
        let remote = read_dhcp_lease_ip(&iface).or_else(|| read_arp_peer_ip(&iface, &local_ip));
        (P2pGroupRole::GroupOwner, remote)
    };

    Ok(P2pIpInfo {
        interface: iface,
        local_ip,
        prefix,
        gateway,
        peer_ip,
        role,
    })
}

async fn get_str_prop(
    conn: &zbus::Connection,
    path: &str,
    iface: &str,
    prop: &str,
) -> Option<String> {
    let msg = timeout(
        DBUS_TIMEOUT,
        conn.call_method(
            Some(NM_SERVICE),
            path,
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &(iface, prop),
        ),
    )
    .await
    .ok()?
    .ok()?;
    let val: OwnedVariant = msg.body().deserialize().ok()?;
    String::try_from(val).ok().filter(|s| !s.is_empty())
}

async fn get_obj_prop(
    conn: &zbus::Connection,
    path: &str,
    iface: &str,
    prop: &str,
) -> Option<OwnedObjectPath> {
    let msg = timeout(
        DBUS_TIMEOUT,
        conn.call_method(
            Some(NM_SERVICE),
            path,
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &(iface, prop),
        ),
    )
    .await
    .ok()?
    .ok()?;
    let val: OwnedVariant = msg.body().deserialize().ok()?;
    let obj = OwnedObjectPath::try_from(val).ok()?;
    if obj.as_str() == "/" {
        None
    } else {
        Some(obj)
    }
}

/// Parse `AddressData` and `Gateway` from `org.freedesktop.NetworkManager.IP4Config` properties.
pub fn parse_ip4_props(
    props: &HashMap<String, OwnedVariant>,
) -> AppResult<(String, u32, Option<String>)> {
    let gateway = props
        .get("Gateway")
        .and_then(|v| String::try_from(v.clone()).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let addr_data = props
        .get("AddressData")
        .and_then(|v| Vec::<HashMap<String, OwnedVariant>>::try_from(v.clone()).ok())
        .unwrap_or_default();

    let first = addr_data
        .first()
        .ok_or_else(|| AppError::ConnectionFailed("IP4Config AddressData is empty".into()))?;

    let address = first
        .get("address")
        .and_then(|v| String::try_from(v.clone()).ok())
        .ok_or_else(|| AppError::ConnectionFailed("IP4Config missing address".into()))?;

    let prefix = first
        .get("prefix")
        .and_then(|v| u32::try_from(v.clone()).ok())
        .unwrap_or(24);

    Ok((address, prefix, gateway))
}

/// Read NetworkManager's dnsmasq lease file for `interface` if readable.
pub fn read_dhcp_lease_ip(interface: &str) -> Option<String> {
    let path = format!("/var/lib/NetworkManager/dnsmasq-{interface}.leases");
    let contents = std::fs::read_to_string(&path).ok()?;
    parse_dnsmasq_leases(&contents)
}

/// Parse a dnsmasq lease file and return the first leased IPv4 address.
pub fn parse_dnsmasq_leases(contents: &str) -> Option<String> {
    for line in contents.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        // Format: <expiry> <mac> <ip> <hostname> <client-id>
        if cols.len() >= 3 && !cols[2].is_empty() {
            return Some(cols[2].to_string());
        }
    }
    None
}

/// Read `/proc/net/arp` to find a real peer IP on `interface` (used when we are Group Owner).
pub fn read_arp_peer_ip(interface: &str, local_ip: &str) -> Option<String> {
    let contents = std::fs::read_to_string("/proc/net/arp").ok()?;
    parse_arp_table(&contents, interface, local_ip)
}

/// Parse `/proc/net/arp` text for an active neighbor on `interface` different from `local_ip`.
pub fn parse_arp_table(contents: &str, interface: &str, local_ip: &str) -> Option<String> {
    for line in contents.lines().skip(1) {
        let cols: Vec<&str> = line.split_whitespace().collect();
        // Format: IP_address HW_type Flags HW_address Mask Device
        if cols.len() >= 6 && cols[5] == interface && cols[0] != local_ip && cols[2] != "0x0" {
            return Some(cols[0].to_string());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn p2p_state_machine_happy_path() {
        let mut sm = P2pConnectionStateMachine::new();
        assert_eq!(sm.state(), &P2pConnectionState::Disconnected);

        sm.transition(P2pConnectionState::Preparing).unwrap();
        sm.transition(P2pConnectionState::Connecting).unwrap();
        sm.transition(P2pConnectionState::Negotiating).unwrap();
        sm.transition(P2pConnectionState::GroupFormed).unwrap();
        sm.transition(P2pConnectionState::WaitingForAddress)
            .unwrap();
        sm.transition(P2pConnectionState::Connected).unwrap();
        assert!(sm.state().is_active_or_busy());

        sm.transition(P2pConnectionState::Disconnecting).unwrap();
        sm.transition(P2pConnectionState::Disconnected).unwrap();
        assert!(!sm.state().is_active_or_busy());
    }

    #[test]
    fn p2p_state_machine_rejects_jump_to_connected() {
        let mut sm = P2pConnectionStateMachine::new();
        let err = sm.transition(P2pConnectionState::Connected).unwrap_err();
        assert!(matches!(err, AppError::InvalidStateTransition { .. }));
    }

    #[test]
    fn parses_ip4_config_and_arp_table() {
        let mut addr_entry = HashMap::new();
        addr_entry.insert(
            "address".to_string(),
            OwnedVariant::try_from(Variant::from("10.42.0.1")).unwrap(),
        );
        addr_entry.insert(
            "prefix".to_string(),
            OwnedVariant::try_from(Variant::from(24u32)).unwrap(),
        );

        let mut props = HashMap::new();
        props.insert(
            "AddressData".to_string(),
            OwnedVariant::try_from(Variant::from(vec![addr_entry])).unwrap(),
        );
        props.insert(
            "Gateway".to_string(),
            OwnedVariant::try_from(Variant::from("")).unwrap(),
        );

        let (ip, prefix, gw) = parse_ip4_props(&props).unwrap();
        assert_eq!(ip, "10.42.0.1");
        assert_eq!(prefix, 24);
        assert!(gw.is_none());

        let arp = "\
IP address       HW type     Flags       HW address            Mask     Device
10.42.0.55       0x1         0x2         aa:bb:cc:dd:ee:ff     *        p2p-wlp0s20f3-0
";
        assert_eq!(
            parse_arp_table(arp, "p2p-wlp0s20f3-0", "10.42.0.1").as_deref(),
            Some("10.42.0.55")
        );
    }

    #[tokio::test]
    async fn disconnect_with_none_ui_tx_resets_connected_state_to_disconnected() {
        let mgr = NmP2pConnectionManager::new();
        {
            let mut sm = mgr.state_machine.lock().await;
            sm.transition(P2pConnectionState::Preparing).unwrap();
            sm.transition(P2pConnectionState::Connecting).unwrap();
            sm.transition(P2pConnectionState::GroupFormed).unwrap();
            sm.transition(P2pConnectionState::Connected).unwrap();
        }
        assert_eq!(mgr.current_state().await, P2pConnectionState::Connected);

        // Regression: CastingSession::cleanup calls disconnect(None); must reset to Disconnected
        mgr.disconnect(None).await.unwrap();
        assert_eq!(mgr.current_state().await, P2pConnectionState::Disconnected);

        // Next session must be able to enter Preparing from Disconnected
        let mut sm = mgr.state_machine.lock().await;
        sm.transition(P2pConnectionState::Preparing).unwrap();
        assert_eq!(sm.state(), &P2pConnectionState::Preparing);
    }
}
