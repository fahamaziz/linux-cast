use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use tokio::sync::{watch, Mutex};
use tokio::time::timeout;
use tracing::{debug, info, warn};
use zbus::{MatchRule, MessageStream, OwnedObjectPath, OwnedVariant, Variant};

use crate::discovery::provider::{
    DiscoveredPeer, DisplayProvider, PeerConnectionState, ProviderEvent, WfdDeviceInfo, WfdRole,
};
use crate::error::{AppError, AppResult};

const NM_SERVICE: &str = "org.freedesktop.NetworkManager";
const NM_PATH: &str = "/org/freedesktop/NetworkManager";
const NM_IFACE: &str = "org.freedesktop.NetworkManager";
const NM_DEVICE_IFACE: &str = "org.freedesktop.NetworkManager.Device";
const NM_P2P_IFACE: &str = "org.freedesktop.NetworkManager.Device.WifiP2P";
const NM_PEER_IFACE: &str = "org.freedesktop.NetworkManager.WifiP2PPeer";
const NM_DEVICE_TYPE_WIFI_P2P: u32 = 30;
const DBUS_TIMEOUT: Duration = Duration::from_secs(5);

struct ActiveSession {
    stop_tx: watch::Sender<bool>,
    p2p_path: OwnedObjectPath,
    conn: zbus::Connection,
}

/// Real Wi-Fi Direct peer discovery provider backed by NetworkManager's D-Bus API.
pub struct NmWifiP2pProvider {
    active: Arc<Mutex<Option<ActiveSession>>>,
}

impl Default for NmWifiP2pProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl NmWifiP2pProvider {
    pub fn new() -> Self {
        Self {
            active: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait]
impl DisplayProvider for NmWifiP2pProvider {
    fn name(&self) -> &'static str {
        "NetworkManager Wi-Fi Direct"
    }

    async fn start_discovery(&self, tx: async_channel::Sender<ProviderEvent>) -> AppResult<()> {
        let mut guard = self.active.lock().await;
        if guard.is_some() {
            return Err(AppError::DiscoveryAlreadyRunning);
        }

        let conn = timeout(DBUS_TIMEOUT, zbus::Connection::system())
            .await
            .map_err(|_| AppError::Timeout("connecting to system D-Bus".into()))??;

        ensure_nm_available(&conn).await?;
        ensure_wireless_enabled(&conn).await?;
        let p2p_path = find_p2p_device(&conn).await?;

        info!(path = %p2p_path, "located NetworkManager Wi-Fi P2P device");

        // Subscribe to signals BEFORE reading initial Peers and calling StartFind
        let peer_added_rule = MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .sender(NM_SERVICE)
            .interface(NM_P2P_IFACE)
            .member("PeerAdded")
            .path(p2p_path.as_str())
            .build()?;

        let peer_removed_rule = MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .sender(NM_SERVICE)
            .interface(NM_P2P_IFACE)
            .member("PeerRemoved")
            .path(p2p_path.as_str())
            .build()?;

        let device_removed_rule = MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .sender(NM_SERVICE)
            .interface(NM_IFACE)
            .member("DeviceRemoved")
            .path(NM_PATH)
            .build()?;

        let nm_owner_rule = MatchRule::builder()
            .msg_type(zbus::message::Type::Signal)
            .sender("org.freedesktop.DBus")
            .interface("org.freedesktop.DBus")
            .member("NameOwnerChanged")
            .arg(0, NM_SERVICE)
            .build()?;

        let mut peer_added_stream =
            MessageStream::for_match_rule(peer_added_rule, &conn, std::num::NonZeroUsize::new(64))
                .await?;
        let mut peer_removed_stream = MessageStream::for_match_rule(
            peer_removed_rule,
            &conn,
            std::num::NonZeroUsize::new(64),
        )
        .await?;
        let mut device_removed_stream = MessageStream::for_match_rule(
            device_removed_rule,
            &conn,
            std::num::NonZeroUsize::new(16),
        )
        .await?;
        let mut nm_owner_stream =
            MessageStream::for_match_rule(nm_owner_rule, &conn, std::num::NonZeroUsize::new(16))
                .await?;

        // Retrieve initial Peers so peers discovered prior to signal subscription are not missed
        match fetch_initial_peers(&conn, p2p_path.as_str()).await {
            Ok(initial_paths) => {
                debug!(count = initial_paths.len(), "fetched initial P2P peers");
                for peer_path in initial_paths {
                    match query_peer_properties(&conn, peer_path.as_str()).await {
                        Ok(peer) => {
                            let _ = tx.send(ProviderEvent::PeerUpserted(peer)).await;
                        }
                        Err(e) => {
                            warn!(path = %peer_path, error = %e, "failed to query initial peer");
                        }
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "failed to read initial Peers property");
            }
        }

        // Start active P2P scan with empty a{sv} options dictionary
        let empty_opts: HashMap<&str, Variant<'_>> = HashMap::new();
        timeout(
            DBUS_TIMEOUT,
            conn.call_method(
                Some(NM_SERVICE),
                p2p_path.as_str(),
                Some(NM_P2P_IFACE),
                "StartFind",
                &(empty_opts,),
            ),
        )
        .await
        .map_err(|_| AppError::Timeout("NetworkManager WifiP2P.StartFind".into()))??;

        info!(path = %p2p_path, "started NetworkManager Wi-Fi P2P discovery");

        let (stop_tx, mut stop_rx) = watch::channel(false);
        *guard = Some(ActiveSession {
            stop_tx,
            p2p_path: p2p_path.clone(),
            conn: conn.clone(),
        });

        let active_ref = self.active.clone();
        let watched_p2p = p2p_path;
        let task_conn = conn;

        tokio::spawn(async move {
            let mut stop_reason: Option<String> = None;

            loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            debug!("P2P discovery stop requested");
                            break;
                        }
                    }
                    maybe_msg = peer_added_stream.next() => {
                        match maybe_msg {
                            Some(Ok(msg)) => {
                                if let Ok(peer_path) = msg.body().deserialize::<OwnedObjectPath>() {
                                    info!(path = %peer_path, "PeerAdded signal received");
                                    match query_peer_properties(&task_conn, peer_path.as_str()).await {
                                        Ok(peer) => {
                                            let _ = tx.send(ProviderEvent::PeerUpserted(peer)).await;
                                        }
                                        Err(e) => {
                                            warn!(path = %peer_path, error = %e, "failed to read added peer");
                                        }
                                    }
                                }
                            }
                            Some(Err(e)) => {
                                warn!(error = %e, "PeerAdded stream error");
                            }
                            None => break,
                        }
                    }
                    maybe_msg = peer_removed_stream.next() => {
                        match maybe_msg {
                            Some(Ok(msg)) => {
                                if let Ok(peer_path) = msg.body().deserialize::<OwnedObjectPath>() {
                                    info!(path = %peer_path, "PeerRemoved signal received");
                                    let _ = tx.send(ProviderEvent::PeerRemoved {
                                        id: peer_path.to_string(),
                                    }).await;
                                }
                            }
                            Some(Err(e)) => {
                                warn!(error = %e, "PeerRemoved stream error");
                            }
                            None => break,
                        }
                    }
                    maybe_msg = device_removed_stream.next() => {
                        if let Some(Ok(msg)) = maybe_msg {
                            if let Ok(removed_path) = msg.body().deserialize::<OwnedObjectPath>() {
                                if removed_path == watched_p2p {
                                    let reason = format!("Wi-Fi P2P device {watched_p2p} disappeared");
                                    warn!("{reason}");
                                    let _ = tx.send(ProviderEvent::Error(reason.clone())).await;
                                    stop_reason = Some(reason);
                                    break;
                                }
                            }
                        }
                    }
                    maybe_msg = nm_owner_stream.next() => {
                        if let Some(Ok(msg)) = maybe_msg {
                            if let Ok((_name, _old_owner, new_owner)) =
                                msg.body().deserialize::<(String, String, String)>()
                            {
                                if new_owner.is_empty() {
                                    let reason = "NetworkManager service stopped or restarted".to_string();
                                    warn!("{reason}");
                                    let _ = tx.send(ProviderEvent::Error(reason.clone())).await;
                                    stop_reason = Some(reason);
                                    break;
                                }
                            }
                        }
                    }
                }
            }

            // Ensure StopFind is called if we exited due to device/NM/stop event
            let _ = call_stop_find(&task_conn, watched_p2p.as_str()).await;
            {
                let mut g = active_ref.lock().await;
                *g = None;
            }
            let _ = tx
                .send(ProviderEvent::Stopped {
                    reason: stop_reason,
                })
                .await;
        });

        Ok(())
    }

    async fn stop_discovery(&self) -> AppResult<()> {
        let session = {
            let mut guard = self.active.lock().await;
            guard.take()
        };

        if let Some(s) = session {
            let _ = s.stop_tx.send(true);
            call_stop_find(&s.conn, s.p2p_path.as_str()).await?;
            info!(path = %s.p2p_path, "stopped NetworkManager Wi-Fi P2P discovery");
        }
        Ok(())
    }
}

async fn call_stop_find(conn: &zbus::Connection, p2p_path: &str) -> AppResult<()> {
    match timeout(
        DBUS_TIMEOUT,
        conn.call_method(
            Some(NM_SERVICE),
            p2p_path,
            Some(NM_P2P_IFACE),
            "StopFind",
            &(),
        ),
    )
    .await
    {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => {
            debug!(error = %e, "StopFind returned error (may already be stopped)");
            Ok(())
        }
        Err(_) => Err(AppError::Timeout("NetworkManager WifiP2P.StopFind".into())),
    }
}

async fn ensure_nm_available(conn: &zbus::Connection) -> AppResult<()> {
    let reply = timeout(
        DBUS_TIMEOUT,
        conn.call_method(
            Some("org.freedesktop.DBus"),
            "/org/freedesktop/DBus",
            Some("org.freedesktop.DBus"),
            "NameHasOwner",
            &(NM_SERVICE,),
        ),
    )
    .await
    .map_err(|_| AppError::Timeout("checking NetworkManager D-Bus owner".into()))??;

    let active: bool = reply.body().deserialize()?;
    if !active {
        return Err(AppError::NetworkManagerUnavailable);
    }
    Ok(())
}

async fn ensure_wireless_enabled(conn: &zbus::Connection) -> AppResult<()> {
    let reply = timeout(
        DBUS_TIMEOUT,
        conn.call_method(
            Some(NM_SERVICE),
            NM_PATH,
            Some("org.freedesktop.DBus.Properties"),
            "Get",
            &(NM_IFACE, "WirelessEnabled"),
        ),
    )
    .await
    .map_err(|_| AppError::Timeout("checking NetworkManager WirelessEnabled".into()))??;

    let val: OwnedVariant = reply.body().deserialize()?;
    let enabled = bool::try_from(val).unwrap_or(false);
    if !enabled {
        return Err(AppError::WifiDisabled);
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
        let prop_reply = timeout(
            DBUS_TIMEOUT,
            conn.call_method(
                Some(NM_SERVICE),
                dev_path.as_str(),
                Some("org.freedesktop.DBus.Properties"),
                "Get",
                &(NM_DEVICE_IFACE, "DeviceType"),
            ),
        )
        .await;

        if let Ok(Ok(msg)) = prop_reply {
            if let Ok(val) = msg.body().deserialize::<OwnedVariant>() {
                if u32::try_from(val) == Ok(NM_DEVICE_TYPE_WIFI_P2P) {
                    return Ok(dev_path);
                }
            }
        }
    }

    Err(AppError::NoP2pDevice)
}

async fn fetch_initial_peers(
    conn: &zbus::Connection,
    p2p_path: &str,
) -> AppResult<Vec<OwnedObjectPath>> {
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
    let paths = Vec::<OwnedObjectPath>::try_from(val)
        .map_err(|e| AppError::Config(format!("unexpected Peers property type: {e}")))?;
    Ok(paths)
}

async fn query_peer_properties(
    conn: &zbus::Connection,
    peer_path: &str,
) -> AppResult<DiscoveredPeer> {
    let reply = timeout(
        DBUS_TIMEOUT,
        conn.call_method(
            Some(NM_SERVICE),
            peer_path,
            Some("org.freedesktop.DBus.Properties"),
            "GetAll",
            &(NM_PEER_IFACE,),
        ),
    )
    .await
    .map_err(|_| AppError::Timeout(format!("reading peer properties for {peer_path}")))??;

    let props: HashMap<String, OwnedVariant> = reply.body().deserialize()?;
    Ok(parse_peer_properties(peer_path, &props))
}

/// Convert NetworkManager `WifiP2PPeer` D-Bus properties into a [`DiscoveredPeer`].
pub fn parse_peer_properties(
    peer_path: &str,
    props: &HashMap<String, OwnedVariant>,
) -> DiscoveredPeer {
    let get_str = |key: &str| -> Option<String> {
        props
            .get(key)
            .and_then(|v| String::try_from(v.clone()).ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };

    let name = get_str("Name").unwrap_or_else(|| "Unnamed Wi-Fi Direct Peer".to_string());
    let hw_address = get_str("HwAddress");
    let manufacturer = get_str("Manufacturer");
    let model = get_str("Model");

    let signal_strength = props
        .get("Strength")
        .and_then(|v| u8::try_from(v.clone()).ok());

    let wfd_ies: Vec<u8> = props
        .get("WfdIEs")
        .and_then(|v| Vec::<u8>::try_from(v.clone()).ok())
        .unwrap_or_default();

    let wfd_info = parse_wfd_ies(&wfd_ies);

    DiscoveredPeer {
        id: peer_path.to_string(),
        provider: "NetworkManager Wi-Fi Direct".to_string(),
        name,
        hw_address,
        manufacturer,
        model,
        wfd_ies,
        wfd_info,
        signal_strength,
        connection_state: PeerConnectionState::Discovered,
    }
}

/// Parse Wi-Fi Display (WFD) Information Element subelements per Wi-Fi Alliance WFD spec.
/// Subelement ID 0 = WFD Device Information (6 bytes: dev_info u16, ctrl_port u16, max_tput u16).
pub fn parse_wfd_ies(bytes: &[u8]) -> Option<WfdDeviceInfo> {
    let mut idx = 0;
    while idx + 3 <= bytes.len() {
        let subelem_id = bytes[idx];
        let len = u16::from_be_bytes([bytes[idx + 1], bytes[idx + 2]]) as usize;
        idx += 3;
        if idx + len > bytes.len() {
            break;
        }
        if subelem_id == 0 && len >= 6 {
            let dev_info = u16::from_be_bytes([bytes[idx], bytes[idx + 1]]);
            let control_port = u16::from_be_bytes([bytes[idx + 2], bytes[idx + 3]]);
            let max_throughput_mbps = u16::from_be_bytes([bytes[idx + 4], bytes[idx + 5]]);

            let role = match dev_info & 0x03 {
                0 => WfdRole::Source,
                1 => WfdRole::PrimarySink,
                2 => WfdRole::SecondarySink,
                _ => WfdRole::DualRole,
            };
            let session_available = ((dev_info >> 4) & 0x03) == 0x01;

            return Some(WfdDeviceInfo {
                role,
                session_available,
                control_port,
                max_throughput_mbps,
            });
        }
        idx += len;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_wfd_primary_sink_ie() {
        // Subelement ID=0, len=6, dev_info=0x0011 (PrimarySink=1, session_avail=1<<4), port=7236 (0x1C44), tput=300 (0x012C)
        let ie = [0x00, 0x00, 0x06, 0x00, 0x11, 0x1C, 0x44, 0x01, 0x2C];
        let info = parse_wfd_ies(&ie).expect("valid WFD IE");
        assert_eq!(info.role, WfdRole::PrimarySink);
        assert!(info.session_available);
        assert_eq!(info.control_port, 7236);
        assert_eq!(info.max_throughput_mbps, 300);
    }

    #[test]
    fn empty_or_truncated_wfd_ie_returns_none() {
        assert!(parse_wfd_ies(&[]).is_none());
        assert!(parse_wfd_ies(&[0x00, 0x00, 0x06, 0x00]).is_none());
    }
}
