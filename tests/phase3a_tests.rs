use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use linux_cast::discovery::{
    DiscoveredPeer, DiscoveryEvent, DiscoveryManager, DisplayProvider, NmWifiP2pProvider,
    PeerConnectionState, ProviderEvent,
};
use linux_cast::error::AppError;
use linux_cast::network::{
    wifi_direct::{parse_arp_table, parse_dnsmasq_leases, parse_ip4_props},
    NmP2pConnectionManager, P2pConnectionEvent, P2pConnectionState, P2pConnectionStateMachine,
};
use zbus::{OwnedVariant, Variant};

struct MockStayActiveProvider;

#[async_trait]
impl DisplayProvider for MockStayActiveProvider {
    fn name(&self) -> &'static str {
        "MockStayActiveProvider"
    }

    async fn start_discovery(&self, _tx: async_channel::Sender<ProviderEvent>) -> AppResult<()> {
        Ok(())
    }

    async fn stop_discovery(&self) -> AppResult<()> {
        Ok(())
    }
}

use linux_cast::error::AppResult;

#[test]
fn p2p_state_machine_handles_failure_and_reset() {
    let mut sm = P2pConnectionStateMachine::new();
    sm.transition(P2pConnectionState::Preparing).unwrap();
    sm.transition(P2pConnectionState::Connecting).unwrap();
    sm.transition(P2pConnectionState::Failed {
        reason: "WPS timeout".into(),
    })
    .unwrap();
    assert!(!sm.state().is_active_or_busy());

    sm.transition(P2pConnectionState::Disconnected).unwrap();
    assert_eq!(sm.state(), &P2pConnectionState::Disconnected);
}

#[tokio::test]
async fn connection_manager_rejects_invalid_peer_and_cleans_up() {
    let mgr = NmP2pConnectionManager::new();
    let (tx, _rx) = async_channel::unbounded();

    let bad_path_peer = DiscoveredPeer {
        id: "/invalid/path".into(),
        provider: "test".into(),
        name: "Bad".into(),
        hw_address: Some("aa:bb:cc:dd:ee:ff".into()),
        manufacturer: None,
        model: None,
        wfd_ies: vec![],
        wfd_info: None,
        signal_strength: None,
        connection_state: PeerConnectionState::Discovered,
    };
    let err = mgr
        .connect(bad_path_peer, None, tx.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, AppError::InvalidPeer(_)));
    assert_eq!(mgr.current_state().await, P2pConnectionState::Disconnected);

    let missing_mac_peer = DiscoveredPeer {
        id: "/org/freedesktop/NetworkManager/Peers/1".into(),
        provider: "test".into(),
        name: "NoMac".into(),
        hw_address: None,
        manufacturer: None,
        model: None,
        wfd_ies: vec![],
        wfd_info: None,
        signal_strength: None,
        connection_state: PeerConnectionState::Discovered,
    };
    let err = mgr.connect(missing_mac_peer, None, tx).await.unwrap_err();
    assert!(matches!(err, AppError::InvalidPeer(_)));
}

#[tokio::test]
async fn discovery_remains_active_when_connect_fails_and_shutdown_cleans_up() {
    let disc = Arc::new(DiscoveryManager::new(Arc::new(MockStayActiveProvider)));
    let (disc_tx, _disc_rx) = async_channel::unbounded();
    disc.start(disc_tx).await.unwrap();
    assert!(disc.is_running().await);

    let conn_mgr = NmP2pConnectionManager::new();
    let (conn_tx, _conn_rx) = async_channel::unbounded();
    let invalid_peer = DiscoveredPeer {
        id: "/invalid/peer".into(),
        provider: "mock".into(),
        name: "Test".into(),
        hw_address: Some("aa:bb:cc:dd:ee:ff".into()),
        manufacturer: None,
        model: None,
        wfd_ies: vec![],
        wfd_info: None,
        signal_strength: None,
        connection_state: PeerConnectionState::Discovered,
    };

    // Failed connect must not prematurely stop discovery
    let _ = conn_mgr
        .connect(invalid_peer, Some(disc.clone()), conn_tx)
        .await;
    assert!(disc.is_running().await);

    // Shutdown cleanly stops both
    conn_mgr.shutdown().await;
    disc.shutdown().await;
    assert!(!disc.is_running().await);
    assert_eq!(
        conn_mgr.current_state().await,
        P2pConnectionState::Disconnected
    );
}

#[tokio::test]
async fn duplicate_connect_while_state_active_is_rejected() {
    let mut sm = P2pConnectionStateMachine::new();
    sm.transition(P2pConnectionState::Preparing).unwrap();
    sm.transition(P2pConnectionState::Connecting).unwrap();
    sm.transition(P2pConnectionState::Negotiating).unwrap();
    sm.transition(P2pConnectionState::GroupFormed).unwrap();
    sm.transition(P2pConnectionState::WaitingForAddress)
        .unwrap();
    sm.transition(P2pConnectionState::Connected).unwrap();
    // Re-entering Preparing from Connected without Disconnecting is rejected
    let err = sm.transition(P2pConnectionState::Preparing).unwrap_err();
    assert!(matches!(err, AppError::InvalidStateTransition { .. }));
}

#[test]
fn parses_client_ip4_dnsmasq_lease_and_arp() {
    let mut addr_entry = HashMap::new();
    addr_entry.insert(
        "address".to_string(),
        OwnedVariant::try_from(Variant::from("192.168.49.42")).unwrap(),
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
        OwnedVariant::try_from(Variant::from("192.168.49.1")).unwrap(),
    );

    let (ip, prefix, gw) = parse_ip4_props(&props).unwrap();
    assert_eq!(ip, "192.168.49.42");
    assert_eq!(prefix, 24);
    assert_eq!(gw.as_deref(), Some("192.168.49.1"));

    let lease_file =
        "1735660000 aa:bb:cc:dd:ee:ff 10.42.0.236 Android-Device 01:aa:bb:cc:dd:ee:ff\n";
    assert_eq!(
        parse_dnsmasq_leases(lease_file).as_deref(),
        Some("10.42.0.236")
    );

    // Incomplete ARP entry (Flags=0x0) must be ignored
    let arp = "\
IP address       HW type     Flags       HW address            Mask     Device
10.42.0.55       0x1         0x0         00:00:00:00:00:00     *        p2p-wlp0s20f3-0
10.42.0.88       0x1         0x2         aa:bb:cc:dd:ee:ff     *        p2p-wlp0s20f3-0
";
    assert_eq!(
        parse_arp_table(arp, "p2p-wlp0s20f3-0", "10.42.0.1").as_deref(),
        Some("10.42.0.88")
    );
}

#[tokio::test]
#[ignore = "hardware-dependent test: discovers and connects to a physical Wi-Fi Direct peer"]
async fn hardware_nm_wifi_direct_connect_and_disconnect() {
    let disc = Arc::new(DiscoveryManager::new(Arc::new(NmWifiP2pProvider::new())));
    let (disc_tx, disc_rx) = async_channel::unbounded();
    disc.start(disc_tx).await.expect("start discovery");

    let scan_deadline = tokio::time::sleep(Duration::from_secs(8));
    tokio::pin!(scan_deadline);

    let mut target_peer: Option<DiscoveredPeer> = None;
    loop {
        tokio::select! {
            _ = &mut scan_deadline => break,
            ev = disc_rx.recv() => {
                if let Ok(DiscoveryEvent::PeersUpdated(peers)) = ev {
                    if let Some(p) = peers.into_iter().find(|p| p.hw_address.is_some()) {
                        target_peer = Some(p);
                        break;
                    }
                }
            }
        }
    }

    let Some(peer) = target_peer else {
        disc.stop().await.expect("stop discovery");
        println!("No physical Wi-Fi Direct peer with MAC address discovered within 8s.");
        return;
    };

    println!(
        "Attempting real Wi-Fi Direct connection to {:?} ({:?}, path={}) while keeping discovery active",
        peer.name, peer.hw_address, peer.id
    );

    let conn_mgr = NmP2pConnectionManager::new();
    let (conn_tx, conn_rx) = async_channel::unbounded();
    conn_mgr
        .connect(peer, Some(disc.clone()), conn_tx)
        .await
        .expect("start P2P connect");

    let conn_deadline = tokio::time::sleep(Duration::from_secs(30));
    tokio::pin!(conn_deadline);

    loop {
        tokio::select! {
            _ = &mut conn_deadline => {
                println!("Connection timed out after 30s");
                break;
            }
            ev = conn_rx.recv() => {
                match ev {
                    Ok(P2pConnectionEvent::StateChanged(s)) => {
                        println!("  State -> {s}");
                        if matches!(s, P2pConnectionState::Failed { .. } | P2pConnectionState::Disconnected) {
                            break;
                        }
                    }
                    Ok(P2pConnectionEvent::IpConfigured(ip)) => {
                        println!("  IP Configured -> {ip:?}");
                        break;
                    }
                    Ok(P2pConnectionEvent::Error(e)) => {
                        println!("  Error -> {e}");
                        break;
                    }
                    Err(_) => break,
                }
            }
        }
    }

    conn_mgr.disconnect(None).await.expect("disconnect P2P");
    disc.shutdown().await;
}
