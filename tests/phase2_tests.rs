use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use linux_cast::discovery::network_manager::parse_peer_properties;
use linux_cast::discovery::{
    DeviceRegistry, DiscoveryEvent, DiscoveryManager, DiscoveryStatus, DisplayProvider,
    PeerConnectionState, ProviderEvent, WfdRole,
};
use linux_cast::error::AppResult;
use zbus::{OwnedVariant, Variant};

#[test]
fn parses_nm_peer_properties_with_wfd_ie() {
    let mut props: HashMap<String, OwnedVariant> = HashMap::new();
    props.insert(
        "Name".to_string(),
        OwnedVariant::try_from(Variant::from("Samsung QLED TV")).unwrap(),
    );
    props.insert(
        "HwAddress".to_string(),
        OwnedVariant::try_from(Variant::from("12:34:56:78:9A:BC")).unwrap(),
    );
    props.insert(
        "Strength".to_string(),
        OwnedVariant::try_from(Variant::from(75u8)).unwrap(),
    );
    // WFD subelement 0: PrimarySink (0x0011), port 7236 (0x1C44), max throughput 300 Mbps
    let wfd_bytes: Vec<u8> = vec![0x00, 0x00, 0x06, 0x00, 0x11, 0x1C, 0x44, 0x01, 0x2C];
    props.insert(
        "WfdIEs".to_string(),
        OwnedVariant::try_from(Variant::from(wfd_bytes)).unwrap(),
    );

    let peer = parse_peer_properties("/org/freedesktop/NetworkManager/Peers/1", &props);
    assert_eq!(peer.name, "Samsung QLED TV");
    assert_eq!(peer.hw_address.as_deref(), Some("12:34:56:78:9A:BC"));
    assert_eq!(peer.signal_strength, Some(75));
    assert!(peer.has_wfd_support());
    assert!(peer.is_miracast_sink());
    let wfd = peer.wfd_info.unwrap();
    assert_eq!(wfd.role, WfdRole::PrimarySink);
    assert_eq!(wfd.control_port, 7236);
}

#[test]
fn generic_p2p_peer_without_wfd_ie_is_not_assumed_miracast() {
    let mut props: HashMap<String, OwnedVariant> = HashMap::new();
    props.insert(
        "Name".to_string(),
        OwnedVariant::try_from(Variant::from("Android Phone")).unwrap(),
    );
    props.insert(
        "WfdIEs".to_string(),
        OwnedVariant::try_from(Variant::from(Vec::<u8>::new())).unwrap(),
    );

    let peer = parse_peer_properties("/org/freedesktop/NetworkManager/Peers/2", &props);
    assert!(!peer.has_wfd_support());
    assert!(!peer.is_miracast_sink());
    assert!(peer.wfd_info.is_none());
}

struct MockStreamProvider {
    peers: Vec<linux_cast::discovery::DiscoveredPeer>,
}

#[async_trait]
impl DisplayProvider for MockStreamProvider {
    fn name(&self) -> &'static str {
        "MockStreamProvider"
    }

    async fn start_discovery(&self, tx: async_channel::Sender<ProviderEvent>) -> AppResult<()> {
        for p in &self.peers {
            let _ = tx.send(ProviderEvent::PeerUpserted(p.clone())).await;
        }
        let _ = tx.send(ProviderEvent::Stopped { reason: None }).await;
        Ok(())
    }

    async fn stop_discovery(&self) -> AppResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn discovery_manager_deduplicates_and_emits_snapshot() {
    let peer1 = linux_cast::discovery::DiscoveredPeer {
        id: "/Peers/1".into(),
        provider: "mock".into(),
        name: "TV".into(),
        hw_address: Some("aa:bb:cc:dd:ee:ff".into()),
        manufacturer: None,
        model: None,
        wfd_ies: vec![],
        wfd_info: None,
        signal_strength: Some(90),
        connection_state: PeerConnectionState::Discovered,
    };
    let peer1_dup = linux_cast::discovery::DiscoveredPeer {
        id: "/Peers/2".into(),
        hw_address: Some("AA:BB:CC:DD:EE:FF".into()),
        ..peer1.clone()
    };

    let mgr = DiscoveryManager::new(Arc::new(MockStreamProvider {
        peers: vec![peer1, peer1_dup],
    }));

    let (tx, rx) = async_channel::unbounded();
    mgr.start(tx).await.unwrap();

    let mut final_count = 0;
    let mut saw_stopped = false;
    while let Ok(ev) = rx.recv().await {
        match ev {
            DiscoveryEvent::PeersUpdated(list) => final_count = list.len(),
            DiscoveryEvent::StatusChanged(DiscoveryStatus::Stopped) => {
                saw_stopped = true;
                break;
            }
            _ => {}
        }
    }

    assert!(saw_stopped);
    assert_eq!(final_count, 1);

    // Also verify DeviceRegistry directly
    let mut reg = DeviceRegistry::new();
    assert_eq!(reg.len(), 0);
    reg.clear();
}

#[tokio::test]
#[ignore = "hardware-dependent test: scans physical Wi-Fi Direct adapter via NetworkManager"]
async fn hardware_nm_wifi_direct_discovery_scan() {
    use linux_cast::discovery::NmWifiP2pProvider;
    use std::time::Duration;

    let mgr = DiscoveryManager::new(Arc::new(NmWifiP2pProvider::new()));
    let (tx, rx) = async_channel::unbounded();

    mgr.start(tx)
        .await
        .expect("StartFind on physical P2P device");
    assert!(mgr.is_running().await);

    let deadline = tokio::time::sleep(Duration::from_secs(6));
    tokio::pin!(deadline);

    let mut latest_peers = Vec::new();
    loop {
        tokio::select! {
            _ = &mut deadline => break,
            ev = rx.recv() => {
                match ev {
                    Ok(DiscoveryEvent::PeersUpdated(peers)) => {
                        latest_peers = peers;
                    }
                    Ok(DiscoveryEvent::Error(e)) => panic!("discovery error: {e}"),
                    Ok(DiscoveryEvent::StatusChanged(DiscoveryStatus::Failed(r))) => {
                        panic!("discovery failed: {r}");
                    }
                    _ => {}
                }
            }
        }
    }

    mgr.stop().await.expect("StopFind on physical P2P device");
    println!(
        "Discovered {} real Wi-Fi Direct peer(s):",
        latest_peers.len()
    );
    for peer in &latest_peers {
        println!(
            "  - name={:?}, id={}, hw_address={:?}, manufacturer={:?}, model={:?}, wfd_ies_len={}, wfd_info={:?}, signal={:?}",
            peer.name,
            peer.id,
            peer.hw_address,
            peer.manufacturer,
            peer.model,
            peer.wfd_ies.len(),
            peer.wfd_info,
            peer.signal_strength
        );
    }
}
