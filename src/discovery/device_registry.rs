use std::collections::HashMap;

use crate::discovery::provider::DiscoveredPeer;

/// Thread-safe-ready registry storing discovered peers and preventing duplicates.
#[derive(Debug, Default)]
pub struct DeviceRegistry {
    /// Canonical storage keyed by `peer.dedup_key()`.
    peers: HashMap<String, DiscoveredPeer>,
    /// Secondary index mapping `peer.id` (e.g. D-Bus object path) -> `dedup_key`.
    id_index: HashMap<String, String>,
}

impl DeviceRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or update a peer, preventing duplicates by MAC address or object path.
    /// Returns `true` if this was a newly inserted peer, `false` if an existing entry was updated.
    pub fn upsert(&mut self, peer: DiscoveredPeer) -> bool {
        let key = peer.dedup_key();
        let is_new = !self.peers.contains_key(&key);

        // If the same object path previously mapped to a different key, clean up stale entry.
        if let Some(old_key) = self.id_index.insert(peer.id.clone(), key.clone()) {
            if old_key != key {
                self.peers.remove(&old_key);
            }
        }

        self.peers.insert(key, peer);
        is_new
    }

    /// Remove a peer by its provider-scoped `id` (such as its D-Bus object path).
    pub fn remove_by_id(&mut self, id: &str) -> Option<DiscoveredPeer> {
        if let Some(key) = self.id_index.remove(id) {
            return self.peers.remove(&key);
        }
        // Fallback: direct key match if `id_index` didn't have it
        let direct_key = format!("id:{id}");
        self.peers.remove(&direct_key)
    }

    /// Clear all discovered peers.
    pub fn clear(&mut self) {
        self.peers.clear();
        self.id_index.clear();
    }

    /// Return a deterministic snapshot sorted with Miracast sinks first, then by name.
    pub fn snapshot(&self) -> Vec<DiscoveredPeer> {
        let mut list: Vec<DiscoveredPeer> = self.peers.values().cloned().collect();
        list.sort_by(|a, b| {
            b.is_miracast_sink()
                .cmp(&a.is_miracast_sink())
                .then_with(|| b.has_wfd_support().cmp(&a.has_wfd_support()))
                .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
                .then_with(|| a.id.cmp(&b.id))
        });
        list
    }

    pub fn len(&self) -> usize {
        self.peers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::provider::PeerConnectionState;

    fn make_peer(id: &str, name: &str, mac: Option<&str>, wfd: Vec<u8>) -> DiscoveredPeer {
        DiscoveredPeer {
            id: id.to_string(),
            provider: "test".to_string(),
            name: name.to_string(),
            hw_address: mac.map(|s| s.to_string()),
            manufacturer: None,
            model: None,
            wfd_ies: wfd,
            wfd_info: None,
            signal_strength: Some(80),
            connection_state: PeerConnectionState::Discovered,
        }
    }

    #[test]
    fn insert_and_remove_by_id() {
        let mut reg = DeviceRegistry::new();
        assert!(reg.is_empty());

        let inserted = reg.upsert(make_peer(
            "/Peers/1",
            "TV-A",
            Some("AA:BB:CC:DD:EE:01"),
            vec![],
        ));
        assert!(inserted);
        assert_eq!(reg.len(), 1);

        let removed = reg.remove_by_id("/Peers/1");
        assert!(removed.is_some());
        assert!(reg.is_empty());
    }

    #[test]
    fn duplicate_mac_updates_instead_of_duplicating() {
        let mut reg = DeviceRegistry::new();

        assert!(reg.upsert(make_peer(
            "/Peers/1",
            "Living Room TV",
            Some("aa:bb:cc:dd:ee:01"),
            vec![]
        )));
        // Same MAC in uppercase under a new object path should update, not duplicate
        assert!(!reg.upsert(make_peer(
            "/Peers/2",
            "Living Room TV (Updated)",
            Some("AA:BB:CC:DD:EE:01"),
            vec![0x00, 0x00, 0x06]
        )));

        assert_eq!(reg.len(), 1);
        let snap = reg.snapshot();
        assert_eq!(snap[0].name, "Living Room TV (Updated)");
        assert!(snap[0].has_wfd_support());
    }

    #[test]
    fn duplicate_id_without_mac_updates_in_place() {
        let mut reg = DeviceRegistry::new();
        assert!(reg.upsert(make_peer("/Peers/9", "Peer One", None, vec![])));
        assert!(!reg.upsert(make_peer("/Peers/9", "Peer One Renamed", None, vec![])));
        assert_eq!(reg.len(), 1);
        assert_eq!(reg.snapshot()[0].name, "Peer One Renamed");
    }
}
