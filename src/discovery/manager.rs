use std::sync::Arc;

use tokio::sync::Mutex;
use tracing::{debug, error, info};

use crate::discovery::device_registry::DeviceRegistry;
use crate::discovery::provider::{DiscoveredPeer, DisplayProvider, ProviderEvent};
use crate::error::{AppError, AppResult};

/// High-level discovery state published to the UI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscoveryStatus {
    Idle,
    Searching,
    Stopped,
    Failed(String),
}

/// Snapshot updates emitted by [`DiscoveryManager`] to subscribers (e.g. GTK UI).
#[derive(Debug, Clone)]
pub enum DiscoveryEvent {
    StatusChanged(DiscoveryStatus),
    PeersUpdated(Vec<DiscoveredPeer>),
    Error(String),
}

/// Coordinates [`DisplayProvider`] backends and [`DeviceRegistry`], preventing duplicate
/// discovery sessions and ensuring clean teardown on stop or shutdown.
pub struct DiscoveryManager {
    provider: Arc<dyn DisplayProvider>,
    registry: Arc<Mutex<DeviceRegistry>>,
    running: Arc<Mutex<bool>>,
}

impl DiscoveryManager {
    pub fn new(provider: Arc<dyn DisplayProvider>) -> Self {
        Self {
            provider,
            registry: Arc::new(Mutex::new(DeviceRegistry::new())),
            running: Arc::new(Mutex::new(false)),
        }
    }

    /// Start discovery if not already running, streaming updates to `ui_tx`.
    pub async fn start(&self, ui_tx: async_channel::Sender<DiscoveryEvent>) -> AppResult<()> {
        {
            let mut running = self.running.lock().await;
            if *running {
                return Err(AppError::DiscoveryAlreadyRunning);
            }
            *running = true;
        }

        {
            let mut reg = self.registry.lock().await;
            reg.clear();
        }

        let (prov_tx, prov_rx) = async_channel::unbounded::<ProviderEvent>();
        if let Err(e) = self.provider.start_discovery(prov_tx).await {
            let mut running = self.running.lock().await;
            *running = false;
            let _ = ui_tx
                .send(DiscoveryEvent::StatusChanged(DiscoveryStatus::Failed(
                    e.to_string(),
                )))
                .await;
            return Err(e);
        }

        info!(provider = self.provider.name(), "discovery started");
        let _ = ui_tx
            .send(DiscoveryEvent::StatusChanged(DiscoveryStatus::Searching))
            .await;

        let registry = self.registry.clone();
        let running_flag = self.running.clone();

        tokio::spawn(async move {
            while let Ok(ev) = prov_rx.recv().await {
                match ev {
                    ProviderEvent::PeerUpserted(peer) => {
                        let snap = {
                            let mut reg = registry.lock().await;
                            let is_new = reg.upsert(peer.clone());
                            debug!(id = %peer.id, name = %peer.name, is_new, "registry updated");
                            reg.snapshot()
                        };
                        let _ = ui_tx.send(DiscoveryEvent::PeersUpdated(snap)).await;
                    }
                    ProviderEvent::PeerRemoved { id } => {
                        let snap = {
                            let mut reg = registry.lock().await;
                            reg.remove_by_id(&id);
                            reg.snapshot()
                        };
                        let _ = ui_tx.send(DiscoveryEvent::PeersUpdated(snap)).await;
                    }
                    ProviderEvent::Error(err) => {
                        error!(error = %err, "discovery provider error");
                        let _ = ui_tx.send(DiscoveryEvent::Error(err)).await;
                    }
                    ProviderEvent::Stopped { reason } => {
                        let mut r = running_flag.lock().await;
                        *r = false;
                        let status = match reason {
                            Some(r) => DiscoveryStatus::Failed(r),
                            None => DiscoveryStatus::Stopped,
                        };
                        let _ = ui_tx.send(DiscoveryEvent::StatusChanged(status)).await;
                        break;
                    }
                }
            }

            let mut r = running_flag.lock().await;
            *r = false;
        });

        Ok(())
    }

    /// Stop active discovery cleanly.
    pub async fn stop(&self) -> AppResult<()> {
        let was_running = {
            let mut r = self.running.lock().await;
            let prev = *r;
            *r = false;
            prev
        };

        if was_running {
            self.provider.stop_discovery().await?;
        }
        Ok(())
    }

    /// Shutdown hook for application exit.
    pub async fn shutdown(&self) {
        if let Err(e) = self.stop().await {
            error!(error = %e, "error stopping discovery during shutdown");
        }
    }

    pub async fn is_running(&self) -> bool {
        *self.running.lock().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;

    struct FakeTestProvider {
        fail_start: bool,
    }

    #[async_trait]
    impl DisplayProvider for FakeTestProvider {
        fn name(&self) -> &'static str {
            "TestProvider"
        }

        async fn start_discovery(
            &self,
            _tx: async_channel::Sender<ProviderEvent>,
        ) -> AppResult<()> {
            if self.fail_start {
                Err(AppError::NoP2pDevice)
            } else {
                Ok(())
            }
        }

        async fn stop_discovery(&self) -> AppResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn prevents_duplicate_start_and_handles_stop() {
        let mgr = DiscoveryManager::new(Arc::new(FakeTestProvider { fail_start: false }));
        let (tx, _rx) = async_channel::unbounded();

        mgr.start(tx.clone()).await.expect("first start");
        assert!(mgr.is_running().await);

        let dup = mgr.start(tx).await.unwrap_err();
        assert!(matches!(dup, AppError::DiscoveryAlreadyRunning));

        mgr.stop().await.expect("stop");
        assert!(!mgr.is_running().await);
    }

    #[tokio::test]
    async fn failed_start_resets_running_flag() {
        let mgr = DiscoveryManager::new(Arc::new(FakeTestProvider { fail_start: true }));
        let (tx, _rx) = async_channel::unbounded();

        let err = mgr.start(tx).await.unwrap_err();
        assert!(matches!(err, AppError::NoP2pDevice));
        assert!(!mgr.is_running().await);
    }
}
