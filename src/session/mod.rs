use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::sync::{watch, Mutex};
use tracing::{error, info, warn};

use crate::config::AppConfig;
use crate::discovery::{DiscoveredPeer, DiscoveryManager};
use crate::error::{AppError, AppResult};
use crate::network::{
    NmP2pConnectionManager, P2pConnectionEvent, P2pConnectionState, WfdRtspEvent, WfdRtspServer,
    WfdRtspState, DEFAULT_WFD_RTSP_PORT,
};
use crate::stream::{
    MediaPipelineConfig, MediaPipelineEvent, MediaPipelineStats, ScreenCastHandle, WfdMediaPipeline,
};

/// Explicit reason why a casting session stopped or failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShutdownReason {
    UserRequestedDisconnect,
    TvDisconnected,
    NetworkManagerConnectionLost,
    ScreenCapturePermissionDenied,
    CaptureStreamEnded,
    EncoderFailed,
    MediaTransportFailed,
    ApplicationShutdown,
    InternalError(String),
}

impl fmt::Display for ShutdownReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UserRequestedDisconnect => write!(f, "User requested disconnect"),
            Self::TvDisconnected => write!(f, "TV disconnected"),
            Self::NetworkManagerConnectionLost => write!(f, "NetworkManager connection lost"),
            Self::ScreenCapturePermissionDenied => write!(f, "Screen-capture permission denied"),
            Self::CaptureStreamEnded => write!(f, "Capture stream ended"),
            Self::EncoderFailed => write!(f, "Video/audio encoder failed"),
            Self::MediaTransportFailed => write!(f, "Media transport failed"),
            Self::ApplicationShutdown => write!(f, "Application shutdown"),
            Self::InternalError(e) => write!(f, "Internal error: {e}"),
        }
    }
}

/// High-level honest casting session states presented to the UI.
#[derive(Debug, Clone)]
pub enum CastingStatus {
    Idle,
    ConnectingWifiDirect {
        detail: String,
    },
    WifiDirectConnected {
        interface: String,
        local_ip: String,
    },
    RtspNegotiating {
        detail: String,
    },
    AwaitingScreenPermission,
    ScreenCaptureActive {
        node_id: u32,
    },
    EncoderReady {
        encoder_name: String,
        audio_active: bool,
    },
    Streaming {
        stats: MediaPipelineStats,
    },
    Disconnecting {
        reason: ShutdownReason,
    },
    Failed {
        reason: String,
    },
}

impl CastingStatus {
    pub fn label(&self) -> String {
        match self {
            Self::Idle => "Disconnected".to_string(),
            Self::ConnectingWifiDirect { detail } => detail.clone(),
            Self::WifiDirectConnected {
                interface,
                local_ip,
            } => format!("Wi-Fi Direct connected ({interface} · {local_ip}); starting RTSP…"),
            Self::RtspNegotiating { detail } => detail.clone(),
            Self::AwaitingScreenPermission => {
                "Waiting for Wayland screen-sharing permission…".to_string()
            }
            Self::ScreenCaptureActive { node_id } => {
                format!("Screen capture active (PipeWire node {node_id}); starting encoder…")
            }
            Self::EncoderReady {
                encoder_name,
                audio_active,
            } => format!(
                "Encoder ready ({encoder_name}, audio: {}); waiting for first RTP packets…",
                if *audio_active { "on" } else { "off" }
            ),
            Self::Streaming { stats } => format!(
                "Streaming ({} · {:.1} fps · {:.0} kbps · {} frames)",
                stats.encoder_name,
                stats.measured_fps,
                stats.measured_bitrate_kbps,
                stats.encoded_frames
            ),
            Self::Disconnecting { reason } => format!("Disconnecting ({reason})…"),
            Self::Failed { reason } => format!("Failed: {reason}"),
        }
    }

    pub fn is_active(&self) -> bool {
        !matches!(self, Self::Idle | Self::Failed { .. })
    }
}

struct ActiveSession {
    generation: u64,
    stop_tx: watch::Sender<bool>,
    pipeline: Arc<Mutex<Option<WfdMediaPipeline>>>,
    coordinator_handle: Option<tokio::task::JoinHandle<()>>,
}

/// Single authoritative owner of a Miracast casting session (P2P + RTSP + Portal + GStreamer).
pub struct CastingSession {
    discovery: Arc<DiscoveryManager>,
    p2p: Arc<NmP2pConnectionManager>,
    rtsp: Arc<WfdRtspServer>,
    active: Arc<Mutex<Option<ActiveSession>>>,
    next_generation: AtomicU64,
}

impl CastingSession {
    pub fn new(
        discovery: Arc<DiscoveryManager>,
        p2p: Arc<NmP2pConnectionManager>,
        rtsp: Arc<WfdRtspServer>,
    ) -> Self {
        Self {
            discovery,
            p2p,
            rtsp,
            active: Arc::new(Mutex::new(None)),
            next_generation: AtomicU64::new(1),
        }
    }

    pub async fn is_active(&self) -> bool {
        self.active.lock().await.is_some()
    }

    pub async fn active_generation(&self) -> Option<u64> {
        self.active.lock().await.as_ref().map(|s| s.generation)
    }

    /// Start a full Miracast session to `peer` using `config`, emitting [`CastingStatus`] to `ui_tx`.
    pub async fn start(
        self: &Arc<Self>,
        peer: DiscoveredPeer,
        config: AppConfig,
        ui_tx: async_channel::Sender<CastingStatus>,
    ) -> AppResult<()> {
        let generation = self.next_generation.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.active.lock().await;
            if guard.is_some() {
                return Err(AppError::ConnectionAlreadyInProgress);
            }
            let (stop_tx, _) = watch::channel(false);
            *guard = Some(ActiveSession {
                generation,
                stop_tx,
                pipeline: Arc::new(Mutex::new(None)),
                coordinator_handle: None,
            });
        }

        let (p2p_tx, p2p_rx) = async_channel::unbounded::<P2pConnectionEvent>();
        if let Err(e) = self
            .p2p
            .connect(peer.clone(), Some(self.discovery.clone()), p2p_tx)
            .await
        {
            let mut guard = self.active.lock().await;
            if guard.as_ref().map(|s| s.generation) == Some(generation) {
                *guard = None;
            }
            let _ = ui_tx
                .send(CastingStatus::Failed {
                    reason: e.to_string(),
                })
                .await;
            return Err(e);
        }

        let session_ref = self.clone();
        let peer_name = peer.name;

        let handle = tokio::spawn(async move {
            session_ref
                .run_coordinator(generation, peer_name, config, p2p_rx, ui_tx)
                .await;
        });

        {
            let mut guard = self.active.lock().await;
            if let Some(s) = guard.as_mut() {
                if s.generation == generation {
                    s.coordinator_handle = Some(handle);
                }
            }
        }

        Ok(())
    }

    async fn run_coordinator(
        self: Arc<Self>,
        generation: u64,
        peer_name: String,
        config: AppConfig,
        p2p_rx: async_channel::Receiver<P2pConnectionEvent>,
        ui_tx: async_channel::Sender<CastingStatus>,
    ) {
        let (mut stop_rx, pipeline_holder) = {
            let guard = self.active.lock().await;
            match guard.as_ref() {
                Some(s) if s.generation == generation => {
                    (s.stop_tx.subscribe(), s.pipeline.clone())
                }
                _ => return,
            }
        };

        let (rtsp_tx, rtsp_rx) = async_channel::unbounded::<WfdRtspEvent>();
        let (media_tx, media_rx) = async_channel::unbounded::<MediaPipelineEvent>();
        let mut local_ip_opt: Option<String> = None;
        let mut streaming_started = false;

        let shutdown_reason: ShutdownReason = loop {
            tokio::select! {
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        break ShutdownReason::UserRequestedDisconnect;
                    }
                }
                ev = p2p_rx.recv() => {
                    match ev {
                        Ok(P2pConnectionEvent::StateChanged(s)) => {
                            match s {
                                P2pConnectionState::Disconnected => {
                                    break ShutdownReason::NetworkManagerConnectionLost;
                                }
                                P2pConnectionState::Failed { reason } => {
                                    break ShutdownReason::InternalError(reason);
                                }
                                other => {
                                    let _ = ui_tx.send(CastingStatus::ConnectingWifiDirect {
                                        detail: format!("{peer_name}: {}", other.label()),
                                    }).await;
                                }
                            }
                        }
                        Ok(P2pConnectionEvent::IpConfigured(ip)) => {
                            local_ip_opt = Some(ip.local_ip.clone());
                            let _ = ui_tx.send(CastingStatus::WifiDirectConnected {
                                interface: ip.interface.clone(),
                                local_ip: ip.local_ip.clone(),
                            }).await;
                            if let Err(e) = self.rtsp.start(&ip.local_ip, DEFAULT_WFD_RTSP_PORT, rtsp_tx.clone()).await {
                                break ShutdownReason::InternalError(e.to_string());
                            }
                        }
                        Ok(P2pConnectionEvent::Error(_e)) => {
                            break ShutdownReason::NetworkManagerConnectionLost;
                        }
                        Err(_) => break ShutdownReason::NetworkManagerConnectionLost,
                    }
                }
                ev = rtsp_rx.recv() => {
                    match ev {
                        Ok(WfdRtspEvent::StateChanged(state)) => {
                            match state {
                                WfdRtspState::Playing {
                                    sink_ip,
                                    sink_rtp_port,
                                    server_rtp_port,
                                    selected,
                                    ..
                                } => {
                                    if streaming_started {
                                        continue;
                                    }
                                    streaming_started = true;
                                    let _ = ui_tx.send(CastingStatus::AwaitingScreenPermission).await;

                                    let portal = match ScreenCastHandle::request_capture().await {
                                        Ok(p) => p,
                                        Err(AppError::PermissionDenied) => {
                                            break ShutdownReason::ScreenCapturePermissionDenied;
                                        }
                                        Err(e) => {
                                            break ShutdownReason::InternalError(e.to_string());
                                        }
                                    };

                                    let _ = ui_tx.send(CastingStatus::ScreenCaptureActive {
                                        node_id: portal.node_id,
                                    }).await;

                                    let (neg_w, neg_h) = resolution_from_wfd_video(&selected.video_formats, config.resolution.dimensions());
                                    let local_ip = local_ip_opt.clone().unwrap_or_else(|| "0.0.0.0".to_string());
                                    let media_cfg = MediaPipelineConfig {
                                        width: neg_w,
                                        height: neg_h,
                                        fps: config.fps,
                                        bitrate_kbps: config.bitrate_kbps,
                                        encoder_preference: config.encoder_preference,
                                        audio_enabled: config.audio_enabled && selected.audio_codecs.is_some(),
                                        local_ip,
                                        local_rtp_port: server_rtp_port,
                                        sink_ip,
                                        sink_rtp_port,
                                    };

                                    match WfdMediaPipeline::start(portal, media_cfg, media_tx.clone()) {
                                        Ok(pipe) => {
                                            let mut p_guard = pipeline_holder.lock().await;
                                            *p_guard = Some(pipe);
                                        }
                                        Err(e) => {
                                            error!(error = %e, "failed to start GStreamer media pipeline");
                                            break ShutdownReason::EncoderFailed;
                                        }
                                    }
                                }
                                WfdRtspState::TeardownCompleted { .. } => {
                                    break ShutdownReason::TvDisconnected;
                                }
                                WfdRtspState::Failed { reason } => {
                                    break ShutdownReason::InternalError(reason);
                                }
                                WfdRtspState::Stopped => {
                                    break ShutdownReason::TvDisconnected;
                                }
                                other => {
                                    let _ = ui_tx.send(CastingStatus::RtspNegotiating {
                                        detail: format!("{peer_name}: {}", other.label()),
                                    }).await;
                                }
                            }
                        }
                        Ok(WfdRtspEvent::Error(e)) => {
                            warn!(error = %e, "RTSP event error");
                        }
                        Err(_) => {}
                    }
                }
                ev = media_rx.recv() => {
                    match ev {
                        Ok(MediaPipelineEvent::EncoderReady { encoder_name, audio_active }) => {
                            let _ = ui_tx.send(CastingStatus::EncoderReady { encoder_name, audio_active }).await;
                        }
                        Ok(MediaPipelineEvent::StreamingActive(stats))
                        | Ok(MediaPipelineEvent::Stats(stats)) => {
                            let _ = ui_tx.send(CastingStatus::Streaming { stats }).await;
                        }
                        Ok(MediaPipelineEvent::Ended) => {
                            break ShutdownReason::CaptureStreamEnded;
                        }
                        Ok(MediaPipelineEvent::Failed(reason)) => {
                            error!(%reason, "media pipeline failed");
                            break ShutdownReason::MediaTransportFailed;
                        }
                        Err(_) => {}
                    }
                }
            }
        };

        self.cleanup_generation(Some(generation), shutdown_reason, Some(&ui_tx))
            .await;
    }

    /// Explicitly stop the casting session with a clear [`ShutdownReason`].
    pub async fn stop(&self, reason: ShutdownReason) {
        let handle = {
            let mut guard = self.active.lock().await;
            if let Some(s) = guard.as_mut() {
                let _ = s.stop_tx.send(true);
                s.coordinator_handle.take()
            } else {
                None
            }
        };
        if let Some(h) = handle {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(3), h).await;
        }
        self.cleanup_generation(None, reason, None).await;
    }

    async fn cleanup_generation(
        &self,
        expected_generation: Option<u64>,
        reason: ShutdownReason,
        ui_tx: Option<&async_channel::Sender<CastingStatus>>,
    ) {
        let session = {
            let mut guard = self.active.lock().await;
            match (expected_generation, guard.as_ref()) {
                (Some(gen_id), Some(s)) if s.generation != gen_id => {
                    warn!(
                        stale_generation = gen_id,
                        active_generation = s.generation,
                        "ignoring stale CastingSession cleanup"
                    );
                    return;
                }
                _ => guard.take(),
            }
        };

        if let Some(s) = session {
            info!(generation = s.generation, reason = %reason, "cleaning up CastingSession");
            if let Some(tx) = ui_tx {
                let _ = tx
                    .send(CastingStatus::Disconnecting {
                        reason: reason.clone(),
                    })
                    .await;
            }

            if let Some(mut pipe) = s.pipeline.lock().await.take() {
                pipe.stop().await;
            }
            self.rtsp.stop().await;
            if let Err(e) = self.p2p.disconnect(None).await {
                error!(error = %e, "failed to disconnect P2P during session cleanup");
            }

            let p2p_state = self.p2p.current_state().await;
            if p2p_state != P2pConnectionState::Disconnected {
                warn!(state = %p2p_state, "P2P state was not Disconnected after cleanup");
            }

            if let Some(tx) = ui_tx {
                match reason {
                    ShutdownReason::UserRequestedDisconnect
                    | ShutdownReason::ApplicationShutdown
                    | ShutdownReason::TvDisconnected => {
                        let _ = tx.send(CastingStatus::Idle).await;
                    }
                    other => {
                        let _ = tx
                            .send(CastingStatus::Failed {
                                reason: other.to_string(),
                            })
                            .await;
                    }
                }
            }
        }
    }

    pub async fn shutdown(&self) {
        self.stop(ShutdownReason::ApplicationShutdown).await;
    }
}

/// Derive target (width, height) from the selected M4 `wfd_video_formats` CEA mask,
/// falling back to `preferred` if unrecognized.
fn resolution_from_wfd_video(wfd_video: &str, preferred: (u32, u32)) -> (u32, u32) {
    let tokens: Vec<&str> = wfd_video.split_whitespace().collect();
    if tokens.len() >= 5 {
        if let Ok(cea) = u32::from_str_radix(tokens[4], 16) {
            return match cea {
                0x0000_0080 | 0x0000_0100 => (1920, 1080),
                0x0000_0020 | 0x0000_0040 => (1280, 720),
                0x0000_0001 => (640, 480),
                _ => preferred,
            };
        }
    }
    preferred
}
