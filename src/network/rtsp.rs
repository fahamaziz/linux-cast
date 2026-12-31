use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{watch, Mutex};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tracing::{debug, error, info, warn};

use crate::error::{AppError, AppResult};

/// Standard Wi-Fi Display (Miracast) RTSP control port advertised by the WFD Source.
pub const DEFAULT_WFD_RTSP_PORT: u16 = 7236;

const RTSP_IO_TIMEOUT: Duration = Duration::from_secs(15);
const WFD_REQUIRE_TAG: &str = "org.wfa.wfd1.0";
/// Methods implemented by LinuxCast's WFD Source (M1-M7 + M16 + TEARDOWN).
const SUPPORTED_SOURCE_METHODS: &str =
    "org.wfa.wfd1.0, GET_PARAMETER, SET_PARAMETER, SETUP, PLAY, TEARDOWN";
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(25);

/// Honest lifecycle states for the WFD Source RTSP server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum WfdRtspState {
    Stopped,
    Listening {
        bind_addr: String,
        port: u16,
    },
    SinkConnected {
        peer_addr: String,
    },
    M1M2Completed {
        peer_addr: String,
        sink_methods: Vec<String>,
    },
    M3Completed {
        peer_addr: String,
        capabilities: WfdCapabilities,
    },
    SelectingCapabilities {
        peer_addr: String,
    },
    M4Sent {
        peer_addr: String,
        cseq: u32,
        summary: String,
    },
    WaitingForM4Response {
        peer_addr: String,
        cseq: u32,
    },
    M4Accepted {
        peer_addr: String,
        selected: SelectedWfdParameters,
    },
    M4Rejected {
        peer_addr: String,
        status_code: u16,
        reason: String,
        wfd_error: Option<String>,
    },
    M5Sent {
        peer_addr: String,
        cseq: u32,
    },
    M6SetupCompleted {
        peer_addr: String,
        session_id: String,
        server_rtp_port: u16,
        client_rtp_port: u16,
    },
    Playing {
        peer_addr: String,
        sink_ip: String,
        sink_rtp_port: u16,
        server_rtp_port: u16,
        selected: SelectedWfdParameters,
    },
    TeardownCompleted {
        peer_addr: String,
    },
    NegotiationFailed {
        reason: String,
    },
    Failed {
        reason: String,
    },
}

impl WfdRtspState {
    pub fn label(&self) -> String {
        match self {
            Self::Stopped => "RTSP listener stopped".to_string(),
            Self::Listening { bind_addr, port } => {
                format!("RTSP listener active on {bind_addr}:{port} (waiting for TV)")
            }
            Self::SinkConnected { peer_addr } => {
                format!("Sink connected to RTSP listener ({peer_addr})")
            }
            Self::M1M2Completed { peer_addr, .. } => {
                format!("RTSP M1/M2 OPTIONS completed with {peer_addr}")
            }
            Self::M3Completed { peer_addr, .. } => {
                format!("RTSP M3 capabilities received from {peer_addr}")
            }
            Self::SelectingCapabilities { peer_addr } => {
                format!("Selecting compatible WFD parameters for {peer_addr}…")
            }
            Self::M4Sent {
                peer_addr, cseq, ..
            } => {
                format!("Sent M4 SET_PARAMETER (CSeq {cseq}) to {peer_addr}")
            }
            Self::WaitingForM4Response { peer_addr, cseq } => {
                format!("Waiting for M4 response (CSeq {cseq}) from {peer_addr}…")
            }
            Self::M4Accepted {
                peer_addr,
                selected,
            } => {
                format!(
                    "M4 parameters accepted by {peer_addr} (sink RTP port {}; media streaming not yet enabled)",
                    selected.sink_rtp_port
                )
            }
            Self::M4Rejected {
                peer_addr,
                status_code,
                reason,
                wfd_error,
            } => match wfd_error {
                Some(err) => {
                    format!("M4 rejected by {peer_addr}: {status_code} {reason} ({err})")
                }
                None => format!("M4 rejected by {peer_addr}: {status_code} {reason}"),
            },
            Self::M5Sent { peer_addr, cseq } => {
                format!("Sent M5 SETUP trigger (CSeq {cseq}) to {peer_addr}")
            }
            Self::M6SetupCompleted {
                peer_addr,
                server_rtp_port,
                client_rtp_port,
                ..
            } => {
                format!("M6 SETUP completed with {peer_addr} (RTP {server_rtp_port} -> {client_rtp_port})")
            }
            Self::Playing {
                peer_addr,
                sink_rtp_port,
                ..
            } => {
                format!("M7 PLAY active with {peer_addr} (media transport ready on port {sink_rtp_port})")
            }
            Self::TeardownCompleted { peer_addr } => {
                format!("RTSP TEARDOWN completed with {peer_addr}")
            }
            Self::NegotiationFailed { reason } => format!("WFD negotiation failed: {reason}"),
            Self::Failed { reason } => format!("RTSP error: {reason}"),
        }
    }
}

/// Events emitted by [`WfdRtspServer`] to the UI.
#[derive(Debug, Clone)]
pub enum WfdRtspEvent {
    StateChanged(WfdRtspState),
    Error(String),
}

/// Parsed WFD Sink capabilities returned in M3 `GET_PARAMETER` response.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct WfdCapabilities {
    pub video_formats: Option<String>,
    pub audio_codecs: Option<String>,
    pub client_rtp_ports: Option<String>,
    pub raw_parameters: HashMap<String, String>,
}

/// Actual media capabilities supported by the local LinuxCast WFD Source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceCapabilities {
    pub has_h264_encoder: bool,
    pub supports_cbp: bool,
    pub supports_chp: bool,
    pub max_h264_level_bit: u8,
    pub supported_cea_mask: u32,
    pub has_aac_encoder: bool,
    pub has_lpcm_audio: bool,
}

impl SourceCapabilities {
    /// Probe real GStreamer plugins installed on the host to determine Source capabilities.
    pub fn probe_system() -> AppResult<Self> {
        gstreamer::init().map_err(|e| AppError::GStreamerInit(e.to_string()))?;
        let has = |name: &str| gstreamer::ElementFactory::find(name).is_some();

        let has_hw = has("vah264enc") || has("vaapih264enc");
        let has_x264 = has("x264enc");
        let has_openh264 = has("openh264enc");
        let has_h264_encoder = has_hw || has_x264 || has_openh264;

        let has_pulsesrc = has("pulsesrc");
        let has_aac_encoder = has_pulsesrc && (has("avenc_aac") || has("voaacenc"));

        Ok(Self {
            has_h264_encoder,
            supports_cbp: has_h264_encoder,
            supports_chp: has_hw || has_x264,
            max_h264_level_bit: if has_h264_encoder { 0x08 } else { 0x00 },
            // Standard CEA resolutions supported by GStreamer videoscale + H.264 encoders
            supported_cea_mask: if has_h264_encoder { 0x0001_ffff } else { 0 },
            has_aac_encoder,
            has_lpcm_audio: has_pulsesrc,
        })
    }

    /// Empty capabilities (used in tests for unsupported-format verification).
    pub fn none() -> Self {
        Self {
            has_h264_encoder: false,
            supports_cbp: false,
            supports_chp: false,
            max_h264_level_bit: 0,
            supported_cea_mask: 0,
            has_aac_encoder: false,
            has_lpcm_audio: false,
        }
    }
}

/// Concrete WFD parameters selected by the Source and committed in M4 `SET_PARAMETER`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SelectedWfdParameters {
    pub video_formats: String,
    pub audio_codecs: Option<String>,
    pub presentation_url: String,
    pub client_rtp_ports: String,
    pub sink_rtp_port: u16,
    pub reserved_local_rtp_port: u16,
}

/// Parsed RTSP request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RtspRequest {
    pub method: String,
    pub uri: String,
    pub version: String,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl RtspRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn cseq(&self) -> Option<u32> {
        self.header("cseq")
            .and_then(|v| v.trim().parse::<u32>().ok())
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = format!("{} {} {}\r\n", self.method, self.uri, self.version);
        for (k, v) in &self.headers {
            out.push_str(&format!("{k}: {v}\r\n"));
        }
        if !self.body.is_empty() && self.header("content-length").is_none() {
            out.push_str(&format!("Content-Length: {}\r\n", self.body.len()));
        }
        out.push_str("\r\n");
        let mut bytes = out.into_bytes();
        bytes.extend_from_slice(&self.body);
        bytes
    }
}

/// Parsed RTSP response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RtspResponse {
    pub version: String,
    pub status_code: u16,
    pub reason: String,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl RtspResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn cseq(&self) -> Option<u32> {
        self.header("cseq")
            .and_then(|v| v.trim().parse::<u32>().ok())
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = format!("{} {} {}\r\n", self.version, self.status_code, self.reason);
        for (k, v) in &self.headers {
            out.push_str(&format!("{k}: {v}\r\n"));
        }
        if !self.body.is_empty() && self.header("content-length").is_none() {
            out.push_str(&format!("Content-Length: {}\r\n", self.body.len()));
        }
        out.push_str("\r\n");
        let mut bytes = out.into_bytes();
        bytes.extend_from_slice(&self.body);
        bytes
    }
}

/// Either an RTSP request or response parsed from a TCP stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RtspMessage {
    Request(RtspRequest),
    Response(RtspResponse),
}

/// Incremental RTSP parser handling partial TCP reads and pipelined/multi-message buffers.
#[derive(Debug, Default)]
pub struct RtspParser {
    buf: Vec<u8>,
}

impl RtspParser {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn push(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    /// Try to extract the next complete RTSP message from the internal buffer.
    /// Returns `Ok(None)` when more bytes are needed.
    pub fn next_message(&mut self) -> AppResult<Option<RtspMessage>> {
        let Some(header_end) = find_crlf_crlf(&self.buf) else {
            return Ok(None);
        };

        let header_bytes = &self.buf[..header_end];
        let header_str = std::str::from_utf8(header_bytes).map_err(|e| {
            AppError::ConnectionFailed(format!("RTSP header is not valid UTF-8: {e}"))
        })?;

        let mut lines = header_str.split("\r\n");
        let start_line = lines
            .next()
            .ok_or_else(|| {
                AppError::ConnectionFailed("RTSP message missing start line".to_string())
            })?
            .to_string();

        let mut headers = HashMap::new();
        for line in lines {
            if line.is_empty() {
                continue;
            }
            let (name, val) = line.split_once(':').ok_or_else(|| {
                AppError::ConnectionFailed(format!("malformed RTSP header line: {line}"))
            })?;
            headers.insert(name.trim().to_ascii_lowercase(), val.trim().to_string());
        }

        let content_length: usize = match headers.get("content-length") {
            Some(v) => v.parse::<usize>().map_err(|e| {
                AppError::ConnectionFailed(format!("invalid Content-Length '{v}': {e}"))
            })?,
            None => 0,
        };

        let body_start = header_end + 4;
        if self.buf.len() < body_start + content_length {
            return Ok(None);
        }

        let body = self.buf[body_start..body_start + content_length].to_vec();
        self.buf.drain(..body_start + content_length);

        if start_line.starts_with("RTSP/") {
            let mut parts = start_line.splitn(3, ' ');
            let version = parts.next().unwrap_or("RTSP/1.0").to_string();
            let code_str = parts.next().ok_or_else(|| {
                AppError::ConnectionFailed(format!("malformed RTSP status line: {start_line}"))
            })?;
            let status_code = code_str.parse::<u16>().map_err(|e| {
                AppError::ConnectionFailed(format!("invalid RTSP status code '{code_str}': {e}"))
            })?;
            let reason = parts.next().unwrap_or("").to_string();

            Ok(Some(RtspMessage::Response(RtspResponse {
                version,
                status_code,
                reason,
                headers,
                body,
            })))
        } else {
            let mut parts = start_line.splitn(3, ' ');
            let method = parts
                .next()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    AppError::ConnectionFailed(format!("malformed RTSP request line: {start_line}"))
                })?
                .to_string();
            let uri = parts
                .next()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    AppError::ConnectionFailed(format!("RTSP request missing URI: {start_line}"))
                })?
                .to_string();
            let version = parts.next().unwrap_or("RTSP/1.0").to_string();

            Ok(Some(RtspMessage::Request(RtspRequest {
                method,
                uri,
                version,
                headers,
                body,
            })))
        }
    }
}

fn find_crlf_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

struct ActiveRtspServer {
    stop_tx: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

/// Native Tokio TCP RTSP server acting as the Wi-Fi Display (Miracast) Source.
pub struct WfdRtspServer {
    active: Arc<Mutex<Option<ActiveRtspServer>>>,
}

impl Default for WfdRtspServer {
    fn default() -> Self {
        Self::new()
    }
}

impl WfdRtspServer {
    pub fn new() -> Self {
        Self {
            active: Arc::new(Mutex::new(None)),
        }
    }

    pub async fn is_running(&self) -> bool {
        self.active.lock().await.is_some()
    }

    /// Bind to `local_ip:port` and accept incoming WFD Sink RTSP connections.
    pub async fn start(
        &self,
        local_ip: &str,
        port: u16,
        ui_tx: async_channel::Sender<WfdRtspEvent>,
    ) -> AppResult<()> {
        self.stop().await;

        let ip: IpAddr = local_ip.parse().map_err(|e| {
            AppError::ConnectionFailed(format!("invalid P2P local IP '{local_ip}': {e}"))
        })?;
        let addr = SocketAddr::new(ip, port);
        let listener = TcpListener::bind(addr).await.map_err(|e| {
            AppError::ConnectionFailed(format!("failed to bind RTSP listener on {addr}: {e}"))
        })?;

        info!(%addr, "WFD RTSP Source listener bound");
        let _ = ui_tx
            .send(WfdRtspEvent::StateChanged(WfdRtspState::Listening {
                bind_addr: local_ip.to_string(),
                port,
            }))
            .await;

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let active_ref = self.active.clone();
        let bound_ip = local_ip.to_string();

        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            info!("WFD RTSP listener stopping on cancellation");
                            break;
                        }
                    }
                    accept_res = listener.accept() => {
                        match accept_res {
                            Ok((stream, peer_addr)) => {
                                info!(%peer_addr, "WFD Sink connected to RTSP listener");
                                let _ = ui_tx
                                    .send(WfdRtspEvent::StateChanged(WfdRtspState::SinkConnected {
                                        peer_addr: peer_addr.to_string(),
                                    }))
                                    .await;

                                if let Err(e) = handle_wfd_sink_session(
                                    stream,
                                    peer_addr,
                                    &bound_ip,
                                    &mut stop_rx,
                                    &ui_tx,
                                )
                                .await
                                {
                                    warn!(%peer_addr, error = %e, "WFD RTSP session ended with error");
                                    let _ = ui_tx
                                        .send(WfdRtspEvent::StateChanged(WfdRtspState::Failed {
                                            reason: e.to_string(),
                                        }))
                                        .await;
                                    let _ = ui_tx.send(WfdRtspEvent::Error(e.to_string())).await;
                                }

                                if *stop_rx.borrow() {
                                    break;
                                }
                            }
                            Err(e) => {
                                error!(error = %e, "RTSP accept failed");
                                let _ = ui_tx
                                    .send(WfdRtspEvent::StateChanged(WfdRtspState::Failed {
                                        reason: format!("RTSP accept failed: {e}"),
                                    }))
                                    .await;
                                break;
                            }
                        }
                    }
                }
            }

            let mut guard = active_ref.lock().await;
            *guard = None;
            let _ = ui_tx
                .send(WfdRtspEvent::StateChanged(WfdRtspState::Stopped))
                .await;
        });

        let mut guard = self.active.lock().await;
        *guard = Some(ActiveRtspServer { stop_tx, handle });
        Ok(())
    }

    /// Stop the RTSP listener and any active sink session cleanly.
    pub async fn stop(&self) {
        let server = {
            let mut guard = self.active.lock().await;
            guard.take()
        };
        if let Some(s) = server {
            let _ = s.stop_tx.send(true);
            let _ = timeout(Duration::from_secs(2), s.handle).await;
            info!("WFD RTSP server stopped");
        }
    }

    pub async fn shutdown(&self) {
        self.stop().await;
    }
}

async fn handle_wfd_sink_session(
    mut stream: TcpStream,
    peer_addr: SocketAddr,
    local_ip: &str,
    stop_rx: &mut watch::Receiver<bool>,
    ui_tx: &async_channel::Sender<WfdRtspEvent>,
) -> AppResult<()> {
    let mut parser = RtspParser::new();
    let mut next_cseq: u32 = 1;

    // Step 1: Send M1 OPTIONS request from Source -> Sink
    let m1_cseq = next_cseq;
    next_cseq += 1;
    let m1 = build_m1_options_request(m1_cseq);
    send_rtsp_message(&mut stream, &m1.to_bytes(), "OUT M1 OPTIONS").await?;

    let mut m1_acked = false;
    let mut m2_handled = false;
    let mut m3_sent = false;
    let mut m3_cseq: Option<u32> = None;
    let mut m4_cseq: Option<u32> = None;
    let mut m5_cseq: Option<u32> = None;
    let mut accepted_selected: Option<SelectedWfdParameters> = None;
    let mut pending_selected: Option<SelectedWfdParameters> = None;
    let mut reserved_rtp_socket: Option<UdpSocket> = None;
    let mut session_id: Option<String> = None;
    let mut m6_setup_done = false;
    let mut playing = false;
    let mut sink_methods: Vec<String> = Vec::new();
    let mut keepalive_tick = tokio::time::interval(KEEPALIVE_INTERVAL);
    keepalive_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut read_buf = [0u8; 4096];

    loop {
        if *stop_rx.borrow() {
            if playing {
                let cseq = next_cseq;
                let td = build_teardown_trigger_request(cseq, session_id.as_deref());
                let _ = timeout(
                    Duration::from_secs(1),
                    send_rtsp_message(&mut stream, &td.to_bytes(), "OUT TEARDOWN trigger"),
                )
                .await;
            }
            return Ok(());
        }

        // Once both M1 and M2 are complete, send M3 GET_PARAMETER capability request
        if m1_acked && m2_handled && !m3_sent {
            let cseq = next_cseq;
            next_cseq += 1;
            m3_cseq = Some(cseq);
            m3_sent = true;
            let m3 = build_m3_get_parameter_request(cseq);
            send_rtsp_message(&mut stream, &m3.to_bytes(), "OUT M3 GET_PARAMETER").await?;
        }

        let n = if playing {
            tokio::select! {
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        debug!(%peer_addr, "closing RTSP sink session on stop");
                        let cseq = next_cseq;
                        let td = build_teardown_trigger_request(cseq, session_id.as_deref());
                        let _ = timeout(
                            Duration::from_secs(1),
                            send_rtsp_message(&mut stream, &td.to_bytes(), "OUT TEARDOWN trigger"),
                        ).await;
                        return Ok(());
                    }
                    continue;
                }
                _ = keepalive_tick.tick() => {
                    if let Some(sid) = session_id.as_deref() {
                        let cseq = next_cseq;
                        next_cseq += 1;
                        let ka = build_m16_keepalive_request(cseq, sid);
                        send_rtsp_message(&mut stream, &ka.to_bytes(), "OUT M16 GET_PARAMETER keep-alive").await?;
                    }
                    continue;
                }
                res = stream.read(&mut read_buf) => {
                    match res {
                        Ok(0) => {
                            info!(%peer_addr, "WFD Sink closed RTSP TCP connection");
                            return Err(AppError::ConnectionFailed("TV closed RTSP connection".into()));
                        }
                        Ok(n) => n,
                        Err(e) => {
                            return Err(AppError::ConnectionFailed(format!("RTSP read error: {e}")));
                        }
                    }
                }
            }
        } else {
            tokio::select! {
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        debug!(%peer_addr, "closing RTSP sink session on stop");
                        return Ok(());
                    }
                    continue;
                }
                res = timeout(RTSP_IO_TIMEOUT, stream.read(&mut read_buf)) => {
                    match res {
                        Ok(Ok(0)) => {
                            info!(%peer_addr, "WFD Sink closed RTSP TCP connection");
                            return Ok(());
                        }
                        Ok(Ok(n)) => n,
                        Ok(Err(e)) => {
                            return Err(AppError::ConnectionFailed(format!("RTSP read error: {e}")));
                        }
                        Err(_) => {
                            return Err(AppError::Timeout("waiting for RTSP message from sink".into()));
                        }
                    }
                }
            }
        };

        parser.push(&read_buf[..n]);

        while let Some(msg) = parser.next_message()? {
            match msg {
                RtspMessage::Response(resp) => {
                    info!(
                        %peer_addr,
                        status = resp.status_code,
                        cseq = ?resp.cseq(),
                        "IN RTSP Response: {} {}",
                        resp.status_code,
                        resp.reason
                    );
                    if resp.cseq() == Some(m1_cseq) && resp.status_code == 200 {
                        m1_acked = true;
                        sink_methods = parse_public_methods(resp.headers.get("public"));
                        if m2_handled {
                            let _ = ui_tx
                                .send(WfdRtspEvent::StateChanged(WfdRtspState::M1M2Completed {
                                    peer_addr: peer_addr.to_string(),
                                    sink_methods: sink_methods.clone(),
                                }))
                                .await;
                        }
                    } else if m3_cseq.is_some() && resp.cseq() == m3_cseq {
                        if resp.status_code == 200 {
                            let body_text = String::from_utf8_lossy(&resp.body);
                            let caps = parse_wfd_parameters(&body_text);
                            info!(%peer_addr, ?caps, "parsed M3 WFD Sink capabilities");
                            let _ = ui_tx
                                .send(WfdRtspEvent::StateChanged(WfdRtspState::M3Completed {
                                    peer_addr: peer_addr.to_string(),
                                    capabilities: caps.clone(),
                                }))
                                .await;

                            let _ = ui_tx
                                .send(WfdRtspEvent::StateChanged(
                                    WfdRtspState::SelectingCapabilities {
                                        peer_addr: peer_addr.to_string(),
                                    },
                                ))
                                .await;

                            let source_caps = match SourceCapabilities::probe_system() {
                                Ok(c) => c,
                                Err(e) => {
                                    let reason = e.to_string();
                                    let _ = ui_tx
                                        .send(WfdRtspEvent::StateChanged(
                                            WfdRtspState::NegotiationFailed {
                                                reason: reason.clone(),
                                            },
                                        ))
                                        .await;
                                    return Err(e);
                                }
                            };

                            let (selected, udp_sock) =
                                match select_and_reserve_m4(&caps, local_ip, &source_caps).await {
                                    Ok(res) => res,
                                    Err(e) => {
                                        let reason = e.to_string();
                                        let _ = ui_tx
                                            .send(WfdRtspEvent::StateChanged(
                                                WfdRtspState::NegotiationFailed {
                                                    reason: reason.clone(),
                                                },
                                            ))
                                            .await;
                                        return Err(e);
                                    }
                                };

                            reserved_rtp_socket = Some(udp_sock);
                            let cseq = next_cseq;
                            next_cseq += 1;
                            m4_cseq = Some(cseq);
                            let m4 = build_m4_set_parameter_request(cseq, &selected);
                            let summary = format!(
                                "video={}, audio={}",
                                selected.video_formats,
                                selected.audio_codecs.as_deref().unwrap_or("none")
                            );
                            pending_selected = Some(selected);

                            send_rtsp_message(&mut stream, &m4.to_bytes(), "OUT M4 SET_PARAMETER")
                                .await?;
                            let _ = ui_tx
                                .send(WfdRtspEvent::StateChanged(WfdRtspState::M4Sent {
                                    peer_addr: peer_addr.to_string(),
                                    cseq,
                                    summary,
                                }))
                                .await;
                            let _ = ui_tx
                                .send(WfdRtspEvent::StateChanged(
                                    WfdRtspState::WaitingForM4Response {
                                        peer_addr: peer_addr.to_string(),
                                        cseq,
                                    },
                                ))
                                .await;
                        } else {
                            return Err(AppError::ConnectionFailed(format!(
                                "Sink rejected M3 GET_PARAMETER with {} {}",
                                resp.status_code, resp.reason
                            )));
                        }
                    } else if m4_cseq.is_some() && resp.cseq() == m4_cseq {
                        if resp.status_code == 200 {
                            if let Some(selected) = pending_selected.take() {
                                info!(%peer_addr, ?selected, "M4 SET_PARAMETER accepted by WFD Sink");
                                accepted_selected = Some(selected.clone());
                                let _ = ui_tx
                                    .send(WfdRtspEvent::StateChanged(WfdRtspState::M4Accepted {
                                        peer_addr: peer_addr.to_string(),
                                        selected,
                                    }))
                                    .await;

                                // Send M5 SET_PARAMETER (wfd_trigger_method: SETUP)
                                let cseq = next_cseq;
                                next_cseq += 1;
                                m5_cseq = Some(cseq);
                                let m5 = build_m5_trigger_setup_request(cseq);
                                send_rtsp_message(
                                    &mut stream,
                                    &m5.to_bytes(),
                                    "OUT M5 SETUP trigger",
                                )
                                .await?;
                                let _ = ui_tx
                                    .send(WfdRtspEvent::StateChanged(WfdRtspState::M5Sent {
                                        peer_addr: peer_addr.to_string(),
                                        cseq,
                                    }))
                                    .await;
                            }
                        } else {
                            let body_text = String::from_utf8_lossy(&resp.body);
                            let wfd_error = parse_wfd_error(&body_text);
                            error!(
                                %peer_addr,
                                status = resp.status_code,
                                reason = %resp.reason,
                                ?wfd_error,
                                "M4 SET_PARAMETER rejected by WFD Sink"
                            );
                            let _ = ui_tx
                                .send(WfdRtspEvent::StateChanged(WfdRtspState::M4Rejected {
                                    peer_addr: peer_addr.to_string(),
                                    status_code: resp.status_code,
                                    reason: resp.reason.clone(),
                                    wfd_error: wfd_error.clone(),
                                }))
                                .await;
                            return Err(AppError::ConnectionFailed(format!(
                                "M4 SET_PARAMETER rejected: {} {}{}",
                                resp.status_code,
                                resp.reason,
                                wfd_error.map(|e| format!(" ({e})")).unwrap_or_default()
                            )));
                        }
                    } else if m5_cseq.is_some() && resp.cseq() == m5_cseq {
                        if resp.status_code == 200 {
                            info!(%peer_addr, "M5 SETUP trigger accepted; waiting for M6 SETUP");
                        } else {
                            return Err(AppError::ConnectionFailed(format!(
                                "Sink rejected M5 SETUP trigger with {} {}",
                                resp.status_code, resp.reason
                            )));
                        }
                    }
                }
                RtspMessage::Request(req) => {
                    info!(
                        %peer_addr,
                        method = %req.method,
                        uri = %req.uri,
                        cseq = ?req.cseq(),
                        "IN RTSP Request"
                    );
                    let resp = match req.method.as_str() {
                        "SETUP" => {
                            if let Some(selected) = accepted_selected.as_ref() {
                                let client_port = parse_setup_client_port(req.header("transport"))
                                    .unwrap_or(selected.sink_rtp_port);
                                let sid = session_id
                                    .get_or_insert_with(|| "11223344".to_string())
                                    .clone();
                                let server_port = selected.reserved_local_rtp_port;
                                m6_setup_done = true;

                                let mut headers = HashMap::new();
                                if let Some(cseq) = req.cseq() {
                                    headers.insert("CSeq".to_string(), cseq.to_string());
                                }
                                headers.insert("Session".to_string(), format!("{sid};timeout=60"));
                                headers.insert(
                                    "Transport".to_string(),
                                    format!(
                                        "RTP/AVP/UDP;unicast;client_port={client_port};server_port={server_port}"
                                    ),
                                );
                                let _ = ui_tx
                                    .send(WfdRtspEvent::StateChanged(
                                        WfdRtspState::M6SetupCompleted {
                                            peer_addr: peer_addr.to_string(),
                                            session_id: sid,
                                            server_rtp_port: server_port,
                                            client_rtp_port: client_port,
                                        },
                                    ))
                                    .await;
                                RtspResponse {
                                    version: "RTSP/1.0".to_string(),
                                    status_code: 200,
                                    reason: "OK".to_string(),
                                    headers,
                                    body: Vec::new(),
                                }
                            } else {
                                build_error_response(
                                    req.cseq(),
                                    455,
                                    "Method Not Valid in This State",
                                )
                            }
                        }
                        "PLAY" => {
                            if !m6_setup_done {
                                build_error_response(
                                    req.cseq(),
                                    455,
                                    "Method Not Valid in This State",
                                )
                            } else {
                                let mut headers = HashMap::new();
                                if let Some(cseq) = req.cseq() {
                                    headers.insert("CSeq".to_string(), cseq.to_string());
                                }
                                if let Some(sid) = session_id.as_deref() {
                                    headers.insert("Session".to_string(), sid.to_string());
                                }
                                RtspResponse {
                                    version: "RTSP/1.0".to_string(),
                                    status_code: 200,
                                    reason: "OK".to_string(),
                                    headers,
                                    body: Vec::new(),
                                }
                            }
                        }
                        "TEARDOWN" => {
                            let mut headers = HashMap::new();
                            if let Some(cseq) = req.cseq() {
                                headers.insert("CSeq".to_string(), cseq.to_string());
                            }
                            if let Some(sid) = session_id.as_deref() {
                                headers.insert("Session".to_string(), sid.to_string());
                            }
                            RtspResponse {
                                version: "RTSP/1.0".to_string(),
                                status_code: 200,
                                reason: "OK".to_string(),
                                headers,
                                body: Vec::new(),
                            }
                        }
                        _ => handle_incoming_request(&req),
                    };

                    let label = format!("OUT {} {}", resp.status_code, resp.reason);
                    send_rtsp_message(&mut stream, &resp.to_bytes(), &label).await?;

                    if req.method == "OPTIONS" && resp.status_code == 200 {
                        m2_handled = true;
                        if m1_acked {
                            let _ = ui_tx
                                .send(WfdRtspEvent::StateChanged(WfdRtspState::M1M2Completed {
                                    peer_addr: peer_addr.to_string(),
                                    sink_methods: sink_methods.clone(),
                                }))
                                .await;
                        }
                    } else if req.method == "PLAY" && resp.status_code == 200 {
                        playing = true;
                        // Release the probe UDP socket so GStreamer udpsink can bind the exact server_port
                        drop(reserved_rtp_socket.take());
                        if let Some(selected) = accepted_selected.clone() {
                            let _ = ui_tx
                                .send(WfdRtspEvent::StateChanged(WfdRtspState::Playing {
                                    peer_addr: peer_addr.to_string(),
                                    sink_ip: peer_addr.ip().to_string(),
                                    sink_rtp_port: selected.sink_rtp_port,
                                    server_rtp_port: selected.reserved_local_rtp_port,
                                    selected,
                                }))
                                .await;
                        }
                    } else if req.method == "TEARDOWN" && resp.status_code == 200 {
                        let _ = ui_tx
                            .send(WfdRtspEvent::StateChanged(
                                WfdRtspState::TeardownCompleted {
                                    peer_addr: peer_addr.to_string(),
                                },
                            ))
                            .await;
                        return Ok(());
                    }
                }
            }
        }
    }
}

async fn send_rtsp_message(stream: &mut TcpStream, bytes: &[u8], label: &str) -> AppResult<()> {
    let preview = String::from_utf8_lossy(bytes);
    info!(msg_label = label, payload = %preview.trim_end(), "sending RTSP message");
    timeout(RTSP_IO_TIMEOUT, stream.write_all(bytes))
        .await
        .map_err(|_| AppError::Timeout(format!("sending {label}")))?
        .map_err(|e| AppError::ConnectionFailed(format!("RTSP write error ({label}): {e}")))?;
    Ok(())
}

/// Build M1 `OPTIONS * RTSP/1.0` request from WFD Source.
pub fn build_m1_options_request(cseq: u32) -> RtspRequest {
    let mut headers = HashMap::new();
    headers.insert("CSeq".to_string(), cseq.to_string());
    headers.insert("Require".to_string(), WFD_REQUIRE_TAG.to_string());
    RtspRequest {
        method: "OPTIONS".to_string(),
        uri: "*".to_string(),
        version: "RTSP/1.0".to_string(),
        headers,
        body: Vec::new(),
    }
}

/// Build M3 `GET_PARAMETER` capability request from WFD Source.
pub fn build_m3_get_parameter_request(cseq: u32) -> RtspRequest {
    let body = b"wfd_video_formats\r\nwfd_audio_codecs\r\nwfd_client_rtp_ports\r\nwfd_content_protection\r\nwfd_display_edid\r\nwfd_coupled_sink\r\n".to_vec();
    let mut headers = HashMap::new();
    headers.insert("CSeq".to_string(), cseq.to_string());
    headers.insert("Content-Type".to_string(), "text/parameters".to_string());
    headers.insert("Content-Length".to_string(), body.len().to_string());
    RtspRequest {
        method: "GET_PARAMETER".to_string(),
        uri: "rtsp://localhost/wfd1.0".to_string(),
        version: "RTSP/1.0".to_string(),
        headers,
        body,
    }
}

/// Build M5 `SET_PARAMETER` (`wfd_trigger_method: SETUP`) request from WFD Source.
pub fn build_m5_trigger_setup_request(cseq: u32) -> RtspRequest {
    let body = b"wfd_trigger_method: SETUP\r\n".to_vec();
    let mut headers = HashMap::new();
    headers.insert("CSeq".to_string(), cseq.to_string());
    headers.insert("Content-Type".to_string(), "text/parameters".to_string());
    headers.insert("Content-Length".to_string(), body.len().to_string());
    RtspRequest {
        method: "SET_PARAMETER".to_string(),
        uri: "rtsp://localhost/wfd1.0".to_string(),
        version: "RTSP/1.0".to_string(),
        headers,
        body,
    }
}

/// Build M16 `GET_PARAMETER` keep-alive request from WFD Source.
pub fn build_m16_keepalive_request(cseq: u32, session_id: &str) -> RtspRequest {
    let mut headers = HashMap::new();
    headers.insert("CSeq".to_string(), cseq.to_string());
    headers.insert("Session".to_string(), session_id.to_string());
    RtspRequest {
        method: "GET_PARAMETER".to_string(),
        uri: "rtsp://localhost/wfd1.0".to_string(),
        version: "RTSP/1.0".to_string(),
        headers,
        body: Vec::new(),
    }
}

/// Build `SET_PARAMETER` (`wfd_trigger_method: TEARDOWN`) request from WFD Source.
pub fn build_teardown_trigger_request(cseq: u32, session_id: Option<&str>) -> RtspRequest {
    let body = b"wfd_trigger_method: TEARDOWN\r\n".to_vec();
    let mut headers = HashMap::new();
    headers.insert("CSeq".to_string(), cseq.to_string());
    if let Some(sid) = session_id {
        headers.insert("Session".to_string(), sid.to_string());
    }
    headers.insert("Content-Type".to_string(), "text/parameters".to_string());
    headers.insert("Content-Length".to_string(), body.len().to_string());
    RtspRequest {
        method: "SET_PARAMETER".to_string(),
        uri: "rtsp://localhost/wfd1.0".to_string(),
        version: "RTSP/1.0".to_string(),
        headers,
        body,
    }
}

pub fn build_error_response(cseq: Option<u32>, status_code: u16, reason: &str) -> RtspResponse {
    let mut headers = HashMap::new();
    if let Some(c) = cseq {
        headers.insert("CSeq".to_string(), c.to_string());
    }
    RtspResponse {
        version: "RTSP/1.0".to_string(),
        status_code,
        reason: reason.to_string(),
        headers,
        body: Vec::new(),
    }
}

/// Parse `client_port=<port>` or `client_port=<port>-<rtcp>` from a `SETUP` `Transport` header.
pub fn parse_setup_client_port(transport: Option<&str>) -> Option<u16> {
    let raw = transport?;
    for part in raw.split(';') {
        let trimmed = part.trim();
        if let Some(ports) = trimmed.strip_prefix("client_port=") {
            let first = ports.split('-').next()?.trim();
            if let Ok(p) = first.parse::<u16>() {
                if p > 0 {
                    return Some(p);
                }
            }
        }
    }
    None
}

/// Handle an incoming RTSP request from the WFD Sink (M2 OPTIONS or unsupported methods).
pub fn handle_incoming_request(req: &RtspRequest) -> RtspResponse {
    let mut headers = HashMap::new();
    if let Some(cseq) = req.cseq() {
        headers.insert("CSeq".to_string(), cseq.to_string());
    }

    match req.method.as_str() {
        "OPTIONS" => {
            headers.insert("Public".to_string(), SUPPORTED_SOURCE_METHODS.to_string());
            RtspResponse {
                version: "RTSP/1.0".to_string(),
                status_code: 200,
                reason: "OK".to_string(),
                headers,
                body: Vec::new(),
            }
        }
        "GET_PARAMETER" | "SET_PARAMETER" => RtspResponse {
            version: "RTSP/1.0".to_string(),
            status_code: 200,
            reason: "OK".to_string(),
            headers,
            body: Vec::new(),
        },
        _ => RtspResponse {
            version: "RTSP/1.0".to_string(),
            status_code: 501,
            reason: "Not Implemented".to_string(),
            headers,
            body: Vec::new(),
        },
    }
}

pub fn parse_public_methods(header: Option<&String>) -> Vec<String> {
    header
        .map(|s| {
            s.split(',')
                .map(|m| m.trim().to_string())
                .filter(|m| !m.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

/// Parse `key: value` lines from a WFD `text/parameters` response body.
pub fn parse_wfd_parameters(body: &str) -> WfdCapabilities {
    let mut caps = WfdCapabilities::default();
    for line in body.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_string();
            let val = v.trim().to_string();
            match key.as_str() {
                "wfd_video_formats" => caps.video_formats = Some(val.clone()),
                "wfd_audio_codecs" => caps.audio_codecs = Some(val.clone()),
                "wfd_client_rtp_ports" => caps.client_rtp_ports = Some(val.clone()),
                _ => {}
            }
            caps.raw_parameters.insert(key, val);
        }
    }
    caps
}

/// Extract WFD error details from an M4 error response body (if any).
pub fn parse_wfd_error(body: &str) -> Option<String> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return None;
    }
    for line in trimmed.lines() {
        let l = line.trim();
        if l.starts_with("wfd_error") || !l.is_empty() {
            return Some(l.to_string());
        }
    }
    None
}

async fn select_and_reserve_m4(
    sink_caps: &WfdCapabilities,
    local_ip: &str,
    source_caps: &SourceCapabilities,
) -> AppResult<(SelectedWfdParameters, UdpSocket)> {
    let ip: IpAddr = local_ip.parse().map_err(|e| {
        AppError::ConnectionFailed(format!("invalid P2P local IP '{local_ip}': {e}"))
    })?;
    let udp_sock = UdpSocket::bind(SocketAddr::new(ip, 0)).await.map_err(|e| {
        AppError::ConnectionFailed(format!(
            "failed to reserve local RTP UDP port on {local_ip}: {e}"
        ))
    })?;
    let local_rtp_port = udp_sock
        .local_addr()
        .map_err(|e| AppError::ConnectionFailed(format!("failed to read local RTP port: {e}")))?
        .port();

    let selected = select_m4_parameters(sink_caps, local_ip, local_rtp_port, source_caps)?;
    Ok((selected, udp_sock))
}

/// Select mutually supported WFD video, audio, presentation URL, and RTP ports for M4.
pub fn select_m4_parameters(
    sink_caps: &WfdCapabilities,
    local_ip: &str,
    reserved_local_rtp_port: u16,
    source_caps: &SourceCapabilities,
) -> AppResult<SelectedWfdParameters> {
    let sink_video = sink_caps.video_formats.as_deref().ok_or_else(|| {
        AppError::ConnectionFailed("Sink M3 response missing wfd_video_formats".into())
    })?;
    let video_formats = select_video_format(sink_video, source_caps)?;

    let audio_codecs = select_audio_codec(sink_caps.audio_codecs.as_deref(), source_caps)?;

    let sink_rtp_raw = sink_caps.client_rtp_ports.as_deref().ok_or_else(|| {
        AppError::ConnectionFailed("Sink M3 response missing wfd_client_rtp_ports".into())
    })?;
    let (client_rtp_ports, sink_rtp_port) = parse_client_rtp_port(sink_rtp_raw)?;

    let presentation_url = format!("rtsp://{local_ip}/wfd1.0/streamid=0 none");

    Ok(SelectedWfdParameters {
        video_formats,
        audio_codecs,
        presentation_url,
        client_rtp_ports,
        sink_rtp_port,
        reserved_local_rtp_port,
    })
}

/// Select a single mutually supported H.264 profile, level, and CEA resolution bit.
pub fn select_video_format(sink_val: &str, src: &SourceCapabilities) -> AppResult<String> {
    if !src.has_h264_encoder {
        return Err(AppError::ConnectionFailed(
            "Source has no available H.264 video encoder in GStreamer".to_string(),
        ));
    }

    let tokens: Vec<&str> = sink_val.split_whitespace().collect();
    if tokens.len() < 7 {
        return Err(AppError::ConnectionFailed(format!(
            "invalid Sink wfd_video_formats: '{sink_val}'"
        )));
    }

    let sink_profile = u8::from_str_radix(tokens[2], 16).map_err(|_| {
        AppError::ConnectionFailed(format!("invalid H.264 profile hex: {}", tokens[2]))
    })?;
    let sink_level = u8::from_str_radix(tokens[3], 16).map_err(|_| {
        AppError::ConnectionFailed(format!("invalid H.264 level hex: {}", tokens[3]))
    })?;
    let sink_cea = u32::from_str_radix(tokens[4], 16)
        .map_err(|_| AppError::ConnectionFailed(format!("invalid CEA mask hex: {}", tokens[4])))?;

    let selected_profile: u8 = if src.supports_cbp && (sink_profile & 0x01) != 0 {
        0x01
    } else if src.supports_chp && (sink_profile & 0x02) != 0 {
        0x02
    } else {
        return Err(AppError::ConnectionFailed(format!(
            "no mutually supported H.264 profile (sink=0x{sink_profile:02x})"
        )));
    };

    // Pick highest mutually supported H.264 level bit (4.1=0x08, 4.0=0x04, 3.2=0x02, 3.1=0x01)
    let mut selected_level: u8 = 0;
    for bit in [0x08u8, 0x04, 0x02, 0x01] {
        if (sink_level & bit) != 0 && bit <= src.max_h264_level_bit {
            selected_level = bit;
            break;
        }
    }
    if selected_level == 0 {
        return Err(AppError::ConnectionFailed(format!(
            "no mutually supported H.264 level (sink=0x{sink_level:02x})"
        )));
    }

    // Pick one mutually supported CEA resolution bit (prefer 1080p30, 720p60, 720p30, 480p60)
    let common_cea = sink_cea & src.supported_cea_mask;
    if common_cea == 0 {
        return Err(AppError::ConnectionFailed(format!(
            "no mutually supported CEA resolution (sink=0x{sink_cea:08x})"
        )));
    }
    let mut selected_cea: u32 = 0;
    for bit in [
        0x0000_0080u32,
        0x0000_0020,
        0x0000_0040,
        0x0000_0100,
        0x0000_0001,
    ] {
        if (common_cea & bit) != 0 {
            selected_cea = bit;
            break;
        }
    }
    if selected_cea == 0 {
        // Fallback to lowest set bit in common_cea
        selected_cea = 1u32 << common_cea.trailing_zeros();
    }

    Ok(format!(
        "00 00 {selected_profile:02x} {selected_level:02x} {selected_cea:08x} 00000000 00000000 00 0000 0000 00 0000 0000"
    ))
}

/// Select a single mutually supported audio codec from Sink `wfd_audio_codecs`.
pub fn select_audio_codec(
    sink_val: Option<&str>,
    src: &SourceCapabilities,
) -> AppResult<Option<String>> {
    let Some(raw) = sink_val else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
        return Ok(None);
    }

    let mut sink_lpcm_modes: u32 = 0;
    let mut sink_aac_modes: u32 = 0;

    for entry in trimmed.split(',') {
        let parts: Vec<&str> = entry.split_whitespace().collect();
        if parts.len() >= 2 {
            let modes = u32::from_str_radix(parts[1], 16).unwrap_or(0);
            if parts[0].eq_ignore_ascii_case("LPCM") {
                sink_lpcm_modes |= modes;
            } else if parts[0].eq_ignore_ascii_case("AAC") {
                sink_aac_modes |= modes;
            }
        }
    }

    if src.has_aac_encoder && sink_aac_modes != 0 {
        // Prefer 48kHz 2ch (bit 0 = 0x01)
        let bit = if (sink_aac_modes & 0x01) != 0 {
            0x01
        } else {
            1u32 << sink_aac_modes.trailing_zeros()
        };
        return Ok(Some(format!("AAC {bit:08x} 00")));
    }

    if src.has_lpcm_audio && sink_lpcm_modes != 0 {
        // Prefer 48kHz 16-bit 2ch (bit 1 = 0x02), else 44.1kHz (bit 0 = 0x01)
        let bit = if (sink_lpcm_modes & 0x02) != 0 {
            0x02
        } else if (sink_lpcm_modes & 0x01) != 0 {
            0x01
        } else {
            1u32 << sink_lpcm_modes.trailing_zeros()
        };
        return Ok(Some(format!("LPCM {bit:08x} 00")));
    }

    Ok(None)
}

/// Validate and normalize Sink `wfd_client_rtp_ports` and extract its primary RTP port.
pub fn parse_client_rtp_port(raw: &str) -> AppResult<(String, u16)> {
    let tokens: Vec<&str> = raw.split_whitespace().collect();
    if tokens.len() < 4 || !tokens[0].starts_with("RTP/AVP/UDP") {
        return Err(AppError::ConnectionFailed(format!(
            "unsupported wfd_client_rtp_ports: '{raw}'"
        )));
    }
    let port: u16 = tokens[1].parse().map_err(|_| {
        AppError::ConnectionFailed(format!("invalid Sink RTP port '{}'", tokens[1]))
    })?;
    if port == 0 {
        return Err(AppError::ConnectionFailed(
            "Sink advertised invalid RTP port 0".to_string(),
        ));
    }
    let normalized = format!("{} {} 0 mode=play", tokens[0], port);
    Ok((normalized, port))
}

/// Build M4 `SET_PARAMETER` request from Source -> Sink.
pub fn build_m4_set_parameter_request(cseq: u32, selected: &SelectedWfdParameters) -> RtspRequest {
    let mut body = format!("wfd_video_formats: {}\r\n", selected.video_formats);
    if let Some(audio) = &selected.audio_codecs {
        body.push_str(&format!("wfd_audio_codecs: {audio}\r\n"));
    }
    body.push_str(&format!(
        "wfd_presentation_URL: {}\r\n",
        selected.presentation_url
    ));
    body.push_str(&format!(
        "wfd_client_rtp_ports: {}\r\n",
        selected.client_rtp_ports
    ));

    let body_bytes = body.into_bytes();
    let mut headers = HashMap::new();
    headers.insert("CSeq".to_string(), cseq.to_string());
    headers.insert("Content-Type".to_string(), "text/parameters".to_string());
    headers.insert("Content-Length".to_string(), body_bytes.len().to_string());

    RtspRequest {
        method: "SET_PARAMETER".to_string(),
        uri: "rtsp://localhost/wfd1.0".to_string(),
        version: "RTSP/1.0".to_string(),
        headers,
        body: body_bytes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_complete_rtsp_request_with_cseq_and_body() {
        let raw = b"SET_PARAMETER rtsp://localhost/wfd1.0 RTSP/1.0\r\nCSeq: 4\r\nContent-Type: text/parameters\r\nContent-Length: 22\r\n\r\nwfd_trigger_method: TE";
        let mut parser = RtspParser::new();
        parser.push(raw);

        match parser.next_message().unwrap().unwrap() {
            RtspMessage::Request(req) => {
                assert_eq!(req.method, "SET_PARAMETER");
                assert_eq!(req.cseq(), Some(4));
                assert_eq!(req.body, b"wfd_trigger_method: TE");
            }
            _ => panic!("expected Request"),
        }
        assert!(parser.next_message().unwrap().is_none());
    }

    #[test]
    fn handles_partial_tcp_reads_and_multiple_messages_in_single_read() {
        let msg1 = b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\n\r\n";
        let msg2 = b"RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Length: 5\r\n\r\nhello";
        let mut combined = Vec::new();
        combined.extend_from_slice(msg1);
        combined.extend_from_slice(msg2);

        let mut parser = RtspParser::new();
        // Feed first 15 bytes (partial)
        parser.push(&combined[..15]);
        assert!(parser.next_message().unwrap().is_none());

        // Feed the rest at once (both messages now complete)
        parser.push(&combined[15..]);
        assert!(matches!(
            parser.next_message().unwrap().unwrap(),
            RtspMessage::Request(_)
        ));
        match parser.next_message().unwrap().unwrap() {
            RtspMessage::Response(resp) => {
                assert_eq!(resp.status_code, 200);
                assert_eq!(resp.cseq(), Some(2));
                assert_eq!(resp.body, b"hello");
            }
            _ => panic!("expected Response"),
        }
        assert!(parser.next_message().unwrap().is_none());
    }

    #[test]
    fn unsupported_method_returns_501_with_cseq() {
        let mut headers = HashMap::new();
        headers.insert("cseq".to_string(), "9".to_string());
        let req = RtspRequest {
            method: "RECORD".to_string(),
            uri: "rtsp://localhost/wfd1.0/streamid=0".to_string(),
            version: "RTSP/1.0".to_string(),
            headers,
            body: Vec::new(),
        };

        let resp = handle_incoming_request(&req);
        assert_eq!(resp.status_code, 501);
        assert_eq!(resp.cseq(), Some(9));
    }

    #[test]
    fn parses_m3_wfd_capabilities_body() {
        let body = "wfd_video_formats: 00 00 02 02 0001FFFF 00000000 00000000 00 0000 0000 00 none none\r\nwfd_audio_codecs: LPCM 00000003 00\r\nwfd_client_rtp_ports: RTP/AVP/UDP;unicast 1028 0 mode=play\r\n";
        let caps = parse_wfd_parameters(body);
        assert!(caps.video_formats.is_some());
        assert!(caps.audio_codecs.is_some());
        assert_eq!(
            caps.client_rtp_ports.as_deref(),
            Some("RTP/AVP/UDP;unicast 1028 0 mode=play")
        );
    }

    #[test]
    fn selects_m4_parameters_from_real_tv_capabilities_and_builds_request() {
        let sink_caps = parse_wfd_parameters(
            "wfd_video_formats: 38 01 01 08 0001ffff 07ffffff 00000fff 02 0000 0000 13 0780 0438\r\n\
             wfd_audio_codecs: LPCM 00000003 02, AAC 00000003 00\r\n\
             wfd_client_rtp_ports: RTP/AVP/UDP;unicast 19000 0 mode=play\r\n",
        );

        let src = SourceCapabilities {
            has_h264_encoder: true,
            supports_cbp: true,
            supports_chp: true,
            max_h264_level_bit: 0x08,
            supported_cea_mask: 0x0001_ffff,
            has_aac_encoder: true,
            has_lpcm_audio: true,
        };

        let selected = select_m4_parameters(&sink_caps, "10.42.0.1", 50000, &src).unwrap();
        assert_eq!(
            selected.video_formats,
            "00 00 01 08 00000080 00000000 00000000 00 0000 0000 00 0000 0000"
        );
        assert_eq!(selected.audio_codecs.as_deref(), Some("AAC 00000001 00"));
        assert_eq!(
            selected.presentation_url,
            "rtsp://10.42.0.1/wfd1.0/streamid=0 none"
        );
        assert_eq!(
            selected.client_rtp_ports,
            "RTP/AVP/UDP;unicast 19000 0 mode=play"
        );
        assert_eq!(selected.sink_rtp_port, 19000);

        let m4 = build_m4_set_parameter_request(3, &selected);
        assert_eq!(m4.method, "SET_PARAMETER");
        assert_eq!(m4.cseq(), Some(3));
        let cl: usize = m4.header("Content-Length").unwrap().parse().unwrap();
        assert_eq!(cl, m4.body.len());

        let body_str = String::from_utf8(m4.body).unwrap();
        assert!(body_str.contains("wfd_video_formats: 00 00 01 08 00000080"));
        assert!(body_str.contains("wfd_audio_codecs: AAC 00000001 00"));
        assert!(body_str.contains("wfd_presentation_URL: rtsp://10.42.0.1/wfd1.0/streamid=0 none"));
        assert!(body_str.contains("wfd_client_rtp_ports: RTP/AVP/UDP;unicast 19000 0 mode=play"));
    }

    #[test]
    fn rejects_unsupported_video_format_or_missing_encoder() {
        let sink_caps = parse_wfd_parameters(
            "wfd_video_formats: 38 01 01 08 0001ffff 07ffffff 00000fff 02 0000 0000 13 0780 0438\r\n\
             wfd_client_rtp_ports: RTP/AVP/UDP;unicast 19000 0 mode=play\r\n",
        );

        let err = select_m4_parameters(&sink_caps, "10.42.0.1", 50000, &SourceCapabilities::none())
            .unwrap_err();
        assert!(err.to_string().contains("H.264"));

        // Sink with only profile bit 0x04 (unsupported)
        let bad_profile_caps = parse_wfd_parameters(
            "wfd_video_formats: 00 00 04 01 00000001 00000000 00000000 00 0000 0000 00 0000 0000\r\n\
             wfd_client_rtp_ports: RTP/AVP/UDP;unicast 19000 0 mode=play\r\n",
        );
        let src = SourceCapabilities {
            has_h264_encoder: true,
            supports_cbp: true,
            supports_chp: false,
            max_h264_level_bit: 0x08,
            supported_cea_mask: 0x0001_ffff,
            has_aac_encoder: false,
            has_lpcm_audio: false,
        };
        assert!(select_m4_parameters(&bad_profile_caps, "10.42.0.1", 50000, &src).is_err());
    }
}
