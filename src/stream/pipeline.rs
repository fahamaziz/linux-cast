use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use gstreamer::prelude::*;
use serde::Serialize;
use tracing::{error, info, warn};

use crate::config::EncoderPreference;
use crate::error::{AppError, AppResult};
use crate::stream::capture::PortalCaptureSession;

/// Configuration for building the Miracast GStreamer media pipeline.
#[derive(Debug, Clone)]
pub struct MediaPipelineConfig {
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub bitrate_kbps: u32,
    pub encoder_preference: EncoderPreference,
    pub audio_enabled: bool,
    pub local_ip: String,
    pub local_rtp_port: u16,
    pub sink_ip: String,
    pub sink_rtp_port: u16,
}

/// Live periodic media statistics (never logged per-frame).
#[derive(Debug, Clone, Default, Serialize)]
pub struct MediaPipelineStats {
    pub encoded_frames: u64,
    pub rtp_packets: u64,
    pub rtp_bytes: u64,
    pub measured_fps: f64,
    pub measured_bitrate_kbps: f64,
    pub encoder_name: String,
    pub audio_active: bool,
}

/// Events emitted by [`WfdMediaPipeline`].
#[derive(Debug, Clone)]
pub enum MediaPipelineEvent {
    EncoderReady {
        encoder_name: String,
        audio_active: bool,
    },
    StreamingActive(MediaPipelineStats),
    Stats(MediaPipelineStats),
    Ended,
    Failed(String),
}

/// Owns the running GStreamer pipeline, portal session, and bus/stats monitor.
pub struct WfdMediaPipeline {
    pipeline: gstreamer::Pipeline,
    stop_flag: Arc<AtomicBool>,
    portal_session: Option<PortalCaptureSession>,
    monitor_handle: Option<tokio::task::JoinHandle<()>>,
}

impl WfdMediaPipeline {
    /// Build and start the GStreamer pipeline from a granted Wayland ScreenCast session.
    pub fn start(
        portal: PortalCaptureSession,
        cfg: MediaPipelineConfig,
        ui_tx: async_channel::Sender<MediaPipelineEvent>,
    ) -> AppResult<Self> {
        gstreamer::init().map_err(|e| AppError::GStreamerInit(e.to_string()))?;

        let encoder_name = select_video_encoder(cfg.encoder_preference)?;
        let audio_encoder = if cfg.audio_enabled {
            select_audio_encoder()
        } else {
            None
        };
        let audio_active = audio_encoder.is_some();

        info!(
            encoder = %encoder_name,
            audio_active,
            width = cfg.width,
            height = cfg.height,
            fps = cfg.fps,
            bitrate_kbps = cfg.bitrate_kbps,
            src = %format!("{}:{}", cfg.local_ip, cfg.local_rtp_port),
            dst = %format!("{}:{}", cfg.sink_ip, cfg.sink_rtp_port),
            node_id = portal.node_id,
            "building GStreamer Miracast media pipeline"
        );

        let pipeline = gstreamer::Pipeline::with_name("linuxcast-wfd-pipeline");

        // Video capture & processing
        let pw_src = make_elem("pipewiresrc", "pw-video-src")?;
        pw_src.set_property("fd", portal.pipewire_fd.as_raw_fd());
        pw_src.set_property("path", portal.node_id.to_string());
        pw_src.set_property("do-timestamp", true);
        pw_src.set_property("keepalive-time", 1000i32);
        pw_src.set_property("resend-last", true);

        let v_queue1 = make_leaky_queue("v-queue-cap", 2)?;
        let v_conv = make_elem("videoconvert", "v-convert")?;
        let v_scale = make_elem("videoscale", "v-scale")?;
        let v_rate = make_elem("videorate", "v-rate")?;

        let raw_caps = gstreamer::Caps::builder("video/x-raw")
            .field("format", "I420")
            .field("width", cfg.width as i32)
            .field("height", cfg.height as i32)
            .field("framerate", gstreamer::Fraction::new(cfg.fps as i32, 1))
            .build();
        let v_raw_filter = make_elem("capsfilter", "v-raw-caps")?;
        v_raw_filter.set_property("caps", &raw_caps);

        let v_enc = build_video_encoder(&encoder_name, &cfg)?;
        let h264parse = make_elem("h264parse", "v-h264parse")?;
        h264parse.set_property("config-interval", -1i32);

        let h264_caps = gstreamer::Caps::builder("video/x-h264")
            .field("stream-format", "byte-stream")
            .field("alignment", "au")
            .build();
        let v_h264_filter = make_elem("capsfilter", "v-h264-caps")?;
        v_h264_filter.set_property("caps", &h264_caps);

        let v_queue2 = make_leaky_queue("v-queue-mux", 4)?;
        let mux = make_elem("mpegtsmux", "ts-mux")?;
        let pay = make_elem("rtpmp2tpay", "rtp-pay")?;
        pay.set_property("pt", 33u32);
        pay.set_property("mtu", 1316u32);

        let udpsink = make_elem("udpsink", "rtp-udpsink")?;
        udpsink.set_property("host", &cfg.sink_ip);
        udpsink.set_property("port", cfg.sink_rtp_port as i32);
        udpsink.set_property("bind-address", &cfg.local_ip);
        udpsink.set_property("bind-port", cfg.local_rtp_port as i32);
        udpsink.set_property("sync", false);
        udpsink.set_property("async", false);

        pipeline
            .add_many([
                &pw_src,
                &v_queue1,
                &v_conv,
                &v_scale,
                &v_rate,
                &v_raw_filter,
                &v_enc,
                &h264parse,
                &v_h264_filter,
                &v_queue2,
                &mux,
                &pay,
                &udpsink,
            ])
            .map_err(|e| AppError::PipelineFailed(format!("failed to add video elements: {e}")))?;

        gstreamer::Element::link_many([
            &pw_src,
            &v_queue1,
            &v_conv,
            &v_scale,
            &v_rate,
            &v_raw_filter,
            &v_enc,
            &h264parse,
            &v_h264_filter,
            &v_queue2,
            &mux,
            &pay,
            &udpsink,
        ])
        .map_err(|e| AppError::PipelineFailed(format!("failed to link video pipeline: {e}")))?;

        // Optional Audio branch
        if let Some(a_enc_name) = audio_encoder {
            if let Err(e) = attach_audio_branch(&pipeline, &mux, &a_enc_name) {
                warn!(error = %e, "continuing with video-only stream (audio branch failed)");
            }
        }

        // Pad probes for real frame and RTP packet verification
        let encoded_frames = Arc::new(AtomicU64::new(0));
        let rtp_packets = Arc::new(AtomicU64::new(0));
        let rtp_bytes = Arc::new(AtomicU64::new(0));

        if let Some(src_pad) = h264parse.static_pad("src") {
            let frames_ref = encoded_frames.clone();
            src_pad.add_probe(gstreamer::PadProbeType::BUFFER, move |_pad, _info| {
                frames_ref.fetch_add(1, Ordering::Relaxed);
                gstreamer::PadProbeReturn::Ok
            });
        }

        if let Some(pay_pad) = pay.static_pad("src") {
            let pkts_ref = rtp_packets.clone();
            let bytes_ref = rtp_bytes.clone();
            pay_pad.add_probe(gstreamer::PadProbeType::BUFFER, move |_pad, info| {
                pkts_ref.fetch_add(1, Ordering::Relaxed);
                if let Some(buf) = info.buffer() {
                    bytes_ref.fetch_add(buf.size() as u64, Ordering::Relaxed);
                }
                gstreamer::PadProbeReturn::Ok
            });
        }

        pipeline.set_state(gstreamer::State::Playing).map_err(|e| {
            let _ = pipeline.set_state(gstreamer::State::Null);
            AppError::PipelineFailed(format!("failed to start GStreamer pipeline: {e}"))
        })?;

        let _ = ui_tx.try_send(MediaPipelineEvent::EncoderReady {
            encoder_name: encoder_name.clone(),
            audio_active,
        });

        let stop_flag = Arc::new(AtomicBool::new(false));
        let stop_bg = stop_flag.clone();
        let pipeline_bg = pipeline.clone();
        let enc_name_bg = encoder_name;

        let monitor_handle = tokio::spawn(async move {
            let bus = pipeline_bg.bus();
            let mut announced_streaming = false;
            let mut last_tick = Instant::now();
            let mut last_frames = 0u64;
            let mut last_bytes = 0u64;

            while !stop_bg.load(Ordering::Relaxed) {
                if let Some(ref b) = bus {
                    while let Some(msg) = b.pop() {
                        use gstreamer::MessageView;
                        match msg.view() {
                            MessageView::Error(err) => {
                                let detail = format!(
                                    "{} ({:?})",
                                    err.error(),
                                    err.debug().unwrap_or_default()
                                );
                                error!(error = %detail, "GStreamer pipeline error");
                                let _ = ui_tx.send(MediaPipelineEvent::Failed(detail)).await;
                                return;
                            }
                            MessageView::Eos(_) => {
                                info!("GStreamer pipeline reached EOS");
                                let _ = ui_tx.send(MediaPipelineEvent::Ended).await;
                                return;
                            }
                            _ => {}
                        }
                    }
                }

                let frames = encoded_frames.load(Ordering::Relaxed);
                let pkts = rtp_packets.load(Ordering::Relaxed);
                let bytes = rtp_bytes.load(Ordering::Relaxed);

                if !announced_streaming && frames > 0 && pkts > 0 {
                    announced_streaming = true;
                    info!(
                        frames,
                        pkts,
                        bytes,
                        encoder = %enc_name_bg,
                        "verified real encoded frames and RTP packets flowing"
                    );
                    let _ = ui_tx
                        .send(MediaPipelineEvent::StreamingActive(MediaPipelineStats {
                            encoded_frames: frames,
                            rtp_packets: pkts,
                            rtp_bytes: bytes,
                            measured_fps: 0.0,
                            measured_bitrate_kbps: 0.0,
                            encoder_name: enc_name_bg.clone(),
                            audio_active,
                        }))
                        .await;
                }

                if last_tick.elapsed() >= Duration::from_secs(2) {
                    let dt = last_tick.elapsed().as_secs_f64();
                    let df = frames.saturating_sub(last_frames) as f64;
                    let db = bytes.saturating_sub(last_bytes) as f64;
                    let stats = MediaPipelineStats {
                        encoded_frames: frames,
                        rtp_packets: pkts,
                        rtp_bytes: bytes,
                        measured_fps: df / dt,
                        measured_bitrate_kbps: (db * 8.0) / (dt * 1000.0),
                        encoder_name: enc_name_bg.clone(),
                        audio_active,
                    };
                    info!(
                        frames = stats.encoded_frames,
                        pkts = stats.rtp_packets,
                        fps = format!("{:.1}", stats.measured_fps),
                        kbps = format!("{:.0}", stats.measured_bitrate_kbps),
                        "Miracast streaming stats"
                    );
                    let _ = ui_tx.send(MediaPipelineEvent::Stats(stats)).await;
                    last_tick = Instant::now();
                    last_frames = frames;
                    last_bytes = bytes;
                }

                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });

        Ok(Self {
            pipeline,
            stop_flag,
            portal_session: Some(portal),
            monitor_handle: Some(monitor_handle),
        })
    }

    /// Stop the GStreamer pipeline and close the ScreenCast portal session cleanly.
    pub async fn stop(&mut self) {
        self.stop_flag.store(true, Ordering::Relaxed);
        if let Err(e) = self.pipeline.set_state(gstreamer::State::Null) {
            warn!(error = ?e, "failed to set GStreamer pipeline to Null");
        }
        if let Some(h) = self.monitor_handle.take() {
            let _ = tokio::time::timeout(Duration::from_secs(2), h).await;
        }
        if let Some(portal) = self.portal_session.take() {
            portal.close().await;
        }
        info!("GStreamer Miracast media pipeline stopped");
    }
}

/// Probe and select a working H.264 encoder plugin.
pub fn select_video_encoder(pref: EncoderPreference) -> AppResult<String> {
    gstreamer::init().map_err(|e| AppError::GStreamerInit(e.to_string()))?;
    let has = |name: &str| gstreamer::ElementFactory::find(name).is_some();

    let candidates: &[&str] = match pref {
        EncoderPreference::Auto => &["vah264enc", "vaapih264enc", "x264enc", "openh264enc"],
        EncoderPreference::HardwareVaapi => &["vah264enc", "vaapih264enc"],
        EncoderPreference::SoftwareX264 => &["x264enc"],
        EncoderPreference::SoftwareOpenH264 => &["openh264enc"],
    };

    for &name in candidates {
        if has(name) {
            return Ok(name.to_string());
        }
    }

    Err(AppError::PipelineFailed(format!(
        "no compatible H.264 GStreamer encoder found for preference {:?}",
        pref
    )))
}

/// Probe and select an AAC audio encoder if `pulsesrc` is also available.
pub fn select_audio_encoder() -> Option<String> {
    if gstreamer::init().is_err() {
        return None;
    }
    let has = |name: &str| gstreamer::ElementFactory::find(name).is_some();
    if !has("pulsesrc") {
        return None;
    }
    for name in ["avenc_aac", "voaacenc"] {
        if has(name) {
            return Some(name.to_string());
        }
    }
    None
}

fn make_elem(factory: &str, name: &str) -> AppResult<gstreamer::Element> {
    gstreamer::ElementFactory::make(factory)
        .name(name)
        .build()
        .map_err(|e| AppError::PipelineFailed(format!("failed to create {factory}: {e}")))
}

fn make_leaky_queue(name: &str, max_buffers: u32) -> AppResult<gstreamer::Element> {
    let q = make_elem("queue", name)?;
    q.set_property("max-size-buffers", max_buffers);
    q.set_property("max-size-bytes", 0u32);
    q.set_property("max-size-time", 0u64);
    q.set_property_from_str("leaky", "downstream");
    Ok(q)
}

fn build_video_encoder(name: &str, cfg: &MediaPipelineConfig) -> AppResult<gstreamer::Element> {
    let enc = make_elem(name, "v-h264-enc")?;
    match name {
        "x264enc" => {
            enc.set_property_from_str("tune", "zerolatency");
            enc.set_property_from_str("speed-preset", "ultrafast");
            enc.set_property("bitrate", cfg.bitrate_kbps);
            enc.set_property("key-int-max", cfg.fps * 2);
            enc.set_property("bframes", 0u32);
            enc.set_property("byte-stream", true);
            enc.set_property("threads", 4u32);
        }
        "openh264enc" => {
            enc.set_property("bitrate", cfg.bitrate_kbps * 1000);
            enc.set_property_from_str("complexity", "low");
        }
        "vah264enc" | "vaapih264enc" => {
            enc.set_property("bitrate", cfg.bitrate_kbps);
        }
        _ => {}
    }
    Ok(enc)
}

fn attach_audio_branch(
    pipeline: &gstreamer::Pipeline,
    mux: &gstreamer::Element,
    enc_name: &str,
) -> AppResult<()> {
    let a_src = make_elem("pulsesrc", "a-pulse-src")?;
    a_src.set_property("do-timestamp", true);
    a_src.set_property("provide-clock", false);

    let a_q1 = make_leaky_queue("a-queue-cap", 16)?;
    let a_conv = make_elem("audioconvert", "a-convert")?;
    let a_resamp = make_elem("audioresample", "a-resample")?;
    let a_caps = gstreamer::Caps::builder("audio/x-raw")
        .field("rate", 48000i32)
        .field("channels", 2i32)
        .build();
    let a_filter = make_elem("capsfilter", "a-raw-caps")?;
    a_filter.set_property("caps", &a_caps);

    let a_enc = make_elem(enc_name, "a-aac-enc")?;
    if enc_name == "avenc_aac" || enc_name == "voaacenc" {
        a_enc.set_property("bitrate", 128_000i32);
    }
    let a_parse = make_elem("aacparse", "a-aacparse")?;
    let a_q2 = make_leaky_queue("a-queue-mux", 16)?;

    pipeline
        .add_many([
            &a_src, &a_q1, &a_conv, &a_resamp, &a_filter, &a_enc, &a_parse, &a_q2,
        ])
        .map_err(|e| AppError::PipelineFailed(format!("failed to add audio elements: {e}")))?;

    gstreamer::Element::link_many([
        &a_src, &a_q1, &a_conv, &a_resamp, &a_filter, &a_enc, &a_parse, &a_q2, mux,
    ])
    .map_err(|e| AppError::PipelineFailed(format!("failed to link audio branch: {e}")))?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probes_available_h264_encoder() {
        let enc = select_video_encoder(EncoderPreference::Auto).expect("x264enc or openh264enc");
        assert!(matches!(
            enc.as_str(),
            "vah264enc" | "vaapih264enc" | "x264enc" | "openh264enc"
        ));
    }

    #[test]
    fn rejects_unavailable_hardware_encoder_honestly() {
        // On systems without VA-API GStreamer plugins, HardwareVaapi must fail cleanly
        let has_va = gstreamer::init().is_ok()
            && (gstreamer::ElementFactory::find("vah264enc").is_some()
                || gstreamer::ElementFactory::find("vaapih264enc").is_some());
        if !has_va {
            assert!(select_video_encoder(EncoderPreference::HardwareVaapi).is_err());
        }
    }
}
