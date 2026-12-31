use std::sync::Arc;
use std::time::Duration;

use gstreamer::prelude::*;
use linux_cast::config::EncoderPreference;
use linux_cast::discovery::{DiscoveryManager, NmWifiP2pProvider};
use linux_cast::network::{
    NmP2pConnectionManager, RtspMessage, RtspParser, WfdRtspEvent, WfdRtspServer, WfdRtspState,
};
use linux_cast::session::{CastingSession, ShutdownReason};
use linux_cast::stream::pipeline::{select_audio_encoder, select_video_encoder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn free_loopback_port() -> u16 {
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    probe.local_addr().unwrap().port()
}

#[tokio::test]
async fn rtsp_m1_through_m7_and_teardown_succeeds_over_loopback() {
    let port = free_loopback_port().await;
    let server = WfdRtspServer::new();
    let (tx, rx) = async_channel::unbounded::<WfdRtspEvent>();
    server.start("127.0.0.1", port, tx).await.unwrap();

    let mut sink = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut parser = RtspParser::new();
    let mut buf = [0u8; 4096];

    // M1 OPTIONS
    let m1 = loop {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        parser.push(&buf[..n]);
        if let Some(RtspMessage::Request(r)) = parser.next_message().unwrap() {
            break r;
        }
    };
    let m1_cseq = m1.cseq().unwrap();

    // M1 200 OK + M2 OPTIONS
    let m1_m2 = format!(
        "RTSP/1.0 200 OK\r\nCSeq: {m1_cseq}\r\nPublic: org.wfa.wfd1.0, GET_PARAMETER, SET_PARAMETER, SETUP, PLAY, TEARDOWN\r\n\r\n\
         OPTIONS * RTSP/1.0\r\nCSeq: 10\r\nRequire: org.wfa.wfd1.0\r\n\r\n"
    );
    sink.write_all(m1_m2.as_bytes()).await.unwrap();

    // Expect M2 200 OK + M3 GET_PARAMETER
    let mut m2_ok = false;
    let mut m3_req = None;
    while !(m2_ok && m3_req.is_some()) {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        parser.push(&buf[..n]);
        while let Some(msg) = parser.next_message().unwrap() {
            match msg {
                RtspMessage::Response(r) if r.cseq() == Some(10) => {
                    assert_eq!(r.status_code, 200);
                    m2_ok = true;
                }
                RtspMessage::Request(r) if r.method == "GET_PARAMETER" => {
                    m3_req = Some(r);
                }
                _ => {}
            }
        }
    }

    // Send M3 200 OK
    let m3_cseq = m3_req.unwrap().cseq().unwrap();
    let caps =
        "wfd_video_formats: 38 01 01 08 0001ffff 07ffffff 00000fff 02 0000 0000 13 0780 0438\r\n\
                wfd_audio_codecs: LPCM 00000003 02, AAC 00000003 00\r\n\
                wfd_client_rtp_ports: RTP/AVP/UDP;unicast 19000 0 mode=play\r\n";
    let m3_resp = format!(
        "RTSP/1.0 200 OK\r\nCSeq: {m3_cseq}\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{caps}",
        caps.len()
    );
    sink.write_all(m3_resp.as_bytes()).await.unwrap();

    // Receive M4 SET_PARAMETER
    let m4 = loop {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        parser.push(&buf[..n]);
        if let Some(RtspMessage::Request(r)) = parser.next_message().unwrap() {
            break r;
        }
    };
    assert_eq!(m4.method, "SET_PARAMETER");
    let m4_cseq = m4.cseq().unwrap();
    sink.write_all(format!("RTSP/1.0 200 OK\r\nCSeq: {m4_cseq}\r\n\r\n").as_bytes())
        .await
        .unwrap();

    // Receive M5 SET_PARAMETER (wfd_trigger_method: SETUP)
    let m5 = loop {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        parser.push(&buf[..n]);
        if let Some(RtspMessage::Request(r)) = parser.next_message().unwrap() {
            break r;
        }
    };
    assert_eq!(m5.method, "SET_PARAMETER");
    assert!(String::from_utf8_lossy(&m5.body).contains("wfd_trigger_method: SETUP"));
    let m5_cseq = m5.cseq().unwrap();
    sink.write_all(format!("RTSP/1.0 200 OK\r\nCSeq: {m5_cseq}\r\n\r\n").as_bytes())
        .await
        .unwrap();

    // Send M6 SETUP
    let m6 = "SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 20\r\nTransport: RTP/AVP/UDP;unicast;client_port=19000\r\n\r\n";
    sink.write_all(m6.as_bytes()).await.unwrap();
    let m6_resp = loop {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        parser.push(&buf[..n]);
        if let Some(RtspMessage::Response(r)) = parser.next_message().unwrap() {
            break r;
        }
    };
    assert_eq!(m6_resp.status_code, 200);
    assert_eq!(m6_resp.cseq(), Some(20));
    let session_hdr = m6_resp.header("Session").unwrap();
    let sid = session_hdr.split(';').next().unwrap().to_string();

    // Send M7 PLAY
    let m7 = format!(
        "PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 21\r\nSession: {sid}\r\n\r\n"
    );
    sink.write_all(m7.as_bytes()).await.unwrap();
    let m7_resp = loop {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        parser.push(&buf[..n]);
        if let Some(RtspMessage::Response(r)) = parser.next_message().unwrap() {
            break r;
        }
    };
    assert_eq!(m7_resp.status_code, 200);
    assert_eq!(m7_resp.cseq(), Some(21));

    // Verify Playing event reached UI
    let mut saw_playing = false;
    let deadline = tokio::time::sleep(Duration::from_secs(2));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => break,
            ev = rx.recv() => {
                if let Ok(WfdRtspEvent::StateChanged(WfdRtspState::Playing { sink_rtp_port, .. })) = ev {
                    assert_eq!(sink_rtp_port, 19000);
                    saw_playing = true;
                    break;
                }
            }
        }
    }
    assert!(saw_playing, "expected Playing state after M7");

    // Send TEARDOWN from Sink
    let td = format!(
        "TEARDOWN rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 22\r\nSession: {sid}\r\n\r\n"
    );
    sink.write_all(td.as_bytes()).await.unwrap();
    let td_resp = loop {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        parser.push(&buf[..n]);
        if let Some(RtspMessage::Response(r)) = parser.next_message().unwrap() {
            break r;
        }
    };
    assert_eq!(td_resp.status_code, 200);

    server.stop().await;
    assert!(!server.is_running().await);
}

#[test]
fn gstreamer_h264_mpegts_rtp_pipeline_validates_with_installed_plugins() {
    gstreamer::init().unwrap();
    let enc_name = select_video_encoder(EncoderPreference::Auto).unwrap();
    let _audio_enc = select_audio_encoder();

    let pipe_desc = format!(
        "videotestsrc num-buffers=5 ! video/x-raw,format=I420,width=640,height=480,framerate=30/1 ! \
         {enc_name} ! h264parse ! video/x-h264,stream-format=byte-stream,alignment=au ! \
         mpegtsmux ! rtpmp2tpay pt=33 mtu=1316 ! fakesink"
    );
    let pipeline = gstreamer::parse::launch(&pipe_desc)
        .expect("parse GStreamer pipeline")
        .downcast::<gstreamer::Pipeline>()
        .unwrap();

    pipeline.set_state(gstreamer::State::Playing).unwrap();
    let bus = pipeline.bus().unwrap();
    let msg = bus.timed_pop_filtered(
        gstreamer::ClockTime::from_seconds(5),
        &[gstreamer::MessageType::Eos, gstreamer::MessageType::Error],
    );
    pipeline.set_state(gstreamer::State::Null).unwrap();

    match msg.as_ref().map(|m| m.view()) {
        Some(gstreamer::MessageView::Eos(_)) => {}
        other => panic!("expected EOS from GStreamer pipeline, got {other:?}"),
    }
}

#[tokio::test]
async fn casting_session_shutdown_cleans_up_when_idle() {
    let disc = Arc::new(DiscoveryManager::new(Arc::new(NmWifiP2pProvider::new())));
    let p2p = Arc::new(NmP2pConnectionManager::new());
    let rtsp = Arc::new(WfdRtspServer::new());
    let session = Arc::new(CastingSession::new(disc, p2p, rtsp));

    assert!(!session.is_active().await);
    session.stop(ShutdownReason::UserRequestedDisconnect).await;
    session.shutdown().await;
    assert!(!session.is_active().await);
}
