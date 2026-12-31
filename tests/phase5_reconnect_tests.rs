use std::sync::Arc;
use std::time::Duration;

use gstreamer::prelude::*;
use linux_cast::config::{AppConfig, EncoderPreference};
use linux_cast::discovery::{
    DiscoveredPeer, DiscoveryManager, NmWifiP2pProvider, PeerConnectionState,
};
use linux_cast::network::rtsp::{
    build_m3_get_parameter_request, build_m4_set_parameter_request, build_m5_trigger_setup_request,
    build_teardown_trigger_request, SelectedWfdParameters,
};
use linux_cast::network::{
    NmP2pConnectionManager, RtspMessage, RtspParser, WfdRtspEvent, WfdRtspServer, WfdRtspState,
};
use linux_cast::session::{CastingSession, ShutdownReason};
use linux_cast::stream::pipeline::select_video_encoder;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

#[test]
fn rtsp_requests_never_emit_duplicate_content_length() {
    let selected = SelectedWfdParameters {
        video_formats: "00 00 01 08 00000080 00000000 00000000 00 0000 0000 00 0000 0000"
            .to_string(),
        audio_codecs: Some("AAC 00000001 00".to_string()),
        presentation_url: "rtsp://10.42.0.1/wfd1.0/streamid=0 none".to_string(),
        client_rtp_ports: "RTP/AVP/UDP;unicast 19000 0 mode=play".to_string(),
        sink_rtp_port: 19000,
        reserved_local_rtp_port: 50000,
    };

    let requests = [
        build_m3_get_parameter_request(2),
        build_m4_set_parameter_request(3, &selected),
        build_m5_trigger_setup_request(4),
        build_teardown_trigger_request(5, Some("11223344")),
    ];

    for req in requests {
        let bytes = req.to_bytes();
        let text = String::from_utf8(bytes).unwrap();
        let cl_count = text
            .lines()
            .filter(|l| l.to_ascii_lowercase().starts_with("content-length:"))
            .count();
        assert_eq!(
            cl_count, 1,
            "expected exactly 1 Content-Length header in:\n{text}"
        );
    }
}

#[tokio::test]
async fn rtsp_server_supports_three_consecutive_session_cycles_on_same_port() {
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let server = WfdRtspServer::new();

    for cycle in 1..=3 {
        let (tx, rx) = async_channel::unbounded::<WfdRtspEvent>();
        server.start("127.0.0.1", port, tx).await.unwrap();
        assert!(server.is_running().await, "cycle {cycle}: server running");

        let mut sink = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut parser = RtspParser::new();
        let mut buf = [0u8; 4096];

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
        let m1_m2 = format!(
            "RTSP/1.0 200 OK\r\nCSeq: {m1_cseq}\r\nPublic: org.wfa.wfd1.0, GET_PARAMETER, SET_PARAMETER, SETUP, PLAY, TEARDOWN\r\n\r\n\
             OPTIONS * RTSP/1.0\r\nCSeq: 10\r\nRequire: org.wfa.wfd1.0\r\n\r\n"
        );
        sink.write_all(m1_m2.as_bytes()).await.unwrap();

        // Confirm M1M2Completed arrives
        let mut saw_m1m2 = false;
        let deadline = tokio::time::sleep(Duration::from_secs(2));
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                _ = &mut deadline => break,
                ev = rx.recv() => {
                    if let Ok(WfdRtspEvent::StateChanged(WfdRtspState::M1M2Completed { .. })) = ev {
                        saw_m1m2 = true;
                        break;
                    }
                }
            }
        }
        assert!(saw_m1m2, "cycle {cycle}: expected M1M2Completed");

        drop(sink);
        server.stop().await;
        assert!(!server.is_running().await, "cycle {cycle}: server stopped");
    }
}

#[tokio::test]
async fn casting_session_supports_three_consecutive_retry_cycles() {
    let disc = Arc::new(DiscoveryManager::new(Arc::new(NmWifiP2pProvider::new())));
    let p2p = Arc::new(NmP2pConnectionManager::new());
    let rtsp = Arc::new(WfdRtspServer::new());
    let session = Arc::new(CastingSession::new(disc, p2p.clone(), rtsp));

    let invalid_peer = DiscoveredPeer {
        id: "/invalid/peer".into(),
        provider: "test".into(),
        name: "Android_6db3".into(),
        hw_address: Some("4e:37:de:4f:31:50".into()),
        manufacturer: None,
        model: None,
        wfd_ies: vec![],
        wfd_info: None,
        signal_strength: Some(95),
        connection_state: PeerConnectionState::Discovered,
    };

    for cycle in 1..=3 {
        let (tx, _rx) = async_channel::unbounded();
        let res = session
            .start(invalid_peer.clone(), AppConfig::default(), tx)
            .await;
        assert!(res.is_err(), "cycle {cycle}: expected invalid peer error");
        session.stop(ShutdownReason::UserRequestedDisconnect).await;
        assert!(!session.is_active().await);
        assert_eq!(
            p2p.current_state().await,
            linux_cast::network::P2pConnectionState::Disconnected
        );
    }
}

#[test]
fn gstreamer_pipeline_can_start_and_stop_three_times() {
    gstreamer::init().unwrap();
    let enc = select_video_encoder(EncoderPreference::Auto).unwrap();
    let desc = format!(
        "videotestsrc is-live=true ! video/x-raw,format=I420,width=640,height=480,framerate=30/1 ! \
         {enc} ! h264parse ! mpegtsmux ! rtpmp2tpay pt=33 ! fakesink"
    );

    for _ in 0..3 {
        let p = gstreamer::parse::launch(&desc)
            .unwrap()
            .downcast::<gstreamer::Pipeline>()
            .unwrap();
        p.set_state(gstreamer::State::Playing).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        p.set_state(gstreamer::State::Null).unwrap();
    }
}
