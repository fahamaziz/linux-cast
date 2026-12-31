use std::time::Duration;

use linux_cast::network::{RtspMessage, RtspParser, WfdRtspEvent, WfdRtspServer, WfdRtspState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn free_loopback_port() -> u16 {
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    probe.local_addr().unwrap().port()
}

async fn perform_m1_m2_m3(
    sink: &mut TcpStream,
    parser: &mut RtspParser,
) -> (u32, linux_cast::network::RtspRequest) {
    let mut buf = [0u8; 4096];

    // 1. Receive M1 OPTIONS from Source
    let m1_req = loop {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        parser.push(&buf[..n]);
        if let Some(RtspMessage::Request(req)) = parser.next_message().unwrap() {
            break req;
        }
    };
    assert_eq!(m1_req.method, "OPTIONS");
    let m1_cseq = m1_req.cseq().unwrap();

    // 2. Send M1 200 OK + M2 OPTIONS in a single TCP write
    let m1_resp_and_m2 = format!(
        "RTSP/1.0 200 OK\r\nCSeq: {m1_cseq}\r\nPublic: org.wfa.wfd1.0, GET_PARAMETER, SET_PARAMETER, PLAY, PAUSE, SETUP, TEARDOWN\r\n\r\n\
         OPTIONS * RTSP/1.0\r\nCSeq: 10\r\nRequire: org.wfa.wfd1.0\r\n\r\n"
    );
    sink.write_all(m1_resp_and_m2.as_bytes()).await.unwrap();

    // 3. Receive M2 200 OK and M3 GET_PARAMETER from Source
    let mut got_m2_resp = false;
    let mut m3_req = None;
    while !(got_m2_resp && m3_req.is_some()) {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        parser.push(&buf[..n]);
        while let Some(msg) = parser.next_message().unwrap() {
            match msg {
                RtspMessage::Response(resp) => {
                    assert_eq!(resp.status_code, 200);
                    assert_eq!(resp.cseq(), Some(10));
                    got_m2_resp = true;
                }
                RtspMessage::Request(req) => {
                    assert_eq!(req.method, "GET_PARAMETER");
                    m3_req = Some(req);
                }
            }
        }
    }

    // 4. Send M3 200 OK with real TV capabilities
    let m3_cseq = m3_req.unwrap().cseq().unwrap();
    let caps_body =
        "wfd_video_formats: 38 01 01 08 0001ffff 07ffffff 00000fff 02 0000 0000 13 0780 0438\r\n\
                     wfd_audio_codecs: LPCM 00000003 02, AAC 00000003 00\r\n\
                     wfd_client_rtp_ports: RTP/AVP/UDP;unicast 19000 0 mode=play\r\n";
    let m3_resp = format!(
        "RTSP/1.0 200 OK\r\nCSeq: {m3_cseq}\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{caps_body}",
        caps_body.len()
    );
    sink.write_all(m3_resp.as_bytes()).await.unwrap();

    // 5. Receive M4 SET_PARAMETER from Source
    let m4_req = loop {
        let n = timeout(Duration::from_secs(2), sink.read(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert!(n > 0);
        parser.push(&buf[..n]);
        if let Some(RtspMessage::Request(req)) = parser.next_message().unwrap() {
            break req;
        }
    };
    assert_eq!(m4_req.method, "SET_PARAMETER");
    let m4_cseq = m4_req.cseq().unwrap();
    (m4_cseq, m4_req)
}

#[tokio::test]
async fn rtsp_server_performs_m1_through_m4_200_ok_and_cancels_cleanly() {
    let port = free_loopback_port().await;
    let server = WfdRtspServer::new();
    let (tx, rx) = async_channel::unbounded::<WfdRtspEvent>();
    server.start("127.0.0.1", port, tx).await.unwrap();

    let mut sink = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut parser = RtspParser::new();
    let (m4_cseq, m4_req) = perform_m1_m2_m3(&mut sink, &mut parser).await;

    let body = String::from_utf8(m4_req.body).unwrap();
    assert!(body.contains("wfd_video_formats:"));
    assert!(body.contains("wfd_presentation_URL: rtsp://127.0.0.1/wfd1.0/streamid=0 none"));
    assert!(body.contains("wfd_client_rtp_ports: RTP/AVP/UDP;unicast 19000 0 mode=play"));

    let m4_ok = format!("RTSP/1.0 200 OK\r\nCSeq: {m4_cseq}\r\n\r\n");
    sink.write_all(m4_ok.as_bytes()).await.unwrap();

    let mut saw_m4_accepted = false;
    let deadline = tokio::time::sleep(Duration::from_secs(2));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => break,
            ev = rx.recv() => {
                if let Ok(WfdRtspEvent::StateChanged(WfdRtspState::M4Accepted { selected, .. })) = ev {
                    assert_eq!(selected.sink_rtp_port, 19000);
                    saw_m4_accepted = true;
                    break;
                }
            }
        }
    }
    assert!(saw_m4_accepted, "expected M4Accepted event");

    server.stop().await;
    assert!(!server.is_running().await);
}

#[tokio::test]
async fn rtsp_server_reports_m4_rejection_with_wfd_error() {
    let port = free_loopback_port().await;
    let server = WfdRtspServer::new();
    let (tx, rx) = async_channel::unbounded::<WfdRtspEvent>();
    server.start("127.0.0.1", port, tx).await.unwrap();

    let mut sink = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut parser = RtspParser::new();
    let (m4_cseq, _) = perform_m1_m2_m3(&mut sink, &mut parser).await;

    let err_body = "wfd_error: 415 Unsupported Media Type\r\n";
    let m4_err = format!(
        "RTSP/1.0 415 Unsupported Media Type\r\nCSeq: {m4_cseq}\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{err_body}",
        err_body.len()
    );
    sink.write_all(m4_err.as_bytes()).await.unwrap();

    let mut saw_m4_rejected = false;
    let deadline = tokio::time::sleep(Duration::from_secs(2));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => break,
            ev = rx.recv() => {
                if let Ok(WfdRtspEvent::StateChanged(WfdRtspState::M4Rejected { status_code, wfd_error, .. })) = ev {
                    assert_eq!(status_code, 415);
                    assert!(wfd_error.is_some());
                    saw_m4_rejected = true;
                    break;
                }
            }
        }
    }
    assert!(saw_m4_rejected, "expected M4Rejected event");

    server.stop().await;
}
