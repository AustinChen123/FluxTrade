use super::super::transport::tests::{assert_template, send_heartbeat_response, serve_handshake};
use super::super::{codec, config, protocol};
use super::*;
use futures_util::{SinkExt, StreamExt};
use rust_decimal_macros::dec;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

async fn scripted_run(kind: Reply, wait: Duration) -> (Result<Vec<Candlestick>>, Duration) {
    tokio::time::timeout(Duration::from_secs(15), async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 60.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 202);
            match kind {
                Reply::Success => {
                    socket
                        .send(Message::Binary(bar_reply().into()))
                        .await
                        .unwrap();
                    socket
                        .send(Message::Binary(page_end_reply().into()))
                        .await
                        .unwrap();
                }
                Reply::Error => {
                    socket
                        .send(Message::Binary(invalid_reply().into()))
                        .await
                        .unwrap();
                }
                Reply::Timeout => {}
            }
            let logout_message = socket.next().await.unwrap().unwrap();
            assert_template(logout_message.clone(), 12);
            let Message::Binary(bytes) = logout_message else {
                panic!("expected binary logout request");
            };
            let logout: protocol::RequestLogout = codec::decode(&bytes).unwrap();
            assert_eq!(logout.template_id, 12);
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseLogout {
                        template_id: 13,
                        rp_code: vec!["0".into()],
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            match socket.next().await.unwrap().unwrap() {
                Message::Close(frame) => assert_eq!(u16::from(frame.unwrap().code), 1000),
                message => panic!("expected normal close, got {message:?}"),
            }
        });

        let window = ClosedHistoryWindow::new(60_000, 120_000, 180_000).unwrap();
        let started = Instant::now();
        let result = download(
            config::load(&profile.profile, Plant::History).unwrap(),
            "RITHMIC:NQ-202609",
            "CME",
            "NQU6",
            window,
            wait,
            None,
        )
        .await;
        let elapsed = started.elapsed();
        server.await.unwrap();
        (result, elapsed)
    })
    .await
    .unwrap()
}

enum Reply {
    Success,
    Error,
    Timeout,
}

#[tokio::test]
async fn history_stop_during_download_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    tokio::time::timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
        let (requested_tx, requested_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 60.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 202);
            requested_tx.send(()).unwrap();
            let logout = socket.next().await.unwrap().unwrap();
            assert_template(logout.clone(), 12);
            assert_logout_then_close(&mut socket, logout).await;
        });
        let (tx, rx) = tokio::sync::watch::channel(false);
        let window = ClosedHistoryWindow::new(60_000, 120_000, 180_000).unwrap();
        let task = tokio::spawn(async move {
            download(
                config::load(&profile.profile, Plant::History).unwrap(),
                "RITHMIC:NQ-202609",
                "CME",
                "NQU6",
                window,
                Duration::from_secs(60),
                Some(rx),
            )
            .await
        });
        requested_rx.await.unwrap();
        let stopped_at = Instant::now();
        tx.send(true).unwrap();
        let error = task.await.unwrap().unwrap_err().to_string();
        assert!(error.contains("interrupted by shutdown signal"));
        assert!(stopped_at.elapsed() <= transport::LOGOUT_BUDGET + Duration::from_secs(1));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn history_stop_set_before_connect_sends_no_request() {
    let _guard = crate::process_guard::flock();
    tokio::time::timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 60.0).await;
            let logout = socket.next().await.unwrap().unwrap();
            assert_template(logout.clone(), 12);
            assert_logout_then_close(&mut socket, logout).await;
        });
        let (tx, rx) = tokio::sync::watch::channel(true);
        drop(tx);
        let window = ClosedHistoryWindow::new(60_000, 120_000, 180_000).unwrap();
        let error = download(
            config::load(&profile.profile, Plant::History).unwrap(),
            "RITHMIC:NQ-202609",
            "CME",
            "NQU6",
            window,
            Duration::from_secs(60),
            Some(rx),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("interrupted by shutdown signal"));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

async fn assert_logout_then_close(
    socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    logout_message: Message,
) {
    let Message::Binary(bytes) = logout_message else {
        panic!("expected binary logout")
    };
    let logout: protocol::RequestLogout = codec::decode(&bytes).unwrap();
    assert_eq!(logout.template_id, 12);
    socket
        .send(Message::Binary(
            codec::encode(&protocol::ResponseLogout {
                template_id: 13,
                rp_code: vec!["0".into()],
                ..Default::default()
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    match socket.next().await.unwrap().unwrap() {
        Message::Close(frame) => assert_eq!(u16::from(frame.unwrap().code), 1000),
        message => panic!("expected normal close, got {message:?}"),
    }
}

fn bar_reply() -> Vec<u8> {
    codec::encode(&protocol::ResponseTimeBarReplay {
        template_id: 203,
        user_msg: vec!["fluxtrade-history".into()],
        rq_handler_rp_code: vec!["0".into()],
        symbol: Some("NQU6".into()),
        exchange: Some("CME".into()),
        r#type: Some(protocol::response_time_bar_replay::BarType::MinuteBar as i32),
        period: Some("60".into()),
        marker: Some(120),
        volume: Some(10),
        open_price: Some(100.0),
        high_price: Some(101.0),
        low_price: Some(99.0),
        close_price: Some(100.5),
        ..Default::default()
    })
    .unwrap()
}

fn page_end_reply() -> Vec<u8> {
    codec::encode(&protocol::ResponseTimeBarReplay {
        template_id: 203,
        user_msg: vec!["fluxtrade-history".into()],
        rp_code: vec!["0".into()],
        ..Default::default()
    })
    .unwrap()
}

fn invalid_reply() -> Vec<u8> {
    codec::encode(&protocol::ResponseTimeBarReplay {
        template_id: 204,
        user_msg: vec!["fluxtrade-history".into()],
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
async fn history_success_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    let (result, _) = scripted_run(Reply::Success, Duration::from_secs(5)).await;
    let bars = result.unwrap();
    assert_eq!(bars.len(), 1);
    // history_runtime.rs:420-424 converts the server bar end marker to its open timestamp.
    assert_eq!(bars[0].timestamp, 120 * 1_000 - 60_000);
    assert_eq!(bars[0].open, dec!(100));
    assert_eq!(bars[0].high, dec!(101));
    assert_eq!(bars[0].low, dec!(99));
    assert_eq!(bars[0].close, dec!(100.5));
    assert_eq!(bars[0].volume, dec!(10));
}

#[tokio::test]
async fn history_error_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    let (result, _) = scripted_run(Reply::Error, Duration::from_secs(5)).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn history_timeout_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    let (result, elapsed) = scripted_run(Reply::Timeout, Duration::from_secs(1)).await;
    assert!(format!("{:#}", result.unwrap_err()).contains("Rithmic history download timed out"));
    assert!(elapsed < Duration::from_secs(1) + transport::LOGOUT_BUDGET + Duration::from_secs(1));
}
