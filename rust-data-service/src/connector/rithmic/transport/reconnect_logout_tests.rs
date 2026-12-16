use super::super::{codec, protocol};
use super::tests::{assert_template, login, send_heartbeat_response, serve_handshake};
use super::*;
use futures_util::{SinkExt, StreamExt};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

fn startup_payload() -> Vec<u8> {
    codec::encode(&protocol::RequestMarketDataUpdate {
        template_id: 100,
        ..Default::default()
    })
    .unwrap()
}

fn utc(value: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(value)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

async fn expect_logout_close(
    socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    reply: bool,
) {
    let Message::Binary(payload) = socket.next().await.unwrap().unwrap() else {
        panic!("expected RequestLogout")
    };
    let request: protocol::RequestLogout = codec::decode(&payload).unwrap();
    assert_eq!(request.template_id, 12);
    if reply {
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
    }
    match socket.next().await.unwrap().unwrap() {
        Message::Close(Some(frame)) => assert_eq!(u16::from(frame.code), 1000),
        other => panic!("expected Close 1000, got {other:?}"),
    }
}

#[tokio::test]
async fn reconnect_runtime_maintenance_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let closed = Arc::new(AtomicBool::new(false));
        let close_seen = Arc::new(AtomicBool::new(false));
        let retry_prepared = Arc::new(AtomicBool::new(false));
        let server_close_seen = Arc::clone(&close_seen);
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::RequestLogout {
                        template_id: 700,
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            expect_logout_close(&mut socket, true).await;
            server_close_seen.store(true, Ordering::Release);
            assert!(
                tokio::time::timeout(Duration::from_millis(300), listener.accept())
                    .await
                    .is_err()
            );
        });
        let clock = Arc::clone(&closed);
        let prepare_close_seen = Arc::clone(&close_seen);
        let prepare_retry_seen = Arc::clone(&retry_prepared);
        let runtime = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup_payload()],
                move |preparation| {
                    if matches!(preparation, ConnectionPreparation::Retry) {
                        assert!(prepare_close_seen.load(Ordering::Acquire));
                        prepare_retry_seen.store(true, Ordering::Release);
                    }
                    Ok(())
                },
                move |_| {
                    clock.store(true, Ordering::Release);
                    Ok(PayloadOutcome::Handled)
                },
                ReconnectRuntimeConfig::new(
                    Duration::from_secs(1),
                    ReconnectPolicy::new(Duration::from_millis(10), Duration::from_millis(20))
                        .unwrap(),
                    move || {
                        if closed.load(Ordering::Acquire) {
                            utc("2026-09-21T21:05:00Z")
                        } else {
                            utc("2026-09-21T20:00:00Z")
                        }
                    },
                )
                .with_maintenance_poll_delay(Duration::from_millis(10)),
            )
            .await
        });
        server.await.unwrap();
        timeout(Duration::from_secs(3), async {
            while !retry_prepared.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Retry preparation should follow the observed Close");
        assert!(retry_prepared.load(Ordering::Acquire));
        assert!(!runtime.is_finished());
        runtime.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_fatal_payload_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::RequestLogout {
                        template_id: 700,
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            expect_logout_close(&mut socket, true).await;
            assert!(
                tokio::time::timeout(Duration::from_millis(300), listener.accept())
                    .await
                    .is_err()
            );
        });
        let result = run_with_reconnect(
            &url,
            login(),
            vec![startup_payload()],
            |_| Ok(()),
            |_| anyhow::bail!("handler sentinel"),
            ReconnectRuntimeConfig::new(
                Duration::from_secs(1),
                ReconnectPolicy::new(Duration::from_millis(10), Duration::from_millis(20)).unwrap(),
                || utc("2026-09-21T20:00:00Z"),
            ),
        )
        .await
        .unwrap_err();
        assert!(
            format!("{result:#}").contains("handler sentinel"),
            "{result:#}"
        );
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_heartbeat_timeout_logs_out_then_reconnects() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(30), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 0.1).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            loop {
                match socket.next().await {
                    Some(Ok(Message::Binary(payload))) => match codec::template_id(&payload) {
                        Ok(18) => continue,
                        Ok(12) => {
                            let request: protocol::RequestLogout = codec::decode(&payload)
                                .unwrap_or_else(|error| {
                                    panic!("failed to decode template 12 as RequestLogout: {error}")
                                });
                            assert_eq!(request.template_id, 12);
                            break;
                        }
                        Ok(template_id) => {
                            panic!("unexpected Binary template {template_id} before logout")
                        }
                        Err(error) => panic!("Binary payload has unreadable template id: {error}"),
                    },
                    Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
                    Some(Ok(Message::Text(_))) => panic!("unexpected Text message before logout"),
                    Some(Ok(Message::Close(_))) => panic!("Close received before logout request"),
                    Some(Ok(Message::Frame(_))) => panic!("unexpected Frame message before logout"),
                    Some(Err(error)) => panic!("WebSocket error before logout: {error}"),
                    None => panic!("WebSocket stream ended before logout request"),
                }
            }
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
                Message::Close(Some(frame)) => assert_eq!(u16::from(frame.code), 1000),
                other => panic!("expected Close 1000, got {other:?}"),
            }
            let mut next = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut next).await;
        });
        let runtime = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup_payload()],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                ReconnectRuntimeConfig::new(
                    Duration::from_millis(300),
                    ReconnectPolicy::new(Duration::from_millis(10), Duration::from_millis(20))
                        .unwrap(),
                    || utc("2026-09-21T20:00:00Z"),
                ),
            )
            .await
        });
        server.await.unwrap();
        runtime.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_forced_logout_closes_without_logout_request() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::ForcedLogout { template_id: 77 })
                        .unwrap()
                        .into(),
                ))
                .await
                .unwrap();
            match socket.next().await.unwrap().unwrap() {
                Message::Close(Some(frame)) => assert_eq!(u16::from(frame.code), 1000),
                other => panic!("expected Close 1000, got {other:?}"),
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(1500), listener.accept())
                    .await
                    .is_err()
            );
        });
        let result = run_with_reconnect(
            &url,
            login(),
            vec![startup_payload()],
            |_| Ok(()),
            |_| Ok(PayloadOutcome::Handled),
            ReconnectRuntimeConfig::new(
                Duration::from_secs(1),
                ReconnectPolicy::new(Duration::from_millis(10), Duration::from_millis(20)).unwrap(),
                || utc("2026-09-21T20:00:00Z"),
            ),
        )
        .await
        .unwrap_err();
        assert!(
            format!("{result:#}")
                .to_ascii_lowercase()
                .contains("forced"),
            "{result:#}"
        );
        server.await.unwrap();
    })
    .await
    .unwrap();
}
