use super::super::{codec, protocol};
use super::tests::{assert_template, login, send_heartbeat_response, serve_handshake};
use super::*;
use futures_util::{SinkExt, StreamExt};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::{net::TcpListener, sync::watch};

fn startup() -> Vec<u8> {
    codec::encode(&protocol::RequestMarketDataUpdate {
        template_id: 100,
        ..Default::default()
    })
    .unwrap()
}

fn utc(value: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(value)
        .unwrap()
        .with_timezone(&Utc)
}

async fn expect_logout(socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) {
    let Message::Binary(payload) = socket.next().await.unwrap().unwrap() else {
        panic!("expected logout")
    };
    assert_eq!(codec::template_id(&payload).unwrap(), 12);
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
}

fn policy(backoff: Duration) -> ReconnectPolicy {
    ReconnectPolicy::new(backoff, backoff).unwrap()
}

fn runtime(
    stop: watch::Receiver<bool>,
    policy: ReconnectPolicy,
) -> ReconnectRuntimeConfig<impl Fn() -> DateTime<Utc> + Send + Sync + 'static> {
    ReconnectRuntimeConfig::new(Duration::from_secs(1), policy, || {
        utc("2026-09-21T16:00:00Z")
    })
    .with_stop(stop)
}

#[tokio::test]
async fn reconnect_runtime_stop_while_connected_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            ready_tx.send(()).unwrap();
            expect_logout(&mut socket).await;
            assert!(timeout(Duration::from_millis(500), listener.accept())
                .await
                .is_err());
        });
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup()],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                runtime(rx, policy(Duration::from_secs(5))),
            )
            .await
        });
        ready_rx.await.unwrap();
        let at = Instant::now();
        tx.send(true).unwrap();
        timeout(LOGOUT_BUDGET + Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(at.elapsed() <= LOGOUT_BUDGET + Duration::from_secs(1));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_stop_during_backoff_returns_without_reconnect() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            drop(socket);
            ready_tx.send(()).unwrap();
            assert!(timeout(Duration::from_millis(600), listener.accept())
                .await
                .is_err());
        });
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup()],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                runtime(rx, policy(Duration::from_secs(5))),
            )
            .await
        });
        ready_rx.await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let at = Instant::now();
        tx.send(true).unwrap();
        timeout(Duration::from_millis(500), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(at.elapsed() < Duration::from_millis(500));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_stop_during_maintenance_wait_returns_without_connecting() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let accepts = Arc::new(AtomicUsize::new(0));
        let seen = accepts.clone();
        let server = tokio::spawn(async move {
            if let Ok(Ok(_)) = timeout(Duration::from_secs(1), listener.accept()).await {
                seen.fetch_add(1, Ordering::SeqCst);
            }
        });
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                ReconnectRuntimeConfig::new(
                    Duration::from_secs(1),
                    policy(Duration::from_secs(5)),
                    || utc("2026-09-21T21:20:00Z"),
                )
                .with_maintenance_poll_delay(Duration::from_secs(5))
                .with_stop(rx),
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        tx.send(true).unwrap();
        timeout(Duration::from_millis(500), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(accepts.load(Ordering::SeqCst), 0);
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_stop_before_start_never_connects() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (tx, rx) = watch::channel(true);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                runtime(rx, policy(Duration::from_secs(1))),
            )
            .await
        });
        drop(tx);
        task.await.unwrap().unwrap();
        assert!(timeout(Duration::from_millis(300), listener.accept())
            .await
            .is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_stop_during_connect_logs_out_fresh_session() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (login_seen_tx, login_seen_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut discovery = tokio_tungstenite::accept_async(stream).await.unwrap();
            assert_template(discovery.next().await.unwrap().unwrap(), 16);
            discovery
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseRithmicSystemInfo {
                        template_id: 17,
                        rp_code: vec!["0".into()],
                        system_name: vec!["test-system".into()],
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            assert_template(socket.next().await.unwrap().unwrap(), 10);
            login_seen_tx.send(()).unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseLogin {
                        template_id: 11,
                        rp_code: vec!["0".into()],
                        heartbeat_interval: Some(30.0),
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            assert_template(socket.next().await.unwrap().unwrap(), 18);
            send_heartbeat_response(&mut socket).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            expect_logout(&mut socket).await;
        });
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup()],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                runtime(rx, policy(Duration::from_secs(1))),
            )
            .await
        });
        login_seen_rx.await.unwrap();
        tx.send(true).unwrap();
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_dropped_stop_sender_counts_as_stop() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            ready_tx.send(()).unwrap();
            expect_logout(&mut socket).await;
            assert!(timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err());
        });
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup()],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                runtime(rx, policy(Duration::from_secs(1))),
            )
            .await
        });
        ready_rx.await.unwrap();
        drop(tx);
        timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_stop_during_quiescent_wait_returns() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        drop(listener);
        let checks = Arc::new(AtomicUsize::new(0));
        let runtime_checks = Arc::clone(&checks);
        let attempts = Arc::new(AtomicUsize::new(0));
        let runtime_attempts = Arc::clone(&attempts);
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![],
                move |_| {
                    runtime_attempts.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                |_| Ok(PayloadOutcome::Handled),
                ReconnectRuntimeConfig::new(
                    Duration::from_millis(50),
                    policy(Duration::from_millis(1)),
                    move || {
                        if runtime_checks.fetch_add(1, Ordering::SeqCst) == 0 {
                            utc("2026-09-20T16:00:00Z")
                        } else {
                            utc("2026-09-21T16:00:00Z")
                        }
                    },
                )
                .with_maintenance_poll_delay(Duration::from_millis(1))
                .with_stop(rx),
            )
            .await
        });
        timeout(Duration::from_secs(2), async {
            while attempts.load(Ordering::SeqCst) < 4 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 4);
        assert!(!task.is_finished());
        let at = Instant::now();
        tx.send(true).unwrap();
        timeout(Duration::from_millis(500), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(at.elapsed() < Duration::from_millis(500));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_stop_during_logout_keeps_body_error() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (logout_tx, logout_rx) = tokio::sync::oneshot::channel();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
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
            assert_template(socket.next().await.unwrap().unwrap(), 12);
            logout_tx.send(()).unwrap();
            reply_rx.await.unwrap();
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
            assert!(timeout(Duration::from_millis(500), listener.accept())
                .await
                .is_err());
        });
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup()],
                |_| Ok(()),
                |_| Err(anyhow::anyhow!("handler sentinel error")),
                runtime(rx, policy(Duration::from_secs(5))),
            )
            .await
        });
        logout_rx.await.unwrap();
        tx.send(true).unwrap();
        reply_tx.send(()).unwrap();
        let error = task.await.unwrap().unwrap_err();
        assert!(format!("{error:#}").contains("handler sentinel error"));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_false_stop_updates_do_not_stop_connected() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (false_seen_tx, false_seen_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            ready_tx.send(()).unwrap();
            assert!(timeout(Duration::from_millis(300), socket.next())
                .await
                .is_err());
            false_seen_tx.send(()).unwrap();
            expect_logout(&mut socket).await;
            assert!(timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err());
        });
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup()],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                runtime(rx, policy(Duration::from_secs(5))),
            )
            .await
        });
        ready_rx.await.unwrap();
        tx.send(false).unwrap();
        false_seen_rx.await.unwrap();
        tx.send(true).unwrap();
        task.await.unwrap().unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_false_stop_updates_do_not_stop_backoff() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            drop(socket);
            closed_tx.send(()).unwrap();
            assert!(timeout(Duration::from_secs(1), listener.accept())
                .await
                .is_err());
        });
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup()],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                runtime(rx, policy(Duration::from_secs(5))),
            )
            .await
        });
        closed_rx.await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        tx.send(false).unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!task.is_finished());
        tx.send(true).unwrap();
        timeout(Duration::from_millis(500), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_false_stop_updates_do_not_stop_quiescent() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        drop(listener);
        let checks = Arc::new(AtomicUsize::new(0));
        let runtime_checks = checks.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        let runtime_attempts = attempts.clone();
        let (tx, rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![],
                move |_| {
                    runtime_attempts.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                |_| Ok(PayloadOutcome::Handled),
                ReconnectRuntimeConfig::new(
                    Duration::from_millis(50),
                    policy(Duration::from_millis(1)),
                    move || {
                        if runtime_checks.fetch_add(1, Ordering::SeqCst) == 0 {
                            utc("2026-09-20T16:00:00Z")
                        } else {
                            utc("2026-09-21T16:00:00Z")
                        }
                    },
                )
                .with_maintenance_poll_delay(Duration::from_millis(1))
                .with_stop(rx),
            )
            .await
        });
        timeout(Duration::from_secs(2), async {
            while attempts.load(Ordering::SeqCst) < 3 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        tx.send(false).unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!task.is_finished());
        tx.send(true).unwrap();
        timeout(Duration::from_millis(500), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_runtime_stop_from_startup_preparation_sends_no_startup_payload() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 12);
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
        });
        let (tx, rx) = watch::channel(false);
        let prepare_tx = tx.clone();
        run_with_reconnect(
            &url,
            login(),
            vec![startup(), startup()],
            move |phase| {
                if phase == ConnectionPreparation::Startup {
                    prepare_tx.send(true).unwrap();
                }
                Ok(())
            },
            |_| Ok(PayloadOutcome::Handled),
            runtime(rx, policy(Duration::from_secs(1))),
        )
        .await
        .unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}
