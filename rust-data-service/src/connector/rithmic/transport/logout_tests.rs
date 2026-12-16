use super::super::{
    codec, config, protocol,
    session::{LoginParameters, Plant},
    session_registry::{Refusal, Registry, SessionKey},
};
use super::tests::{assert_template, send_heartbeat_response, serve_handshake, serve_login_reply};
use super::*;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

struct Fixture {
    listener: TcpListener,
    url: String,
    login: LoginParameters,
    key: SessionKey,
    registry: Registry,
    path: std::path::PathBuf,
    _keep: (tempfile::TempDir, config::TestProfile),
}

async fn fixture() -> Fixture {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("logout-ledger.jsonl");
    super::super::login_ledger::set_test_path(path.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
    let loaded = config::load(&profile.profile, Plant::Order).unwrap();
    let (dir, profile_name) = loaded.login.session_registry().unwrap();
    let key = SessionKey {
        user: loaded.login.user().into(),
        system: loaded.login.system_name().into(),
        plant: loaded.login.plant_label().into(),
        profile: profile_name.into(),
    };
    let registry = Registry::open(dir, Arc::new(|| chrono::Utc::now().timestamp_millis())).unwrap();
    Fixture {
        listener,
        url: loaded.url,
        login: loaded.login,
        key,
        registry,
        path,
        _keep: (temp, profile),
    }
}

macro_rules! fixture_vars {
    ($($field:ident),+ $(,)?) => {
        let Fixture { $($field,)+ .. } = fixture().await;
    };
}

fn profile_key(key: &SessionKey, profile: &str) -> SessionKey {
    SessionKey {
        profile: profile.into(),
        ..key.clone()
    }
}

async fn connect_fixture(url: &str, login: LoginParameters) -> RithmicConnection {
    connect(url, login, Duration::from_secs(3)).await.unwrap()
}

async fn reply_logout(
    socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    codes: &[&str],
) {
    socket
        .send(Message::Binary(
            codec::encode(&protocol::ResponseLogout {
                template_id: 13,
                rp_code: codes.iter().map(|code| (*code).into()).collect(),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
}

fn rows(path: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn logout_events(path: &std::path::Path) -> Vec<Value> {
    rows(path)
        .into_iter()
        .filter(|row| row["event"].as_str().unwrap_or("").starts_with("logout_"))
        .collect()
}

fn assert_logout_events(path: &std::path::Path, expected: &[&str]) {
    let actual: Vec<_> = logout_events(path)
        .into_iter()
        .map(|row| row["event"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(actual, expected);
}

fn assert_close(message: Message) {
    match message {
        Message::Close(Some(frame)) => assert_eq!(u16::from(frame.code), 1000),
        other => panic!("expected normal WebSocket Close, got {other:?}"),
    }
}

fn assert_residual(registry: &Registry, key: &SessionKey) {
    let _live = registry.reserve(&profile_key(key, "live-profile")).unwrap();
    let _cap3_filler = registry
        .reserve(&profile_key(key, "cap3-filler-assert-residual"))
        .unwrap();
    assert!(matches!(
        registry.reserve(&profile_key(key, "other-profile")),
        Err(Refusal::PlantCapReached {
            live: 2,
            residual: 1
        })
    ));
}

async fn bounded<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("logout test exceeded 10 seconds")
}

#[tokio::test]
async fn close_sends_logout_then_normal_close_and_frees_slot() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, path, _keep);
        let (close_seen_tx, close_seen_rx) = oneshot::channel();
        let (reply_tx, reply_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.0).await;
            let Message::Binary(body) = ws.next().await.unwrap().unwrap() else {
                panic!("expected logout request")
            };
            let request: protocol::RequestLogout = codec::decode(&body).unwrap();
            assert_eq!(request.template_id, 12);
            reply_logout(&mut ws, &["0"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
            close_seen_tx.send(()).unwrap();
            reply_rx.await.unwrap();
            ws.flush().await.unwrap();
        });
        let connection = connect_fixture(&url, login).await;
        let close_task = tokio::spawn(connection.close(LOGOUT_BUDGET));
        close_seen_rx.await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!close_task.is_finished(), "close must wait for peer Close");
        reply_tx.send(()).unwrap();
        assert!(close_task.await.unwrap());
        server.await.unwrap();
        let all = rows(&path);
        let events: Vec<_> = all.iter().filter_map(|row| row["event"].as_str()).collect();
        let at = events
            .iter()
            .position(|event| *event == "logout_sent")
            .unwrap();
        assert_eq!(
            &events[at..at + 3],
            &["logout_sent", "logout_ok", "disconnect"]
        );
        assert!(all
            .iter()
            .filter(|row| row["event"] == "logout_sent" || row["event"] == "logout_ok")
            .all(|row| row.get("reason").is_none()));
        let _same = registry
            .reserve(&key)
            .expect("confirmed logout frees slot immediately");
        assert!(!matches!(
            registry.reserve(&profile_key(&key, "different-profile")),
            Err(Refusal::PlantCapReached { residual: 1, .. })
        ));
    })
    .await;
}

#[tokio::test]
async fn send_logout_ends_the_entry_before_the_logout_response() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, path, _keep);
        let dir = login.session_registry().unwrap().0.to_path_buf();
        let (got12_tx, got12_rx) = oneshot::channel();
        let (reply_tx, reply_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.0).await;
            let next = ws.next().await.unwrap().unwrap();
            assert_template(next, 12);
            got12_tx.send(()).unwrap();
            reply_rx.await.unwrap();
            reply_logout(&mut ws, &["0"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
        });
        let connection = connect_fixture(&url, login).await;
        let before = chrono::Utc::now().timestamp_millis();
        let logging_out = connection.send_logout(LOGOUT_BUDGET).await;
        let after = chrono::Utc::now().timestamp_millis();
        got12_rx.await.unwrap();
        let sessions: Value =
            serde_json::from_slice(&std::fs::read(dir.join("sessions.json")).unwrap()).unwrap();
        let entries = sessions["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        let entry = entries
            .iter()
            .find(|entry| entry["profile"] == key.profile)
            .unwrap();
        assert_eq!(entry["state"], "ended");
        let ended_ms = entry["ended_ms"].as_i64().unwrap();
        assert!(before <= ended_ms && ended_ms <= after);
        {
            let _same = registry
                .reserve(&key)
                .expect("same profile reserves while ResponseLogout is outstanding");
        }
        reply_tx.send(()).unwrap();
        assert!(logging_out.finish().await);
        server.await.unwrap();
        let sessions: Value =
            serde_json::from_slice(&std::fs::read(dir.join("sessions.json")).unwrap()).unwrap();
        assert!(!sessions["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["profile"] == key.profile));
        assert_logout_events(&path, &["logout_sent", "logout_ok"]);
    })
    .await;
}

#[tokio::test]
async fn confirmed_logout_end_survives_the_connection_and_registry_under_lock_contention() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, _keep);
        let dir = login.session_registry().unwrap().0.to_path_buf();
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.0).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            reply_logout(&mut ws, &["0"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
        });
        let connection = connect_fixture(&url, login).await;
        let lock_path = dir.join("registry.lock");
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let lock = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(lock_path)
                .unwrap();
            rustix::fs::flock(&lock, rustix::fs::FlockOperation::LockExclusive).unwrap();
            locked_tx.send(()).unwrap();
            dropped_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            std::thread::sleep(Duration::from_millis(350));
            rustix::fs::flock(&lock, rustix::fs::FlockOperation::Unlock).unwrap();
        });
        locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(connection.close(LOGOUT_BUDGET).await);
        let sessions: Value =
            serde_json::from_slice(&std::fs::read(dir.join("sessions.json")).unwrap()).unwrap();
        assert!(sessions["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["profile"] == key.profile));
        dropped_tx.send(()).unwrap();
        server.await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let sessions: Value =
                serde_json::from_slice(&std::fs::read(dir.join("sessions.json")).unwrap()).unwrap();
            if !sessions["entries"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["profile"] == key.profile)
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "confirmed logout pending end was not applied"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        holder.join().unwrap();
        let _same = registry.reserve(&key).unwrap();
    })
    .await;
}

#[tokio::test]
async fn close_without_logout_response_times_out_and_keeps_residual() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            assert_close(ws.next().await.unwrap().unwrap());
        });
        let connection = connect_fixture(&url, login).await;
        let started = Instant::now();
        assert!(!connection.close(Duration::from_millis(300)).await);
        assert!(
            started.elapsed() >= Duration::from_millis(300)
                && started.elapsed() < Duration::from_secs(2)
        );
        server.await.unwrap();
        assert_logout_events(&path, &["logout_sent", "logout_timeout"]);
        assert_residual(&registry, &key);
    })
    .await;
}

#[tokio::test]
async fn payload_flood_cannot_extend_close_budget() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            let payload = Message::Binary(
                codec::encode(&protocol::RequestLogout {
                    template_id: 100,
                    ..Default::default()
                })
                .unwrap()
                .into(),
            );
            let (mut sink, mut stream) = ws.split();
            let mut close_seen = false;
            loop {
                tokio::select! {
                    incoming = stream.next() => match incoming {
                        Some(Ok(message @ Message::Close(_))) => {
                            assert_close(message);
                            close_seen = true;
                            let _ = sink.flush().await;
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break,
                    },
                    sent = sink.send(payload.clone()) => {
                        if sent.is_err() { break; }
                    }
                }
            }
            if !close_seen {
                while let Some(message) = stream.next().await {
                    if let Ok(message @ Message::Close(_)) = message {
                        assert_close(message);
                        close_seen = true;
                        let _ = sink.flush().await;
                        break;
                    }
                }
            }
            close_seen
        });
        let connection = connect_fixture(&url, login).await;
        let started = Instant::now();
        assert!(!connection.close(Duration::from_millis(300)).await);
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(server.await.unwrap(), "server must observe client Close");
        assert_logout_events(&path, &["logout_sent", "logout_timeout"]);
    })
    .await;
}

#[tokio::test]
async fn ping_flood_cannot_extend_close_budget() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            let ping = Message::Ping(vec![0x5a; 16].into());
            let (mut sink, mut stream) = ws.split();
            let mut close_seen = false;
            loop {
                tokio::select! {
                    incoming = stream.next() => match incoming {
                        Some(Ok(message @ Message::Close(_))) => {
                            assert_close(message);
                            close_seen = true;
                            let _ = sink.flush().await;
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break,
                    },
                    sent = sink.send(ping.clone()) => {
                        if sent.is_err() { break; }
                    }
                }
            }
            if !close_seen {
                while let Some(message) =
                    tokio::time::timeout(Duration::from_secs(2), stream.next())
                        .await
                        .ok()
                        .flatten()
                {
                    if let Ok(message @ Message::Close(_)) = message {
                        assert_close(message);
                        close_seen = true;
                        let _ = sink.flush().await;
                        break;
                    }
                }
            }
            close_seen
        });
        let connection = connect_fixture(&url, login).await;
        let started = Instant::now();
        assert!(!connection.close(Duration::from_millis(300)).await);
        assert!(started.elapsed() < Duration::from_secs(2));
        let _server_saw_close = server.await.unwrap();
        assert_logout_events(&path, &["logout_sent", "logout_timeout"]);
    })
    .await;
}

#[tokio::test]
async fn oversized_budget_is_clamped_to_logout_budget() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            assert_close(ws.next().await.unwrap().unwrap());
        });
        let connection = connect_fixture(&url, login).await;
        let started = Instant::now();
        assert!(!connection.close(Duration::MAX).await);
        assert!(
            started.elapsed() >= LOGOUT_BUDGET
                && started.elapsed() < LOGOUT_BUDGET + Duration::from_secs(1)
        );
        server.await.unwrap();
        assert_logout_events(&path, &["logout_sent", "logout_timeout"]);
    })
    .await;
}

#[tokio::test]
async fn rejected_logout_keeps_residual() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            reply_logout(&mut ws, &["7", "denied"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
        });
        assert!(
            !connect_fixture(&url, login)
                .await
                .close(LOGOUT_BUDGET)
                .await
        );
        server.await.unwrap();
        let events = logout_events(&path);
        assert_eq!(events[0]["event"], "logout_sent");
        assert_eq!(events[1]["event"], "logout_failed");
        assert_eq!(events[1]["reason"], "rejected");
        assert_residual(&registry, &key);
    })
    .await;
}

#[tokio::test]
async fn frames_before_logout_response_are_discarded() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            ws.send(Message::Binary(
                codec::encode(&protocol::RequestLogout {
                    template_id: 100,
                    ..Default::default()
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
            send_heartbeat_response(&mut ws).await;
            reply_logout(&mut ws, &["0"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
        });
        assert!(
            connect_fixture(&url, login)
                .await
                .close(LOGOUT_BUDGET)
                .await
        );
        server.await.unwrap();
        assert_logout_events(&path, &["logout_sent", "logout_ok"]);
    })
    .await;
}

#[tokio::test]
async fn peer_close_during_wait_is_receive_failed() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            ws.send(Message::Close(None)).await.unwrap();
        });
        assert!(
            !connect_fixture(&url, login)
                .await
                .close(LOGOUT_BUDGET)
                .await
        );
        server.await.unwrap();
        let events = logout_events(&path);
        assert_eq!(events[1]["event"], "logout_failed");
        assert_eq!(events[1]["reason"], "receive_failed");
        assert_residual(&registry, &key);
    })
    .await;
}

#[tokio::test]
async fn non_active_connection_sends_no_logout() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.).await;
            ws.send(Message::Binary(
                codec::encode(&protocol::ForcedLogout { template_id: 77 })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            assert_close(ws.next().await.unwrap().unwrap());
        });
        let mut connection = connect_fixture(&url, login).await;
        assert!(connection.next_event().await.is_err());
        assert!(!connection.close(LOGOUT_BUDGET).await);
        server.await.unwrap();
        assert!(logout_events(&path).is_empty());
    })
    .await;
}

#[tokio::test]
async fn close_is_not_maintenance_gated() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, path, _keep);
        let active = Arc::new(AtomicBool::new(false));
        let guard_state = active.clone();
        let guard = test_maintenance_guard_from_bool(move || guard_state.load(Ordering::Acquire));
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            reply_logout(&mut ws, &["0"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
        });
        let mut connection =
            connect_with_maintenance_guard(&url, login, Duration::from_secs(3), guard)
                .await
                .unwrap();
        active.store(true, Ordering::Release);
        assert!(connection
            .send_payload(
                codec::encode(&protocol::RequestLogout {
                    template_id: 12,
                    ..Default::default()
                })
                .unwrap()
            )
            .await
            .unwrap_err()
            .to_string()
            .contains("maintenance"));
        assert!(connection.close(LOGOUT_BUDGET).await);
        server.await.unwrap();
        assert_logout_events(&path, &["logout_sent", "logout_ok"]);
    })
    .await;
}

fn residual_cleared(registry: &Registry, key: &SessionKey) -> bool {
    let held: Vec<_> = ["cleared-a", "cleared-b", "cleared-c"]
        .iter()
        .map(|profile| registry.reserve(&profile_key(key, profile)))
        .collect();
    held.iter().all(Result::is_ok)
}

#[tokio::test]
async fn drop_logs_out_on_the_finisher_then_closes_and_frees_slot() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.0).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            reply_logout(&mut ws, &["0"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
        });
        let connection = connect_fixture(&url, login).await;
        drop(connection);
        server.await.unwrap();
        // ResponseLogout removes the residual on the finisher (end_now); the ledger rows are on its threads.
        let deadline = tokio::time::Instant::now() + LOGOUT_BUDGET;
        while !residual_cleared(&registry, &key) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "confirmed logout must clear the residual"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn drop_ends_the_entry_before_it_returns() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, _keep);
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.0).await;
            ws.send(Message::Binary(
                codec::encode(&protocol::ForcedLogout { template_id: 77 })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            // A forced-out session sends no RequestLogout; the background close only sends Close.
            assert_close(ws.next().await.unwrap().unwrap());
            // Hold the peer Close so the background close keeps the connection core alive.
            release_rx.await.unwrap();
        });
        let mut connection = connect_fixture(&url, login).await;
        assert!(connection.next_event().await.is_err());
        drop(connection);
        let same = registry.reserve(&key);
        assert!(
            same.is_ok(),
            "drop must end the entry before it returns: {:?}",
            same.as_ref().err()
        );
        drop(same);
        release_tx.send(()).unwrap();
        server.await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn drop_during_panic_sends_no_logout_and_keeps_residual() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.0).await;
            match tokio::time::timeout(Duration::from_secs(1), ws.next()).await {
                Ok(Some(Ok(Message::Binary(_)))) => panic!("unexpected logout during panic"),
                Ok(Some(Err(_))) | Ok(None) | Ok(Some(Ok(Message::Close(_)))) | Err(_) => {}
                Ok(Some(Ok(message))) => panic!("unexpected client message: {message:?}"),
            }
        });
        let connection = connect_fixture(&url, login).await;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _held = connection;
            panic!("planted panic while holding a Rithmic connection");
        }));
        assert!(result.is_err());
        server.await.unwrap();
        assert!(logout_events(&path).is_empty());
        assert_residual(&registry, &key);
    })
    .await;
}

/// Polls like `drop_logs_out_on_the_finisher_then_closes_and_frees_slot`: the finisher clears the residual.
async fn assert_residual_clears(registry: &Registry, key: &SessionKey) {
    let deadline = tokio::time::Instant::now() + LOGOUT_BUDGET;
    while !residual_cleared(registry, key) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "confirmed logout must clear the residual"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Dropping the connection ends its entry before the drop returns, so the same profile can reconnect at once.
fn assert_entry_ended(registry: &Registry, key: &SessionKey) {
    let same = registry.reserve(key);
    assert!(
        same.is_ok(),
        "a dropped connection must end its entry at once: {:?}",
        same.as_ref().err()
    );
}

/// Plan R2h: a connect that fails after login_ok but before the initial heartbeat still logs out.
#[tokio::test]
async fn initial_heartbeat_deadline_failure_logs_out_on_the_finisher() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_handshake(&listener, 30.0).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            reply_logout(&mut ws, &["0"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
        });
        let error = match connect(&url, login, Duration::MAX).await {
            Ok(_) => panic!("out-of-range initial heartbeat deadline must fail"),
            Err(error) => error,
        };
        assert_eq!(connect_phase(&error), "initial_heartbeat");
        assert_eq!(connect_failure_kind(&error), "unclassified");
        assert_entry_ended(&registry, &key);
        server.await.unwrap();
        assert_residual_clears(&registry, &key).await;
    })
    .await;
}

#[tokio::test]
async fn cancel_after_login_ok_before_initial_heartbeat_logs_out() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_login_reply(&listener, 30.0).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            reply_logout(&mut ws, &["0"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
        });
        let reached = Arc::new(tokio::sync::Notify::new());
        super::super::login_ledger::pause_before_heartbeat_for_test(Some(reached.clone()));
        tokio::select! {
            result = connect(&url, login, Duration::from_secs(3)) => {
                panic!("connect must stall before the initial heartbeat, ok={}", result.is_ok())
            }
            () = reached.notified() => {}
        }
        super::super::login_ledger::pause_before_heartbeat_for_test(None);
        assert_entry_ended(&registry, &key);
        server.await.unwrap();
        assert_residual_clears(&registry, &key).await;
    })
    .await;
}

#[tokio::test]
async fn maintenance_between_login_ok_and_initial_heartbeat_logs_out() {
    let _guard = crate::process_guard::flock();
    bounded(async {
        fixture_vars!(listener, url, login, key, registry, path, _keep);
        let server = tokio::spawn(async move {
            let mut ws = serve_login_reply(&listener, 30.0).await;
            assert_template(ws.next().await.unwrap().unwrap(), 12);
            reply_logout(&mut ws, &["0"]).await;
            assert_close(ws.next().await.unwrap().unwrap());
        });
        // login_ok is written synchronously, so this first turns true at the heartbeat gate.
        let guard = test_maintenance_guard_from_bool(move || {
            std::fs::read_to_string(&path)
                .is_ok_and(|ledger| ledger.contains("\"event\":\"login_ok\""))
        });
        let error = match connect_with_maintenance_guard(&url, login, Duration::from_secs(3), guard)
            .await
        {
            Ok(_) => panic!("maintenance after login_ok must fail the connect"),
            Err(error) => error,
        };
        assert_eq!(connect_phase(&error), "initial_heartbeat");
        assert_eq!(connect_failure_kind(&error), "maintenance");
        server.await.unwrap();
        assert_residual_clears(&registry, &key).await;
    })
    .await;
}
