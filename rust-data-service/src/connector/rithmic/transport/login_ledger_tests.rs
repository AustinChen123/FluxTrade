use super::super::{codec, protocol};
use super::tests::{assert_template, login, serve_handshake, serve_login_reply};
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reserve_wait_across_gate_close_opens_no_socket() {
    let _guard = crate::process_guard::flock();
    use super::super::config::TestProfile;
    use super::super::session_registry::{Registry, SessionKey};
    use rustix::fs::{flock, FlockOperation};
    use std::fs::OpenOptions;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    };
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let profile = TestProfile::for_loopback(listener.local_addr().unwrap());
    let config =
        super::super::config::load(&profile.profile, super::super::session::Plant::Ticker).unwrap();
    let (registry_dir, profile_name) = config.login.session_registry().unwrap();
    let registry_dir = registry_dir.to_path_buf();
    let registry = Registry::open(
        &registry_dir,
        Arc::new(|| chrono::Utc::now().timestamp_millis()),
    )
    .unwrap();
    drop(registry);
    let key = SessionKey {
        user: config.login.user().into(),
        system: config.login.system_name().into(),
        plant: config.login.plant_label().into(),
        profile: profile_name.into(),
    };
    let ledger = tempfile::tempdir().unwrap();
    let ledger_path = ledger.path().join("login.jsonl");
    super::super::login_ledger::set_test_path(ledger_path.clone());
    let closed = Arc::new(AtomicBool::new(false));
    let (gate_tx, gate_rx) = mpsc::channel();
    let gate_closed = Arc::clone(&closed);
    let guard = super::test_maintenance_guard_from_bool(move || {
        let value = gate_closed.load(Ordering::Acquire);
        let _ = gate_tx.send(());
        value
    });

    let (lock_ready_tx, lock_ready_rx) = mpsc::channel();
    let lock_path = registry_dir.join("registry.lock");
    let holder_closed = Arc::clone(&closed);
    let holder = std::thread::spawn(move || {
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(lock_path)
            .unwrap();
        flock(&lock, FlockOperation::LockExclusive).unwrap();
        lock_ready_tx.send(()).unwrap();
        gate_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        holder_closed.store(true, Ordering::Release);
        flock(&lock, FlockOperation::Unlock).unwrap();
    });
    lock_ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        super::connect_with_maintenance_guard(
            &config.url,
            config.login,
            Duration::from_secs(2),
            guard,
        ),
    )
    .await
    .expect("connect should finish after lock release");
    holder.join().unwrap();
    let error = match result {
        Ok(_) => panic!("closed gate must block discovery socket"),
        Err(error) => error,
    };
    assert_eq!(super::connect_phase(&error), "discovery_websocket");
    assert_eq!(super::connect_failure_kind(&error), "maintenance");
    assert!(
        tokio::time::timeout(Duration::from_millis(250), listener.accept())
            .await
            .is_err()
    );
    assert!(std::fs::read_to_string(ledger_path)
        .unwrap_or_default()
        .lines()
        .all(|line| !line.contains("login_sent")));
    let reservation = Registry::open(
        &registry_dir,
        Arc::new(|| chrono::Utc::now().timestamp_millis()),
    )
    .unwrap()
    .reserve(&key)
    .expect("unsent reservation should be removed on drop");
    drop(reservation);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mark_wait_across_gate_close_sends_no_login_frame() {
    let _guard = crate::process_guard::flock();
    use super::super::config::TestProfile;
    use super::super::session_registry::{Refusal, Registry, SessionKey};
    use futures_util::{SinkExt, StreamExt};
    use rustix::fs::{flock, FlockOperation};
    use std::fs::OpenOptions;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    };
    use std::time::Duration;
    use tokio_tungstenite::accept_hdr_async;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let profile = TestProfile::for_loopback(listener.local_addr().unwrap());
    let config =
        super::super::config::load(&profile.profile, super::super::session::Plant::Order).unwrap();
    let (registry_dir, profile_name) = config.login.session_registry().unwrap();
    let registry_dir = registry_dir.to_path_buf();
    let registry = Registry::open(
        &registry_dir,
        Arc::new(|| chrono::Utc::now().timestamp_millis()),
    )
    .unwrap();
    drop(registry);
    let key = SessionKey {
        user: config.login.user().into(),
        system: config.login.system_name().into(),
        plant: config.login.plant_label().into(),
        profile: profile_name.into(),
    };
    let ledger = tempfile::tempdir().unwrap();
    let ledger_path = ledger.path().join("login.jsonl");
    super::super::login_ledger::set_test_path(ledger_path.clone());
    let closed = Arc::new(AtomicBool::new(false));
    let armed = Arc::new(AtomicBool::new(false));
    let (gate_tx, gate_rx) = mpsc::channel();
    let gate_closed = Arc::clone(&closed);
    let gate_armed = Arc::clone(&armed);
    let guard = super::test_maintenance_guard_from_bool(move || {
        let value = gate_closed.load(Ordering::Acquire);
        if gate_armed.load(Ordering::Acquire) {
            let _ = gate_tx.send(());
        }
        value
    });
    let server_closed = Arc::clone(&closed);
    let server_armed = Arc::clone(&armed);
    let server_dir = registry_dir.clone();
    let server_ledger = ledger_path.clone();
    let (server_tx, server_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let result = async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut discovery = accept_async(stream).await.unwrap();
            assert_template(discovery.next().await.unwrap().unwrap(), 16);
            discovery
                .send(Message::Pong(Vec::new().into()))
                .await
                .unwrap();
            discovery.send(Message::Ping(vec![1].into())).await.unwrap();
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
            assert!(matches!(discovery.next().await.unwrap().unwrap(), Message::Pong(_)));
            drop(discovery);

            let (lock_ready_tx, lock_ready_rx) = mpsc::channel();
            let lock_path = server_dir.join("registry.lock");
            let lock_closed = Arc::clone(&server_closed);
            let lock_thread = std::thread::spawn(move || {
                let lock = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(lock_path)
                    .unwrap();
                flock(&lock, FlockOperation::LockExclusive).unwrap();
                lock_ready_tx.send(()).unwrap();
                gate_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                std::thread::sleep(Duration::from_millis(100));
                lock_closed.store(true, Ordering::Release);
                flock(&lock, FlockOperation::Unlock).unwrap();
            });
            lock_ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            let (stream, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let mut socket = accept_hdr_async(stream, move |_request: &tokio_tungstenite::tungstenite::http::Request<()>, response: tokio_tungstenite::tungstenite::http::Response<()>| {
                server_armed.store(true, Ordering::Release);
                Ok(response)
            })
            .await
            .unwrap();
            // The lock holder is released only by the first gate evaluation after this handshake.
            let received = tokio::time::timeout(Duration::from_millis(400), socket.next()).await;
            match received {
                Err(_) | Ok(None) | Ok(Some(Err(_))) => {}
                Ok(Some(Ok(Message::Close(_)))) => {}
                Ok(Some(Ok(message))) => panic!("unexpected login frame after closed gate: {message:?}"),
            }
            lock_thread.join().unwrap();
            assert!(!std::fs::read_to_string(server_ledger)
                .unwrap_or_default()
                .lines()
                .any(|line| line.contains("\"event\":\"login_sent\"")));
            Ok::<(), String>(())
        }
        .await;
        server_tx.send(result).unwrap();
    });

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        super::connect_with_maintenance_guard(
            &config.url,
            config.login,
            Duration::from_secs(2),
            guard,
        ),
    )
    .await
    .expect("connect should finish after mark lock release");
    let error = match result {
        Ok(_) => panic!("closed gate must block login frame"),
        Err(error) => error,
    };
    assert_eq!(super::connect_phase(&error), "login_exchange");
    assert_eq!(super::connect_failure_kind(&error), "maintenance");
    server.await.unwrap();
    server_rx.await.unwrap().unwrap();
    let first = Registry::open(
        &registry_dir,
        Arc::new(|| chrono::Utc::now().timestamp_millis()),
    )
    .unwrap()
    .reserve(&SessionKey {
        profile: "x".into(),
        ..key.clone()
    })
    .unwrap();
    let cap3_filler = Registry::open(
        &registry_dir,
        Arc::new(|| chrono::Utc::now().timestamp_millis()),
    )
    .unwrap()
    .reserve(&SessionKey {
        profile: "cap3-filler-mark-wait".into(),
        ..key.clone()
    })
    .unwrap();
    assert!(matches!(
        Registry::open(
            &registry_dir,
            Arc::new(|| chrono::Utc::now().timestamp_millis())
        )
        .unwrap()
        .reserve(&SessionKey {
            profile: "y".into(),
            ..key
        }),
        Err(Refusal::PlantCapReached {
            live: 2,
            residual: 1
        })
    ));
    drop(cap3_filler);
    drop(first);
}

#[tokio::test]
async fn occupied_registry_refuses_before_any_socket() {
    let _guard = crate::process_guard::flock();
    use super::super::session_registry::{Refusal, Registry, SessionKey};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (profile, _ledger) = fake_config(&listener);
    let config =
        super::super::config::load(&profile.profile, super::super::session::Plant::Ticker).unwrap();
    let (dir, profile_name) = config.login.session_registry().unwrap();
    let registry = Registry::open(
        dir,
        std::sync::Arc::new(|| chrono::Utc::now().timestamp_millis()),
    )
    .unwrap();
    let key = SessionKey {
        user: config.login.user().into(),
        system: config.login.system_name().into(),
        plant: config.login.plant_label().into(),
        profile: profile_name.into(),
    };
    let mut held = registry.reserve(&key).unwrap();
    held.mark_login_sent().unwrap();

    let result = super::connect(
        &format!("ws://{}", listener.local_addr().unwrap()),
        config.login,
        std::time::Duration::from_secs(1),
    )
    .await;
    let error = match result {
        Ok(_) => panic!("occupied registry must refuse"),
        Err(error) => error,
    };
    assert!(error
        .chain()
        .any(|source| source.downcast_ref::<Refusal>() == Some(&Refusal::SameProfilePlantLive)));
    assert_eq!(super::connect_phase(&error), "discovery_websocket");
    assert_eq!(super::connect_failure_kind(&error), "unclassified");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(25), listener.accept())
            .await
            .is_err()
    );
    let ledger_path = _ledger.path().join("login.jsonl");
    assert_eq!(
        std::fs::read_to_string(ledger_path)
            .unwrap_or_default()
            .lines()
            .count(),
        0
    );
    drop(held);
}

#[tokio::test]
async fn missing_registry_target_refuses() {
    let _guard = crate::process_guard::flock();
    use super::super::session_registry::Refusal;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let result = super::connect(
        &format!("ws://{}", listener.local_addr().unwrap()),
        super::tests::unregistered_login(),
        std::time::Duration::from_secs(1),
    )
    .await;
    let error = match result {
        Ok(_) => panic!("missing registry target must refuse"),
        Err(error) => error,
    };
    assert!(error.chain().any(|source| source.downcast_ref::<Refusal>()
        == Some(&Refusal::RegistryUnavailable(
            "session registry is not configured".into()
        ))));
    assert_eq!(super::connect_phase(&error), "discovery_websocket");
    assert_eq!(super::connect_failure_kind(&error), "unclassified");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(25), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn plant_cap_refuses_before_any_socket() {
    let _guard = crate::process_guard::flock();
    use super::super::session_registry::{Refusal, Registry, SessionKey};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (profile, ledger) = fake_config(&listener);
    let config =
        super::super::config::load(&profile.profile, super::super::session::Plant::Order).unwrap();
    let (dir, profile_name) = config.login.session_registry().unwrap();
    let registry = Registry::open(
        dir,
        std::sync::Arc::new(|| chrono::Utc::now().timestamp_millis()),
    )
    .unwrap();
    let key = SessionKey {
        user: config.login.user().into(),
        system: config.login.system_name().into(),
        plant: config.login.plant_label().into(),
        profile: profile_name.into(),
    };
    let mut first = registry
        .reserve(&SessionKey {
            profile: "other-1".into(),
            ..key.clone()
        })
        .unwrap();
    first.mark_login_sent().unwrap();
    let mut second = registry
        .reserve(&SessionKey {
            profile: "other-2".into(),
            ..key.clone()
        })
        .unwrap();
    second.mark_login_sent().unwrap();
    let mut cap3_filler = registry
        .reserve(&SessionKey {
            profile: "cap3-filler-plant-cap".into(),
            ..key.clone()
        })
        .unwrap();
    cap3_filler.mark_login_sent().unwrap();

    let refusal = |error: &anyhow::Error| {
        error
            .chain()
            .find_map(|source| source.downcast_ref::<Refusal>())
            .cloned()
    };
    let result = super::connect(
        &format!("ws://{}", listener.local_addr().unwrap()),
        config.login,
        Duration::from_secs(1),
    )
    .await;
    let error = match result {
        Ok(_) => panic!("plant cap must refuse"),
        Err(error) => error,
    };
    assert_eq!(
        refusal(&error),
        Some(Refusal::PlantCapReached {
            live: 3,
            residual: 0
        })
    );
    assert_eq!(super::connect_phase(&error), "discovery_websocket");
    assert!(
        tokio::time::timeout(Duration::from_millis(25), listener.accept())
            .await
            .is_err()
    );
    let ledger_lines =
        std::fs::read_to_string(ledger.path().join("login.jsonl")).unwrap_or_default();
    assert_eq!(ledger_lines.lines().count(), 0);

    drop(first);
    let config =
        super::super::config::load(&profile.profile, super::super::session::Plant::Order).unwrap();
    let result = super::connect(
        &format!("ws://{}", listener.local_addr().unwrap()),
        config.login,
        Duration::from_secs(1),
    )
    .await;
    let error = match result {
        Ok(_) => panic!("residual still fills plant cap"),
        Err(error) => error,
    };
    assert_eq!(
        refusal(&error),
        Some(Refusal::PlantCapReached {
            live: 2,
            residual: 1
        })
    );
    assert_eq!(super::connect_phase(&error), "discovery_websocket");
    assert!(
        tokio::time::timeout(Duration::from_millis(25), listener.accept())
            .await
            .is_err()
    );
    let ledger_lines =
        std::fs::read_to_string(ledger.path().join("login.jsonl")).unwrap_or_default();
    assert_eq!(ledger_lines.lines().count(), 0);
    drop(second);
}

async fn closed_callpoint<F>(listener: &TcpListener, ledger: &std::path::Path, future: F)
where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    let result = tokio::time::timeout(std::time::Duration::from_millis(250), future)
        .await
        .expect("closed gate call must return without waiting for a provider");
    assert!(result.is_err(), "the fake server is not a Rithmic provider");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(25), listener.accept())
            .await
            .is_err(),
        "closed gate opened TCP"
    );
    let lines = std::fs::read_to_string(ledger).unwrap_or_default();
    assert_eq!(
        lines.lines().count(),
        0,
        "closed gate wrote a login ledger line"
    );
}

async fn open_callpoint<F>(listener: &TcpListener, future: F)
where
    F: std::future::Future<Output = anyhow::Result<()>>,
{
    tokio::pin!(future);
    tokio::select! {
        accepted = tokio::time::timeout(std::time::Duration::from_secs(2), listener.accept()) => {
            let (stream, _) = accepted.expect("open gate did not reach fake server").unwrap();
            drop(stream);
        }
        result = &mut future => panic!("call returned before reaching the fake server: {result:?}"),
    }
}

fn fake_config(listener: &TcpListener) -> (super::super::config::TestProfile, tempfile::TempDir) {
    let profile = super::super::config::TestProfile::for_loopback(listener.local_addr().unwrap());
    let ledger = tempfile::tempdir().unwrap();
    super::super::login_ledger::set_test_path(ledger.path().join("login.jsonl"));
    (profile, ledger)
}

fn set_closed_clock() {
    super::set_test_now(
        chrono::DateTime::parse_from_rfc3339("2026-09-19T16:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc),
    );
}

fn set_open_clock() {
    super::set_test_now(
        chrono::DateTime::parse_from_rfc3339("2026-09-21T16:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc),
    );
}

async fn next_binary(socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) {
    use futures_util::StreamExt;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                tokio_tungstenite::tungstenite::Message::Binary(_) => return,
                tokio_tungstenite::tungstenite::Message::Ping(bytes) => {
                    use futures_util::SinkExt;
                    socket
                        .send(tokio_tungstenite::tungstenite::Message::Pong(bytes))
                        .await
                        .unwrap();
                }
                _ => {}
            }
        }
    })
    .await
    .expect("scripted server timed out waiting for client message");
}

async fn script_order_stage_then_switch_profile(
    listener: TcpListener,
    profile: std::sync::Arc<super::super::config::TestProfile>,
    pnl_address: std::net::SocketAddr,
    next_clock: &'static str,
    switched: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
    let mut socket = serve_handshake(&listener, 30.0).await;
    super::tests::send_heartbeat_response(&mut socket).await;
    next_binary(&mut socket).await; // login-info request
    socket
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            codec::encode(&protocol::ResponseLoginInfo {
                template_id: 301,
                user_msg: vec!["fluxtrade-ledger-login".into()],
                rp_code: vec!["0".into()],
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                user_type: Some(3),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    next_binary(&mut socket).await; // account-list request
    for response in [
        protocol::ResponseAccountList {
            template_id: 303,
            user_msg: vec!["fluxtrade-ledger-accounts".into()],
            rq_handler_rp_code: vec!["0".into()],
            fcm_id: Some("FCM".into()),
            ib_id: Some("IB".into()),
            account_id: Some("ACCOUNT".into()),
            account_name: Some("Primary".into()),
            account_currency: Some("USD".into()),
            ..Default::default()
        },
        protocol::ResponseAccountList {
            template_id: 303,
            user_msg: vec!["fluxtrade-ledger-accounts".into()],
            rp_code: vec!["0".into()],
            ..Default::default()
        },
    ] {
        socket
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                codec::encode(&response).unwrap().into(),
            ))
            .await
            .unwrap();
    }
    next_binary(&mut socket).await; // orders request
    profile.set_loopback_url(pnl_address);
    if let Some(switched) = switched {
        switched.store(true, Ordering::SeqCst);
    }
    super::set_test_now(
        chrono::DateTime::parse_from_rfc3339(next_clock)
            .unwrap()
            .with_timezone(&chrono::Utc),
    );
    socket
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            codec::encode(&protocol::ResponseShowOrders {
                template_id: 321,
                user_msg: vec!["fluxtrade-ledger-orders-1".into()],
                rp_code: vec!["7".into(), "no data".into()],
                ..Default::default()
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    socket
}

fn pnl_test_guard(
    close_when: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
) -> MaintenanceGuard {
    super::test_maintenance_guard_from_bool(move || {
        close_when
            .as_ref()
            .is_some_and(|closed| closed.load(Ordering::SeqCst))
            || super::maintenance_active(super::TEST_NOW.with(std::cell::Cell::get))
    })
}

macro_rules! callpoint_pair {
    ($closed_test:ident, $open_test:ident, $call:expr) => {
        #[tokio::test]
        async fn $closed_test() {
            let _guard = crate::process_guard::flock();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (profile, ledger_dir) = fake_config(&listener);
            set_closed_clock();
            let ledger = ledger_dir.path().join("login.jsonl");
            closed_callpoint(&listener, &ledger, ($call)(profile.profile)).await;
            super::super::login_ledger::disable_for_test();
        }

        #[tokio::test]
        async fn $open_test() {
            let _guard = crate::process_guard::flock();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (profile, _ledger_dir) = fake_config(&listener);
            set_open_clock();
            open_callpoint(&listener, ($call)(profile.profile)).await;
            super::super::login_ledger::disable_for_test();
        }
    };
}

callpoint_pair!(
    history_download_closed_gate_opens_no_socket,
    history_download_open_gate_connects,
    |profile: String| async move {
        super::super::history_runtime::run(
            &profile,
            "RITHMIC:NQ-202609",
            "CME",
            "NQU6",
            1_767_225_600_000,
            1_767_226_200_000,
            None,
            None,
        )
        .await
        .map(|_| ())
    }
);

#[tokio::test]
async fn ledger_pnl_snapshot_closed_gate_opens_no_pnl_socket_or_ledger_line() {
    let _guard = crate::process_guard::flock();
    let order_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pnl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let profile = std::sync::Arc::new(super::super::config::TestProfile::for_loopback(
        order_listener.local_addr().unwrap(),
    ));
    let ledger_dir = tempfile::tempdir().unwrap();
    let ledger = ledger_dir.path().join("login.jsonl");
    super::super::login_ledger::set_test_path(ledger.clone());
    set_open_clock();
    let server_profile = std::sync::Arc::clone(&profile);
    let order_stage_reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pnl_address = pnl_listener.local_addr().unwrap();
    let server = tokio::spawn(script_order_stage_then_switch_profile(
        order_listener,
        server_profile,
        pnl_address,
        "2026-09-21T12:00:00Z",
        Some(std::sync::Arc::clone(&order_stage_reached)),
    ));
    let guard = pnl_test_guard(Some(order_stage_reached));
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        super::super::ledger_runtime::run_with_recovery_guarded_for_test(
            &profile.profile,
            None,
            None,
            guard,
        ),
    )
    .await
    .expect("closed PNL gate call timed out");
    let error = result.expect_err("the fake PNL provider must not complete a snapshot");
    assert_eq!(super::connect_failure_kind(&error), "maintenance");
    server.await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), pnl_listener.accept())
            .await
            .is_err()
    );
    let content = std::fs::read_to_string(ledger).unwrap();
    assert!(
        content
            .lines()
            .any(|line| line.contains("\"plant\":\"order\"")
                && line.contains("\"event\":\"login_ok\"")),
        "ORDER stage did not write its login ledger line"
    );
    assert!(content
        .lines()
        .all(|line| !line.contains("\"plant\":\"pnl\"")));
    super::super::login_ledger::disable_for_test();
}

#[tokio::test]
async fn ledger_pnl_snapshot_open_gate_connects_to_pnl_server() {
    let _guard = crate::process_guard::flock();
    let order_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pnl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let profile = std::sync::Arc::new(super::super::config::TestProfile::for_loopback(
        order_listener.local_addr().unwrap(),
    ));
    let ledger_dir = tempfile::tempdir().unwrap();
    super::super::login_ledger::set_test_path(ledger_dir.path().join("login.jsonl"));
    set_open_clock();
    let server_profile = std::sync::Arc::clone(&profile);
    let server = tokio::spawn(script_order_stage_then_switch_profile(
        order_listener,
        server_profile,
        pnl_listener.local_addr().unwrap(),
        "2026-09-21T12:00:00Z",
        None,
    ));
    let guard = pnl_test_guard(None);
    let profile_name = profile.profile.clone();
    let future = async move {
        super::super::ledger_runtime::run_with_recovery_guarded_for_test(
            &profile_name,
            None,
            None,
            guard,
        )
        .await
        .map(|_| ())
    };
    open_callpoint(&pnl_listener, future).await;
    server.await.unwrap();
    super::super::login_ledger::disable_for_test();
}

callpoint_pair!(
    last_trade_snapshot_closed_gate_opens_no_socket,
    last_trade_snapshot_open_gate_connects,
    |profile: String| async move {
        super::super::last_trade_snapshot::run(
            &profile,
            "CME",
            "NQU6",
            std::time::Duration::from_secs(3),
        )
        .await
        .map(|_| ())
    }
);

#[tokio::test]
async fn live_reconnect_loop_closed_gate_polls_without_opening_socket_or_ledger() {
    let _guard = crate::process_guard::flock();
    use super::{PayloadOutcome, ReconnectPolicy, ReconnectRuntimeConfig};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_profile, ledger_dir) = fake_config(&listener);
    let ledger = ledger_dir.path().join("login.jsonl");
    let calls = Arc::new(AtomicUsize::new(0));
    let clock_calls = Arc::clone(&calls);
    let runtime = ReconnectRuntimeConfig::new(
        std::time::Duration::from_millis(100),
        ReconnectPolicy::new(
            std::time::Duration::from_millis(1),
            std::time::Duration::from_millis(2),
        )
        .unwrap(),
        move || {
            clock_calls.fetch_add(1, Ordering::SeqCst);
            chrono::DateTime::parse_from_rfc3339("2026-09-19T16:00:00Z")
                .unwrap()
                .with_timezone(&chrono::Utc)
        },
    )
    .with_maintenance_poll_delay(std::time::Duration::from_millis(10));
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let future = super::run_with_reconnect(
        &url,
        super::tests::login(),
        Vec::new(),
        |_| Ok(()),
        |_| Ok(PayloadOutcome::Handled),
        runtime,
    );
    tokio::pin!(future);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(38), &mut future)
            .await
            .is_err()
    );
    assert!(
        calls.load(Ordering::SeqCst) >= 3,
        "fewer than three closed-gate poll cycles"
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(25), listener.accept())
            .await
            .is_err(),
        "closed reconnect loop opened TCP"
    );
    assert_eq!(
        std::fs::read_to_string(ledger)
            .unwrap_or_default()
            .lines()
            .count(),
        0
    );
}

#[tokio::test]
async fn live_reconnect_loop_reaches_fake_server_at_maintenance_open() {
    let _guard = crate::process_guard::flock();
    use super::{PayloadOutcome, ReconnectPolicy, ReconnectRuntimeConfig};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_profile, _) = fake_config(&listener);
    let origin = tokio::time::Instant::now();
    let clock_origin = origin;
    let runtime = ReconnectRuntimeConfig::new(
        std::time::Duration::from_millis(100),
        ReconnectPolicy::new(
            std::time::Duration::from_millis(1),
            std::time::Duration::from_millis(2),
        )
        .unwrap(),
        move || {
            let elapsed = tokio::time::Instant::now().duration_since(clock_origin);
            chrono::DateTime::parse_from_rfc3339("2026-09-20T21:59:58Z")
                .unwrap()
                .with_timezone(&chrono::Utc)
                + chrono::Duration::from_std(elapsed).unwrap()
        },
    )
    .with_maintenance_poll_delay(std::time::Duration::from_secs(15 * 60));
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let mut future = Box::pin(super::run_with_reconnect(
        &url,
        super::tests::login(),
        Vec::new(),
        |_| Ok(()),
        |_| Ok(PayloadOutcome::Handled),
        runtime,
    ));
    tokio::select! {
        accepted = tokio::time::timeout(std::time::Duration::from_secs(3), listener.accept()) => { drop(accepted.expect("did not reconnect by open").unwrap().0); }
        result = &mut future => panic!("reconnect returned before opening: {result:?}"),
    }
    assert!(tokio::time::Instant::now().duration_since(origin) < std::time::Duration::from_secs(3));
    drop(future);
}

#[tokio::test]
async fn live_reconnect_loop_open_gate_reaches_fake_server() {
    let _guard = crate::process_guard::flock();
    use super::{PayloadOutcome, ReconnectPolicy, ReconnectRuntimeConfig};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_profile, _ledger_dir) = fake_config(&listener);
    let now = chrono::DateTime::parse_from_rfc3339("2026-09-21T12:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let runtime = ReconnectRuntimeConfig::new(
        std::time::Duration::from_millis(100),
        ReconnectPolicy::new(
            std::time::Duration::from_millis(1),
            std::time::Duration::from_millis(2),
        )
        .unwrap(),
        move || now,
    );
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let future = super::run_with_reconnect(
        &url,
        super::tests::login(),
        Vec::new(),
        |_| Ok(()),
        |_| Ok(PayloadOutcome::Handled),
        runtime,
    );
    open_callpoint(&listener, future).await;
}

#[test]
fn test_credentials_registry_is_cfg_test_only_and_scanner_rejects_planted_violation() {
    fn scan(source: &str) -> bool {
        let occurrences = source.matches("TEST_CREDENTIALS").count();
        occurrences == 4
            && source.contains("#[cfg(test)]\nstatic TEST_CREDENTIALS")
            && source.contains("#[cfg(test)]\nimpl Drop for TestCredentialsRegistration")
            && source.contains("#[cfg(test)]\npub(crate) fn register_test_credentials")
            && source.contains("#[cfg(test)]\n    let test_path = TEST_CREDENTIALS")
    }
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("src/connector/rithmic/config.rs");
    let source = std::fs::read_to_string(path).unwrap();
    assert!(scan(&source));
    assert!(!scan(&format!(
        "{source}\nfn planted_violation() {{ let _ = TEST_CREDENTIALS; }}"
    )));
}

callpoint_pair!(
    front_month_closed_gate_opens_no_socket,
    front_month_open_gate_connects,
    |profile: String| async move {
        super::super::front_month_runtime::run(
            &profile,
            "NQ",
            "CME",
            true,
            std::time::Duration::from_secs(3),
            None,
        )
        .await
        .map(|_| ())
    }
);

callpoint_pair!(
    ledger_order_snapshot_closed_gate_opens_no_socket,
    ledger_order_snapshot_open_gate_connects,
    |profile: String| async move {
        super::super::ledger_runtime::run(&profile, None)
            .await
            .map(|_| ())
    }
);

#[tokio::test(flavor = "current_thread")]
async fn ledger_order_snapshot_records_server_session_limits() {
    let _guard = crate::process_guard::flock();
    use futures_util::{SinkExt, StreamExt};
    use serde_json::Value;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let profile = super::super::config::TestProfile::for_loopback(listener.local_addr().unwrap());
    let ledger_dir = tempfile::tempdir().unwrap();
    let ledger_path = ledger_dir.path().join("login.jsonl");
    super::super::login_ledger::set_test_path(ledger_path.clone());
    set_open_clock();
    let server = tokio::spawn(async move {
        use tokio_tungstenite::accept_async;
        let (stream, _) = listener.accept().await.unwrap();
        let mut discovery = accept_async(stream).await.unwrap();
        let _ = discovery.next().await;
        discovery
            .send(tokio_tungstenite::tungstenite::Message::Pong(
                Vec::new().into(),
            ))
            .await
            .unwrap();
        discovery
            .send(tokio_tungstenite::tungstenite::Message::Ping(
                vec![1].into(),
            ))
            .await
            .unwrap();
        discovery.next().await.unwrap().unwrap(); // client pong
        discovery
            .send(tokio_tungstenite::tungstenite::Message::Binary(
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
        let _ = discovery.next().await;
        drop(discovery);
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let _ = socket.next().await; // login request
        socket
            .send(tokio_tungstenite::tungstenite::Message::Binary(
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
        next_binary(&mut socket).await; // initial heartbeat request
        super::tests::send_heartbeat_response(&mut socket).await;

        let request = loop {
            match socket.next().await.unwrap().unwrap() {
                tokio_tungstenite::tungstenite::Message::Binary(bytes) => break bytes.to_vec(),
                tokio_tungstenite::tungstenite::Message::Ping(bytes) => socket
                    .send(tokio_tungstenite::tungstenite::Message::Pong(bytes))
                    .await
                    .unwrap(),
                _ => {}
            }
        };
        let login_request: protocol::RequestLoginInfo = codec::decode(&request).unwrap();
        let mut login_info = protocol::ResponseLoginInfo {
            template_id: 301,
            user_msg: vec!["fluxtrade-ledger-login".into()],
            rp_code: vec!["0".into()],
            fcm_id: Some("FCM".into()),
            ib_id: Some("IB".into()),
            user_type: Some(3),
            tp_max_session_count: Some(1),
            op_max_session_count: Some(10),
            ..Default::default()
        };
        login_info.user_msg = login_request.user_msg;
        socket
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                codec::encode(&login_info).unwrap().into(),
            ))
            .await
            .unwrap();
        let request = loop {
            match socket.next().await.unwrap().unwrap() {
                tokio_tungstenite::tungstenite::Message::Binary(bytes) => break bytes.to_vec(),
                tokio_tungstenite::tungstenite::Message::Ping(bytes) => socket
                    .send(tokio_tungstenite::tungstenite::Message::Pong(bytes))
                    .await
                    .unwrap(),
                _ => {}
            }
        };
        let decoded: protocol::RequestAccountList = codec::decode(&request).unwrap();
        assert_eq!(decoded.template_id, 302);
        for response in [
            protocol::ResponseAccountList {
                template_id: 303,
                user_msg: vec!["fluxtrade-ledger-accounts".into()],
                rq_handler_rp_code: vec!["0".into()],
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                account_id: Some("ACCOUNT".into()),
                account_name: Some("Primary".into()),
                account_currency: Some("USD".into()),
                ..Default::default()
            },
            protocol::ResponseAccountList {
                template_id: 303,
                user_msg: vec!["fluxtrade-ledger-accounts".into()],
                rp_code: vec!["0".into()],
                ..Default::default()
            },
        ] {
            socket
                .send(tokio_tungstenite::tungstenite::Message::Binary(
                    codec::encode(&response).unwrap().into(),
                ))
                .await
                .unwrap();
        }
        let _ = socket.next().await;
    });
    let runtime =
        super::super::config::load(&profile.profile, super::super::session::Plant::Order).unwrap();
    let mut connection = super::connect(
        &runtime.url,
        runtime.login,
        std::time::Duration::from_secs(3),
    )
    .await
    .unwrap();
    let result =
        super::super::ledger_runtime::discover_order_account_with_login(&mut connection, None)
            .await;
    assert!(result.is_ok(), "{result:?}");
    drop(connection);
    server.await.unwrap();
    let text = std::fs::read_to_string(ledger_dir.path().join("login.jsonl")).unwrap();
    let rows: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let limits: Vec<_> = rows
        .iter()
        .filter(|row| row["event"] == "login_info_limits")
        .collect();
    assert_eq!(limits.len(), 1);
    assert_eq!(limits[0]["plant"], "order");
    assert_eq!(limits[0]["tp_max_session_count"], 1);
    assert_eq!(limits[0]["op_max_session_count"], 10);
    let limits_index = rows
        .iter()
        .position(|row| row["event"] == "login_info_limits")
        .unwrap();
    let login_ok_index = rows
        .iter()
        .position(|row| row["plant"] == "order" && row["event"] == "login_ok")
        .unwrap();
    assert!(limits_index > login_ok_index);
    super::super::login_ledger::disable_for_test();
}

callpoint_pair!(
    order_runtime_start_closed_gate_opens_no_socket,
    order_runtime_start_open_gate_connects,
    |profile: String| async move {
        super::super::order_session::connect_and_prepare(&profile, None, Default::default())
            .await
            .map(|(connection, _, _, _)| drop(connection))
    }
);

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn ledger_path() -> (tempfile::TempDir, std::path::PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(format!(
        "ledger-{}.jsonl",
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    super::super::login_ledger::set_test_path(path.clone());
    (root, path)
}

fn assert_disconnect_sessions(path: &std::path::Path, expected: &[i64]) {
    let content = std::fs::read_to_string(&path).unwrap();
    let values: Vec<i64> = content
        .lines()
        .filter_map(|line| {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            (row["event"] == "disconnect").then(|| row["process_sessions"].as_i64().unwrap())
        })
        .collect();
    assert_eq!(values, expected);
}

#[tokio::test]
async fn successful_connections_write_login_and_disconnect_events() {
    let _guard = crate::process_guard::flock();
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut logins = 0;
        while logins < 3 {
            let mut socket = serve_handshake(&listener, 30.0).await;
            logins += 1;
            socket.close(None).await.unwrap();
        }
        logins
    });
    let mut connections = Vec::new();
    let mut observed = Vec::new();
    for _ in 0..3 {
        connections.push(
            connect(&url, login(), Duration::from_secs(3))
                .await
                .unwrap(),
        );
        let interim: Vec<serde_json::Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        observed.push(
            interim
                .iter()
                .rev()
                .find(|row| row["event"] == "login_ok")
                .unwrap()["process_sessions"]
                .as_i64()
                .unwrap(),
        );
    }
    assert_eq!(observed, [1, 2, 3]);
    // R2f: a dropped connection logs out on the finisher, whose threads do not see this test's ledger path.
    for connection in connections {
        connection.close(LOGOUT_BUDGET).await;
    }
    assert_eq!(server.await.unwrap(), 3);
    let lines: Vec<serde_json::Value> = std::fs::read_to_string(&path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        lines
            .iter()
            .filter(|row| row["event"] == "login_sent")
            .count(),
        3
    );
    assert_eq!(
        lines
            .iter()
            .filter(|row| row["event"] == "login_ok")
            .count(),
        3
    );
    assert_eq!(
        lines
            .iter()
            .filter(|row| row["event"] == "disconnect")
            .count(),
        3
    );
    let system_connects: Vec<_> = lines
        .iter()
        .enumerate()
        .filter(|(_, row)| {
            row["event"] == "ws_connect" && row["socket"] == "system_info" && row["ok"] == true
        })
        .collect();
    let login_connects: Vec<_> = lines
        .iter()
        .enumerate()
        .filter(|(_, row)| {
            row["event"] == "ws_connect" && row["socket"] == "login" && row["ok"] == true
        })
        .collect();
    assert_eq!(system_connects.len(), 3);
    assert_eq!(login_connects.len(), 3);
    for ((system_idx, _), (login_idx, _)) in system_connects.iter().zip(login_connects) {
        let sent_idx = lines
            .iter()
            .enumerate()
            .find(|(sent_idx, row)| *sent_idx > login_idx && row["event"] == "login_sent")
            .map(|(sent_idx, _)| sent_idx)
            .expect("successful login websocket must be followed by login_sent");
        assert!(system_idx < &login_idx && login_idx < sent_idx);
    }
    let disconnected: Vec<_> = lines
        .iter()
        .filter(|row| row["event"] == "disconnect")
        .map(|row| row["process_sessions"].as_i64().unwrap())
        .collect();
    assert_eq!(disconnected, [2, 1, 0]);
    let bytes = std::fs::read(path).unwrap();
    assert!(!bytes
        .windows(b"test-user".len())
        .any(|window| window == b"test-user"));
    assert!(!bytes
        .windows(b"test-password".len())
        .any(|window| window == b"test-password"));
}

#[tokio::test]
async fn refused_discovery_socket_is_recorded_without_login() {
    let _guard = crate::process_guard::flock();
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    drop(listener);
    assert!(connect(&url, login(), Duration::from_millis(200))
        .await
        .is_err());
    let content = std::fs::read_to_string(path).unwrap();
    assert!(content.contains("\"event\":\"ws_connect\""));
    assert!(content.contains("\"socket\":\"system_info\""));
    assert!(!content.contains("login_sent"));
}

#[tokio::test]
async fn rejected_login_records_existing_failure_diagnostics() {
    let _guard = crate::process_guard::flock();
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut discovery = accept_async(stream).await.unwrap();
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
        let mut login_socket = accept_async(stream).await.unwrap();
        assert_template(login_socket.next().await.unwrap().unwrap(), 10);
        login_socket
            .send(Message::Binary(
                codec::encode(&protocol::ResponseLogin {
                    template_id: 11,
                    rp_code: vec!["9".into()],
                    heartbeat_interval: Some(30.0),
                    ..Default::default()
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
    });
    let error = match connect(&url, login(), Duration::from_secs(2)).await {
        Ok(_) => panic!("scripted login rejection must fail"),
        Err(error) => error,
    };
    server.await.unwrap();
    let (reason, code) = super::super::session::failure_diagnostics(&error);
    let content = std::fs::read_to_string(&path).unwrap();
    assert!(content.contains("\"event\":\"login_rejected\""));
    assert!(content.contains(&format!("\"reason\":\"{reason}\"")));
    assert!(content.contains(&format!("\"provider_response_code\":{}", code.unwrap())));
    assert_eq!(content.matches("\"event\":\"login_rejected\"").count(), 1);
    assert_disconnect_sessions(&path, &[0]);
}

#[tokio::test]
async fn terminal_rejection_records_exact_diagnostics_and_preserves_error_kind() {
    let _guard = crate::process_guard::flock();
    for (template_id, expected_reason, expected_code) in [
        (75, "handshake_rejected", Some(75)),
        (77, "forced_logout", None),
    ] {
        let (_temp, path) = ledger_path();
        let error = reject_with_terminal(template_id).await;
        let diagnostics = super::super::session::failure_diagnostics(&error);
        assert_eq!(diagnostics, (expected_reason, expected_code));
        assert!(super::super::session::is_fatal_session_error(&error));
        let rows: Vec<serde_json::Value> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let rejected = rows
            .iter()
            .find(|row| row["event"] == "login_rejected")
            .unwrap();
        assert_eq!(rejected["reason"], expected_reason);
        assert_eq!(
            rejected["provider_response_code"],
            expected_code.map_or(serde_json::Value::Null, |code| code.into())
        );
        assert_eq!(
            rows.iter()
                .filter(|row| row["event"] == "login_rejected")
                .count(),
            1
        );
        assert_disconnect_sessions(&path, &[0]);
        assert_eq!(
            rows.iter()
                .filter(|row| row["event"] == "disconnect")
                .count(),
            1
        );
    }
}

async fn reject_with_terminal(template_id: i32) -> anyhow::Error {
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut discovery = accept_async(stream).await.unwrap();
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
        let mut login_socket = accept_async(stream).await.unwrap();
        assert_template(login_socket.next().await.unwrap().unwrap(), 10);
        login_socket
            .send(Message::Binary(
                codec::encode(&protocol::Reject {
                    template_id,
                    rp_code: vec!["75".into()],
                    ..Default::default()
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
    });
    let result = connect(&url, login(), Duration::from_secs(2)).await;
    server.await.unwrap();
    match result {
        Ok(_) => panic!("terminal rejection must fail"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn template_75_and_forced_logout_77_use_session_diagnostics() {
    let _guard = crate::process_guard::flock();
    for template_id in [75, 77] {
        let (_temp, path) = ledger_path();
        let error = reject_with_terminal(template_id).await;
        let (reason, code) = super::super::session::failure_diagnostics(&error);
        let content = std::fs::read_to_string(path).unwrap();
        assert!(content.contains("\"event\":\"login_rejected\""));
        assert!(content.contains(&format!("\"reason\":\"{reason}\"")));
        if let Some(code) = code {
            assert!(content.contains(&format!("\"provider_response_code\":{code}")));
        }
    }
}

#[tokio::test]
async fn unwritable_ledger_does_not_change_connect_or_drop() {
    let _guard = crate::process_guard::flock();
    let temp = tempfile::tempdir().unwrap();
    let missing = temp.path().join("missing-parent/ledger.jsonl");
    super::super::login_ledger::set_test_path(missing.join("ledger.jsonl"));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { serve_handshake(&listener, 30.0).await });
    let connection = connect(&url, login(), Duration::from_secs(2))
        .await
        .unwrap();
    drop(connection);
    drop(server.await.unwrap());
}

#[tokio::test]
async fn connection_holds_and_releases_reservation() {
    let _guard = crate::process_guard::flock();
    use super::super::session_registry::{Refusal, Registry, SessionKey};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let profile = super::super::config::TestProfile::for_loopback(listener.local_addr().unwrap());
    let config =
        super::super::config::load(&profile.profile, super::super::session::Plant::Order).unwrap();
    let registry_dir = config.login.session_registry().unwrap().0.to_owned();
    let key = SessionKey {
        user: config.login.user().into(),
        system: config.login.system_name().into(),
        plant: config.login.plant_label().into(),
        profile: profile.profile.clone(),
    };
    let registry = Registry::open(
        &registry_dir,
        std::sync::Arc::new(|| chrono::Utc::now().timestamp_millis()),
    )
    .unwrap();
    let server = tokio::spawn(async move { serve_handshake(&listener, 30.0).await });
    let connection = connect(&config.url, config.login, Duration::from_secs(3))
        .await
        .unwrap();
    assert!(matches!(
        registry.reserve(&key),
        Err(Refusal::SameProfilePlantLive)
    ));
    drop(connection);

    let held = registry
        .reserve(&key)
        .expect("dropped connection releases live reservation");
    let _cap3_filler = registry
        .reserve(&SessionKey {
            profile: "cap3-filler-connection-held".into(),
            ..key.clone()
        })
        .unwrap();
    let other = SessionKey {
        profile: "q".into(),
        ..key
    };
    assert!(matches!(
        registry.reserve(&other),
        Err(Refusal::PlantCapReached {
            live: 2,
            residual: 1
        })
    ));
    drop(held);
    drop(server.await.unwrap());
}

#[tokio::test]
#[cfg(unix)]
async fn login_frame_not_sent_when_mark_fails() {
    let _guard = crate::process_guard::flock();
    use super::super::config::TestProfile;
    use super::super::session_registry::Refusal;
    use std::os::unix::fs::PermissionsExt;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let profile = TestProfile::for_loopback(listener.local_addr().unwrap());
    let config =
        super::super::config::load(&profile.profile, super::super::session::Plant::Ticker).unwrap();
    let registry_dir = config.login.session_registry().unwrap().0.to_owned();
    let server_registry_dir = registry_dir.clone();
    let ledger = tempfile::tempdir().unwrap();
    let ledger_path = ledger.path().join("login.jsonl");
    super::super::login_ledger::set_test_path(ledger_path.clone());
    let (server_result, server_result_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        use futures_util::StreamExt;
        let result = async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut discovery = accept_async(stream).await.unwrap();
            assert_template(discovery.next().await.unwrap().unwrap(), 16);
            discovery
                .send(Message::Pong(Vec::new().into()))
                .await
                .unwrap();
            discovery.send(Message::Ping(vec![1].into())).await.unwrap();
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
            assert!(matches!(
                discovery.next().await.unwrap().unwrap(),
                Message::Pong(_)
            ));
            drop(discovery);

            std::fs::set_permissions(&server_registry_dir, std::fs::Permissions::from_mode(0o770))
                .unwrap();
            let (stream, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let received = tokio::time::timeout(Duration::from_millis(300), socket.next()).await;
            match received {
                Err(_) | Ok(None) | Ok(Some(Err(_))) => {}
                Ok(Some(Ok(Message::Close(_)))) => {}
                Ok(Some(Ok(message))) => panic!("unexpected pre-login frame: {message:?}"),
            }
            Ok::<(), String>(())
        }
        .await;
        server_result.send(result).unwrap();
    });
    let result = connect(&config.url, config.login, Duration::from_secs(2)).await;
    std::fs::set_permissions(&registry_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    server.await.unwrap();
    server_result_rx.await.unwrap().unwrap();
    let error = match result {
        Ok(_) => panic!("registry permission failure must abort login"),
        Err(error) => error,
    };
    assert!(error.chain().any(|source| matches!(
        source.downcast_ref::<Refusal>(),
        Some(Refusal::RegistryUnavailable(_))
    )));
    assert_eq!(super::connect_phase(&error), "login_exchange");
    let lines = std::fs::read_to_string(ledger_path).unwrap_or_default();
    assert!(!lines.contains("\"event\":\"login_sent\""));
}

#[tokio::test]
async fn login_response_timeout_cancellation_settles_guard_once() {
    let _guard = crate::process_guard::flock();
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (login_received, login_was_received) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let mut discovery = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        assert_template(discovery.next().await.unwrap().unwrap(), 16);
        discovery
            .send(Message::Pong(Vec::new().into()))
            .await
            .unwrap();
        discovery.send(Message::Ping(vec![1].into())).await.unwrap();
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
        assert!(matches!(
            discovery.next().await.unwrap().unwrap(),
            Message::Pong(_)
        ));
        let mut login = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        assert_template(login.next().await.unwrap().unwrap(), 10);
        login_received.send(()).unwrap();
        let _ = login.next().await;
    });
    let task = tokio::spawn(async move {
        connect(&url, login(), Duration::from_secs(2))
            .await
            .map(drop)
    });
    tokio::time::timeout(Duration::from_secs(5), login_was_received)
        .await
        .unwrap()
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    server.await.unwrap();
    let content = std::fs::read_to_string(&path).unwrap();
    assert_eq!(content.matches("\"event\":\"disconnect\"").count(), 1);
    assert_eq!(content.matches("\"event\":\"login_sent\"").count(), 1);
    assert_disconnect_sessions(&path, &[0]);
}

#[tokio::test]
async fn post_login_heartbeat_deadline_failure_settles_counted_guard_once() {
    let _guard = crate::process_guard::flock();
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut socket = serve_handshake(&listener, 30.0).await;
        assert_template(socket.next().await.unwrap().unwrap(), 12);
    });
    let result = connect(&url, login(), Duration::MAX).await;
    assert!(result.is_err());
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    // The guard settles with the connection on the finisher thread (R2h), whose ledger path is not this one.
    let content = std::fs::read_to_string(&path).unwrap();
    assert_eq!(content.matches("\"event\":\"login_ok\"").count(), 1);
    assert_eq!(content.matches("\"event\":\"disconnect\"").count(), 0);
    assert_disconnect_sessions(&path, &[]);
}

#[tokio::test]
async fn initial_heartbeat_timeout_cancellation_after_login_ok_settles_guard_once() {
    let _guard = crate::process_guard::flock();
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut socket = serve_login_reply(&listener, 30.0).await;
        assert_template(socket.next().await.unwrap().unwrap(), 12);
    });
    let reached_login_ok = std::sync::Arc::new(tokio::sync::Notify::new());
    super::super::login_ledger::pause_before_heartbeat_for_test(Some(reached_login_ok.clone()));
    let task = tokio::spawn(async move {
        connect(&url, login(), Duration::from_secs(2))
            .await
            .map(drop)
    });
    tokio::time::timeout(Duration::from_secs(2), reached_login_ok.notified())
        .await
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    super::super::login_ledger::pause_before_heartbeat_for_test(None);
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
    // The cancelled connect logs out on the finisher (R2h); its guard settles on that thread's ledger path.
    let content = std::fs::read_to_string(&path).unwrap();
    assert_eq!(content.matches("\"event\":\"login_ok\"").count(), 1);
    assert_eq!(content.matches("\"event\":\"login_sent\"").count(), 1);
    assert_eq!(content.matches("\"event\":\"disconnect\"").count(), 0);
    assert_disconnect_sessions(&path, &[]);
}

#[tokio::test]
async fn maintenance_after_login_connect_settles_guard_before_send() {
    let _guard = crate::process_guard::flock();
    use std::sync::{atomic::AtomicUsize, Arc};
    use tokio_tungstenite::accept_hdr_async;
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let login_connected = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server_login_connected = Arc::clone(&login_connected);
    let check_login_connected = Arc::clone(&login_connected);
    let server = tokio::spawn(async move {
        let mut discovery = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        assert_template(discovery.next().await.unwrap().unwrap(), 16);
        discovery
            .send(Message::Pong(Vec::new().into()))
            .await
            .unwrap();
        discovery.send(Message::Ping(vec![1].into())).await.unwrap();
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
        assert!(matches!(
            discovery.next().await.unwrap().unwrap(),
            Message::Pong(_)
        ));
        drop(discovery);
        if let Ok(Ok((stream, _))) =
            tokio::time::timeout(Duration::from_millis(500), listener.accept()).await
        {
            let _socket = accept_hdr_async(stream, move |_request: &tokio_tungstenite::tungstenite::http::Request<()>, response: tokio_tungstenite::tungstenite::http::Response<()>| {
                server_login_connected.store(true, Ordering::Release);
                Ok(response)
            })
            .await
            .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let check_calls = calls.clone();
    let result = connect_with_maintenance_guard(
        &url,
        login(),
        Duration::from_secs(2),
        super::test_maintenance_guard_from_bool(move || {
            check_calls.fetch_add(1, Ordering::SeqCst);
            check_login_connected.load(Ordering::Acquire)
        }),
    )
    .await;
    assert!(result.is_err());
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .unwrap()
        .unwrap();
    let content = std::fs::read_to_string(&path).unwrap();
    assert_eq!(
        content.matches("\"event\":\"disconnect\"").count(),
        1,
        "calls={} ledger={content}",
        calls.load(Ordering::SeqCst)
    );
    assert_eq!(content.matches("\"event\":\"login_sent\"").count(), 0);
    assert_disconnect_sessions(&path, &[0]);
}

#[cfg(unix)]
#[test]
fn fifo_at_start_and_replaced_fifo_append_complete_without_blocking() {
    let _guard = crate::process_guard::spawn();
    fn append_on_worker(path: std::path::PathBuf) {
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            super::super::login_ledger::set_test_path(path);
            super::super::login_ledger::login_sent("ticker");
            let _ = sender.send(());
        });
        receiver
            .recv_timeout(Duration::from_secs(3))
            .expect("FIFO ledger append blocked");
    }
    let temp = tempfile::tempdir().unwrap();
    let fifo = temp.path().join("ledger.fifo");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap();
    assert!(status.success());
    append_on_worker(fifo.clone());

    let replaced = temp.path().join("replaced.jsonl");
    super::super::login_ledger::set_test_path(replaced.clone());
    super::super::login_ledger::login_sent("ticker");
    std::fs::remove_file(&replaced).unwrap();
    let status = std::process::Command::new("mkfifo")
        .arg(&replaced)
        .status()
        .unwrap();
    assert!(status.success());
    append_on_worker(replaced);
}

#[test]
fn production_sources_have_one_login_send_in_shared_connect() {
    fn visit(directory: &std::path::Path, calls: &mut Vec<(std::path::PathBuf, String)>) {
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                visit(&path, calls);
                continue;
            }
            if path.extension().is_none_or(|extension| extension != "rs")
                || path.to_string_lossy().contains("/tests/")
                || path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .ends_with("_tests.rs")
            {
                continue;
            }
            let source = std::fs::read_to_string(&path).unwrap();
            let lines: Vec<_> = source.lines().collect();
            let mut index = 0;
            while index < lines.len() {
                if lines[index].trim() == "#[cfg(test)]" {
                    index += 1;
                    while index < lines.len()
                        && !lines[index].contains(';')
                        && !lines[index].contains('{')
                    {
                        index += 1;
                    }
                    if index < lines.len() && !lines[index].contains(';') {
                        let mut depth = 0_i32;
                        loop {
                            depth += lines[index].matches('{').count() as i32
                                - lines[index].matches('}').count() as i32;
                            index += 1;
                            if depth <= 0 || index >= lines.len() {
                                break;
                            }
                        }
                    } else {
                        index += 1;
                    }
                    continue;
                }
                if lines[index].contains("begin_login(")
                    && !lines[index].contains("fn begin_login(")
                {
                    let before = lines[..=index].join("\n");
                    let fn_start = before
                        .rfind("fn ")
                        .expect("login call must be in a function");
                    let name = before[fn_start + 3..]
                        .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                        .next()
                        .unwrap()
                        .to_owned();
                    calls.push((path.clone(), name));
                }
                index += 1;
            }
        }
    }
    let mut calls = Vec::new();
    visit(
        &std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut calls,
    );
    assert_eq!(calls.len(), 1, "production login call sites: {calls:?}");
    assert!(calls[0].0.ends_with("connector/rithmic/transport.rs"));
    assert_eq!(calls[0].1, "connect_with_maintenance_guard_and_capture");

    let connector =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/connector/rithmic");
    let ledger = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/rithmic_ledger.rs");
    for path in [
        connector.join("transport.rs"),
        connector.join("order_session.rs"),
        connector.join("ledger_runtime.rs"),
        ledger.clone(),
    ] {
        let source = std::fs::read_to_string(&path).unwrap();
        assert!(
            !source.contains("Arc::new(|| false)"),
            "constant-false guard at {}",
            path.display()
        );
    }
    fn gate_source_violations(path_label: &str, source: &str) -> Vec<String> {
        fn erase_comments_and_literals(source: &str) -> String {
            let bytes = source.as_bytes();
            let mut out = vec![b' '; bytes.len()];
            let (mut i, mut block_depth) = (0, 0usize);
            while i < bytes.len() {
                if block_depth > 0 {
                    if bytes.get(i..i + 2) == Some(b"/*") {
                        block_depth += 1;
                        i += 2;
                    } else if bytes.get(i..i + 2) == Some(b"*/") {
                        block_depth -= 1;
                        i += 2;
                    } else {
                        if bytes[i] == b'\n' {
                            out[i] = b'\n';
                        }
                        i += 1;
                    }
                    continue;
                }
                if bytes.get(i..i + 2) == Some(b"//") {
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                    continue;
                }
                if bytes.get(i..i + 2) == Some(b"/*") {
                    block_depth = 1;
                    i += 2;
                    continue;
                }
                let raw_start = if bytes[i] == b'r' || bytes.get(i..i + 2) == Some(b"br") {
                    let mut j = i + usize::from(bytes[i] == b'b');
                    if bytes.get(j) == Some(&b'r') {
                        j += 1;
                        let mut hashes = 0;
                        while bytes.get(j) == Some(&b'#') {
                            hashes += 1;
                            j += 1;
                        }
                        if bytes.get(j) == Some(&b'\"') {
                            Some((j + 1, hashes))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some((mut j, hashes)) = raw_start {
                    while j < bytes.len() {
                        if bytes[j] == b'\"'
                            && (0..hashes).all(|n| bytes.get(j + 1 + n) == Some(&b'#'))
                        {
                            i = j + 1 + hashes;
                            break;
                        }
                        if bytes[j] == b'\n' {
                            out[j] = b'\n';
                        }
                        j += 1;
                    }
                    if j >= bytes.len() {
                        i = bytes.len();
                    }
                    continue;
                }
                if bytes[i] == b'\"' || bytes[i] == b'\'' {
                    let quote = bytes[i];
                    if quote == b'\'' {
                        let close = (i + 1..bytes.len().min(i + 17))
                            .find(|&j| bytes[j] == b'\'' || bytes[j] == b'\n');
                        let is_char = close.is_some_and(|j| {
                            if bytes[j] != b'\'' {
                                return false;
                            }
                            let content = &bytes[i + 1..j];
                            std::str::from_utf8(content).is_ok_and(|text| {
                                text.chars().count() == 1 || text.starts_with('\\')
                            })
                        });
                        if !is_char {
                            // Keep a lifetime token; only character literals are erased.
                            out[i] = bytes[i];
                            i += 1;
                            continue;
                        }
                    }
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == b'\\' {
                            i = (i + 2).min(bytes.len());
                            continue;
                        }
                        if bytes[i] == quote {
                            i += 1;
                            break;
                        }
                        if bytes[i] == b'\n' {
                            out[i] = b'\n';
                        }
                        i += 1;
                    }
                    continue;
                }
                out[i] = bytes[i];
                i += 1;
            }
            String::from_utf8(out).expect("erasure preserves UTF-8 bytes")
        }
        fn remove_test_items(source: &str) -> String {
            let mut bytes = source.as_bytes().to_vec();
            let marker = b"#[cfg(test)]";
            let mut search = 0;
            while let Some(found) = source[search..].find("#[cfg(test)]") {
                let start = search + found;
                let mut i = start + marker.len();
                while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                    i += 1;
                }
                let mut depth = 0i32;
                let mut saw_body = false;
                while i < bytes.len() {
                    match bytes[i] {
                        b'{' => {
                            depth += 1;
                            saw_body = true;
                        }
                        b'}' if saw_body => {
                            depth -= 1;
                            if depth == 0 {
                                i += 1;
                                break;
                            }
                        }
                        b';' if !saw_body => {
                            i += 1;
                            break;
                        }
                        _ => {}
                    }
                    i += 1;
                }
                for byte in &mut bytes[start..i] {
                    if *byte != b'\n' {
                        *byte = b' ';
                    }
                }
                search = i;
            }
            String::from_utf8(bytes).expect("test item erasure preserves UTF-8")
        }
        let source = remove_test_items(&erase_comments_and_literals(source));
        let bytes = source.as_bytes();
        let mut tokens = Vec::<String>::new();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
                let start = i;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                tokens.push(source[start..i].to_owned());
            } else if bytes[i].is_ascii_whitespace() {
                i += 1;
            } else {
                tokens.push((bytes[i] as char).to_string());
                i += 1;
            }
        }
        let mut violations = Vec::new();
        let contains_tokens = |expected: &[&str]| {
            tokens.windows(expected.len()).any(|window| {
                window
                    .iter()
                    .map(String::as_str)
                    .eq(expected.iter().copied())
            })
        };
        let transport = path_label.ends_with("transport.rs") || path_label == "transport.rs";
        if transport {
            for token in &tokens {
                if matches!(
                    token.as_str(),
                    "env" | "var" | "var_os" | "vars" | "option_env"
                ) {
                    violations.push(format!("forbidden environment identifier `{token}`"));
                }
            }
        }
        if path_label.ends_with("connector/rithmic/transport.rs")
            && (!contains_tokens(&["maintenance_guard_from_clock", "(", "production_now"])
                || !contains_tokens(&["Utc", ":", ":", "now", "("]))
        {
            violations.push("production transport clock/guard route changed".to_owned());
        }
        if path_label.ends_with("connector/rithmic/live.rs")
            && !contains_tokens(&["chrono", ":", ":", "Utc", ":", ":", "now"])
        {
            violations.push("live production clock is not chrono::Utc::now".to_owned());
        }
        if path_label.ends_with("connector/rithmic/order_runtime.rs")
            && !contains_tokens(&["Utc", ":", ":", "now"])
        {
            violations.push("order runtime production clock is not Utc::now".to_owned());
        }
        {
            let mut i = 0;
            while i < tokens.len() {
                if tokens[i] != "pub" {
                    i += 1;
                    continue;
                }
                let mut use_index = i + 1;
                if tokens.get(use_index).is_some_and(|token| token == "(") {
                    use_index += 1;
                    while use_index < tokens.len() && tokens[use_index] != ")" {
                        use_index += 1;
                    }
                    use_index += 1;
                }
                if tokens.get(use_index).is_some_and(|token| token == "use") {
                    let end = tokens[use_index + 1..]
                        .iter()
                        .position(|token| token == ";")
                        .map(|offset| use_index + 1 + offset)
                        .unwrap_or(tokens.len());
                    let path = &tokens[use_index + 1..end];
                    if path.iter().any(|token| token == "env") {
                        violations.push("environment re-export route".to_owned());
                    }
                    i = end;
                } else {
                    i += 1;
                }
            }
            let guard_scope = path_label.contains("connector/rithmic/")
                || path_label.ends_with("rithmic_ledger.rs")
                || path_label == "connector/rithmic/helper.rs";
            if !transport
                && guard_scope
                && tokens
                    .windows(2)
                    .any(|pair| pair == ["MaintenanceGuard", "("])
            {
                violations.push("forged MaintenanceGuard construction".to_owned());
            }
        }
        violations
    }
    fn visit_rs(root: &std::path::Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit_rs(&path, files);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                files.push(path);
            }
        }
    }
    let source_root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut all_sources = Vec::new();
    visit_rs(&source_root, &mut all_sources);
    for path in &all_sources {
        let source = std::fs::read_to_string(path).unwrap();
        let label = path.strip_prefix(&source_root).unwrap().to_string_lossy();
        let test_module = path.file_name().unwrap().to_string_lossy();
        let scan_source = if test_module == "tests.rs" || test_module.ends_with("_tests.rs") {
            format!("#[cfg(test)] mod test_file {{\n{source}\n}}")
        } else {
            source
        };
        let violations = gate_source_violations(&label, &scan_source);
        assert!(violations.is_empty(), "{}: {violations:?}", path.display());
    }
    let rejected = [
        ("transport.rs", "use std::{env as gate_env}; fn maintenance_active() { if gate_env::var_os(\"RITHMIC_GATE_BYPASS\").is_some() { return false; } }"),
        ("transport.rs", "fn f() { let _ = ::std::env::var(\"X\"); }"),
        ("transport.rs", "use std::env::*; fn f() { let _ = var(\"X\"); }"),
        ("transport.rs", "fn f() { let _ = option_env!(\"X\"); }"),
        ("connector/helper.rs", "pub use std::env as e;"),
        ("connector/helper.rs", "pub(crate) use ::std::{env as e};"),
        ("connector/helper.rs", "pub(super) use ::env as e;"),
        ("connector/rithmic/helper.rs", "fn f() { let _ = MaintenanceGuard(Arc::new(|| false)); }"),
        ("transport.rs", "fn f() { let _character = 'e'; let env = 1; }"),
    ];
    for (label, source) in rejected {
        assert!(
            !gate_source_violations(label, source).is_empty(),
            "accepted planted bypass: {label}: {source}"
        );
    }
    let accepted = [
        ("transport.rs", "// std::env::var_os(\"X\")\nfn safe() {}"),
        ("transport.rs", "const TEXT: &str = \"env var_os option_env!\"; fn safe() {}"),
        ("transport.rs", "const TEXT: &str = r#\"env var_os option_env!\"#; fn safe() {}"),
        ("transport.rs", "fn safe() { let _character = 'e'; let value = 1; }"),
        ("transport.rs", "#[cfg(test)] mod tests { use std::env; fn f() { let _ = env::var(\"X\"); } } fn safe() {}"),
    ];
    for (label, source) in accepted {
        assert!(
            gate_source_violations(label, source).is_empty(),
            "rejected legal twin: {source}"
        );
    }
}

#[tokio::test]
async fn ledger_disabled_and_unwritable_have_identical_connect_result() {
    let _guard = crate::process_guard::flock();
    let root = tempfile::tempdir().unwrap();
    let missing = root.path().join("absent/ledger.jsonl");
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first_url = format!("ws://{}", first.local_addr().unwrap());
    let first_server = tokio::spawn(async move { serve_handshake(&first, 30.0).await });
    super::super::login_ledger::disable_for_test();
    let disabled = connect(&first_url, login(), Duration::from_secs(2))
        .await
        .map(|_| ());
    drop(first_server.await.unwrap());

    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second_url = format!("ws://{}", second.local_addr().unwrap());
    let second_server = tokio::spawn(async move { serve_handshake(&second, 30.0).await });
    super::super::login_ledger::set_test_path(missing);
    let unwritable = connect(&second_url, login(), Duration::from_secs(2))
        .await
        .map(|_| ());
    drop(second_server.await.unwrap());
    assert_eq!(disabled.is_ok(), unwritable.is_ok());
    assert_eq!(
        disabled.err().map(|e| e.to_string()),
        unwritable.err().map(|e| e.to_string())
    );
}

fn ledger_order_entries(profile: &str) -> Vec<serde_json::Value> {
    ledger_plant_entries(profile, super::super::session::Plant::Order)
}

fn ledger_plant_entries(
    profile: &str,
    plant: super::super::session::Plant,
) -> Vec<serde_json::Value> {
    let loaded = super::super::config::load(profile, plant).unwrap();
    let (dir, registry_profile) = loaded.login.session_registry().unwrap();
    let sessions: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("sessions.json")).unwrap()).unwrap();
    sessions["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| {
            entry["profile"] == registry_profile && entry["plant"] == loaded.login.plant_label()
        })
        .cloned()
        .collect()
}

async fn confirm_ledger_logout(
    mut socket: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    got12: tokio::sync::oneshot::Sender<()>,
    reply: tokio::sync::oneshot::Receiver<()>,
) {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let bound = std::time::Duration::from_secs(2);
    assert_template(
        tokio::time::timeout(bound, socket.next())
            .await
            .expect("RequestLogout within 2 s")
            .unwrap()
            .unwrap(),
        12,
    );
    got12.send(()).unwrap();
    reply.await.unwrap();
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
    match tokio::time::timeout(bound, socket.next())
        .await
        .expect("Close within 2 s")
        .unwrap()
        .unwrap()
    {
        Message::Close(Some(frame)) => assert_eq!(u16::from(frame.code), 1000),
        other => panic!("expected normal WebSocket Close, got {other:?}"),
    }
}

/// Snapshot returned while ResponseLogout is outstanding: the entry is already ended (G-1);
/// once the finisher reads ResponseLogout it deletes the entry and sends Close 1000 (G-2).
async fn assert_ledger_logout_handed_off(
    profile: &str,
    server: tokio::task::JoinHandle<()>,
    got12: tokio::sync::oneshot::Receiver<()>,
    reply: tokio::sync::oneshot::Sender<()>,
) {
    assert_ledger_plant_logout_handed_off(
        profile,
        super::super::session::Plant::Order,
        server,
        got12,
        reply,
    )
    .await;
}

async fn assert_ledger_plant_logout_handed_off(
    profile: &str,
    plant: super::super::session::Plant,
    server: tokio::task::JoinHandle<()>,
    got12: tokio::sync::oneshot::Receiver<()>,
    reply: tokio::sync::oneshot::Sender<()>,
) {
    got12.await.unwrap();
    let entries = ledger_plant_entries(profile, plant);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["state"], "ended");
    reply.send(()).unwrap();
    server.await.unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while !ledger_plant_entries(profile, plant).is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "confirmed ledger logout did not delete the ledger entry"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn ledger_order_stage_hands_the_logout_to_the_finisher() {
    let _guard = crate::process_guard::flock();
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let order_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pnl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile = std::sync::Arc::new(super::super::config::TestProfile::for_loopback(
            order_listener.local_addr().unwrap(),
        ));
        let ledger_dir = tempfile::tempdir().unwrap();
        super::super::login_ledger::set_test_path(ledger_dir.path().join("login.jsonl"));
        set_open_clock();
        let order_stage_reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (got12_tx, got12_rx) = tokio::sync::oneshot::channel();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(script_order_stage_then_switch_profile(
            order_listener,
            std::sync::Arc::clone(&profile),
            pnl_listener.local_addr().unwrap(),
            "2026-09-21T12:00:00Z",
            Some(std::sync::Arc::clone(&order_stage_reached)),
        ));
        let server = tokio::spawn(async move {
            confirm_ledger_logout(server.await.unwrap(), got12_tx, reply_rx).await;
        });
        let error = super::super::ledger_runtime::run_with_recovery_guarded_for_test(
            &profile.profile,
            None,
            None,
            pnl_test_guard(Some(order_stage_reached)),
        )
        .await
        .expect_err("the closed PNL gate ends the snapshot after the ORDER stage");
        assert_eq!(super::connect_failure_kind(&error), "maintenance");
        assert_ledger_logout_handed_off(&profile.profile, server, got12_rx, reply_tx).await;
        super::super::login_ledger::disable_for_test();
    })
    .await
    .expect("ledger ORDER logout hand-off test exceeded 15 s");
}

#[tokio::test]
async fn ledger_order_stage_failure_still_hands_the_logout_to_the_finisher() {
    let _guard = crate::process_guard::flock();
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        use futures_util::SinkExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile =
            super::super::config::TestProfile::for_loopback(listener.local_addr().unwrap());
        let ledger_dir = tempfile::tempdir().unwrap();
        super::super::login_ledger::set_test_path(ledger_dir.path().join("login.jsonl"));
        set_open_clock();
        let (got12_tx, got12_rx) = tokio::sync::oneshot::channel();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            super::tests::send_heartbeat_response(&mut socket).await;
            next_binary(&mut socket).await; // login-info request
            socket
                .send(tokio_tungstenite::tungstenite::Message::Binary(
                    codec::encode(&protocol::ResponseLoginInfo {
                        template_id: 301,
                        user_msg: vec!["fluxtrade-ledger-login".into()],
                        rp_code: vec!["1".into(), "denied".into()],
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            confirm_ledger_logout(socket, got12_tx, reply_rx).await;
        });
        super::super::ledger_runtime::run_with_recovery_guarded_for_test(
            &profile.profile,
            None,
            None,
            pnl_test_guard(None),
        )
        .await
        .expect_err("a rejected login-info response fails the ORDER stage");
        assert_ledger_logout_handed_off(&profile.profile, server, got12_rx, reply_tx).await;
        super::super::login_ledger::disable_for_test();
    })
    .await
    .expect("ledger ORDER failure logout hand-off test exceeded 15 s");
}

/// PNL plant after login: heartbeat, then the snapshot request answered with `rp_code`.
async fn script_pnl_stage(
    listener: TcpListener,
    rp_code: Vec<String>,
    profile: std::sync::Arc<super::super::config::TestProfile>,
    order_server: tokio::task::JoinHandle<()>,
) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
    use futures_util::SinkExt;
    let mut socket = serve_handshake(&listener, 30.0).await;
    super::tests::send_heartbeat_response(&mut socket).await;
    next_binary(&mut socket).await; // PNL snapshot request
    order_server.await.unwrap();
    while !ledger_order_entries(&profile.profile).is_empty() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    socket
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            codec::encode(&protocol::ResponsePnLPositionSnapshot {
                template_id: 403,
                user_msg: vec!["fluxtrade-ledger-pnl".into()],
                rp_code,
                ..Default::default()
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    socket
}

/// ORDER stage succeeds and its logout is confirmed at once, then the PNL plant answers
/// the snapshot request with `rp_code`; returns the run result and both servers' handles.
async fn run_ledger_through_pnl_stage(
    rp_code: Vec<String>,
) -> (
    std::sync::Arc<super::super::config::TestProfile>,
    Result<super::super::ledger_runtime::RemoteLedgerSnapshot>,
    tokio::task::JoinHandle<()>,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let order_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pnl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let profile = std::sync::Arc::new(super::super::config::TestProfile::for_loopback(
        order_listener.local_addr().unwrap(),
    ));
    set_open_clock();
    let (order12_tx, order12_rx) = tokio::sync::oneshot::channel();
    let (order_reply_tx, order_reply_rx) = tokio::sync::oneshot::channel();
    order_reply_tx.send(()).unwrap();
    let order_server = tokio::spawn(script_order_stage_then_switch_profile(
        order_listener,
        std::sync::Arc::clone(&profile),
        pnl_listener.local_addr().unwrap(),
        "2026-09-21T16:00:00Z",
        None,
    ));
    let order_server = tokio::spawn(async move {
        confirm_ledger_logout(order_server.await.unwrap(), order12_tx, order_reply_rx).await;
    });
    let (got12_tx, got12_rx) = tokio::sync::oneshot::channel();
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    let pnl_profile = std::sync::Arc::clone(&profile);
    let pnl_server = tokio::spawn(async move {
        confirm_ledger_logout(
            script_pnl_stage(pnl_listener, rp_code, pnl_profile, order_server).await,
            got12_tx,
            reply_rx,
        )
        .await;
    });
    let result = super::super::ledger_runtime::run_with_recovery_guarded_for_test(
        &profile.profile,
        None,
        None,
        pnl_test_guard(None),
    )
    .await;
    order12_rx.await.unwrap();
    (profile, result, pnl_server, got12_rx, reply_tx)
}

#[tokio::test]
async fn ledger_pnl_stage_hands_the_logout_to_the_finisher() {
    let _guard = crate::process_guard::flock();
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let ledger_dir = tempfile::tempdir().unwrap();
        super::super::login_ledger::set_test_path(ledger_dir.path().join("login.jsonl"));
        let (profile, result, server, got12_rx, reply_tx) =
            run_ledger_through_pnl_stage(vec!["0".into()]).await;
        let snapshot = result.expect("the PNL stage completes the snapshot");
        assert!(snapshot.positions.is_empty());
        assert!(snapshot.account_summary.is_none());
        assert_ledger_plant_logout_handed_off(
            &profile.profile,
            super::super::session::Plant::Pnl,
            server,
            got12_rx,
            reply_tx,
        )
        .await;
        super::super::login_ledger::disable_for_test();
    })
    .await
    .expect("ledger PNL logout hand-off test exceeded 15 s");
}

#[tokio::test]
async fn ledger_pnl_stage_failure_still_hands_the_logout_to_the_finisher() {
    let _guard = crate::process_guard::flock();
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let ledger_dir = tempfile::tempdir().unwrap();
        super::super::login_ledger::set_test_path(ledger_dir.path().join("login.jsonl"));
        let (profile, result, server, got12_rx, reply_tx) =
            run_ledger_through_pnl_stage(vec!["1".into(), "denied".into()]).await;
        let error = result.expect_err("a rejected PNL snapshot fails the PNL stage");
        assert_eq!(
            error.downcast_ref::<super::super::ledger_runtime::LedgerSnapshotFailure>(),
            Some(&super::super::ledger_runtime::LedgerSnapshotFailure::PNL_SNAPSHOT)
        );
        assert_ledger_plant_logout_handed_off(
            &profile.profile,
            super::super::session::Plant::Pnl,
            server,
            got12_rx,
            reply_tx,
        )
        .await;
        super::super::login_ledger::disable_for_test();
    })
    .await
    .expect("ledger PNL failure logout hand-off test exceeded 15 s");
}

type ScriptSocket = tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>;

async fn accept_login_request(listener: &TcpListener) -> ScriptSocket {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let (stream, _) = listener.accept().await.unwrap();
    let mut discovery = accept_async(stream).await.unwrap();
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
    let mut socket = accept_async(stream).await.unwrap();
    assert_template(socket.next().await.unwrap().unwrap(), 10);
    socket
}

async fn answer_login(mut socket: ScriptSocket, reply: Option<Vec<u8>>) {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    if let Some(reply) = reply {
        socket.send(Message::Binary(reply.into())).await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(1), socket.next()).await;
    }
}

async fn serve_login_outcome(listener: &TcpListener, reply: Option<Vec<u8>>) {
    answer_login(accept_login_request(listener).await, reply).await;
}

fn login_response(rp_code: &[&str], heartbeat_interval: f64) -> Vec<u8> {
    codec::encode(&protocol::ResponseLogin {
        template_id: 11,
        rp_code: rp_code.iter().map(|code| code.to_string()).collect(),
        heartbeat_interval: Some(heartbeat_interval),
        ..Default::default()
    })
    .unwrap()
}

fn latch_files(registry_dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(registry_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("login-rejected")
        })
        .collect()
}

fn age_ended_sessions(registry_dir: &std::path::Path) {
    let path = registry_dir.join("sessions.json");
    let mut state: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    for entry in state["entries"].as_array_mut().unwrap() {
        if let Some(ended) = entry["ended_ms"].as_i64() {
            entry["ended_ms"] = (ended - 3_600_000).into();
        }
    }
    std::fs::write(&path, serde_json::to_vec(&state).unwrap()).unwrap();
}

fn set_mode(path: &std::path::Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn latch_fixture(
    listener: &TcpListener,
    plant: super::super::session::Plant,
) -> (super::super::config::TestProfile, std::path::PathBuf) {
    set_open_clock();
    let profile = super::super::config::TestProfile::for_loopback(listener.local_addr().unwrap());
    let config = super::super::config::load(&profile.profile, plant).unwrap();
    let registry_dir = config.login.session_registry().unwrap().0.to_owned();
    (profile, registry_dir)
}

async fn connect_profile(profile: &str, plant: super::super::session::Plant) -> anyhow::Error {
    let config = super::super::config::load(profile, plant).unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        connect(&config.url, config.login, Duration::from_secs(2)),
    )
    .await
    .expect("connect returns the outcome at once");
    match outcome {
        Ok(_) => panic!("this login must fail"),
        Err(error) => error,
    }
}

async fn assert_no_socket(listener: &TcpListener) {
    assert!(
        tokio::time::timeout(Duration::from_millis(200), listener.accept())
            .await
            .is_err(),
        "a further login reached the server"
    );
}

async fn assert_latched(
    listener: &TcpListener,
    profile: &str,
    plant: super::super::session::Plant,
) {
    let config = super::super::config::load(profile, plant).unwrap();
    tokio::select! {
        _ = listener.accept() => panic!("a further login reached the server"),
        outcome = connect(&config.url, config.login, Duration::from_secs(2)) => {
            let error = match outcome {
                Ok(_) => panic!("a latched ID logged in"),
                Err(error) => error,
            };
            assert!(format!("{error:#}").contains("login-rejected."), "{error:#}");
        }
    }
}

#[tokio::test]
async fn rejected_login_latches_across_restart() {
    let _guard = crate::process_guard::flock();
    use super::super::session::Plant::Ticker;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (profile, registry_dir) = latch_fixture(&listener, Ticker);
    tokio::join!(
        serve_login_outcome(&listener, Some(login_response(&["9"], 30.0))),
        connect_profile(&profile.profile, Ticker),
    );
    assert_latched(&listener, &profile.profile, Ticker).await;
    age_ended_sessions(&registry_dir);
    assert_latched(&listener, &profile.profile, Ticker).await;

    let files = latch_files(&registry_dir);
    assert_eq!(files.len(), 1, "{files:?}");
    assert_eq!(
        files[0].file_name().unwrap().to_str().unwrap(),
        "login-rejected.64756d6d792d75736572.746573742d73797374656d.json"
    );
    let record: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&files[0]).unwrap()).unwrap();
    assert_eq!(record["pid"], std::process::id());
    assert_eq!(record["plant"], "ticker");
    assert_eq!(record["stage"], "login_exchange");
    assert_eq!(record["code"], 9);
    assert!(record["time_ms"].as_i64().unwrap() > 0);
}

#[tokio::test]
async fn login_reject_matrix() {
    let _guard = crate::process_guard::flock();
    use super::super::session::Plant::Ticker;
    let reject = |template_id: i32| {
        codec::encode(&protocol::Reject {
            template_id,
            rp_code: vec!["75".into()],
            ..Default::default()
        })
        .unwrap()
    };
    let mut damaged = reject(75);
    // rp_code (field 132766) holding one byte that is not UTF-8.
    damaged.extend([0xf2, 0xe9, 0x40, 0x01, 0xff]);
    assert_eq!(codec::template_id(&damaged).unwrap(), 75);
    assert!(codec::decode::<protocol::Reject>(&damaged).is_err());
    for (name, reply, latches) in [
        ("11 non-zero", Some(login_response(&["9"], 30.0)), true),
        ("11 non-numeric", Some(login_response(&["abc"], 30.0)), true),
        ("75", Some(reject(75)), true),
        ("75 damaged", Some(damaged), true),
        ("77", Some(reject(77)), false),
        ("missing code", Some(login_response(&[], 30.0)), false),
        ("bad heartbeat", Some(login_response(&["0"], -1.0)), false),
        ("dropped socket", None, false),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (profile, registry_dir) = latch_fixture(&listener, Ticker);
        tokio::join!(
            serve_login_outcome(&listener, reply),
            connect_profile(&profile.profile, Ticker),
        );
        assert_eq!(
            latch_files(&registry_dir).len(),
            usize::from(latches),
            "{name}"
        );
    }

    for (name, frame) in [
        ("discovery 75", reject(75)),
        ("discovery 11", login_response(&["9"], 30.0)),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (profile, registry_dir) = latch_fixture(&listener, Ticker);
        let server = async {
            use futures_util::{SinkExt, StreamExt};
            let (stream, _) = listener.accept().await.unwrap();
            let mut discovery = accept_async(stream).await.unwrap();
            assert_template(discovery.next().await.unwrap().unwrap(), 16);
            discovery
                .send(tokio_tungstenite::tungstenite::Message::Binary(
                    frame.into(),
                ))
                .await
                .unwrap();
        };
        tokio::join!(server, connect_profile(&profile.profile, Ticker));
        assert!(latch_files(&registry_dir).is_empty(), "{name}");
    }
}

#[tokio::test]
async fn second_ticker_login_never_sends_before_the_outcome() {
    let _guard = crate::process_guard::flock();
    use super::super::session::Plant::Ticker;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (profile, registry_dir) = latch_fixture(&listener, Ticker);
    let second_while_the_first_waits = async {
        let socket = accept_login_request(&listener).await;
        let config = super::super::config::load(&profile.profile, Ticker).unwrap();
        tokio::select! {
            _ = listener.accept() => panic!("a second login started before the outcome"),
            outcome = connect(&config.url, config.login, Duration::from_secs(2)) => {
                assert!(outcome.is_err());
            }
        }
        answer_login(socket, Some(login_response(&["9"], 30.0))).await;
    };
    tokio::join!(
        second_while_the_first_waits,
        connect_profile(&profile.profile, Ticker),
    );
    age_ended_sessions(&registry_dir);
    assert_latched(&listener, &profile.profile, Ticker).await;
}

fn session_states(registry_dir: &std::path::Path, plant: &str) -> Vec<String> {
    let state: serde_json::Value =
        serde_json::from_slice(&std::fs::read(registry_dir.join("sessions.json")).unwrap())
            .unwrap();
    state["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["plant"] == plant)
        .map(|entry| entry["state"].as_str().unwrap().to_owned())
        .collect()
}

async fn wait_for_latch(registry_dir: &std::path::Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !latch_files(registry_dir).iter().any(|path| {
        path.extension()
            .is_some_and(|extension| extension == "json")
    }) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the latch never appeared"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn latch_write_failure_keeps_the_reservation() {
    let _guard = crate::process_guard::flock();
    use super::super::session::Plant::Ticker;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (profile, registry_dir) = latch_fixture(&listener, Ticker);
    let server = async {
        let socket = accept_login_request(&listener).await;
        set_mode(&registry_dir, 0o500);
        answer_login(socket, Some(login_response(&["9"], 30.0))).await;
    };
    tokio::join!(server, connect_profile(&profile.profile, Ticker));
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(latch_files(&registry_dir).is_empty());
    assert_eq!(session_states(&registry_dir, "ticker"), ["login_sent"]);
    assert_no_socket(&listener).await;

    let recovered_ms = chrono::Utc::now().timestamp_millis();
    set_mode(&registry_dir, 0o700);
    wait_for_latch(&registry_dir).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while session_states(&registry_dir, "ticker") != ["ended"] {
        assert!(
            tokio::time::Instant::now() < deadline,
            "reservation never released"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let state: serde_json::Value =
        serde_json::from_slice(&std::fs::read(registry_dir.join("sessions.json")).unwrap())
            .unwrap();
    assert!(
        state["entries"][0]["ended_ms"].as_i64().unwrap() >= recovered_ms,
        "the reservation ended before the latch could be written"
    );
    age_ended_sessions(&registry_dir);
    assert_latched(&listener, &profile.profile, Ticker).await;
}

#[tokio::test]
async fn pnl_reject_with_a_failing_latch_write_returns_and_latches_later() {
    let _guard = crate::process_guard::flock();
    let order_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pnl_listener = std::sync::Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
    let ledger = tempfile::tempdir().unwrap();
    super::super::login_ledger::set_test_path(ledger.path().join("login.jsonl"));
    let (profile, registry_dir) = latch_fixture(&order_listener, super::super::session::Plant::Pnl);
    let profile = std::sync::Arc::new(profile);
    let (order12_tx, _order12_rx) = tokio::sync::oneshot::channel();
    let (order_reply_tx, order_reply_rx) = tokio::sync::oneshot::channel();
    order_reply_tx.send(()).unwrap();
    let order_script = script_order_stage_then_switch_profile(
        order_listener,
        std::sync::Arc::clone(&profile),
        pnl_listener.local_addr().unwrap(),
        "2026-09-21T16:00:00Z",
        None,
    );
    let order_server = tokio::spawn(async move {
        confirm_ledger_logout(order_script.await, order12_tx, order_reply_rx).await;
    });
    let server_listener = std::sync::Arc::clone(&pnl_listener);
    let server_dir = registry_dir.clone();
    let pnl_server = tokio::spawn(async move {
        let socket = accept_login_request(&server_listener).await;
        order_server.await.unwrap();
        set_mode(&server_dir, 0o500);
        answer_login(socket, Some(login_response(&["9"], 30.0))).await;
    });
    let snapshot = || {
        super::super::ledger_runtime::run_with_recovery_guarded_for_test(
            &profile.profile,
            None,
            None,
            pnl_test_guard(None),
        )
    };
    let result = tokio::time::timeout(Duration::from_secs(5), snapshot()).await;
    pnl_server.await.unwrap();
    assert!(result.expect("the snapshot call returns").is_err());
    assert!(latch_files(&registry_dir).is_empty());

    set_mode(&registry_dir, 0o700);
    wait_for_latch(&registry_dir).await;
    let again = tokio::time::timeout(Duration::from_secs(5), snapshot())
        .await
        .expect("the refused snapshot returns");
    assert!(again.is_err());
    assert_no_socket(&pnl_listener).await;
    super::super::login_ledger::disable_for_test();
}
