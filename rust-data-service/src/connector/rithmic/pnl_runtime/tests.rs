use super::super::session::LoginParameters;
use super::super::session_registry::{Registry, SessionKey};
use super::super::transport::tests::{
    assert_template, fresh_test_registry, send_heartbeat_response, serve_handshake,
};
use super::super::{codec, protocol};
use super::*;
use chrono::TimeZone;
use futures_util::{SinkExt, StreamExt};
use std::path::{Path, PathBuf};
use std::thread::sleep;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::{accept_async, tungstenite::Message, WebSocketStream};

type Socket = WebSocketStream<TcpStream>;

const WAIT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(1500);

fn identity() -> AccountIdentity {
    AccountIdentity {
        fcm_id: "FCM".into(),
        ib_id: "IB".into(),
        account_id: "ACCOUNT".into(),
    }
}

fn open_market() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 9, 21, 16, 0, 0).unwrap()
}

fn closed_market() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 9, 19, 16, 0, 0).unwrap()
}

struct Fixture {
    listener: TcpListener,
    url: String,
    dir: PathBuf,
    profile: String,
}

async fn fixture() -> Fixture {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (dir, profile) = fresh_test_registry();
    Fixture {
        listener,
        url,
        dir,
        profile,
    }
}

impl Fixture {
    fn start(&self, answer_timeout: Duration) -> PnlRuntimeHandle {
        self.start_at(answer_timeout, open_market)
    }

    fn start_at<N>(&self, answer_timeout: Duration, now: N) -> PnlRuntimeHandle
    where
        N: Fn() -> DateTime<Utc> + Send + 'static,
    {
        let url = self.url.clone();
        let login = LoginParameters::new(
            "test-user".into(),
            "test-password".into(),
            "test-system".into(),
            "FluxTrade".into(),
            "0.1.0".into(),
            Plant::Pnl,
        )
        .unwrap()
        .with_session_registry(self.dir.clone(), self.profile.clone());
        PnlRuntimeHandle::spawn(
            identity(),
            answer_timeout,
            move |stop| {
                let runtime = config::RuntimeConfig {
                    url: url.clone(),
                    login: login.clone(),
                };
                connect(runtime, stop)
            },
            now,
        )
        .unwrap()
    }

    async fn line(&self) -> Socket {
        let mut socket = timeout(WAIT, serve_handshake(&self.listener, 30.0))
            .await
            .expect("expected a login");
        send_heartbeat_response(&mut socket).await;
        socket
    }

    async fn assert_no_connection(&self, window: Duration) {
        assert!(
            timeout(window, self.listener.accept()).await.is_err(),
            "unexpected connection"
        );
    }

    fn key(&self, profile: &str) -> SessionKey {
        SessionKey {
            user: "test-user".into(),
            system: "test-system".into(),
            plant: "pnl".into(),
            profile: profile.into(),
        }
    }

    fn seed_logins(&self, count: usize) {
        let registry = Registry::shared(&self.dir).unwrap();
        for _ in 0..count {
            let mut reservation = registry.reserve(&self.key("earlier")).unwrap();
            reservation.mark_login_sent().unwrap();
            reservation.mark_logged_out();
        }
    }
}

fn forget(dir: &Path, list: &str) {
    let path = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .unwrap();
    let mut state: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(!state[list].as_array().unwrap().is_empty());
    state[list] = serde_json::json!([]);
    std::fs::write(path, serde_json::to_vec(&state).unwrap()).unwrap();
}

fn until_connected(handle: &PnlRuntimeHandle) {
    let end = std::time::Instant::now() + WAIT;
    while !handle.is_connected() {
        assert!(std::time::Instant::now() < end, "never connected");
        sleep(Duration::from_millis(10));
    }
}

async fn blocking<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> T {
    timeout(Duration::from_secs(10), tokio::task::spawn_blocking(call))
        .await
        .unwrap()
        .unwrap()
}

fn state(handle: &PnlRuntimeHandle) -> Option<&'static str> {
    handle.line_state().map(|state| state.kind)
}

async fn until_state(handle: &PnlRuntimeHandle, kind: Option<&str>) {
    let end = std::time::Instant::now() + Duration::from_secs(12);
    while state(handle) != kind {
        assert!(std::time::Instant::now() < end, "{:?}", handle.line_state());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn ask(handle: &Arc<PnlRuntimeHandle>) -> tokio::task::JoinHandle<Result<PnlPositions>> {
    let handle = Arc::clone(handle);
    tokio::task::spawn_blocking(move || handle.position(WAIT))
}

async fn connected(fixture: &Fixture, answer_timeout: Duration) -> (Arc<PnlRuntimeHandle>, Socket) {
    let handle = Arc::new(fixture.start(answer_timeout));
    let socket = fixture.line().await;
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    (handle, socket)
}

async fn next_message(socket: &mut Socket) -> Message {
    timeout(WAIT, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn send<M: prost::Message>(socket: &mut Socket, message: M) {
    socket
        .send(Message::Binary(codec::encode(&message).unwrap().into()))
        .await
        .unwrap();
}

async fn asked(socket: &mut Socket) -> String {
    let Message::Binary(payload) = next_message(socket).await else {
        panic!("expected a position request");
    };
    let request: protocol::RequestPnLPositionSnapshot = codec::decode(&payload).unwrap();
    assert_eq!(request.template_id, 402);
    request.user_msg[0].clone()
}

async fn finish(socket: &mut Socket, key: &str, rp_code: &str) {
    send(
        socket,
        protocol::ResponsePnLPositionSnapshot {
            template_id: 403,
            user_msg: vec![key.into()],
            rp_code: vec![rp_code.into()],
            ..Default::default()
        },
    )
    .await;
}

async fn answer(socket: &mut Socket, key: &str, net_quantity: i32) {
    row(socket, "MNQZ6", net_quantity).await;
    finish(socket, key, "0").await;
}

async fn row(socket: &mut Socket, symbol: &str, net_quantity: i32) {
    row_on(socket, "CME", symbol, net_quantity).await;
}

async fn row_on(socket: &mut Socket, exchange: &str, symbol: &str, net_quantity: i32) {
    send(
        socket,
        protocol::InstrumentPnLPositionUpdate {
            template_id: 450,
            is_snapshot: Some(true),
            fcm_id: Some("FCM".into()),
            ib_id: Some("IB".into()),
            account_id: Some("ACCOUNT".into()),
            exchange: Some(exchange.into()),
            symbol: Some(symbol.into()),
            net_quantity: Some(net_quantity),
            ..Default::default()
        },
    )
    .await;
}

async fn summary(socket: &mut Socket, balance: &str) {
    send(
        socket,
        protocol::AccountPnLPositionUpdate {
            template_id: 451,
            is_snapshot: Some(true),
            fcm_id: Some("FCM".into()),
            ib_id: Some("IB".into()),
            account_id: Some("ACCOUNT".into()),
            account_balance: Some(balance.into()),
            ..Default::default()
        },
    )
    .await;
}

async fn push(socket: &mut Socket) {
    send(
        socket,
        protocol::InstrumentPnLPositionUpdate {
            template_id: 450,
            is_snapshot: Some(false),
            ..Default::default()
        },
    )
    .await;
}

async fn confirm_logout(socket: &mut Socket) {
    assert_template(next_message(socket).await, 12);
    send(
        socket,
        protocol::ResponseLogout {
            template_id: 13,
            rp_code: vec!["0".into()],
            ..Default::default()
        },
    )
    .await;
    assert!(matches!(next_message(socket).await, Message::Close(_)));
}

fn net(result: Result<PnlPositions>) -> i32 {
    let positions = result.unwrap();
    assert_eq!(positions.account, identity());
    assert_eq!(positions.positions.len(), 1);
    assert_eq!(positions.positions[0].exchange, "CME");
    positions.positions[0].net_quantity
}

async fn serve_one(handle: &Arc<PnlRuntimeHandle>, socket: &mut Socket, quantity: i32) {
    let question = ask(handle);
    let key = asked(socket).await;
    answer(socket, &key, quantity).await;
    assert_eq!(net(question.await.unwrap()), quantity);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_login_serves_every_request_and_shutdown_logs_out() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, WAIT).await;
    push(&mut socket).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    for quantity in [1, -2, 3] {
        serve_one(&handle, &mut socket, quantity).await;
    }
    fixture.assert_no_connection(QUIET).await;

    let dropped = tokio::task::spawn_blocking(move || drop(handle));
    timeout(Duration::from_secs(2), confirm_logout(&mut socket))
        .await
        .unwrap();
    dropped.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn questions_at_once_each_get_their_own_answer() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, WAIT).await;

    let first = ask(&handle);
    let key = asked(&mut socket).await;
    let second = ask(&handle);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let third = ask(&handle);
    assert!(timeout(Duration::from_millis(200), socket.next())
        .await
        .is_err());

    answer(&mut socket, &key, 1).await;
    let key = asked(&mut socket).await;
    answer(&mut socket, &key, 2).await;
    let key = asked(&mut socket).await;
    answer(&mut socket, &key, 3).await;

    assert_eq!(net(first.await.unwrap()), 1);
    assert_eq!(net(second.await.unwrap()), 2);
    assert_eq!(net(third.await.unwrap()), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn line_dropped_before_the_answer_fails_open_questions_and_the_new_line_works() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, WAIT).await;

    let first = ask(&handle);
    asked(&mut socket).await;
    let second = ask(&handle);
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(socket);
    for question in [first, second] {
        let error = question.await.unwrap().unwrap_err().to_string();
        assert!(error.contains("ask again"), "{error}");
    }
    let error = ask(&handle).await.unwrap().unwrap_err().to_string();
    assert!(error.contains("reconnecting"), "{error}");
    assert!(handle.stopped_reason().is_none());

    let mut socket = fixture.line().await;
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    serve_one(&handle, &mut socket, 4).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_question_fails_and_the_next_line_works() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, Duration::from_secs(1)).await;

    let foreign = ask(&handle);
    asked(&mut socket).await;
    send(
        &mut socket,
        protocol::ResponsePnLPositionSnapshot {
            template_id: 403,
            user_msg: vec!["other".into()],
            rp_code: vec!["13".into()],
            ..Default::default()
        },
    )
    .await;
    assert!(foreign.await.unwrap().is_err());
    confirm_logout(&mut socket).await;

    let mut socket = fixture.line().await;
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    let silent = ask(&handle);
    asked(&mut socket).await;
    assert!(silent.await.unwrap().is_err());
    confirm_logout(&mut socket).await;

    let mut socket = fixture.line().await;
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    serve_one(&handle, &mut socket, 5).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_answers_fail_their_question_only_and_keep_the_line() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, WAIT).await;

    for _ in 0..8 {
        let refused = ask(&handle);
        let key = asked(&mut socket).await;
        row(&mut socket, "MESZ6", 9).await;
        summary(&mut socket, "111").await;
        finish(&mut socket, &key, "13").await;
        let error = refused.await.unwrap().unwrap_err().to_string();
        assert!(error.contains("code 13"), "{error}");
    }
    let question = ask(&handle);
    let key = asked(&mut socket).await;
    row(&mut socket, "MESZ6", 2).await;
    finish(&mut socket, &key, "0").await;
    let answer = question.await.unwrap().unwrap();
    assert_eq!(answer.positions.len(), 1);
    assert_eq!(answer.positions[0].net_quantity, 2);
    assert!(answer.account_summary.is_none());
    fixture.assert_no_connection(QUIET).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn answer_carries_the_account_summary_of_its_own_request() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, WAIT).await;

    let question = ask(&handle);
    let key = asked(&mut socket).await;
    summary(&mut socket, "50000.25").await;
    answer(&mut socket, &key, 1).await;
    let summary = question.await.unwrap().unwrap().account_summary.unwrap();
    assert_eq!(summary.account, identity());
    assert_eq!(
        summary.account_balance,
        Some(rust_decimal_macros::dec!(50000.25))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_connects_are_retried_with_a_growing_backoff_that_a_stable_line_resets() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let handle = Arc::new(fixture.start(WAIT));
    let mut dropped_at = Vec::new();
    for _ in 0..3 {
        let (stream, _) = timeout(WAIT, fixture.listener.accept())
            .await
            .expect("expected a connect attempt")
            .unwrap();
        dropped_at.push(tokio::time::Instant::now());
        drop(stream);
    }
    assert!(dropped_at[2] - dropped_at[1] >= Duration::from_millis(1800));

    let mut socket = timeout(WAIT, serve_handshake(&fixture.listener, 0.2))
        .await
        .unwrap();
    send_heartbeat_response(&mut socket).await;
    for _ in 0..2 {
        assert_template(next_message(&mut socket).await, 18);
        send_heartbeat_response(&mut socket).await;
    }
    assert_template(next_message(&mut socket).await, 18);
    drop(socket);
    let dropped = tokio::time::Instant::now();
    let mut socket = fixture.line().await;
    assert!(dropped.elapsed() < Duration::from_millis(2500));
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    serve_one(&handle, &mut socket, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_is_taken_while_waiting_to_connect() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let handle = fixture.start_at(WAIT, closed_market);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = std::time::Instant::now();
    blocking(move || drop(handle)).await;
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn not_connected_before_the_first_heartbeat_answer() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let handle = fixture.start(WAIT);
    let mut socket = timeout(WAIT, serve_handshake(&fixture.listener, 30.0))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!handle.is_connected());
    send_heartbeat_response(&mut socket).await;
    blocking(move || until_connected(&handle)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreadable_registry_is_retried_until_it_is_readable() {
    use std::os::unix::fs::PermissionsExt;
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, socket) = connected(&fixture, WAIT).await;
    let lock = fixture.dir.join("registry.lock");
    std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o644)).unwrap();
    drop(socket);
    fixture
        .assert_no_connection(Duration::from_millis(2500))
        .await;
    assert!(!handle.thread.as_ref().unwrap().is_finished());
    assert_eq!(state(&handle), Some("waiting_for_session"));
    std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o600)).unwrap();

    let mut socket = timeout(
        Duration::from_secs(20),
        serve_handshake(&fixture.listener, 30.0),
    )
    .await
    .unwrap();
    send_heartbeat_response(&mut socket).await;
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    serve_one(&handle, &mut socket, 3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_forced_logout_reconnects_with_one_more_login() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, WAIT).await;

    send(&mut socket, protocol::ForcedLogout { template_id: 77 }).await;
    let mut socket = fixture.line().await;
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    serve_one(&handle, &mut socket, 6).await;
    fixture.assert_no_connection(QUIET).await;
    let first = handle.line_state().unwrap();
    assert_eq!(first.kind, "reconnected_after_forced_logout");
    assert!(first.latch_path.is_none());

    send(&mut socket, protocol::ForcedLogout { template_id: 77 }).await;
    until_state(&handle, Some("waiting_for_session")).await;
    forget(&fixture.dir, "entries");
    let mut socket = timeout(
        Duration::from_secs(20),
        serve_handshake(&fixture.listener, 30.0),
    )
    .await
    .unwrap();
    send_heartbeat_response(&mut socket).await;
    until_state(&handle, Some(first.kind)).await;
    assert!(handle.line_state().unwrap().since_ms > first.since_ms);

    forget(&fixture.dir, "entries");
    drop(socket);
    let mut socket = timeout(
        Duration::from_secs(20),
        serve_handshake(&fixture.listener, 30.0),
    )
    .await
    .unwrap();
    send_heartbeat_response(&mut socket).await;
    until_state(&handle, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forced_logout_during_login_is_retried() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let handle = Arc::new(fixture.start(WAIT));
    let mut socket = timeout(WAIT, serve_handshake(&fixture.listener, 30.0))
        .await
        .unwrap();
    send(&mut socket, protocol::ForcedLogout { template_id: 77 }).await;

    let mut socket = fixture.line().await;
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    serve_one(&handle, &mut socket, 8).await;
    assert_eq!(state(&handle), Some("reconnected_after_forced_logout"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_session_of_the_same_profile_is_waited_for() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let registry = Registry::shared(&fixture.dir).unwrap();
    let mut live = registry.reserve(&fixture.key(&fixture.profile)).unwrap();
    live.mark_login_sent().unwrap();
    let handle = Arc::new(fixture.start(WAIT));
    fixture.assert_no_connection(QUIET).await;
    assert!(!handle.thread.as_ref().unwrap().is_finished());
    assert_eq!(state(&handle), Some("waiting_for_session"));

    live.mark_logged_out();
    drop(live);
    let mut socket = fixture.line().await;
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    serve_one(&handle, &mut socket, 9).await;
    assert_eq!(state(&handle), None);
}

async fn login_request(fixture: &Fixture) -> Socket {
    let (stream, _) = fixture.listener.accept().await.unwrap();
    let mut discovery = accept_async(stream).await.unwrap();
    assert_template(next_message(&mut discovery).await, 16);
    send(
        &mut discovery,
        protocol::ResponseRithmicSystemInfo {
            template_id: 17,
            rp_code: vec!["0".into()],
            system_name: vec!["test-system".into()],
            ..Default::default()
        },
    )
    .await;
    let (stream, _) = fixture.listener.accept().await.unwrap();
    let mut login = accept_async(stream).await.unwrap();
    assert_template(next_message(&mut login).await, 10);
    login
}

async fn refuse(login: &mut Socket) {
    send(
        login,
        protocol::ResponseLogin {
            template_id: 11,
            rp_code: vec!["13".into(), "permission denied".into()],
            ..Default::default()
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_login_latches_and_no_further_login_follows() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let handle = Arc::new(fixture.start(WAIT));

    let mut login = login_request(&fixture).await;
    refuse(&mut login).await;

    fixture.assert_no_connection(QUIET).await;
    assert!(handle.thread.as_ref().unwrap().is_finished());
    let latch = fixture.dir.join("login-rejected.");
    let restarted = fixture.start(WAIT);
    fixture.assert_no_connection(QUIET).await;
    assert!(restarted.thread.as_ref().unwrap().is_finished());
    let stopper = Arc::clone(&handle);
    blocking(move || stopper.stop()).await;
    for stopped in [&*handle, &restarted] {
        let reason = stopped.stopped_reason().unwrap();
        assert!(reason.contains(latch.to_str().unwrap()), "{reason}");
        let state = stopped.line_state().unwrap();
        assert_eq!((state.kind, &state.cause), ("stopped", &reason));
        let path = state.latch_path.unwrap();
        assert!(path.starts_with(&fixture.dir) && path.is_file(), "{path:?}");
        let error = stopped.position(WAIT).unwrap_err().to_string();
        assert!(error.contains("stopped for good"), "{error}");
        assert!(error.contains(latch.to_str().unwrap()), "{error}");
        assert!(!error.contains("reconnecting"), "{error}");
    }
    let reason = handle.stopped_reason().unwrap();
    assert!(
        reason.contains("permission denied") || reason.contains("13"),
        "{reason}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn used_up_hourly_cap_waits_and_stays_private_to_this_session() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    fixture.seed_logins(7);
    let (handle, socket) = connected(&fixture, WAIT).await;
    drop(socket);
    fixture
        .assert_no_connection(Duration::from_millis(2500))
        .await;
    assert!(!handle.thread.as_ref().unwrap().is_finished());
    let waiting = handle.line_state().unwrap();
    assert_eq!(waiting.kind, "waiting_for_login_quota");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(handle.line_state().unwrap().since_ms, waiting.since_ms);

    let registry = Registry::shared(&fixture.dir).unwrap();
    let mut uncapped = registry.reserve(&fixture.key("snapshot")).unwrap();
    uncapped.mark_login_sent().unwrap();
    uncapped.mark_logged_out();
    drop(uncapped);

    forget(&fixture.dir, "logins");
    let mut socket = timeout(
        Duration::from_secs(20),
        serve_handshake(&fixture.listener, 30.0),
    )
    .await
    .unwrap();
    send_heartbeat_response(&mut socket).await;
    let waiter = Arc::clone(&handle);
    blocking(move || until_connected(&waiter)).await;
    serve_one(&handle, &mut socket, 7).await;
    assert_eq!(state(&handle), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_plant_cap_waits_instead_of_stopping() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let registry = Registry::shared(&fixture.dir).unwrap();
    for _ in 0..2 {
        let mut reservation = registry.reserve(&fixture.key("leftover")).unwrap();
        reservation.mark_login_sent().unwrap();
    }
    let handle = fixture.start(WAIT);
    fixture.assert_no_connection(QUIET).await;
    assert!(!handle.thread.as_ref().unwrap().is_finished());
    assert_eq!(state(&handle), Some("waiting_for_session"));
    blocking(move || {
        handle.stop();
        assert_eq!(state(&handle), None);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_login_outside_cme_hours_and_the_line_closes_when_they_end() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let handle = fixture.start_at(WAIT, closed_market);
    fixture.assert_no_connection(QUIET).await;
    assert!(handle.position(WAIT).is_err());
    drop(handle);

    let closed = Arc::new(AtomicBool::new(false));
    let clock = Arc::clone(&closed);
    let handle = fixture.start_at(WAIT, move || {
        if clock.load(Ordering::SeqCst) {
            closed_market()
        } else {
            open_market()
        }
    });
    let mut socket = fixture.line().await;
    let _handle = blocking(move || {
        until_connected(&handle);
        closed.store(true, Ordering::SeqCst);
        handle
    })
    .await;
    push(&mut socket).await;
    assert_template(next_message(&mut socket).await, 12);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_second_answer_never_reaches_the_next_question() {
    let _guard = crate::process_guard::flock();
    for code in ["0", "13"] {
        let fixture = fixture().await;
        let (handle, mut socket) = connected(&fixture, WAIT).await;
        let first = ask(&handle);
        let first_key = asked(&mut socket).await;
        let second = ask(&handle);
        answer(&mut socket, &first_key, 1).await;
        let second_key = asked(&mut socket).await;
        assert_ne!(first_key, second_key);
        finish(&mut socket, &first_key, code).await;
        assert_eq!(net(first.await.unwrap()), 1);
        let error = second.await.unwrap().unwrap_err().to_string();
        assert!(error.contains("ask again"), "{error}");
        confirm_logout(&mut socket).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_callers_limit_is_kept_and_the_line_stays() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, Duration::from_secs(30)).await;
    let asker = Arc::clone(&handle);
    let started = std::time::Instant::now();
    let error = blocking(move || asker.position(Duration::from_millis(200)))
        .await
        .unwrap_err()
        .to_string();
    assert!(started.elapsed() < Duration::from_secs(3));
    assert!(error.contains("got no answer"), "{error}");
    let late_key = asked(&mut socket).await;
    answer(&mut socket, &late_key, 1).await;
    serve_one(&handle, &mut socket, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_symbol_on_two_exchanges_is_not_mixed() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, WAIT).await;
    let question = ask(&handle);
    let key = asked(&mut socket).await;
    row_on(&mut socket, "CME", "MNQZ6", 2).await;
    row_on(&mut socket, "CBOT", "MNQZ6", -1).await;
    finish(&mut socket, &key, "0").await;
    let positions = question.await.unwrap().unwrap().positions;
    let rows: Vec<_> = positions
        .iter()
        .map(|row| (row.exchange.as_str(), row.symbol.as_str(), row.net_quantity))
        .collect();
    assert_eq!(rows, [("CME", "MNQZ6", 2), ("CBOT", "MNQZ6", -1)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_logs_out_and_reads_as_stopped() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let (handle, mut socket) = connected(&fixture, WAIT).await;
    let stopper = Arc::clone(&handle);
    let stopped = tokio::task::spawn_blocking(move || stopper.stop());
    confirm_logout(&mut socket).await;
    stopped.await.unwrap();
    assert!(!handle.is_connected());
    let error = handle.position(WAIT).unwrap_err().to_string();
    assert!(error.contains("stopped by the caller"), "{error}");
    assert!(!error.contains("for good"), "{error}");
    assert!(handle.stopped_reason().is_none());
    assert_eq!(state(&handle), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refusal_that_arrives_after_stop_is_latched_and_stays_the_reason() {
    let _guard = crate::process_guard::flock();
    let fixture = fixture().await;
    let handle = Arc::new(fixture.start(WAIT));
    let mut login = login_request(&fixture).await;
    let stopper = Arc::clone(&handle);
    let stopped = tokio::task::spawn_blocking(move || stopper.stop());
    tokio::time::sleep(Duration::from_millis(200)).await;
    refuse(&mut login).await;
    stopped.await.unwrap();
    let latch = fixture.dir.join("login-rejected.");
    let reason = handle.stopped_reason().unwrap();
    assert!(reason.contains(latch.to_str().unwrap()), "{reason}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_login_follows_a_stop_or_a_drop_during_a_slow_connect() {
    let _guard = crate::process_guard::flock();
    for by_drop in [false, true] {
        let fixture = fixture().await;
        let handle = Arc::new(fixture.start(WAIT));
        let (stream, _) = fixture.listener.accept().await.unwrap();
        let mut discovery = accept_async(stream).await.unwrap();
        assert_template(next_message(&mut discovery).await, 16);
        let started = std::time::Instant::now();
        let stopper = Arc::clone(&handle);
        let kept = (!by_drop).then_some(handle);
        blocking(move || {
            if by_drop {
                drop(stopper);
            } else {
                stopper.stop();
            }
        })
        .await;
        assert!(started.elapsed() < Duration::from_millis(1500));
        let system_info = protocol::ResponseRithmicSystemInfo {
            template_id: 17,
            rp_code: vec!["0".into()],
            system_name: vec!["test-system".into()],
            ..Default::default()
        };
        let _ = discovery
            .send(Message::Binary(codec::encode(&system_info).unwrap().into()))
            .await;
        fixture.assert_no_connection(QUIET).await;
        drop(kept);
    }
}
