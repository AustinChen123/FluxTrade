fn login_parameters() -> LoginParameters {
    let (registry, profile) = super::super::transport::tests::fresh_test_registry();
    LoginParameters::new(
        "test-user".to_string(),
        "test-password".to_string(),
        "test-system".to_string(),
        "FluxTrade".to_string(),
        "0.1.0".to_string(),
        Plant::Order,
    )
    .unwrap()
    .with_session_registry(registry, profile)
}

fn assert_logout_request(message: Message) {
    let Message::Binary(payload) = message else {
        panic!("expected binary RequestLogout frame");
    };
    let request = codec::decode::<protocol::RequestLogout>(&payload).unwrap();
    assert_eq!(request.template_id, 12);
}

async fn reply_logout(socket: &mut WebSocketStream<TcpStream>) {
    send(
        socket,
        codec::encode(&protocol::ResponseLogout {
            template_id: 13,
            rp_code: vec!["0".to_string()],
            ..Default::default()
        })
        .unwrap(),
    )
    .await;
}

fn start_runtime(
    url: String,
    login: LoginParameters,
    lease_name: &'static str,
) -> (
    mpsc::Sender<Command>,
    Arc<AtomicBool>,
    tokio::task::JoinHandle<()>,
) {
    let (command_tx, command_rx) = mpsc::channel(1);
    let (event_tx, _event_rx) = std_mpsc::channel();
    let connected = Arc::new(AtomicBool::new(false));
    let generation = Arc::new(AtomicU64::new(0));
    let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
    let lease = ProfileLease::acquire(lease_name).unwrap();
    let runtime = tokio::spawn(run_with_connector(
        lease,
        command_rx,
        event_tx,
        Arc::clone(&connected),
        generation,
        ready_tx,
        None,
        Arc::default(),
        move || {
            let runtime = RuntimeConfig {
                url: url.clone(),
                login: login.clone(),
            };
            async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await }
        },
        outside_maintenance,
    ));
    ready_rx
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    (command_tx, connected, runtime)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn order_runtime_shutdown_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup(&listener).await;
            assert_logout_request(timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap());
            reply_logout(&mut socket).await;
            assert_normal_close(timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap());
        });
        let (commands, _, runtime) = start_runtime(
            url,
            login_parameters(),
            "order-logout-shutdown-loopback",
        );
        let shutdown_at = Instant::now();
        commands.send(Command::Shutdown).await.unwrap();
        timeout(
            transport::LOGOUT_BUDGET + Duration::from_secs(1),
            runtime,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(shutdown_at.elapsed() <= transport::LOGOUT_BUDGET + Duration::from_secs(1));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn order_runtime_drop_in_async_context_logs_out_within_bound() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let saw_logout = Arc::new(AtomicBool::new(false));
        let server_saw_logout = Arc::clone(&saw_logout);
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup(&listener).await;
            loop {
                let message = timeout(Duration::from_secs(2), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                match &message {
                    Message::Ping(_) | Message::Pong(_) => continue,
                    Message::Binary(payload)
                        if codec::template_id(payload).is_ok_and(|template_id| template_id == 18) =>
                    {
                        continue
                    }
                    _ => {
                        assert_logout_request(message);
                        break;
                    }
                }
            }
            server_saw_logout.store(true, Ordering::Release);
            reply_logout(&mut socket).await;
            assert_normal_close(timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap());
        });

        let (commands, command_rx) = mpsc::channel(1);
        let (events, event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let thread_connected = Arc::clone(&connected);
        let generation = Arc::new(AtomicU64::new(0));
        let thread_generation = Arc::clone(&generation);
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let lease = ProfileLease::acquire("order-drop-bound-loopback").unwrap();
        let (thread, done) = spawn_runtime_thread(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(run_with_connector(
                lease,
                command_rx,
                events,
                thread_connected,
                thread_generation,
                ready_tx,
                None,
                Arc::default(),
                move || {
                    let runtime = RuntimeConfig {
                        url: url.clone(),
                        login: login_parameters(),
                    };
                    async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await }
                },
                outside_maintenance,
            ));
        })
        .unwrap();
        ready_rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        let handle = OrderRuntimeHandle {
            commands,
            events: Mutex::new(event_rx),
            connected,
            generation,
            stop: Arc::default(),
            thread: Some(thread),
            done: Mutex::new(done),
            command_timeout: COMMAND_TIMEOUT,
        };

        let dropped_at = Instant::now();
        drop(handle);
        assert!(dropped_at.elapsed() <= DROP_JOIN_BOUND);
        assert!(saw_logout.load(Ordering::Acquire));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[test]
fn order_runtime_drop_returns_within_bound_when_runtime_is_unresponsive() {
    let (commands, _command_rx) = mpsc::channel(1);
    let (_events, event_rx) = std_mpsc::channel();
    let connected = Arc::new(AtomicBool::new(false));
    let generation = Arc::new(AtomicU64::new(0));
    let (release_tx, release_rx) = std_mpsc::channel();
    let (thread, done) = spawn_runtime_thread(move || {
        let _ = release_rx.recv_timeout(Duration::from_secs(10));
    })
    .unwrap();
    let handle = OrderRuntimeHandle {
        commands,
        events: Mutex::new(event_rx),
        connected,
        generation,
        stop: Arc::default(),
        thread: Some(thread),
        done: Mutex::new(done),
        command_timeout: COMMAND_TIMEOUT,
    };

    let dropped_at = Instant::now();
    drop(handle);
    let elapsed = dropped_at.elapsed();
    assert!(elapsed >= DROP_JOIN_BOUND);
    assert!(elapsed <= DROP_JOIN_BOUND + Duration::from_millis(500));
    release_tx.send(()).unwrap();
}

#[test]
fn order_runtime_drop_tolerates_a_panicked_runtime_thread() {
    let (commands, _command_rx) = mpsc::channel(1);
    let (_events, event_rx) = std_mpsc::channel();
    let connected = Arc::new(AtomicBool::new(false));
    let generation = Arc::new(AtomicU64::new(0));
    let (thread, done) = spawn_runtime_thread(|| panic!("planted order runtime panic")).unwrap();
    let finished_by = Instant::now() + Duration::from_secs(2);
    while !thread.is_finished() && Instant::now() < finished_by {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(thread.is_finished(), "runtime panic did not finish the thread");
    let handle = OrderRuntimeHandle {
        commands,
        events: Mutex::new(event_rx),
        connected,
        generation,
        stop: Arc::default(),
        thread: Some(thread),
        done: Mutex::new(done),
        command_timeout: COMMAND_TIMEOUT,
    };

    let dropped_at = Instant::now();
    drop(handle);
    assert!(dropped_at.elapsed() <= Duration::from_secs(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn order_runtime_heartbeat_timeout_logs_out_then_reconnects() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(30), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup_with_heartbeat(&listener, 0.01).await;
            assert_template(timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(), 18);
            assert_logout_request(timeout(Duration::from_secs(15), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap());
            reply_logout(&mut socket).await;
            assert_normal_close(timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap());
            let (reconnected, _) = timeout(Duration::from_secs(5), listener.accept())
                .await
                .expect("runtime did not reconnect after logout and close")
                .unwrap();
            drop(reconnected);
        });
        let (commands, _, runtime) = start_runtime(
            url,
            login_parameters(),
            "order-logout-heartbeat-loopback",
        );
        server.await.unwrap();
        commands.send(Command::Shutdown).await.unwrap();
        timeout(Duration::from_secs(6), runtime)
            .await
            .unwrap()
            .unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn order_runtime_forced_logout_closes_without_logout_request_and_is_retried_at_login_too() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup(&listener).await;
            send(
                &mut socket,
                codec::encode(&protocol::ForcedLogout { template_id: 77 }).unwrap(),
            )
            .await;
            assert_normal_close(timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap());
            let mut socket = serve_handshake(&listener).await;
            send(
                &mut socket,
                codec::encode(&protocol::ForcedLogout { template_id: 77 }).unwrap(),
            )
            .await;
            drop(socket);
            serve_order_startup(&listener).await
        });
        let (_commands, _, runtime) = start_runtime(
            url,
            login_parameters(),
            "order-logout-forced-loopback",
        );
        drop(server.await.unwrap());
        runtime.abort();
        assert!(runtime.await.unwrap_err().is_cancelled());
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_hands_the_logout_to_the_finisher_and_frees_the_lease_first() {
    let _guard = crate::process_guard::flock();
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (got12_tx, got12_rx) = tokio::sync::oneshot::channel();
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup(&listener).await;
            assert_logout_request(
                timeout(Duration::from_secs(2), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
            );
            got12_tx.send(()).unwrap();
            reply_rx.await.unwrap();
            reply_logout(&mut socket).await;
            assert_normal_close(
                timeout(Duration::from_secs(2), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
            );
        });
        let finisher = logout_finisher::global().unwrap();
        let (command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, _event_rx) = std_mpsc::channel();
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let (done_tx, done_rx) = std_mpsc::channel();
        let lease = ProfileLease::acquire("order-logout-handoff-loopback").unwrap();
        let login = login_parameters();
        let thread = std::thread::spawn(move || {
            finisher.handle().block_on(run_with_connector(
                lease,
                command_rx,
                event_tx,
                Arc::new(AtomicBool::new(false)),
                Arc::new(AtomicU64::new(0)),
                ready_tx,
                Some(finisher),
                Arc::default(),
                move || {
                    let runtime = RuntimeConfig {
                        url: url.clone(),
                        login: login.clone(),
                    };
                    async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await }
                },
                outside_maintenance,
            ));
            done_tx.send(()).unwrap();
        });
        ready_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        command_tx.send(Command::Shutdown).await.unwrap();
        got12_rx.await.unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("the runtime returns before ResponseLogout");
        drop(
            ProfileLease::acquire("order-logout-handoff-loopback")
                .expect("the lease is released before ResponseLogout"),
        );
        reply_tx.send(()).unwrap();
        server.await.unwrap();
        thread.join().unwrap();
    })
    .await
    .unwrap();
}
