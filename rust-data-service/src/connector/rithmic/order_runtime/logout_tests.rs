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
async fn order_runtime_heartbeat_timeout_logs_out_then_reconnects() {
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
async fn order_runtime_forced_logout_closes_without_logout_request() {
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
            assert!(timeout(Duration::from_millis(1_500), listener.accept())
                .await
                .is_err());
        });
        let (_commands, _, runtime) = start_runtime(
            url,
            login_parameters(),
            "order-logout-forced-loopback",
        );
        server.await.unwrap();
        timeout(Duration::from_secs(2), runtime)
            .await
            .unwrap()
            .unwrap();
    })
    .await
    .unwrap();
}
