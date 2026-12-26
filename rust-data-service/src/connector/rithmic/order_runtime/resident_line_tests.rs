const BLOCKED: &str = "Rithmic order submission is blocked until reconciliation";

async fn blocking<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(call).await.unwrap()
}

fn start_handle(url: &str, login: &LoginParameters, lease: &'static str) -> OrderRuntimeHandle {
    try_start(url, login, lease).unwrap()
}

fn try_start(
    url: &str,
    login: &LoginParameters,
    lease: &'static str,
) -> Result<OrderRuntimeHandle> {
    try_start_within(url, login, lease, STARTUP_TIMEOUT)
}

fn try_start_within(
    url: &str,
    login: &LoginParameters,
    lease: &'static str,
    startup_timeout: Duration,
) -> Result<OrderRuntimeHandle> {
    let (url, login) = (url.to_string(), login.clone());
    OrderRuntimeHandle::spawn(
        ProfileLease::acquire(lease).unwrap(),
        move |stop| {
            let runtime = RuntimeConfig {
                url: url.clone(),
                login: login.clone().with_stop(stop),
            };
            async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await }
        },
        outside_maintenance,
        startup_timeout,
    )
}

async fn next_template(socket: &mut Socket) -> Option<i32> {
    loop {
        match timeout(Duration::from_secs(3), socket.next()).await {
            Ok(Some(Ok(Message::Binary(payload)))) => match codec::template_id(&payload).unwrap() {
                18 => {}
                template_id => return Some(template_id),
            },
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => {}
            _ => return None,
        }
    }
}

async fn stop_quickly(handle: &Arc<OrderRuntimeHandle>) {
    let stopper = Arc::clone(handle);
    let started = Instant::now();
    blocking(move || stopper.stop()).await;
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "stop took {:?}",
        started.elapsed()
    );
    assert!(!handle.is_connected());
    assert!(handle.line_state().is_none());
}

fn latch_files(login: &LoginParameters) -> usize {
    std::fs::read_dir(login.session_registry().unwrap().0)
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_str().unwrap().starts_with("login-rejected.")
        })
        .count()
}

async fn until_connected(handle: &OrderRuntimeHandle) {
    let end = Instant::now() + Duration::from_secs(5);
    while !handle.is_connected() {
        assert!(Instant::now() < end, "never connected");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn until_state(handle: &OrderRuntimeHandle, kind: &str) -> LineState {
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        match handle.line_state() {
            Some(state) if state.kind == kind => return state,
            state => assert!(Instant::now() < end, "{state:?}, not {kind}"),
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_refused_login_and_a_restart_name_the_latch_file() {
    let _guard = crate::process_guard::flock();
    let lease = "order-first-refusal";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let login = login_parameters();
    let (first_url, first_login) = (url.clone(), login.clone());
    let started =
        tokio::task::spawn_blocking(move || try_start(&first_url, &first_login, lease).err());
    let (stream, _) = listener.accept().await.unwrap();
    let mut discovery = accept_async(stream).await.unwrap();
    assert_eq!(next_template(&mut discovery).await, Some(16));
    answer_discovery(&mut discovery).await;
    let (stream, _) = listener.accept().await.unwrap();
    let mut socket = accept_async(stream).await.unwrap();
    assert_eq!(next_template(&mut socket).await, Some(10));
    let refused = protocol::ResponseLogin {
        template_id: 11,
        rp_code: vec!["13".into()],
        ..Default::default()
    };
    send(&mut socket, codec::encode(&refused).unwrap()).await;
    let first = started.await.unwrap().unwrap();
    let (leased, again) = blocking(move || {
        let held = ProfileLease::acquire(lease).unwrap();
        let leased = ProfileLease::acquire(lease).err().unwrap();
        drop(held);
        (leased, try_start(&url, &login, lease).err().unwrap())
    })
    .await;
    assert!(failed_start_state(&leased).is_none());
    let [first, again] = [first, again].map(|error| failed_start_state(&error).unwrap());
    assert!(first.cause.contains("response code 13"), "{}", first.cause);
    for state in [&first, &again] {
        assert_eq!(state.kind, "stopped");
        assert!(state.latch_path.as_ref().unwrap().is_file());
    }
    assert_eq!(first.latch_path, again.latch_path);
}

async fn login_info_answered(listener: &TcpListener) -> Socket {
    let mut socket = serve_handshake(listener).await;
    send(&mut socket, heartbeat_response()).await;
    assert_eq!(next_template(&mut socket).await, Some(300));
    let info = protocol::ResponseLoginInfo {
        template_id: 301,
        user_msg: vec!["fluxtrade-ledger-login".into()],
        rp_code: vec!["0".into()],
        fcm_id: Some("FCM".into()),
        ib_id: Some("IB".into()),
        user_type: Some(3),
        ..Default::default()
    };
    send(&mut socket, codec::encode(&info).unwrap()).await;
    assert_eq!(next_template(&mut socket).await, Some(302));
    socket
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_first_start_that_is_too_slow_ends_at_its_limit() {
    let _guard = crate::process_guard::flock();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let login = login_parameters();
    let limit = Duration::from_secs(2);
    let started = tokio::task::spawn_blocking(move || {
        let began = Instant::now();
        let error = try_start_within(&url, &login, "order-slow-start", limit).err();
        (error.unwrap(), began.elapsed())
    });
    let mut socket = login_info_answered(&listener).await;
    let (error, took) = started.await.unwrap();
    assert!(error.to_string().contains("startup timed out"), "{error:#}");
    assert!(took >= limit && took < Duration::from_secs(5), "{took:?}");
    assert_eq!(next_template(&mut socket).await, Some(12));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_brokers_own_words_stay_out_of_the_summary() {
    let _guard = crate::process_guard::flock();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let login = login_parameters();
    let started =
        tokio::task::spawn_blocking(move || try_start(&url, &login, "order-refused-list").err());
    let mut socket = login_info_answered(&listener).await;
    let refused = protocol::ResponseAccountList {
        template_id: 303,
        user_msg: vec!["fluxtrade-ledger-accounts".into()],
        rp_code: vec!["7".into(), "no permission for USER-SECRET".into()],
        ..Default::default()
    };
    send(&mut socket, codec::encode(&refused).unwrap()).await;
    let state = failed_start_state(&started.await.unwrap().unwrap()).unwrap();
    assert!(state.cause.contains("USER-SECRET"), "{}", state.cause);
    assert_eq!(state.summary, "stopped for good; the log has the cause");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quota_other_sessions_and_a_fatal_message_each_read_as_their_own_state() {
    let _guard = crate::process_guard::flock();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let login = login_parameters().with_hourly_login_cap(1);
    let started = {
        let (url, login) = (url.clone(), login.clone());
        tokio::task::spawn_blocking(move || Arc::new(start_handle(&url, &login, "order-quota")))
    };
    let socket = serve_order_startup(&listener).await;
    let handle = started.await.unwrap();
    assert!(handle.line_state().is_none());
    drop(socket);
    until_state(&handle, "waiting_for_login_quota").await;
    stop_quickly(&handle).await;

    let login = login_parameters();
    let (dir, profile) = login.session_registry().unwrap();
    let registry = super::super::super::session_registry::Registry::shared(dir).unwrap();
    let live = registry
        .reserve(&super::super::super::session_registry::SessionKey {
            user: "test-user".into(),
            system: "test-system".into(),
            plant: "order".into(),
            profile: profile.into(),
        })
        .unwrap();
    let handle = {
        let (url, login) = (url.clone(), login.clone());
        blocking(move || Arc::new(start_handle(&url, &login, "order-other-session"))).await
    };
    assert_eq!(handle.line_state().unwrap().kind, "waiting_for_session");
    drop(live);
    let mut socket = serve_order_startup(&listener).await;
    until_connected(&handle).await;
    assert!(handle.line_state().is_none());

    send(&mut socket, heartbeat_response()).await;
    let state = until_state(&handle, "stopped").await;
    assert!(state.latch_path.is_none());
    blocking(move || {
        handle.stop();
        assert_eq!(handle.line_state().unwrap().kind, "stopped");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_fails_every_waiting_call_logs_out_and_a_restart_works_at_once() {
    let _guard = crate::process_guard::flock();
    let lease = "order-stop-during-snapshot";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let login = login_parameters();
    let (asked, mut waiting) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        let mut socket = serve_order_startup(&listener).await;
        request(&mut socket, 320).await;
        request(&mut socket, 3504).await;
        serve_accounts(&mut socket, vec![], None).await;
        request(&mut socket, 320).await;
        asked.send(()).unwrap();
        assert_eq!(next_template(&mut socket).await, Some(12));
        let mut restarted = serve_order_startup(&listener).await;
        let exit = request(&mut restarted, 3504).await;
        answer_exit(&mut restarted, exit).await;
        restarted
    });
    let (first_url, first_login) = (url.clone(), login.clone());
    let handle =
        Arc::new(blocking(move || start_handle(&first_url, &first_login, lease)).await);
    let exit = || ExitPosition {
        exchange: "CME".into(),
        symbol: "NQU6".into(),
        window_name: None,
    };
    let caller = Arc::clone(&handle);
    let lookup = tokio::task::spawn_blocking(move || {
        caller.lookup("client-1".into(), "CME".into(), "NQU6".into())
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = Arc::clone(&handle);
    let close = tokio::task::spawn_blocking(move || caller.exit_position(exit()));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let caller = Arc::clone(&handle);
    let fills = FillWindow {
        start_index: 1,
        finish_index: 2,
    };
    let snapshot =
        tokio::task::spawn_blocking(move || caller.ledger_snapshot(None, Some(fills), None));
    waiting.recv().await.unwrap();

    let started = Instant::now();
    stop_quickly(&handle).await;
    let errors = [
        lookup.await.unwrap().unwrap_err(),
        close.await.unwrap().unwrap_err(),
        snapshot.await.unwrap().map(|_| ()).unwrap_err(),
    ];
    assert!(started.elapsed() < Duration::from_secs(2));
    for error in errors {
        assert_eq!(error.to_string(), "Rithmic order runtime stopped");
    }
    let restarted = blocking(move || start_handle(&url, &login, lease)).await;
    let restarted = blocking(move || {
        restarted.exit_position(exit()).unwrap();
        restarted
    })
    .await;
    blocking(move || drop((restarted, handle))).await;
    server.await.unwrap();
}

async fn dropped_line_and_its_next_discovery(listener: &TcpListener) -> Socket {
    drop(serve_order_startup(listener).await);
    let (stream, _) = listener.accept().await.unwrap();
    let mut discovery = accept_async(stream).await.unwrap();
    assert_eq!(next_template(&mut discovery).await, Some(16));
    discovery
}

async fn answer_discovery(discovery: &mut Socket) {
    let response = protocol::ResponseRithmicSystemInfo {
        template_id: 17,
        rp_code: vec!["0".into()],
        system_name: vec!["test-system".into()],
        ..Default::default()
    };
    let _ = discovery
        .send(Message::Binary(codec::encode(&response).unwrap().into()))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_before_the_login_request_of_a_slow_connect_sends_no_login() {
    let _guard = crate::process_guard::flock();
    let lease = "order-stop-before-login";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let started = tokio::task::spawn_blocking(move || {
        Arc::new(start_handle(&url, &login_parameters(), lease))
    });
    let mut discovery = dropped_line_and_its_next_discovery(&listener).await;
    let handle = started.await.unwrap();
    stop_quickly(&handle).await;
    answer_discovery(&mut discovery).await;
    assert!(
        timeout(Duration::from_millis(1500), listener.accept())
            .await
            .is_err(),
        "a login connection followed the stop"
    );
    drop(ProfileLease::acquire(lease).expect("the lease is free after stop"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_during_a_sent_login_logs_it_out_or_latches_its_refusal() {
    let _guard = crate::process_guard::flock();
    for code in ["0", "13", "forced logout"] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
        let login = config::load(&profile.profile, Plant::Order).unwrap().login;
        let lease = profile.profile.clone();
        let started = tokio::task::spawn_blocking(move || {
            let handle = OrderRuntimeHandle::spawn(
                ProfileLease::acquire(&lease).unwrap(),
                move |stop| {
                    let profile = lease.clone();
                    async move { connect_and_prepare(&profile, None, stop).await }
                },
                outside_maintenance,
                STARTUP_TIMEOUT,
            );
            Arc::new(handle.unwrap())
        });
        let mut discovery = dropped_line_and_its_next_discovery(&listener).await;
        answer_discovery(&mut discovery).await;
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        assert_eq!(next_template(&mut socket).await, Some(10));
        let handle = started.await.unwrap();
        let stopper = Arc::clone(&handle);
        let asked = Instant::now();
        let stopped = tokio::task::spawn_blocking(move || stopper.stop());
        tokio::time::sleep(Duration::from_millis(200)).await;
        let response = protocol::ResponseLogin {
            template_id: 11,
            rp_code: vec![code.into()],
            heartbeat_interval: Some(30.0),
            ..Default::default()
        };
        let forced = protocol::ForcedLogout { template_id: 77 };
        let answer = match code {
            "forced logout" => codec::encode(&forced),
            _ => codec::encode(&response),
        };
        send(&mut socket, answer.unwrap()).await;
        if code == "0" {
            let mut last = None;
            while let Some(template_id) = next_template(&mut socket).await {
                last = Some(template_id);
                if template_id == 12 {
                    break;
                }
            }
            assert_eq!(last, Some(12));
        }
        stopped.await.unwrap();
        assert!(code == "0" || asked.elapsed() < Duration::from_millis(1500));
        assert_eq!(latch_files(&login), usize::from(code == "13"));
        let state = handle.line_state();
        assert_eq!(state.is_some(), code == "13");
        assert!(state.is_none_or(|state| state.latch_path.unwrap().is_file()));
        drop(ProfileLease::acquire(&profile.profile).expect("the lease is free after stop"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forced_logout_instead_of_the_login_answer_is_retried_without_a_latch() {
    let _guard = crate::process_guard::flock();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let login = login_parameters();
    let start_login = login.clone();
    let started = tokio::task::spawn_blocking(move || {
        start_handle(&url, &start_login, "order-forced-logout-at-login")
    });
    let mut discovery = dropped_line_and_its_next_discovery(&listener).await;
    answer_discovery(&mut discovery).await;
    let (stream, _) = listener.accept().await.unwrap();
    let mut socket = accept_async(stream).await.unwrap();
    assert_eq!(next_template(&mut socket).await, Some(10));
    let forced = protocol::ForcedLogout { template_id: 77 };
    send(&mut socket, codec::encode(&forced).unwrap()).await;
    let line = timeout(Duration::from_secs(8), serve_order_startup(&listener)).await;
    assert_eq!(latch_files(&login), 0);
    let handle = started.await.unwrap();
    let line = line.expect("the login is retried");
    until_connected(&handle).await;
    let state = handle.line_state().unwrap();
    assert_eq!(state.kind, "reconnected_after_forced_logout");
    blocking(move || drop(handle)).await;
    drop(line);
}

async fn resume(runtime: &Runtime, generation: u64, sequence: u64) -> bool {
    wait(
        runtime
            .send(|_, reply| Command::ResumeSubmissions { generation, sequence, reply })
            .await,
    )
    .unwrap()
}

fn stop_change(deadline: Instant, reply: Reply<()>) -> Command {
    Command::Modify {
        modification: ProtectionModification {
            basket_id: "child-1".into(),
            exchange: "CME".into(),
            symbol: "NQU6".into(),
            quantity: dec!(1),
            leg: order_command::ProtectionLeg::StopLoss,
            price: dec!(19999),
        },
        deadline,
        reply,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_current_generation_reopens_entries_and_closes_never_wait_for_it() {
    let _guard = crate::process_guard::flock();
    let runtime = Runtime::start_on(false, |socket, listener| async move {
        drop(socket);
        let mut socket = serve_order_startup(&listener).await;
        let exit = request(&mut socket, 3504).await;
        answer_exit(&mut socket, exit).await;
        let sized = request(&mut socket, 312).await;
        answer_submit(&mut socket, sized, "S").await;
        let cancel = request(&mut socket, 316).await;
        answer_cancel(&mut socket, cancel).await;
        show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
        let entry = request(&mut socket, 312).await;
        answer_submit(&mut socket, entry, "E").await;
        request(&mut socket, 314).await;
        socket
    })
    .await;
    runtime.reconnected().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(runtime.generation.load(Ordering::Acquire), 2);
    wait(runtime.send(exit_command).await).unwrap();
    wait(runtime.send(submit_command(true)).await).unwrap();
    wait(runtime.send(cancel_command).await).unwrap();
    assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["A"]);

    for generation in [1, 3] {
        assert_eq!(once(runtime.send(submit_command(false)).await), BLOCKED);
        assert_eq!(once(runtime.send(stop_change).await), BLOCKED);
        assert!(!resume(&runtime, generation, 0).await);
    }
    assert_eq!(once(runtime.send(submit_command(false)).await), BLOCKED);
    assert!(resume(&runtime, 2, 0).await);
    assert!(!resume(&runtime, 1, 0).await);
    let entry = wait(runtime.send(submit_command(false)).await).unwrap();
    assert_eq!(entry.basket_id, "E");
    let change = runtime.send(stop_change).await;
    runtime.finish_with(2).await;
    assert_eq!(
        change.try_recv().map(|_| ()).unwrap_err(),
        std_mpsc::TryRecvError::Disconnected
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_snapshot_after_an_unreadable_message_reopens_entries() {
    let _guard = crate::process_guard::flock();
    let runtime = Runtime::start(|mut socket| async move {
        serve_accounts(&mut socket, vec![], None).await;
        show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
        let exit = request(&mut socket, 3504).await;
        answer_exit(&mut socket, exit).await;
        socket
            .send(Message::Binary(vec![0xff, 0xff].into()))
            .await
            .unwrap();
        let exit = request(&mut socket, 3504).await;
        answer_exit(&mut socket, exit).await;
        show_orders(&mut socket, vec![snap("B", "ACCOUNT")]).await;
        serve_accounts(&mut socket, vec![], None).await;
        show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
        let cancel = request(&mut socket, 316).await;
        send(&mut socket, live("other")).await;
        answer_cancel(&mut socket, cancel).await;
        let entry = request(&mut socket, 312).await;
        answer_submit(&mut socket, entry, "E").await;
        socket
            .send(Message::Binary(vec![0xff, 0xff].into()))
            .await
            .unwrap();
        let exit = request(&mut socket, 3504).await;
        answer_exit(&mut socket, exit).await;
        socket
    })
    .await;
    let (_, before) = wait(runtime.snapshot().await).unwrap();
    wait(runtime.send(exit_command).await).unwrap();
    let error = runtime.events.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(error.unwrap_err().to_string(), UNDECODABLE_MESSAGE);
    assert_eq!(once(runtime.send(submit_command(false)).await), BLOCKED);
    assert!(!resume(&runtime, 1, before).await);
    assert_eq!(once(runtime.send(submit_command(false)).await), BLOCKED);
    wait(runtime.send(exit_command).await).unwrap();
    assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["B"]);

    let (_, after) = wait(runtime.snapshot().await).unwrap();
    assert_eq!(after, before + 1);
    assert!(!resume(&runtime, 0, after).await);
    wait(runtime.send(cancel_command).await).unwrap();
    let mut newest = 0;
    while let Ok(event) = runtime.events.try_recv() {
        newest = event.unwrap().sequence;
    }
    assert!(newest > after);
    assert!(resume(&runtime, 1, after).await);
    wait(runtime.send(submit_command(false)).await).unwrap();
    wait(runtime.send(exit_command).await).unwrap();
    assert!(runtime.events.recv().unwrap().is_err());
    assert!(!resume(&runtime, 1, after).await);
    runtime.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_that_expires_behind_another_fails_alone_and_the_line_stays() {
    let _guard = crate::process_guard::flock();
    let runtime = Runtime::start(|mut socket| async move {
        let login = request(&mut socket, 300).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        send(&mut socket, login_info(login, "1")).await;
        serve_accounts(&mut socket, vec![], None).await;
        show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
        socket
    })
    .await;
    let first = runtime.snapshot().await;
    let queued = runtime
        .send(|_, reply| Command::Snapshot {
            account_id: None,
            fills: None,
            deadline: Instant::now() + Duration::from_millis(300),
            reply,
        })
        .await;
    let last = runtime.snapshot().await;
    assert!(wait(first).is_err());
    assert_eq!(once(queued), "Rithmic ledger snapshot command expired");
    assert_eq!(baskets(&wait(last).unwrap().0 .1), ["C"]);
    assert_eq!(runtime.generation.load(Ordering::Acquire), 1);
    runtime.finish().await;
}

#[tokio::test]
async fn a_started_snapshot_asks_before_its_own_limit_counts() {
    let (reply, _answer) = std_mpsc::sync_channel(1);
    let mut in_flight = InFlight::default();
    in_flight.waiting.push_back((
        None,
        None,
        Instant::now() + Duration::from_millis(50),
        Duration::from_secs(30),
        reply,
    ));
    in_flight.start_stage();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let step = super::super::list_queue::next_step(in_flight.stage.as_mut()).await;
    assert!(matches!(step, super::super::list_queue::Step::Send(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_expires_on_time_while_messages_keep_arriving() {
    let _guard = crate::process_guard::flock();
    let runtime = Runtime::start(|mut socket| async move {
        request(&mut socket, 3504).await;
        for _ in 0..150 {
            send(&mut socket, live("other")).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        socket
    })
    .await;
    let started = Instant::now();
    let close = runtime
        .send(|_, reply| exit_command(Instant::now() + Duration::from_millis(300), reply))
        .await;
    assert_eq!(
        once(close),
        "Rithmic order command timed out; result is ambiguous"
    );
    assert!(
        started.elapsed() < Duration::from_millis(2300),
        "expired after {:?}",
        started.elapsed()
    );
    runtime.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_during_a_relogin_after_a_forced_logout_frees_the_lease() {
    let _guard = crate::process_guard::flock();
    let lease = "order-drop-during-relogin";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let started =
        tokio::task::spawn_blocking(move || start_handle(&url, &login_parameters(), lease));
    let mut first = serve_order_startup(&listener).await;
    let handle = started.await.unwrap();
    let forced = protocol::ForcedLogout { template_id: 77 };
    send(&mut first, codec::encode(&forced).unwrap()).await;
    let (stream, _) = listener.accept().await.unwrap();
    let mut discovery = accept_async(stream).await.unwrap();
    assert_eq!(next_template(&mut discovery).await, Some(16));
    answer_discovery(&mut discovery).await;
    let (stream, _) = listener.accept().await.unwrap();
    let mut unanswered = accept_async(stream).await.unwrap();
    assert_eq!(next_template(&mut unanswered).await, Some(10));
    blocking(move || drop(handle)).await;
    drop(ProfileLease::acquire(lease).expect("the lease is free after the drop"));
}

#[tokio::test]
async fn a_stop_asked_before_the_line_waits_is_kept() {
    let stop = LineStop::default();
    stop.ask();
    timeout(Duration::from_secs(5), stop.end_line())
        .await
        .expect("the early stop is kept");
}

struct CloseAfterSend(Mutex<mpsc::Receiver<Command>>);

impl std::task::Wake for CloseAfterSend {
    fn wake(self: Arc<Self>) {
        self.0.lock().unwrap().close();
    }
}

#[test]
fn a_call_whose_command_lands_in_a_queue_that_just_closed_fails_at_once() {
    type Call = fn(&OrderRuntimeHandle) -> Result<()>;
    let calls: [Call; 4] = [
        |handle| handle.ledger_snapshot(None, None, None).map(drop),
        |handle| handle.cancel("X".into()),
        |handle| {
            let lookup = handle.lookup("client-1".into(), "CME".into(), "NQU6".into());
            lookup.map(drop)
        },
        |handle| handle.resume_submissions(1, 0).map(drop),
    ];
    for call in calls {
        let (mut handle, _next) = OrderRuntimeHandle::scripted(COMMAND_TIMEOUT);
        let (commands, receiver) = mpsc::channel(8);
        handle.commands = commands;
        let queue = Arc::new(CloseAfterSend(Mutex::new(receiver)));
        let waker = Arc::clone(&queue).into();
        let mut context = std::task::Context::from_waker(&waker);
        assert!(queue
            .0
            .lock()
            .unwrap()
            .poll_recv(&mut context)
            .is_pending());
        let (answer, answered) = std_mpsc::channel();
        thread::spawn(move || answer.send(call(&handle)));
        let error = answered
            .recv_timeout(Duration::from_secs(5))
            .expect("the call still waits")
            .unwrap_err();
        assert_eq!(error.to_string(), "Rithmic order runtime stopped");
        assert!(queue.0.lock().unwrap().try_recv().is_ok());
    }
}
