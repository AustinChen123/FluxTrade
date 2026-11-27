use super::super::{codec, protocol};
use super::tests::{assert_template, login, serve_handshake};
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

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
    drop(connections);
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
async fn login_response_timeout_cancellation_settles_guard_once() {
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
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
        let _ = login.next().await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    });
    let result = tokio::time::timeout(
        Duration::from_millis(80),
        connect(&url, login(), Duration::from_secs(2)),
    )
    .await;
    if let Ok(Err(error)) = &result {
        panic!("connect failed before cancellation: {error:#}");
    }
    assert!(result.is_err());
    server.await.unwrap();
    let content = std::fs::read_to_string(&path).unwrap();
    assert_eq!(content.matches("\"event\":\"disconnect\"").count(), 1);
    assert_eq!(content.matches("\"event\":\"login_sent\"").count(), 1);
    assert_disconnect_sessions(&path, &[0]);
}

#[tokio::test]
async fn post_login_heartbeat_deadline_failure_settles_counted_guard_once() {
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { serve_handshake(&listener, 30.0).await });
    let result = connect(&url, login(), Duration::MAX).await;
    assert!(result.is_err());
    drop(server.await.unwrap());
    let content = std::fs::read_to_string(&path).unwrap();
    assert_eq!(content.matches("\"event\":\"login_ok\"").count(), 1);
    assert_eq!(content.matches("\"event\":\"disconnect\"").count(), 1);
    assert_disconnect_sessions(&path, &[0]);
}

#[tokio::test]
async fn initial_heartbeat_timeout_cancellation_after_login_ok_settles_guard_once() {
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { serve_handshake(&listener, 30.0).await });
    let reached_login_ok = std::sync::Arc::new(tokio::sync::Notify::new());
    super::super::login_ledger::pause_before_heartbeat_for_test(Some(reached_login_ok.clone()));
    let task = tokio::spawn(async move {
        tokio::time::timeout(
            Duration::from_millis(100),
            connect(&url, login(), Duration::from_secs(2)),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), reached_login_ok.notified())
        .await
        .unwrap();
    assert!(task.await.unwrap().is_err());
    super::super::login_ledger::pause_before_heartbeat_for_test(None);
    server.abort();
    let content = std::fs::read_to_string(&path).unwrap();
    assert_eq!(content.matches("\"event\":\"login_ok\"").count(), 1);
    assert_eq!(content.matches("\"event\":\"disconnect\"").count(), 1);
    assert_disconnect_sessions(&path, &[0]);
}

#[tokio::test]
async fn maintenance_after_login_connect_settles_guard_before_send() {
    use std::sync::{atomic::AtomicUsize, Arc};
    let (_temp, path) = ledger_path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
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
            let _socket = accept_async(stream).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let check_calls = calls.clone();
    let result = connect_with_maintenance_guard(
        &url,
        login(),
        Duration::from_secs(2),
        Arc::new(move || check_calls.fetch_add(1, Ordering::SeqCst) == 5),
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
}

#[tokio::test]
async fn ledger_disabled_and_unwritable_have_identical_connect_result() {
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
