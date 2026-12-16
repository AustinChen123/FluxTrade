use super::super::{codec, config, market, protocol};
use super::tests::{assert_template, send_heartbeat_response, serve_handshake};
use futures_util::{SinkExt, StreamExt};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone, Copy)]
enum Tool {
    FrontMonth,
    LastTrade,
}

async fn scripted_run(
    tool: Tool,
    response: Option<Vec<u8>>,
    wait: Duration,
) -> (ResultKind, Duration) {
    tokio::time::timeout(Duration::from_secs(15), async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 60.0).await;
            send_heartbeat_response(&mut socket).await;
            let request = socket.next().await.unwrap().unwrap();
            assert_template(
                request,
                match tool {
                    Tool::FrontMonth => 113,
                    Tool::LastTrade => 100,
                },
            );
            if let Some(payload) = response {
                socket.send(Message::Binary(payload.into())).await.unwrap();
            }
            let logout_message = socket.next().await.unwrap().unwrap();
            assert_template(logout_message.clone(), 12);
            let logout_bytes = match logout_message {
                Message::Binary(bytes) => bytes,
                message => panic!("expected logout request, got {message:?}"),
            };
            let logout: protocol::RequestLogout = codec::decode(&logout_bytes).unwrap();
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
        let started = Instant::now();
        let result = match tool {
            Tool::FrontMonth => super::super::front_month_runtime::run(
                &profile.profile,
                "NQ",
                "CME",
                true,
                wait,
                None,
            )
            .await
            .map(ResultKind::Front)
            .map_err(|error| error.to_string()),
            Tool::LastTrade => {
                super::super::last_trade_snapshot::run(&profile.profile, "CME", "NQU6", wait)
                    .await
                    .map(ResultKind::Trade)
                    .map_err(|error| error.to_string())
            }
        };
        let elapsed = started.elapsed();
        server.await.unwrap();
        (result.unwrap_or_else(ResultKind::Error), elapsed)
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn front_month_stop_while_waiting_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    tokio::time::timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
        let (requested_tx, requested_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 60.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 113);
            requested_tx.send(()).unwrap();
            finish_logout(&mut socket).await;
        });
        let (tx, rx) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            super::super::front_month_runtime::run(
                &profile.profile,
                "NQ",
                "CME",
                true,
                Duration::from_secs(60),
                Some(rx),
            )
            .await
        });
        requested_rx.await.unwrap();
        let stopped_at = Instant::now();
        tx.send(true).unwrap();
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("interrupted by shutdown signal"));
        assert!(stopped_at.elapsed() <= super::LOGOUT_BUDGET + Duration::from_secs(1));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn front_month_stop_set_before_connect_sends_no_request() {
    let _guard = crate::process_guard::flock();
    tokio::time::timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 60.0).await;
            finish_logout(&mut socket).await;
        });
        let (tx, rx) = tokio::sync::watch::channel(true);
        drop(tx);
        let error = super::super::front_month_runtime::run(
            &profile.profile,
            "NQ",
            "CME",
            true,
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

async fn finish_logout(socket: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) {
    let message = socket.next().await.unwrap().unwrap();
    assert_template(message.clone(), 12);
    let Message::Binary(bytes) = message else {
        panic!("expected logout request")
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

enum ResultKind {
    Front(String),
    Trade(market::LastTradeUpdate),
    Error(String),
}

fn front_reply(valid: bool) -> Vec<u8> {
    codec::encode(&protocol::ResponseFrontMonthContract {
        template_id: 114,
        user_msg: vec!["front-month".into()],
        rp_code: vec![if valid { "0" } else { "9" }.into()],
        symbol: Some("NQ".into()),
        exchange: Some("CME".into()),
        trading_exchange: Some("CME".into()),
        trading_symbol: Some("NQU6".into()),
        is_front_month_symbol: Some(true),
        ..Default::default()
    })
    .unwrap()
}

fn trade_reply(valid: bool) -> Vec<u8> {
    codec::encode(&protocol::LastTrade {
        template_id: 150,
        exchange: Some(if valid { "CME" } else { "BAD" }.into()),
        symbol: Some("NQU6".into()),
        presence_bits: Some(1),
        trade_price: Some(29784.75),
        trade_size: Some(2),
        aggressor: Some(protocol::last_trade::TransactionType::Buy as i32),
        ssboe: Some(1_784_243_600),
        usecs: Some(123_456),
        is_snapshot: Some(true),
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
async fn front_month_success_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    match scripted_run(
        Tool::FrontMonth,
        Some(front_reply(true)),
        Duration::from_secs(5),
    )
    .await
    .0
    {
        ResultKind::Front(symbol) => assert_eq!(symbol, "NQU6"),
        _ => panic!("front-month success expected"),
    }
}

#[tokio::test]
async fn front_month_error_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    assert!(matches!(
        scripted_run(
            Tool::FrontMonth,
            Some(front_reply(false)),
            Duration::from_secs(5)
        )
        .await
        .0,
        ResultKind::Error(_)
    ));
}

#[tokio::test]
async fn front_month_timeout_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    let (result, elapsed) = scripted_run(Tool::FrontMonth, None, Duration::from_secs(1)).await;
    assert!(
        matches!(result, ResultKind::Error(error) if error.contains("Rithmic front-month request timed out"))
    );
    assert!(elapsed < Duration::from_secs(1) + super::LOGOUT_BUDGET + Duration::from_secs(1));
}

#[tokio::test]
async fn last_trade_success_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    match scripted_run(
        Tool::LastTrade,
        Some(trade_reply(true)),
        Duration::from_secs(5),
    )
    .await
    .0
    {
        ResultKind::Trade(trade) => {
            assert_eq!(trade.symbol, "NQU6");
            assert_eq!(trade.price.to_string(), "29784.75");
        }
        _ => panic!("LastTrade success expected"),
    }
}

#[tokio::test]
async fn last_trade_error_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    assert!(matches!(
        scripted_run(
            Tool::LastTrade,
            Some(trade_reply(false)),
            Duration::from_secs(5)
        )
        .await
        .0,
        ResultKind::Error(_)
    ));
}

#[tokio::test]
async fn last_trade_timeout_logs_out_then_closes() {
    let _guard = crate::process_guard::flock();
    let (result, elapsed) = scripted_run(Tool::LastTrade, None, Duration::from_secs(1)).await;
    assert!(
        matches!(result, ResultKind::Error(error) if error.contains("Rithmic LastTrade snapshot timed out"))
    );
    assert!(elapsed < Duration::from_secs(1) + super::LOGOUT_BUDGET + Duration::from_secs(1));
}
