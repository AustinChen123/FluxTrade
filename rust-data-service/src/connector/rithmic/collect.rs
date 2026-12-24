use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::json;
use tokio::sync::watch;
use tracing::warn;

use super::lake::Lake;
use super::transport::{
    self, ConnectionPreparation, PayloadOutcome, ReconnectBackoffs, ReconnectPolicy,
    ReconnectRuntimeConfig, RetryCause,
};
use super::{codec, config, front_month, protocol, session};

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

const SUBSCRIBED_BITS: [protocol::request_market_data_update::UpdateBits; 2] = [
    protocol::request_market_data_update::UpdateBits::LastTrade,
    protocol::request_market_data_update::UpdateBits::Bbo,
];

#[derive(clap::Args)]
pub(crate) struct Contracts {
    #[arg(long)]
    pub nq: String,
    #[arg(long)]
    pub mnq: String,
    #[arg(long)]
    pub es: String,
    #[arg(long)]
    pub mes: String,
    #[arg(long)]
    pub gc: String,
    #[arg(long)]
    pub mgc: String,
    #[arg(long)]
    pub mnq_depth: bool,
}

impl Contracts {
    fn dated(&self) -> [(&'static str, &'static str, &str); 6] {
        [
            ("NQ", "CME", &self.nq),
            ("MNQ", "CME", &self.mnq),
            ("ES", "CME", &self.es),
            ("MES", "CME", &self.mes),
            ("GC", "COMEX", &self.gc),
            ("MGC", "COMEX", &self.mgc),
        ]
    }
}

fn startup_payloads(contracts: &Contracts) -> Result<Vec<Vec<u8>>> {
    let mut payloads = Vec::new();
    for (root, exchange, _) in contracts.dated() {
        payloads.push(front_month::request_with_updates(
            root, root, exchange, true,
        )?);
    }
    for (_, exchange, symbol) in contracts.dated() {
        for bit in SUBSCRIBED_BITS {
            payloads.push(codec::encode(&protocol::RequestMarketDataUpdate {
                template_id: 100,
                user_msg: vec![format!("{symbol}:{}", bit as i32)],
                symbol: Some(symbol.to_string()),
                exchange: Some(exchange.to_string()),
                request: Some(protocol::request_market_data_update::Request::Subscribe as i32),
                update_bits: Some(bit as u32),
            })?);
        }
    }
    if contracts.mnq_depth {
        payloads.push(codec::encode(&protocol::RequestDepthByOrderUpdates {
            template_id: 117,
            user_msg: vec![contracts.mnq.clone()],
            request: Some(protocol::request_depth_by_order_updates::Request::Subscribe as i32),
            symbol: Some(contracts.mnq.clone()),
            exchange: Some("CME".into()),
            depth_price: None,
        })?);
        payloads.push(codec::encode(&protocol::RequestDepthByOrderSnapshot {
            template_id: 115,
            user_msg: vec![contracts.mnq.clone()],
            symbol: Some(contracts.mnq.clone()),
            exchange: Some("CME".into()),
            depth_price: None,
        })?);
    }
    Ok(payloads)
}

fn concern(payload: &[u8], contracts: &Contracts) -> Result<Option<String>> {
    let template = codec::template_id(payload)?;
    let root = match template {
        150 | 151 => return Ok(None),
        160 | 161 if contracts.mnq_depth => return Ok(None),
        116 if contracts.mnq_depth => {
            let response: protocol::ResponseDepthByOrderSnapshot = codec::decode(payload)?;
            if !response.rp_code.is_empty() {
                session::ensure_success(&response.rp_code).with_context(|| {
                    format!(
                        "Rithmic depth snapshot {} denied: {:?}",
                        response.user_msg.join(","),
                        response.rp_code
                    )
                })?;
            }
            return Ok(None);
        }
        118 if contracts.mnq_depth => {
            let response: protocol::ResponseDepthByOrderUpdates = codec::decode(payload)?;
            session::ensure_success(&response.rp_code).with_context(|| {
                format!(
                    "Rithmic depth subscription {} denied: {:?}",
                    response.user_msg.join(","),
                    response.rp_code
                )
            })?;
            return Ok(None);
        }
        101 => {
            let response: protocol::ResponseMarketDataUpdate = codec::decode(payload)?;
            session::ensure_success(&response.rp_code).with_context(|| {
                format!(
                    "Rithmic subscription {} denied: {:?}",
                    response.user_msg.join(","),
                    response.rp_code
                )
            })?;
            return Ok(None);
        }
        75 => {
            let reject: protocol::Reject = codec::decode(payload)?;
            return Ok(Some(format!(
                "Rithmic rejected a request: {} {:?}",
                reject.user_msg.join(","),
                reject.rp_code
            )));
        }
        114 => codec::decode::<protocol::ResponseFrontMonthContract>(payload)?
            .user_msg
            .into_iter()
            .next(),
        159 => codec::decode::<protocol::FrontMonthContractUpdate>(payload)?.symbol,
        other => return Ok(Some(format!("unknown Rithmic template {other}"))),
    };
    let Some((root, exchange, configured)) = contracts
        .dated()
        .into_iter()
        .find(|(product, _, _)| Some(*product) == root.as_deref())
    else {
        return Ok(Some(format!(
            "Rithmic front-month answer for an unrequested product {root:?}"
        )));
    };
    let event = front_month::decode_live_event(payload, root, root, exchange, configured)
        .with_context(|| format!("Rithmic front month of {root} is not confirmed"))?;
    Ok(match event {
        Some(front_month::FrontMonthEvent::RolloverRequired(front)) => Some(format!(
            "Rithmic front month of {root} is {front}, not the configured {configured}"
        )),
        _ => None,
    })
}

fn handle_frame(lake: &Lake, contracts: &Contracts, payload: Vec<u8>) -> Result<PayloadOutcome> {
    match concern(&payload, contracts) {
        Ok(None) => {}
        Ok(Some(text)) => warn!("{text}"),
        Err(error) => warn!("{error:#}"),
    }
    let outcome = if matches!(codec::template_id(&payload), Ok(150 | 151)) {
        PayloadOutcome::RuntimeVerified
    } else {
        PayloadOutcome::Handled
    };
    lake.frame(payload).context("Rithmic frame not recorded")?;
    Ok(outcome)
}

pub(crate) async fn run(
    profile: &str,
    contracts: Contracts,
    lake_dir: PathBuf,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    let policy = ReconnectPolicy::new(INITIAL_BACKOFF, MAX_BACKOFF)?;
    let lake = Lake::open(lake_dir);
    let maintenance_poll = transport::MAINTENANCE_POLL_DELAY;
    record(
        profile,
        &contracts,
        lake,
        policy,
        maintenance_poll,
        Utc::now,
        stop,
    )
    .await
}

async fn record<N>(
    profile: &str,
    contracts: &Contracts,
    lake: Lake,
    policy: ReconnectPolicy,
    maintenance_poll: Duration,
    clock: N,
    mut stop: watch::Receiver<bool>,
) -> Result<()>
where
    N: Fn() -> DateTime<Utc> + Clone + Send + Sync + 'static,
{
    let runtime = config::load(profile, session::Plant::Ticker)?;
    let startup = startup_payloads(contracts)?;
    let up = AtomicBool::new(false);
    let down = || -> std::io::Result<()> {
        if up.swap(false, Ordering::SeqCst) {
            lake.event(&json!({"event": "down"}))?;
        }
        Ok(())
    };
    lake.event(&json!({
        "event": "run_start",
        "run_id": lake.run_id(),
        "version": env!("CARGO_PKG_VERSION"),
    }))?;
    let mut backoffs = ReconnectBackoffs::new(policy);
    loop {
        let result = transport::run_with_reconnect(
            &runtime.url,
            runtime.login.clone().with_full_quotes(),
            startup.clone(),
            |preparation| {
                match preparation {
                    ConnectionPreparation::Startup => {
                        up.store(true, Ordering::SeqCst);
                        lake.event(&json!({"event": "up"}))?;
                        for (_, _, symbol) in contracts.dated() {
                            for bit in SUBSCRIBED_BITS {
                                lake.event(&json!({
                                    "event": "subscribe",
                                    "symbol": symbol,
                                    "bit": bit as i32,
                                }))?;
                            }
                        }
                        if contracts.mnq_depth {
                            lake.event(&json!({
                                "event": "subscribe_depth",
                                "symbol": contracts.mnq,
                            }))?;
                        }
                    }
                    ConnectionPreparation::Retry => down()?,
                }
                Ok(())
            },
            |payload| handle_frame(&lake, contracts, payload),
            ReconnectRuntimeConfig::new(RESPONSE_TIMEOUT, policy, clock.clone())
                .with_maintenance_poll_delay(maintenance_poll)
                .without_verification_budget()
                .with_stop(stop.clone()),
        )
        .await;
        let Err(error) = result else { break };
        down()?;
        let text = format!("{error:#}");
        warn!(error = %text, "Rithmic collector session failed; retrying");
        lake.event(&json!({"event": "session_error", "text": text}))?;
        tokio::select! {
            () = tokio::time::sleep(backoffs.next_delay(RetryCause::Transport)) => {}
            _ = stop.wait_for(|stopped| *stopped) => break,
        }
    }
    lake.event(&json!({"event": "run_stop"}))?;
    tokio::task::spawn_blocking(move || lake.close())
        .await?
        .map_err(|_| anyhow!("lake writer panicked"))
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Instant;

    use futures_util::{SinkExt, StreamExt};
    use serde_json::Value;
    use tempfile::tempdir;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;
    use tokio_tungstenite::{accept_async, tungstenite::Message, WebSocketStream};

    use super::super::lake::tests::read_run;
    use super::*;

    type Socket = WebSocketStream<TcpStream>;

    async fn send(socket: &mut Socket, payload: Vec<u8>) {
        socket.send(Message::Binary(payload.into())).await.unwrap();
    }

    async fn receive(socket: &mut Socket) -> Vec<u8> {
        match socket.next().await.unwrap().unwrap() {
            Message::Binary(payload) => payload.to_vec(),
            other => panic!("expected a binary message, got {other:?}"),
        }
    }

    async fn receive_login(listener: &TcpListener) -> Socket {
        let (stream, _) = listener.accept().await.unwrap();
        let mut discovery = accept_async(stream).await.unwrap();
        assert_eq!(
            codec::template_id(&receive(&mut discovery).await).unwrap(),
            16
        );
        let info = protocol::ResponseRithmicSystemInfo {
            template_id: 17,
            rp_code: vec!["0".into()],
            system_name: vec!["test-system".into()],
            has_aggregated_quotes: vec![true],
            ..Default::default()
        };
        send(&mut discovery, codec::encode(&info).unwrap()).await;

        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let login: protocol::RequestLogin = codec::decode(&receive(&mut socket).await).unwrap();
        assert_eq!((login.template_id, login.infra_type), (10, Some(1)));
        assert_eq!(login.aggregated_quotes, Some(false));
        socket
    }

    async fn serve_session(listener: &TcpListener) -> Socket {
        let mut socket = receive_login(listener).await;
        let accepted = protocol::ResponseLogin {
            template_id: 11,
            rp_code: vec!["0".into()],
            heartbeat_interval: Some(30.0),
            ..Default::default()
        };
        send(&mut socket, codec::encode(&accepted).unwrap()).await;
        assert_eq!(codec::template_id(&receive(&mut socket).await).unwrap(), 18);
        send(&mut socket, bare(19)).await;
        let mut startup = Vec::new();
        for _ in 0..18 {
            startup.push(receive(&mut socket).await);
        }
        assert_eq!(startup, startup_payloads(&contracts()).unwrap());
        socket
    }

    fn market_frames(volume: u64) -> Vec<Vec<u8>> {
        let mut frames = Vec::new();
        for (root, exchange, symbol) in contracts().dated() {
            frames.push(
                codec::encode(&protocol::ResponseFrontMonthContract {
                    template_id: 114,
                    user_msg: vec![root.into()],
                    rp_code: vec!["0".into()],
                    symbol: Some(root.into()),
                    exchange: Some(exchange.into()),
                    is_front_month_symbol: Some(true),
                    trading_symbol: Some(symbol.into()),
                    trading_exchange: Some(exchange.into()),
                    ..Default::default()
                })
                .unwrap(),
            );
            frames.push(subscription_response(&format!("{symbol}:1"), "0"));
            frames.push(subscription_response(&format!("{symbol}:2"), "0"));
        }
        for (_, _, symbol) in contracts().dated() {
            let trade = |is_snapshot: bool, volume: u64| {
                codec::encode(&protocol::LastTrade {
                    template_id: 150,
                    symbol: Some(symbol.into()),
                    presence_bits: Some(9),
                    is_snapshot: Some(is_snapshot),
                    trade_size: Some(2),
                    volume: Some(volume),
                    ..Default::default()
                })
                .unwrap()
            };
            let quote = protocol::BestBidOffer {
                template_id: 151,
                symbol: Some(symbol.into()),
                presence_bits: Some(3),
                ..Default::default()
            };
            frames.push(trade(true, volume));
            frames.push(codec::encode(&quote).unwrap());
            frames.push(trade(false, volume + 2));
        }
        frames
    }

    async fn confirm_logout(socket: &mut Socket) {
        assert_eq!(codec::template_id(&receive(socket).await).unwrap(), 12);
        let logout = protocol::ResponseLogout {
            template_id: 13,
            rp_code: vec!["0".into()],
            ..Default::default()
        };
        send(socket, codec::encode(&logout).unwrap()).await;
        assert!(matches!(
            socket.next().await.unwrap().unwrap(),
            Message::Close(_)
        ));
    }

    fn open_clock() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-09-21T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    async fn local_profile() -> (TcpListener, config::TestProfile) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
        (listener, profile)
    }

    async fn record_against<F>(
        profile: &config::TestProfile,
        lake: Lake,
        backoff: Duration,
        stop: watch::Receiver<bool>,
        server: F,
    ) -> Result<()>
    where
        F: std::future::Future<Output = ()>,
    {
        let contracts = contracts();
        let policy = ReconnectPolicy::new(backoff, backoff).unwrap();
        let recording = record(
            &profile.profile,
            &contracts,
            lake,
            policy,
            transport::MAINTENANCE_POLL_DELAY,
            open_clock,
            stop,
        );
        timeout(Duration::from_secs(30), async {
            tokio::join!(recording, server).0
        })
        .await
        .expect("the collector or the scripted server hung")
    }

    fn events(root: &Path, run_id: &str) -> Vec<Value> {
        read_run(root, run_id)
            .into_iter()
            .filter(|record| record.kind == 1)
            .map(|record| serde_json::from_slice(&record.body).unwrap())
            .collect()
    }

    fn names(events: &[Value]) -> Vec<&str> {
        events
            .iter()
            .map(|event| event["event"].as_str().unwrap())
            .filter(|name| *name != "subscribe")
            .collect()
    }

    #[tokio::test]
    async fn disconnect_is_a_visible_gap_and_resubscribes() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let root = std::env::var_os("COLLECT_TEST_LAKE_DIR")
            .map_or_else(|| temp.path().to_path_buf(), PathBuf::from);
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(root.clone());
        let run_id = lake.run_id().to_owned();
        let (stop_tx, stop) = watch::channel(false);
        let backoff = Duration::from_millis(500);
        let server = async {
            let mut socket = serve_session(&listener).await;
            for frame in market_frames(100) {
                send(&mut socket, frame).await;
            }
            send(&mut socket, vec![0xff]).await;
            confirm_logout(&mut socket).await;
            drop(socket);
            let lost = Instant::now();
            let mut socket = serve_session(&listener).await;
            assert!(lost.elapsed() >= backoff, "no wait between tries");
            for frame in market_frames(200) {
                send(&mut socket, frame).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            stop_tx.send(true).unwrap();
            confirm_logout(&mut socket).await;
        };
        record_against(&profile, lake, backoff, stop, server)
            .await
            .unwrap();

        let events = events(&root, &run_id);
        assert_eq!(
            names(&events),
            ["run_start", "up", "down", "session_error", "up", "run_stop"]
        );
        let subscribed: Vec<_> = events
            .iter()
            .filter(|event| event["event"] == "subscribe")
            .map(|event| format!("{}:{}", event["symbol"].as_str().unwrap(), event["bit"]))
            .collect();
        let expected: Vec<_> = ["NQH7", "MNQH7", "ESH7", "MESH7", "GCG7", "MGCG7"]
            .iter()
            .flat_map(|symbol| [format!("{symbol}:1"), format!("{symbol}:2")])
            .collect();
        assert_eq!(subscribed, [expected.clone(), expected].concat());
        let frames: Vec<_> = read_run(&root, &run_id)
            .into_iter()
            .filter(|record| record.kind == 0)
            .map(|record| record.body)
            .collect();
        assert_eq!(frames, [market_frames(100), market_frames(200)].concat());
    }

    #[tokio::test]
    async fn dropped_socket_is_a_visible_gap() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(temp.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let (stop_tx, stop) = watch::channel(false);
        let backoff = Duration::from_millis(500);
        let server = async {
            drop(serve_session(&listener).await);
            assert!(
                timeout(Duration::from_millis(800), listener.accept())
                    .await
                    .is_err(),
                "a new connection during the residual"
            );
            stop_tx.send(true).unwrap();
        };
        record_against(&profile, lake, backoff, stop, server)
            .await
            .unwrap();

        let events: Vec<_> = read_run(temp.path(), &run_id)
            .into_iter()
            .filter(|record| record.kind == 1)
            .map(|record| {
                let event: Value = serde_json::from_slice(&record.body).unwrap();
                (event, record.ts_recv_ns)
            })
            .collect();
        let at = |name: &str| {
            let found: Vec<_> = events
                .iter()
                .filter(|(event, _)| event["event"] == name)
                .map(|(_, at)| *at)
                .collect();
            found
        };
        assert_eq!((at("up").len(), at("down").len()), (1, 1));
        let refused = at("session_error")[0];
        assert!(
            refused - at("down")[0] >= backoff.as_nanos() as i64,
            "the gap starts at the loss, not at the refusal"
        );
        assert_eq!(events.last().unwrap().0["event"], "run_stop");
    }

    #[tokio::test]
    async fn collector_logs_in_to_ticker_only_and_stop_logs_out() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(temp.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let (stop_tx, stop) = watch::channel(false);
        let server = async {
            let mut socket = serve_session(&listener).await;
            stop_tx.send(true).unwrap();
            confirm_logout(&mut socket).await;
        };
        record_against(&profile, lake, Duration::from_millis(10), stop, server)
            .await
            .unwrap();

        assert_eq!(
            names(&events(temp.path(), &run_id)),
            ["run_start", "up", "run_stop"]
        );
    }

    #[tokio::test]
    async fn forced_logout_keeps_process_alive_and_obeys_registry() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(temp.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let (stop_tx, stop) = watch::channel(false);
        let server = async {
            let mut socket = serve_session(&listener).await;
            let forced = protocol::ForcedLogout {
                template_id: 77,
                ..Default::default()
            };
            send(&mut socket, codec::encode(&forced).unwrap()).await;
            drop(socket);
            assert!(
                timeout(Duration::from_millis(500), listener.accept())
                    .await
                    .is_err(),
                "a new connection during the residual"
            );
            stop_tx.send(true).unwrap();
        };
        record_against(&profile, lake, Duration::from_millis(50), stop, server)
            .await
            .unwrap();

        let events = events(temp.path(), &run_id);
        let names = names(&events);
        let (first, rest) = names.split_at(4);
        assert_eq!(first, ["run_start", "up", "down", "session_error"]);
        let (last, refusals) = rest.split_last().unwrap();
        assert_eq!(*last, "run_stop");
        assert!(!refusals.is_empty(), "the registry was not asked again");
        assert!(refusals.iter().all(|name| *name == "session_error"));
    }

    fn gated_clock(
        closed: &Arc<AtomicBool>,
    ) -> impl Fn() -> DateTime<Utc> + Clone + Send + Sync + 'static {
        let closed = Arc::clone(closed);
        move || {
            if closed.load(Ordering::SeqCst) {
                DateTime::parse_from_rfc3339("2026-09-19T16:00:00Z")
                    .unwrap()
                    .with_timezone(&Utc)
            } else {
                open_clock()
            }
        }
    }

    const TEST_POLL: Duration = Duration::from_millis(600);

    async fn five_failures_then_serve(listener: &TcpListener) -> Socket {
        timeout(Duration::from_secs(5), async {
            for _ in 0..5 {
                drop(listener.accept().await.unwrap());
            }
            serve_session(listener).await
        })
        .await
        .expect("the collector stopped trying while open")
    }

    #[tokio::test]
    async fn collector_records_again_after_five_failures_at_a_break() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(temp.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let (stop_tx, stop) = watch::channel(false);
        let closed = Arc::new(AtomicBool::new(false));
        let contracts = contracts();
        let policy =
            ReconnectPolicy::new(Duration::from_millis(10), Duration::from_millis(10)).unwrap();
        let recording = record(
            &profile.profile,
            &contracts,
            lake,
            policy,
            TEST_POLL,
            gated_clock(&closed),
            stop,
        );
        let server = async {
            let mut socket = serve_session(&listener).await;
            closed.store(true, Ordering::SeqCst);
            send(&mut socket, bare(150)).await;
            confirm_logout(&mut socket).await;
            drop(socket);
            assert!(
                timeout(TEST_POLL * 2, listener.accept()).await.is_err(),
                "a connection while closed"
            );
            closed.store(false, Ordering::SeqCst);
            let mut socket = five_failures_then_serve(&listener).await;
            for frame in market_frames(200) {
                send(&mut socket, frame).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            stop_tx.send(true).unwrap();
            confirm_logout(&mut socket).await;
        };
        let (result, ()) = timeout(Duration::from_secs(30), async {
            tokio::join!(recording, server)
        })
        .await
        .expect("the collector or the scripted server hung");
        result.unwrap();

        let recorded: Vec<_> = read_run(temp.path(), &run_id)
            .into_iter()
            .filter(|record| record.kind == 0)
            .map(|record| record.body)
            .collect();
        assert!(recorded.ends_with(&market_frames(200)));
    }

    #[tokio::test]
    async fn collector_started_while_closed_records_from_the_next_open() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(temp.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let (stop_tx, stop) = watch::channel(false);
        let closed = Arc::new(AtomicBool::new(true));
        let contracts = contracts();
        let policy =
            ReconnectPolicy::new(Duration::from_millis(10), Duration::from_millis(10)).unwrap();
        let recording = record(
            &profile.profile,
            &contracts,
            lake,
            policy,
            TEST_POLL,
            gated_clock(&closed),
            stop,
        );
        let server = async {
            assert!(
                timeout(TEST_POLL * 2, listener.accept()).await.is_err(),
                "a connection while closed"
            );
            closed.store(false, Ordering::SeqCst);
            let mut socket = five_failures_then_serve(&listener).await;
            for frame in market_frames(100) {
                send(&mut socket, frame).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            stop_tx.send(true).unwrap();
            confirm_logout(&mut socket).await;
        };
        let (result, ()) = timeout(Duration::from_secs(30), async {
            tokio::join!(recording, server)
        })
        .await
        .expect("the collector or the scripted server hung");
        result.unwrap();

        let recorded: Vec<_> = read_run(temp.path(), &run_id)
            .into_iter()
            .filter(|record| record.kind == 0)
            .map(|record| record.body)
            .collect();
        assert_eq!(recorded, market_frames(100));
    }

    #[tokio::test]
    async fn collector_failures_at_an_open_never_pass_the_login_quota() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(temp.path().to_path_buf());
        let (stop_tx, stop) = watch::channel(false);
        let closed = Arc::new(AtomicBool::new(true));
        let contracts = contracts();
        let policy =
            ReconnectPolicy::new(Duration::from_millis(10), Duration::from_millis(10)).unwrap();
        let recording = record(
            &profile.profile,
            &contracts,
            lake,
            policy,
            TEST_POLL,
            gated_clock(&closed),
            stop,
        );
        let server = async {
            closed.store(false, Ordering::SeqCst);
            let mut socket = five_failures_then_serve(&listener).await;
            for login in 1..=4 {
                send(&mut socket, vec![0xff]).await;
                confirm_logout(&mut socket).await;
                drop(socket);
                if login == 4 {
                    break;
                }
                socket = timeout(Duration::from_secs(5), serve_session(&listener))
                    .await
                    .expect("no login inside the quota");
            }
            assert!(
                timeout(TEST_POLL * 2, listener.accept()).await.is_err(),
                "a connection past the login quota"
            );
            assert!(!stop_tx.is_closed(), "the collector exited");
            stop_tx.send(true).unwrap();
        };
        let (result, ()) = timeout(Duration::from_secs(30), async {
            tokio::join!(recording, server)
        })
        .await
        .expect("the collector or the scripted server hung");
        result.unwrap();
    }

    #[tokio::test]
    async fn collector_sends_no_second_login_after_a_lost_or_refused_one() {
        let _guard = crate::process_guard::flock();
        for refusal in [None, Some("13")] {
            let temp = tempdir().unwrap();
            let (listener, profile) = local_profile().await;
            let lake = Lake::open(temp.path().to_path_buf());
            let run_id = lake.run_id().to_owned();
            let (stop_tx, stop) = watch::channel(false);
            let server = async {
                let mut socket = receive_login(&listener).await;
                if let Some(code) = refusal {
                    let refused = protocol::ResponseLogin {
                        template_id: 11,
                        rp_code: vec![code.into()],
                        ..Default::default()
                    };
                    send(&mut socket, codec::encode(&refused).unwrap()).await;
                }
                drop(socket);
                assert!(
                    timeout(Duration::from_millis(500), listener.accept())
                        .await
                        .is_err(),
                    "a second login after {refusal:?}"
                );
                assert!(!stop_tx.is_closed(), "the collector exited");
                stop_tx.send(true).unwrap();
            };
            record_against(&profile, lake, Duration::from_millis(10), stop, server)
                .await
                .unwrap();

            let events = events(temp.path(), &run_id);
            let last = events
                .iter()
                .rev()
                .find(|event| event["event"] == "session_error")
                .expect("no retry was recorded");
            assert_eq!(
                last["text"].as_str().unwrap().contains("latched"),
                refusal.is_some(),
                "{last}"
            );
        }
    }

    async fn force_logout(listener: &TcpListener) {
        let mut socket = serve_session(listener).await;
        let forced = protocol::ForcedLogout {
            template_id: 77,
            ..Default::default()
        };
        send(&mut socket, codec::encode(&forced).unwrap()).await;
    }

    #[tokio::test]
    async fn retry_wait_keeps_growing_between_failed_sessions() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(temp.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let (stop_tx, stop) = watch::channel(false);
        let contracts = contracts();
        let policy =
            ReconnectPolicy::new(Duration::from_millis(50), Duration::from_secs(10)).unwrap();
        let recording = record(
            &profile.profile,
            &contracts,
            lake,
            policy,
            TEST_POLL,
            open_clock,
            stop,
        );
        let server = async {
            force_logout(&listener).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
            stop_tx.send(true).unwrap();
        };
        let (result, ()) = tokio::join!(recording, server);
        result.unwrap();

        let errors = names(&events(temp.path(), &run_id))
            .iter()
            .filter(|name| **name == "session_error")
            .count();
        assert!(errors < 10, "{errors} tries in one second");
    }

    #[tokio::test]
    async fn stop_during_backoff_wait_is_immediate() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(temp.path().to_path_buf());
        let (stop_tx, stop) = watch::channel(false);
        let sent = std::cell::Cell::new(Instant::now());
        let server = async {
            force_logout(&listener).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            sent.set(Instant::now());
            stop_tx.send(true).unwrap();
        };
        record_against(&profile, lake, Duration::from_secs(20), stop, server)
            .await
            .unwrap();
        assert!(sent.get().elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn stop_closes_the_lake_off_the_runtime() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let root = temp.path().join("missing");
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(root.clone());
        let (stop_tx, stop) = watch::channel(false);
        let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let ticker_ticks = Arc::clone(&ticks);
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(10)).await;
                ticker_ticks.fetch_add(1, Ordering::SeqCst);
            }
        });
        let at_logout = std::cell::Cell::new(0);
        let server = async {
            let mut socket = serve_session(&listener).await;
            stop_tx.send(true).unwrap();
            confirm_logout(&mut socket).await;
            at_logout.set(ticks.load(Ordering::SeqCst));
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(500));
                std::fs::create_dir(root).unwrap();
            });
        };
        record_against(&profile, lake, Duration::from_millis(10), stop, server)
            .await
            .unwrap();
        ticker.abort();
        assert!(ticks.load(Ordering::SeqCst) - at_logout.get() >= 10);
    }

    #[tokio::test]
    async fn dead_writer_exits_with_error() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::with_dead_writer(temp.path().to_path_buf());
        let (_stop_tx, stop) = watch::channel(false);
        let server = async {
            let mut socket = serve_session(&listener).await;
            tokio::time::sleep(Duration::from_millis(1500)).await;
            send(&mut socket, bare(150)).await;
            confirm_logout(&mut socket).await;
        };
        let error = record_against(&profile, lake, Duration::from_millis(10), stop, server)
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("lake writer is gone"),
            "{error:#}"
        );
    }

    #[test]
    fn collector_needs_no_redis_or_database() {
        for source in [include_str!("collect.rs"), include_str!("lake.rs")] {
            let (production, _) = source.split_once("mod tests {").unwrap();
            for forbidden in ["crate::", "redis", "sqlx"] {
                assert!(!production.contains(forbidden), "{forbidden}");
            }
            for used in production.split("use super::").skip(1) {
                let statement = used.split(';').next().unwrap();
                let modules: Vec<_> = match statement.strip_prefix('{') {
                    Some(group) => group.trim_end_matches('}').split(',').collect(),
                    None => vec![statement],
                };
                for module in modules {
                    let module = module.split("::").next().unwrap().trim();
                    assert!(
                        [
                            "",
                            "codec",
                            "config",
                            "front_month",
                            "lake",
                            "protocol",
                            "session",
                            "transport",
                        ]
                        .contains(&module),
                        "{module}"
                    );
                }
            }
        }
    }

    fn contracts() -> Contracts {
        Contracts {
            nq: "NQH7".into(),
            mnq: "MNQH7".into(),
            es: "ESH7".into(),
            mes: "MESH7".into(),
            gc: "GCG7".into(),
            mgc: "MGCG7".into(),
            mnq_depth: false,
        }
    }

    fn front_month(request_key: &str, root: &str, symbol: &str) -> Vec<u8> {
        codec::encode(&protocol::ResponseFrontMonthContract {
            template_id: 114,
            user_msg: vec![request_key.into()],
            rp_code: vec!["0".into()],
            symbol: Some(root.into()),
            exchange: Some("CME".into()),
            is_front_month_symbol: Some(true),
            trading_symbol: Some(symbol.into()),
            trading_exchange: Some("CME".into()),
            ..Default::default()
        })
        .unwrap()
    }

    fn front_month_update(root: &str, symbol: &str) -> Vec<u8> {
        codec::encode(&protocol::FrontMonthContractUpdate {
            template_id: 159,
            symbol: Some(root.into()),
            exchange: Some("CME".into()),
            is_front_month_symbol: Some(true),
            trading_symbol: Some(symbol.into()),
            trading_exchange: Some("CME".into()),
            ..Default::default()
        })
        .unwrap()
    }

    fn subscription_response(user_msg: &str, code: &str) -> Vec<u8> {
        codec::encode(&protocol::ResponseMarketDataUpdate {
            template_id: 101,
            user_msg: vec![user_msg.into()],
            rp_code: vec![code.into()],
        })
        .unwrap()
    }

    fn depth_frame(template_id: i32, user_msg: &str, rp_code: &[&str]) -> Vec<u8> {
        codec::encode(&protocol::ResponseDepthByOrderUpdates {
            template_id,
            user_msg: vec![user_msg.into()],
            rp_code: rp_code.iter().map(|code| code.to_string()).collect(),
        })
        .unwrap()
    }

    async fn receive_depth_requests(socket: &mut Socket) {
        let updates: protocol::RequestDepthByOrderUpdates =
            codec::decode(&receive(socket).await).unwrap();
        assert_eq!(
            (updates.template_id, updates.request, updates.depth_price),
            (117, Some(1), None)
        );
        assert_eq!(updates.symbol.as_deref(), Some("MNQH7"));
        assert_eq!(updates.exchange.as_deref(), Some("CME"));
        let snapshot: protocol::RequestDepthByOrderSnapshot =
            codec::decode(&receive(socket).await).unwrap();
        assert_eq!((snapshot.template_id, snapshot.depth_price), (115, None));
        assert_eq!(snapshot.symbol.as_deref(), Some("MNQH7"));
        assert_eq!(snapshot.exchange.as_deref(), Some("CME"));
    }

    #[tokio::test]
    async fn mnq_depth_is_recorded_raw_resubscribed_and_a_denial_keeps_the_session() {
        let _guard = crate::process_guard::flock();
        let temp = tempdir().unwrap();
        let (listener, profile) = local_profile().await;
        let lake = Lake::open(temp.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let (stop_tx, stop) = watch::channel(false);
        let contracts = Contracts {
            mnq_depth: true,
            ..contracts()
        };
        let backoff = Duration::from_millis(10);
        let granted = [
            depth_frame(118, "updates", &["0"]),
            depth_frame(116, "row", &[]),
            depth_frame(160, "first", &[]),
            depth_frame(116, "end", &["0"]),
            depth_frame(161, "event", &[]),
            depth_frame(160, "second", &[]),
        ];
        let denied = depth_frame(118, "denied", &["13"]);
        let after_denial = market_frames(200);
        let server = async {
            let mut socket = serve_session(&listener).await;
            receive_depth_requests(&mut socket).await;
            for frame in &granted {
                send(&mut socket, frame.clone()).await;
            }
            send(&mut socket, vec![0xff]).await;
            confirm_logout(&mut socket).await;
            drop(socket);
            let mut socket = serve_session(&listener).await;
            receive_depth_requests(&mut socket).await;
            send(&mut socket, denied.clone()).await;
            for frame in &after_denial {
                send(&mut socket, frame.clone()).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            stop_tx.send(true).unwrap();
            confirm_logout(&mut socket).await;
        };
        let recording = record(
            &profile.profile,
            &contracts,
            lake,
            ReconnectPolicy::new(backoff, backoff).unwrap(),
            transport::MAINTENANCE_POLL_DELAY,
            open_clock,
            stop,
        );
        timeout(Duration::from_secs(30), async {
            tokio::join!(recording, server).0
        })
        .await
        .expect("the collector or the scripted server hung")
        .unwrap();

        let mut expected = granted.to_vec();
        expected.push(denied);
        expected.extend(after_denial);
        let recorded: Vec<_> = read_run(temp.path(), &run_id)
            .into_iter()
            .filter(|record| record.kind != 1)
            .map(|record| record.body)
            .collect();
        assert_eq!(recorded, expected);
        let events = events(temp.path(), &run_id);
        assert_eq!(
            names(&events),
            [
                "run_start",
                "up",
                "subscribe_depth",
                "down",
                "session_error",
                "up",
                "subscribe_depth",
                "run_stop"
            ]
        );
        assert!(events
            .iter()
            .filter(|event| event["event"] == "subscribe_depth")
            .all(|event| event["symbol"] == "MNQH7"));
    }

    #[test]
    fn depth_templates_are_known_only_with_the_flag() {
        let on = Contracts {
            mnq_depth: true,
            ..contracts()
        };
        for quiet in [
            depth_frame(116, "row", &[]),
            depth_frame(116, "end", &["0"]),
            depth_frame(118, "updates", &["0"]),
            depth_frame(160, "first", &[]),
            depth_frame(161, "event", &[]),
        ] {
            assert_eq!(concern(&quiet, &on).unwrap(), None);
            let off = concern(&quiet, &contracts()).unwrap().unwrap();
            assert!(off.contains("unknown Rithmic template"), "{off}");
        }
        for template in [116, 118] {
            let denied = depth_frame(template, "MNQH7", &["13"]);
            let error = format!("{:#}", concern(&denied, &on).unwrap_err());
            assert!(error.contains("MNQH7 denied"), "{error}");
        }
    }

    fn bare(template_id: i32) -> Vec<u8> {
        codec::encode(&protocol::ResponseHeartbeat {
            template_id,
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn startup_subscribes_six_contracts_with_both_bits() {
        let payloads = startup_payloads(&contracts()).unwrap();
        assert_eq!(payloads.len(), 18);
        let front: Vec<_> = payloads[..6]
            .iter()
            .map(|payload| {
                let request: protocol::RequestFrontMonthContract = codec::decode(payload).unwrap();
                assert_eq!(request.template_id, 113);
                assert_eq!(request.need_updates, Some(true));
                (
                    request.user_msg.join(","),
                    request.symbol.unwrap(),
                    request.exchange.unwrap(),
                )
            })
            .collect();
        let expected = [
            ("NQ", "CME"),
            ("MNQ", "CME"),
            ("ES", "CME"),
            ("MES", "CME"),
            ("GC", "COMEX"),
            ("MGC", "COMEX"),
        ]
        .map(|(root, exchange)| (root.to_string(), root.to_string(), exchange.to_string()));
        assert_eq!(front, expected);
        let subscriptions: Vec<_> = payloads[6..]
            .iter()
            .map(|payload| {
                let request: protocol::RequestMarketDataUpdate = codec::decode(payload).unwrap();
                assert_eq!((request.template_id, request.request), (100, Some(1)));
                format!(
                    "{} {} {} {}",
                    request.user_msg.join(","),
                    request.symbol.unwrap(),
                    request.exchange.unwrap(),
                    request.update_bits.unwrap()
                )
            })
            .collect();
        assert_eq!(
            subscriptions,
            [
                "NQH7:1 NQH7 CME 1",
                "NQH7:2 NQH7 CME 2",
                "MNQH7:1 MNQH7 CME 1",
                "MNQH7:2 MNQH7 CME 2",
                "ESH7:1 ESH7 CME 1",
                "ESH7:2 ESH7 CME 2",
                "MESH7:1 MESH7 CME 1",
                "MESH7:2 MESH7 CME 2",
                "GCG7:1 GCG7 COMEX 1",
                "GCG7:2 GCG7 COMEX 2",
                "MGCG7:1 MGCG7 COMEX 1",
                "MGCG7:2 MGCG7 COMEX 2",
            ]
        );
    }

    #[test]
    fn denials_unknown_templates_and_other_front_months_are_named() {
        let text = |payload: Vec<u8>| match concern(&payload, &contracts()) {
            Ok(text) => text,
            Err(error) => Some(format!("{error:#}")),
        };
        for quiet in [
            bare(150),
            bare(151),
            subscription_response("MNQH7:1", "0"),
            front_month("MNQ", "MNQ", "MNQH7"),
            front_month_update("MNQ", "MNQH7"),
            front_month("NQ", "NQ", "NQH7"),
        ] {
            assert_eq!(text(quiet), None);
        }
        for (payload, expected) in [
            (subscription_response("GCG7:2", "13"), "GCG7:2 denied"),
            (subscription_response("MESH7:1", "7"), "MESH7:1 denied"),
            (bare(75), "rejected a request"),
            (bare(999), "unknown Rithmic template 999"),
            (
                front_month("MNQ", "MNQ", "MNQM7"),
                "MNQ is MNQM7, not the configured MNQH7",
            ),
            (
                front_month_update("ES", "ESM7"),
                "ES is ESM7, not the configured ESH7",
            ),
            (front_month("MNQ", "MNQ", "bad"), "MNQ is not confirmed"),
            (front_month("CL", "CL", "CLG7"), "unrequested product"),
        ] {
            let found = text(payload).unwrap_or_default();
            assert!(found.contains(expected), "{expected}: {found}");
        }
    }

    #[test]
    fn every_frame_is_recorded_and_none_is_fatal() {
        let root = tempdir().unwrap();
        let lake = Lake::open(root.path().to_path_buf());
        let run_id = lake.run_id().to_owned();
        let frames = [
            (subscription_response("GCG7:2", "13"), false),
            (bare(75), false),
            (bare(999), false),
            (front_month("MNQ", "MNQ", "bad"), false),
            (vec![0xff], false),
            (bare(150), true),
            (bare(151), true),
        ];
        for (payload, verified) in &frames {
            let outcome = handle_frame(&lake, &contracts(), payload.clone()).unwrap();
            assert_eq!(outcome == PayloadOutcome::RuntimeVerified, *verified);
        }
        lake.close().unwrap();

        let recorded: Vec<_> = read_run(root.path(), &run_id)
            .into_iter()
            .map(|record| record.body)
            .collect();
        assert_eq!(recorded, frames.map(|(payload, _)| payload));
    }
}
