use super::*;
use crate::connector::{
    binance::A2_PORTS,
    live_runtime::{LiveRuntime, LiveRuntimeOptions},
};
use crate::model::Candlestick;
use crate::publisher::{create_publish_channel, PublishMessage};
use futures_util::SinkExt;
use serde_json::json;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
};
use tokio_tungstenite::{accept_async, tungstenite::Message, WebSocketStream};

const START: i64 = 1_800_000_000_000;
const BTC: &str = "BINANCE:BTCUSDT-PERP";
const ETH: &str = "BINANCE:ETHUSDT-PERP";
const TAPE: [(i64, i64); 6] = [(101, 1), (102, 2), (150, 10), (103, 3), (104, 4), (105, 5)];

async fn socket(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    accept_async(listener.accept().await.unwrap().0)
        .await
        .unwrap()
}

async fn replay(disconnect: bool, minute_two: bool) -> Vec<Candlestick> {
    let trades = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let candles = TcpListener::bind("127.0.0.1:0").await.unwrap();
    A2_PORTS.set(Some((
        trades.local_addr().unwrap().port(),
        candles.local_addr().unwrap().port(),
    )));
    let runtime = LiveRuntime::prepare(LiveRuntimeOptions::new(
        Some("binance".into()),
        Some("BTCUSDT".into()),
        #[cfg(feature = "rithmic")]
        None,
        #[cfg(feature = "rithmic")]
        None,
        #[cfg(feature = "rithmic")]
        None,
        #[cfg(feature = "rithmic")]
        None,
        #[cfg(feature = "rithmic")]
        None,
    ))
    .unwrap();
    let (trade, tr) = mpsc::channel(8);
    let (source, cr) = mpsc::channel(16);
    let (user, ur) = mpsc::channel(8);
    let (ordered, ar) = mpsc::channel(8);
    let (publisher, mut published) = create_publish_channel(32);
    let pipeline = tokio::spawn(run_event_loop(tr, cr, ur, ar, publisher));
    let mut tasks = JoinSet::new();
    let stop = tokio::sync::watch::channel(false).1;
    runtime.spawn(&mut tasks, trade, source.clone(), user, ordered, stop);
    let mut trade_ws = socket(&trades).await;
    let mut ws = socket(&candles).await;
    let mut bars = Vec::new();
    for (minute, (high, volume)) in TAPE.into_iter().enumerate() {
        if minute == 2 && !minute_two {
            if disconnect {
                drop(ws);
                ws = socket(&candles).await;
            }
            continue;
        }
        let timestamp = START + minute as i64 * 60_000;
        let frame = json!({"stream":"btcusdt@kline_1m","data":{"e":"kline","s":"BTCUSDT",
            "k":{"t":timestamp,"T":timestamp+59_999,"s":"BTCUSDT","i":"1m","x":true,
                "o":"100","h":high.to_string(),"l":"99","c":"100","v":volume.to_string()}}});
        ws.send(Message::Text(frame.to_string().into()))
            .await
            .unwrap();
        for product in [BTC, ETH] {
            if product == ETH {
                source
                    .send(Candlestick {
                        product_id: ETH.into(),
                        timeframe: "1m".into(),
                        timestamp,
                        open: 200.into(),
                        high: 201.into(),
                        low: 199.into(),
                        close: 200.into(),
                        volume: 2.into(),
                    })
                    .await
                    .unwrap();
            }
            loop {
                let Some(PublishMessage::Candle(c)) = published.recv().await else {
                    panic!()
                };
                if c.timeframe == "1m" {
                    assert_eq!((c.product_id.as_str(), c.timestamp), (product, timestamp));
                    if product == BTC {
                        assert_eq!((c.high, c.volume), (high.into(), volume.into()));
                    }
                    break;
                }
                bars.push(c);
            }
        }
    }
    drop(source);
    ws.close(None).await.unwrap();
    trade_ws.close(None).await.unwrap();
    let (_, exit) = tasks.join_next().await.unwrap().unwrap();
    assert!(exit.is_err());
    pipeline.await.unwrap().unwrap();
    while let Some(PublishMessage::Candle(c)) = published.recv().await {
        bars.push(c);
    }
    bars
}

fn check(disconnect: bool, minute_two: bool, product: &str, verify: impl FnOnce(&[Candlestick])) {
    if std::env::var_os("A2_GAP_CHILD").is_some() {
        let bars = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(replay(disconnect, minute_two));
        println!("\nA2_BARS {}", serde_json::to_string(&bars).unwrap());
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .env_clear()
        .envs(std::env::vars_os().filter(|(k, _)| k == "TMPDIR"))
        .env("A2_GAP_CHILD", "1")
        .env("EXCHANGE_ID", "binance")
        .env("INSTRUMENT_PRODUCT_IDS", BTC)
        .args([
            "--include-ignored",
            "--nocapture",
            "--exact",
            std::thread::current().name().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let data = stdout
        .lines()
        .find_map(|line| line.strip_prefix("A2_BARS "))
        .unwrap();
    let bars: Vec<Candlestick> = serde_json::from_str(data).unwrap();
    let selected: Vec<_> = bars
        .into_iter()
        .filter(|c| c.product_id == product)
        .collect();
    for c in &selected {
        assert_eq!((c.timeframe.as_str(), c.timestamp), ("5m", START));
    }
    verify(&selected);
}

#[test]
#[ignore = "AUDIT-D-09 repro: Binance emits the interrupted five-minute bucket"]
fn gap_bucket_must_be_discarded() {
    check(true, false, BTC, |bars| {
        assert!(bars.is_empty(), "gap published: {bars:?}")
    });
}

#[test]
fn observed_minute_two_completes_bucket() {
    check(false, true, BTC, |bars| {
        assert_eq!(bars.len(), 1);
        let c = &bars[0];
        assert_eq!(
            (c.open, c.high, c.low, c.close, c.volume),
            (100.into(), 150.into(), 99.into(), 100.into(), 20.into())
        );
    });
}

#[test]
fn uninterrupted_sparse_bucket() {
    check(false, false, BTC, |bars| {
        assert_eq!(bars.len(), 1);
        let c = &bars[0];
        assert_eq!(
            (c.open, c.high, c.low, c.close, c.volume),
            (100.into(), 104.into(), 99.into(), 100.into(), 10.into())
        );
    });
}

#[test]
fn other_product_survives_reconnect() {
    check(true, false, ETH, |bars| {
        assert_eq!(bars.len(), 1);
        let c = &bars[0];
        assert_eq!(
            (c.open, c.high, c.low, c.close, c.volume),
            (200.into(), 201.into(), 199.into(), 200.into(), 8.into())
        );
    });
}
