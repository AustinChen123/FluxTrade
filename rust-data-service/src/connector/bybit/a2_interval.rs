use super::{forward_bybit_kline, json, mpsc, Candlestick};
use crate::aggregator::CandleAggregator;

async fn forward(confirm: bool) -> Vec<Candlestick> {
    let frame = json!({
        "topic": "kline.1.ETHUSDT",
        "data": [{
            "start": 1_704_067_200_000i64,
            "end": 1_704_067_259_999i64,
            "interval": "1",
            "open": "2000",
            "high": "2002",
            "low": "1999",
            "close": "2001",
            "volume": "2",
            "confirm": confirm
        }]
    });
    let (tx, mut rx) = mpsc::channel(2);
    let topic = frame["topic"].as_str().unwrap();
    for data in frame["data"].as_array().unwrap() {
        forward_bybit_kline("BYBIT", topic, data, &tx)
            .await
            .unwrap();
    }
    drop(tx);
    let mut candles = Vec::new();
    while let Some(candle) = rx.recv().await {
        candles.push(candle);
    }
    candles
}

pub(crate) async fn closed() -> Candlestick {
    let [candle]: [_; 1] = forward(true).await.try_into().unwrap();
    candle
}

#[tokio::test]
async fn only_closed_eth_is_forwarded() {
    assert!(forward(false).await.is_empty());
    assert_eq!(closed().await.product_id, "BYBIT:ETHUSDT-PERP");
}

#[test]
fn canonical_minute_supports_both_targets() {
    for target in ["5m", "15m"] {
        assert!(CandleAggregator::can_aggregate("1m", target).unwrap());
    }
}

#[tokio::test]
#[ignore = "AUDIT-D-08 repro: Bybit emits 1 instead of 1m"]
async fn closed_minute() {
    assert_eq!(closed().await.timeframe, "1m");
}

async fn assert_derivable(target: &str) {
    let candle = closed().await;
    let result = CandleAggregator::can_aggregate(&candle.timeframe, target);
    assert!(matches!(result, Ok(true)), "{target}: {result:?}");
}

#[tokio::test]
#[ignore = "AUDIT-D-08 repro: Bybit emits 1 instead of 1m"]
async fn derives_5m() {
    assert_derivable("5m").await;
}

#[tokio::test]
#[ignore = "AUDIT-D-08 repro: Bybit emits 1 instead of 1m"]
async fn derives_15m() {
    assert_derivable("15m").await;
}
