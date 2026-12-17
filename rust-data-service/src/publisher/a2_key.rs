use super::market_stream_key;
use crate::connector::bybit::a2_interval::closed;

#[test]
fn canonical_minute_key() {
    assert_eq!(
        market_stream_key("BYBIT:ETHUSDT-PERP", Some("1m")).unwrap(),
        "stream:market:bybit:ethusdt:1m"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-08 repro: Bybit emits 1 instead of 1m"]
async fn closed_minute_key() {
    let candle = closed().await;
    assert_eq!(
        market_stream_key(&candle.product_id, Some(&candle.timeframe)).unwrap(),
        "stream:market:bybit:ethusdt:1m"
    );
}
