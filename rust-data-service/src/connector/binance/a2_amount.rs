use super::*;
use futures_util::SinkExt;
use serde_json::json;
use tokio::net::TcpListener;

thread_local! {pub(super) static PORT: std::cell::Cell<Option<u16>> = const {std::cell::Cell::new(None)};}

async fn observe(payload: Value) -> Vec<[Decimal; 3]> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    PORT.set(Some(listener.local_addr().unwrap().port()));
    let (tx, mut rx) = mpsc::channel(4);
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut connector = BinanceConnector::new();
    connector.base_url = format!("http://{}", http.local_addr().unwrap());
    connector.http_client = reqwest::Client::builder().no_proxy().build().unwrap();
    let server = async {
        let (mut socket, _) = http.accept().await.unwrap();
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            headers.push(socket.read_u8().await.unwrap());
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"listenKey\":\"local\"}")
            .await
            .unwrap();
    };
    let (result, ()) = tokio::join!(connector.subscribe_user_stream(tx), server);
    result.unwrap();
    PORT.set(None);
    let (socket, _) = listener.accept().await.unwrap();
    let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
    for frame in [payload, json!({"B":[{"a":"END","wb":"1"}]})] {
        let message = json!({"e":"ACCOUNT_UPDATE","E":42,"a":frame});
        ws.send(Message::Text(message.to_string().into()))
            .await
            .unwrap();
    }
    let mut values = Vec::new();
    loop {
        match rx.recv().await.unwrap() {
            UserStreamEvent::Account(a) => {
                assert_eq!((a.exchange.as_str(), a.timestamp), ("BINANCE", 42));
                if a.asset == "END" {
                    return values;
                }
                assert_eq!(a.asset, "BTC");
                values.push([a.balance, Decimal::ZERO, Decimal::ZERO]);
            }
            UserStreamEvent::Position(p) => {
                assert_eq!(
                    (p.exchange.as_str(), p.timestamp, p.symbol.as_str()),
                    ("BINANCE", 42, "BTCUSD")
                );
                values.push([p.amount, p.entry_price, p.unrealized_pnl]);
            }
        }
    }
}

#[tokio::test]
async fn balance_zero() {
    assert_eq!(
        observe(json!({"B":[{"a":"BTC","wb":"0"}]})).await,
        [[Decimal::ZERO; 3]]
    );
}

#[tokio::test]
async fn balance_normal() {
    assert_eq!(
        observe(json!({"B":[{"a":"BTC","wb":"7"}]})).await,
        [[Decimal::from(7), Decimal::ZERO, Decimal::ZERO]]
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: binance balance wb missing becomes zero"]
async fn balance_wb_missing() {
    let rows = observe(json!({"B":[{"a":"BTC"}]})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 wb missing projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: binance balance wb bad becomes zero"]
async fn balance_wb_bad() {
    let rows = observe(json!({"B":[{"a":"BTC","wb":"bad"}]})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 wb bad projected zero: {rows:?}"
    );
}

#[tokio::test]
async fn position_zero() {
    assert_eq!(
        observe(json!({"P":[{"s":"BTCUSD","pa":"0","ep":"0","up":"0"}]})).await,
        [[Decimal::ZERO; 3]]
    );
}

#[tokio::test]
async fn position_normal() {
    assert_eq!(
        observe(json!({"P":[{"s":"BTCUSD","pa":"-2","ep":"51","up":"3"}]})).await,
        [[Decimal::from(-2), Decimal::from(51), Decimal::from(3)]]
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: binance position pa missing becomes zero"]
async fn position_pa_missing() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","ep":"51","up":"3"}]})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 pa missing projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: binance position pa bad becomes zero"]
async fn position_pa_bad() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","pa":"bad","ep":"51","up":"3"}]})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 pa bad projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: binance position ep missing becomes zero"]
async fn position_ep_missing() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","pa":"-2","up":"3"}]})).await;
    assert!(
        rows.iter().all(|row| row[1] != Decimal::ZERO),
        "D-21 ep missing projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: binance position ep bad becomes zero"]
async fn position_ep_bad() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","pa":"-2","ep":"bad","up":"3"}]})).await;
    assert!(
        rows.iter().all(|row| row[1] != Decimal::ZERO),
        "D-21 ep bad projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: binance position up missing becomes zero"]
async fn position_up_missing() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","pa":"-2","ep":"51"}]})).await;
    assert!(
        rows.iter().all(|row| row[2] != Decimal::ZERO),
        "D-21 up missing projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: binance position up bad becomes zero"]
async fn position_up_bad() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","pa":"-2","ep":"51","up":"bad"}]})).await;
    assert!(
        rows.iter().all(|row| row[2] != Decimal::ZERO),
        "D-21 up bad projected zero: {rows:?}"
    );
}
