use super::*;
use futures_util::SinkExt;
use serde_json::json;
use tokio::net::TcpListener;

thread_local! {pub(super) static PORT: std::cell::Cell<Option<u16>> = const {std::cell::Cell::new(None)};}

async fn observe(payload: Value) -> Vec<[Decimal; 3]> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    PORT.set(Some(listener.local_addr().unwrap().port()));
    let (tx, mut rx) = mpsc::channel(4);
    BackpackConnector::new()
        .subscribe_user_stream(tx)
        .await
        .unwrap();
    PORT.set(None);
    let (socket, _) = listener.accept().await.unwrap();
    let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
    use futures_util::StreamExt;
    ws.next().await.unwrap().unwrap();
    for frame in [payload, json!({"B":{"END":{"available":"1","locked":"0"}}})] {
        let message = json!({"T":42,"data":{"e":"account.update","B":frame["B"],"P":frame["P"]}});
        ws.send(Message::Text(message.to_string().into()))
            .await
            .unwrap();
    }
    let mut values = Vec::new();
    loop {
        match rx.recv().await.unwrap() {
            UserStreamEvent::Account(a) => {
                assert_eq!((a.exchange.as_str(), a.timestamp), ("BACKPACK", 42));
                if a.asset == "END" {
                    return values;
                }
                assert_eq!(a.asset, "BTC");
                values.push([a.balance, Decimal::ZERO, Decimal::ZERO]);
            }
            UserStreamEvent::Position(p) => {
                assert_eq!(
                    (p.exchange.as_str(), p.timestamp, p.symbol.as_str()),
                    ("BACKPACK", 42, "BTCUSD")
                );
                values.push([p.amount, p.entry_price, p.unrealized_pnl]);
            }
        }
    }
}

#[tokio::test]
async fn balance_zero() {
    assert_eq!(
        observe(json!({"B":{"BTC":{"available":"0","locked":"0"}}})).await,
        [[Decimal::ZERO; 3]]
    );
}

#[tokio::test]
async fn balance_normal() {
    assert_eq!(
        observe(json!({"B":{"BTC":{"available":"7","locked":"2"}}})).await,
        [[Decimal::from(9), Decimal::ZERO, Decimal::ZERO]]
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack balance available missing becomes zero"]
async fn balance_available_missing() {
    let rows = observe(json!({"B":{"BTC":{"locked":"0"}}})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 available missing projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack balance available bad becomes zero"]
async fn balance_available_bad() {
    let rows = observe(json!({"B":{"BTC":{"available":"bad","locked":"0"}}})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 available bad projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack balance locked missing becomes zero"]
async fn balance_locked_missing() {
    let rows = observe(json!({"B":{"BTC":{"available":"0"}}})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 locked missing projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack balance locked bad becomes zero"]
async fn balance_locked_bad() {
    let rows = observe(json!({"B":{"BTC":{"available":"0","locked":"bad"}}})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 locked bad projected zero: {rows:?}"
    );
}

#[tokio::test]
async fn position_zero() {
    assert_eq!(
        observe(json!({"P":[{"s":"BTCUSD","n":"0","e":"0","u":"0"}]})).await,
        [[Decimal::ZERO; 3]]
    );
}

#[tokio::test]
async fn position_normal() {
    assert_eq!(
        observe(json!({"P":[{"s":"BTCUSD","n":"-2","e":"51","u":"3"}]})).await,
        [[Decimal::from(-2), Decimal::from(51), Decimal::from(3)]]
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack position n missing becomes zero"]
async fn position_n_missing() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","e":"51","u":"3"}]})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 n missing projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack position n bad becomes zero"]
async fn position_n_bad() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","n":"bad","e":"51","u":"3"}]})).await;
    assert!(
        rows.iter().all(|row| row[0] != Decimal::ZERO),
        "D-21 n bad projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack position e missing becomes zero"]
async fn position_e_missing() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","n":"-2","u":"3"}]})).await;
    assert!(
        rows.iter().all(|row| row[1] != Decimal::ZERO),
        "D-21 e missing projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack position e bad becomes zero"]
async fn position_e_bad() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","n":"-2","e":"bad","u":"3"}]})).await;
    assert!(
        rows.iter().all(|row| row[1] != Decimal::ZERO),
        "D-21 e bad projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack position u missing becomes zero"]
async fn position_u_missing() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","n":"-2","e":"51"}]})).await;
    assert!(
        rows.iter().all(|row| row[2] != Decimal::ZERO),
        "D-21 u missing projected zero: {rows:?}"
    );
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: backpack position u bad becomes zero"]
async fn position_u_bad() {
    let rows = observe(json!({"P":[{"s":"BTCUSD","n":"-2","e":"51","u":"bad"}]})).await;
    assert!(
        rows.iter().all(|row| row[2] != Decimal::ZERO),
        "D-21 u bad projected zero: {rows:?}"
    );
}
