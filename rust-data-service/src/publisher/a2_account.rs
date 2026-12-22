use super::*;
use rust_decimal::Decimal;
use std::collections::BTreeMap;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
type Projection = BTreeMap<(String, Option<String>), String>;

async fn readback(position: bool, updates: &[(&str, i64)]) -> Projection {
    let _serial = SERIAL.lock().await;
    let url = std::env::var("DATA_PUBLISHER_TEST_REDIS_URL").unwrap();
    let mut publisher =
        RedisPublisher::new(&url, RuntimeEnvironment::new("audit-account").unwrap()).unwrap();
    let mut reader = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let before: Vec<String> = reader.keys("*").await.unwrap();
    assert!(before.is_empty());
    for &(venue, amount) in updates {
        if position {
            publisher
                .update_position(&PositionUpdate {
                    exchange: venue.into(),
                    symbol: "BTCUSD".into(),
                    amount: Decimal::from(amount),
                    entry_price: Decimal::from(51),
                    unrealized_pnl: Decimal::from(-3),
                    timestamp: 42,
                })
                .await
                .unwrap();
        } else {
            publisher
                .update_account_balance(&AccountUpdate {
                    exchange: venue.into(),
                    asset: "BTC".into(),
                    balance: Decimal::from(amount),
                    timestamp: 42,
                })
                .await
                .unwrap();
        }
    }
    let keys: Vec<String> = reader.keys("*").await.unwrap();
    let mut rows = Projection::new();
    for key in &keys {
        let kind: String = redis::cmd("TYPE")
            .arg(key)
            .query_async(&mut reader)
            .await
            .unwrap();
        if kind == "hash" {
            let fields: BTreeMap<String, String> = reader.hgetall(key).await.unwrap();
            for (field, value) in fields {
                rows.insert((key.clone(), Some(field)), value);
            }
        } else {
            rows.insert((key.clone(), None), reader.get(key).await.unwrap());
        }
    }
    for key in keys {
        assert_eq!(reader.del::<_, usize>(key).await.unwrap(), 1);
    }
    let after: Vec<String> = reader.keys("*").await.unwrap();
    assert!(after.is_empty());
    rows
}

async fn distinguish(position: bool) {
    let first = ("BINANCE", 17);
    let second = ("BACKPACK", 29);
    let a = readback(position, &[first]).await;
    let b = readback(position, &[second]).await;
    let both = readback(position, &[first, second]).await;
    let crossed = readback(
        position,
        &[first, second, ("BINANCE", 29), ("BACKPACK", 17)],
    )
    .await;
    for (single, other, expected, updated) in [(&a, &b, "17", "29"), (&b, &a, "29", "17")] {
        let observed = single
            .iter()
            .filter(|(_, v)| *v == expected)
            .filter_map(|(key, _)| {
                both.get(key).map(|v| {
                    let followed = crossed.get(key).is_some_and(|v| v == updated);
                    (v.as_str(), !other.contains_key(key), followed)
                })
            })
            .max_by_key(|&(value, distinct, followed)| (value == expected, distinct, followed));
        assert_eq!(
            observed.map(|row| row.0),
            Some(expected),
            "D-21 venue readback"
        );
        assert!(observed.unwrap().1, "D-21 venue attribution");
        assert!(observed.unwrap().2, "D-21 same venue update");
    }
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: second venue overwrites balance"]
async fn balance_venues() {
    distinguish(false).await;
}

#[tokio::test]
#[ignore = "AUDIT-D-21 repro: second venue overwrites position"]
async fn position_venues() {
    distinguish(true).await;
}

#[tokio::test]
async fn balance_zero() {
    let before = readback(false, &[("BINANCE", 17)]).await;
    let rows = readback(false, &[("BINANCE", 17), ("BINANCE", 0)]).await;
    assert!(before
        .iter()
        .any(|(key, value)| value == "17" && rows.get(key).is_some_and(|v| v == "0")));
}

#[tokio::test]
async fn position_normal() {
    let rows = readback(true, &[("BACKPACK", 29)]).await;
    for expected in ["-3", "29", "51"] {
        assert!(rows.values().any(|value| value == expected));
    }
}
