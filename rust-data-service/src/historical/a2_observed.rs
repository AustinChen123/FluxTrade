use super::{a2_db, a2_family, a2_grid::NOW, run_backfill};
use anyhow::Result;
use chrono::DateTime;
use rust_decimal::Decimal;

const FIRST: &str = r#"[0,"101","105","99","102","17"]"#;
const LAST: &str = r#"[120000,"301","305","299","302","37"]"#;
const REAL: &str = r#"[60000,"201","205","199","202","27"]"#;
const ZERO: &str = r#"[60000,"207","207","207","207","0"]"#;

async fn check(batches: Vec<(i64, i64, String)>, middle: [i64; 5]) -> Result<()> {
    let pool = a2_db::pool().await?;
    let (listener, addr, client) = a2_family::local_client().await?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut replies = batches
        .iter()
        .map(|(_, _, body)| body.as_bytes().to_vec())
        .collect::<Vec<_>>()
        .into_iter();
    let server = tokio::spawn(a2_family::serve_script(listener, rx, move |_, _| {
        replies.next().unwrap()
    }));
    let download = async {
        let mut expected = Vec::new();
        for (start, end, _) in batches {
            expected.push(format!("fapi.binance.com/fapi/v1/klines?symbol=BTCUSDT&interval=1m&startTime={start}&endTime={end}&limit=1500"));
            run_backfill(
                "binance".into(),
                "BTCUSDT".into(),
                start.to_string(),
                end.to_string(),
                "1m".into(),
            )
            .await?;
        }
        Ok::<_, anyhow::Error>(expected)
    };
    let result = NOW
        .scope(
            DateTime::UNIX_EPOCH,
            a2_family::PORT.scope(addr.port(), a2_family::CLIENT.scope(client, download)),
        )
        .await;
    drop(tx);
    let requests = server.await??;
    assert_eq!(requests, result?);
    let rows = sqlx::query_as::<_, (i64, Vec<Decimal>)>(
        "SELECT timestamp, ARRAY[open, high, low, close, volume] FROM candlestick
         WHERE product_id='BINANCE:BTCUSDT-PERP' AND timeframe='1m' ORDER BY timestamp",
    )
    .fetch_all(&pool)
    .await?;
    pool.close().await;
    let expected = [
        (0, [101, 105, 99, 102, 17]),
        (60_000, middle),
        (120_000, [301, 305, 299, 302, 37]),
    ]
    .map(|(ms, values)| (ms, values.map(Decimal::from).to_vec()));
    assert_eq!(rows, expected, "E-18 persisted observed 1m OHLCV");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "AUDIT-E-18 repro: synthetic gap masks later observed 1m bar"]
async fn same_batch_then_real() -> Result<()> {
    check(
        vec![
            (0, 179_999, format!("[{FIRST},{LAST}]")),
            (60_000, 119_999, format!("[{REAL}]")),
        ],
        [201, 205, 199, 202, 27],
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_batches_then_real() -> Result<()> {
    check(
        vec![
            (0, 59_999, format!("[{FIRST}]")),
            (120_000, 179_999, format!("[{LAST}]")),
            (60_000, 119_999, format!("[{REAL}]")),
        ],
        [201, 205, 199, 202, 27],
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_zero_volume() -> Result<()> {
    check(
        vec![(0, 179_999, format!("[{FIRST},{ZERO},{LAST}]"))],
        [207, 207, 207, 207, 0],
    )
    .await
}
