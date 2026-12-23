use super::{a2_db, a2_family, run_backfill};
use anyhow::Result;
use chrono::{DateTime, Utc};

tokio::task_local!(pub(super) static NOW: DateTime<Utc>);

async fn check(tf: &'static str, step: i64, split: bool) -> Result<()> {
    let pool = a2_db::pool().await?;
    let (listener, addr, client) = a2_family::local_client().await?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let ranges = if split {
        vec![(0, step - 1), (step, 2 * step - 1)]
    } else {
        vec![(0, 2 * step - 1)]
    };
    let script = ranges.iter().map(|(start,end)| {
        let path = format!("fapi.binance.com/fapi/v1/klines?symbol=BTCUSDT&interval={tf}&startTime={start}&endTime={end}&limit=1500");
        let first = r#"[0,"101","105","99","102","17"]"#;
        let second = format!(r#"[{step},"201","205","199","202","27"]"#);
        let body = match (*start, split) {
            (_, false) => format!("[{first},{second}]"),
            (0, true) => format!("[{first}]"),
            _ => format!("[{second}]"),
        };
        (path, body.into_bytes())
    }).collect::<Vec<_>>();
    let expected = script
        .iter()
        .map(|(path, _)| path.clone())
        .collect::<Vec<_>>();
    let mut replies = script.into_iter();
    let server = tokio::spawn(a2_family::serve_script(listener, rx, move |host, path| {
        let (request, body) = replies.next().unwrap();
        assert_eq!(format!("{host}{path}"), request);
        body
    }));
    let download = async {
        for (start, end) in ranges {
            run_backfill(
                "binance".into(),
                "BTCUSDT".into(),
                start.to_string(),
                end.to_string(),
                tf.into(),
            )
            .await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let result = NOW
        .scope(
            DateTime::UNIX_EPOCH,
            a2_family::PORT.scope(addr.port(), a2_family::CLIENT.scope(client, download)),
        )
        .await;
    drop(tx);
    let requests = server.await??;
    result?;
    assert_eq!(requests, expected);
    let rows = sqlx::query_scalar::<_,i64>("SELECT timestamp FROM candlestick WHERE product_id='BINANCE:BTCUSDT-PERP' AND timeframe=$1 ORDER BY timestamp").bind(tf).fetch_all(&pool).await?;
    pool.close().await;
    assert_eq!(rows, vec![0, step], "D-16 persisted grid");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "AUDIT-D-16 repro: 29 off-grid rows between adjacent 30m bars"]
async fn same_batch_30m() -> Result<()> {
    check("30m", 1_800_000, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_batches_30m() -> Result<()> {
    check("30m", 1_800_000, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_batch_1m() -> Result<()> {
    check("1m", 60_000, false).await
}
