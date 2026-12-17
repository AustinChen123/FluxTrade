use super::{a2_db, run_backfill};
use anyhow::Result;
use chrono::{Datelike, Utc};
use reqwest::Client;
use rust_decimal::Decimal;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use rustls::{ServerConfig, ServerConnection, StreamOwned};
use std::io::{BufRead, BufReader, Cursor, Write};
use std::process::Command;
use std::sync::Arc;
use tokio::net::TcpListener;
use zip::{write::FileOptions, ZipWriter};

tokio::task_local!(pub(super) static CLIENT: Client);

fn archive(ms: i64, values: &str) -> Result<Vec<u8>> {
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    zip.start_file("BTCUSDT.csv", FileOptions::default())?;
    writeln!(zip, "{ms},{values}")?;
    Ok(zip.finish()?.into_inner())
}

fn tls() -> Result<ServerConfig> {
    let pem = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-subj",
            "/CN=localhost",
            "-keyout",
            "-",
        ])
        .output()?
        .stdout;
    Ok(ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from_pem_slice(&pem)?],
            PrivateKeyDer::from_pem_slice(&pem)?,
        )?)
}

async fn serve(
    listener: TcpListener,
    boundary: i64,
    suffix: String,
    stop: tokio::sync::oneshot::Receiver<()>,
) -> Result<Vec<String>> {
    let spot = archive(boundary - 60000, "101,105,99,102,17")?;
    let futures = archive(boundary - 60000, "201,205,199,202,27")?;
    let rest = format!(r#"[[{boundary},"301","305","299","302","37"]]"#);
    serve_script(listener, stop, move |host, path| {
        match host {
            "data.binance.vision" if path == format!("/data/spot/{suffix}") => &spot[..],
            "data.binance.vision" if path == format!("/data/futures/um/{suffix}") => &futures[..],
            "fapi.binance.com" if path.starts_with("/fapi/v1/klines?") => rest.as_bytes(),
            _ => panic!("unexpected {host}{path}"),
        }
        .to_vec()
    })
    .await
}

pub(super) async fn local_client() -> Result<(TcpListener, std::net::SocketAddr, Client)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let client = Client::builder()
        .no_proxy()
        .danger_accept_invalid_certs(true)
        .resolve("data.binance.vision", addr)
        .resolve("fapi.binance.com", addr)
        .build()?;
    Ok((listener, addr, client))
}

pub(super) async fn serve_script(
    listener: TcpListener,
    mut stop: tokio::sync::oneshot::Receiver<()>,
    mut respond: impl FnMut(&str, &str) -> Vec<u8>,
) -> Result<Vec<String>> {
    let config = Arc::new(tls()?);
    let mut requests = Vec::new();
    loop {
        let socket = tokio::select! {
            _ = &mut stop => return Ok(requests),
            accepted = listener.accept() => accepted?.0.into_std()?,
        };
        tokio::task::block_in_place(|| -> Result<()> {
            socket.set_nonblocking(false)?;
            let mut stream = StreamOwned::new(ServerConnection::new(config.clone())?, socket);
            let mut reader = BufReader::new(&mut stream);
            let mut line = String::new();
            reader.read_line(&mut line)?;
            let path = line.split_whitespace().nth(1).unwrap().to_owned();
            loop {
                line.clear();
                if reader.read_line(&mut line)? == 0 || line == "\r\n" {
                    break;
                }
            }
            let host = stream.conn.server_name().unwrap();
            let body = respond(host, &path);
            requests.push(format!("{host}{path}"));
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )?;
            stream.write_all(&body)?;
            stream.flush()?;
            Ok(())
        })?;
    }
}

type Row = (
    String,
    String,
    i64,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
    Decimal,
);

fn expected(ms: i64, values: [i64; 5]) -> Row {
    let [o, h, l, c, v] = values.map(Decimal::from);
    (
        "BINANCE:BTCUSDT-PERP".into(),
        "1m".into(),
        ms,
        o,
        h,
        l,
        c,
        v,
    )
}

async fn check(monthly: bool) -> Result<()> {
    let pool = a2_db::pool().await?;
    let first = Utc::now().date_naive().with_day(1).unwrap();
    let boundary = first
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    let previous = first.pred_opt().unwrap().format("%Y-%m").to_string();
    let suffix = format!("monthly/klines/BTCUSDT/1m/BTCUSDT-1m-{previous}.zip");
    let (listener, addr, client) = local_client().await?;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let start = if monthly { boundary - 60000 } else { boundary };
    let end = boundary + 59999;
    let download = async {
        let result = CLIENT
            .scope(
                client,
                run_backfill(
                    "binance".into(),
                    "BTCUSDT".into(),
                    start.to_string(),
                    end.to_string(),
                    "1m".into(),
                ),
            )
            .await;
        drop(tx);
        result
    };
    let server = tokio::spawn(serve(listener, boundary, suffix.clone(), rx));
    let result = PORT.scope(addr.port(), download).await;
    let requests = server.await??;
    result?;
    let rows = sqlx::query_as::<_,Row>("SELECT product_id,timeframe,timestamp,open,high,low,close,volume FROM candlestick ORDER BY timestamp").fetch_all(&pool).await?;
    pool.close().await;
    let rest = format!("fapi.binance.com/fapi/v1/klines?symbol=BTCUSDT&interval=1m&startTime={boundary}&endTime={end}&limit=1500");
    let current = expected(boundary, [301, 305, 299, 302, 37]);
    if monthly {
        let prior = expected(boundary - 60000, [201, 205, 199, 202, 27]);
        assert_eq!(
            (requests, rows),
            (
                vec![
                    format!("data.binance.vision/data/futures/um/{suffix}"),
                    rest
                ],
                vec![prior, current]
            ),
            "D-13 PERP archive source and persisted ms OHLCV"
        );
    } else {
        assert_eq!((requests, rows), (vec![rest], vec![current]));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "AUDIT-D-13 repro: spot monthly OHLCV persisted as PERP"]
async fn perp_month_boundary() -> Result<()> {
    check(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn futures_rest_only() -> Result<()> {
    check(false).await
}

tokio::task_local!(pub(super) static PORT: u16);

pub(super) fn local_url(url: String, port: Option<u16>) -> String {
    if let Some(port) = port {
        let mut local = reqwest::Url::parse(&url).unwrap();
        local.set_port(Some(port)).unwrap();
        local.into()
    } else {
        url
    }
}
