use super::BinanceConnector;
use std::future::{poll_fn, Future};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

async fn refresh_log(status: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        drop(listener);
        let mut lines = BufReader::new(&mut socket).lines();
        assert_eq!(
            lines.next_line().await.unwrap().unwrap(),
            "PUT /fapi/v1/listenKey HTTP/1.1"
        );
        let mut keys = Vec::new();
        loop {
            let line = lines.next_line().await.unwrap().unwrap();
            if line.is_empty() {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("X-MBX-APIKEY") {
                keys.push(value.trim().to_owned());
            }
        }
        assert_eq!(keys, ["fake-key"]);
        let response =
            format!("HTTP/1.1 {status}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}");
        socket.write_all(response.as_bytes()).await.unwrap();
    };

    let output = Log::default();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter("rust_data_service::connector::binance=info")
        .without_time()
        .with_ansi(false)
        .with_writer({
            let log = output.clone();
            move || log.clone()
        })
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let refresh = BinanceConnector::keep_listen_key_alive(client, url, "fake-key".into());
    tokio::pin!(refresh);
    let capture = poll_fn(|cx| {
        let result = refresh.as_mut().poll(cx);
        let bytes = output.0.lock().unwrap();
        if result.is_ready() || !bytes.is_empty() {
            Poll::Ready(String::from_utf8(bytes.clone()).unwrap())
        } else {
            Poll::Pending
        }
    });
    let (_, log) = tokio::join!(server, capture);
    log
}

#[tokio::test]
#[ignore = "AUDIT-D-12 repro: HTTP 400 is logged as a successful refresh"]
async fn http_400_must_not_report_refreshed() {
    let log = refresh_log("400 Bad Request").await;
    assert!(!log.contains("Refreshed Binance ListenKey"), "400: {log}");
}

#[tokio::test]
async fn http_200_reports_refreshed() {
    let log = refresh_log("200 OK").await;
    assert!(log.contains("Refreshed Binance ListenKey"), "200: {log}");
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
