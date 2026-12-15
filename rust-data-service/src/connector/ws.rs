use anyhow::{bail, Result};
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::time::sleep;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use tracing::{error, info, warn};

#[allow(dead_code)]
pub struct WebSocketManager {
    pub url: String,
    pub max_retries: Option<u32>,
    pub initial_backoff: Duration,
}

impl WebSocketManager {
    fn endpoint_host(&self) -> String {
        reqwest::Url::parse(&self.url)
            .ok()
            .and_then(|url| url.host_str().map(str::to_owned))
            .unwrap_or_else(|| "WebSocket endpoint".into())
    }

    #[allow(dead_code)]
    pub fn new(url: &str) -> Self {
        Self {
            url: url.to_string(),
            max_retries: None, // Default to infinite retries
            initial_backoff: Duration::from_secs(1),
        }
    }

    #[allow(dead_code)]
    pub async fn connect_with_retry<F, Fut, C, Cut>(
        &self,
        mut on_connect: C,
        mut on_message: F,
    ) -> Result<()>
    where
        F: FnMut(Message) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
        C: FnMut(
            tokio_tungstenite::WebSocketStream<
                tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
            >,
        ) -> Cut,
        Cut: std::future::Future<
            Output = Result<(
                tokio_tungstenite::WebSocketStream<
                    tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
                >,
                Result<()>,
            )>,
        >,
    {
        let mut retries = 0;
        let mut backoff = self.initial_backoff;

        loop {
            match self
                .connect_and_loop(&mut on_connect, &mut on_message)
                .await
            {
                Ok(_) => {
                    info!("Connection closed gracefully");
                    return Ok(());
                }
                Err(e) => {
                    retries += 1;
                    let host = self.endpoint_host();
                    let mut cause = e.to_string().replace(&self.url, &host);
                    if let Some((_, endpoint)) = self.url.split_once("://") {
                        let endpoint = endpoint.split('#').next().unwrap_or_default();
                        if let Some(start) = endpoint.find(['/', '?']) {
                            cause = cause.replace(&endpoint[start..], &host);
                        }
                    }
                    error!(
                        "WebSocket error (attempt {}) on {}: {}",
                        retries, host, cause
                    );

                    if let Some(max) = self.max_retries {
                        if retries >= max {
                            bail!(
                                "Max retries reached for WebSocket connection to {}",
                                self.endpoint_host()
                            );
                        }
                    }

                    warn!(
                        "HealthStatus: Disconnected/Paused. Reconnecting in {:?}",
                        backoff
                    );
                    sleep(backoff).await;
                    if backoff < Duration::from_secs(60) {
                        backoff *= 2; // Exponential backoff up to 60s cap
                    }
                }
            }
        }
    }

    #[allow(dead_code)]
    async fn connect_and_loop<F, Fut, C, Cut>(
        &self,
        on_connect: &mut C,
        on_message: &mut F,
    ) -> Result<()>
    where
        F: FnMut(Message) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
        C: FnMut(
            tokio_tungstenite::WebSocketStream<
                tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
            >,
        ) -> Cut,
        Cut: std::future::Future<
            Output = Result<(
                tokio_tungstenite::WebSocketStream<
                    tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
                >,
                Result<()>,
            )>,
        >,
    {
        let ws_stream = connect_async(&self.url).await?.0;
        info!("Successfully connected to {}", self.endpoint_host());

        // Run connection hook
        let (ws_stream, res) = on_connect(ws_stream).await?;
        res?;

        let (mut write, mut read) = ws_stream.split();

        while let Some(message) = read.next().await {
            let message = message?;

            match message {
                Message::Ping(payload) => {
                    // Send Pong via the write half (proper WebSocket protocol)
                    if let Err(e) = write.send(Message::Pong(payload)).await {
                        warn!("Failed to send Pong: {}", e);
                        return Err(e.into());
                    }
                }
                Message::Close(_) => {
                    return Ok(());
                }
                _ => {
                    on_message(message).await?;
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::SinkExt;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    #[tokio::test]
    async fn listen_key_absent_from_connect_and_retry_diagnostics() {
        use std::sync::{Arc, Mutex};

        const CHILD: &str = "FLUXTRADE_WS_DIAGNOSTICS_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "connector::ws::tests::listen_key_absent_from_connect_and_retry_diagnostics",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}"
            );
            return;
        }

        struct Capture(Arc<Mutex<Vec<u8>>>);

        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
            type Writer = tracing_subscriber::fmt::writer::MutexGuardWriter<'a, Vec<u8>>;

            fn make_writer(&'a self) -> Self::Writer {
                self.0.make_writer()
            }
        }

        const KEY: &str = "AUDIT_D11_FAKE_LISTEN_KEY";
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let path = format!("/ws/{KEY}?stream=user");
        let url = format!("ws://{addr}{path}");
        let mut manager = WebSocketManager::new(&url);
        manager.max_retries = Some(2);
        manager.initial_backoff = Duration::ZERO;
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(stream).await.unwrap();
                let reason = format!("protocol error {url} {path} {url} {path}");
                ws.send(Message::Text(reason.into())).await.unwrap();
            }
        });

        let output = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(Capture(output.clone()))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let error = manager
            .connect_with_retry(
                |ws| async { Ok((ws, Ok(()))) },
                |message| async move { bail!("echoed {}", message) },
            )
            .await
            .unwrap_err();
        let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert_eq!(
            logs.matches("Successfully connected to").count(),
            2,
            "{logs}"
        );
        assert_eq!(
            logs.matches("WebSocket error (attempt").count(),
            2,
            "{logs}"
        );
        assert_eq!(logs.matches("Reconnecting in").count(), 1, "{logs}");
        for line in logs
            .lines()
            .filter(|line| line.contains("WebSocket error (attempt"))
        {
            assert!(
                line.ends_with("echoed protocol error 127.0.0.1 127.0.0.1 127.0.0.1 127.0.0.1"),
                "{line}"
            );
        }
        assert!(error.to_string().contains("Max retries reached"));
        assert!(
            !logs.contains(KEY) && !error.to_string().contains(KEY),
            "{logs}{error}"
        );
        assert_eq!(
            logs.matches("Successfully connected to 127.0.0.1").count(),
            2
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_websocket_manager_connect() {
        // 1. Start a mock server
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("ws://{}", addr);

        tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                if let Ok(mut ws_stream) = accept_async(stream).await {
                    ws_stream.send(Message::Text("hello".into())).await.unwrap();
                    sleep(Duration::from_millis(100)).await;
                }
            }
        });

        // 2. Use manager to connect
        let manager = WebSocketManager::new(&url);
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);

        let handle = tokio::spawn(async move {
            manager
                .connect_with_retry(
                    |ws| async move { Ok((ws, Ok(()))) },
                    |msg| {
                        let tx = tx.clone();
                        async move {
                            if let Message::Text(text) = msg {
                                tx.send(text).await.unwrap();
                            }
                            Ok(())
                        }
                    },
                )
                .await
        });

        // 3. Verify message received
        let msg = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap();
        assert_eq!(msg.unwrap(), "hello");

        handle.abort();
    }

    #[tokio::test]
    async fn test_websocket_manager_retry() {
        let url = "ws://127.0.0.1:1"; // Non-existent port to force failure
        let mut manager = WebSocketManager::new(url);
        manager.max_retries = Some(2);
        manager.initial_backoff = Duration::from_millis(10);

        let result = manager
            .connect_with_retry(|ws| async move { Ok((ws, Ok(()))) }, |_| async { Ok(()) })
            .await;

        // Should fail after 2 retries
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Max retries reached"));
    }

    #[tokio::test]
    async fn test_websocket_ping_pong_via_write_half() {
        // Start a mock server that sends a Ping and expects a Pong
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("ws://{}", addr);

        let (pong_tx, mut pong_rx) = tokio::sync::mpsc::channel::<Vec<u8>>(1);

        tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                if let Ok(ws_stream) = accept_async(stream).await {
                    let (mut write, mut read) = ws_stream.split();
                    // Send a Ping
                    write
                        .send(Message::Ping(vec![1, 2, 3].into()))
                        .await
                        .unwrap();
                    // Wait for Pong response
                    while let Some(Ok(msg)) = read.next().await {
                        if let Message::Pong(payload) = msg {
                            pong_tx.send(payload.to_vec()).await.unwrap();
                            break;
                        }
                    }
                    // Send a text message after ping/pong
                    write.send(Message::Text("done".into())).await.unwrap();
                    sleep(Duration::from_millis(100)).await;
                }
            }
        });

        let manager = WebSocketManager::new(&url);
        let (msg_tx, mut msg_rx) = tokio::sync::mpsc::channel::<String>(1);

        let handle = tokio::spawn(async move {
            manager
                .connect_with_retry(
                    |ws| async move { Ok((ws, Ok(()))) },
                    |msg| {
                        let msg_tx = msg_tx.clone();
                        async move {
                            if let Message::Text(text) = msg {
                                msg_tx.send(text.to_string()).await.ok();
                            }
                            Ok(())
                        }
                    },
                )
                .await
        });

        // Verify the server received the Pong with correct payload
        let pong_payload = tokio::time::timeout(Duration::from_secs(2), pong_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pong_payload, vec![1, 2, 3]);

        // Verify the client received the text message after ping/pong
        let msg = tokio::time::timeout(Duration::from_secs(2), msg_rx.recv())
            .await
            .unwrap();
        assert_eq!(msg.unwrap(), "done");

        handle.abort();
    }
}
