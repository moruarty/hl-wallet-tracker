//! Hyperliquid REST (info) and WebSocket clients.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::try_join_all;
use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use serde_json::{json, Value};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

pub const PING_INTERVAL_SECS: u64 = 30;
pub const STALE_AFTER_SECS: u64 = PING_INTERVAL_SECS * 2 + 15;
pub const OPEN_ORDER_DEXES: [&str; 2] = ["", "xyz"];

#[async_trait]
pub trait HyperliquidInfo: Send + Sync {
    async fn open_orders(&self, user: &str) -> Result<Vec<Value>, String>;
    async fn clearinghouse_states(&self, user: &str) -> Result<Vec<Value>, String>;
    async fn order_details(&self, user: &str, oid: i64) -> Result<Option<Value>, String>;
    async fn spot_meta(&self) -> Result<Value, String>;
}

pub struct InfoClient {
    url: String,
    http: reqwest::Client,
}

impl InfoClient {
    pub fn new(api_url: &str) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .expect("reqwest client build failed");
        Self {
            url: format!("{}/info", api_url.trim_end_matches('/')),
            http,
        }
    }

    async fn post(&self, payload: Value) -> Result<Value, String> {
        let resp = self
            .http
            .post(&self.url)
            .json(&payload)
            .send()
            .await
            .map_err(|e| format!("Hyperliquid request failed: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!("Hyperliquid HTTP {status}"));
        }
        resp.json::<Value>()
            .await
            .map_err(|e| format!("Hyperliquid JSON decode failed: {e}"))
    }
}

#[async_trait]
impl HyperliquidInfo for InfoClient {
    async fn open_orders(&self, user: &str) -> Result<Vec<Value>, String> {
        let futs = OPEN_ORDER_DEXES.iter().map(|dex| {
            self.post(json!({
                "type": "frontendOpenOrders",
                "user": user,
                "dex": dex,
            }))
        });
        let pages = try_join_all(futs).await?;
        let mut out = Vec::new();
        for page in pages {
            if let Some(arr) = page.as_array() {
                out.extend(arr.iter().cloned());
            }
        }
        Ok(out)
    }

    async fn clearinghouse_states(&self, user: &str) -> Result<Vec<Value>, String> {
        let futs = OPEN_ORDER_DEXES.iter().map(|dex| {
            self.post(json!({
                "type": "clearinghouseState",
                "user": user,
                "dex": dex,
            }))
        });
        try_join_all(futs).await
    }

    async fn order_details(&self, user: &str, oid: i64) -> Result<Option<Value>, String> {
        let res = self
            .post(json!({
                "type": "orderStatus",
                "user": user,
                "oid": oid,
            }))
            .await?;
        if res.get("status").and_then(Value::as_str) == Some("order") {
            Ok(res.get("order").cloned())
        } else {
            Ok(None)
        }
    }

    async fn spot_meta(&self) -> Result<Value, String> {
        self.post(json!({ "type": "spotMeta" })).await
    }
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type MessageHandler =
    Arc<dyn Fn(String, String, Value) -> BoxFuture<'static, ()> + Send + Sync>;
pub type ConnectHandler =
    Arc<dyn Fn(String) -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

pub struct WalletStream {
    task: Option<JoinHandle<()>>,
}

impl WalletStream {
    pub fn spawn(
        ws_url: String,
        user: String,
        on_message: MessageHandler,
        on_connect: ConnectHandler,
    ) -> Self {
        let task = tokio::spawn(async move {
            run_stream(ws_url, user, on_message, on_connect).await;
        });
        Self { task: Some(task) }
    }

    pub async fn stop(&mut self) {
        if let Some(handle) = self.task.take() {
            handle.abort();
            let _ = handle.await;
        }
    }
}

async fn run_stream(
    ws_url: String,
    user: String,
    on_message: MessageHandler,
    on_connect: ConnectHandler,
) {
    let mut backoff = 1.0_f64;
    loop {
        match run_once(&ws_url, &user, &on_message, &on_connect).await {
            Ok(()) => {
                backoff = 1.0;
            }
            Err(e) => {
                warn!("Websocket for {user} dropped ({e}); reconnecting in {backoff:.0}s");
            }
        }
        let jitter: f64 = rand::thread_rng().gen_range(0.0..1.0);
        tokio::time::sleep(Duration::from_secs_f64(backoff + jitter)).await;
        backoff = (backoff * 2.0).min(60.0);
    }
}

async fn run_once(
    ws_url: &str,
    user: &str,
    on_message: &MessageHandler,
    on_connect: &ConnectHandler,
) -> Result<(), String> {
    let (ws, _) = tokio_tungstenite::connect_async(ws_url)
        .await
        .map_err(|e| format!("connect failed: {e}"))?;
    let (mut write, mut read) = ws.split();

    for sub_type in ["orderUpdates", "userFills"] {
        let payload = json!({
            "method": "subscribe",
            "subscription": { "type": sub_type, "user": user }
        })
        .to_string();
        write
            .send(Message::Text(payload.into()))
            .await
            .map_err(|e| format!("subscribe {sub_type} failed: {e}"))?;
    }

    info!("Connected websocket for {user}");
    // A seed failure propagates so we reconnect and retry instead of carrying on with a stale book.
    on_connect(user.to_string()).await?;

    let mut ping_interval = tokio::time::interval(Duration::from_secs(PING_INTERVAL_SECS));
    ping_interval.tick().await; // consume immediate first tick
    let stale_dur = Duration::from_secs(STALE_AFTER_SECS);
    let mut deadline = tokio::time::Instant::now() + stale_dur;

    loop {
        tokio::select! {
            _ = ping_interval.tick() => {
                let ping = json!({ "method": "ping" }).to_string();
                write
                    .send(Message::Text(ping.into()))
                    .await
                    .map_err(|e| format!("ping failed: {e}"))?;
            }
            _ = tokio::time::sleep_until(deadline) => {
                return Err("websocket stale timeout".to_string());
            }
            next = read.next() => {
                match next {
                    None => return Err("stream closed".to_string()),
                    Some(Err(e)) => return Err(format!("read error: {e}")),
                    Some(Ok(Message::Close(frame))) => {
                        return Err(format!("closed: {frame:?}"));
                    }
                    Some(Ok(Message::Ping(data))) => {
                        deadline = tokio::time::Instant::now() + stale_dur;
                        let _ = write.send(Message::Pong(data)).await;
                    }
                    Some(Ok(Message::Pong(_))) => {
                        deadline = tokio::time::Instant::now() + stale_dur;
                    }
                    Some(Ok(Message::Text(text))) => {
                        deadline = tokio::time::Instant::now() + stale_dur;
                        let msg: Value = match serde_json::from_str(&text) {
                            Ok(v) => v,
                            Err(e) => {
                                warn!("Invalid JSON from Hyperliquid for {user}: {e}");
                                continue;
                            }
                        };
                        let channel = msg.get("channel").and_then(Value::as_str).unwrap_or("");
                        if channel == "orderUpdates" || channel == "userFills" {
                            let data = msg.get("data").cloned().unwrap_or(Value::Null);
                            on_message(user.to_string(), channel.to_string(), data).await;
                        } else if channel == "error" {
                            warn!("Hyperliquid error for {user}: {:?}", msg.get("data"));
                        }
                    }
                    Some(Ok(_)) => {
                        deadline = tokio::time::Instant::now() + stale_dur;
                    }
                }
            }
        }
    }
}
