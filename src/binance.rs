//! Binance copy-trading lead traders: client with shared request pacer, trade poller,
//! latency logging, position reconstruction, and persistent SQLite incremental snapshots.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use reqwest::Method;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::hyperliquid::BoxFuture;
use crate::storage::{
    binance_history_id, binance_history_update_time, Storage, StoredBinanceTrade,
    StoredPositionHistory,
};

pub const API: &str = "https://www.binance.com/bapi/futures/v1/friendly/future/copy-trade";
pub const PROFILE_URL_PREFIX: &str = "https://www.binance.com/en/copy-trading/lead-details/";
pub const PAGE_SIZE: usize = 20;
pub const MAX_PAGES: usize = 5;
pub const LOOKBACK_MS: i64 = 24 * 3600 * 1000;
pub const FORGET_AFTER_MS: i64 = 2 * LOOKBACK_MS;
pub const GAP_BETWEEN_TRADERS_SECS: f64 = 1.0;
pub const REQUEST_GAP_SECS: f64 = 1.0;
pub const BUSY_COOLDOWN_SECS: f64 = 2.0;
pub const LATENCY_PATH: &str = "data/binance_latency.csv";
pub const HISTORY_PAGE_SIZE: usize = 50;
pub const HISTORY_PAGES: usize = 3;
pub const REBUILD_LOOKBACK_MS: i64 = 30 * 24 * 3600 * 1000;
pub const REBUILD_PAGE_SIZE: usize = 50;
pub const REBUILD_MAX_PAGES: usize = 12;
pub const SNAPSHOT_OVERLAP_MS: i64 = 5 * 60 * 1000;
pub const SNAPSHOT_RETENTION_MS: i64 = 90 * 24 * 3600 * 1000;

#[derive(Debug, Clone)]
pub struct BinanceError(pub String);

impl fmt::Display for BinanceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BinanceError {}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn dec_val(v: &Value) -> Decimal {
    if let Some(s) = v.as_str() {
        Decimal::from_str(s).unwrap_or(Decimal::ZERO)
    } else if let Some(n) = v.as_i64() {
        Decimal::from(n)
    } else if let Some(n) = v.as_u64() {
        Decimal::from(n)
    } else if let Some(f) = v.as_f64() {
        Decimal::from_str(&f.to_string()).unwrap_or(Decimal::ZERO)
    } else {
        Decimal::ZERO
    }
}

pub fn dec_opt(v: Option<&Value>) -> Option<Decimal> {
    match v {
        None | Some(Value::Null) => None,
        Some(val) => {
            if let Some(s) = val.as_str() {
                if s.is_empty() {
                    return None;
                }
                Decimal::from_str(s).ok()
            } else if let Some(n) = val.as_i64() {
                Some(Decimal::from(n))
            } else if let Some(n) = val.as_u64() {
                Some(Decimal::from(n))
            } else if let Some(f) = val.as_f64() {
                Decimal::from_str(&f.to_string()).ok()
            } else {
                None
            }
        }
    }
}

pub fn val_to_str(v: &Value) -> String {
    if let Some(s) = v.as_str() {
        s.to_string()
    } else if let Some(n) = v.as_i64() {
        n.to_string()
    } else if let Some(n) = v.as_u64() {
        n.to_string()
    } else if let Some(f) = v.as_f64() {
        f.to_string()
    } else {
        "0".to_string()
    }
}

#[async_trait]
pub trait BinanceApi: Send + Sync {
    async fn search(&self, nickname: &str) -> Result<Vec<Value>, BinanceError>;
    async fn detail(&self, portfolio_id: &str) -> Result<Value, BinanceError>;
    async fn trades(
        &self,
        portfolio_id: &str,
        start_ms: i64,
        end_ms: i64,
        page: usize,
        page_size: usize,
    ) -> Result<Vec<Value>, BinanceError>;
    async fn positions(&self, portfolio_id: &str) -> Result<Vec<Value>, BinanceError>;
    async fn position_history(
        &self,
        portfolio_id: &str,
        page: usize,
    ) -> Result<Vec<Value>, BinanceError>;
}

pub struct BinanceClient {
    http: reqwest::Client,
    base_url: String,
    min_gap: Duration,
    pacer: Mutex<Option<Instant>>,
}

impl Default for BinanceClient {
    fn default() -> Self {
        Self::new(REQUEST_GAP_SECS)
    }
}

impl BinanceClient {
    pub fn new(min_gap_secs: f64) -> Self {
        Self::with_base_url(API, min_gap_secs)
    }

    pub fn with_base_url(base_url: &str, min_gap_secs: f64) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .user_agent("Mozilla/5.0")
            .build()
            .expect("reqwest client build failed");
        Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
            min_gap: Duration::from_secs_f64(min_gap_secs.max(0.0)),
            pacer: Mutex::new(None),
        }
    }

    pub async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, BinanceError> {
        let mut next_at = self.pacer.lock().await;
        if let Some(target) = *next_at {
            let now = Instant::now();
            if target > now {
                tokio::time::sleep(target - now).await;
            }
        }

        let url = format!("{}{}", self.base_url, path);
        let mut req = self
            .http
            .request(method, &url)
            .header("Content-Type", "application/json");
        if let Some(b) = body {
            req = req.json(&b);
        }

        let mut cooldown = self.min_gap;
        let res = async {
            let resp = req
                .send()
                .await
                .map_err(|e| BinanceError(format!("request failed: {e}")))?;
            let status = resp.status();
            if !status.is_success() {
                return Err(BinanceError(format!("HTTP {status}")));
            }
            let data: Value = resp
                .json()
                .await
                .map_err(|e| BinanceError(format!("JSON decode failed: {e}")))?;
            if data.get("code").and_then(Value::as_str) != Some("000000") {
                if !self.min_gap.is_zero() {
                    cooldown = self
                        .min_gap
                        .max(Duration::from_secs_f64(BUSY_COOLDOWN_SECS));
                }
                let msg = data
                    .get("message")
                    .and_then(Value::as_str)
                    .or_else(|| data.get("code").and_then(Value::as_str))
                    .unwrap_or("Binance error");
                return Err(BinanceError(msg.to_string()));
            }
            Ok(data.get("data").cloned().unwrap_or(Value::Null))
        }
        .await;

        if !cooldown.is_zero() {
            *next_at = Some(Instant::now() + cooldown);
        }
        res
    }
}

#[async_trait]
impl BinanceApi for BinanceClient {
    async fn search(&self, nickname: &str) -> Result<Vec<Value>, BinanceError> {
        let data = self
            .request(
                Method::POST,
                "/home-page/query-list",
                Some(json!({
                    "pageNumber": 1,
                    "pageSize": 10,
                    "timeRange": "30D",
                    "dataType": "ROI",
                    "favoriteOnly": false,
                    "hideFull": false,
                    "nickname": nickname,
                    "order": "DESC",
                    "portfolioType": "ALL",
                })),
            )
            .await?;
        Ok(data
            .get("list")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    async fn detail(&self, portfolio_id: &str) -> Result<Value, BinanceError> {
        let data = self
            .request(
                Method::GET,
                &format!("/lead-portfolio/detail?portfolioId={portfolio_id}"),
                None,
            )
            .await?;
        Ok(if data.is_object() { data } else { json!({}) })
    }

    async fn trades(
        &self,
        portfolio_id: &str,
        start_ms: i64,
        end_ms: i64,
        page: usize,
        page_size: usize,
    ) -> Result<Vec<Value>, BinanceError> {
        let data = self
            .request(
                Method::POST,
                "/lead-portfolio/order-history",
                Some(json!({
                    "portfolioId": portfolio_id,
                    "startTime": start_ms,
                    "endTime": end_ms,
                    "pageNumber": page,
                    "pageSize": page_size,
                })),
            )
            .await?;
        Ok(data
            .get("list")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    async fn positions(&self, portfolio_id: &str) -> Result<Vec<Value>, BinanceError> {
        let data = self
            .request(
                Method::GET,
                &format!("/lead-data/positions?portfolioId={portfolio_id}"),
                None,
            )
            .await?;
        Ok(data.as_array().cloned().unwrap_or_default())
    }

    async fn position_history(
        &self,
        portfolio_id: &str,
        page: usize,
    ) -> Result<Vec<Value>, BinanceError> {
        let data = self
            .request(
                Method::POST,
                "/lead-portfolio/position-history",
                Some(json!({
                    "portfolioId": portfolio_id,
                    "pageNumber": page,
                    "pageSize": HISTORY_PAGE_SIZE,
                    "sort": "OPENING",
                })),
            )
            .await?;
        Ok(data
            .get("list")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }
}

pub type TradeKey = (String, String, String, i64);

pub fn trade_key(raw: &Value) -> TradeKey {
    (
        raw.get("symbol")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        raw.get("side")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        raw.get("positionSide")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        raw.get("orderTime").and_then(Value::as_i64).unwrap_or(0),
    )
}

pub fn direction(side: &str, position_side: &str) -> &'static str {
    if position_side == "LONG" {
        return if side == "BUY" {
            "Open Long"
        } else {
            "Close Long"
        };
    }
    if position_side == "SHORT" {
        return if side == "SELL" {
            "Open Short"
        } else {
            "Close Short"
        };
    }
    if side == "BUY" {
        "Buy"
    } else {
        "Sell"
    }
}

#[derive(Debug, Clone)]
pub struct BinanceTrade {
    pub symbol: String,
    pub base: String,
    pub side: String,
    pub position_side: String,
    pub order_type: String,
    pub qty: Decimal,
    pub price: Decimal,
    pub pnl: Decimal,
    pub time: i64,
    pub delay: f64,
    pub missed: bool,
    pub more: bool,
}

pub type BinanceNotifier =
    Arc<dyn Fn(String, Vec<BinanceTrade>) -> BoxFuture<'static, ()> + Send + Sync>;

struct PollerState {
    traders: HashSet<String>,
    seen: HashMap<String, HashMap<TradeKey, (Decimal, Decimal, i64)>>,
}

pub struct BinancePoller {
    client: Arc<dyn BinanceApi>,
    notify: BinanceNotifier,
    storage: Arc<Storage>,
    interval_secs: f64,
    latency_path: String,
    state: Mutex<PollerState>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl BinancePoller {
    pub fn new(
        client: Arc<dyn BinanceApi>,
        notify: BinanceNotifier,
        storage: Arc<Storage>,
        interval_secs: f64,
        latency_path: String,
    ) -> Arc<Self> {
        Arc::new(Self {
            client,
            notify,
            storage,
            interval_secs,
            latency_path,
            state: Mutex::new(PollerState {
                traders: HashSet::new(),
                seen: HashMap::new(),
            }),
            task: Mutex::new(None),
        })
    }

    pub async fn sync(&self, portfolio_ids: &HashSet<String>) {
        let mut st = self.state.lock().await;
        let removed: Vec<String> = st.traders.difference(portfolio_ids).cloned().collect();
        for pid in removed {
            st.seen.remove(&pid);
            info!("Stopped tracking Binance trader {pid}");
        }
        for pid in portfolio_ids.difference(&st.traders) {
            info!("Started tracking Binance trader {pid}");
        }
        st.traders = portfolio_ids.clone();
    }

    pub async fn tracked_traders(&self) -> HashSet<String> {
        self.state.lock().await.traders.clone()
    }

    pub async fn seen_keys(&self, pid: &str) -> HashSet<TradeKey> {
        self.state
            .lock()
            .await
            .seen
            .get(pid)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub async fn start(self: &Arc<Self>) {
        let poller = Arc::clone(self);
        let handle = tokio::spawn(async move {
            let mut failures: HashMap<String, usize> = HashMap::new();
            loop {
                let started = Instant::now();
                let mut pids: Vec<String> = {
                    let st = poller.state.lock().await;
                    st.traders.iter().cloned().collect()
                };
                pids.sort();
                for pid in pids {
                    match poller.poll(&pid).await {
                        Ok(()) => {
                            if failures.remove(&pid).unwrap_or(0) >= 3 {
                                info!("Binance trader {pid} is reachable again");
                            }
                        }
                        Err(e) => {
                            let count = failures.entry(pid.clone()).or_insert(0);
                            *count += 1;
                            if *count == 3 {
                                warn!("Binance check failed for {pid} ({count} in a row): {e}");
                            } else {
                                debug!("Binance check failed for {pid} ({count} in a row): {e}");
                            }
                        }
                    }
                    tokio::time::sleep(Duration::from_secs_f64(GAP_BETWEEN_TRADERS_SECS)).await;
                }
                let elapsed = started.elapsed().as_secs_f64();
                let wait = (poller.interval_secs - elapsed).max(1.0);
                tokio::time::sleep(Duration::from_secs_f64(wait)).await;
            }
        });
        *self.task.lock().await = Some(handle);
    }

    pub async fn stop(&self) {
        if let Some(handle) = self.task.lock().await.take() {
            handle.abort();
            let _ = handle.await;
        }
    }

    async fn fetch(&self, pid: &str, now: i64) -> Result<(Vec<Value>, bool), BinanceError> {
        let seen_snapshot: Option<HashSet<TradeKey>> = {
            let st = self.state.lock().await;
            st.seen.get(pid).map(|m| m.keys().cloned().collect())
        };
        let mut trades = Vec::new();
        let mut hit_limit = false;
        for page in 1..=MAX_PAGES {
            let batch = self
                .client
                .trades(pid, now - LOOKBACK_MS, now, page, PAGE_SIZE)
                .await?;
            let batch_len = batch.len();
            let last_in_seen = batch
                .last()
                .map(|last| {
                    seen_snapshot
                        .as_ref()
                        .map(|s| s.contains(&trade_key(last)))
                        .unwrap_or(false)
                })
                .unwrap_or(false);
            trades.extend(batch);
            if batch_len < PAGE_SIZE || seen_snapshot.is_none() || last_in_seen {
                break;
            }
            if page == MAX_PAGES {
                hit_limit = true;
            }
        }
        Ok((trades, hit_limit))
    }

    pub async fn poll(&self, pid: &str) -> Result<(), BinanceError> {
        self.poll_at(pid, now_ms()).await
    }

    pub async fn poll_at(&self, pid: &str, now: i64) -> Result<(), BinanceError> {
        let (raw, hit_limit) = self.fetch(pid, now).await?;
        let mut new_trades: Vec<BinanceTrade> = Vec::new();

        {
            let mut st = self.state.lock().await;
            if !st.seen.contains_key(pid) {
                let cursor = self.storage.binance_cursor(pid);
                if cursor.is_none() && raw.is_empty() {
                    self.storage.set_binance_cursor(pid, now);
                }
                let mut seen_map = HashMap::new();
                for t in &raw {
                    let qty = t.get("executedQty").map(dec_val).unwrap_or(Decimal::ZERO);
                    let pnl = t.get("totalPnl").map(dec_val).unwrap_or(Decimal::ZERO);
                    let updated = t
                        .get("orderUpdateTime")
                        .and_then(Value::as_i64)
                        .unwrap_or(0);
                    seen_map.insert(trade_key(t), (qty, pnl, updated));
                    if let Some(c) = cursor {
                        if updated > c {
                            new_trades.push(Self::build_trade(t, qty, pnl, now, true, false));
                        }
                    }
                }
                st.seen.insert(pid.to_string(), seen_map);
            } else {
                let seen_map = st.seen.get_mut(pid).unwrap();
                let mut sorted_raw = raw.clone();
                sorted_raw.sort_by_key(|t| {
                    t.get("orderUpdateTime")
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                });
                for t in &sorted_raw {
                    let key = trade_key(t);
                    let qty = t.get("executedQty").map(dec_val).unwrap_or(Decimal::ZERO);
                    let pnl = t.get("totalPnl").map(dec_val).unwrap_or(Decimal::ZERO);
                    let updated = t
                        .get("orderUpdateTime")
                        .and_then(Value::as_i64)
                        .unwrap_or(0);
                    let existed = seen_map.contains_key(&key);
                    let (old_qty, old_pnl, old_updated) = seen_map
                        .get(&key)
                        .copied()
                        .unwrap_or((Decimal::ZERO, Decimal::ZERO, 0));
                    if qty > old_qty {
                        new_trades.push(Self::build_trade(
                            t,
                            qty - old_qty,
                            pnl - old_pnl,
                            now,
                            false,
                            old_qty > Decimal::ZERO,
                        ));
                        seen_map.insert(key, (qty, pnl, updated.max(old_updated)));
                    } else if existed && updated > old_updated {
                        seen_map.insert(key, (old_qty, old_pnl, updated));
                    }
                }
            }

            let present: HashSet<TradeKey> = raw.iter().map(trade_key).collect();
            if let Some(seen_map) = st.seen.get_mut(pid) {
                seen_map.retain(|k, (_, _, updated)| {
                    present.contains(k) || *updated >= now - FORGET_AFTER_MS
                });
            }
        }

        if let Some(max_update) = raw
            .iter()
            .filter_map(|t| t.get("orderUpdateTime").and_then(Value::as_i64))
            .max()
        {
            self.storage.set_binance_cursor(pid, max_update);
        }

        if let Some(sync_state) = self.storage.binance_sync_state(pid) {
            if !raw.is_empty() {
                let stored: Vec<StoredBinanceTrade> = raw.iter().map(raw_to_stored_trade).collect();
                self.storage.upsert_binance_trades(pid, &stored);
            }
            let synced_ms = sync_state.synced_ms;
            if !hit_limit && synced_ms >= now - LOOKBACK_MS {
                let oldest = raw
                    .iter()
                    .filter_map(|t| t.get("orderUpdateTime").and_then(Value::as_i64))
                    .min()
                    .unwrap_or(now - LOOKBACK_MS);
                if raw.len() < PAGE_SIZE || oldest <= synced_ms {
                    self.storage.update_binance_synced_ms(pid, now);
                }
            }
        }

        if !new_trades.is_empty() {
            new_trades.sort_by_key(|t| t.time);
            let live: Vec<&BinanceTrade> = new_trades.iter().filter(|t| !t.missed).collect();
            self.record_latency(pid, &live, now);
            (self.notify)(pid.to_string(), new_trades).await;
        }

        Ok(())
    }

    fn build_trade(
        raw: &Value,
        qty: Decimal,
        pnl: Decimal,
        now: i64,
        missed: bool,
        more: bool,
    ) -> BinanceTrade {
        let symbol = raw
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let base = raw
            .get("baseAsset")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .unwrap_or_else(|| symbol.clone());
        let side = raw
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let position_side = raw
            .get("positionSide")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let order_type = raw
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let price = raw.get("avgPrice").map(dec_val).unwrap_or(Decimal::ZERO);
        let time = raw
            .get("orderUpdateTime")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let delay = (now - time).max(0) as f64 / 1000.0;
        BinanceTrade {
            symbol,
            base,
            side,
            position_side,
            order_type,
            qty,
            price,
            pnl,
            time,
            delay,
            missed,
            more,
        }
    }

    fn record_latency(&self, pid: &str, trades: &[&BinanceTrade], now: i64) {
        if trades.is_empty() {
            return;
        }
        let path = Path::new(&self.latency_path);
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = fs::create_dir_all(parent);
            }
        }
        let new_file = !path.exists();
        match OpenOptions::new().create(true).append(true).open(path) {
            Ok(file) => {
                let mut wtr = csv::Writer::from_writer(file);
                if new_file {
                    let _ = wtr.write_record([
                        "seen_ms",
                        "portfolio_id",
                        "symbol",
                        "trade_ms",
                        "delay_s",
                        "poll_interval_s",
                    ]);
                }
                for t in trades {
                    let _ = wtr.write_record([
                        now.to_string(),
                        pid.to_string(),
                        t.symbol.clone(),
                        t.time.to_string(),
                        format!("{:.1}", t.delay),
                        format!("{}", self.interval_secs),
                    ]);
                }
                let _ = wtr.flush();
            }
            Err(e) => warn!("Could not record Binance delays: {e}"),
        }
        for t in trades {
            info!(
                "Binance trade {pid} {} seen {:.1}s after it happened",
                t.symbol, t.delay
            );
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LatencyStats {
    pub count: usize,
    pub median: f64,
    pub p90: f64,
    pub max: f64,
}

pub fn latency_summary(path: &str, last: usize) -> Option<LatencyStats> {
    let mut rdr = csv::Reader::from_path(path).ok()?;
    let headers = rdr.headers().ok()?.clone();
    let delay_idx = headers.iter().position(|h| h == "delay_s")?;
    let mut all = Vec::new();
    for rec in rdr.records() {
        let rec = rec.ok()?;
        let val = rec.get(delay_idx)?.parse::<f64>().ok()?;
        all.push(val);
    }
    if all.is_empty() {
        return None;
    }
    let start = all.len().saturating_sub(last);
    let mut delays = all[start..].to_vec();
    delays.sort_by(|a, b| a.total_cmp(b));
    let n = delays.len();
    let pick = |q: f64| delays[((q * n as f64) as usize).min(n - 1)];
    Some(LatencyStats {
        count: n,
        median: pick(0.5),
        p90: pick(0.9),
        max: *delays.last().unwrap(),
    })
}

// ---- Open positions ---------------------------------------------------------

pub fn base_asset(symbol: &str) -> &str {
    for quote in ["USDT", "USDC", "BUSD"] {
        if let Some(stripped) = symbol.strip_suffix(quote) {
            if !stripped.is_empty() {
                return stripped;
            }
        }
    }
    symbol
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinancePosition {
    pub symbol: String,
    pub base: String,
    pub long: bool,
    pub qty: Option<Decimal>,
    pub entry: Option<Decimal>,
    pub opened: Option<i64>,
    pub mark: Option<Decimal>,
    pub pnl: Option<Decimal>,
    pub leverage: Option<String>,
    pub partly_closed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PositionsMeta {
    pub shown: bool,
    pub cut_off: bool,
}

fn make_position(
    symbol: &str,
    long: bool,
    qty: Option<Decimal>,
    entry: Option<Decimal>,
    opened: Option<i64>,
) -> BinancePosition {
    BinancePosition {
        symbol: symbol.to_string(),
        base: base_asset(symbol).to_string(),
        long,
        qty,
        entry,
        opened,
        mark: None,
        pnl: None,
        leverage: None,
        partly_closed: false,
    }
}

pub fn shown_positions(raw: &[Value]) -> Vec<BinancePosition> {
    let mut out = Vec::new();
    for p in raw {
        let amount = p
            .get("positionAmount")
            .map(dec_val)
            .unwrap_or(Decimal::ZERO);
        if amount.is_zero() {
            continue;
        }
        let symbol = p.get("symbol").and_then(Value::as_str).unwrap_or("");
        let side = p.get("positionSide").and_then(Value::as_str).unwrap_or("");
        let long = side == "LONG" || (side == "BOTH" && amount > Decimal::ZERO);
        let mut pos = make_position(
            symbol,
            long,
            Some(amount.abs()),
            dec_opt(p.get("entryPrice")),
            None,
        );
        pos.mark = dec_opt(p.get("markPrice"));
        pos.pnl = dec_opt(p.get("unrealizedProfit"));
        pos.leverage = p.get("leverage").and_then(|v| {
            if v.is_null() {
                None
            } else {
                Some(val_to_str(v))
            }
        });
        out.push(pos);
    }
    out
}

pub fn rebuild_positions(trades: &[Value], history: &[Value]) -> Vec<BinancePosition> {
    let mut last_end: HashMap<(String, String), i64> = HashMap::new();
    let mut partly_closed: HashMap<(String, String), &Value> = HashMap::new();
    for h in history {
        let sym = h
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let side = h
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_uppercase();
        let key = (sym, side);
        if h.get("status").and_then(Value::as_str) == Some("All Closed") {
            let closed = h.get("closed").and_then(Value::as_i64).unwrap_or(0);
            let entry = last_end.entry(key).or_insert(0);
            *entry = (*entry).max(closed);
        } else {
            partly_closed.entry(key).or_insert(h);
        }
    }

    struct Book {
        size: Decimal,
        cost: Decimal,
        opened: Option<i64>,
        early: bool,
    }

    let mut sorted_trades: Vec<&Value> = trades.iter().collect();
    sorted_trades.sort_by_key(|t| {
        t.get("orderUpdateTime")
            .and_then(Value::as_i64)
            .unwrap_or(0)
    });

    let mut books: HashMap<(String, String), Book> = HashMap::new();
    let mut book_order: Vec<(String, String)> = Vec::new();

    for t in sorted_trades {
        let fill_time = t
            .get("orderUpdateTime")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let side = t.get("positionSide").and_then(Value::as_str).unwrap_or("");
        let symbol = t.get("symbol").and_then(Value::as_str).unwrap_or("");
        let trade_side = t.get("side").and_then(Value::as_str).unwrap_or("");
        let exec_qty = t.get("executedQty").map(dec_val).unwrap_or(Decimal::ZERO);

        let (start, delta) = if side == "BOTH" {
            let s_long = *last_end
                .get(&(symbol.to_string(), "LONG".to_string()))
                .unwrap_or(&0);
            let s_short = *last_end
                .get(&(symbol.to_string(), "SHORT".to_string()))
                .unwrap_or(&0);
            let d = if trade_side == "BUY" {
                exec_qty
            } else {
                -exec_qty
            };
            (s_long.max(s_short), d)
        } else {
            let s = *last_end
                .get(&(symbol.to_string(), side.to_string()))
                .unwrap_or(&0);
            let opening = (trade_side == "BUY") == (side == "LONG");
            let d = if opening { exec_qty } else { -exec_qty };
            (s, d)
        };

        if fill_time <= start {
            continue;
        }

        let key = (symbol.to_string(), side.to_string());
        if !books.contains_key(&key) {
            book_order.push(key.clone());
            books.insert(
                key.clone(),
                Book {
                    size: Decimal::ZERO,
                    cost: Decimal::ZERO,
                    opened: None,
                    early: false,
                },
            );
        }
        let book = books.get_mut(&key).unwrap();
        let price = t.get("avgPrice").map(dec_val).unwrap_or(Decimal::ZERO);
        let size = book.size;

        if size.is_zero() || (size > Decimal::ZERO) == (delta > Decimal::ZERO) {
            book.cost += delta.abs() * price;
            if book.opened.is_none() {
                book.opened = Some(fill_time);
            }
            book.size = size + delta;
        } else if delta.abs() <= size.abs() {
            book.cost = book.cost * (size.abs() - delta.abs()) / size.abs();
            book.size = size + delta;
            if book.size.is_zero() {
                book.opened = None;
            }
        } else {
            book.size = size + delta;
            book.cost = book.size.abs() * price;
            book.opened = Some(fill_time);
        }

        if side != "BOTH" && book.size < Decimal::ZERO {
            book.early = true;
        }
    }

    let mut out = Vec::new();
    let mut seen: HashSet<(String, String)> = HashSet::new();
    for key in book_order {
        let book = &books[&key];
        if book.early || book.size.is_zero() {
            continue;
        }
        let (symbol, side) = &key;
        let long = side == "LONG" || (side == "BOTH" && book.size > Decimal::ZERO);
        let qty = book.size.abs();
        out.push(make_position(
            symbol,
            long,
            Some(qty),
            Some(book.cost / qty),
            book.opened,
        ));
        seen.insert((
            symbol.clone(),
            if long { "LONG" } else { "SHORT" }.to_string(),
        ));
    }

    for (key, h) in partly_closed {
        if !seen.contains(&key) {
            let mut pos = make_position(
                &key.0,
                key.1 == "LONG",
                None,
                dec_opt(h.get("avgCost")),
                h.get("opened").and_then(Value::as_i64),
            );
            pos.partly_closed = true;
            out.push(pos);
        }
    }

    out
}

fn raw_to_stored_trade(t: &Value) -> StoredBinanceTrade {
    StoredBinanceTrade {
        symbol: t
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        side: t
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        position_side: t
            .get("positionSide")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        order_time: t.get("orderTime").and_then(Value::as_i64).unwrap_or(0),
        order_update_time: t
            .get("orderUpdateTime")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        executed_qty: t
            .get("executedQty")
            .map(val_to_str)
            .unwrap_or_else(|| "0".to_string()),
        avg_price: t
            .get("avgPrice")
            .map(val_to_str)
            .unwrap_or_else(|| "0".to_string()),
        total_pnl: t
            .get("totalPnl")
            .map(val_to_str)
            .unwrap_or_else(|| "0".to_string()),
    }
}

fn stored_trade_to_raw(t: &StoredBinanceTrade) -> Value {
    json!({
        "symbol": t.symbol,
        "side": t.side,
        "positionSide": t.position_side,
        "orderTime": t.order_time,
        "orderUpdateTime": t.order_update_time,
        "executedQty": t.executed_qty,
        "avgPrice": t.avg_price,
        "totalPnl": t.total_pnl,
    })
}

fn raw_to_stored_history(h: &Value) -> StoredPositionHistory {
    StoredPositionHistory {
        position_id: binance_history_id(h),
        symbol: h
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        side: h
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        status: h
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        opened: h.get("opened").and_then(Value::as_i64),
        closed: h.get("closed").and_then(Value::as_i64),
        avg_cost: h.get("avgCost").and_then(|v| {
            if v.is_null() {
                None
            } else {
                Some(val_to_str(v))
            }
        }),
        update_time: binance_history_update_time(h),
    }
}

fn stored_history_to_raw(h: &StoredPositionHistory) -> Value {
    json!({
        "positionId": h.position_id,
        "symbol": h.symbol,
        "side": h.side,
        "status": h.status,
        "opened": h.opened,
        "closed": h.closed,
        "avgCost": h.avg_cost,
        "updateTime": h.update_time,
    })
}

async fn retry<F, Fut, T>(mut call: F, attempts: usize, wait_secs: f64) -> Result<T, BinanceError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, BinanceError>>,
{
    for attempt in 0..attempts {
        match call().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                if attempt + 1 == attempts {
                    return Err(e);
                }
                tokio::time::sleep(Duration::from_secs_f64(wait_secs * (attempt + 1) as f64)).await;
            }
        }
    }
    unreachable!()
}

pub type ProgressCallback = Arc<dyn Fn(String) -> BoxFuture<'static, ()> + Send + Sync>;

pub async fn load_positions(
    client: &dyn BinanceApi,
    portfolio_id: &str,
    show: bool,
    on_progress: Option<ProgressCallback>,
    storage: Option<&Storage>,
) -> Result<(Vec<BinancePosition>, PositionsMeta), BinanceError> {
    load_positions_at(client, portfolio_id, show, now_ms(), on_progress, storage).await
}

pub async fn load_positions_at(
    client: &dyn BinanceApi,
    portfolio_id: &str,
    show: bool,
    now: i64,
    on_progress: Option<ProgressCallback>,
    storage: Option<&Storage>,
) -> Result<(Vec<BinancePosition>, PositionsMeta), BinanceError> {
    if show {
        let raw = retry(|| client.positions(portfolio_id), 5, 2.0).await?;
        return Ok((
            shown_positions(&raw),
            PositionsMeta {
                shown: true,
                cut_off: false,
            },
        ));
    }

    let mut state = storage.and_then(|s| s.binance_sync_state(portfolio_id));
    if let Some(ref st) = state {
        if st.synced_ms < now - REBUILD_LOOKBACK_MS {
            state = None;
        }
    }

    if let Some(cb) = &on_progress {
        cb(if state.is_some() {
            "checking position history".to_string()
        } else {
            "reading position history".to_string()
        })
        .await;
    }

    let known_hist = match (&state, storage) {
        (Some(_), Some(s)) => Some(s.binance_position_history_versions(portfolio_id)),
        _ => None,
    };

    let mut fetched_history = Vec::new();
    for page in 1..=HISTORY_PAGES {
        let batch = retry(|| client.position_history(portfolio_id, page), 5, 2.0).await?;
        let batch_len = batch.len();
        if let (Some(known), Some(s)) = (&known_hist, storage) {
            let changed: Vec<StoredPositionHistory> = batch
                .iter()
                .filter(|h| {
                    let id = binance_history_id(h);
                    let status = h.get("status").and_then(Value::as_str).unwrap_or("");
                    let ut = binance_history_update_time(h);
                    known
                        .get(&id)
                        .map(|(st, t)| st != status || *t != ut)
                        .unwrap_or(true)
                })
                .map(raw_to_stored_history)
                .collect();
            let had_changes = !changed.is_empty();
            if had_changes {
                s.upsert_binance_position_history(portfolio_id, &changed);
            }
            if batch_len < HISTORY_PAGE_SIZE || !had_changes {
                break;
            }
        } else {
            fetched_history.extend(batch);
            if batch_len < HISTORY_PAGE_SIZE {
                break;
            }
        }
    }

    if let Some(s) = storage {
        if state.is_none() && !fetched_history.is_empty() {
            let stored: Vec<StoredPositionHistory> =
                fetched_history.iter().map(raw_to_stored_history).collect();
            s.upsert_binance_position_history(portfolio_id, &stored);
        }
    }

    let start_ms = match &state {
        Some(st) => (st.synced_ms - SNAPSHOT_OVERLAP_MS).max(now - REBUILD_LOOKBACK_MS),
        None => now - REBUILD_LOOKBACK_MS,
    };

    let mut fetched_trades = Vec::new();
    let mut hit_cap = true;
    for page in 1..=REBUILD_MAX_PAGES {
        if let Some(cb) = &on_progress {
            if state.is_some() && page == 1 {
                cb("checking new trades since snapshot".to_string()).await;
            } else if page == 1 || page % 3 == 0 {
                let verb = if state.is_some() {
                    "reading new trades"
                } else {
                    "reading trades"
                };
                cb(format!("{verb} (page {page}/{REBUILD_MAX_PAGES})")).await;
            }
        }
        let batch = retry(
            || client.trades(portfolio_id, start_ms, now, page, REBUILD_PAGE_SIZE),
            5,
            2.0,
        )
        .await?;
        let batch_len = batch.len();
        fetched_trades.extend(batch);
        if batch_len < REBUILD_PAGE_SIZE {
            hit_cap = false;
            break;
        }
    }

    let Some(s) = storage else {
        return Ok((
            rebuild_positions(&fetched_trades, &fetched_history),
            PositionsMeta {
                shown: false,
                cut_off: hit_cap,
            },
        ));
    };

    let retention_cutoff = now - SNAPSHOT_RETENTION_MS;
    let stored_fetched: Vec<StoredBinanceTrade> =
        fetched_trades.iter().map(raw_to_stored_trade).collect();
    let (oldest_ms, cut_off) = match &state {
        Some(st) if !hit_cap => {
            s.upsert_binance_trades(portfolio_id, &stored_fetched);
            let oldest = st.oldest_ms.max(retention_cutoff);
            let co = st.cut_off && (now - oldest < REBUILD_LOOKBACK_MS);
            (oldest, co)
        }
        _ => {
            let oldest = if hit_cap {
                fetched_trades
                    .iter()
                    .filter_map(|t| t.get("orderUpdateTime").and_then(Value::as_i64))
                    .min()
                    .unwrap_or(start_ms)
            } else {
                start_ms
            };
            s.replace_binance_trades(portfolio_id, &stored_fetched);
            (oldest, hit_cap)
        }
    };

    s.set_binance_sync_state(portfolio_id, now, oldest_ms, cut_off);
    s.prune_binance_snapshot(portfolio_id, retention_cutoff);
    let all_trades: Vec<Value> = s
        .binance_trades(portfolio_id)
        .iter()
        .map(stored_trade_to_raw)
        .collect();
    let all_history: Vec<Value> = s
        .binance_position_history(portfolio_id)
        .iter()
        .map(stored_history_to_raw)
        .collect();

    Ok((
        rebuild_positions(&all_trades, &all_history),
        PositionsMeta {
            shown: false,
            cut_off,
        },
    ))
}
