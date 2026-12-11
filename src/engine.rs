//! Per-wallet Hyperliquid order/fill state, event detection, enrichment, and 5s batching.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::future::join_all;
use serde_json::Value;
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::hyperliquid::{BoxFuture, HyperliquidInfo, WalletStream};

pub const HIDDEN_STATUSES: [&str; 2] = ["iocCancelRejected", "badAloPxRejected"];
pub const IMMEDIATE_TIFS: [&str; 3] = ["Ioc", "FrontendMarket", "LiquidationMarket"];
pub const MAX_GAP_LOOKUPS: usize = 20;
pub const BULK_ENRICH_MIN: usize = 10;
pub const MAX_CONCURRENT_LOOKUPS: usize = 5;
pub const SEED_GRACE_MS: i64 = 60_000;
const MAX_SEEN_TIDS: usize = 5000;

pub fn closed_kind(status: &str) -> Option<&'static str> {
    if status == "rejected" || status.ends_with("Rejected") {
        return Some("rejected");
    }
    if status == "canceled" || status == "scheduledCancel" || status.ends_with("Canceled") {
        return Some("canceled");
    }
    None
}

#[derive(Debug, Clone)]
pub struct OrderEvent {
    pub kind: String,   // "new" | "canceled" | "triggered" | "rejected"
    pub status: String, // raw Hyperliquid status
    pub order: Value,   // WsBasicOrder / order dict
    pub info: Option<Value>,
}

impl OrderEvent {
    pub fn new(kind: &str, status: &str, order: Value, info: Option<Value>) -> Self {
        Self {
            kind: kind.to_string(),
            status: status.to_string(),
            order,
            info,
        }
    }

    pub fn oid(&self) -> i64 {
        self.order.get("oid").and_then(Value::as_i64).unwrap_or(0)
    }

    pub fn coin(&self) -> &str {
        self.order
            .get("coin")
            .and_then(Value::as_str)
            .unwrap_or("")
    }

    pub fn side(&self) -> &str {
        self.order
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or("")
    }
}

#[derive(Debug, Default)]
pub struct WalletState {
    pub open_orders: HashMap<i64, Value>,
    pub triggered: HashSet<i64>,
    pub seen_tids: HashSet<i64>,
    pub tid_order: VecDeque<i64>,
    pub last_fill_time: i64,
    pub connected_once: bool,
    pub seeded_ms: i64,
    pub got_fill_snapshot: bool,
    pub pending_fills: Vec<Value>,
    pub pending_orders: Vec<OrderEvent>,
    pub filled_oids: HashSet<i64>,
}

impl WalletState {
    pub fn remember_tid(&mut self, tid: i64) {
        if self.tid_order.len() == MAX_SEEN_TIDS {
            if let Some(old) = self.tid_order.pop_front() {
                self.seen_tids.remove(&old);
            }
        }
        self.tid_order.push_back(tid);
        self.seen_tids.insert(tid);
    }
}

pub type Notifier =
    Arc<dyn Fn(String, Vec<Value>, Vec<OrderEvent>) -> BoxFuture<'static, ()> + Send + Sync>;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub struct Engine {
    info: Arc<dyn HyperliquidInfo>,
    ws_url: String,
    notify: Notifier,
    interval: Duration,
    streams: Mutex<HashMap<String, WalletStream>>,
    state: Mutex<HashMap<String, WalletState>>,
    flush_task: Mutex<Option<JoinHandle<()>>>,
}

impl Engine {
    pub fn new(
        info: Arc<dyn HyperliquidInfo>,
        ws_url: String,
        notify: Notifier,
        batch_interval_secs: f64,
    ) -> Arc<Self> {
        Arc::new(Self {
            info,
            ws_url,
            notify,
            interval: Duration::from_secs_f64(batch_interval_secs.max(0.1)),
            streams: Mutex::new(HashMap::new()),
            state: Mutex::new(HashMap::new()),
            flush_task: Mutex::new(None),
        })
    }

    pub async fn start(self: &Arc<Self>) {
        let eng = Arc::clone(self);
        let handle = tokio::spawn(async move {
            loop {
                tokio::time::sleep(eng.interval).await;
                let addrs: Vec<String> = {
                    let guard = eng.state.lock().await;
                    guard.keys().cloned().collect()
                };
                for addr in addrs {
                    eng.flush(&addr).await;
                }
            }
        });
        *self.flush_task.lock().await = Some(handle);
    }

    pub async fn stop(&self) {
        if let Some(task) = self.flush_task.lock().await.take() {
            task.abort();
            let _ = task.await;
        }
        let mut streams = self.streams.lock().await;
        for (_, mut stream) in streams.drain() {
            stream.stop().await;
        }
    }

    pub async fn insert_test_wallet(&self, addr: &str) {
        self.state
            .lock()
            .await
            .insert(addr.to_string(), WalletState::default());
    }

    pub async fn open_order_oids(&self, addr: &str) -> HashSet<i64> {
        self.state
            .lock()
            .await
            .get(addr)
            .map(|st| st.open_orders.keys().copied().collect())
            .unwrap_or_default()
    }

    pub async fn open_orders_snapshot(&self, addr: &str) -> Option<HashMap<i64, Value>> {
        let guard = self.state.lock().await;
        let st = guard.get(addr)?;
        if !st.connected_once {
            return None;
        }
        Some(st.open_orders.clone())
    }

    pub async fn tracked_addresses(&self) -> HashSet<String> {
        self.streams.lock().await.keys().cloned().collect()
    }

    pub async fn sync(self: &Arc<Self>, addresses: &HashSet<String>) {
        let mut to_stop = Vec::new();
        {
            let mut streams = self.streams.lock().await;
            let existing: Vec<String> = streams.keys().cloned().collect();
            for addr in existing {
                if !addresses.contains(&addr) {
                    if let Some(s) = streams.remove(&addr) {
                        to_stop.push((addr, s));
                    }
                }
            }
        }
        for (addr, mut stream) in to_stop {
            stream.stop().await;
            self.state.lock().await.remove(&addr);
            info!("Stopped tracking {addr}");
        }

        let to_start: Vec<String> = {
            let streams = self.streams.lock().await;
            addresses
                .iter()
                .filter(|a| !streams.contains_key(*a))
                .cloned()
                .collect()
        };

        for addr in to_start {
            self.state
                .lock()
                .await
                .insert(addr.clone(), WalletState::default());
            let eng_msg = Arc::clone(self);
            let on_message = Arc::new(move |u: String, ch: String, data: Value| {
                let eng = Arc::clone(&eng_msg);
                Box::pin(async move {
                    eng.handle_message(&u, &ch, &data).await;
                }) as BoxFuture<'static, ()>
            });
            let eng_conn = Arc::clone(self);
            let on_connect = Arc::new(move |u: String| {
                let eng = Arc::clone(&eng_conn);
                Box::pin(async move { eng.on_connect(&u).await })
                    as BoxFuture<'static, Result<(), String>>
            });
            let stream = WalletStream::spawn(
                self.ws_url.clone(),
                addr.clone(),
                on_message,
                on_connect,
            );
            self.streams.lock().await.insert(addr.clone(), stream);
            info!("Started tracking {addr}");
        }
    }

    pub async fn on_connect(&self, user: &str) -> Result<(), String> {
        {
            let guard = self.state.lock().await;
            if !guard.contains_key(user) {
                return Ok(());
            }
        }

        let fresh_list = self.info.open_orders(user).await?;
        let mut fresh: HashMap<i64, Value> = fresh_list
            .into_iter()
            .filter_map(|o| o.get("oid").and_then(Value::as_i64).map(|oid| (oid, o)))
            .collect();

        let (connected_once, gone): (bool, Vec<i64>) = {
            let mut guard = self.state.lock().await;
            let Some(st) = guard.get_mut(user) else {
                return Ok(());
            };
            if st.connected_once {
                for (oid, o) in &fresh {
                    if !st.open_orders.contains_key(oid) {
                        st.pending_orders
                            .push(OrderEvent::new("new", "open", o.clone(), Some(o.clone())));
                    }
                }
                let gone: Vec<i64> = st
                    .open_orders
                    .keys()
                    .copied()
                    .filter(|oid| !fresh.contains_key(oid))
                    .collect();
                (true, gone)
            } else {
                (false, Vec::new())
            }
        };

        if connected_once {
            if gone.len() > MAX_GAP_LOOKUPS {
                warn!(
                    "{} orders closed for {user} while disconnected; checking {MAX_GAP_LOOKUPS}",
                    gone.len()
                );
            }
            let mut vanished_events = Vec::new();
            for oid in gone.into_iter().take(MAX_GAP_LOOKUPS) {
                match self.info.order_details(user, oid).await {
                    Ok(Some(details)) => {
                        let status = details
                            .get("status")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let Some(order) = details.get("order").cloned() else {
                            continue;
                        };
                        if let Some(kind) = closed_kind(status) {
                            vanished_events.push(OrderEvent::new(
                                kind,
                                status,
                                order.clone(),
                                Some(order),
                            ));
                        } else if status != "filled" {
                            // Still live, on a HIP-3 dex that the seed doesn't cover.
                            fresh.insert(oid, order);
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        warn!("Could not look up order {oid} for {user}: {e}");
                    }
                }
            }
            let mut guard = self.state.lock().await;
            if let Some(st) = guard.get_mut(user) {
                st.pending_orders.extend(vanished_events);
                st.open_orders = fresh;
                st.connected_once = true;
                st.seeded_ms = now_ms();
            }
        } else {
            let mut guard = self.state.lock().await;
            if let Some(st) = guard.get_mut(user) {
                st.open_orders = fresh;
                st.connected_once = true;
                st.seeded_ms = now_ms();
            }
        }

        Ok(())
    }

    pub async fn handle_message(&self, user: &str, channel: &str, data: &Value) {
        let mut guard = self.state.lock().await;
        let Some(st) = guard.get_mut(user) else {
            return;
        };
        if channel == "userFills" {
            Self::handle_fills(st, data);
        } else if channel == "orderUpdates" {
            if let Some(arr) = data.as_array() {
                for upd in arr {
                    Self::handle_order_update(st, upd);
                }
            }
        }
    }

    fn handle_fills(st: &mut WalletState, data: &Value) {
        let mut fills: Vec<Value> = data
            .get("fills")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if data
            .get("isSnapshot")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            if !st.got_fill_snapshot {
                for f in &fills {
                    if let Some(tid) = f.get("tid").and_then(Value::as_i64) {
                        st.remember_tid(tid);
                    }
                    if let Some(t) = f.get("time").and_then(Value::as_i64) {
                        st.last_fill_time = st.last_fill_time.max(t);
                    }
                }
                st.got_fill_snapshot = true;
                return;
            }
            let cutoff = st.last_fill_time;
            fills.retain(|f| f.get("time").and_then(Value::as_i64).unwrap_or(0) >= cutoff);
        }
        fills.sort_by_key(|f| f.get("time").and_then(Value::as_i64).unwrap_or(0));
        for f in fills {
            let tid = match f.get("tid").and_then(Value::as_i64) {
                Some(t) => t,
                None => continue,
            };
            if st.seen_tids.contains(&tid) {
                continue;
            }
            st.remember_tid(tid);
            if let Some(t) = f.get("time").and_then(Value::as_i64) {
                st.last_fill_time = st.last_fill_time.max(t);
            }
            st.pending_fills.push(f);
        }
    }

    fn handle_order_update(st: &mut WalletState, upd: &Value) {
        let Some(order) = upd.get("order") else {
            return;
        };
        let status = upd.get("status").and_then(Value::as_str).unwrap_or("");
        let Some(oid) = order.get("oid").and_then(Value::as_i64) else {
            return;
        };
        if HIDDEN_STATUSES.contains(&status) {
            return;
        }
        let known_info = st.open_orders.get(&oid).and_then(|k| {
            if k.get("orderType").is_some() {
                Some(k.clone())
            } else {
                None
            }
        });

        if status == "open" {
            if let Some(existing) = st.open_orders.get_mut(&oid) {
                if let (Some(obj), Some(sz)) = (existing.as_object_mut(), order.get("sz")) {
                    obj.insert("sz".to_string(), sz.clone());
                }
                return;
            }
            st.open_orders.insert(oid, order.clone());
            let ts = order.get("timestamp").and_then(Value::as_i64).unwrap_or(0);
            if ts >= st.seeded_ms - SEED_GRACE_MS {
                st.pending_orders
                    .push(OrderEvent::new("new", status, order.clone(), None));
            }
        } else if status == "filled" {
            st.open_orders.remove(&oid);
            st.triggered.remove(&oid);
            st.filled_oids.insert(oid);
        } else if status == "triggered" {
            if st.triggered.insert(oid) {
                st.pending_orders.push(OrderEvent::new(
                    "triggered",
                    status,
                    order.clone(),
                    known_info,
                ));
            }
        } else if let Some(kind) = closed_kind(status) {
            st.open_orders.remove(&oid);
            st.triggered.remove(&oid);
            st.pending_orders.push(OrderEvent::new(
                kind,
                status,
                order.clone(),
                known_info,
            ));
        } else {
            debug!("Ignoring order status {status} for oid {oid}");
        }
    }

    pub async fn flush(&self, addr: &str) {
        let (fills, mut orders, filled) = {
            let mut guard = self.state.lock().await;
            let Some(st) = guard.get_mut(addr) else {
                return;
            };
            if st.pending_fills.is_empty() && st.pending_orders.is_empty() {
                st.filled_oids.clear();
                return;
            }
            let fills = std::mem::take(&mut st.pending_fills);
            let orders = std::mem::take(&mut st.pending_orders);
            let filled = std::mem::take(&mut st.filled_oids);
            (fills, orders, filled)
        };

        orders.retain(|e| !(e.kind == "new" && filled.contains(&e.oid())));

        self.enrich(addr, &mut orders).await;
        orders.retain(|e| !Self::is_immediate(e));
        if !fills.is_empty() || !orders.is_empty() {
            (self.notify)(addr.to_string(), fills, orders).await;
        }
    }

    fn is_immediate(e: &OrderEvent) -> bool {
        let Some(info) = e.info.as_ref() else {
            return false;
        };
        let tif = info.get("tif").and_then(Value::as_str).unwrap_or("");
        let is_trigger = info
            .get("isTrigger")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        (e.kind == "new" || e.kind == "canceled")
            && IMMEDIATE_TIFS.contains(&tif)
            && !is_trigger
    }

    async fn enrich(&self, addr: &str, events: &mut [OrderEvent]) {
        let oids: HashSet<i64> = events
            .iter()
            .filter(|e| e.info.is_none())
            .map(OrderEvent::oid)
            .collect();
        if oids.is_empty() {
            return;
        }
        let mut found: HashMap<i64, Value> = HashMap::new();
        if oids.len() >= BULK_ENRICH_MIN {
            match self.info.open_orders(addr).await {
                Ok(list) => {
                    for o in list {
                        if let Some(oid) = o.get("oid").and_then(Value::as_i64) {
                            if oids.contains(&oid) {
                                found.insert(oid, o);
                            }
                        }
                    }
                }
                Err(e) => warn!("Could not load open orders for {addr}: {e}"),
            }
        }

        let remaining: Vec<i64> = oids
            .iter()
            .copied()
            .filter(|oid| !found.contains_key(oid))
            .collect();

        if !remaining.is_empty() {
            let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_LOOKUPS));
            let futs = remaining.into_iter().map(|oid| {
                let info = Arc::clone(&self.info);
                let sem = Arc::clone(&sem);
                let addr_s = addr.to_string();
                async move {
                    let _permit = sem.acquire_owned().await.ok();
                    (oid, info.order_details(&addr_s, oid).await)
                }
            });
            for (oid, res) in join_all(futs).await {
                match res {
                    Ok(Some(details)) => {
                        if let Some(order) = details.get("order").cloned() {
                            found.insert(oid, order);
                        }
                    }
                    Ok(None) => {}
                    Err(e) => warn!("Could not enrich order {oid} for {addr}: {e}"),
                }
            }
        }

        {
            let mut guard = self.state.lock().await;
            if let Some(st) = guard.get_mut(addr) {
                for (oid, order) in &found {
                    if st.open_orders.contains_key(oid) {
                        st.open_orders.insert(*oid, order.clone());
                    }
                }
            }
        }

        for e in events.iter_mut() {
            if e.info.is_none() {
                if let Some(order) = found.get(&e.oid()) {
                    e.info = Some(order.clone());
                }
            }
        }
    }
}
