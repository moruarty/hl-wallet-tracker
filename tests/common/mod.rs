#![allow(dead_code)]

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::sync::Mutex as AsyncMutex;

use hl_wallet_tracker::binance::{BinanceApi, BinanceError, BinanceTrade};
use hl_wallet_tracker::bot::{Clock, TrackerBot, MAX_SAVED_LISTS};
use hl_wallet_tracker::config::Config;
use hl_wallet_tracker::engine::OrderEvent;
use hl_wallet_tracker::hyperliquid::HyperliquidInfo;
use hl_wallet_tracker::storage::Storage;
use hl_wallet_tracker::telegram::{
    BotCommandDef, InlineButton, SentMessage, TelegramApi, TgChat, TgError, TgMessage, TgUpdate,
};

pub const ALLOWED: i64 = 111;
pub const OTHER: i64 = 222;
pub const WALLET: &str = "0xabababababababababababababababababababab";
pub const PID: &str = "5075281354358777856";
pub const NOW: i64 = 1_800_000_000_000;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn msg(chat_id: i64, message_id: i64, text: &str) -> TgMessage {
    TgMessage {
        message_id,
        chat: TgChat { id: chat_id },
        text: Some(text.to_string()),
    }
}

pub fn args(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

pub fn full_order(oid: i64) -> Value {
    json!({
        "coin": "ETH",
        "side": "A",
        "limitPx": "3500.0",
        "sz": "1.0",
        "origSz": "1.0",
        "oid": oid,
        "timestamp": 1,
        "orderType": "Limit",
        "isTrigger": false,
        "triggerPx": "0.0",
        "reduceOnly": false,
        "isPositionTpsl": false,
        "tif": "Gtc",
    })
}

pub fn full_order_with(oid: i64, overrides: Value) -> Value {
    let mut base = full_order(oid);
    if let (Some(dst), Some(src)) = (base.as_object_mut(), overrides.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    base
}

pub fn take_profit(oid: i64) -> Value {
    full_order_with(
        oid,
        json!({
            "orderType": "Take Profit Market",
            "isTrigger": true,
            "reduceOnly": true,
            "tif": Value::Null,
            "triggerPx": "3500.0",
            "triggerCondition": "Price above 3500",
        }),
    )
}

pub fn stop_loss(oid: i64) -> Value {
    full_order_with(
        oid,
        json!({
            "orderType": "Stop Market",
            "isTrigger": true,
            "reduceOnly": true,
            "tif": Value::Null,
            "limitPx": "2900.0",
            "triggerPx": "2900.0",
            "triggerCondition": "Price below 2900",
        }),
    )
}

pub fn basic_order_update(
    oid: i64,
    status: &str,
    side: &str,
    sz: &str,
    px: &str,
    ts: Option<i64>,
) -> Value {
    let ts = ts.unwrap_or_else(now_ms);
    json!({
        "order": {
            "coin": "ETH",
            "side": side,
            "limitPx": px,
            "sz": sz,
            "oid": oid,
            "timestamp": ts,
            "origSz": sz,
        },
        "status": status,
        "statusTimestamp": ts,
    })
}

pub fn order_details(order: Value, status: &str) -> Value {
    json!({
        "order": order,
        "status": status,
        "statusTimestamp": 2,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn hl_fill(
    tid: i64,
    oid: i64,
    coin: &str,
    sz: &str,
    px: &str,
    side: &str,
    dir: &str,
    time: i64,
    pnl: &str,
) -> Value {
    json!({
        "coin": coin,
        "px": px,
        "sz": sz,
        "side": side,
        "time": time,
        "startPosition": "0",
        "dir": dir,
        "closedPnl": pnl,
        "hash": "0x",
        "oid": oid,
        "crossed": true,
        "fee": "0.1",
        "tid": tid,
        "feeToken": "USDC",
    })
}

pub fn b_trade(base: &str, qty: &str, price: &str, symbol: Option<&str>) -> BinanceTrade {
    BinanceTrade {
        symbol: symbol
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("{base}USDT")),
        base: base.to_string(),
        side: "BUY".to_string(),
        position_side: "LONG".to_string(),
        order_type: "MARKET".to_string(),
        qty: qty.parse::<Decimal>().unwrap(),
        price: price.parse::<Decimal>().unwrap(),
        pnl: Decimal::ZERO,
        time: NOW,
        delay: 5.0,
        missed: false,
        more: false,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn raw_binance_trade(
    t: i64,
    symbol: &str,
    side: &str,
    pos: &str,
    qty: &str,
    price: &str,
    pnl: &str,
    kind: &str,
) -> Value {
    json!({
        "symbol": symbol,
        "side": side,
        "positionSide": pos,
        "orderTime": t,
        "orderUpdateTime": t,
        "executedQty": qty,
        "avgPrice": price,
        "totalPnl": pnl,
        "type": kind,
        "baseAsset": symbol.strip_suffix("USDT").unwrap_or(symbol),
        "quoteAsset": "USDT",
    })
}

// ---- Manual Clock -----------------------------------------------------------

pub struct ManualClock {
    epoch: StdMutex<f64>,
    mono: StdMutex<f64>,
}

impl ManualClock {
    pub fn new(epoch: f64, mono: f64) -> Arc<Self> {
        Arc::new(Self {
            epoch: StdMutex::new(epoch),
            mono: StdMutex::new(mono),
        })
    }

    pub fn advance(&self, secs: f64) {
        *self.epoch.lock().unwrap() += secs;
        *self.mono.lock().unwrap() += secs;
    }

    pub fn set_mono(&self, mono: f64) {
        *self.mono.lock().unwrap() = mono;
    }

    pub fn set_epoch(&self, epoch: f64) {
        *self.epoch.lock().unwrap() = epoch;
    }
}

impl Clock for ManualClock {
    fn now_epoch(&self) -> f64 {
        *self.epoch.lock().unwrap()
    }

    fn now_mono(&self) -> f64 {
        *self.mono.lock().unwrap()
    }
}

// ---- Fake Telegram ----------------------------------------------------------

#[derive(Debug, Clone)]
pub struct SentRecord {
    pub chat_id: i64,
    pub message_id: i64,
    pub text: String,
    pub reply_to: Option<i64>,
    pub button: Option<InlineButton>,
}

#[derive(Debug, Clone)]
pub struct EditRecord {
    pub chat_id: i64,
    pub message_id: i64,
    pub text: String,
}

#[derive(Debug, Clone)]
pub struct CallbackAnswer {
    pub id: String,
    pub text: Option<String>,
    pub show_alert: bool,
}

pub struct FakeTelegram {
    pub next_id: StdMutex<i64>,
    pub sent: StdMutex<Vec<SentRecord>>,
    pub edited: StdMutex<Vec<EditRecord>>,
    pub deleted: StdMutex<Vec<(i64, i64)>>,
    pub cleared_markup: StdMutex<Vec<(i64, i64)>>,
    pub answered_callbacks: StdMutex<Vec<CallbackAnswer>>,
    pub send_results: StdMutex<VecDeque<Result<SentMessage, TgError>>>,
    pub edit_results: StdMutex<VecDeque<Result<(), TgError>>>,
    pub send_attempts: StdMutex<usize>,
    pub edit_attempts: StdMutex<usize>,
}

impl FakeTelegram {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            next_id: StdMutex::new(10),
            sent: StdMutex::new(Vec::new()),
            edited: StdMutex::new(Vec::new()),
            deleted: StdMutex::new(Vec::new()),
            cleared_markup: StdMutex::new(Vec::new()),
            answered_callbacks: StdMutex::new(Vec::new()),
            send_results: StdMutex::new(VecDeque::new()),
            edit_results: StdMutex::new(VecDeque::new()),
            send_attempts: StdMutex::new(0),
            edit_attempts: StdMutex::new(0),
        })
    }

    pub fn last_text(&self) -> String {
        self.sent
            .lock()
            .unwrap()
            .last()
            .map(|r| r.text.clone())
            .expect("no telegram messages sent")
    }

    pub fn last_sent(&self) -> SentRecord {
        self.sent
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("no telegram messages sent")
    }

    pub fn all_sent(&self) -> Vec<SentRecord> {
        self.sent.lock().unwrap().clone()
    }

    pub fn all_edited(&self) -> Vec<EditRecord> {
        self.edited.lock().unwrap().clone()
    }

    pub fn clear_sent(&self) {
        self.sent.lock().unwrap().clear();
    }

    pub fn bump_next_id_at_least(&self, min_next: i64) {
        let mut id = self.next_id.lock().unwrap();
        if *id < min_next {
            *id = min_next;
        }
    }
}

#[async_trait]
impl TelegramApi for FakeTelegram {
    async fn get_me_username(&self) -> Result<Option<String>, TgError> {
        Ok(Some("tracker_bot".to_string()))
    }

    async fn get_updates(&self, _offset: i64, _timeout_secs: u64) -> Result<Vec<TgUpdate>, TgError> {
        Ok(Vec::new())
    }

    async fn set_my_commands(&self, _commands: &[BotCommandDef]) -> Result<(), TgError> {
        Ok(())
    }

    async fn send_message(
        &self,
        chat_id: i64,
        text: &str,
        reply_to_message_id: Option<i64>,
        button: Option<&InlineButton>,
    ) -> Result<SentMessage, TgError> {
        *self.send_attempts.lock().unwrap() += 1;
        if let Some(res) = self.send_results.lock().unwrap().pop_front() {
            if let Ok(ref s) = res {
                self.sent.lock().unwrap().push(SentRecord {
                    chat_id,
                    message_id: s.message_id,
                    text: text.to_string(),
                    reply_to: reply_to_message_id,
                    button: button.cloned(),
                });
            }
            return res;
        }
        let mut next = self.next_id.lock().unwrap();
        let mid = *next;
        *next += 1;
        self.sent.lock().unwrap().push(SentRecord {
            chat_id,
            message_id: mid,
            text: text.to_string(),
            reply_to: reply_to_message_id,
            button: button.cloned(),
        });
        Ok(SentMessage { message_id: mid })
    }

    async fn edit_message_text(
        &self,
        chat_id: i64,
        message_id: i64,
        text: &str,
    ) -> Result<(), TgError> {
        *self.edit_attempts.lock().unwrap() += 1;
        if let Some(res) = self.edit_results.lock().unwrap().pop_front() {
            if res.is_ok() {
                self.edited.lock().unwrap().push(EditRecord {
                    chat_id,
                    message_id,
                    text: text.to_string(),
                });
            }
            return res;
        }
        self.edited.lock().unwrap().push(EditRecord {
            chat_id,
            message_id,
            text: text.to_string(),
        });
        Ok(())
    }

    async fn clear_reply_markup(&self, chat_id: i64, message_id: i64) -> Result<(), TgError> {
        self.cleared_markup.lock().unwrap().push((chat_id, message_id));
        Ok(())
    }

    async fn delete_message(&self, chat_id: i64, message_id: i64) -> Result<(), TgError> {
        self.deleted.lock().unwrap().push((chat_id, message_id));
        Ok(())
    }

    async fn answer_callback_query(
        &self,
        callback_query_id: &str,
        text: Option<&str>,
        show_alert: bool,
    ) -> Result<(), TgError> {
        self.answered_callbacks.lock().unwrap().push(CallbackAnswer {
            id: callback_query_id.to_string(),
            text: text.map(ToString::to_string),
            show_alert,
        });
        Ok(())
    }
}

// ---- Fake Hyperliquid Info --------------------------------------------------

pub struct FakeInfo {
    pub orders: StdMutex<Vec<Value>>,
    pub details: StdMutex<HashMap<i64, Value>>,
    pub states: StdMutex<Vec<Value>>,
    pub state_calls: StdMutex<Vec<String>>,
    pub bulk_calls: StdMutex<usize>,
    pub lookups: StdMutex<usize>,
    pub fail_open_orders: StdMutex<Option<String>>,
    pub fail_states: StdMutex<Option<String>>,
}

impl FakeInfo {
    pub fn new(orders: Vec<Value>, details: HashMap<i64, Value>) -> Arc<Self> {
        Arc::new(Self {
            orders: StdMutex::new(orders),
            details: StdMutex::new(details),
            states: StdMutex::new(Vec::new()),
            state_calls: StdMutex::new(Vec::new()),
            bulk_calls: StdMutex::new(0),
            lookups: StdMutex::new(0),
            fail_open_orders: StdMutex::new(None),
            fail_states: StdMutex::new(None),
        })
    }
}

#[async_trait]
impl HyperliquidInfo for FakeInfo {
    async fn open_orders(&self, _user: &str) -> Result<Vec<Value>, String> {
        *self.bulk_calls.lock().unwrap() += 1;
        if let Some(err) = self.fail_open_orders.lock().unwrap().clone() {
            return Err(err);
        }
        Ok(self.orders.lock().unwrap().clone())
    }

    async fn clearinghouse_states(&self, user: &str) -> Result<Vec<Value>, String> {
        self.state_calls.lock().unwrap().push(user.to_string());
        if let Some(err) = self.fail_states.lock().unwrap().clone() {
            return Err(err);
        }
        Ok(self.states.lock().unwrap().clone())
    }

    async fn order_details(&self, _user: &str, oid: i64) -> Result<Option<Value>, String> {
        *self.lookups.lock().unwrap() += 1;
        Ok(self.details.lock().unwrap().get(&oid).cloned())
    }

    async fn spot_meta(&self) -> Result<Value, String> {
        Ok(json!({ "tokens": [], "universe": [] }))
    }
}

// ---- Fake Binance API -------------------------------------------------------

pub struct FakeBinance {
    pub search_results: StdMutex<Vec<Value>>,
    pub search_error: StdMutex<Option<String>>,
    pub detail_result: StdMutex<Result<Value, String>>,
    pub detail_calls: StdMutex<usize>,
    pub positions_result: StdMutex<Result<Vec<Value>, String>>,
    pub history_list: StdMutex<Vec<Value>>,
    pub history_error: StdMutex<Option<String>>,
    pub history_pages: StdMutex<Vec<usize>>,
    pub trades_list: StdMutex<Vec<Value>>,
    pub trades_error: StdMutex<Option<String>>,
    pub trade_calls: StdMutex<Vec<(i64, i64, usize, usize)>>,
    pub filter_trades_by_window: StdMutex<bool>,
    pub history_gate: AsyncMutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
}

impl FakeBinance {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            search_results: StdMutex::new(Vec::new()),
            search_error: StdMutex::new(None),
            detail_result: StdMutex::new(Ok(json!({
                "nickname": "熬鹰资本",
                "positionShow": false
            }))),
            detail_calls: StdMutex::new(0),
            positions_result: StdMutex::new(Ok(Vec::new())),
            history_list: StdMutex::new(Vec::new()),
            history_error: StdMutex::new(None),
            history_pages: StdMutex::new(Vec::new()),
            trades_list: StdMutex::new(Vec::new()),
            trades_error: StdMutex::new(None),
            trade_calls: StdMutex::new(Vec::new()),
            filter_trades_by_window: StdMutex::new(false),
            history_gate: AsyncMutex::new(None),
        })
    }
}

#[async_trait]
impl BinanceApi for FakeBinance {
    async fn search(&self, _nickname: &str) -> Result<Vec<Value>, BinanceError> {
        if let Some(err) = self.search_error.lock().unwrap().clone() {
            return Err(BinanceError(err));
        }
        Ok(self.search_results.lock().unwrap().clone())
    }

    async fn detail(&self, _portfolio_id: &str) -> Result<Value, BinanceError> {
        *self.detail_calls.lock().unwrap() += 1;
        self.detail_result
            .lock()
            .unwrap()
            .clone()
            .map_err(BinanceError)
    }

    async fn trades(
        &self,
        _portfolio_id: &str,
        start_ms: i64,
        end_ms: i64,
        page: usize,
        page_size: usize,
    ) -> Result<Vec<Value>, BinanceError> {
        self.trade_calls
            .lock()
            .unwrap()
            .push((start_ms, end_ms, page, page_size));
        if let Some(err) = self.trades_error.lock().unwrap().clone() {
            return Err(BinanceError(err));
        }
        let all = self.trades_list.lock().unwrap().clone();
        let filter = *self.filter_trades_by_window.lock().unwrap();
        let slice: Vec<Value> = if filter {
            all.into_iter()
                .filter(|t| {
                    let ut = t.get("orderUpdateTime").and_then(Value::as_i64).unwrap_or(0);
                    ut >= start_ms && ut <= end_ms
                })
                .collect()
        } else {
            all
        };
        let start = (page - 1) * page_size;
        if start >= slice.len() {
            return Ok(Vec::new());
        }
        let end = (start + page_size).min(slice.len());
        Ok(slice[start..end].to_vec())
    }

    async fn positions(&self, _portfolio_id: &str) -> Result<Vec<Value>, BinanceError> {
        self.positions_result
            .lock()
            .unwrap()
            .clone()
            .map_err(BinanceError)
    }

    async fn position_history(
        &self,
        _portfolio_id: &str,
        page: usize,
    ) -> Result<Vec<Value>, BinanceError> {
        self.history_pages.lock().unwrap().push(page);
        let gate = self.history_gate.lock().await.clone();
        if let Some((started, release)) = gate {
            started.notify_waiters();
            release.notified().await;
        }
        if let Some(err) = self.history_error.lock().unwrap().clone() {
            return Err(BinanceError(err));
        }
        let all = self.history_list.lock().unwrap().clone();
        let size = hl_wallet_tracker::binance::HISTORY_PAGE_SIZE;
        let start = (page - 1) * size;
        if start >= all.len() {
            return Ok(Vec::new());
        }
        let end = (start + size).min(all.len());
        Ok(all[start..end].to_vec())
    }
}

// ---- Test Bot Builder -------------------------------------------------------

pub struct TestBotHarness {
    pub bot: Arc<TrackerBot>,
    pub tg: Arc<FakeTelegram>,
    pub info: Arc<FakeInfo>,
    pub binance: Arc<FakeBinance>,
    pub clock: Arc<ManualClock>,
}

pub fn make_bot_harness(dir: &Path, allowed: &[i64]) -> TestBotHarness {
    make_bot_harness_with_cap(dir, allowed, MAX_SAVED_LISTS)
}

pub fn make_bot_harness_with_cap(
    dir: &Path,
    allowed: &[i64],
    max_saved_lists: usize,
) -> TestBotHarness {
    let db_path = dir.join("t.db").to_string_lossy().to_string();
    let latency_path = dir.join("latency.csv").to_string_lossy().to_string();
    let cfg = Config {
        bot_token: "123:abc".to_string(),
        allowed_chat_ids: allowed.iter().copied().collect::<HashSet<i64>>(),
        batch_interval_secs: 5.0,
        binance_poll_interval_secs: 15.0,
        db_path: db_path.clone(),
        hl_api_url: "http://unused".to_string(),
        hl_ws_url: "ws://127.0.0.1:1".to_string(),
        log_level: "INFO".to_string(),
    };
    let storage = Arc::new(Storage::open(&db_path).expect("open test db"));
    let info = FakeInfo::new(Vec::new(), HashMap::new());
    let binance = FakeBinance::new();
    let tg = FakeTelegram::new();
    let clock = ManualClock::new(10_000.0, 1000.0);
    let bot = TrackerBot::with_deps(
        cfg,
        storage,
        info.clone(),
        binance.clone(),
        tg.clone(),
        clock.clone(),
        latency_path,
        max_saved_lists,
    );
    TestBotHarness {
        bot,
        tg,
        info,
        binance,
        clock,
    }
}

pub fn make_order_event(kind: &str, order: Value) -> OrderEvent {
    let status = if kind == "new" { "open" } else { kind };
    OrderEvent::new(kind, status, order.clone(), Some(order))
}
