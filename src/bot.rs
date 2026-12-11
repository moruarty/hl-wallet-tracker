//! Telegram commands, notifications, live chase cards, in-flight Binance dedup, and polling loop.

use std::collections::{HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rand::RngCore;
use regex::Regex;
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::{broadcast, Mutex, RwLock};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::binance::{
    latency_summary, load_positions, now_ms, BinanceApi, BinanceClient, BinanceError,
    BinancePoller, BinancePosition, BinanceTrade, PositionsMeta, ProgressCallback, LATENCY_PATH,
};
use crate::config::Config;
use crate::engine::{Engine, OrderEvent};
use crate::formatting::{
    binance_link, extract_positions, filter_binance_trades, filter_hl_events,
    format_binance_positions, format_binance_update, format_open_orders, format_order_details,
    format_positions, format_update, html_escape, infer_position_from_fills, is_hl_coin_muted,
    num, short_addr, wallet_link, CoinNames, LiveCard, PositionContext, PositionSnapshot,
};
use crate::hyperliquid::{BoxFuture, HyperliquidInfo, InfoClient};
use crate::storage::{Storage, TrackedWallet};
use crate::telegram::{
    BotCommandDef, InlineButton, SentMessage, TelegramApi, TelegramClient, TgCallbackQuery,
    TgError, TgMessage, TgUpdate,
};

pub const MAX_WALLETS: usize = 10;
pub const MAX_BINANCE_TRADERS: usize = 20;
pub const SHOW_ALL_PREFIX: &str = "all:";
pub const MAX_SAVED_LISTS: usize = 200;
pub const BINANCE_POSITIONS_CACHE_TTL_SECS: f64 = 30.0;
pub const HL_POSITIONS_CACHE_TTL_SECS: f64 = 10.0;
pub const LIVE_CARD_WINDOW_SECS: f64 = 180.0;
pub const MAX_ACTIVE_CHASE_AGE_SECS: f64 = 24.0 * 3600.0;

pub const HELP: &str = concat!(
    "<b>Hyperliquid wallet tracker</b>\n",
    "/track &lt;wallet&gt; [label] · start tracking a wallet in this chat\n",
    "/untrack &lt;wallet or label&gt; · stop tracking\n",
    "/listwallets · wallets tracked in this chat\n",
    "/orders [wallet or label] · current open orders\n",
    "/positions [wallet or label] · current open positions\n",
    "/track_binance &lt;name, ID or profile link&gt; [label] · track a Binance copy-trading lead trader\n",
    "/untrack_binance &lt;ID or label&gt; · stop tracking a Binance trader\n",
    "/binance_positions [ID or label] · a Binance trader's open positions\n",
    "/binance_delay · how long Binance trades take to show up\n",
    "/mute &lt;wallet or label&gt; &lt;ticker&gt; · mute a ticker for one tracked wallet/trader (/mute to list)\n",
    "/unmute &lt;wallet or label&gt; &lt;ticker&gt; · unmute a ticker\n",
    "/filter [amount|off] · hide alerts below a USD value (e.g. /filter 1000)\n",
    "/chatid · show this chat's ID\n\n",
    "Hyperliquid: new/canceled/triggered orders (limits, take profits, stop losses) and fills, ",
    "batched every few seconds.\n",
    "Binance: completed trades, checked every few seconds. Pending orders aren't visible there."
);

fn address_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^0x[0-9a-fA-F]{40}$").unwrap())
}

fn binance_id_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?:^|lead-details/)(\d{15,25})(?:$|[/?#])").unwrap())
}

pub trait Clock: Send + Sync {
    fn now_epoch(&self) -> f64;
    fn now_mono(&self) -> f64;
}

pub struct SystemClock {
    origin: tokio::time::Instant,
}

impl Default for SystemClock {
    fn default() -> Self {
        Self {
            origin: tokio::time::Instant::now(),
        }
    }
}

impl Clock for SystemClock {
    fn now_epoch(&self) -> f64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64()
    }

    fn now_mono(&self) -> f64 {
        self.origin.elapsed().as_secs_f64()
    }
}

type CachedBinancePos = (f64, Vec<BinancePosition>, PositionsMeta, i64);
type CachedHlPos = (f64, HashMap<String, PositionSnapshot>);
type PosResult = Result<(Vec<BinancePosition>, PositionsMeta, i64), BinanceError>;

struct InflightPos {
    progress_tx: broadcast::Sender<String>,
    latest_step: Arc<Mutex<String>>,
    result_rx: tokio::sync::watch::Receiver<Option<PosResult>>,
    task: JoinHandle<()>,
}

struct SavedLists {
    order: VecDeque<String>,
    map: HashMap<String, (i64, Vec<String>)>,
    cap: usize,
}

impl SavedLists {
    fn new(cap: usize) -> Self {
        Self {
            order: VecDeque::new(),
            map: HashMap::new(),
            cap,
        }
    }

    fn insert(&mut self, token: String, chat_id: i64, pages: Vec<String>) {
        self.order.push_back(token.clone());
        self.map.insert(token, (chat_id, pages));
        while self.map.len() > self.cap {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
    }

    fn get(&self, token: &str) -> Option<&(i64, Vec<String>)> {
        self.map.get(token)
    }

    fn len(&self) -> usize {
        self.map.len()
    }
}

pub struct TrackerBot {
    pub cfg: Config,
    pub storage: Arc<Storage>,
    pub info: Arc<dyn HyperliquidInfo>,
    pub binance: Arc<dyn BinanceApi>,
    pub tg: Arc<dyn TelegramApi>,
    pub coin_names: Arc<RwLock<CoinNames>>,
    pub engine: Arc<Engine>,
    pub binance_poller: Arc<BinancePoller>,
    pub clock: Arc<dyn Clock>,
    pub latency_path: String,
    pub bot_username: RwLock<Option<String>>,
    saved_lists: Mutex<SavedLists>,
    last_msg_id: Mutex<HashMap<i64, i64>>,
    live_cards: Mutex<HashMap<(i64, String), LiveCard>>,
    hl_pos_cache: Mutex<HashMap<String, CachedHlPos>>,
    binance_pos_cache: Mutex<HashMap<String, CachedBinancePos>>,
    binance_pos_inflight: Mutex<HashMap<String, Arc<InflightPos>>>,
}

impl TrackerBot {
    pub fn new(cfg: Config) -> Result<Arc<Self>, String> {
        let storage = Arc::new(
            Storage::open(&cfg.db_path)
                .map_err(|e| format!("Could not open SQLite DB {}: {e}", cfg.db_path))?,
        );
        let info: Arc<dyn HyperliquidInfo> = Arc::new(InfoClient::new(&cfg.hl_api_url));
        let binance: Arc<dyn BinanceApi> = Arc::new(BinanceClient::default());
        let tg: Arc<dyn TelegramApi> = Arc::new(TelegramClient::new(&cfg.bot_token));
        let clock: Arc<dyn Clock> = Arc::new(SystemClock::default());
        Ok(Self::with_deps(
            cfg,
            storage,
            info,
            binance,
            tg,
            clock,
            LATENCY_PATH.to_string(),
            MAX_SAVED_LISTS,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_deps(
        cfg: Config,
        storage: Arc<Storage>,
        info: Arc<dyn HyperliquidInfo>,
        binance: Arc<dyn BinanceApi>,
        tg: Arc<dyn TelegramApi>,
        clock: Arc<dyn Clock>,
        latency_path: String,
        max_saved_lists: usize,
    ) -> Arc<Self> {
        let bot_weak_cell: Arc<OnceLock<std::sync::Weak<TrackerBot>>> = Arc::new(OnceLock::new());

        let hl_weak = Arc::clone(&bot_weak_cell);
        let hl_notify = Arc::new(
            move |addr: String, fills: Vec<Value>, orders: Vec<OrderEvent>| {
                let cell = Arc::clone(&hl_weak);
                Box::pin(async move {
                    if let Some(bot) = cell.get().and_then(|w| w.upgrade()) {
                        bot.notify(&addr, &fills, &orders).await;
                    }
                }) as BoxFuture<'static, ()>
            },
        );
        let engine = Engine::new(
            Arc::clone(&info),
            cfg.hl_ws_url.clone(),
            hl_notify,
            cfg.batch_interval_secs,
        );

        let bn_weak = Arc::clone(&bot_weak_cell);
        let bn_notify = Arc::new(move |pid: String, trades: Vec<BinanceTrade>| {
            let cell = Arc::clone(&bn_weak);
            Box::pin(async move {
                if let Some(bot) = cell.get().and_then(|w| w.upgrade()) {
                    bot.notify_binance(&pid, &trades).await;
                }
            }) as BoxFuture<'static, ()>
        });
        let binance_poller = BinancePoller::new(
            Arc::clone(&binance),
            bn_notify,
            Arc::clone(&storage),
            cfg.binance_poll_interval_secs,
            latency_path.clone(),
        );

        let bot = Arc::new(Self {
            cfg,
            storage,
            info,
            binance,
            tg,
            coin_names: Arc::new(RwLock::new(CoinNames::new())),
            engine,
            binance_poller,
            clock,
            latency_path,
            bot_username: RwLock::new(None),
            saved_lists: Mutex::new(SavedLists::new(max_saved_lists)),
            last_msg_id: Mutex::new(HashMap::new()),
            live_cards: Mutex::new(HashMap::new()),
            hl_pos_cache: Mutex::new(HashMap::new()),
            binance_pos_cache: Mutex::new(HashMap::new()),
            binance_pos_inflight: Mutex::new(HashMap::new()),
        });
        let _ = bot_weak_cell.set(Arc::downgrade(&bot));
        bot
    }

    pub async fn init(self: &Arc<Self>) {
        match self.info.spot_meta().await {
            Ok(meta) => self.coin_names.write().await.load_spot_meta(&meta),
            Err(e) => warn!("Could not load spot metadata; spot coins will show as @id: {e}"),
        }
        match self.tg.get_me_username().await {
            Ok(u) => *self.bot_username.write().await = u,
            Err(e) => warn!("Could not fetch bot username via getMe: {e}"),
        }
        let commands = vec![
            BotCommandDef {
                command: "track".into(),
                description: "Track a wallet: /track <wallet> [label]".into(),
            },
            BotCommandDef {
                command: "untrack".into(),
                description: "Stop tracking: /untrack <wallet or label>".into(),
            },
            BotCommandDef {
                command: "listwallets".into(),
                description: "List tracked wallets".into(),
            },
            BotCommandDef {
                command: "orders".into(),
                description: "Open orders: /orders [wallet or label]".into(),
            },
            BotCommandDef {
                command: "positions".into(),
                description: "Open positions: /positions [wallet or label]".into(),
            },
            BotCommandDef {
                command: "track_binance".into(),
                description: "Track a Binance lead trader: /track_binance <name, ID or link> [label]"
                    .into(),
            },
            BotCommandDef {
                command: "untrack_binance".into(),
                description: "Stop tracking a Binance trader: /untrack_binance <ID or label>".into(),
            },
            BotCommandDef {
                command: "binance_positions".into(),
                description: "A Binance trader's open positions: /binance_positions [ID or label]"
                    .into(),
            },
            BotCommandDef {
                command: "binance_delay".into(),
                description: "How long Binance trades take to show up".into(),
            },
            BotCommandDef {
                command: "mute".into(),
                description: "Mute a ticker: /mute <wallet or label> <ticker>".into(),
            },
            BotCommandDef {
                command: "unmute".into(),
                description: "Unmute a ticker: /unmute <wallet or label> <ticker>".into(),
            },
            BotCommandDef {
                command: "filter".into(),
                description: "Minimum alert size in USD: /filter <amount|off>".into(),
            },
            BotCommandDef {
                command: "chatid".into(),
                description: "Show this chat's ID".into(),
            },
            BotCommandDef {
                command: "help".into(),
                description: "Help".into(),
            },
        ];
        if let Err(e) = self.tg.set_my_commands(&commands).await {
            warn!("Could not set bot commands: {e}");
        }

        let now_epoch = self.clock.now_epoch();
        self.storage.prune_chase_states(
            now_epoch - LIVE_CARD_WINDOW_SECS,
            Some(now_epoch - MAX_ACTIVE_CHASE_AGE_SECS),
        );
        self.engine.start().await;
        self.sync_hl().await;
        self.sync_binance().await;
        self.binance_poller.start().await;

        let hl_count: HashSet<String> = self.storage.all().into_iter().map(|w| w.address).collect();
        let bn_count: HashSet<String> = self
            .storage
            .all_binance()
            .into_iter()
            .map(|t| t.address)
            .collect();
        info!(
            "Bot started; tracking {} wallet(s) and {} Binance trader(s)",
            hl_count.len(),
            bn_count.len()
        );
    }

    pub async fn shutdown(&self) {
        let inflight = self.binance_pos_inflight.lock().await;
        for entry in inflight.values() {
            entry.task.abort();
        }
        drop(inflight);
        self.engine.stop().await;
        self.binance_poller.stop().await;
    }

    pub async fn run(self: &Arc<Self>) {
        self.init().await;
        let mut offset: i64 = 0;
        let mut backoff = 1.0_f64;

        let shutdown_fut = shutdown_signal();
        tokio::pin!(shutdown_fut);

        loop {
            tokio::select! {
                _ = &mut shutdown_fut => {
                    info!("Shutdown signal received");
                    break;
                }
                res = self.tg.get_updates(offset, 30) => {
                    match res {
                        Ok(updates) => {
                            backoff = 1.0;
                            for upd in updates {
                                offset = offset.max(upd.update_id + 1);
                                self.handle_update(upd).await;
                            }
                        }
                        Err(TgError::RetryAfter(secs)) => {
                            warn!("Telegram getUpdates flood control; waiting {secs:.0}s");
                            tokio::time::sleep(Duration::from_secs_f64(secs + 0.5)).await;
                        }
                        Err(e) => {
                            warn!("Telegram polling error ({e}); retrying in {backoff:.0}s");
                            tokio::time::sleep(Duration::from_secs_f64(backoff)).await;
                            backoff = (backoff * 2.0).min(30.0);
                        }
                    }
                }
            }
        }
        self.shutdown().await;
    }

    pub async fn sync_hl(&self) {
        let addrs: HashSet<String> = self.storage.all().into_iter().map(|w| w.address).collect();
        self.engine.sync(&addrs).await;
    }

    pub async fn sync_binance(&self) {
        let pids: HashSet<String> = self
            .storage
            .all_binance()
            .into_iter()
            .map(|t| t.address)
            .collect();
        self.binance_poller.sync(&pids).await;
    }

    // ---- Test / inspection helpers -------------------------------------------

    pub async fn saved_lists_len(&self) -> usize {
        self.saved_lists.lock().await.len()
    }

    pub async fn clear_binance_pos_cache(&self) {
        self.binance_pos_cache.lock().await.clear();
    }

    pub async fn note_message(&self, chat_id: i64, message_id: i64) {
        if message_id > 0 {
            let mut guard = self.last_msg_id.lock().await;
            let entry = guard.entry(chat_id).or_insert(0);
            if message_id > *entry {
                *entry = message_id;
            }
        }
    }

    // ---- Update routing ------------------------------------------------------

    pub async fn handle_update(self: &Arc<Self>, update: TgUpdate) {
        if let Some(msg) = update.effective_message() {
            self.note_message(msg.chat.id, msg.message_id).await;
        }

        if let Some(query) = update.callback_query {
            let data = query.data.as_deref().unwrap_or("");
            if data.starts_with(SHOW_ALL_PREFIX) {
                let bot = Arc::clone(self);
                tokio::spawn(async move {
                    bot.on_show_all(query).await;
                });
            }
            return;
        }

        let Some(msg) = update.message.or(update.channel_post) else {
            return;
        };
        let Some(text) = msg.text.as_deref() else {
            return;
        };
        let username = self.bot_username.read().await.clone();
        let Some((cmd, args)) = parse_command(text, username.as_deref()) else {
            return;
        };

        if cmd == "chatid" {
            self.cmd_chatid(&msg).await;
            return;
        }
        if !self.cfg.allowed_chat_ids.contains(&msg.chat.id) {
            return;
        }

        match cmd.as_str() {
            "start" | "help" => self.cmd_help(&msg).await,
            "track" => self.cmd_track(&msg, &args).await,
            "untrack" => self.cmd_untrack(&msg, &args).await,
            "listwallets" => self.cmd_list(&msg).await,
            "untrack_binance" => self.cmd_untrack_binance(&msg, &args).await,
            "binance_delay" => self.cmd_binance_delay(&msg).await,
            "mute" => self.cmd_mute(&msg, &args).await,
            "unmute" => self.cmd_unmute(&msg, &args).await,
            "filter" => self.cmd_filter(&msg, &args).await,
            // Slow network lookups run non-blocking so they never hold up other commands.
            "orders" | "positions" | "track_binance" | "binance_positions" => {
                let bot = Arc::clone(self);
                tokio::spawn(async move {
                    match cmd.as_str() {
                        "orders" => bot.cmd_orders(&msg, &args).await,
                        "positions" => bot.cmd_positions(&msg, &args).await,
                        "track_binance" => bot.cmd_track_binance(&msg, &args).await,
                        "binance_positions" => bot.cmd_binance_positions(&msg, &args).await,
                        _ => {}
                    }
                });
            }
            _ => {}
        }
    }

    pub fn command_is_allowed(&self, chat_id: i64, text: &str, bot_username: Option<&str>) -> bool {
        let Some((cmd, _)) = parse_command(text, bot_username) else {
            return false;
        };
        if cmd == "chatid" {
            return true;
        }
        if !self.cfg.allowed_chat_ids.contains(&chat_id) {
            return false;
        }
        matches!(
            cmd.as_str(),
            "start"
                | "help"
                | "track"
                | "untrack"
                | "listwallets"
                | "orders"
                | "positions"
                | "track_binance"
                | "untrack_binance"
                | "binance_delay"
                | "binance_positions"
                | "mute"
                | "unmute"
                | "filter"
        )
    }

    // ---- Notifications -------------------------------------------------------

    async fn chase_positions(
        &self,
        address: &str,
        force_refresh: bool,
        chasing_coins: &[String],
        fills: &[Value],
    ) -> Option<PositionContext> {
        let now = self.clock.now_mono();
        if !force_refresh {
            let cache = self.hl_pos_cache.lock().await;
            if let Some((expires, map)) = cache.get(address) {
                if *expires > now {
                    return Some(PositionContext {
                        positions: map.clone(),
                        authoritative: true,
                    });
                }
            }
        }
        match self.info.clearinghouse_states(address).await {
            Ok(states) if !states.is_empty() => {
                let mut map = extract_positions(&states);
                for c in chasing_coins {
                    if !map.contains_key(c) && c.contains(':') && !c.starts_with("xyz:") {
                        if let Some(inferred) = infer_position_from_fills(c, fills) {
                            map.insert(c.clone(), inferred);
                        }
                    }
                }
                self.hl_pos_cache.lock().await.insert(
                    address.to_string(),
                    (now + HL_POSITIONS_CACHE_TTL_SECS, map.clone()),
                );
                Some(PositionContext {
                    positions: map,
                    authoritative: true,
                })
            }
            Ok(_) => None,
            Err(e) => {
                warn!("Could not load current positions for chase card ({address}): {e}");
                let mut fallback = HashMap::new();
                for c in chasing_coins {
                    if let Some(inferred) = infer_position_from_fills(c, fills) {
                        fallback.insert(c.clone(), inferred);
                    }
                }
                if fallback.is_empty() {
                    None
                } else {
                    Some(PositionContext {
                        positions: fallback,
                        authoritative: false,
                    })
                }
            }
        }
    }

    pub async fn notify(&self, address: &str, fills: &[Value], orders: &[OrderEvent]) {
        let now = self.clock.now_mono();
        let now_epoch = self.clock.now_epoch();
        let idle_cutoff = now_epoch - LIVE_CARD_WINDOW_SECS;
        let active_cutoff = now_epoch - MAX_ACTIVE_CHASE_AGE_SECS;
        self.storage
            .prune_chase_states(idle_cutoff, Some(active_cutoff));

        {
            let mut cards = self.live_cards.lock().await;
            if cards.len() > 100 {
                cards.retain(|_, c| {
                    (c.has_active_chase() && now - c.updated_at <= MAX_ACTIVE_CHASE_AGE_SECS)
                        || now - c.updated_at <= LIVE_CARD_WINDOW_SECS
                });
            }
        }

        let coin_names = self.coin_names.read().await.clone();
        let live_open = self.engine.open_orders_snapshot(address).await;
        let mut fetched_positions: Option<Option<PositionContext>> = None;

        for w in self.storage.all() {
            if w.address != address || !self.cfg.allowed_chat_ids.contains(&w.chat_id) {
                continue;
            }
            let muted = self.storage.muted_tickers(w.chat_id, address);
            let min_usd = self.storage.min_notional(w.chat_id);
            let (chat_fills, chat_orders) =
                filter_hl_events(fills, orders, &coin_names, &muted, min_usd);
            if chat_fills.is_empty() && chat_orders.is_empty() {
                continue;
            }

            let new_plain: HashSet<i64> = chat_orders
                .iter()
                .filter(|e| e.kind == "new" && !is_trigger_event(e))
                .map(OrderEvent::oid)
                .collect();
            let can_plain: HashSet<i64> = chat_orders
                .iter()
                .filter(|e| e.kind == "canceled" && !is_trigger_event(e))
                .map(OrderEvent::oid)
                .collect();
            let blinks: HashSet<i64> = new_plain.intersection(&can_plain).copied().collect();
            let non_blink_orders: Vec<OrderEvent> = chat_orders
                .iter()
                .filter(|e| !((e.kind == "new" || e.kind == "canceled") && blinks.contains(&e.oid())))
                .cloned()
                .collect();
            let details = format_order_details(&w.label, address, &non_blink_orders, &coin_names);

            if details.is_empty() {
                let mut coins: HashSet<String> = chat_fills
                    .iter()
                    .filter_map(|f| f.get("coin").and_then(Value::as_str).map(ToString::to_string))
                    .collect();
                for e in &chat_orders {
                    coins.insert(e.coin().to_string());
                }
                let mut saved_sessions = HashMap::new();
                for c in &coins {
                    if let Some(s) = self.storage.get_chase_state(
                        w.chat_id,
                        address,
                        c,
                        idle_cutoff,
                        Some(active_cutoff),
                    ) {
                        saved_sessions.insert(c.clone(), s);
                    }
                }

                let key = (w.chat_id, address.to_string());
                let last_id = self.last_msg_id.lock().await.get(&w.chat_id).copied();
                let existing = self.live_cards.lock().await.get(&key).cloned();
                let still_live = existing.as_ref().map(|ex| {
                    (ex.has_active_chase() && now - ex.updated_at <= MAX_ACTIVE_CHASE_AGE_SECS)
                        || now - ex.updated_at <= LIVE_CARD_WINDOW_SECS
                }).unwrap_or(false);
                let can_edit = still_live
                    && existing
                        .as_ref()
                        .map(|ex| ex.message_id > 0 && Some(ex.message_id) == last_id)
                        .unwrap_or(false);

                let mut card = if can_edit {
                    existing.unwrap()
                } else {
                    LiveCard::new()
                };
                let mut chased = card.apply(
                    &chat_fills,
                    &chat_orders,
                    Some(&saved_sessions),
                    live_open.as_ref(),
                );
                if live_open.is_none() && min_usd > Decimal::ZERO {
                    let kept_tids: HashSet<i64> = chat_fills
                        .iter()
                        .filter_map(|f| f.get("tid").and_then(Value::as_i64))
                        .collect();
                    let kept_cancel_oids: HashSet<i64> = chat_orders
                        .iter()
                        .filter(|e| e.kind == "canceled")
                        .map(OrderEvent::oid)
                        .collect();
                    let dropped_fills: Vec<Value> = fills
                        .iter()
                        .filter(|f| {
                            let coin = f.get("coin").and_then(Value::as_str).unwrap_or("");
                            !is_hl_coin_muted(coin, &coin_names, &muted)
                                && !f
                                    .get("tid")
                                    .and_then(Value::as_i64)
                                    .map(|t| kept_tids.contains(&t))
                                    .unwrap_or(false)
                        })
                        .cloned()
                        .collect();
                    let dropped_cancels: Vec<OrderEvent> = orders
                        .iter()
                        .filter(|e| {
                            e.kind == "canceled"
                                && !is_hl_coin_muted(e.coin(), &coin_names, &muted)
                                && !kept_cancel_oids.contains(&e.oid())
                        })
                        .cloned()
                        .collect();
                    if !dropped_fills.is_empty() || !dropped_cancels.is_empty() {
                        card.prune_filtered_closings(&dropped_fills, &dropped_cancels);
                        for (c, cs) in &card.coins {
                            if cs.is_chasing() {
                                chased.insert(c.clone(), cs.clone());
                            }
                        }
                    }
                }
                for (c, cs) in &chased {
                    self.storage.save_chase_state(
                        w.chat_id,
                        address,
                        c,
                        &cs.to_session_dict(),
                        now_epoch,
                        cs.has_active_limit(),
                    );
                }
                if card.is_empty() {
                    continue;
                }
                let pos_ctx = if card.has_any_chase() {
                    if fetched_positions.is_none() {
                        let chasing_coins = card.chasing_coins();
                        let mut all_fills: Vec<Value> = fills.to_vec();
                        for (_, cs) in &card.coins {
                            all_fills.extend(cs.fills.iter().cloned());
                        }
                        let loaded = self
                            .chase_positions(address, !fills.is_empty(), &chasing_coins, &all_fills)
                            .await;
                        fetched_positions = Some(loaded);
                    }
                    fetched_positions.as_ref().and_then(|o| o.as_ref())
                } else {
                    None
                };
                let mut pages = card.format(&w.label, address, &coin_names, pos_ctx);
                if pages.len() == 1 {
                    if can_edit {
                        if self
                            .edit_message(w.chat_id, card.message_id, &pages[0], 3)
                            .await
                        {
                            card.updated_at = now;
                            self.live_cards.lock().await.insert(key, card);
                            continue;
                        }
                        // Edit failed (e.g. deleted); start fresh with just this batch.
                        card = LiveCard::new();
                        card.apply(
                            &chat_fills,
                            &chat_orders,
                            Some(&saved_sessions),
                            live_open.as_ref(),
                        );
                        if card.is_empty() {
                            continue;
                        }
                        pages = card.format(&w.label, address, &coin_names, pos_ctx);
                    }
                    if let Some(sent) = self.send(w.chat_id, &pages[0], 3, None).await {
                        if sent.message_id > 0 {
                            card.message_id = sent.message_id;
                            card.updated_at = now;
                            self.live_cards.lock().await.insert(key, card);
                            self.note_message(w.chat_id, sent.message_id).await;
                        }
                    }
                    continue;
                }
                self.live_cards.lock().await.remove(&key);
            }

            let pages = format_update(&w.label, address, &chat_fills, &chat_orders, &coin_names);
            let button = if !details.is_empty() {
                Some(self.show_all_button(w.chat_id, details).await)
            } else {
                None
            };
            let last_idx = pages.len().saturating_sub(1);
            for (i, text) in pages.iter().enumerate() {
                let btn = if i == last_idx { button.as_ref() } else { None };
                self.send(w.chat_id, text, 3, btn).await;
            }
        }
    }

    pub async fn notify_binance(&self, portfolio_id: &str, trades: &[BinanceTrade]) {
        for t in self.storage.all_binance() {
            if t.address != portfolio_id || !self.cfg.allowed_chat_ids.contains(&t.chat_id) {
                continue;
            }
            let muted = self.storage.muted_tickers(t.chat_id, portfolio_id);
            let min_usd = self.storage.min_notional(t.chat_id);
            let chat_trades = filter_binance_trades(trades, &muted, min_usd);
            if chat_trades.is_empty() {
                continue;
            }
            for text in format_binance_update(&t.label, portfolio_id, &chat_trades) {
                self.send(t.chat_id, &text, 3, None).await;
            }
        }
    }

    pub async fn show_all_button(&self, chat_id: i64, pages: Vec<String>) -> InlineButton {
        let mut bytes = [0u8; 8];
        rand::thread_rng().fill_bytes(&mut bytes);
        let token = hex::encode(bytes);
        self.saved_lists
            .lock()
            .await
            .insert(token.clone(), chat_id, pages);
        InlineButton {
            text: "Show all orders".to_string(),
            callback_data: format!("{SHOW_ALL_PREFIX}{token}"),
        }
    }

    pub async fn on_show_all(&self, query: TgCallbackQuery) {
        let Some(msg) = query.message else {
            return;
        };
        let chat_id = msg.chat.id;
        let token = query
            .data
            .as_deref()
            .unwrap_or("")
            .strip_prefix(SHOW_ALL_PREFIX)
            .unwrap_or("");
        let saved = self.saved_lists.lock().await.get(token).cloned();
        let allowed = self.cfg.allowed_chat_ids.contains(&chat_id);
        match saved {
            Some((owner_chat, pages)) if allowed && owner_chat == chat_id => {
                let _ = self.tg.answer_callback_query(&query.id, None, false).await;
                if let Err(e) = self.tg.clear_reply_markup(chat_id, msg.message_id).await {
                    warn!("Could not remove the button in chat {chat_id}: {e}");
                }
                for page in pages {
                    self.send(chat_id, &page, 3, None).await;
                }
            }
            _ => {
                let _ = self
                    .tg
                    .answer_callback_query(
                        &query.id,
                        Some("This list has expired. Use /orders for a fresh one."),
                        true,
                    )
                    .await;
            }
        }
    }

    pub async fn send(
        &self,
        chat_id: i64,
        text: &str,
        attempts: usize,
        button: Option<&InlineButton>,
    ) -> Option<SentMessage> {
        let mut failures = 0;
        while failures < attempts {
            match self.tg.send_message(chat_id, text, None, button).await {
                Ok(sent) => {
                    self.note_message(chat_id, sent.message_id).await;
                    return Some(sent);
                }
                Err(TgError::RetryAfter(secs)) => {
                    warn!("Telegram flood control for chat {chat_id}; waiting {secs:.0}s");
                    tokio::time::sleep(Duration::from_secs_f64(secs + 0.5)).await;
                }
                Err(TgError::Forbidden(_)) => {
                    warn!("Bot can't post in chat {chat_id} (removed or blocked)");
                    return None;
                }
                Err(e) => {
                    failures += 1;
                    error!("Failed to send to chat {chat_id} (attempt {failures}/{attempts}): {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
        None
    }

    pub async fn edit_message(
        &self,
        chat_id: i64,
        message_id: i64,
        text: &str,
        attempts: usize,
    ) -> bool {
        let mut failures = 0;
        while failures < attempts {
            match self.tg.edit_message_text(chat_id, message_id, text).await {
                Ok(()) => return true,
                Err(TgError::RetryAfter(secs)) => {
                    warn!("Telegram flood control editing chat {chat_id}; waiting {secs:.0}s");
                    tokio::time::sleep(Duration::from_secs_f64(secs + 0.5)).await;
                }
                Err(TgError::BadRequest(msg)) => {
                    if msg.to_lowercase().contains("message is not modified") {
                        return true;
                    }
                    info!(
                        "Could not edit message {message_id} in chat {chat_id} ({msg}); sending fresh"
                    );
                    return false;
                }
                Err(TgError::Forbidden(_)) => {
                    warn!("Bot can't edit in chat {chat_id} (removed or blocked)");
                    return false;
                }
                Err(e) => {
                    failures += 1;
                    error!(
                        "Failed to edit message {message_id} in chat {chat_id} (attempt {failures}/{attempts}): {e}"
                    );
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
        false
    }

    async fn reply(
        &self,
        msg: &TgMessage,
        text: &str,
        button: Option<&InlineButton>,
    ) -> Option<SentMessage> {
        let reply_id = if msg.message_id > 0 {
            Some(msg.message_id)
        } else {
            None
        };
        match self
            .tg
            .send_message(msg.chat.id, text, reply_id, button)
            .await
        {
            Ok(sent) => {
                self.note_message(msg.chat.id, sent.message_id).await;
                Some(sent)
            }
            Err(e) => {
                error!("Failed to reply in chat {}: {e}", msg.chat.id);
                None
            }
        }
    }

    async fn edit_status(&self, chat_id: i64, msg: Option<&SentMessage>, text: &str) {
        let Some(m) = msg else {
            return;
        };
        if m.message_id <= 0 {
            return;
        }
        let _ = self.tg.edit_message_text(chat_id, m.message_id, text).await;
    }

    async fn delete_status(&self, chat_id: i64, msg: Option<&SentMessage>) {
        let Some(m) = msg else {
            return;
        };
        if m.message_id <= 0 {
            return;
        }
        let _ = self.tg.delete_message(chat_id, m.message_id).await;
    }

    // ---- Commands ------------------------------------------------------------

    pub async fn cmd_help(&self, msg: &TgMessage) {
        self.reply(msg, HELP, None).await;
    }

    pub async fn cmd_chatid(&self, msg: &TgMessage) {
        let chat_id = msg.chat.id;
        let allowed = if self.cfg.allowed_chat_ids.contains(&chat_id) {
            "allowed"
        } else {
            "not in ALLOWED_CHAT_IDS"
        };
        self.reply(msg, &format!("Chat ID: <code>{chat_id}</code> ({allowed})"), None)
            .await;
    }

    pub async fn cmd_track(&self, msg: &TgMessage, args: &[String]) {
        if args.is_empty() {
            self.reply(msg, "Usage: /track &lt;wallet&gt; [label]", None)
                .await;
            return;
        }
        let raw_addr = args[0].trim();
        if !address_re().is_match(raw_addr) {
            self.reply(
                msg,
                "That doesn't look like a wallet address (0x followed by 40 hex characters).",
                None,
            )
            .await;
            return;
        }
        let address = raw_addr.to_lowercase();
        let label_raw = args[1..].join(" ").trim().to_string();
        let label = if label_raw.is_empty() {
            short_addr(&address)
        } else {
            label_raw
        };
        let chat_id = msg.chat.id;
        if self.storage.label_taken(chat_id, &label, &address) {
            self.reply(
                msg,
                &format!(
                    "The label <b>{}</b> is already used in this chat.",
                    html_escape(&label)
                ),
                None,
            )
            .await;
            return;
        }
        let tracked: HashSet<String> = self.storage.all().into_iter().map(|w| w.address).collect();
        if !tracked.contains(&address) && tracked.len() >= MAX_WALLETS {
            self.reply(
                msg,
                &format!(
                    "Hyperliquid allows live tracking of at most {MAX_WALLETS} wallets per server. Untrack one first."
                ),
                None,
            )
            .await;
            return;
        }
        let is_new = self.storage.track(chat_id, &address, &label);
        self.sync_hl().await;
        let verb = if is_new {
            "Now tracking"
        } else {
            "Updated label for"
        };
        self.reply(
            msg,
            &format!("{verb} <b>{}</b> (<code>{address}</code>).", html_escape(&label)),
            None,
        )
        .await;
    }

    pub async fn cmd_untrack(&self, msg: &TgMessage, args: &[String]) {
        if args.is_empty() {
            self.reply(msg, "Usage: /untrack &lt;wallet or label&gt;", None)
                .await;
            return;
        }
        let removed = self.storage.untrack(msg.chat.id, &args.join(" "));
        if removed.is_empty() {
            self.reply(msg, "No tracked wallet in this chat matches that.", None)
                .await;
            return;
        }
        self.sync_hl().await;
        let names = removed
            .iter()
            .map(|w| format!("<b>{}</b>", html_escape(&w.label)))
            .collect::<Vec<_>>()
            .join(", ");
        self.reply(msg, &format!("Stopped tracking {names}."), None)
            .await;
    }

    pub async fn cmd_list(&self, msg: &TgMessage) {
        let chat_id = msg.chat.id;
        let wallets = self.storage.list_for_chat(chat_id);
        let traders = self.storage.binance_for_chat(chat_id);
        if wallets.is_empty() && traders.is_empty() {
            self.reply(
                msg,
                "Nothing tracked in this chat. Use /track &lt;wallet&gt; [label] or /track_binance &lt;name, ID or link&gt; [label].",
                None,
            )
            .await;
            return;
        }
        let muted_map = self.storage.all_muted_for_chat(chat_id);
        let mut lines = Vec::new();
        if !wallets.is_empty() {
            lines.push(format!("<b>Tracked wallets ({})</b>", wallets.len()));
            for w in &wallets {
                let mut line = format!(
                    "• {}\n  <code>{}</code>",
                    wallet_link(&w.label, &w.address),
                    w.address
                );
                if let Some(tickers) = muted_map.get(&w.address) {
                    let joined = tickers
                        .iter()
                        .map(|tk| format!("<code>{}</code>", html_escape(tk)))
                        .collect::<Vec<_>>()
                        .join(", ");
                    line.push_str(&format!("\n  muted: {joined}"));
                }
                lines.push(line);
            }
        }
        if !traders.is_empty() {
            if !lines.is_empty() {
                lines.push(String::new());
            }
            lines.push(format!("<b>Binance traders ({})</b>", traders.len()));
            for t in &traders {
                let mut line = format!(
                    "• {}\n  <code>{}</code>",
                    binance_link(&t.label, &t.address),
                    t.address
                );
                if let Some(tickers) = muted_map.get(&t.address) {
                    let joined = tickers
                        .iter()
                        .map(|tk| format!("<code>{}</code>", html_escape(tk)))
                        .collect::<Vec<_>>()
                        .join(", ");
                    line.push_str(&format!("\n  muted: {joined}"));
                }
                lines.push(line);
            }
        }
        let min_usd = self.storage.min_notional(chat_id);
        if min_usd > Decimal::ZERO {
            lines.push(String::new());
            lines.push(format!(
                "Minimum alert size: <b>${}</b>",
                num(min_usd, Some(2))
            ));
        }
        self.reply(msg, &lines.join("\n"), None).await;
    }

    fn matching_targets(&self, chat_id: i64, key: &str) -> Vec<(&'static str, TrackedWallet)> {
        let raw = key.trim();
        let low = raw.to_lowercase();
        let pid = binance_id_re()
            .captures(raw)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_string());
        let mut found = Vec::new();
        for w in self.storage.list_for_chat(chat_id) {
            if w.address == low || w.label.to_lowercase() == low {
                found.push(("hl", w));
            }
        }
        for t in self.storage.binance_for_chat(chat_id) {
            if t.address == raw
                || pid.as_deref() == Some(t.address.as_str())
                || t.label.to_lowercase() == low
            {
                found.push(("binance", t));
            }
        }
        found
    }

    pub async fn cmd_mute(&self, msg: &TgMessage, args: &[String]) {
        let chat_id = msg.chat.id;
        if args.is_empty() {
            let muted_map = self.storage.all_muted_for_chat(chat_id);
            if muted_map.is_empty() {
                self.reply(
                    msg,
                    "No tickers muted in this chat.\nUsage: /mute &lt;wallet or label&gt; &lt;ticker&gt;",
                    None,
                )
                .await;
                return;
            }
            let mut labels: HashMap<String, String> = self
                .storage
                .list_for_chat(chat_id)
                .into_iter()
                .map(|w| (w.address, w.label))
                .collect();
            for t in self.storage.binance_for_chat(chat_id) {
                labels.insert(t.address, format!("{} (Binance)", t.label));
            }
            let mut lines = vec!["<b>Muted tickers</b>".to_string()];
            for (target, tickers) in muted_map {
                let name = labels.get(&target).cloned().unwrap_or(target);
                let joined = tickers
                    .iter()
                    .map(|tk| format!("<code>{}</code>", html_escape(tk)))
                    .collect::<Vec<_>>()
                    .join(", ");
                lines.push(format!("• <b>{}</b>: {joined}", html_escape(&name)));
            }
            self.reply(msg, &lines.join("\n"), None).await;
            return;
        }
        if args.len() < 2 {
            self.reply(msg, "Usage: /mute &lt;wallet or label&gt; &lt;ticker&gt;", None)
                .await;
            return;
        }
        let ticker = args.last().unwrap().trim().to_uppercase();
        let target_key = args[..args.len() - 1].join(" ").trim().to_string();
        let matches = self.matching_targets(chat_id, &target_key);
        if matches.is_empty() {
            self.reply(
                msg,
                &format!(
                    "No tracked wallet or Binance trader in this chat matches <b>{}</b>.",
                    html_escape(&target_key)
                ),
                None,
            )
            .await;
            return;
        }
        let mut added = Vec::new();
        let mut already = Vec::new();
        for (_, item) in matches {
            if self.storage.mute_ticker(chat_id, &item.address, &ticker) {
                added.push(item.label);
            } else {
                already.push(item.label);
            }
        }
        let mut parts = Vec::new();
        if !added.is_empty() {
            let names = added
                .iter()
                .map(|n| format!("<b>{}</b>", html_escape(n)))
                .collect::<Vec<_>>()
                .join(", ");
            parts.push(format!("Muted <b>{}</b> for {names}.", html_escape(&ticker)));
        }
        if !already.is_empty() {
            let names = already
                .iter()
                .map(|n| format!("<b>{}</b>", html_escape(n)))
                .collect::<Vec<_>>()
                .join(", ");
            parts.push(format!(
                "<b>{}</b> is already muted for {names}.",
                html_escape(&ticker)
            ));
        }
        self.reply(msg, &parts.join("\n"), None).await;
    }

    pub async fn cmd_unmute(&self, msg: &TgMessage, args: &[String]) {
        let chat_id = msg.chat.id;
        if args.len() < 2 {
            self.reply(
                msg,
                "Usage: /unmute &lt;wallet or label&gt; &lt;ticker&gt;",
                None,
            )
            .await;
            return;
        }
        let ticker = args.last().unwrap().trim().to_uppercase();
        let target_key = args[..args.len() - 1].join(" ").trim().to_string();
        let matches = self.matching_targets(chat_id, &target_key);
        if matches.is_empty() {
            self.reply(
                msg,
                &format!(
                    "No tracked wallet or Binance trader in this chat matches <b>{}</b>.",
                    html_escape(&target_key)
                ),
                None,
            )
            .await;
            return;
        }
        let mut removed = Vec::new();
        let mut missing = Vec::new();
        for (_, item) in matches {
            if self.storage.unmute_ticker(chat_id, &item.address, &ticker) {
                removed.push(item.label);
            } else {
                missing.push(item.label);
            }
        }
        let mut parts = Vec::new();
        if !removed.is_empty() {
            let names = removed
                .iter()
                .map(|n| format!("<b>{}</b>", html_escape(n)))
                .collect::<Vec<_>>()
                .join(", ");
            parts.push(format!(
                "Unmuted <b>{}</b> for {names}.",
                html_escape(&ticker)
            ));
        }
        if !missing.is_empty() {
            let names = missing
                .iter()
                .map(|n| format!("<b>{}</b>", html_escape(n)))
                .collect::<Vec<_>>()
                .join(", ");
            parts.push(format!(
                "<b>{}</b> isn't muted for {names}.",
                html_escape(&ticker)
            ));
        }
        self.reply(msg, &parts.join("\n"), None).await;
    }

    pub async fn cmd_filter(&self, msg: &TgMessage, args: &[String]) {
        let chat_id = msg.chat.id;
        if args.is_empty() {
            let current = self.storage.min_notional(chat_id);
            if current > Decimal::ZERO {
                self.reply(
                    msg,
                    &format!(
                        "Minimum alert size in this chat: <b>${}</b>.\nUse /filter 0 or /filter off to turn it off.",
                        num(current, Some(2))
                    ),
                    None,
                )
                .await;
            } else {
                self.reply(
                    msg,
                    "No minimum alert size set in this chat.\nUsage: /filter &lt;USD amount&gt; (e.g. /filter 1000)",
                    None,
                )
                .await;
            }
            return;
        }
        let raw = args.join(" ").trim().to_lowercase();
        if matches!(raw.as_str(), "off" | "none" | "clear" | "disable") {
            self.storage.set_min_notional(chat_id, Decimal::ZERO);
            self.reply(msg, "Minimum alert size filter turned off.", None)
                .await;
            return;
        }
        let cleaned = raw.replace([',', '$'], "").trim().to_string();
        let Ok(amount) = Decimal::from_str(&cleaned) else {
            self.reply(
                msg,
                "Enter a USD number like <code>/filter 1000</code>, or <code>/filter off</code>.",
                None,
            )
            .await;
            return;
        };
        if amount < Decimal::ZERO {
            self.reply(msg, "Minimum alert size must be 0 or greater.", None)
                .await;
            return;
        }
        self.storage.set_min_notional(chat_id, amount);
        if amount.is_zero() {
            self.reply(msg, "Minimum alert size filter turned off.", None)
                .await;
        } else {
            self.reply(
                msg,
                &format!(
                    "Filtering alerts below <b>${}</b> in this chat.",
                    num(amount, Some(2))
                ),
                None,
            )
            .await;
        }
    }

    async fn find_binance_trader(
        &self,
        msg: &TgMessage,
        args: &[String],
    ) -> Result<Option<(String, String, String)>, BinanceError> {
        if let Some(caps) = binance_id_re().captures(&args[0]) {
            let pid = caps.get(1).unwrap().as_str().to_string();
            let label = args[1..].join(" ").trim().to_string();
            let detail = match self.binance.detail(&pid).await {
                Ok(d) => d,
                Err(_) => Value::Object(Default::default()),
            };
            let Some(nickname) = detail
                .get("nickname")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                self.reply(
                    msg,
                    &format!("Binance has no lead trader with ID <code>{pid}</code>."),
                    None,
                )
                .await;
                return Ok(None);
            };
            let final_label = if label.is_empty() {
                nickname.to_string()
            } else {
                label
            };
            return Ok(Some((pid, nickname.to_string(), final_label)));
        }

        let candidates: Vec<(String, String)> = if args.len() == 1 {
            vec![(args[0].clone(), String::new())]
        } else {
            vec![
                (args.join(" "), String::new()),
                (args[0].clone(), args[1..].join(" ")),
            ]
        };

        let mut last_results = Vec::new();
        for (name, label) in candidates {
            let results = self.binance.search(name.trim()).await?;
            if let Some(found) = results.iter().find(|t| {
                t.get("nickname")
                    .and_then(Value::as_str)
                    .map(|n| n.to_lowercase() == name.trim().to_lowercase())
                    .unwrap_or(false)
            }) {
                let pid = found
                    .get("leadPortfolioId")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let nickname = found
                    .get("nickname")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let final_label = if label.trim().is_empty() {
                    nickname.clone()
                } else {
                    label.trim().to_string()
                };
                return Ok(Some((pid, nickname, final_label)));
            }
            last_results = results;
        }

        if !last_results.is_empty() {
            let names = last_results
                .iter()
                .take(5)
                .map(|t| {
                    let nick = t.get("nickname").and_then(Value::as_str).unwrap_or("");
                    let id = t
                        .get("leadPortfolioId")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    format!("• {} · <code>{id}</code>", html_escape(nick))
                })
                .collect::<Vec<_>>()
                .join("\n");
            self.reply(
                msg,
                &format!(
                    "No trader is called exactly that. Close matches:\n{names}\n\n\
                     Use /track_binance with the ID to pick one."
                ),
                None,
            )
            .await;
        } else {
            self.reply(msg, "No Binance lead trader matches that name.", None)
                .await;
        }
        Ok(None)
    }

    pub async fn cmd_track_binance(&self, msg: &TgMessage, args: &[String]) {
        if args.is_empty() {
            self.reply(
                msg,
                "Usage: /track_binance &lt;name, ID or profile link&gt; [label]",
                None,
            )
            .await;
            return;
        }
        let found = match self.find_binance_trader(msg, args).await {
            Ok(Some(f)) => f,
            Ok(None) => return,
            Err(e) => {
                error!("Binance lookup failed: {e}");
                self.reply(
                    msg,
                    "Couldn't reach Binance right now. Try again in a minute.",
                    None,
                )
                .await;
                return;
            }
        };
        let (pid, nickname, label) = found;
        let chat_id = msg.chat.id;
        if self.storage.binance_label_taken(chat_id, &label, &pid) {
            self.reply(
                msg,
                &format!(
                    "The label <b>{}</b> is already used in this chat.",
                    html_escape(&label)
                ),
                None,
            )
            .await;
            return;
        }
        let tracked: HashSet<String> = self
            .storage
            .all_binance()
            .into_iter()
            .map(|t| t.address)
            .collect();
        if !tracked.contains(&pid) && tracked.len() >= MAX_BINANCE_TRADERS {
            self.reply(
                msg,
                &format!(
                    "The bot tracks at most {MAX_BINANCE_TRADERS} Binance traders. Untrack one first."
                ),
                None,
            )
            .await;
            return;
        }
        let is_new = self.storage.track_binance(chat_id, &pid, &label);
        self.sync_binance().await;
        let verb = if is_new {
            "Now tracking"
        } else {
            "Updated label for"
        };
        let mut text = format!(
            "{verb} {} (<code>{pid}</code>).\nNew trades are checked every {} seconds.",
            binance_link(&label, &pid),
            format_secs(self.cfg.binance_poll_interval_secs),
        );
        if let Ok(det) = self.binance.detail(&pid).await {
            if !det
                .get("positionShow")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                text.push_str(&format!(
                    "\n{} hides open positions, so you'll see completed trades only.",
                    html_escape(&nickname)
                ));
            }
        }
        self.reply(msg, &text, None).await;
    }

    pub async fn cmd_untrack_binance(&self, msg: &TgMessage, args: &[String]) {
        if args.is_empty() {
            self.reply(msg, "Usage: /untrack_binance &lt;ID or label&gt;", None)
                .await;
            return;
        }
        let removed = self.storage.untrack_binance(msg.chat.id, &args.join(" "));
        if removed.is_empty() {
            self.reply(msg, "No Binance trader in this chat matches that.", None)
                .await;
            return;
        }
        let still_tracked: HashSet<String> = self
            .storage
            .all_binance()
            .into_iter()
            .map(|t| t.address)
            .collect();
        for t in &removed {
            if !still_tracked.contains(&t.address) {
                self.storage.clear_binance_cursor(&t.address);
                self.storage.clear_binance_snapshot(&t.address);
                self.binance_pos_cache.lock().await.remove(&t.address);
            }
        }
        self.sync_binance().await;
        let names = removed
            .iter()
            .map(|t| format!("<b>{}</b>", html_escape(&t.label)))
            .collect::<Vec<_>>()
            .join(", ");
        self.reply(msg, &format!("Stopped tracking {names}."), None)
            .await;
    }

    async fn get_binance_positions(
        self: &Arc<Self>,
        portfolio_id: &str,
        on_progress: Option<ProgressCallback>,
    ) -> PosResult {
        {
            let cache = self.binance_pos_cache.lock().await;
            if let Some((expires, pos, how, fetched_at)) = cache.get(portfolio_id) {
                if *expires > self.clock.now_mono() {
                    return Ok((pos.clone(), *how, *fetched_at));
                }
            }
        }

        let entry: Arc<InflightPos> = {
            let mut inflight = self.binance_pos_inflight.lock().await;
            if let Some(existing) = inflight.get(portfolio_id) {
                Arc::clone(existing)
            } else {
                let (progress_tx, _) = broadcast::channel::<String>(32);
                let latest_step = Arc::new(Mutex::new(String::new()));
                let (result_tx, result_rx) = tokio::sync::watch::channel::<Option<PosResult>>(None);

                let bot = Arc::clone(self);
                let pid = portfolio_id.to_string();
                let p_tx = progress_tx.clone();
                let l_step = Arc::clone(&latest_step);

                let task = tokio::spawn(async move {
                    let cb: ProgressCallback = Arc::new(move |step: String| {
                        let tx = p_tx.clone();
                        let latest = Arc::clone(&l_step);
                        Box::pin(async move {
                            *latest.lock().await = step.clone();
                            let _ = tx.send(step);
                        }) as BoxFuture<'static, ()>
                    });
                    let outcome = async {
                        let det = bot.binance.detail(&pid).await?;
                        let show = det
                            .get("positionShow")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        let (positions, how) = load_positions(
                            bot.binance.as_ref(),
                            &pid,
                            show,
                            Some(cb),
                            Some(bot.storage.as_ref()),
                        )
                        .await?;
                        let fetched_at = now_ms();
                        bot.binance_pos_cache.lock().await.insert(
                            pid.clone(),
                            (
                                bot.clock.now_mono() + BINANCE_POSITIONS_CACHE_TTL_SECS,
                                positions.clone(),
                                how,
                                fetched_at,
                            ),
                        );
                        Ok((positions, how, fetched_at))
                    }
                    .await;
                    let _ = result_tx.send(Some(outcome));
                    bot.binance_pos_inflight.lock().await.remove(&pid);
                });

                let created = Arc::new(InflightPos {
                    progress_tx,
                    latest_step,
                    result_rx,
                    task,
                });
                inflight.insert(portfolio_id.to_string(), Arc::clone(&created));
                created
            }
        };

        let mut progress_rx = entry.progress_tx.subscribe();
        let mut result_rx = entry.result_rx.clone();

        if let Some(cb) = &on_progress {
            let cur = entry.latest_step.lock().await.clone();
            if !cur.is_empty() {
                cb(cur).await;
            }
        }

        loop {
            while let Ok(step_text) = progress_rx.try_recv() {
                if let Some(cb) = &on_progress {
                    cb(step_text).await;
                }
            }
            if let Some(res) = result_rx.borrow().clone() {
                return res;
            }
            tokio::select! {
                changed = result_rx.changed() => {
                    while let Ok(step_text) = progress_rx.try_recv() {
                        if let Some(cb) = &on_progress {
                            cb(step_text).await;
                        }
                    }
                    if changed.is_err() {
                        return result_rx
                            .borrow()
                            .clone()
                            .unwrap_or_else(|| Err(BinanceError("position fetch cancelled".into())));
                    }
                }
                step = progress_rx.recv() => {
                    if let (Ok(step_text), Some(cb)) = (step, &on_progress) {
                        cb(step_text).await;
                    }
                }
            }
        }
    }

    pub async fn cmd_binance_positions(self: &Arc<Self>, msg: &TgMessage, args: &[String]) {
        let mut traders = self.storage.binance_for_chat(msg.chat.id);
        let key = args.join(" ").trim().to_lowercase();
        if !key.is_empty() {
            traders.retain(|t| t.address == key || t.label.to_lowercase() == key);
        }
        if traders.is_empty() {
            self.reply(
                msg,
                if key.is_empty() {
                    "No Binance traders tracked in this chat. Use /track_binance first."
                } else {
                    "No Binance trader in this chat matches that."
                },
                None,
            )
            .await;
            return;
        }

        let first_name = html_escape(&traders[0].label);
        let initial = if traders.len() == 1 {
            format!("⏳ Loading Binance positions for <b>{first_name}</b>…")
        } else {
            format!(
                "⏳ Loading Binance positions for <b>{first_name}</b> (1/{})…",
                traders.len()
            )
        };
        let status_msg = self.reply(msg, &initial, None).await;

        for (idx, t) in traders.iter().enumerate() {
            let i = idx + 1;
            let name = html_escape(&t.label);
            let prefix = if traders.len() > 1 {
                format!(" ({i}/{})", traders.len())
            } else {
                String::new()
            };
            if i > 1 {
                self.edit_status(
                    msg.chat.id,
                    status_msg.as_ref(),
                    &format!("⏳ Loading Binance positions for <b>{name}</b>{prefix}…"),
                )
                .await;
            }

            let bot_for_cb = Arc::clone(self);
            let chat_id = msg.chat.id;
            let status_for_cb = status_msg.clone();
            let name_for_cb = name.clone();
            let prefix_for_cb = prefix.clone();
            let on_progress: ProgressCallback = Arc::new(move |step: String| {
                let bot = Arc::clone(&bot_for_cb);
                let st = status_for_cb.clone();
                let nm = name_for_cb.clone();
                let pf = prefix_for_cb.clone();
                Box::pin(async move {
                    bot.edit_status(
                        chat_id,
                        st.as_ref(),
                        &format!(
                            "⏳ Rebuilding hidden positions for <b>{nm}</b>{pf} · {}…",
                            html_escape(&step)
                        ),
                    )
                    .await;
                }) as BoxFuture<'static, ()>
            });

            match self
                .get_binance_positions(&t.address, Some(on_progress))
                .await
            {
                Ok((positions, how, fetched_at)) => {
                    for text in
                        format_binance_positions(&t.label, &t.address, &positions, how, fetched_at)
                    {
                        self.reply(msg, &text, None).await;
                    }
                }
                Err(e) => {
                    error!("Loading Binance positions failed: {e}");
                    self.reply(
                        msg,
                        &format!(
                            "Couldn't load positions for {name} right now. Binance may be busy; try again in a minute."
                        ),
                        None,
                    )
                    .await;
                }
            }
        }

        self.delete_status(msg.chat.id, status_msg.as_ref()).await;
    }

    pub async fn cmd_binance_delay(&self, msg: &TgMessage) {
        let Some(stats) = latency_summary(&self.latency_path, 500) else {
            self.reply(
                msg,
                "No Binance trades seen yet, so there's no delay to report.",
                None,
            )
            .await;
            return;
        };
        let text = format!(
            "<b>Binance delay</b> over the last {} trade(s): time from the trade to the bot seeing it\n\
             Typical <b>{:.0}s</b> · 9 in 10 within <b>{:.0}s</b> · slowest <b>{:.0}s</b>\n\
             Checks run every {}s, which accounts for up to that much of the delay.",
            stats.count,
            stats.median,
            stats.p90,
            stats.max,
            format_secs(self.cfg.binance_poll_interval_secs),
        );
        self.reply(msg, &text, None).await;
    }

    async fn matching_wallets(&self, msg: &TgMessage, args: &[String]) -> Vec<TrackedWallet> {
        let mut wallets = self.storage.list_for_chat(msg.chat.id);
        let key = args.join(" ").trim().to_lowercase();
        if !key.is_empty() {
            wallets.retain(|w| w.address == key || w.label.to_lowercase() == key);
        }
        if wallets.is_empty() {
            self.reply(msg, "No tracked wallet in this chat matches that.", None)
                .await;
        }
        wallets
    }

    pub async fn cmd_positions(&self, msg: &TgMessage, args: &[String]) {
        let coin_names = self.coin_names.read().await.clone();
        for w in self.matching_wallets(msg, args).await {
            match self.info.clearinghouse_states(&w.address).await {
                Ok(states) => {
                    for text in format_positions(&w.label, &w.address, &states, &coin_names) {
                        self.reply(msg, &text, None).await;
                    }
                }
                Err(e) => {
                    error!("Loading positions failed: {e}");
                    self.reply(
                        msg,
                        &format!(
                            "Couldn't load positions for {} right now.",
                            html_escape(&w.label)
                        ),
                        None,
                    )
                    .await;
                }
            }
        }
    }

    pub async fn cmd_orders(&self, msg: &TgMessage, args: &[String]) {
        let coin_names = self.coin_names.read().await.clone();
        for w in self.matching_wallets(msg, args).await {
            match self.info.open_orders(&w.address).await {
                Ok(orders) => {
                    let pages =
                        format_open_orders(&w.label, &w.address, &orders, &coin_names, false);
                    let full = format_open_orders(&w.label, &w.address, &orders, &coin_names, true);
                    let button = if full != pages {
                        Some(self.show_all_button(msg.chat.id, full).await)
                    } else {
                        None
                    };
                    let last = pages.len().saturating_sub(1);
                    for (i, text) in pages.iter().enumerate() {
                        let btn = if i == last { button.as_ref() } else { None };
                        self.reply(msg, text, btn).await;
                    }
                }
                Err(e) => {
                    error!("Loading open orders failed: {e}");
                    self.reply(
                        msg,
                        &format!(
                            "Couldn't load orders for {} right now.",
                            html_escape(&w.label)
                        ),
                        None,
                    )
                    .await;
                }
            }
        }
    }
}

fn is_trigger_event(e: &OrderEvent) -> bool {
    e.info
        .as_ref()
        .and_then(|i| i.get("isTrigger"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn format_secs(v: f64) -> String {
    if v.fract() == 0.0 {
        format!("{:.0}", v)
    } else {
        format!("{v}")
    }
}

pub fn parse_command(text: &str, bot_username: Option<&str>) -> Option<(String, Vec<String>)> {
    let trimmed = text.trim();
    if !trimmed.starts_with('/') {
        return None;
    }
    let mut parts = trimmed.split_whitespace();
    let head = parts.next()?.strip_prefix('/')?;
    if head.is_empty() {
        return None;
    }
    let cmd = match head.split_once('@') {
        Some((c, mention)) => {
            if let Some(expected) = bot_username {
                if !mention.eq_ignore_ascii_case(expected) {
                    return None;
                }
            }
            c
        }
        None => head,
    };
    if cmd.is_empty() {
        return None;
    }
    let args: Vec<String> = parts.map(ToString::to_string).collect();
    Some((cmd.to_lowercase(), args))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
