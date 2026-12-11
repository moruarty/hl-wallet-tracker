//! Binance lead traders: poller, latency CSV, commands, position rebuilding,
//! request pacer, dedup/cache, and persistent SQLite incremental snapshots
//! (1:1 parity with tests/test_binance.py).

mod common;

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use reqwest::Method;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use hl_wallet_tracker::binance::{
    direction, latency_summary, load_positions_at, rebuild_positions, shown_positions,
    BinanceClient, BinancePoller, BinancePosition, BinanceTrade, PositionsMeta, ProgressCallback,
    FORGET_AFTER_MS, REBUILD_MAX_PAGES, REBUILD_PAGE_SIZE, SNAPSHOT_OVERLAP_MS,
};
use hl_wallet_tracker::formatting::{format_binance_positions, format_binance_update};
use hl_wallet_tracker::hyperliquid::BoxFuture;
use hl_wallet_tracker::storage::{Storage, StoredBinanceTrade};

use common::{
    args, make_bot_harness, msg, raw_binance_trade, FakeBinance, ALLOWED, NOW, OTHER, PID, WALLET,
};

fn trade(t: i64) -> Value {
    raw_binance_trade(t, "BTCUSDT", "BUY", "LONG", "1", "70000", "0", "MARKET")
}

fn closed(symbol: &str, side: &str, closed_ms: Option<i64>, status: &str, opened: i64, avg: &str) -> Value {
    json!({
        "symbol": symbol,
        "side": side,
        "status": status,
        "opened": opened,
        "closed": closed_ms,
        "avgCost": avg,
        "maxOpenInterest": 1,
        "closedVolume": 1,
    })
}

#[allow(clippy::type_complexity)]
fn make_poller(
    dir: &Path,
    initial_trades: Vec<Value>,
) -> (
    Arc<BinancePoller>,
    Arc<FakeBinance>,
    Arc<Storage>,
    Arc<Mutex<Vec<Vec<BinanceTrade>>>>,
    String,
) {
    let sent = Arc::new(Mutex::new(Vec::<Vec<BinanceTrade>>::new()));
    let s = Arc::clone(&sent);
    let notify = Arc::new(move |_pid: String, new: Vec<BinanceTrade>| {
        let s = Arc::clone(&s);
        Box::pin(async move {
            s.lock().unwrap().push(new);
        }) as BoxFuture<'static, ()>
    });
    let storage = Arc::new(Storage::open(dir.join("t.db")).unwrap());
    let client = FakeBinance::new();
    *client.trades_list.lock().unwrap() = initial_trades;
    let lat_path = dir.join("latency.csv").to_string_lossy().to_string();
    let poller = BinancePoller::new(
        client.clone(),
        notify,
        storage.clone(),
        15.0,
        lat_path.clone(),
    );
    (poller, client, storage, sent, lat_path)
}

#[test]
fn direction_names() {
    assert_eq!(direction("BUY", "LONG"), "Open Long");
    assert_eq!(direction("SELL", "LONG"), "Close Long");
    assert_eq!(direction("SELL", "SHORT"), "Open Short");
    assert_eq!(direction("BUY", "SHORT"), "Close Short");
    assert_eq!(direction("BUY", "BOTH"), "Buy");
    assert_eq!(direction("SELL", "BOTH"), "Sell");
}

#[tokio::test]
async fn existing_trades_are_loaded_silently_then_new_ones_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (poller, client, _, sent, _) = make_poller(dir.path(), vec![trade(NOW - 60_000)]);
    poller.poll_at(PID, NOW).await.unwrap();
    assert!(sent.lock().unwrap().is_empty());

    client.trades_list.lock().unwrap().insert(
        0,
        raw_binance_trade(NOW + 5_000, "ETHUSDT", "BUY", "LONG", "1", "70000", "0", "MARKET"),
    );
    poller.poll_at(PID, NOW + 17_000).await.unwrap();
    {
        let guard = sent.lock().unwrap();
        assert_eq!(guard.len(), 1);
        assert_eq!(guard[0][0].symbol, "ETHUSDT");
        assert!((guard[0][0].delay - 12.0).abs() < 1e-6);
    }
    poller.poll_at(PID, NOW + 32_000).await.unwrap();
    assert_eq!(sent.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn json_numbers_keep_their_exact_digits() {
    let dir = tempfile::tempdir().unwrap();
    let (poller, client, _, sent, _) = make_poller(dir.path(), vec![]);
    poller.poll_at(PID, NOW).await.unwrap();

    let mut t = trade(NOW + 1_000);
    t["executedQty"] = json!(14.837);
    t["avgPrice"] = json!(69984.80262);
    t["totalPnl"] = json!(27836.55539876);
    *client.trades_list.lock().unwrap() = vec![t];
    poller.poll_at(PID, NOW + 5_000).await.unwrap();

    let guard = sent.lock().unwrap();
    let tr = &guard[0][0];
    assert_eq!(tr.qty, "14.837".parse::<Decimal>().unwrap());
    assert_eq!(tr.price, "69984.80262".parse::<Decimal>().unwrap());
    assert!(format_binance_update("x", PID, std::slice::from_ref(tr))[0]
        .contains("Open Long 14.837 BTC"));
}

#[tokio::test]
async fn more_of_an_order_filling_reports_only_the_extra() {
    let dir = tempfile::tempdir().unwrap();
    let (poller, client, _, sent, _) = make_poller(
        dir.path(),
        vec![raw_binance_trade(NOW - 60_000, "BTCUSDT", "BUY", "LONG", "2", "70000", "10", "MARKET")],
    );
    poller.poll_at(PID, NOW).await.unwrap();

    {
        let mut list = client.trades_list.lock().unwrap();
        list[0]["executedQty"] = json!("5");
        list[0]["totalPnl"] = json!("40");
        list[0]["orderUpdateTime"] = json!(NOW + 1_000);
    }
    poller.poll_at(PID, NOW + 15_000).await.unwrap();

    let guard = sent.lock().unwrap();
    let tr = &guard[0][0];
    assert_eq!(tr.qty, Decimal::from(3));
    assert_eq!(tr.pnl, Decimal::from(30));
    assert!(tr.more);
}

#[tokio::test]
async fn old_resting_limit_order_is_not_re_alerted_after_order_time_expires() {
    let dir = tempfile::tempdir().unwrap();
    let hour = 3600 * 1000;
    let mut old_limit = raw_binance_trade(
        NOW - 13 * hour,
        "ANTUSDT",
        "SELL",
        "SHORT",
        "870.32",
        "114.9",
        "0",
        "LIMIT",
    );
    old_limit["orderTime"] = json!(NOW - 50 * hour);

    let (poller, client, _, sent, _) = make_poller(dir.path(), vec![]);
    poller.poll_at(PID, NOW - 14 * hour).await.unwrap();
    *client.trades_list.lock().unwrap() = vec![old_limit];
    poller.poll_at(PID, NOW - 13 * hour + 10_000).await.unwrap();
    assert_eq!(sent.lock().unwrap().len(), 1);

    poller.poll_at(PID, NOW).await.unwrap();
    poller.poll_at(PID, NOW + 15_000).await.unwrap();
    poller.poll_at(PID, NOW + 30_000).await.unwrap();
    assert_eq!(sent.lock().unwrap().len(), 1);

    client.trades_list.lock().unwrap().clear();
    poller
        .poll_at(PID, NOW - 13 * hour + FORGET_AFTER_MS + 1_000)
        .await
        .unwrap();
    assert!(poller.seen_keys(PID).await.is_empty());
}

#[tokio::test]
async fn old_resting_limit_order_loaded_on_startup_is_not_spammed() {
    let dir = tempfile::tempdir().unwrap();
    let hour = 3600 * 1000;
    let mut old_limit = raw_binance_trade(
        NOW - 13 * hour,
        "ANTUSDT",
        "SELL",
        "SHORT",
        "870.32",
        "114.9",
        "0",
        "LIMIT",
    );
    old_limit["orderTime"] = json!(NOW - 50 * hour);

    let (poller, _, _, sent, _) = make_poller(dir.path(), vec![old_limit]);
    poller.poll_at(PID, NOW).await.unwrap();
    poller.poll_at(PID, NOW + 15_000).await.unwrap();
    poller.poll_at(PID, NOW + 30_000).await.unwrap();
    assert!(sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn trades_made_while_the_bot_was_down_are_reported_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (poller, client, storage, sent, lat_path) = make_poller(dir.path(), vec![trade(NOW - 60_000)]);
    poller.poll_at(PID, NOW).await.unwrap();

    client.trades_list.lock().unwrap().insert(
        0,
        raw_binance_trade(NOW + 30_000, "SOLUSDT", "BUY", "LONG", "1", "70000", "0", "MARKET"),
    );
    let s2 = Arc::clone(&sent);
    let notify2 = Arc::new(move |_pid: String, new: Vec<BinanceTrade>| {
        let s2 = Arc::clone(&s2);
        Box::pin(async move {
            s2.lock().unwrap().push(new);
        }) as BoxFuture<'static, ()>
    });
    let restarted = BinancePoller::new(client, notify2, storage, 15.0, lat_path.clone());
    restarted.poll_at(PID, NOW + 90_000).await.unwrap();

    let guard = sent.lock().unwrap();
    let syms: Vec<&str> = guard[0].iter().map(|t| t.symbol.as_str()).collect();
    assert_eq!(syms, vec!["SOLUSDT"]);
    assert!(guard[0][0].missed);
    assert!(latency_summary(&lat_path, 500).is_none());
}

#[tokio::test]
async fn quiet_trader_still_gets_a_restart_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (poller, _, storage, _, _) = make_poller(dir.path(), vec![]);
    poller.poll_at(PID, NOW).await.unwrap();
    assert_eq!(storage.binance_cursor(PID), Some(NOW));
}

#[tokio::test]
async fn burst_of_trades_reads_more_pages() {
    let dir = tempfile::tempdir().unwrap();
    let (poller, client, _, sent, _) = make_poller(dir.path(), vec![trade(NOW - 60_000)]);
    poller.poll_at(PID, NOW).await.unwrap();

    let mut burst: Vec<Value> = (0..45)
        .map(|i| {
            raw_binance_trade(
                NOW + i * 10,
                "BTCUSDT",
                "BUY",
                "LONG",
                &(i + 1).to_string(),
                "70000",
                "0",
                "MARKET",
            )
        })
        .collect();
    burst.reverse();
    burst.extend(client.trades_list.lock().unwrap().clone());
    *client.trades_list.lock().unwrap() = burst;
    client.trade_calls.lock().unwrap().clear();

    poller.poll_at(PID, NOW + 15_000).await.unwrap();
    let pages: Vec<usize> = client
        .trade_calls
        .lock()
        .unwrap()
        .iter()
        .map(|c| c.2)
        .collect();
    assert_eq!(pages, vec![1, 2, 3]);
    assert_eq!(sent.lock().unwrap()[0].len(), 45);
}

#[tokio::test]
async fn delays_are_recorded_and_summarised() {
    let dir = tempfile::tempdir().unwrap();
    let (poller, client, _, _, lat_path) = make_poller(dir.path(), vec![]);
    poller.poll_at(PID, NOW).await.unwrap();

    *client.trades_list.lock().unwrap() = vec![
        raw_binance_trade(NOW + 2_000, "B", "BUY", "LONG", "1", "70000", "0", "MARKET"),
        raw_binance_trade(NOW + 1_000, "A", "BUY", "LONG", "1", "70000", "0", "MARKET"),
    ];
    poller.poll_at(PID, NOW + 12_000).await.unwrap();

    let mut rdr = csv::Reader::from_path(&lat_path).unwrap();
    let rows: Vec<(String, String)> = rdr
        .records()
        .map(|r| {
            let rec = r.unwrap();
            (rec[2].to_string(), rec[4].to_string())
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            ("A".to_string(), "11.0".to_string()),
            ("B".to_string(), "10.0".to_string()),
        ]
    );
    assert!((latency_summary(&lat_path, 500).unwrap().max - 11.0).abs() < 1e-6);
}

#[test]
fn message_shows_direction_value_pnl_and_delay() {
    let t = BinanceTrade {
        symbol: "BTCUSDT".into(),
        base: "BTC".into(),
        side: "SELL".into(),
        position_side: "LONG".into(),
        order_type: "MARKET".into(),
        qty: "14.837".parse().unwrap(),
        price: "69984.80262".parse().unwrap(),
        pnl: "27836.555".parse().unwrap(),
        time: NOW,
        delay: 14.2,
        missed: false,
        more: false,
    };
    let text = &format_binance_update("熬鹰资本", PID, &[t])[0];
    assert!(text.contains(&format!(
        r#"href="https://www.binance.com/en/copy-trading/lead-details/{PID}""#
    )));
    assert!(text.contains("🟢 <b>Close Long 14.837 BTC</b> @ <b>69,984.8</b>"));
    assert!(text.contains("🟢 PnL <b>+27,836.56</b> · market · seen after 14s"));
}

#[test]
fn commands_are_gated() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    for cmd in ["/track_binance", "/untrack_binance", "/binance_delay"] {
        assert!(h.bot.command_is_allowed(ALLOWED, cmd, Some("tracker_bot")));
        assert!(!h.bot.command_is_allowed(OTHER, cmd, Some("tracker_bot")));
    }
}

#[tokio::test]
async fn track_by_name_uses_the_nickname_as_label() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    *h.binance.search_results.lock().unwrap() =
        vec![json!({ "nickname": "熬鹰资本", "leadPortfolioId": PID })];

    h.bot
        .cmd_track_binance(&msg(ALLOWED, 1, "/track_binance"), &args(&["熬鹰资本"]))
        .await;
    let text = h.tg.last_text();
    assert!(text.contains("Now tracking") && text.contains(PID) && text.contains("hides open positions"));
    let all: Vec<(String, String)> = h
        .bot
        .storage
        .all_binance()
        .into_iter()
        .map(|t| (t.address, t.label))
        .collect();
    assert_eq!(all, vec![(PID.to_string(), "熬鹰资本".to_string())]);
    assert_eq!(
        h.bot.binance_poller.tracked_traders().await,
        HashSet::from([PID.to_string()])
    );
}

#[tokio::test]
async fn track_by_link_with_a_label() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    let link = format!("https://www.binance.com/en/copy-trading/lead-details/{PID}?ref=x");
    h.bot
        .cmd_track_binance(&msg(ALLOWED, 1, "/track_binance"), &args(&[&link, "eagle"]))
        .await;
    let all: Vec<(String, String)> = h
        .bot
        .storage
        .all_binance()
        .into_iter()
        .map(|t| (t.address, t.label))
        .collect();
    assert_eq!(all, vec![(PID.to_string(), "eagle".to_string())]);
}

#[tokio::test]
async fn unknown_id_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    *h.binance.detail_result.lock().unwrap() = Err("not found".into());
    h.bot
        .cmd_track_binance(
            &msg(ALLOWED, 1, "/track_binance"),
            &args(&["1234567890123456789"]),
        )
        .await;
    assert!(h.tg.last_text().contains("no lead trader"));
    assert!(h.bot.storage.all_binance().is_empty());
}

#[tokio::test]
async fn inexact_name_lists_close_matches() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    *h.binance.search_results.lock().unwrap() =
        vec![json!({ "nickname": "熬鹰资本2", "leadPortfolioId": "111111111111111111" })];
    h.bot
        .cmd_track_binance(&msg(ALLOWED, 1, "/track_binance"), &args(&["熬鹰"]))
        .await;
    let text = h.tg.last_text();
    assert!(text.contains("Close matches") && text.contains("111111111111111111"));
    assert!(h.bot.storage.all_binance().is_empty());
}

#[tokio::test]
async fn binance_outage_gets_a_friendly_reply() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    *h.binance.search_error.lock().unwrap() = Some("busy".into());
    h.bot
        .cmd_track_binance(&msg(ALLOWED, 1, "/track_binance"), &args(&["someone"]))
        .await;
    assert!(h.tg.last_text().contains("Couldn't reach Binance"));
}

#[tokio::test]
async fn untrack_forgets_the_restart_cursor_and_list_shows_both_kinds() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    *h.binance.search_results.lock().unwrap() =
        vec![json!({ "nickname": "熬鹰资本", "leadPortfolioId": PID })];
    h.bot
        .cmd_track_binance(&msg(ALLOWED, 1, "/track_binance"), &args(&["熬鹰资本"]))
        .await;
    h.bot.storage.track(ALLOWED, WALLET, "hl");

    h.bot.cmd_list(&msg(ALLOWED, 2, "/listwallets")).await;
    let text = h.tg.last_text();
    assert!(text.contains("Tracked wallets (1)") && text.contains("Binance traders (1)"));

    h.bot.storage.set_binance_cursor(PID, NOW);
    h.bot
        .cmd_untrack_binance(&msg(ALLOWED, 3, "/untrack_binance"), &args(&["熬鹰资本"]))
        .await;
    assert!(h.tg.last_text().contains("Stopped tracking"));
    assert!(h.bot.storage.binance_cursor(PID).is_none());
    assert!(h.bot.binance_poller.tracked_traders().await.is_empty());
}

#[tokio::test]
async fn notify_binance_only_goes_to_allowed_chats() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track_binance(ALLOWED, PID, "a");
    h.bot.storage.track_binance(OTHER, PID, "b");
    let t = BinanceTrade {
        symbol: "BTCUSDT".into(),
        base: "BTC".into(),
        side: "BUY".into(),
        position_side: "LONG".into(),
        order_type: "LIMIT".into(),
        qty: Decimal::ONE,
        price: Decimal::ONE,
        pnl: Decimal::ZERO,
        time: NOW,
        delay: 3.0,
        missed: false,
        more: false,
    };
    h.bot.notify_binance(PID, &[t]).await;
    let chats: Vec<i64> = h.tg.all_sent().into_iter().map(|s| s.chat_id).collect();
    assert_eq!(chats, vec![ALLOWED]);
}

#[tokio::test]
async fn delay_command() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot
        .cmd_binance_delay(&msg(ALLOWED, 1, "/binance_delay"))
        .await;
    assert!(h.tg.last_text().contains("No Binance trades seen yet"));

    // 11 sorted delays -> index 5 (floor(0.5*11)) = 9.0, index 9 (floor(0.9*11)) = 21.0, max = 40.0
    std::fs::write(
        &h.bot.latency_path,
        "seen_ms,portfolio_id,symbol,trade_ms,delay_s,poll_interval_s\n\
         1,1,BTC,0,5.0,15\n\
         1,1,BTC,0,6.0,15\n\
         1,1,BTC,0,7.0,15\n\
         1,1,BTC,0,8.0,15\n\
         1,1,BTC,0,8.5,15\n\
         1,1,BTC,0,9.0,15\n\
         1,1,BTC,0,10.0,15\n\
         1,1,BTC,0,12.0,15\n\
         1,1,BTC,0,15.0,15\n\
         1,1,BTC,0,21.0,15\n\
         1,1,BTC,0,40.0,15\n",
    )
    .unwrap();
    h.bot
        .cmd_binance_delay(&msg(ALLOWED, 2, "/binance_delay"))
        .await;
    let text = h.tg.last_text();
    assert!(text.contains("Typical <b>9s</b>") && text.contains("within <b>21s</b>"));
}

// ---- open positions --------------------------------------------------------

fn by_coin(positions: Vec<BinancePosition>) -> HashMap<(String, bool), BinancePosition> {
    positions
        .into_iter()
        .map(|p| ((p.base.clone(), p.long), p))
        .collect()
}

#[test]
fn open_long_is_added_up_from_trades_since_the_last_one_ended() {
    let trades = vec![
        raw_binance_trade(100, "BTCUSDT", "BUY", "LONG", "5", "60000", "0", "MARKET"),
        raw_binance_trade(160, "BTCUSDT", "BUY", "LONG", "1", "70000", "0", "MARKET"),
        raw_binance_trade(170, "BTCUSDT", "BUY", "LONG", "3", "74000", "0", "MARKET"),
        raw_binance_trade(180, "BTCUSDT", "SELL", "LONG", "2", "75000", "0", "MARKET"),
    ];
    let pos = by_coin(rebuild_positions(
        &trades,
        &[closed("BTCUSDT", "Long", Some(150), "All Closed", 1, "100")],
    ));
    let btc = &pos[&("BTC".to_string(), true)];
    assert_eq!(btc.qty, Some(Decimal::from(2)));
    assert_eq!(btc.entry, Some(Decimal::from(73000)));
    assert_eq!(btc.opened, Some(160));
}

#[test]
fn fully_closed_and_reopened_short() {
    let trades = vec![
        raw_binance_trade(1, "BTCUSDT", "SELL", "SHORT", "2", "70000", "0", "MARKET"),
        raw_binance_trade(2, "BTCUSDT", "BUY", "SHORT", "2", "70000", "0", "MARKET"),
        raw_binance_trade(3, "BTCUSDT", "SELL", "SHORT", "4", "50", "0", "MARKET"),
    ];
    let eth = rebuild_positions(&trades, &[]);
    assert_eq!(eth.len(), 1);
    assert!(!eth[0].long);
    assert_eq!(eth[0].qty, Some(Decimal::from(4)));
    assert_eq!(eth[0].entry, Some(Decimal::from(50)));
    assert_eq!(eth[0].opened, Some(3));
}

#[test]
fn one_way_mode_flips_from_long_to_short() {
    let trades = vec![
        raw_binance_trade(1, "BTCUSDT", "BUY", "BOTH", "3", "10", "0", "MARKET"),
        raw_binance_trade(2, "BTCUSDT", "SELL", "BOTH", "5", "12", "0", "MARKET"),
    ];
    let res = rebuild_positions(&trades, &[]);
    assert_eq!(res.len(), 1);
    assert!(!res[0].long && res[0].qty == Some(Decimal::from(2)) && res[0].entry == Some(Decimal::from(12)));
}

#[test]
fn position_older_than_the_trades_read_is_listed_with_an_unknown_size() {
    let trades = vec![raw_binance_trade(5, "BTCUSDT", "SELL", "LONG", "4", "70000", "0", "MARKET")];
    let history = vec![closed("BTCUSDT", "Long", None, "Partially Closed", 1, "65000")];
    let res = rebuild_positions(&trades, &history);
    assert_eq!(res.len(), 1);
    assert!(res[0].qty.is_none());
    assert_eq!(res[0].entry, Some(Decimal::from(65000)));
    assert!(res[0].partly_closed);
    assert!(rebuild_positions(&trades, &[]).is_empty());
}

#[test]
fn nothing_open_when_everything_closed() {
    let trades = vec![
        raw_binance_trade(1, "BTCUSDT", "BUY", "LONG", "2", "70000", "0", "MARKET"),
        raw_binance_trade(2, "BTCUSDT", "SELL", "LONG", "2", "70000", "0", "MARKET"),
    ];
    assert!(rebuild_positions(&trades, &[closed("BTCUSDT", "Long", Some(2), "All Closed", 1, "100")]).is_empty());
}

#[test]
fn resting_limit_placed_before_last_close_still_rebuilds_open_position() {
    let mut resting = raw_binance_trade(200, "BTCUSDT", "SELL", "SHORT", "4", "50", "0", "LIMIT");
    resting["orderTime"] = json!(100);
    let res = rebuild_positions(
        &[resting],
        &[closed("BTCUSDT", "Short", Some(150), "All Closed", 1, "100")],
    );
    assert_eq!(res.len(), 1);
    assert!(!res[0].long);
    assert_eq!(res[0].qty, Some(Decimal::from(4)));
    assert_eq!(res[0].entry, Some(Decimal::from(50)));
    assert_eq!(res[0].opened, Some(200));
}

#[test]
fn shown_positions_keep_mark_and_pnl() {
    let raw = vec![
        json!({
            "symbol": "ETHUSDT", "positionAmount": "-9.755", "entryPrice": "2053.01",
            "markPrice": "1811.2", "unrealizedProfit": "2358.81", "leverage": 5, "positionSide": "SHORT"
        }),
        json!({
            "symbol": "XRPUSDT", "positionAmount": "0", "entryPrice": "0", "positionSide": "LONG"
        }),
    ];
    let res = shown_positions(&raw);
    assert_eq!(res.len(), 1);
    assert!(!res[0].long);
    assert_eq!(res[0].qty, Some("9.755".parse().unwrap()));
    assert_eq!(res[0].mark, Some("1811.2".parse().unwrap()));
}

#[test]
fn positions_message() {
    let rebuilt = rebuild_positions(
        &[raw_binance_trade(
            NOW - 3 * 3_600_000,
            "BTCUSDT",
            "BUY",
            "LONG",
            "2",
            "70000",
            "0",
            "MARKET",
        )],
        &[],
    );
    let text = &format_binance_positions(
        "熬鹰资本",
        PID,
        &rebuilt,
        PositionsMeta {
            shown: false,
            cut_off: true,
        },
        NOW,
    )[0];
    assert!(text.contains("🟢 <b>Long 2 BTC</b> · <b>$140,000</b> at entry"));
    assert!(text.contains("Entry <b>70,000</b> · opened 3 h ago"));
    assert!(text.contains("hides positions") && text.contains("some sizes may be off"));

    let shown = shown_positions(&[json!({
        "symbol": "ETHUSDT", "positionAmount": "-1", "entryPrice": "2000",
        "markPrice": "1800", "unrealizedProfit": "200", "leverage": 5, "positionSide": "SHORT"
    })]);
    let text = &format_binance_positions(
        "x",
        PID,
        &shown,
        PositionsMeta {
            shown: true,
            cut_off: false,
        },
        NOW,
    )[0];
    assert!(text.contains("🔴 <b>Short 1 ETH</b> · <b>$1,800</b> · 5x") && text.contains("🟢 PnL <b>+200</b>"));
    assert!(!text.contains("hides"));
    assert!(format_binance_positions(
        "x",
        PID,
        &[],
        PositionsMeta {
            shown: true,
            cut_off: false,
        },
        NOW,
    )[0]
    .contains("No open positions"));
}

#[tokio::test(start_paused = true)]
async fn positions_command() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    assert!(h.bot.command_is_allowed(ALLOWED, "/binance_positions", Some("tracker_bot")));
    assert!(!h.bot.command_is_allowed(OTHER, "/binance_positions", Some("tracker_bot")));

    h.bot
        .cmd_binance_positions(&msg(ALLOWED, 1, "/binance_positions"), &[])
        .await;
    assert!(h.tg.last_text().contains("No Binance traders tracked"));

    h.bot.storage.track_binance(ALLOWED, PID, "eagle");
    h.bot
        .cmd_binance_positions(&msg(ALLOWED, 2, "/binance_positions"), &args(&["EAGLE"]))
        .await;
    assert!(h.tg.last_text().contains("No open positions"));

    h.bot
        .cmd_binance_positions(&msg(ALLOWED, 3, "/binance_positions"), &args(&["nobody"]))
        .await;
    assert!(h.tg.last_text().contains("matches"));

    h.bot.clear_binance_pos_cache().await;
    *h.binance.history_error.lock().unwrap() = Some("busy".into());
    h.bot
        .cmd_binance_positions(&msg(ALLOWED, 4, "/binance_positions"), &[])
        .await;
    assert!(h.tg.last_text().contains("Couldn't load positions for eagle"));
}

#[tokio::test]
async fn positions_command_deduplicates_concurrent_requests_and_caches() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track_binance(ALLOWED, PID, "eagle");

    // Put 120 trades (> 2 pages of 50 -> page 3 triggers progress update)
    let trades: Vec<Value> = (0..120).map(|i| trade(NOW - i * 1000)).collect();
    *h.binance.trades_list.lock().unwrap() = trades;

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    *h.binance.history_gate.lock().await = Some((Arc::clone(&started), Arc::clone(&release)));

    let b1 = Arc::clone(&h.bot);
    let t1 = tokio::spawn(async move {
        b1.cmd_binance_positions(&msg(ALLOWED, 1, "/binance_positions"), &args(&["eagle"]))
            .await;
    });
    started.notified().await;

    let b2 = Arc::clone(&h.bot);
    let t2 = tokio::spawn(async move {
        b2.cmd_binance_positions(&msg(ALLOWED, 2, "/binance_positions"), &args(&["eagle"]))
            .await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    release.notify_waiters();
    let _ = tokio::join!(t1, t2);

    // Clear gate and send 3rd request within TTL -> cache hit, no extra detail/history call!
    *h.binance.history_gate.lock().await = None;
    h.bot
        .cmd_binance_positions(&msg(ALLOWED, 3, "/binance_positions"), &args(&["eagle"]))
        .await;

    assert_eq!(*h.binance.detail_calls.lock().unwrap(), 1);
    assert_eq!(h.binance.history_pages.lock().unwrap().len(), 1);
    let edits = h.tg.all_edited();
    assert!(edits.iter().any(|e| e.text.contains("reading position history")));
    assert!(edits.iter().any(|e| e.text.contains("reading trades (page 3/12)")));
    // Both concurrent callers' status messages + 3rd caller's status message deleted = 3
    assert_eq!(h.tg.deleted.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn binance_client_paces_concurrent_requests() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let starts = Arc::new(Mutex::new(Vec::<Instant>::new()));
    let starts_srv = Arc::clone(&starts);

    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut sock, _) = listener.accept().await.unwrap();
            starts_srv.lock().unwrap().push(Instant::now());
            let mut buf = vec![0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let body = r#"{"code":"000000","data":{"ok":true}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let client = Arc::new(BinanceClient::with_base_url(&format!("http://{addr}"), 0.05));
    let (r1, r2, r3) = tokio::join!(
        client.request(Method::GET, "/a", None),
        client.request(Method::GET, "/b", None),
        client.request(Method::GET, "/c", None),
    );
    r1.unwrap();
    r2.unwrap();
    r3.unwrap();
    let _ = server.await;

    let ts = starts.lock().unwrap();
    assert_eq!(ts.len(), 3);
    assert!(ts[1].duration_since(ts[0]).as_secs_f64() >= 0.04);
    assert!(ts[2].duration_since(ts[1]).as_secs_f64() >= 0.04);
}

#[tokio::test]
async fn positions_command_shows_progress_and_cleans_up_status() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track_binance(ALLOWED, PID, "eagle");
    // 120 trades so page 1 and page 3 progress steps fire
    *h.binance.trades_list.lock().unwrap() = (0..120).map(|i| trade(NOW - i * 1000)).collect();

    h.bot
        .cmd_binance_positions(&msg(ALLOWED, 1, "/binance_positions"), &args(&["eagle"]))
        .await;

    let sent = h.tg.all_sent();
    assert!(sent[0].text.starts_with("⏳ Loading Binance positions for <b>eagle</b>"));
    assert!(sent.last().unwrap().text.contains("Positions (1)"));
    let edits = h.tg.all_edited();
    assert!(edits.iter().any(|e| e.text.contains("reading position history")));
    assert!(edits.iter().any(|e| e.text.contains("reading trades (page 3/12)")));
    assert_eq!(h.tg.deleted.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn load_positions_reports_progress_for_hidden_positions() {
    let steps = Arc::new(Mutex::new(Vec::<String>::new()));
    let s = Arc::clone(&steps);
    let cb: ProgressCallback = Arc::new(move |step: String| {
        let s = Arc::clone(&s);
        Box::pin(async move {
            s.lock().unwrap().push(step);
        }) as BoxFuture<'static, ()>
    });
    let client = FakeBinance::new();
    load_positions_at(client.as_ref(), PID, false, NOW, Some(cb), None)
        .await
        .unwrap();

    assert_eq!(
        *steps.lock().unwrap(),
        vec![
            "reading position history".to_string(),
            format!("reading trades (page 1/{REBUILD_MAX_PAGES})"),
        ]
    );
    assert_eq!(client.trade_calls.lock().unwrap()[0].3, REBUILD_PAGE_SIZE);
    assert_eq!(REBUILD_PAGE_SIZE, 50);
}

#[tokio::test]
async fn load_positions_uses_persistent_snapshot_for_incremental_sync() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::open(dir.path().join("t.db")).unwrap();
    let hour = 3600 * 1000;
    let t0 = NOW;

    let old_history: Vec<Value> = (0..55)
        .map(|i| {
            let mut h = closed(
                "ETHUSDT",
                "Long",
                Some(t0 - 10 * hour - i * 1000),
                "All Closed",
                t0 - 11 * hour - i * 1000,
                "100",
            );
            h["positionId"] = json!(format!("p{i}"));
            h["updateTime"] = json!(t0 - 10 * hour - i * 1000);
            h
        })
        .collect();
    let mut old_trades = vec![raw_binance_trade(
        t0 - 2 * hour,
        "BTCUSDT",
        "BUY",
        "LONG",
        "1",
        "70000",
        "0",
        "MARKET",
    )];
    for i in 0..59 {
        old_trades.push(raw_binance_trade(
            t0 - 12 * hour - i * 1000,
            "ETHUSDT",
            "BUY",
            "LONG",
            "1",
            "3000",
            "0",
            "MARKET",
        ));
    }

    let client = FakeBinance::new();
    *client.history_list.lock().unwrap() = old_history;
    *client.trades_list.lock().unwrap() = old_trades;
    *client.filter_trades_by_window.lock().unwrap() = true;

    let (pos1, how1) = load_positions_at(client.as_ref(), PID, false, t0, None, Some(&storage))
        .await
        .unwrap();
    assert_eq!(pos1.len(), 1);
    assert_eq!(pos1[0].base, "BTC");
    assert_eq!(pos1[0].qty, Some(Decimal::from(1)));
    assert_eq!(pos1[0].entry, Some(Decimal::from(70000)));
    assert!(!how1.cut_off);
    assert_eq!(*client.history_pages.lock().unwrap(), vec![1, 2]);
    let pages1: Vec<usize> = client.trade_calls.lock().unwrap().iter().map(|c| c.2).collect();
    assert_eq!(pages1, vec![1, 2]);

    // One hour later: 1 new trade adds 3 BTC @ 74,000; position history unchanged.
    client.trades_list.lock().unwrap().insert(
        0,
        raw_binance_trade(
            t0 + 30 * 60_000,
            "BTCUSDT",
            "BUY",
            "LONG",
            "3",
            "74000",
            "0",
            "MARKET",
        ),
    );
    client.trade_calls.lock().unwrap().clear();
    client.history_pages.lock().unwrap().clear();

    let steps = Arc::new(Mutex::new(Vec::<String>::new()));
    let s = Arc::clone(&steps);
    let cb: ProgressCallback = Arc::new(move |step: String| {
        let s = Arc::clone(&s);
        Box::pin(async move {
            s.lock().unwrap().push(step);
        }) as BoxFuture<'static, ()>
    });
    let t1 = t0 + hour;
    let (pos2, how2) = load_positions_at(client.as_ref(), PID, false, t1, Some(cb), Some(&storage))
        .await
        .unwrap();

    assert_eq!(*client.history_pages.lock().unwrap(), vec![1]);
    let calls2 = client.trade_calls.lock().unwrap();
    assert_eq!(calls2.len(), 1);
    assert_eq!(calls2[0].0, t0 - SNAPSHOT_OVERLAP_MS);
    assert!(steps
        .lock()
        .unwrap()
        .contains(&"checking new trades since snapshot".to_string()));
    assert_eq!(pos2.len(), 1);
    assert_eq!(pos2[0].base, "BTC");
    assert_eq!(pos2[0].qty, Some(Decimal::from(4)));
    assert_eq!(pos2[0].entry, Some(Decimal::from(73000)));
    assert!(!how2.cut_off);
}

#[tokio::test]
async fn poller_feeds_existing_snapshot_only_when_continuous() {
    let dir = tempfile::tempdir().unwrap();
    let (poller, client, storage, sent, lat_path) = make_poller(dir.path(), vec![]);
    let t0 = NOW;
    storage.set_binance_sync_state(PID, t0, t0 - 10_000, false);

    // Continuous poll: 1 trade since t0 (short page < PAGE_SIZE) -> saved AND synced_ms advances.
    *client.trades_list.lock().unwrap() = vec![raw_binance_trade(
        t0 + 5_000,
        "BTCUSDT",
        "BUY",
        "LONG",
        "2",
        "65000",
        "0",
        "MARKET",
    )];
    poller.poll_at(PID, t0 + 15_000).await.unwrap();
    assert_eq!(storage.binance_sync_state(PID).unwrap().synced_ms, t0 + 15_000);
    assert_eq!(storage.binance_trades(PID).len(), 1);

    // Simulated downtime gap: reset poller (cold `seen`) with 20 brand-new trades all newer than synced_ms.
    let prev_sync = storage.binance_sync_state(PID).unwrap().synced_ms;
    let mut gap_trades: Vec<Value> = (0..20)
        .map(|i| {
            raw_binance_trade(
                prev_sync + 60_000 + i * 1000,
                "ETHUSDT",
                "BUY",
                "LONG",
                "1",
                "3000",
                "0",
                "MARKET",
            )
        })
        .collect();
    gap_trades.reverse();
    *client.trades_list.lock().unwrap() = gap_trades;
    let s2 = Arc::clone(&sent);
    let notify2 = Arc::new(move |_pid: String, new: Vec<BinanceTrade>| {
        let s2 = Arc::clone(&s2);
        Box::pin(async move {
            s2.lock().unwrap().push(new);
        }) as BoxFuture<'static, ()>
    });
    let restarted = BinancePoller::new(client, notify2, storage.clone(), 15.0, lat_path);
    restarted.poll_at(PID, prev_sync + 120_000).await.unwrap();
    assert_eq!(storage.binance_sync_state(PID).unwrap().synced_ms, prev_sync);
}

#[tokio::test]
async fn warm_snapshot_gap_over_cap_resets_cache_and_marks_cut_off() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Storage::open(dir.path().join("t.db")).unwrap();
    let t0 = NOW;
    storage.replace_binance_trades(
        PID,
        &[StoredBinanceTrade {
            symbol: "DOGEUSDT".into(),
            side: "BUY".into(),
            position_side: "LONG".into(),
            order_time: t0 - 10_000,
            order_update_time: t0 - 10_000,
            executed_qty: "100".into(),
            avg_price: "0.2".into(),
            total_pnl: "0".into(),
        }],
    );
    storage.set_binance_sync_state(PID, t0, t0 - 10_000, false);

    let mut flood: Vec<Value> = (0..600)
        .map(|i| {
            raw_binance_trade(
                t0 + 1000 + i * 10,
                "BTCUSDT",
                "BUY",
                "LONG",
                "1",
                "50000",
                "0",
                "MARKET",
            )
        })
        .collect();
    flood.reverse();

    let client = FakeBinance::new();
    *client.trades_list.lock().unwrap() = flood;

    let (pos, how) = load_positions_at(client.as_ref(), PID, false, t0 + 20_000, None, Some(&storage))
        .await
        .unwrap();
    assert!(how.cut_off);
    let bases: HashSet<String> = pos.into_iter().map(|p| p.base).collect();
    assert_eq!(bases, HashSet::from(["BTC".to_string()]));
}

#[tokio::test]
async fn untrack_binance_clears_position_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track_binance(ALLOWED, PID, "eagle");
    h.bot.storage.replace_binance_trades(
        PID,
        &[StoredBinanceTrade {
            symbol: "BTCUSDT".into(),
            side: "BUY".into(),
            position_side: "LONG".into(),
            order_time: NOW,
            order_update_time: NOW,
            executed_qty: "1".into(),
            avg_price: "70000".into(),
            total_pnl: "0".into(),
        }],
    );
    h.bot.storage.set_binance_sync_state(PID, NOW, NOW, false);
    h.bot
        .cmd_untrack_binance(&msg(ALLOWED, 1, "/untrack_binance"), &args(&["eagle"]))
        .await;
    assert!(h.bot.storage.binance_sync_state(PID).is_none());
    assert!(h.bot.storage.binance_trades(PID).is_empty());
}
