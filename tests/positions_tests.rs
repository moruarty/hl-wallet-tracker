//! Hyperliquid /positions and fill formatting tests (1:1 parity with tests/test_positions.py).

mod common;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use hl_wallet_tracker::formatting::{
    filter_hl_events, format_positions, format_update, trade_icon, CoinNames,
};
use hl_wallet_tracker::hyperliquid::{HyperliquidInfo, InfoClient};

use common::{args, make_bot_harness, msg, ALLOWED, OTHER, WALLET};

fn short_eth() -> Value {
    json!({
        "coin": "ETH", "szi": "-1000.0", "leverage": {"type": "cross", "value": 25},
        "entryPx": "2283.87", "positionValue": "2321000.0", "unrealizedPnl": "-37120.017516",
        "returnOnEquity": "-0.4063262715", "liquidationPx": "6201.6534000676", "marginUsed": "92840.0",
    })
}

fn long_xyz() -> Value {
    json!({
        "coin": "xyz:COIN", "szi": "7000.0", "leverage": {"type": "isolated", "value": 10, "rawUsd": "1"},
        "entryPx": "142.978", "positionValue": "3008490.0", "unrealizedPnl": "7641.39185",
        "returnOnEquity": "0.076349128", "liquidationPx": Value::Null, "marginUsed": "93771.27",
    })
}

fn with_fields(mut base: Value, overrides: Value) -> Value {
    if let (Some(dst), Some(src)) = (base.as_object_mut(), overrides.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    base
}

fn state(account: &str, positions: &[Value]) -> Value {
    let asset_positions: Vec<Value> = positions
        .iter()
        .map(|p| json!({ "type": "oneWay", "position": p }))
        .collect();
    json!({
        "marginSummary": { "accountValue": account },
        "assetPositions": asset_positions,
    })
}

#[test]
fn position_details_and_totals_across_dexes() {
    let names = CoinNames::new();
    let states = vec![
        state("1000", &[short_eth()]),
        state("500", &[long_xyz()]),
    ];
    let text = &format_positions("me", WALLET, &states, &names)[0];
    assert!(text.contains("<u>Positions (2)</u>"));
    assert!(text.contains("Value <b>$5,329,490</b> · 🔴 PnL <b>-29,478.63</b> · Perp account <b>$1,500</b>"));
    assert!(text.contains("🔴 <b>Short 1,000 ETH</b> · <b>$2,321,000</b> · 25x cross"));
    assert!(text.contains("Entry <b>2,283.87</b> · Mark <b>2,321</b>\n"));
    assert!(text.contains("🔴 PnL <b>-37,120.02</b> (-40.6%)"));
    assert!(text.contains("🟠 Liq <b>6,201.65</b>") && !text.contains("167"));
    assert!(text.contains("🟢 <b>Long 7,000 xyz:COIN</b> · <b>$3,008,490</b> · 10x isolated"));
    assert!(text.contains("🟢 PnL <b>+7,641.39</b> (+7.6%)"));
}

#[test]
fn color_follows_profit_not_direction() {
    let names = CoinNames::new();
    let winning_short = with_fields(short_eth(), json!({ "unrealizedPnl": "500", "returnOnEquity": "0.1" }));
    let text = &format_positions("me", WALLET, &[state("1", &[winning_short])], &names)[0];
    assert!(text.contains("🔴 <b>Short"));
    assert!(text.contains("🟢 PnL <b>+500</b>"));
    assert!(!text.contains("🔴 PnL"));
}

#[test]
fn tiny_pnl_keeps_its_digits_and_fill_price_is_readable() {
    let names = CoinNames::new();
    let tiny = with_fields(short_eth(), json!({ "unrealizedPnl": "-0.00823" }));
    assert!(format_positions("me", WALLET, &[state("1", &[tiny])], &names)[0].contains("🔴 PnL <b>-0.00823</b>"));

    let fills: Vec<Value> = [(1, "534.35"), (2, "534.34"), (3, "534.35")]
        .iter()
        .map(|(t, px)| {
            json!({
                "coin": "ETH", "px": px, "sz": "1", "side": "A", "dir": "Close Long",
                "oid": 1, "tid": t, "time": 1, "closedPnl": "0", "fee": "0", "feeToken": "USDC"
            })
        })
        .collect();
    assert!(format_update("me", WALLET, &fills, &[], &names)[0].contains("@ <b>534.347</b> (3 fills)"));
}

#[test]
fn warning_only_when_close_to_liquidation() {
    let names = CoinNames::new();
    let near = with_fields(short_eth(), json!({ "positionValue": "2000000", "szi": "-1000", "liquidationPx": "2090" }));
    let far = with_fields(short_eth(), json!({ "positionValue": "2000000", "szi": "-1000", "liquidationPx": "3000" }));
    assert!(format_positions("me", WALLET, &[state("1", &[near])], &names)[0].contains("(4.5% away) ⚠️"));
    assert!(!format_positions("me", WALLET, &[state("1", &[far])], &names)[0].contains("⚠️"));
}

#[test]
fn fill_colors_its_pnl_and_bolds_numbers() {
    let names = CoinNames::new();
    let fill = json!({
        "coin": "ETH", "px": "3000", "sz": "2", "side": "B", "dir": "Close Short",
        "oid": 1, "tid": 1, "time": 1, "closedPnl": "-12.5", "fee": "0.1", "feeToken": "USDC"
    });
    let text = &format_update("me", WALLET, &[fill], &[], &names)[0];
    assert!(text.contains("🔴 <b>Close Short 2 ETH</b> @ <b>3,000</b>"));
    assert!(text.contains("<b>$6,000</b> · 🔴 PnL <b>-12.5</b>"));
    assert!(!text.contains("fee") && !text.contains("USDC") && !text.contains("Fills"));
}

#[test]
fn trade_circles_show_direction_at_a_glance() {
    let names = CoinNames::new();
    assert_eq!(trade_icon("Open Long", true), "🟢🟢");
    assert_eq!(trade_icon("Open Short", false), "🔴🔴");
    assert_eq!(trade_icon("Close Long", false), "🟢");
    assert_eq!(trade_icon("Close Short", true), "🔴");
    assert_eq!(trade_icon("Long > Short", false), "🔴🔴");
    assert_eq!(trade_icon("Short > Long", true), "🟢🟢");
    assert_eq!(trade_icon("Buy", true), "🟢");
    assert_eq!(trade_icon("Sell", false), "🔴");

    let liq = json!({
        "coin": "ETH", "px": "3000", "sz": "1", "side": "A", "dir": "Close Long",
        "oid": 1, "tid": 1, "time": 1, "closedPnl": "-50", "fee": "0", "feeToken": "USDC",
        "liquidation": { "method": "market" }
    });
    assert!(format_update("me", WALLET, &[liq], &[], &names)[0].contains("🔥🟢 <b>Close Long 1 ETH</b>"));
}

#[test]
fn multiple_orders_of_same_coin_and_direction_merge_into_one_line() {
    let names = CoinNames::new();
    let fills = vec![
        json!({"coin": "BTC", "px": "50100", "sz": "6", "side": "A", "dir": "Open Short", "oid": 101, "tid": 1, "time": 1, "closedPnl": "0"}),
        json!({"coin": "BTC", "px": "50200", "sz": "6", "side": "A", "dir": "Open Short", "oid": 102, "tid": 2, "time": 2, "closedPnl": "0"}),
        json!({"coin": "BTC", "px": "50300", "sz": "2", "side": "B", "dir": "Close Short", "oid": 103, "tid": 3, "time": 3, "closedPnl": "-200"}),
        json!({"coin": "BTC", "px": "50000", "sz": "1", "side": "A", "dir": "Open Short", "oid": 104, "tid": 4, "time": 4, "closedPnl": "0", "liquidation": {"method": "market"}}),
    ];
    let text = &format_update("me", WALLET, &fills, &[], &names)[0];
    assert!(text.contains("🔴🔴 <b>Open Short 12 BTC</b> @ <b>50,150</b> (2 fills)"));
    assert!(text.contains("<b>$601,800</b>"));
    assert!(text.contains("🔴 <b>Close Short 2 BTC</b> @ <b>50,300</b>"));
    assert!(text.contains("🔥🔴🔴 <b>Open Short 1 BTC</b> @ <b>50,000</b>"));

    let small_pair = vec![
        json!({"coin": "SOL", "px": "100", "sz": "6", "side": "A", "dir": "Open Short", "oid": 201, "tid": 5, "time": 5}),
        json!({"coin": "SOL", "px": "100", "sz": "6", "side": "A", "dir": "Open Short", "oid": 202, "tid": 6, "time": 6}),
    ];
    let (kept, _) = filter_hl_events(&small_pair, &[], &names, &HashSet::new(), Decimal::from(1000));
    assert_eq!(kept.len(), 2);
}

#[test]
fn largest_position_comes_first() {
    let names = CoinNames::new();
    let text = &format_positions("me", WALLET, &[state("1", &[short_eth(), long_xyz()])], &names)[0];
    assert!(text.find("xyz:COIN").unwrap() < text.find("ETH").unwrap());
}

#[test]
fn position_without_a_liquidation_price_omits_it() {
    let names = CoinNames::new();
    let text = &format_positions("me", WALLET, &[state("1", &[long_xyz()])], &names)[0];
    assert!(!text.contains("Liq"));
}

#[test]
fn small_prices_keep_their_digits() {
    let names = CoinNames::new();
    let tiny = with_fields(
        short_eth(),
        json!({ "entryPx": "0.004313", "positionValue": "2.1", "szi": "-500", "liquidationPx": "0.0051234" }),
    );
    let text = &format_positions("me", WALLET, &[state("1", &[tiny])], &names)[0];
    assert!(text.contains("Entry <b>0.004313</b>"));
    assert!(text.contains("Mark <b>0.0042</b>"));
    assert!(text.contains("Liq <b>0.0051234</b>"));
}

#[test]
fn no_positions_still_shows_account_value() {
    let names = CoinNames::new();
    let text = &format_positions("me", WALLET, &[state("29.78", &[]), state("0.0", &[])], &names)[0];
    assert!(text.contains("No open positions. Perp account <b>$29.78</b>."));
}

#[test]
fn many_positions_split_into_messages_within_telegrams_limit() {
    let names = CoinNames::new();
    let pos: Vec<Value> = (0..200)
        .map(|i| with_fields(short_eth(), json!({ "coin": format!("C{i}") })))
        .collect();
    let pages = format_positions("me", WALLET, &[state("1", &pos)], &names);
    assert!(pages.len() > 1);
    assert!(pages.iter().all(|p| p.chars().count() <= 4096));
    assert_eq!(pages.iter().map(|p| p.matches("<b>Short ").count()).sum::<usize>(), 200);
}

#[tokio::test]
async fn client_asks_for_main_dex_and_xyz() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let calls = Arc::new(Mutex::new(Vec::<Value>::new()));
    let calls_srv = Arc::clone(&calls);

    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let calls_inner = Arc::clone(&calls_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let body_str = req.split("\r\n\r\n").nth(1).unwrap_or("{}");
                let payload: Value = serde_json::from_str(body_str).unwrap();
                calls_inner.lock().unwrap().push(payload);
                let resp_body = serde_json::to_string(&state("1", &[])).unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            });
        }
    });

    let client = InfoClient::new(&format!("http://{addr}"));
    let states = client.clearinghouse_states(WALLET).await.unwrap();
    let _ = server.await;
    assert_eq!(states.len(), 2);
    let recorded = calls.lock().unwrap();
    let dexes: HashSet<String> = recorded
        .iter()
        .map(|c| c["dex"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(dexes, HashSet::from(["".to_string(), "xyz".to_string()]));
    assert!(recorded
        .iter()
        .all(|c| c["type"] == "clearinghouseState" && c["user"] == WALLET));
}

#[test]
fn positions_command_is_gated_to_allowed_chats() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    assert!(h.bot.command_is_allowed(ALLOWED, "/positions", Some("tracker_bot")));
    assert!(!h.bot.command_is_allowed(OTHER, "/positions", Some("tracker_bot")));
}

#[tokio::test]
async fn positions_command_filters_by_label() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    let other_addr = format!("0x{}", "cd".repeat(20));
    h.bot.storage.track(ALLOWED, WALLET, "main");
    h.bot.storage.track(ALLOWED, &other_addr, "second");
    *h.info.states.lock().unwrap() = vec![state("1", &[short_eth()])];

    h.bot
        .cmd_positions(&msg(ALLOWED, 1, "/positions"), &args(&["SECOND"]))
        .await;
    assert_eq!(*h.info.state_calls.lock().unwrap(), vec![other_addr.clone()]);

    h.info.state_calls.lock().unwrap().clear();
    h.bot
        .cmd_positions(&msg(ALLOWED, 2, "/positions"), &[])
        .await;
    assert_eq!(h.info.state_calls.lock().unwrap().len(), 2);

    h.bot
        .cmd_positions(&msg(ALLOWED, 3, "/positions"), &args(&["nobody"]))
        .await;
    assert!(h.tg.last_text().contains("No tracked wallet"));
}

#[tokio::test]
async fn positions_command_reports_api_failure_and_carries_on() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track(ALLOWED, WALLET, "main");
    *h.info.fail_states.lock().unwrap() = Some("down".to_string());
    h.bot
        .cmd_positions(&msg(ALLOWED, 1, "/positions"), &[])
        .await;
    assert!(h.tg.last_text().contains("Couldn't load positions for main"));
}
