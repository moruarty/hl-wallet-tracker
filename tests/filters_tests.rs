//! Ticker mutes (/mute, /unmute) and minimum alert size (/filter) for Hyperliquid and Binance
//! (1:1 parity with tests/test_filters.py).

mod common;

use std::collections::HashMap;

use rust_decimal::Decimal;
use serde_json::json;

use hl_wallet_tracker::engine::OrderEvent;

use common::{
    args, b_trade, full_order_with, hl_fill, make_bot_harness, make_order_event, msg, take_profit,
    ALLOWED, OTHER, PID, WALLET,
};

#[test]
fn filter_and_mute_commands_are_gated() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    for cmd in ["/mute", "/unmute", "/filter"] {
        assert!(h.bot.command_is_allowed(ALLOWED, cmd, Some("tracker_bot")));
        assert!(!h.bot.command_is_allowed(OTHER, cmd, Some("tracker_bot")));
    }
}

#[tokio::test]
async fn mute_list_unmute_for_binance_and_hl() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track_binance(ALLOWED, PID, "big eagle");
    h.bot.storage.track(ALLOWED, WALLET, "main");

    h.bot.cmd_mute(&msg(ALLOWED, 1, "/mute"), &[]).await;
    assert!(h.tg.last_text().contains("No tickers muted"));

    // Label with spaces + lowercase ticker
    h.bot
        .cmd_mute(&msg(ALLOWED, 2, "/mute"), &args(&["big", "eagle", "1000pepe"]))
        .await;
    assert!(h.tg.last_text().contains("Muted <b>1000PEPE</b> for <b>big eagle</b>"));

    h.bot
        .cmd_mute(&msg(ALLOWED, 3, "/mute"), &args(&["BIG", "EAGLE", "1000PEPE"]))
        .await;
    assert!(h.tg.last_text().contains("already muted"));

    // By wallet address for HL
    h.bot
        .cmd_mute(&msg(ALLOWED, 4, "/mute"), &args(&[WALLET, "eth"]))
        .await;
    assert!(h.tg.last_text().contains("Muted <b>ETH</b> for <b>main</b>"));

    h.bot.cmd_mute(&msg(ALLOWED, 5, "/mute"), &[]).await;
    let listing = h.tg.last_text();
    assert!(listing.contains("big eagle (Binance)") && listing.contains("1000PEPE"));
    assert!(listing.contains("main") && listing.contains("ETH"));

    h.bot.cmd_list(&msg(ALLOWED, 6, "/listwallets")).await;
    let wallets_list = h.tg.last_text();
    assert!(wallets_list.contains("muted: <code>1000PEPE</code>"));
    assert!(wallets_list.contains("muted: <code>ETH</code>"));

    // Unmute works and reports if already unmuted
    h.bot
        .cmd_unmute(&msg(ALLOWED, 7, "/unmute"), &args(&["big", "eagle", "1000pepe"]))
        .await;
    assert!(h.tg.last_text().contains("Unmuted <b>1000PEPE</b> for <b>big eagle</b>"));

    h.bot
        .cmd_unmute(&msg(ALLOWED, 8, "/unmute"), &args(&["big", "eagle", "1000PEPE"]))
        .await;
    assert!(h.tg.last_text().contains("isn't muted"));

    // Unknown label rejected
    h.bot
        .cmd_mute(&msg(ALLOWED, 9, "/mute"), &args(&["nobody", "BTC"]))
        .await;
    assert!(h.tg.last_text().contains("matches"));
    h.bot
        .cmd_unmute(&msg(ALLOWED, 10, "/unmute"), &args(&["nobody", "BTC"]))
        .await;
    assert!(h.tg.last_text().contains("matches"));
}

#[tokio::test]
async fn untrack_clears_mutes_for_that_chat() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track_binance(ALLOWED, PID, "eagle");
    h.bot.storage.mute_ticker(ALLOWED, PID, "1000PEPE");
    h.bot
        .cmd_untrack_binance(&msg(ALLOWED, 1, "/untrack_binance"), &args(&["eagle"]))
        .await;
    assert!(h.bot.storage.muted_tickers(ALLOWED, PID).is_empty());
}

#[tokio::test]
async fn binance_notify_respects_per_chat_mutes_and_min_filter() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED, OTHER]);
    h.bot.storage.track_binance(ALLOWED, PID, "eagle");
    h.bot.storage.track_binance(OTHER, PID, "eagle");
    h.bot.storage.mute_ticker(ALLOWED, PID, "1000PEPE");
    h.bot.storage.set_min_notional(ALLOWED, Decimal::from(1000));

    let trades = vec![
        b_trade("1000PEPE", "1000000", "0.01", None), // $10,000, muted in ALLOWED
        b_trade("DOGE", "1000", "0.2", None),         // $200, below $1,000 filter in ALLOWED
        b_trade("BTC", "0.05", "60000", None),        // $3,000, passes both
    ];
    h.bot.notify_binance(PID, &trades).await;

    let by_chat: HashMap<i64, String> = h
        .tg
        .all_sent()
        .into_iter()
        .map(|s| (s.chat_id, s.text))
        .collect();
    assert!(by_chat[&ALLOWED].contains("BTC"));
    assert!(!by_chat[&ALLOWED].contains("1000PEPE") && !by_chat[&ALLOWED].contains("DOGE"));
    assert!(
        by_chat[&OTHER].contains("1000PEPE")
            && by_chat[&OTHER].contains("DOGE")
            && by_chat[&OTHER].contains("BTC")
    );
}

#[tokio::test]
async fn binance_mute_matches_full_symbol_and_suppresses_empty_message() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track_binance(ALLOWED, PID, "eagle");
    h.bot.storage.mute_ticker(ALLOWED, PID, "1000PEPEUSDT");

    h.bot
        .notify_binance(PID, &[b_trade("1000PEPE", "500000", "0.01", Some("1000PEPEUSDT"))])
        .await;
    assert!(h.tg.all_sent().is_empty());
}

#[tokio::test]
async fn hl_notify_respects_mutes_including_spot_names() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.coin_names.write().await.load_spot_meta(&json!({
        "tokens": [{"index": 0, "name": "USDC"}, {"index": 1, "name": "HYPE"}],
        "universe": [{"index": 107, "name": "@107", "tokens": [1, 0]}],
    }));
    h.bot.storage.track(ALLOWED, WALLET, "whale");
    h.bot.storage.mute_ticker(ALLOWED, WALLET, "HYPE");
    h.bot.storage.mute_ticker(ALLOWED, WALLET, "xyz:COIN");

    let fills = vec![
        hl_fill(1, 1, "@107", "100", "20", "B", "Open Long", 1000, "0"),
        hl_fill(2, 2, "ETH", "1", "3000", "B", "Open Long", 1000, "0"),
    ];
    let orders = vec![
        make_order_event(
            "new",
            full_order_with(10, json!({ "coin": "xyz:COIN", "limitPx": "200", "sz": "10", "origSz": "10" })),
        ),
        make_order_event(
            "new",
            full_order_with(11, json!({ "coin": "BTC", "limitPx": "70000", "sz": "0.1", "origSz": "0.1" })),
        ),
    ];
    h.bot.notify(WALLET, &fills, &orders).await;

    let text = h.tg.last_text();
    assert!(text.contains("ETH") && text.contains("BTC"));
    assert!(!text.contains("HYPE") && !text.contains("xyz:COIN"));
}

#[tokio::test]
async fn hl_min_filter_handles_aggregated_fills_scaled_orders_and_position_tpsl() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track(ALLOWED, WALLET, "whale");
    h.bot.storage.set_min_notional(ALLOWED, Decimal::from(1000));

    let fills = vec![
        hl_fill(1, 1, "ETH", "0.2", "2000", "B", "Open Long", 1000, "0"),
        hl_fill(2, 1, "ETH", "0.2", "2000", "B", "Open Long", 1000, "0"),
        hl_fill(3, 1, "ETH", "0.2", "2000", "B", "Open Long", 1000, "0"),
        hl_fill(4, 2, "DOGE", "1000", "0.2", "B", "Open Long", 1000, "0"),
    ];
    let mut orders: Vec<OrderEvent> = Vec::new();
    // Small single limit ($500) -> dropped
    orders.push(make_order_event(
        "new",
        full_order_with(10, json!({ "coin": "SOL", "limitPx": "100", "sz": "5", "origSz": "5" })),
    ));
    // Small scaled group (3 x $100 = $300) -> dropped
    for i in 0..3 {
        orders.push(make_order_event(
            "new",
            full_order_with(20 + i, json!({ "coin": "ARB", "limitPx": "1", "sz": "100", "origSz": "100" })),
        ));
    }
    // Large scaled group (4 x $300 = $1,200) -> kept
    for i in 0..4 {
        orders.push(make_order_event(
            "new",
            full_order_with(30 + i, json!({ "coin": "BTC", "limitPx": "60000", "sz": "0.005", "origSz": "0.005" })),
        ));
    }
    // Zero-size position TP/SL -> always kept
    let mut pos_tp = take_profit(40);
    pos_tp["coin"] = json!("LINK");
    pos_tp["sz"] = json!("0");
    pos_tp["origSz"] = json!("0");
    pos_tp["isPositionTpsl"] = json!(true);
    orders.push(make_order_event("new", pos_tp));

    h.bot.notify(WALLET, &fills, &orders).await;
    let text = h.tg.last_text();
    assert!(text.contains("ETH") && !text.contains("DOGE"));
    assert!(text.contains("BTC") && text.contains("LINK"));
    assert!(!text.contains("SOL") && !text.contains("ARB"));
}

#[tokio::test]
async fn hl_notify_sends_nothing_when_all_events_filtered() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track(ALLOWED, WALLET, "whale");
    h.bot.storage.set_min_notional(ALLOWED, Decimal::from(1000));

    h.bot
        .notify(
            WALLET,
            &[hl_fill(1, 1, "DOGE", "100", "0.2", "B", "Open Long", 1000, "0")],
            &[],
        )
        .await;
    assert!(h.tg.all_sent().is_empty());
}

#[tokio::test]
async fn filter_command_parsing_and_display() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track(ALLOWED, WALLET, "whale");

    h.bot.cmd_filter(&msg(ALLOWED, 1, "/filter"), &[]).await;
    assert!(h.tg.last_text().contains("No minimum alert size"));

    h.bot
        .cmd_filter(&msg(ALLOWED, 2, "/filter"), &args(&["1000"]))
        .await;
    assert!(h.tg.last_text().contains("Filtering alerts below <b>$1,000</b>"));
    assert_eq!(h.bot.storage.min_notional(ALLOWED), Decimal::from(1000));

    h.bot.cmd_filter(&msg(ALLOWED, 3, "/filter"), &[]).await;
    assert!(h.tg.last_text().contains("Minimum alert size in this chat: <b>$1,000</b>"));

    h.bot.cmd_list(&msg(ALLOWED, 4, "/listwallets")).await;
    assert!(h.tg.last_text().contains("Minimum alert size: <b>$1,000</b>"));

    h.bot
        .cmd_filter(&msg(ALLOWED, 5, "/filter"), &args(&["$2,500.50"]))
        .await;
    assert!(h.tg.last_text().contains("Filtering alerts below <b>$2,500.5</b>"));

    h.bot
        .cmd_filter(&msg(ALLOWED, 6, "/filter"), &args(&["-50"]))
        .await;
    assert!(h.tg.last_text().contains("must be 0 or greater"));

    h.bot
        .cmd_filter(&msg(ALLOWED, 7, "/filter"), &args(&["abc"]))
        .await;
    assert!(h.tg.last_text().contains("Enter a USD number"));
    assert_eq!(
        h.bot.storage.min_notional(ALLOWED),
        "2500.50".parse::<Decimal>().unwrap()
    );

    h.bot
        .cmd_filter(&msg(ALLOWED, 8, "/filter"), &args(&["off"]))
        .await;
    assert!(h.tg.last_text().contains("turned off"));
    assert_eq!(h.bot.storage.min_notional(ALLOWED), Decimal::ZERO);

    h.bot
        .cmd_filter(&msg(ALLOWED, 9, "/filter"), &args(&["500"]))
        .await;
    h.bot
        .cmd_filter(&msg(ALLOWED, 10, "/filter"), &args(&["0"]))
        .await;
    assert!(h.tg.last_text().contains("turned off"));
    assert_eq!(h.bot.storage.min_notional(ALLOWED), Decimal::ZERO);
}
