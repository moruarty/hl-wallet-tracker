//! Scaled orders, "Show all orders" inline button, xyz open orders, and wallet links
//! (1:1 parity with tests/test_scaled_orders.py).

mod common;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use hl_wallet_tracker::engine::{Engine, OrderEvent};
use hl_wallet_tracker::formatting::{
    format_open_orders, format_order_details, format_update, group_orders, CoinNames, OrderItem,
    ADDRESS_URL_PREFIX,
};
use hl_wallet_tracker::hyperliquid::{BoxFuture, HyperliquidInfo, InfoClient};
use hl_wallet_tracker::telegram::{TgCallbackQuery, TgChat, TgMessage, TgUpdate};

use common::{
    basic_order_update, full_order_with, make_bot_harness, make_bot_harness_with_cap,
    make_order_event, msg, order_details, stop_loss, FakeInfo, ALLOWED, OTHER, WALLET,
};

fn limit(oid: i64, px: &str, sz: &str, side: &str, coin: &str, reduce_only: bool) -> Value {
    full_order_with(
        oid,
        json!({
            "limitPx": px,
            "sz": sz,
            "origSz": sz,
            "side": side,
            "coin": coin,
            "reduceOnly": reduce_only,
        }),
    )
}

fn new_events(orders: Vec<Value>) -> Vec<OrderEvent> {
    orders
        .into_iter()
        .map(|o| make_order_event("new", o))
        .collect()
}

#[test]
fn scaled_orders_show_size_weighted_average_range_and_total() {
    let names = CoinNames::new();
    let orders = new_events(vec![
        limit(1, "100", "1", "B", "ETH", false),
        limit(2, "110", "1", "B", "ETH", false),
        limit(3, "120", "2", "B", "ETH", false),
    ]);
    let text = &format_update("me", WALLET, &[], &orders, &names)[0];
    assert!(text.contains("3 Limit orders: <b>Buy 4 ETH</b> · avg <b>112.5</b> · range 100 – 120 · $450"));
    assert_eq!(text.matches("📝").count(), 1);
}

#[test]
fn average_is_rounded_to_just_past_the_price_precision() {
    let names = CoinNames::new();
    let orders = new_events(vec![
        limit(1, "78269", "1", "B", "ETH", false),
        limit(2, "78300", "2", "B", "ETH", false),
        limit(3, "78304", "4", "B", "ETH", false),
    ]);
    assert!(format_update("me", WALLET, &[], &orders, &names)[0].contains("avg <b>78,297.9</b> ·"));

    let small = new_events(vec![
        limit(1, "0.004312", "1", "B", "ETH", false),
        limit(2, "0.004314", "1", "B", "ETH", false),
        limit(3, "0.004313", "1", "B", "ETH", false),
    ]);
    assert!(format_update("me", WALLET, &[], &small, &names)[0].contains("avg <b>0.004313</b> ·"));
}

#[test]
fn two_orders_are_not_a_scale() {
    let names = CoinNames::new();
    let orders = new_events(vec![
        limit(1, "100", "1", "B", "ETH", false),
        limit(2, "110", "1", "B", "ETH", false),
    ]);
    assert!(group_orders(&orders)
        .iter()
        .all(|item| matches!(item, OrderItem::Single(_))));
    assert!(format_order_details("me", WALLET, &orders, &names).is_empty());
}

#[test]
fn groups_split_by_coin_side_and_reduce_only() {
    let names = CoinNames::new();
    let mut raw = Vec::new();
    for i in [1, 2, 3] {
        raw.push(limit(i, "100", "1", "B", "ETH", false));
    }
    for i in [4, 5, 6] {
        raw.push(limit(i, "100", "1", "A", "ETH", false));
    }
    for i in [7, 8, 9] {
        raw.push(limit(i, "100", "1", "B", "xyz:CL", false));
    }
    for i in [10, 11, 12] {
        raw.push(limit(i, "100", "1", "B", "ETH", true));
    }
    let orders = new_events(raw);
    let items = group_orders(&orders);
    assert_eq!(items.len(), 4);
    assert!(items.iter().all(|item| matches!(item, OrderItem::Group(_))));
    assert!(format_update("me", WALLET, &[], &orders, &names)[0]
        .contains("3 Limit orders (reduce-only):"));
}

#[test]
fn triggers_keep_their_own_lines_because_their_prices_matter() {
    let orders = new_events(vec![stop_loss(1), stop_loss(2), stop_loss(3)]);
    assert!(group_orders(&orders)
        .iter()
        .all(|item| matches!(item, OrderItem::Single(_))));
}

#[test]
fn new_and_canceled_are_grouped_separately() {
    let names = CoinNames::new();
    let placed = vec![
        limit(1, "100", "1", "B", "ETH", false),
        limit(2, "100", "1", "B", "ETH", false),
        limit(3, "100", "1", "B", "ETH", false),
    ];
    let mut events = new_events(placed.clone());
    for o in placed {
        events.push(make_order_event("canceled", o));
    }
    let text = &format_update("me", WALLET, &[], &events, &names)[0];
    assert!(text.contains("New 3 Limit orders") && text.contains("Canceled 3 Limit orders"));
}

#[test]
fn details_list_every_order() {
    let names = CoinNames::new();
    let orders = new_events(
        (0..100)
            .map(|i| limit(i, &(100 + i).to_string(), "1", "B", "ETH", false))
            .collect(),
    );
    let pages = format_order_details("me", WALLET, &orders, &names);
    assert_eq!(
        pages.iter().map(|p| p.matches("New Limit order:").count()).sum::<usize>(),
        100
    );
}

#[test]
fn open_orders_summary_and_expanded_list() {
    let names = CoinNames::new();
    let mut orders: Vec<Value> = (0..5)
        .map(|i| limit(i, "100", "1", "B", "xyz:CL", false))
        .collect();
    orders.push(limit(9, "50", "1", "B", "ETH", false));
    let summary = &format_open_orders("me", WALLET, &orders, &names, false)[0];
    assert!(summary.contains("• 5 Limit orders: <b>Buy 5 xyz:CL</b> · avg <b>100</b>"));
    assert!(summary.contains("• Limit order: <b>Buy 1 ETH</b> @ <b>50</b> · $50"));
    assert_eq!(
        format_open_orders("me", WALLET, &orders, &names, true)[0]
            .matches("• Limit order:")
            .count(),
        6
    );
}

#[test]
fn name_and_address_link_to_hypurrscan() {
    let names = CoinNames::new();
    let url = format!("{ADDRESS_URL_PREFIX}{WALLET}");
    assert_eq!(url, format!("https://hypurrscan.io/address/{WALLET}"));
    let text = &format_open_orders("big <whale>", WALLET, &[], &names, false)[0];
    assert!(text.starts_with(&format!(r#"<a href="{url}"><b>big &lt;whale&gt;</b></a>"#)));
}

#[test]
fn default_label_does_not_repeat_the_address() {
    let names = CoinNames::new();
    let text = &format_open_orders("0xabab…abab", WALLET, &[], &names, false)[0];
    assert_eq!(text.matches("0xabab…abab").count(), 1);
}

#[tokio::test]
async fn open_orders_covers_main_dex_and_xyz() {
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
                let dex = payload["dex"].as_str().unwrap_or("");
                let tag = if dex.is_empty() { "main" } else { dex };
                calls_inner.lock().unwrap().push(payload.clone());
                let resp_body = json!([{ "oid": tag }]).to_string();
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
    let orders = client.open_orders(WALLET).await.unwrap();
    let _ = server.await;
    let oids: HashSet<String> = orders
        .iter()
        .map(|o| o["oid"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(oids, HashSet::from(["main".to_string(), "xyz".to_string()]));
    let recorded = calls.lock().unwrap();
    assert!(recorded
        .iter()
        .all(|c| c["type"] == "frontendOpenOrders" && c["user"] == WALLET));
}

#[tokio::test]
async fn big_scale_uses_one_bulk_call_instead_of_a_lookup_per_order() {
    let names = CoinNames::new();
    let orders: Vec<Value> = (0..100)
        .map(|i| limit(i, "100", "1", "B", "ETH", false))
        .collect();
    let info = FakeInfo::new(vec![], HashMap::new());
    let sent = Arc::new(Mutex::new(Vec::<(String, Vec<Value>, Vec<OrderEvent>)>::new()));
    let s = Arc::clone(&sent);
    let notify = Arc::new(move |a: String, f: Vec<Value>, o: Vec<OrderEvent>| {
        let s = Arc::clone(&s);
        Box::pin(async move {
            s.lock().unwrap().push((a, f, o));
        }) as BoxFuture<'static, ()>
    });
    let eng = Engine::new(info.clone(), "ws://unused".to_string(), notify, 5.0);
    eng.insert_test_wallet(WALLET).await;
    eng.on_connect(WALLET).await.unwrap();

    *info.orders.lock().unwrap() = orders;
    let updates: Vec<Value> = (0..100)
        .map(|i| basic_order_update(i, "open", "A", "1.0", "3500.0", None))
        .collect();
    eng.handle_message(WALLET, "orderUpdates", &Value::Array(updates))
        .await;
    *info.bulk_calls.lock().unwrap() = 0;
    eng.flush(WALLET).await;

    assert_eq!(*info.bulk_calls.lock().unwrap(), 1);
    assert_eq!(*info.lookups.lock().unwrap(), 0);
    let guard = sent.lock().unwrap();
    assert!(format_update("me", WALLET, &[], &guard[0].2, &names)[0].contains("100 Limit orders"));
}

#[tokio::test]
async fn small_batch_still_looks_up_each_order() {
    let details = HashMap::from([(1, order_details(limit(1, "100", "1", "B", "ETH", false), "open"))]);
    let info = FakeInfo::new(vec![], details);
    let notify = Arc::new(move |_a: String, _f: Vec<Value>, _o: Vec<OrderEvent>| {
        Box::pin(async {}) as BoxFuture<'static, ()>
    });
    let eng = Engine::new(info.clone(), "ws://unused".to_string(), notify, 5.0);
    eng.insert_test_wallet(WALLET).await;
    eng.on_connect(WALLET).await.unwrap();
    eng.handle_message(
        WALLET,
        "orderUpdates",
        &json!([basic_order_update(1, "open", "A", "1.0", "3500.0", None)]),
    )
    .await;
    *info.bulk_calls.lock().unwrap() = 0;
    eng.flush(WALLET).await;

    assert_eq!(*info.bulk_calls.lock().unwrap(), 0);
    assert_eq!(*info.lookups.lock().unwrap(), 1);
}

// ---- the button ------------------------------------------------------------

fn make_callback(chat_id: i64, data: &str) -> TgCallbackQuery {
    TgCallbackQuery {
        id: "cb1".to_string(),
        message: Some(TgMessage {
            message_id: 42,
            chat: TgChat { id: chat_id },
            text: None,
        }),
        data: Some(data.to_string()),
    }
}

#[tokio::test]
async fn notify_adds_button_only_when_orders_were_summarised() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track(ALLOWED, WALLET, "me");

    h.bot
        .notify(WALLET, &[], &new_events(vec![limit(1, "100", "1", "B", "ETH", false)]))
        .await;
    assert!(h.tg.last_sent().button.is_none());

    let five = new_events((0..5).map(|i| limit(i, "100", "1", "B", "ETH", false)).collect());
    h.bot.notify(WALLET, &[], &five).await;
    let btn = h.tg.last_sent().button.expect("expected Show all button");
    assert_eq!(btn.text, "Show all orders");
    assert!(btn.callback_data.len() <= 64);

    // Real update routing dispatches this callback to on_show_all.
    h.tg.clear_sent();
    h.bot
        .handle_update(TgUpdate {
            update_id: 1,
            message: None,
            channel_post: None,
            callback_query: Some(make_callback(ALLOWED, &btn.callback_data)),
        })
        .await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(!h.tg.all_sent().is_empty());
    assert!(h.tg.last_text().contains("New Limit order:"));
}

#[tokio::test]
async fn tapping_the_button_sends_the_list_and_removes_the_button() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    let btn = h
        .bot
        .show_all_button(ALLOWED, vec!["page 1".to_string(), "page 2".to_string()])
        .await;
    h.bot
        .on_show_all(make_callback(ALLOWED, &btn.callback_data))
        .await;

    let texts: Vec<String> = h.tg.all_sent().into_iter().map(|s| s.text).collect();
    assert_eq!(texts, vec!["page 1", "page 2"]);
    assert_eq!(h.tg.cleared_markup.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn button_is_refused_in_another_chat_and_when_expired() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    let btn = h
        .bot
        .show_all_button(ALLOWED, vec!["secret".to_string()])
        .await;

    for (chat_id, payload) in [(OTHER, btn.callback_data.as_str()), (ALLOWED, "all:unknown")] {
        h.bot.on_show_all(make_callback(chat_id, payload)).await;
        let last = h.tg.answered_callbacks.lock().unwrap().last().unwrap().clone();
        assert!(last.show_alert);
    }
    assert!(h.tg.all_sent().is_empty());
}

#[tokio::test]
async fn button_refused_after_chat_is_removed_from_allowlist() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    let btn = h
        .bot
        .show_all_button(OTHER, vec!["secret".to_string()])
        .await;
    h.bot
        .on_show_all(make_callback(OTHER, &btn.callback_data))
        .await;
    assert!(h.tg.all_sent().is_empty());
}

#[tokio::test]
async fn saved_lists_are_capped() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness_with_cap(dir.path(), &[ALLOWED], 3);
    for _ in 0..10 {
        h.bot.show_all_button(ALLOWED, vec!["x".to_string()]).await;
    }
    assert_eq!(h.bot.saved_lists_len().await, 3);
}

#[tokio::test]
async fn orders_command_uses_both_dexes_and_adds_a_button() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track(ALLOWED, WALLET, "me");
    *h.info.orders.lock().unwrap() = (0..5)
        .map(|i| limit(i, "100", "1", "B", "xyz:CL", false))
        .collect();
    h.bot.cmd_orders(&msg(ALLOWED, 1, "/orders"), &[]).await;
    let sent = h.tg.last_sent();
    assert!(sent.text.contains("5 Limit orders") && sent.text.contains("xyz:CL"));
    assert!(sent.button.is_some());
}
