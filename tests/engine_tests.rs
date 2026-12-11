//! Engine tests (1:1 parity with tests/test_engine.py).

mod common;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use hl_wallet_tracker::engine::{Engine, OrderEvent};
use hl_wallet_tracker::formatting::{format_update, CoinNames};
use hl_wallet_tracker::hyperliquid::BoxFuture;

use common::{
    basic_order_update, full_order, full_order_with, hl_fill, order_details, stop_loss,
    take_profit, FakeInfo, WALLET as ADDR,
};

type SentBatch = (String, Vec<Value>, Vec<OrderEvent>);

async fn make_engine(info: Arc<FakeInfo>) -> (Arc<Engine>, Arc<Mutex<Vec<SentBatch>>>) {
    let sent = Arc::new(Mutex::new(Vec::<SentBatch>::new()));
    let s = Arc::clone(&sent);
    let notify = Arc::new(move |addr: String, fills: Vec<Value>, orders: Vec<OrderEvent>| {
        let s = Arc::clone(&s);
        Box::pin(async move {
            s.lock().unwrap().push((addr, fills, orders));
        }) as BoxFuture<'static, ()>
    });
    let eng = Engine::new(info, "ws://unused".to_string(), notify, 5.0);
    eng.insert_test_wallet(ADDR).await;
    (eng, sent)
}

fn message(sent: &Mutex<Vec<SentBatch>>) -> String {
    let guard = sent.lock().unwrap();
    format_update("me", ADDR, &guard[0].1, &guard[0].2, &CoinNames::new())[0].clone()
}

fn eth_fill(tid: i64, oid: i64, sz: &str, px: &str, t: i64) -> Value {
    hl_fill(tid, oid, "ETH", sz, px, "B", "Open Long", t, "0.0")
}

#[tokio::test]
async fn snapshot_ignored_and_fills_batched_into_one_message() {
    let (eng, sent) = make_engine(FakeInfo::new(vec![], HashMap::new())).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "userFills",
        &json!({ "isSnapshot": true, "user": ADDR, "fills": [eth_fill(1, 9, "1", "3000", 900)] }),
    )
    .await;
    for tid in [2, 3, 4] {
        eng.handle_message(
            ADDR,
            "userFills",
            &json!({ "user": ADDR, "fills": [eth_fill(tid, 10, "0.5", "3000", 1000 + tid)] }),
        )
        .await;
    }
    // Duplicate tid=3 must be ignored.
    eng.handle_message(
        ADDR,
        "userFills",
        &json!({ "user": ADDR, "fills": [eth_fill(3, 10, "0.5", "3000", 1003)] }),
    )
    .await;
    eng.flush(ADDR).await;

    assert_eq!(sent.lock().unwrap().len(), 1);
    let tids: Vec<i64> = sent.lock().unwrap()[0]
        .1
        .iter()
        .map(|f| f["tid"].as_i64().unwrap())
        .collect();
    assert_eq!(tids, vec![2, 3, 4]);
    let msg = message(&sent);
    assert!(msg.contains("1.5 ETH") && msg.contains("(3 fills)"));
    eng.flush(ADDR).await;
    assert_eq!(sent.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn new_tp_order_is_enriched_and_existing_orders_not_reported() {
    let details = HashMap::from([(2, order_details(take_profit(2), "open"))]);
    let (eng, sent) = make_engine(FakeInfo::new(vec![full_order(1)], details)).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([basic_order_update(1, "open", "A", "1.0", "3500.0", None)]),
    )
    .await;
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([basic_order_update(2, "open", "A", "1.0", "3500.0", None)]),
    )
    .await;
    eng.flush(ADDR).await;

    let oids: Vec<i64> = sent.lock().unwrap()[0].2.iter().map(OrderEvent::oid).collect();
    assert_eq!(oids, vec![2]);
    let msg = message(&sent);
    assert!(msg.contains("Take profit (market)") && msg.contains("trigger above <b>3,500</b>"));
}

#[tokio::test]
async fn order_labels_for_limits_and_entry_triggers() {
    let entry_stop = full_order_with(
        3,
        json!({ "orderType": "Stop Market", "isTrigger": true, "triggerPx": "3000.0", "tif": Value::Null }),
    );
    let details = HashMap::from([
        (1, order_details(full_order(1), "open")),
        (2, order_details(full_order_with(2, json!({ "reduceOnly": true })), "open")),
        (3, order_details(entry_stop, "open")),
        (4, order_details(stop_loss(4), "open")),
    ]);
    let (eng, sent) = make_engine(FakeInfo::new(vec![], details)).await;
    eng.on_connect(ADDR).await.unwrap();
    let updates: Vec<Value> = [1, 2, 3, 4]
        .iter()
        .map(|&i| basic_order_update(i, "open", "A", "1.0", "3500.0", None))
        .collect();
    eng.handle_message(ADDR, "orderUpdates", &Value::Array(updates))
        .await;
    eng.flush(ADDR).await;

    let msg = message(&sent);
    assert!(msg.contains("New Limit order:"));
    assert!(msg.contains("New Limit order (reduce-only):"));
    assert!(msg.contains("New Trigger (market):"));
    assert!(msg.contains("New Stop loss (market):"));
}

#[tokio::test]
async fn market_order_filled_in_same_window_shows_only_fill() {
    let (eng, sent) = make_engine(FakeInfo::new(vec![], HashMap::new())).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([basic_order_update(5, "open", "B", "1.0", "3500.0", None)]),
    )
    .await;
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([basic_order_update(5, "filled", "B", "1.0", "3500.0", None)]),
    )
    .await;
    eng.handle_message(
        ADDR,
        "userFills",
        &json!({ "user": ADDR, "fills": [eth_fill(7, 5, "1", "3000", 1000)] }),
    )
    .await;
    eng.flush(ADDR).await;

    let guard = sent.lock().unwrap();
    assert!(guard[0].2.is_empty());
    assert_eq!(guard[0].1.len(), 1);
}

#[tokio::test]
async fn fill_before_open_message_still_shows_only_the_fill() {
    let (eng, sent) = make_engine(FakeInfo::new(vec![], HashMap::new())).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "userFills",
        &json!({ "user": ADDR, "fills": [eth_fill(7, 5, "1", "3000", 1000)] }),
    )
    .await;
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([
            basic_order_update(5, "open", "A", "1.0", "3500.0", None),
            basic_order_update(5, "filled", "A", "0.0", "3500.0", None),
        ]),
    )
    .await;
    eng.flush(ADDR).await;

    let guard = sent.lock().unwrap();
    assert!(guard[0].2.is_empty());
    assert_eq!(guard[0].1.len(), 1);
}

#[tokio::test]
async fn cancel_keeps_known_order_type_without_a_lookup() {
    let (eng, sent) = make_engine(FakeInfo::new(vec![stop_loss(3)], HashMap::new())).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([basic_order_update(3, "canceled", "A", "1.0", "2900.0", None)]),
    )
    .await;
    eng.flush(ADDR).await;
    assert!(message(&sent).contains("Canceled Stop loss (market)"));
}

#[tokio::test]
async fn cancel_of_order_only_seen_on_websocket_is_looked_up_not_called_limit() {
    let details = HashMap::from([(8, order_details(stop_loss(8), "canceled"))]);
    let (eng, sent) = make_engine(FakeInfo::new(vec![], details)).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([
            basic_order_update(8, "open", "A", "1.0", "3500.0", None),
            basic_order_update(8, "canceled", "A", "1.0", "3500.0", None),
        ]),
    )
    .await;
    eng.flush(ADDR).await;
    let msg = message(&sent);
    assert!(msg.contains("New Stop loss (market)"));
    assert!(msg.contains("Canceled Stop loss (market)"));
    assert!(!msg.contains("Limit"));
}

#[tokio::test]
async fn ioc_and_post_only_rejects_are_hidden_but_real_rejects_are_not() {
    let (eng, sent) = make_engine(FakeInfo::new(vec![], HashMap::new())).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([
            basic_order_update(1, "iocCancelRejected", "A", "1.0", "3500.0", None),
            basic_order_update(2, "badAloPxRejected", "A", "1.0", "3500.0", None),
        ]),
    )
    .await;
    eng.flush(ADDR).await;
    assert!(sent.lock().unwrap().is_empty());

    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([basic_order_update(3, "perpMarginRejected", "A", "1.0", "3500.0", None)]),
    )
    .await;
    eng.flush(ADDR).await;
    let statuses: Vec<String> = sent.lock().unwrap()[0]
        .2
        .iter()
        .map(|e| e.status.clone())
        .collect();
    assert_eq!(statuses, vec!["perpMarginRejected"]);
}

#[tokio::test]
async fn market_order_caught_at_a_batch_boundary_is_dropped_once_known() {
    let market = full_order_with(5, json!({ "orderType": "Market", "tif": "FrontendMarket" }));
    let details = HashMap::from([(5, order_details(market, "filled"))]);
    let (eng, sent) = make_engine(FakeInfo::new(vec![], details)).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([basic_order_update(5, "open", "A", "1.0", "3500.0", None)]),
    )
    .await;
    eng.flush(ADDR).await;
    assert!(sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn order_older_than_tracking_is_not_reported_as_new() {
    let (eng, sent) = make_engine(FakeInfo::new(vec![], HashMap::new())).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "orderUpdates",
        &json!([basic_order_update(6, "open", "A", "1.0", "3500.0", Some(1000))]),
    )
    .await;
    eng.flush(ADDR).await;
    assert!(sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn reconnect_snapshot_reports_missed_fills_only() {
    let (eng, sent) = make_engine(FakeInfo::new(vec![], HashMap::new())).await;
    eng.on_connect(ADDR).await.unwrap();
    eng.handle_message(
        ADDR,
        "userFills",
        &json!({ "isSnapshot": true, "user": ADDR, "fills": [eth_fill(1, 1, "1", "1", 100)] }),
    )
    .await;
    eng.handle_message(
        ADDR,
        "userFills",
        &json!({
            "isSnapshot": true,
            "user": ADDR,
            "fills": [eth_fill(1, 1, "1", "1", 100), eth_fill(2, 2, "1", "1", 200)]
        }),
    )
    .await;
    eng.flush(ADDR).await;
    let tids: Vec<i64> = sent.lock().unwrap()[0]
        .1
        .iter()
        .map(|f| f["tid"].as_i64().unwrap())
        .collect();
    assert_eq!(tids, vec![2]);
}

#[tokio::test]
async fn reconnect_reports_what_happened_to_orders_during_the_gap() {
    let info = FakeInfo::new(vec![full_order(1), full_order(2), full_order(3), full_order(4)], HashMap::new());
    let (eng, sent) = make_engine(info.clone()).await;
    eng.on_connect(ADDR).await.unwrap();

    *info.orders.lock().unwrap() = vec![full_order(1), full_order(5)];
    *info.details.lock().unwrap() = HashMap::from([
        (2, order_details(full_order(2), "marginCanceled")),
        (3, order_details(full_order(3), "filled")),
        (4, order_details(full_order(4), "open")),
    ]);
    eng.on_connect(ADDR).await.unwrap();
    eng.flush(ADDR).await;

    let pairs: HashSet<(String, i64)> = sent.lock().unwrap()[0]
        .2
        .iter()
        .map(|e| (e.kind.clone(), e.oid()))
        .collect();
    assert_eq!(
        pairs,
        HashSet::from([("new".to_string(), 5), ("canceled".to_string(), 2)])
    );
    assert_eq!(eng.open_order_oids(ADDR).await, HashSet::from([1, 4, 5]));
}

#[tokio::test]
async fn failed_seed_propagates_so_the_stream_retries() {
    let info = FakeInfo::new(vec![], HashMap::new());
    *info.fail_open_orders.lock().unwrap() = Some("api down".to_string());
    let (eng, _) = make_engine(info).await;
    assert!(eng.on_connect(ADDR).await.is_err());
}
