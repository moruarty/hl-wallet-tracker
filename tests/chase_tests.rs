//! Live chase-order cards: in-place editing, blink suppression, chat interruption,
//! multi-coin continuity, persistent SQLite chase state, and Python-DB migration compat
//! (1:1 parity with tests/test_chase.py + schema compat test).

mod common;

use serde_json::{json, Value};

use hl_wallet_tracker::bot::LIVE_CARD_WINDOW_SECS;
use hl_wallet_tracker::engine::OrderEvent;
use hl_wallet_tracker::storage::Storage;
use hl_wallet_tracker::telegram::{TgChat, TgError, TgMessage, TgUpdate};

use common::{
    full_order_with, hl_fill, make_bot_harness, make_order_event, stop_loss, TestBotHarness,
    ALLOWED, WALLET,
};

fn ev(kind: &str, oid: i64, sz: &str, px: &str, coin: &str) -> OrderEvent {
    let o = full_order_with(
        oid,
        json!({ "coin": coin, "side": "A", "sz": sz, "origSz": sz, "limitPx": px }),
    );
    make_order_event(kind, o)
}

fn fill(tid: i64, oid: i64, sz: &str, px: &str, coin: &str) -> Value {
    hl_fill(tid, oid, coin, sz, px, "A", "Open Short", tid, "0")
}

fn setup_chase(dir: &std::path::Path) -> TestBotHarness {
    let h = make_bot_harness(dir, &[ALLOWED]);
    h.bot.storage.track(ALLOWED, WALLET, "solanadoomer");
    h
}

async fn simulate_chat_message(h: &TestBotHarness, message_id: i64) {
    h.tg.bump_next_id_at_least(message_id + 1);
    h.bot
        .handle_update(TgUpdate {
            update_id: message_id,
            message: Some(TgMessage {
                message_id,
                chat: TgChat { id: ALLOWED },
                text: Some("hello".to_string()),
            }),
            channel_post: None,
            callback_query: None,
        })
        .await;
}

#[tokio::test]
async fn chase_sequence_collapses_into_one_live_edited_message() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());

    // Batch 1: cancel old resting limit and replace at new price
    h.bot
        .notify(
            WALLET,
            &[],
            &[
                ev("canceled", 1, "142.03", "117.76", "xyz:ANT"),
                ev("new", 2, "94.71", "117.83", "xyz:ANT"),
            ],
        )
        .await;
    // Batch 2: fill + cancel resting limit
    h.bot
        .notify(
            WALLET,
            &[fill(1, 1, "94.71", "117.76", "xyz:ANT")],
            &[ev("canceled", 2, "94.71", "117.83", "xyz:ANT")],
        )
        .await;
    // Batch 3: new resting limit
    h.bot
        .notify(WALLET, &[], &[ev("new", 3, "142.04", "117.92", "xyz:ANT")])
        .await;
    // Batch 4: partial fill + cancel + same-batch blink (new+canceled same oid=4)
    h.bot
        .notify(
            WALLET,
            &[fill(2, 3, "44.09", "117.919", "xyz:ANT")],
            &[
                ev("canceled", 3, "142.04", "117.92", "xyz:ANT"),
                ev("new", 4, "99.07", "117.87", "xyz:ANT"),
                ev("canceled", 4, "99.07", "117.87", "xyz:ANT"),
            ],
        )
        .await;
    // Batch 5: blink (oid=5) + active resting limit (oid=6)
    h.bot
        .notify(
            WALLET,
            &[],
            &[
                ev("new", 5, "97.95", "117.86", "xyz:ANT"),
                ev("canceled", 5, "97.95", "117.86", "xyz:ANT"),
                ev("new", 6, "97.95", "117.86", "xyz:ANT"),
            ],
        )
        .await;

    let sent = h.tg.all_sent();
    let edited = h.tg.all_edited();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].message_id, 10);
    assert_eq!(edited.len(), 4);
    assert!(edited.iter().all(|e| e.message_id == 10));

    assert!(sent[0].text.contains("🔄 Chasing <b>xyz:ANT</b>"));
    assert!(sent[0].text.contains("94.71 xyz:ANT") && sent[0].text.contains("repriced 1×"));

    assert!(edited[0].text.contains("🔄 Chase <b>xyz:ANT</b>"));
    assert!(edited[0].text.contains("Open Short 94.71 xyz:ANT"));
    assert!(edited[0].text.contains("xyz:ANT</b> stopped"));
    assert!(edited[0].text.contains("94.71 xyz:ANT</b> unfilled"));

    let final_text = &edited.last().unwrap().text;
    assert!(final_text.contains("🔄 Chasing <b>xyz:ANT</b>"));
    assert!(final_text.contains("Open Short 138.8 xyz:ANT"));
    assert!(final_text.contains("Sell 97.95 xyz:ANT") && final_text.contains("117.86"));
    assert!(final_text.contains("repriced 5×"));
    assert!(!final_text.contains("<u>Orders</u>"));
    assert!(!final_text.contains("142.03") && !final_text.contains("99.07"));
}

#[tokio::test]
async fn fresh_message_sent_when_someone_else_messages_in_chat() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());

    h.bot
        .notify(WALLET, &[], &[ev("new", 1, "10", "100", "xyz:ANT")])
        .await;
    simulate_chat_message(&h, 11).await;
    h.bot
        .notify(WALLET, &[fill(1, 1, "10", "100", "xyz:ANT")], &[])
        .await;
    h.bot
        .notify(WALLET, &[fill(2, 2, "5", "101", "xyz:ANT")], &[])
        .await;

    let sent = h.tg.all_sent();
    let edited = h.tg.all_edited();
    assert_eq!(sent.len(), 2);
    assert_eq!(edited.len(), 1);
    assert_eq!(edited[0].message_id, sent[1].message_id);
    assert!(edited[0].text.contains("Open Short 15 xyz:ANT"));
}

#[tokio::test]
async fn rolling_window_keeps_editing_while_active_then_starts_fresh() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());

    h.bot
        .notify(WALLET, &[fill(1, 1, "5", "100", "xyz:ANT")], &[])
        .await;
    h.clock.advance(LIVE_CARD_WINDOW_SECS - 30.0);
    h.bot
        .notify(WALLET, &[fill(2, 2, "5", "100", "xyz:ANT")], &[])
        .await;
    h.clock.advance(LIVE_CARD_WINDOW_SECS - 30.0);
    h.bot
        .notify(WALLET, &[fill(3, 3, "5", "100", "xyz:ANT")], &[])
        .await;
    h.clock.advance(LIVE_CARD_WINDOW_SECS + 10.0);
    h.bot
        .notify(WALLET, &[fill(4, 4, "5", "100", "xyz:ANT")], &[])
        .await;

    let sent = h.tg.all_sent();
    let edited = h.tg.all_edited();
    assert_eq!(sent.len(), 2);
    assert_eq!(edited.len(), 2);
    assert!(edited.iter().all(|e| e.message_id == sent[0].message_id));
    assert!(edited.last().unwrap().text.contains("Open Short 15 xyz:ANT"));
    assert!(!edited.last().unwrap().text.contains("🔄"));
    assert!(sent[1].text.contains("Open Short 5 xyz:ANT"));
}

#[tokio::test]
async fn plain_limit_blink_is_suppressed_but_trigger_order_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());

    h.bot
        .notify(
            WALLET,
            &[],
            &[
                ev("new", 1, "10", "100", "xyz:ANT"),
                ev("canceled", 1, "10", "100", "xyz:ANT"),
            ],
        )
        .await;
    assert!(h.tg.all_sent().is_empty());

    let sl = stop_loss(2);
    h.bot
        .notify(
            WALLET,
            &[],
            &[
                make_order_event("new", sl.clone()),
                make_order_event("canceled", sl),
            ],
        )
        .await;
    let sent = h.tg.all_sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0].text.contains("New Stop loss") && sent[0].text.contains("Canceled Stop loss"));
}

#[tokio::test]
async fn partial_and_full_fills_update_resting_limit_on_card() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());

    h.bot
        .notify(WALLET, &[], &[ev("new", 10, "100", "50", "xyz:ANT")])
        .await;
    h.bot
        .notify(WALLET, &[fill(1, 10, "40", "50", "xyz:ANT")], &[])
        .await;
    h.bot
        .notify(WALLET, &[fill(2, 10, "60", "50", "xyz:ANT")], &[])
        .await;

    let sent = h.tg.all_sent();
    let edited = h.tg.all_edited();
    assert_eq!(sent.len(), 1);
    assert_eq!(edited.len(), 2);
    assert!(edited[0].text.contains("Open Short 40 xyz:ANT") && edited[0].text.contains("Sell 60 xyz:ANT"));
    assert!(edited[1].text.contains("Open Short 100 xyz:ANT") && !edited[1].text.contains("Orders"));
}

#[tokio::test]
async fn failed_edit_falls_back_to_sending_fresh_message() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());
    h.tg.edit_results
        .lock()
        .unwrap()
        .push_back(Err(TgError::BadRequest("Message to edit not found".into())));

    h.bot
        .notify(WALLET, &[fill(1, 1, "5", "100", "xyz:ANT")], &[])
        .await;
    h.bot
        .notify(WALLET, &[fill(2, 2, "7", "100", "xyz:ANT")], &[])
        .await;

    let sent = h.tg.all_sent();
    assert_eq!(sent.len(), 2);
    assert!(sent[0].text.contains("Open Short 5 xyz:ANT"));
    assert!(sent[1].text.contains("Open Short 7 xyz:ANT"));
}

#[tokio::test]
async fn edit_message_treats_not_modified_as_success() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.tg.edit_results
        .lock()
        .unwrap()
        .push_back(Err(TgError::BadRequest("Message is not modified".into())));
    assert!(h.bot.edit_message(ALLOWED, 10, "same", 3).await);

    h.tg.edit_results
        .lock()
        .unwrap()
        .push_back(Err(TgError::BadRequest("Message to edit not found".into())));
    assert!(!h.bot.edit_message(ALLOWED, 10, "hi", 3).await);
}

#[tokio::test]
async fn multicoin_chase_and_continuity_after_chat_interruption() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());

    // 1. Wallet chases AAVE and fills 15.4 AAVE
    h.bot
        .notify(
            WALLET,
            &[fill(1, 1, "15.4", "89.006", "AAVE")],
            &[
                ev("canceled", 1, "40.72", "89.05", "AAVE"),
                ev("new", 2, "40.72", "89", "AAVE"),
            ],
        )
        .await;
    // 2. User runs a command / posts a message (message_id=20)
    simulate_chat_message(&h, 20).await;
    // 3. Same 5s batch has BOTH XMR and AAVE repricing/blinks -> ONE clean fresh multi-coin card!
    h.bot
        .notify(
            WALLET,
            &[],
            &[
                ev("new", 10, "6.392", "325.59", "XMR"),
                ev("canceled", 2, "40.72", "89", "AAVE"),
                ev("new", 11, "40.72", "88.977", "AAVE"),
                ev("canceled", 10, "6.392", "325.59", "XMR"),
                ev("new", 12, "6.392", "325.53", "XMR"),
                ev("canceled", 11, "40.72", "88.977", "AAVE"),
            ],
        )
        .await;
    // 4. Next batch: XMR fills + AAVE blinks + new AAVE limit -> EDITS the same multi-coin card!
    h.bot
        .notify(
            WALLET,
            &[fill(2, 12, "6.142", "325.53", "XMR")],
            &[
                ev("new", 13, "40.72", "88.975", "AAVE"),
                ev("canceled", 13, "40.72", "88.975", "AAVE"),
                ev("new", 14, "68.78", "88.975", "AAVE"),
            ],
        )
        .await;
    // 5. User types "zz" (message_id=30)
    simulate_chat_message(&h, 30).await;
    // 6. 68.78 AAVE fills -> fresh message STILL tagged Chase AAVE with cumulative Chase total!
    h.bot
        .notify(WALLET, &[fill(3, 14, "68.78", "88.975", "AAVE")], &[])
        .await;

    let sent = h.tg.all_sent();
    let edited = h.tg.all_edited();
    assert_eq!(sent.len(), 3);
    assert_eq!(edited.len(), 1);
    assert_eq!(edited[0].message_id, sent[1].message_id);

    let multi_edit = &edited[0].text;
    assert!(multi_edit.contains("🔄 Chasing <b>XMR, AAVE</b>"));
    assert!(multi_edit.contains("Open Short 6.142 XMR"));
    assert!(multi_edit.contains("Sell 68.78 AAVE"));
    assert!(!multi_edit.contains("325.59") && !multi_edit.contains("88.977"));

    let post_zz = &sent[2].text;
    assert!(post_zz.contains("🔄 Chase <b>AAVE</b>"));
    assert!(post_zz.contains("Open Short 68.78 AAVE"));
    assert!(post_zz.contains("Chase total: <b>84.18 AAVE</b>"));
    assert!(post_zz.contains("repriced 4×"));
}

#[tokio::test]
async fn chase_state_persists_across_restart_and_auto_prunes_after_window() {
    let dir = tempfile::tempdir().unwrap();
    let h1 = setup_chase(dir.path());
    h1.clock.set_epoch(10_000.0);

    h1.bot
        .notify(
            WALLET,
            &[fill(1, 1, "10", "100", "AAVE")],
            &[
                ev("canceled", 1, "10", "101", "AAVE"),
                ev("new", 2, "10", "100", "AAVE"),
            ],
        )
        .await;
    assert!(h1
        .bot
        .storage
        .get_chase_state(ALLOWED, WALLET, "AAVE", 10_000.0 - LIVE_CARD_WINDOW_SECS, None)
        .is_some());

    // Simulate restart 30s later: brand-new TrackerBot reading the same SQLite DB
    let h2 = make_bot_harness(dir.path(), &[ALLOWED]);
    h2.clock.set_epoch(10_030.0);
    h2.bot
        .notify(WALLET, &[fill(2, 2, "10", "100", "AAVE")], &[])
        .await;
    let t2 = &h2.tg.all_sent()[0].text;
    assert!(t2.contains("🔄 Chase <b>AAVE</b>"));
    assert!(t2.contains("Chase total: <b>20 AAVE</b>"));

    // Advance past 3-minute grace window after chase completed -> auto-prunes to 0 rows
    let h3 = make_bot_harness(dir.path(), &[ALLOWED]);
    h3.clock.set_epoch(10_030.0 + LIVE_CARD_WINDOW_SECS + 10.0);
    h3.bot
        .notify(WALLET, &[fill(3, 3, "2", "100", "AAVE")], &[])
        .await;
    let t3 = &h3.tg.all_sent()[0].text;
    assert!(!t3.contains("🔄") && !t3.contains("Chase total"));
    assert_eq!(h3.bot.storage.chase_state_count(), 0);
}

#[tokio::test]
async fn active_chase_keeps_editing_past_3_minutes_until_it_stops() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());

    // Start chase with resting limit oid=2 (40 AAVE)
    h.bot
        .notify(
            WALLET,
            &[],
            &[
                ev("canceled", 1, "40", "90", "AAVE"),
                ev("new", 2, "40", "89", "AAVE"),
            ],
        )
        .await;
    // 20 minutes pass with no other chat messages -> STILL edits the same message!
    h.clock.advance(1200.0);
    h.bot
        .notify(
            WALLET,
            &[],
            &[
                ev("canceled", 2, "40", "89", "AAVE"),
                ev("new", 3, "40", "88.5", "AAVE"),
            ],
        )
        .await;
    // 30 more minutes pass -> oid=3 fills completely (chase stops!) -> STILL edits same message!
    h.clock.advance(1800.0);
    h.bot
        .notify(WALLET, &[fill(1, 3, "40", "88.5", "AAVE")], &[])
        .await;
    // Now chase has stopped; 4 minutes quiet (> 3m grace) -> next trade starts fresh & prunes DB!
    h.clock.advance(LIVE_CARD_WINDOW_SECS + 60.0);
    h.bot
        .notify(WALLET, &[fill(2, 4, "5", "88", "AAVE")], &[])
        .await;

    let sent = h.tg.all_sent();
    let edited = h.tg.all_edited();
    assert_eq!(sent.len(), 2);
    assert_eq!(edited.len(), 2);
    assert!(edited.iter().all(|e| e.message_id == sent[0].message_id));
    assert!(edited[0].text.contains("🔄 Chasing <b>AAVE</b>") && edited[0].text.contains("repriced 2×"));
    assert!(edited[1].text.contains("🔄 Chase <b>AAVE</b>") && edited[1].text.contains("Open Short 40 AAVE"));
    assert!(!sent[1].text.contains("🔄") && sent[1].text.contains("Open Short 5 AAVE"));
    assert_eq!(h.bot.storage.chase_state_count(), 0);
}

#[tokio::test]
async fn interrupted_active_chase_survives_long_wait_until_resting_order_fills() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());

    h.bot
        .notify(
            WALLET,
            &[fill(1, 1, "10", "100", "AAVE")],
            &[
                ev("canceled", 1, "10", "101", "AAVE"),
                ev("new", 2, "10", "100", "AAVE"),
            ],
        )
        .await;
    simulate_chat_message(&h, 25).await;
    // 15 minutes later (past 3m idle grace, but oid=2 is still active!): partial fill of 4/10
    h.clock.advance(900.0);
    h.bot
        .notify(WALLET, &[fill(2, 2, "4", "100", "AAVE")], &[])
        .await;
    // Another 15 minutes later: remaining 6/10 fills -> edits that new message & ends chase
    h.clock.advance(900.0);
    h.bot
        .notify(WALLET, &[fill(3, 2, "6", "100", "AAVE")], &[])
        .await;

    let sent = h.tg.all_sent();
    let edited = h.tg.all_edited();
    assert_eq!(sent.len(), 2);
    assert_eq!(edited.len(), 1);
    assert!(sent[1].text.contains("🔄 Chasing <b>AAVE</b>") && sent[1].text.contains("Chase total: <b>14 AAVE</b>"));
    assert!(edited[0].text.contains("🔄 Chase <b>AAVE</b>") && edited[0].text.contains("Chase total: <b>20 AAVE</b>"));
    assert_eq!(
        h.bot.storage.chase_state_active_flag(ALLOWED, WALLET, "AAVE"),
        Some(0)
    );
}

#[test]
fn untrack_clears_stored_chase_state() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track(ALLOWED, WALLET, "mk4");
    h.bot.storage.save_chase_state(
        ALLOWED,
        WALLET,
        "AAVE",
        &json!({ "reprices": 3, "fills": [] }),
        1000.0,
        false,
    );
    h.bot.storage.untrack(ALLOWED, "mk4");
    assert_eq!(h.bot.storage.chase_state_count(), 0);
}

#[test]
fn opens_existing_python_sqlite_db_and_migrates_legacy_chase_table() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy.db");

    // Simulate an exact Python-created tracker.db (including old hl_chase_state without `active`).
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "
            CREATE TABLE tracked (
                chat_id INTEGER NOT NULL,
                address TEXT NOT NULL,
                label   TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, address)
            );
            CREATE TABLE binance_tracked (
                chat_id      INTEGER NOT NULL,
                portfolio_id TEXT NOT NULL,
                label        TEXT NOT NULL,
                created_at   TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, portfolio_id)
            );
            CREATE TABLE binance_cursor (
                portfolio_id TEXT PRIMARY KEY,
                last_ms      INTEGER NOT NULL
            );
            CREATE TABLE muted_tickers (
                chat_id INTEGER NOT NULL,
                target  TEXT NOT NULL,
                ticker  TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, target, ticker)
            );
            CREATE TABLE chat_settings (
                chat_id      INTEGER PRIMARY KEY,
                min_notional TEXT NOT NULL DEFAULT '0'
            );
            CREATE TABLE hl_chase_state (
                chat_id    INTEGER NOT NULL,
                address    TEXT NOT NULL,
                coin       TEXT NOT NULL,
                state_json TEXT NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (chat_id, address, coin)
            );
            INSERT INTO tracked (chat_id, address, label) VALUES (-1004305678300, '0xabababababababababababababababababababab', 'CL207');
            INSERT INTO binance_tracked (chat_id, portfolio_id, label) VALUES (-1004305678300, '5075281354358777856', 'thankUcrypto');
            INSERT INTO binance_cursor VALUES ('5075281354358777856', 1800000000000);
            INSERT INTO muted_tickers (chat_id, target, ticker) VALUES (-1004305678300, '5075281354358777856', '1000PEPE');
            INSERT INTO chat_settings VALUES (-1004305678300, '1000');
            INSERT INTO hl_chase_state VALUES (-1004305678300, '0xabababababababababababababababababababab', 'AAVE', '{\"reprices\":2}', 9999.0);
            ",
        )
        .unwrap();
    }

    let storage = Storage::open(&db_path).expect("Rust Storage must open Python DB cleanly");
    assert_eq!(storage.all().len(), 1);
    assert_eq!(storage.all()[0].label, "CL207");
    assert_eq!(storage.all_binance().len(), 1);
    assert_eq!(storage.all_binance()[0].label, "thankUcrypto");
    assert_eq!(storage.binance_cursor("5075281354358777856"), Some(1800000000000));
    assert!(storage
        .muted_tickers(-1004305678300, "5075281354358777856")
        .contains("1000PEPE"));
    assert_eq!(
        storage.min_notional(-1004305678300),
        rust_decimal::Decimal::from(1000)
    );
    // Legacy row got active=0 default and is readable
    assert_eq!(
        storage.chase_state_active_flag(
            -1004305678300,
            "0xabababababababababababababababababababab",
            "AAVE"
        ),
        Some(0)
    );
    assert!(storage
        .get_chase_state(
            -1004305678300,
            "0xabababababababababababababababababababab",
            "AAVE",
            9900.0,
            None
        )
        .is_some());
}

fn hl_state(positions: &[Value]) -> Value {
    let asset_positions: Vec<Value> = positions
        .iter()
        .map(|p| json!({ "type": "oneWay", "position": p }))
        .collect();
    json!({
        "marginSummary": { "accountValue": "10000" },
        "assetPositions": asset_positions,
    })
}

fn hl_pos(coin: &str, szi: &str, entry_px: &str, value: &str, pnl: &str) -> Value {
    json!({
        "coin": coin,
        "szi": szi,
        "entryPx": entry_px,
        "positionValue": value,
        "unrealizedPnl": pnl,
        "returnOnEquity": "0.01",
        "leverage": { "type": "cross", "value": 10 },
    })
}

#[tokio::test]
async fn chase_shows_remaining_progress_and_current_position_for_opening_and_caching() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());
    *h.info.states.lock().unwrap() = vec![hl_state(&[hl_pos(
        "AAVE",
        "-15.4",
        "89.006",
        "1370.69",
        "12.34",
    )])];

    // Opening short chase: 15.4 filled, 40.72 still resting
    h.bot
        .notify(
            WALLET,
            &[fill(1, 1, "15.4", "89.006", "AAVE")],
            &[
                ev("canceled", 1, "56.12", "89.05", "AAVE"),
                ev("new", 2, "40.72", "89", "AAVE"),
            ],
        )
        .await;

    let first = &h.tg.all_sent()[0].text;
    assert!(first.contains("🔄 Chasing <b>AAVE</b>"));
    assert!(first.contains("<u>Chase</u>"));
    assert!(!first.contains("<u>Orders</u>"));
    assert!(first.contains("🔄 <b>Sell 40.72 AAVE</b> @ <b>89</b> ($3,624.08) left · 27% filled <i>(repriced 1×)</i>"));
    assert!(first.contains("<u>Current position</u>"));
    assert!(first.contains("🔴 <b>Short 15.4 AAVE</b> · <b>$1,370.69</b> · Entry <b>89.006</b> · 🟢 PnL <b>+12.34</b>"));
    assert_eq!(h.info.state_calls.lock().unwrap().len(), 1);

    // Rapid order-only reprice 5s later -> reuses 10s cached clearinghouse state (no extra REST call!)
    h.clock.advance(5.0);
    h.bot
        .notify(
            WALLET,
            &[],
            &[
                ev("canceled", 2, "40.72", "89", "AAVE"),
                ev("new", 3, "40.72", "88.9", "AAVE"),
            ],
        )
        .await;
    assert_eq!(h.info.state_calls.lock().unwrap().len(), 1);
    let second = &h.tg.all_edited()[0].text;
    assert!(second.contains("🔄 <b>Sell 40.72 AAVE</b> @ <b>88.9</b> ($3,620.01) left · 27% filled <i>(repriced 2×)</i>"));
    assert!(second.contains("🔴 <b>Short 15.4 AAVE</b>"));

    // New fill arrives 2s later -> forces fresh clearinghouse lookup immediately!
    h.clock.advance(2.0);
    *h.info.states.lock().unwrap() = vec![hl_state(&[hl_pos(
        "AAVE",
        "-56.12",
        "88.93",
        "4990.75",
        "-4.5",
    )])];
    h.bot
        .notify(WALLET, &[fill(2, 3, "40.72", "88.9", "AAVE")], &[])
        .await;
    assert_eq!(h.info.state_calls.lock().unwrap().len(), 2);
    let third = &h.tg.all_edited()[1].text;
    assert!(third.contains("✅ <b>AAVE</b> complete · <b>56.12 AAVE</b> filled <i>(repriced 2×)</i>"));
    assert!(third.contains("🔴 <b>Short 56.12 AAVE</b> · <b>$4,990.75</b> · Entry <b>88.93</b> · 🔴 PnL <b>-4.5</b>"));
}

#[tokio::test]
async fn closing_chase_shows_unfilled_on_early_cancel_and_flat_when_closed() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());
    *h.info.states.lock().unwrap() = vec![hl_state(&[hl_pos(
        "AAVE",
        "64.6",
        "85.5",
        "5781.7",
        "255.17",
    )])];

    // Closing a Long 100 AAVE: 35.4 filled, 64.6 still resting on reduce-only limit
    let close_fill = hl_fill(1, 1, "AAVE", "35.4", "89.5", "A", "Close Long", 1, "141.6");
    h.bot
        .notify(
            WALLET,
            &[close_fill],
            &[
                ev("canceled", 1, "100", "89.6", "AAVE"),
                ev("new", 2, "64.6", "89.45", "AAVE"),
            ],
        )
        .await;
    let t1 = &h.tg.all_sent()[0].text;
    assert!(t1.contains("🔄 <b>Sell 64.6 AAVE</b> @ <b>89.45</b> ($5,778.47) left · 35% filled <i>(repriced 1×)</i>"));
    assert!(t1.contains("🟢 <b>Long 64.6 AAVE</b> · <b>$5,781.7</b> · Entry <b>85.5</b> · 🟢 PnL <b>+255.17</b>"));

    // Trader cancels the remaining 64.6 AAVE without fully closing!
    h.bot
        .notify(WALLET, &[], &[ev("canceled", 2, "64.6", "89.45", "AAVE")])
        .await;
    let t2 = &h.tg.all_edited()[0].text;
    assert!(t2.contains("❌ <b>AAVE</b> stopped · <b>64.6 AAVE</b> unfilled ($5,778.47) · 35% filled <i>(repriced 1×)</i>"));
    assert!(!t2.contains("<u>Orders</u>"));
    assert!(t2.contains("🟢 <b>Long 64.6 AAVE</b>"));

    // Trader resumes and finishes closing the remaining 64.6 -> position is now Flat!
    *h.info.states.lock().unwrap() = vec![hl_state(&[])];
    h.bot
        .notify(WALLET, &[], &[ev("new", 3, "64.6", "89.4", "AAVE")])
        .await;
    let final_close = hl_fill(2, 3, "AAVE", "64.6", "89.4", "A", "Close Long", 2, "251.94");
    h.bot.notify(WALLET, &[final_close], &[]).await;
    let edits = h.tg.all_edited();
    let t4 = &edits.last().unwrap().text;
    assert!(t4.contains("✅ <b>AAVE</b> complete · <b>100 AAVE</b> filled <i>(repriced 2×)</i>"));
    assert!(t4.contains("<u>Current position</u>"));
    assert!(t4.contains("⚪ <b>AAVE</b>: Flat"));
}

#[tokio::test]
async fn interrupted_chase_preserves_remaining_size_notional_and_legacy_string_session() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());
    *h.info.states.lock().unwrap() = vec![hl_state(&[hl_pos(
        "AAVE",
        "-14",
        "100",
        "1400",
        "0",
    )])];

    // Batch 1: 10 filled, 10 resting @ 100
    h.bot
        .notify(
            WALLET,
            &[fill(1, 1, "10", "100", "AAVE")],
            &[
                ev("canceled", 1, "20", "101", "AAVE"),
                ev("new", 2, "10", "100", "AAVE"),
            ],
        )
        .await;
    // Interruption in chat
    simulate_chat_message(&h, 30).await;
    // Batch 2: partial fill 4 of the remaining 10 -> 6 left ($600)
    h.bot
        .notify(WALLET, &[fill(2, 2, "4", "100", "AAVE")], &[])
        .await;

    let post = &h.tg.all_sent()[1].text;
    assert!(post.contains("🔄 <b>Sell 6 AAVE</b> @ <b>100</b> ($600) left · 70% filled <i>(repriced 1×)</i>"));
    assert!(post.contains("🔴 <b>Short 14 AAVE</b>"));

    // Legacy string active_oids format from v2.0.0 still deserializes cleanly
    let legacy = hl_wallet_tracker::formatting::CoinChaseState::from_session(
        "AAVE",
        &json!({
            "reprices": 2,
            "active_oids": { "99": "12.5" },
            "fills": [],
        }),
    );
    assert!(legacy.has_active_limit());
    let prog = legacy
        .format_chase_status(&hl_wallet_tracker::formatting::CoinNames::new())
        .unwrap();
    assert!(prog.contains("12.5 AAVE") && prog.contains("repriced 2×"));
}

#[tokio::test]
async fn chase_position_falls_back_to_fill_start_position_on_api_error() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());
    *h.info.fail_states.lock().unwrap() = Some("timeout".to_string());

    // Start short -10, open short another 15 -> inferred Short 25 AAVE
    let mut f = fill(1, 1, "15", "100", "AAVE");
    f["startPosition"] = json!("-10");
    h.bot
        .notify(
            WALLET,
            &[f],
            &[
                ev("canceled", 1, "30", "101", "AAVE"),
                ev("new", 2, "15", "100", "AAVE"),
            ],
        )
        .await;

    let text = &h.tg.all_sent()[0].text;
    assert!(text.contains("<u>Current position</u>"));
    assert!(text.contains("🔴 <b>Short 25 AAVE</b> · <b>$2,500</b>"));
}

#[tokio::test]
async fn non_chase_updates_do_not_fetch_positions_or_add_chase_sections() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());
    *h.info.states.lock().unwrap() = vec![hl_state(&[hl_pos(
        "AAVE",
        "-5",
        "100",
        "500",
        "0",
    )])];

    h.bot
        .notify(WALLET, &[fill(1, 1, "5", "100", "AAVE")], &[])
        .await;

    assert!(h.info.state_calls.lock().unwrap().is_empty());
    let text = &h.tg.all_sent()[0].text;
    assert!(!text.contains("Current position"));
    assert!(!text.contains("<u>Chase</u>"));
}

#[tokio::test]
async fn multiclip_chase_collapses_all_limit_orders_into_one_line_even_when_unenriched() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());

    // Batch 1: start chasing AAVE with an enriched limit order
    h.bot
        .notify(
            WALLET,
            &[fill(1, 1, "50", "89.4", "AAVE")],
            &[
                ev("canceled", 1, "60", "89.5", "AAVE"),
                ev("new", 2, "10", "89.3", "AAVE"),
            ],
        )
        .await;
    // Batch 2: two more resting limit orders, one missing `info` (rate-limited orderStatus) + a Stop Loss
    let unenriched_raw = full_order_with(
        3,
        json!({ "coin": "AAVE", "side": "A", "sz": "10", "origSz": "10", "limitPx": "89.5" }),
    );
    let unenriched_ev = OrderEvent::new("new", "open", unenriched_raw, None);
    let mut sl = stop_loss(99);
    sl["coin"] = json!("AAVE");
    h.bot
        .notify(
            WALLET,
            &[],
            &[
                unenriched_ev,
                ev("new", 4, "5", "89.4", "AAVE"),
                make_order_event("new", sl),
            ],
        )
        .await;

    let text = &h.tg.all_edited()[0].text;
    // All 3 resting limit orders (10 + 10 + 5 = 25 AAVE) collapsed into ONE chase line — no `📝` limit spam!
    assert!(text.contains("<u>Chase</u>"));
    assert!(text.contains("🔄 <b>Sell 25 AAVE</b> @ <b>89.4</b> ($2,235) left · 67% filled"));
    assert!(!text.contains("📝 Limit order"));
    assert!(!text.contains("📝 order:"));
    // Stop Loss still appears cleanly under Orders!
    assert!(text.contains("<u>Orders</u>") && text.contains("Stop loss"));
}

#[tokio::test]
async fn filter_threshold_does_not_leak_ghost_orders_and_engine_reconciles_open_book() {
    let dir = tempfile::tempdir().unwrap();
    let h = setup_chase(dir.path());
    h.bot
        .storage
        .set_min_notional(ALLOWED, rust_decimal::Decimal::from(1000));

    // Seed Engine so open_orders_snapshot is active (oid=2 is the only genuinely live order)
    h.bot.engine.insert_test_wallet(WALLET).await;
    *h.info.orders.lock().unwrap() = vec![full_order_with(
        2,
        json!({ "coin": "AAVE", "side": "A", "sz": "20", "origSz": "20", "limitPx": "100" }),
    )];
    h.bot.engine.on_connect(WALLET).await.unwrap();

    // Batch 1: oid=1 ($2,000) canceled & replaced by oid=2 ($2,000)
    h.bot
        .notify(
            WALLET,
            &[],
            &[
                ev("canceled", 1, "20", "101", "AAVE"),
                ev("new", 2, "20", "100", "AAVE"),
            ],
        )
        .await;
    assert!(h.tg.all_sent()[0].text.contains("Sell 20 AAVE"));

    // Now oid=2 gets partially filled down to 5 AAVE ($500 < $1,000) and then canceled in Engine's book,
    // while a new oid=3 ($2,500) is opened in Engine's book!
    h.bot
        .engine
        .handle_message(
            WALLET,
            "orderUpdates",
            &json!([
                {
                    "order": { "coin": "AAVE", "side": "A", "limitPx": "100", "sz": "5", "oid": 2, "timestamp": 2, "origSz": "20" },
                    "status": "canceled",
                    "statusTimestamp": 2
                },
                {
                    "order": { "coin": "AAVE", "side": "A", "limitPx": "99", "sz": "25", "oid": 3, "timestamp": 3, "origSz": "25" },
                    "status": "open",
                    "statusTimestamp": 3
                }
            ]),
        )
        .await;

    // Even if `/filter 1000` drops the $500 cancel of oid=2, Engine reconciliation evicts oid=2 completely!
    h.bot
        .notify(
            WALLET,
            &[fill(1, 2, "15", "100", "AAVE")],
            &[
                ev("canceled", 2, "5", "100", "AAVE"),
                ev("new", 3, "25", "99", "AAVE"),
            ],
        )
        .await;

    let edited = &h.tg.all_edited()[0].text;
    // Only oid=3 (25 AAVE) is left — NOT 30 AAVE (25 + ghost 5)!
    assert!(edited.contains("🔄 <b>Sell 25 AAVE</b> @ <b>99</b> ($2,475) left"));
    assert!(!edited.contains("30 AAVE"));
}
