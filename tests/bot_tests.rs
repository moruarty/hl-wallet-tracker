//! Bot command, chat gating, allowlist, and Telegram flood-control tests
//! (1:1 parity with tests/test_bot.py).

mod common;

use std::collections::HashSet;

use serde_json::json;

use hl_wallet_tracker::bot::{parse_command, MAX_WALLETS};
use hl_wallet_tracker::telegram::{SentMessage, TgError};

use common::{args, make_bot_harness, msg, ALLOWED, OTHER, WALLET};

#[test]
fn commands_only_work_in_allowed_chats() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    for cmd in ["/track", "/untrack", "/listwallets", "/orders", "/help", "/start"] {
        assert!(h.bot.command_is_allowed(ALLOWED, cmd, Some("tracker_bot")));
        assert!(!h.bot.command_is_allowed(OTHER, cmd, Some("tracker_bot")));
    }
}

#[test]
fn chatid_works_everywhere_so_ids_can_be_found() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    assert!(h.bot.command_is_allowed(OTHER, "/chatid", Some("tracker_bot")));
}

#[test]
fn empty_allowlist_locks_every_command_but_chatid() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[]);
    assert!(!h.bot.command_is_allowed(ALLOWED, "/track", Some("tracker_bot")));
    assert!(h.bot.command_is_allowed(ALLOWED, "/chatid", Some("tracker_bot")));
}

#[test]
fn command_mention_matches_bot_username_only() {
    assert_eq!(
        parse_command("/orders@tracker_bot main", Some("tracker_bot")),
        Some(("orders".to_string(), vec!["main".to_string()]))
    );
    assert_eq!(
        parse_command("/orders@other_bot main", Some("tracker_bot")),
        None
    );
    assert_eq!(
        parse_command("/chatid@TRACKER_BOT", Some("tracker_bot")),
        Some(("chatid".to_string(), vec![]))
    );
}

#[tokio::test]
async fn track_list_untrack_by_label_and_wallet() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    let upper = format!("0x{}", "AB".repeat(20));

    h.bot
        .cmd_track(&msg(ALLOWED, 1, "/track"), &args(&[&upper, "big", "whale"]))
        .await;
    assert!(h.tg.last_text().contains("Now tracking"));
    assert_eq!(
        h.bot.engine.tracked_addresses().await,
        HashSet::from([WALLET.to_string()])
    );

    h.bot.cmd_list(&msg(ALLOWED, 2, "/listwallets")).await;
    assert!(h.tg.last_text().contains("big whale") && h.tg.last_text().contains(WALLET));

    h.bot
        .cmd_untrack(&msg(ALLOWED, 3, "/untrack"), &args(&["BIG", "WHALE"]))
        .await;
    assert!(h.tg.last_text().contains("Stopped tracking"));
    assert!(h.bot.engine.tracked_addresses().await.is_empty());

    h.bot
        .cmd_track(&msg(ALLOWED, 4, "/track"), &args(&[WALLET]))
        .await;
    h.bot
        .cmd_untrack(&msg(ALLOWED, 5, "/untrack"), &args(&[WALLET]))
        .await;
    assert!(h.tg.last_text().contains("Stopped tracking"));
    h.bot.shutdown().await;
}

#[tokio::test]
async fn track_rejects_bad_address_and_duplicate_label() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);

    h.bot
        .cmd_track(&msg(ALLOWED, 1, "/track"), &args(&["0x123"]))
        .await;
    assert!(h.tg.last_text().contains("doesn't look like"));

    h.bot
        .cmd_track(&msg(ALLOWED, 2, "/track"), &args(&[WALLET, "main"]))
        .await;
    let other_wallet = format!("0x{}", "cd".repeat(20));
    h.bot
        .cmd_track(&msg(ALLOWED, 3, "/track"), &args(&[&other_wallet, "MAIN"]))
        .await;
    assert!(h.tg.last_text().contains("already used"));
    h.bot.shutdown().await;
}

#[tokio::test]
async fn label_with_html_is_escaped() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot
        .cmd_track(&msg(ALLOWED, 1, "/track"), &args(&[WALLET, "<b>x"]))
        .await;
    assert!(h.tg.last_text().contains("&lt;b&gt;x"));
    h.bot.shutdown().await;
}

#[tokio::test]
async fn each_chat_has_its_own_list() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot
        .cmd_track(&msg(ALLOWED, 1, "/track"), &args(&[WALLET, "mine"]))
        .await;
    h.bot.cmd_list(&msg(OTHER, 2, "/listwallets")).await;
    assert!(h.tg.last_text().contains("Nothing tracked"));
    h.bot
        .cmd_untrack(&msg(OTHER, 3, "/untrack"), &args(&["mine"]))
        .await;
    assert!(h.tg.last_text().contains("No tracked wallet"));
    assert_eq!(h.bot.storage.all().len(), 1);
    h.bot.shutdown().await;
}

#[tokio::test]
async fn wallet_cap_counts_unique_wallets() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    for i in 0..MAX_WALLETS {
        let addr = format!("0x{i:040x}");
        let label = format!("w{i}");
        h.bot
            .cmd_track(&msg(ALLOWED, i as i64 + 1, "/track"), &args(&[&addr, &label]))
            .await;
    }
    let extra = format!("0x{}", "f".repeat(40));
    h.bot
        .cmd_track(&msg(ALLOWED, 100, "/track"), &args(&[&extra, "extra"]))
        .await;
    assert!(h.tg.last_text().contains("at most"));

    let first = format!("0x{:040x}", 0);
    h.bot
        .cmd_track(&msg(OTHER, 101, "/track"), &args(&[&first, "shared"]))
        .await;
    assert!(h.tg.last_text().contains("Now tracking"));
    h.bot.shutdown().await;
}

#[tokio::test]
async fn notify_skips_chats_no_longer_allowed() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    h.bot.storage.track(ALLOWED, WALLET, "a");
    h.bot.storage.track(OTHER, WALLET, "b");
    let fill = json!({
        "coin": "ETH", "px": "1", "sz": "1", "side": "B",
        "dir": "Open Long", "oid": 1, "tid": 1, "time": 1
    });
    h.bot.notify(WALLET, &[fill], &[]).await;
    let chats: Vec<i64> = h.tg.all_sent().iter().map(|r| r.chat_id).collect();
    assert_eq!(chats, vec![ALLOWED]);
}

#[tokio::test(start_paused = true)]
async fn flood_control_waits_and_still_delivers() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    {
        let mut q = h.tg.send_results.lock().unwrap();
        for _ in 0..4 {
            q.push_back(Err(TgError::RetryAfter(2.0)));
        }
        q.push_back(Ok(SentMessage { message_id: 99 }));
    }
    let start = tokio::time::Instant::now();
    let sent = h.bot.send(ALLOWED, "hi", 3, None).await;
    let elapsed = start.elapsed();

    assert_eq!(sent, Some(SentMessage { message_id: 99 }));
    // 4 flood waits (more than the 3-failure limit) + 1 final delivery = 5 attempts, 4 * 2.5s = 10s
    assert_eq!(*h.tg.send_attempts.lock().unwrap(), 5);
    assert!((elapsed.as_secs_f64() - 10.0).abs() < 0.05);
}

#[tokio::test(start_paused = true)]
async fn send_gives_up_after_repeated_errors() {
    let dir = tempfile::tempdir().unwrap();
    let h = make_bot_harness(dir.path(), &[ALLOWED]);
    {
        let mut q = h.tg.send_results.lock().unwrap();
        for _ in 0..5 {
            q.push_back(Err(TgError::Network("slow".to_string())));
        }
    }
    let sent = h.bot.send(ALLOWED, "hi", 3, None).await;
    assert!(sent.is_none());
    assert_eq!(*h.tg.send_attempts.lock().unwrap(), 3);
}
