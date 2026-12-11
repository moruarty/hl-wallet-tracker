//! Tests for the Discord systemd + disk monitor (1:1 parity with tests/test_monitor.py).

use std::collections::HashMap;
use std::fs;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use hl_wallet_tracker::monitor_core::{
    check, check_disk, load_state, run_check_with, save_state, send_discord, MonitorState,
    DISK_REMIND_EVERY, REMIND_EVERY,
};

const URL: &str = "http://unused";

fn status(active: &str, enabled: &str, restarts: u64) -> HashMap<String, String> {
    HashMap::from([
        ("ActiveState".to_string(), active.to_string()),
        ("UnitFileState".to_string(), enabled.to_string()),
        ("NRestarts".to_string(), restarts.to_string()),
    ])
}

#[test]
fn healthy_service_is_quiet() {
    let (alerts, state) = check(&status("active", "enabled", 0), &MonitorState::default(), 1000.0, "");
    assert!(alerts.is_empty());
    assert_eq!(state.down_checks, 0);
}

#[test]
fn one_failed_check_is_tolerated_and_the_second_alerts() {
    let (alerts, state) = check(&status("failed", "enabled", 0), &MonitorState::default(), 1000.0, "");
    assert!(alerts.is_empty());
    let (alerts, _state) = check(&status("failed", "enabled", 0), &state, 1060.0, "");
    assert_eq!(alerts.len(), 1);
    assert!(alerts[0].contains("is down"));
    assert!(alerts[0].contains("failed"));
}

#[test]
fn down_alert_repeats_only_after_the_reminder_interval() {
    let state = MonitorState {
        down_checks: 2,
        down_alerted_at: Some(1000.0),
        ..Default::default()
    };
    assert!(check(&status("failed", "enabled", 0), &state, 1060.0, "").0.is_empty());
    let (alerts, state) = check(&status("failed", "enabled", 0), &state, 1000.0 + REMIND_EVERY, "");
    assert!(alerts[0].contains("still down"));
    assert_eq!(state.down_alerted_at, Some(1000.0 + REMIND_EVERY));
}

#[test]
fn recovery_is_reported_once() {
    let old = MonitorState {
        down_checks: 5,
        down_alerted_at: Some(1000.0),
        ..Default::default()
    };
    let (alerts, state) = check(&status("active", "enabled", 0), &old, 2000.0, "");
    assert!(alerts[0].contains("running again"));
    assert!(check(&status("active", "enabled", 0), &state, 2060.0, "").0.is_empty());
}

#[test]
fn recovery_before_any_alert_is_quiet() {
    let old = MonitorState {
        down_checks: 1,
        down_alerted_at: None,
        ..Default::default()
    };
    assert!(check(&status("active", "enabled", 0), &old, 2000.0, "").0.is_empty());
}

#[test]
fn deliberately_disabled_bot_never_alerts() {
    let mut state = MonitorState::default();
    for now in (0..600).step_by(60) {
        let (alerts, next) = check(&status("inactive", "disabled", 0), &state, now as f64, "");
        assert!(alerts.is_empty());
        state = next;
    }
}

#[test]
fn disabling_during_an_outage_clears_it_without_a_false_recovery() {
    let old = MonitorState {
        down_checks: 3,
        down_alerted_at: Some(1000.0),
        ..Default::default()
    };
    let (_, state) = check(&status("inactive", "disabled", 0), &old, 2000.0, "");
    assert!(state.down_alerted_at.is_none());
    assert!(check(&status("active", "enabled", 0), &state, 2060.0, "").0.is_empty());
}

#[test]
fn crash_and_restart_between_checks_is_reported_and_rate_limited() {
    let (_, state) = check(&status("active", "enabled", 0), &MonitorState::default(), 0.0, "");
    let (alerts, state) = check(&status("active", "enabled", 2), &state, 5000.0, "");
    assert!(alerts[0].contains("crashed and restarted"));
    assert!(alerts[0].contains("(2 time(s))"));
    // A crash loop doesn't alert every minute.
    assert!(check(&status("active", "enabled", 9), &state, 5060.0, "").0.is_empty());
    let (alerts, _) = check(&status("active", "enabled", 9), &state, 5000.0 + REMIND_EVERY, "");
    assert!(alerts[0].contains("(7 time(s))"));
}

#[test]
fn starting_by_hand_resets_the_counter_without_an_alert() {
    let (_, state) = check(&status("active", "enabled", 5), &MonitorState::default(), 0.0, "");
    let (alerts, state) = check(&status("active", "enabled", 0), &state, 60.0, "");
    assert!(alerts.is_empty());
    assert_eq!(state.restarts, Some(0));
}

#[test]
fn mention_is_on_problems_but_not_recovery() {
    let down = MonitorState {
        down_checks: 1,
        ..Default::default()
    };
    let (alerts, _) = check(&status("failed", "enabled", 0), &down, 1000.0, "<@123>");
    assert!(alerts[0].starts_with("🔴 <@123> "));

    let recovering = MonitorState {
        down_alerted_at: Some(1.0),
        ..Default::default()
    };
    let (alerts, _) = check(&status("active", "enabled", 0), &recovering, 1000.0, "<@123>");
    assert!(!alerts[0].contains("<@123>"));
}

#[test]
fn disk_warning_repeats_daily_and_clears_with_a_margin() {
    assert!(check_disk(0.5, &MonitorState::default(), 0.0, "").0.is_empty());
    let (alerts, state) = check_disk(0.83, &MonitorState::default(), 0.0, "<@1>");
    assert!(alerts[0].contains("83% full") && alerts[0].contains("<@1>"));
    assert!(check_disk(0.9, &state, 3600.0, "").0.is_empty());
    assert!(check_disk(0.9, &state, DISK_REMIND_EVERY, "").0[0].contains("90% full"));
    assert!(check_disk(0.78, &state, 100.0, "").0.is_empty());
    let (alerts, state) = check_disk(0.6, &state, 200.0, "");
    assert!(alerts[0].contains("back to 60%"));
    assert!(check_disk(0.6, &state, 300.0, "").0.is_empty());
}

#[tokio::test]
async fn disk_and_service_alerts_go_out_together() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.json");
    let sent = Arc::new(Mutex::new(Vec::<String>::new()));

    for _ in 0..2 {
        let s = Arc::clone(&sent);
        let code = run_check_with(
            URL,
            "",
            &path,
            || Ok(status("active", "enabled", 0)),
            || Ok(0.95),
            |_url, text| {
                let text = text.to_string();
                let s = Arc::clone(&s);
                async move {
                    s.lock().unwrap().push(text);
                    Ok(())
                }
            },
        )
        .await;
        assert_eq!(code, 0);
    }

    let msgs = sent.lock().unwrap();
    assert_eq!(msgs.len(), 1);
    assert!(msgs[0].contains("95% full"));
}

#[tokio::test]
async fn failed_delivery_is_retried_on_the_next_check() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.json");
    save_state(
        &path,
        &MonitorState {
            down_checks: 1,
            ..Default::default()
        },
    )
    .unwrap();

    let code1 = run_check_with(
        URL,
        "",
        &path,
        || Ok(status("failed", "enabled", 0)),
        || Ok(0.1),
        |_u, _t| async { Err("no network".to_string()) },
    )
    .await;
    assert_eq!(code1, 1);

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let s = Arc::clone(&sent);
    let code2 = run_check_with(
        URL,
        "",
        &path,
        || Ok(status("failed", "enabled", 0)),
        || Ok(0.1),
        |_u, t| {
            let t = t.to_string();
            let s = Arc::clone(&s);
            async move {
                s.lock().unwrap().push(t);
                Ok(())
            }
        },
    )
    .await;
    assert_eq!(code2, 0);
    assert_eq!(sent.lock().unwrap().len(), 1);
    assert!(load_state(&path).down_alerted_at.is_some());
}

#[tokio::test]
async fn unreadable_status_counts_as_down() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.json");
    save_state(
        &path,
        &MonitorState {
            down_checks: 1,
            ..Default::default()
        },
    )
    .unwrap();

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let s = Arc::clone(&sent);
    run_check_with(
        URL,
        "",
        &path,
        || Err("no systemctl".to_string()),
        || Ok(0.1),
        |_u, t| {
            let t = t.to_string();
            let s = Arc::clone(&s);
            async move {
                s.lock().unwrap().push(t);
                Ok(())
            }
        },
    )
    .await;

    assert!(sent.lock().unwrap()[0].contains("unknown"));
}

#[test]
fn corrupt_state_file_starts_fresh() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.json");
    fs::write(&path, "{not json").unwrap();
    assert_eq!(load_state(&path), MonitorState::default());
    assert_eq!(
        load_state(&dir.path().join("missing.json")),
        MonitorState::default()
    );
}

#[tokio::test]
async fn send_posts_json_with_a_custom_user_agent() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 4096];
        let n = socket.read(&mut buf).await.unwrap();
        let req = String::from_utf8_lossy(&buf[..n]).to_string();
        let resp = "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        socket.write_all(resp.as_bytes()).await.unwrap();
        req
    });

    send_discord(&format!("http://{addr}/webhook"), "hello")
        .await
        .unwrap();
    let req = server.await.unwrap();
    let lower = req.to_lowercase();
    assert!(lower.contains("user-agent: hl-wallet-tracker-monitor"));
    let body = req.split("\r\n\r\n").nth(1).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(parsed, serde_json::json!({ "content": "hello" }));
}
