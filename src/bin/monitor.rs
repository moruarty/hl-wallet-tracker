//! Checks the bot's systemd service and disk usage and alerts a Discord webhook.
//! Run by a systemd timer every minute:
//!     hl-tracker-monitor          run one check
//!     hl-tracker-monitor --test   send a test message to the webhook

use std::env;
use std::path::Path;

use hl_wallet_tracker::monitor_core::{
    disk_used, read_status, run_check_with, send_discord, DISK_PATH, SERVICE, STATE_PATH,
};

#[tokio::main]
async fn main() {
    let _ = dotenvy::dotenv();
    let url = env::var("DISCORD_WEBHOOK_URL")
        .unwrap_or_default()
        .trim()
        .to_string();
    if url.is_empty() {
        eprintln!("ERROR tracker.monitor: DISCORD_WEBHOOK_URL is not set in .env");
        std::process::exit(1);
    }

    if env::args().skip(1).any(|a| a == "--test") {
        let msg = format!("✅ Test message from the {SERVICE} monitor.");
        match send_discord(&url, &msg).await {
            Ok(()) => {
                println!("INFO tracker.monitor: Test message sent");
                std::process::exit(0);
            }
            Err(e) => {
                eprintln!("ERROR tracker.monitor: Failed to send test message: {e}");
                std::process::exit(1);
            }
        }
    }

    let mention = env::var("DISCORD_MENTION")
        .unwrap_or_default()
        .trim()
        .to_string();
    let code = run_check_with(
        &url,
        &mention,
        Path::new(STATE_PATH),
        read_status,
        || disk_used(DISK_PATH),
        |u, t| {
            let u = u.to_string();
            let t = t.to_string();
            async move { send_discord(&u, &t).await }
        },
    )
    .await;
    std::process::exit(code);
}
