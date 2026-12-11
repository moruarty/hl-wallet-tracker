//! Core logic for the systemd + disk Discord health monitor (matches tracker/monitor.py 1:1).

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::json;

pub const SERVICE: &str = "hl-tracker";
pub const STATE_PATH: &str = "data/monitor_state.json";
pub const DOWN_CHECKS_BEFORE_ALERT: u64 = 2;
pub const REMIND_EVERY: f64 = 3600.0;
pub const DISK_PATH: &str = "/";
pub const DISK_ALERT_AT: f64 = 0.80;
pub const DISK_CLEAR_AT: f64 = 0.75;
pub const DISK_REMIND_EVERY: f64 = 24.0 * 3600.0;

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
pub struct MonitorState {
    #[serde(default)]
    pub down_checks: u64,
    #[serde(default)]
    pub down_alerted_at: Option<f64>,
    #[serde(default)]
    pub restarts: Option<u64>,
    #[serde(default)]
    pub restart_alerted_at: Option<f64>,
    #[serde(default)]
    pub disk_alerted_at: Option<f64>,
}

fn logs_hint() -> String {
    format!("Logs: `sudo journalctl -u {SERVICE} -n 30 --no-pager`")
}

pub fn read_status() -> Result<HashMap<String, String>, String> {
    let out = Command::new("systemctl")
        .args([
            "show",
            SERVICE,
            "--property=ActiveState,UnitFileState,NRestarts",
        ])
        .output()
        .map_err(|e| e.to_string())?;
    if !out.status.success() {
        return Err(format!("systemctl exited with {}", out.status));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut map = HashMap::new();
    for line in stdout.lines() {
        if let Some((k, v)) = line.split_once('=') {
            map.insert(k.to_string(), v.to_string());
        }
    }
    Ok(map)
}

pub fn check(
    status: &HashMap<String, String>,
    old_state: &MonitorState,
    now: f64,
    mention: &str,
) -> (Vec<String>, MonitorState) {
    let mut state = old_state.clone();
    let mut alerts = Vec::new();
    let prefix = if mention.is_empty() {
        String::new()
    } else {
        format!("{mention} ")
    };
    let restarts: u64 = status
        .get("NRestarts")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);

    // `systemctl disable --now` is how the bot is deliberately turned off.
    if status.get("UnitFileState").map(String::as_str) != Some("enabled") {
        state.down_checks = 0;
        state.down_alerted_at = None;
        state.restarts = Some(restarts);
        return (alerts, state);
    }

    if status.get("ActiveState").map(String::as_str) == Some("active") {
        if state.down_alerted_at.is_some() {
            alerts.push(format!("🟢 **{SERVICE} is running again.**"));
        }
        state.down_checks = 0;
        state.down_alerted_at = None;
        let mut reported = state.restarts.unwrap_or(restarts);
        if restarts < reported {
            state.restarts = Some(restarts);
            reported = restarts;
        }
        if restarts > reported && now - state.restart_alerted_at.unwrap_or(0.0) >= REMIND_EVERY {
            alerts.push(format!(
                "🟠 {prefix}**{SERVICE} crashed and restarted** ({} time(s)). {}",
                restarts - reported,
                logs_hint()
            ));
            state.restarts = Some(restarts);
            state.restart_alerted_at = Some(now);
        } else if state.restarts.is_none() {
            state.restarts = Some(restarts);
        }
        return (alerts, state);
    }

    state.down_checks += 1;
    let last_alert = state.down_alerted_at;
    if state.down_checks >= DOWN_CHECKS_BEFORE_ALERT
        && (last_alert.is_none() || now - last_alert.unwrap() >= REMIND_EVERY)
    {
        let verb = if last_alert.is_none() {
            "is down"
        } else {
            "is still down"
        };
        let active_state = status
            .get("ActiveState")
            .map(String::as_str)
            .unwrap_or("unknown");
        alerts.push(format!(
            "🔴 {prefix}**{SERVICE} {verb}** (state: {active_state}). {}",
            logs_hint()
        ));
        state.down_alerted_at = Some(now);
    }
    (alerts, state)
}

pub fn check_disk(
    used: f64,
    old_state: &MonitorState,
    now: f64,
    mention: &str,
) -> (Vec<String>, MonitorState) {
    let mut state = old_state.clone();
    let prefix = if mention.is_empty() {
        String::new()
    } else {
        format!("{mention} ")
    };
    let last = state.disk_alerted_at;
    if used >= DISK_ALERT_AT && (last.is_none() || now - last.unwrap() >= DISK_REMIND_EVERY) {
        state.disk_alerted_at = Some(now);
        let pct = (used * 100.0).round() as i64;
        return (
            vec![format!(
                "🟠 {prefix}**The VM's disk is {pct}% full.** \
                 Check what's using it with `sudo du -xh / --max-depth=2 | sort -h | tail`"
            )],
            state,
        );
    }
    if used < DISK_CLEAR_AT && last.is_some() {
        state.disk_alerted_at = None;
        let pct = (used * 100.0).round() as i64;
        return (
            vec![format!("🟢 **The VM's disk is back to {pct}% full.**")],
            state,
        );
    }
    (Vec::new(), state)
}

#[cfg(unix)]
pub fn disk_used(path: &str) -> Result<f64, String> {
    use std::ffi::CString;
    let c_path = CString::new(path).map_err(|e| e.to_string())?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return Err(format!("statvfs failed: {}", std::io::Error::last_os_error()));
    }
    let total = stat.f_blocks as f64;
    if total <= 0.0 {
        return Ok(0.0);
    }
    // Match shutil.disk_usage: (blocks - bfree) / blocks
    let used = (stat.f_blocks.saturating_sub(stat.f_bfree)) as f64;
    Ok(used / total)
}

#[cfg(not(unix))]
pub fn disk_used(_path: &str) -> Result<f64, String> {
    Err("disk_used is only supported on Unix VMs".to_string())
}

pub async fn send_discord(url: &str, text: &str) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent("hl-wallet-tracker-monitor")
        .build()
        .map_err(|e| e.to_string())?;
    let resp = client
        .post(url)
        .json(&json!({ "content": text }))
        .send()
        .await
        .map_err(|e| format!("send error: {}", e.is_timeout()))?;
    if !resp.status().is_success() {
        return Err(format!("Discord HTTP {}", resp.status()));
    }
    Ok(())
}

pub fn load_state(path: &Path) -> MonitorState {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

pub fn save_state(path: &Path, state: &MonitorState) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            let _ = fs::create_dir_all(parent);
        }
    }
    let temp = path.with_extension("json.tmp");
    let data = serde_json::to_string(state).map_err(|e| e.to_string())?;
    fs::write(&temp, data).map_err(|e| e.to_string())?;
    fs::rename(&temp, path).map_err(|e| e.to_string())?;
    Ok(())
}

pub async fn run_check_with<FStatus, FDisk, FSend, Fut>(
    url: &str,
    mention: &str,
    path: &Path,
    read_status_fn: FStatus,
    disk_used_fn: FDisk,
    mut send_fn: FSend,
) -> i32
where
    FStatus: FnOnce() -> Result<HashMap<String, String>, String>,
    FDisk: FnOnce() -> Result<f64, String>,
    FSend: FnMut(&str, &str) -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
{
    let old = load_state(path);
    let status = match read_status_fn() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("ERROR tracker.monitor: Could not read the status of {SERVICE}: {e}");
            HashMap::from([
                ("UnitFileState".to_string(), "enabled".to_string()),
                ("ActiveState".to_string(), "unknown".to_string()),
            ])
        }
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    let (mut alerts, mut new_state) = check(&status, &old, now, mention);
    match disk_used_fn() {
        Ok(used) => {
            let (disk_alerts, updated) = check_disk(used, &new_state, now, mention);
            alerts.extend(disk_alerts);
            new_state = updated;
        }
        Err(e) => {
            eprintln!("ERROR tracker.monitor: Could not read the disk usage: {e}");
        }
    }

    for text in &alerts {
        if let Err(e) = send_fn(url, text).await {
            // Keep old alert times so next check retries; never log the webhook URL.
            eprintln!("ERROR tracker.monitor: Could not send the alert to Discord: {e}");
            let mut fallback = old.clone();
            fallback.down_checks = new_state.down_checks;
            let _ = save_state(path, &fallback);
            return 1;
        }
    }
    let _ = save_state(path, &new_state);
    0
}
