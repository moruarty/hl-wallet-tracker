use std::collections::HashSet;
use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub bot_token: String,
    pub allowed_chat_ids: HashSet<i64>,
    pub batch_interval_secs: f64,
    pub db_path: String,
    pub hl_api_url: String,
    pub hl_ws_url: String,
    pub log_level: String,
    pub binance_poll_interval_secs: f64,
}

impl Config {
    pub fn load() -> Result<Self, String> {
        let _ = dotenvy::dotenv();
        Self::from_env()
    }

    pub fn from_env() -> Result<Self, String> {
        let token = env::var("TELEGRAM_BOT_TOKEN").unwrap_or_default().trim().to_string();
        if token.is_empty() || token.ends_with("replace-me") {
            return Err(
                "TELEGRAM_BOT_TOKEN is not set. Copy .env.example to .env and fill it in."
                    .to_string(),
            );
        }

        let raw_ids = env::var("ALLOWED_CHAT_IDS").unwrap_or_default();
        let mut chat_ids = HashSet::new();
        for part in raw_ids.replace(' ', "").split(',') {
            if part.is_empty() {
                continue;
            }
            let id = part.parse::<i64>().map_err(|_| {
                format!("ALLOWED_CHAT_IDS must be comma-separated integers, got: {raw_ids:?}")
            })?;
            chat_ids.insert(id);
        }
        if chat_ids.is_empty() {
            eprintln!(
                "WARNING: ALLOWED_CHAT_IDS is empty, so no chat can use the bot. Use /chatid to find IDs."
            );
        }

        let batch_interval_secs = env::var("BATCH_INTERVAL_SECONDS")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(5.0);

        let db_path = env::var("DB_PATH").unwrap_or_else(|_| "data/tracker.db".to_string());
        let hl_api_url = env::var("HL_API_URL")
            .unwrap_or_else(|_| "https://api.hyperliquid.xyz".to_string())
            .trim_end_matches('/')
            .to_string();
        let hl_ws_url = env::var("HL_WS_URL")
            .unwrap_or_else(|_| "wss://api.hyperliquid.xyz/ws".to_string());
        let log_level = env::var("LOG_LEVEL")
            .unwrap_or_else(|_| "INFO".to_string())
            .to_uppercase();
        let binance_poll_interval_secs = env::var("BINANCE_POLL_SECONDS")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(15.0)
            .max(5.0);

        Ok(Self {
            bot_token: token,
            allowed_chat_ids: chat_ids,
            batch_interval_secs,
            db_path,
            hl_api_url,
            hl_ws_url,
            log_level,
            binance_poll_interval_secs,
        })
    }
}
