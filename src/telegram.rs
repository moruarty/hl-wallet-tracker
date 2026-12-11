//! Thin async Telegram Bot API client over reqwest, behind a trait for clean offline testing.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq)]
pub enum TgError {
    RetryAfter(f64),
    Forbidden(String),
    BadRequest(String),
    Network(String),
}

impl fmt::Display for TgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TgError::RetryAfter(s) => write!(f, "Telegram flood control: retry after {s}s"),
            TgError::Forbidden(m) => write!(f, "Telegram Forbidden: {m}"),
            TgError::BadRequest(m) => write!(f, "Telegram BadRequest: {m}"),
            TgError::Network(m) => write!(f, "Telegram NetworkError: {m}"),
        }
    }
}

impl std::error::Error for TgError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineButton {
    pub text: String,
    pub callback_data: String,
}

#[derive(Debug, Clone)]
pub struct BotCommandDef {
    pub command: String,
    pub description: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgChat {
    pub id: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgMessage {
    pub message_id: i64,
    pub chat: TgChat,
    #[serde(default)]
    pub text: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgCallbackQuery {
    pub id: String,
    #[serde(default)]
    pub message: Option<TgMessage>,
    #[serde(default)]
    pub data: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TgUpdate {
    pub update_id: i64,
    #[serde(default)]
    pub message: Option<TgMessage>,
    #[serde(default)]
    pub channel_post: Option<TgMessage>,
    #[serde(default)]
    pub callback_query: Option<TgCallbackQuery>,
}

impl TgUpdate {
    pub fn effective_message(&self) -> Option<&TgMessage> {
        self.message
            .as_ref()
            .or(self.channel_post.as_ref())
            .or_else(|| self.callback_query.as_ref().and_then(|q| q.message.as_ref()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentMessage {
    pub message_id: i64,
}

#[async_trait]
pub trait TelegramApi: Send + Sync {
    async fn get_me_username(&self) -> Result<Option<String>, TgError>;
    async fn get_updates(&self, offset: i64, timeout_secs: u64) -> Result<Vec<TgUpdate>, TgError>;
    async fn set_my_commands(&self, commands: &[BotCommandDef]) -> Result<(), TgError>;
    async fn send_message(
        &self,
        chat_id: i64,
        text: &str,
        reply_to_message_id: Option<i64>,
        button: Option<&InlineButton>,
    ) -> Result<SentMessage, TgError>;
    async fn edit_message_text(
        &self,
        chat_id: i64,
        message_id: i64,
        text: &str,
    ) -> Result<(), TgError>;
    async fn clear_reply_markup(&self, chat_id: i64, message_id: i64) -> Result<(), TgError>;
    async fn delete_message(&self, chat_id: i64, message_id: i64) -> Result<(), TgError>;
    async fn answer_callback_query(
        &self,
        callback_query_id: &str,
        text: Option<&str>,
        show_alert: bool,
    ) -> Result<(), TgError>;
}

pub struct TelegramClient {
    base_url: String,
    http: reqwest::Client,
    poll_http: reqwest::Client,
}

impl TelegramClient {
    pub fn new(token: &str) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .expect("reqwest client build failed");
        let poll_http = reqwest::Client::builder()
            .timeout(Duration::from_secs(50))
            .build()
            .expect("reqwest poll client build failed");
        Self {
            base_url: format!("https://api.telegram.org/bot{token}"),
            http,
            poll_http,
        }
    }

    async fn call(
        &self,
        client: &reqwest::Client,
        method: &str,
        body: Value,
    ) -> Result<Value, TgError> {
        let url = format!("{}/{method}", self.base_url);
        let resp = client
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(|e| TgError::Network(e.to_string()))?;
        let status = resp.status();
        let data: Value = resp
            .json()
            .await
            .map_err(|e| TgError::Network(format!("HTTP {status} JSON error: {e}")))?;

        if data.get("ok").and_then(Value::as_bool) == Some(true) {
            return Ok(data.get("result").cloned().unwrap_or(Value::Null));
        }

        let code = data
            .get("error_code")
            .and_then(Value::as_i64)
            .unwrap_or(status.as_u16() as i64);
        let desc = data
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("unknown Telegram error")
            .to_string();

        match code {
            429 => {
                let retry_after = data
                    .get("parameters")
                    .and_then(|p| p.get("retry_after"))
                    .and_then(Value::as_f64)
                    .unwrap_or(5.0);
                Err(TgError::RetryAfter(retry_after))
            }
            403 => Err(TgError::Forbidden(desc)),
            400 => Err(TgError::BadRequest(desc)),
            _ => Err(TgError::Network(format!("HTTP {code}: {desc}"))),
        }
    }
}

#[async_trait]
impl TelegramApi for TelegramClient {
    async fn get_me_username(&self) -> Result<Option<String>, TgError> {
        let res = self.call(&self.http, "getMe", json!({})).await?;
        Ok(res
            .get("username")
            .and_then(Value::as_str)
            .map(ToString::to_string))
    }

    async fn get_updates(&self, offset: i64, timeout_secs: u64) -> Result<Vec<TgUpdate>, TgError> {
        let res = self
            .call(
                &self.poll_http,
                "getUpdates",
                json!({
                    "offset": offset,
                    "timeout": timeout_secs,
                    "allowed_updates": ["message", "channel_post", "callback_query"],
                }),
            )
            .await?;
        serde_json::from_value::<Vec<TgUpdate>>(res)
            .map_err(|e| TgError::Network(format!("getUpdates decode error: {e}")))
    }

    async fn set_my_commands(&self, commands: &[BotCommandDef]) -> Result<(), TgError> {
        let cmds: Vec<Value> = commands
            .iter()
            .map(|c| json!({ "command": c.command, "description": c.description }))
            .collect();
        self.call(&self.http, "setMyCommands", json!({ "commands": cmds }))
            .await?;
        Ok(())
    }

    async fn send_message(
        &self,
        chat_id: i64,
        text: &str,
        reply_to_message_id: Option<i64>,
        button: Option<&InlineButton>,
    ) -> Result<SentMessage, TgError> {
        let mut body = json!({
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "link_preview_options": { "is_disabled": true },
        });
        if let Some(reply_id) = reply_to_message_id {
            body["reply_parameters"] = json!({
                "message_id": reply_id,
                "allow_sending_without_reply": true,
            });
        }
        if let Some(btn) = button {
            body["reply_markup"] = json!({
                "inline_keyboard": [[{
                    "text": btn.text,
                    "callback_data": btn.callback_data,
                }]]
            });
        }
        let res = self.call(&self.http, "sendMessage", body).await?;
        let message_id = res
            .get("message_id")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        Ok(SentMessage { message_id })
    }

    async fn edit_message_text(
        &self,
        chat_id: i64,
        message_id: i64,
        text: &str,
    ) -> Result<(), TgError> {
        self.call(
            &self.http,
            "editMessageText",
            json!({
                "chat_id": chat_id,
                "message_id": message_id,
                "text": text,
                "parse_mode": "HTML",
                "link_preview_options": { "is_disabled": true },
            }),
        )
        .await?;
        Ok(())
    }

    async fn clear_reply_markup(&self, chat_id: i64, message_id: i64) -> Result<(), TgError> {
        self.call(
            &self.http,
            "editMessageReplyMarkup",
            json!({
                "chat_id": chat_id,
                "message_id": message_id,
                "reply_markup": { "inline_keyboard": [] },
            }),
        )
        .await?;
        Ok(())
    }

    async fn delete_message(&self, chat_id: i64, message_id: i64) -> Result<(), TgError> {
        self.call(
            &self.http,
            "deleteMessage",
            json!({
                "chat_id": chat_id,
                "message_id": message_id,
            }),
        )
        .await?;
        Ok(())
    }

    async fn answer_callback_query(
        &self,
        callback_query_id: &str,
        text: Option<&str>,
        show_alert: bool,
    ) -> Result<(), TgError> {
        let mut body = json!({
            "callback_query_id": callback_query_id,
            "show_alert": show_alert,
        });
        if let Some(t) = text {
            body["text"] = Value::String(t.to_string());
        }
        self.call(&self.http, "answerCallbackQuery", body).await?;
        Ok(())
    }
}
