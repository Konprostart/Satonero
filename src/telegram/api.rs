//! Minimal Telegram Bot API client.
//!
//! Only the calls this integration needs: `getMe`, `deleteWebhook`,
//! `getUpdates` and `sendMessage`. Requests are built from the bot token, so
//! the token must never be logged — every error path here reports the HTTP
//! status or Telegram's `description`, never the URL.

use std::time::Duration;

use mostro_core::error::MostroError::{self, *};
use mostro_core::error::ServiceError;
use serde::Deserialize;
use serde_json::Value;

const API_ROOT: &str = "https://api.telegram.org";

/// Default long-poll timeout handed to `getUpdates`, in seconds. Telegram
/// holds the request open this long when there is nothing to deliver.
pub const LONG_POLL_SECONDS: u64 = 25;

/// What `getMe` tells us about a bot.
#[derive(Debug, Clone, Deserialize)]
pub struct BotIdentity {
    pub id: i64,
    pub is_bot: bool,
    pub first_name: String,
    #[serde(default)]
    pub username: Option<String>,
}

/// One entry of a `getUpdates` result.
#[derive(Debug, Clone, Deserialize)]
pub struct Update {
    pub update_id: i64,
    #[serde(default)]
    pub message: Option<Message>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Message {
    pub message_id: i64,
    pub date: i64,
    pub chat: Chat,
    #[serde(default)]
    pub text: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Chat {
    pub id: i64,
    #[serde(rename = "type")]
    pub chat_type: String,
}

/// Envelope every Bot API call returns. `T` is bounded explicitly because the
/// derived `Deserialize` adds `T: Deserialize` and the default `serde` bound
/// otherwise makes the compiler demand `T: Default` for `serde_json::from_str`.
#[derive(Debug, Deserialize)]
#[serde(bound(deserialize = "T: serde::de::DeserializeOwned"))]
struct ApiEnvelope<T> {
    ok: bool,
    #[serde(default)]
    result: Option<T>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    parameters: Option<ApiParameters>,
}

#[derive(Debug, Deserialize)]
struct ApiParameters {
    #[serde(default)]
    retry_after: Option<u64>,
}

/// A Telegram API failure. `description` comes from Telegram and never
/// contains the token.
#[derive(Debug, Clone)]
pub struct TelegramError {
    pub status: Option<u16>,
    pub description: String,
    pub retry_after: Option<u64>,
}

/// Telegram rejected the bot credentials, or the bot was revoked/blocked.
/// Retrying getUpdates with the same token cannot recover; the poll lane must
/// stop and record the error state instead of spinning forever.
pub fn is_auth_error(e: &TelegramError) -> bool {
    matches!(e.status, Some(401) | Some(403))
}

impl std::fmt::Display for TelegramError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.status {
            Some(s) => write!(f, "telegram http {}: {}", s, self.description),
            None => write!(f, "telegram: {}", self.description),
        }
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap_or_default()
}

async fn call<T: serde::de::DeserializeOwned>(
    token: &str,
    method: &str,
    params: Option<&Value>,
    timeout_secs: u64,
) -> Result<T, TelegramError> {
    let url = format!("{API_ROOT}/bot{token}/{method}");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_secs + 15))
        .build()
        .unwrap_or_else(|_| client());

    let mut req = http.post(&url);
    if let Some(body) = params {
        req = req.json(body);
    }

    let response = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            // `e` may echo the URL, which carries the token: never log it.
            return Err(TelegramError {
                status: None,
                description: if e.is_timeout() {
                    "request timed out".to_string()
                } else if e.is_connect() {
                    "could not reach api.telegram.org".to_string()
                } else {
                    "transport error".to_string()
                },
                retry_after: None,
            });
        }
    };

    let status = response.status().as_u16();
    // Read the body as text and deserialize by hand: `Response::json::<T>()`
    // requires `T: Default`, which the envelope type must not be forced to
    // implement just to satisfy the encoder.
    let raw = match response.text().await {
        Ok(t) => t,
        Err(_) => {
            return Err(TelegramError {
                status: Some(status),
                description: "unreadable response".to_string(),
                retry_after: None,
            })
        }
    };
    let body: ApiEnvelope<T> = match serde_json::from_str(&raw) {
        Ok(b) => b,
        Err(_) => {
            return Err(TelegramError {
                status: Some(status),
                description: "unreadable response".to_string(),
                retry_after: None,
            })
        }
    };

    if body.ok {
        return body.result.ok_or(TelegramError {
            status: Some(status),
            description: "empty result".to_string(),
            retry_after: None,
        });
    }
    Err(TelegramError {
        status: Some(status),
        description: body
            .description
            .unwrap_or_else(|| "telegram rejected the call".to_string()),
        retry_after: body.parameters.and_then(|p| p.retry_after),
    })
}

/// Validates a token and returns the bot identity.
pub async fn get_me(token: &str) -> Result<BotIdentity, TelegramError> {
    call::<BotIdentity>(token, "getMe", None, 15).await
}

/// Removes any webhook so `getUpdates` can be used. Telegram answers
/// `409 Conflict` on `getUpdates` while a webhook is set, so this runs before
/// the poll loop starts. A missing webhook is reported as success by Telegram.
pub async fn delete_webhook(token: &str) -> Result<bool, TelegramError> {
    call::<bool>(token, "deleteWebhook", None, 15).await
}

/// Long-polls for updates at or after `offset`.
pub async fn get_updates(
    token: &str,
    offset: i64,
    timeout_secs: u64,
) -> Result<Vec<Update>, TelegramError> {
    let params = serde_json::json!({
        "offset": offset,
        "timeout": timeout_secs,
        "allowed_updates": ["message"],
    });
    call::<Vec<Update>>(token, "getUpdates", Some(&params), timeout_secs).await
}

/// Sends a plain-text message. `chat_id` is the value learned from the
/// user's own `/start`.
pub async fn send_message(token: &str, chat_id: i64, text: &str) -> Result<(), TelegramError> {
    let params = serde_json::json!({
        "chat_id": chat_id,
        "text": text,
        "disable_web_page_preview": true,
    });
    call::<Value>(token, "sendMessage", Some(&params), 15)
        .await
        .map(|_| ())
}

/// Parses `/start` (or `/start <payload>`) out of a message text.
pub fn parse_start(text: &str) -> Option<&str> {
    let trimmed = text.trim();
    let rest = trimmed.strip_prefix("/start")?;
    if rest.is_empty() {
        Some("")
    } else if let Some(payload) = rest.strip_prefix(' ') {
        Some(payload.trim())
    } else {
        // `/start@my_bot` style or unrelated command.
        None
    }
}

/// Maps a Telegram failure into a Mostro error without leaking the token.
pub fn to_mostro(e: TelegramError) -> MostroError {
    MostroInternalErr(ServiceError::IOError(format!("telegram: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_start_command() {
        assert_eq!(parse_start("/start"), Some(""));
        assert_eq!(parse_start("/start abc123"), Some("abc123"));
        assert_eq!(parse_start("  /start  x  "), Some("x"));
        assert_eq!(parse_start("/startt"), None);
        assert_eq!(parse_start("hello"), None);
        assert_eq!(parse_start("/start@my_bot"), None);
    }

    #[test]
    fn error_display_has_no_token() {
        let e = TelegramError {
            status: Some(401),
            description: "Unauthorized".into(),
            retry_after: None,
        };
        let rendered = format!("{e}");
        assert!(rendered.contains("401"));
        assert!(!rendered.contains("bot"));
    }

    #[test]
    fn auth_errors_are_classified_for_polling() {
        for status in [Some(401), Some(403)] {
            assert!(is_auth_error(&TelegramError {
                status,
                description: "Unauthorized".into(),
                retry_after: None,
            }));
        }
        for status in [None, Some(400), Some(409), Some(429), Some(500)] {
            assert!(!is_auth_error(&TelegramError {
                status,
                description: "retryable".into(),
                retry_after: None,
            }));
        }
    }

    #[test]
    fn parses_retry_after_from_telegram_error_envelope() {
        let body: ApiEnvelope<Value> = serde_json::from_str(
            r#"{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 30","parameters":{"retry_after":30}}"#,
        )
        .unwrap();
        assert!(!body.ok);
        assert_eq!(body.parameters.and_then(|p| p.retry_after), Some(30));
    }
}
