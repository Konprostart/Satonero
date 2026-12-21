//! Telegram actions carried over the existing `SendDm` channel.
//!
//! The protocol already has `Action::SendDm` with a `Payload::TextMessage`
//! string, and the node already verifies the sender's identity inside the
//! NIP-44 ciphertext (`UnwrappedMessage.identity`). So the bot token travels
//! encrypted exactly like any other DM — no protocol change, no new action.
//!
//! Wire format (the `TextMessage` body), deliberately small and explicit:
//!
//! ```json
//! {"satonero_telegram":"v1","op":"connect","token":"123456:AA…"}
//! {"satonero_telegram":"v1","op":"status"}
//! {"satonero_telegram":"v1","op":"disconnect"}
//! ```
//!
//! A message that does not start with the `satonero_telegram` marker is an
//! ordinary DM and is still rejected here (it is not ours to handle) — the
//! caller falls through to the normal DM path.

use mostro_core::error::MostroError;
use mostro_core::error::MostroError::*;
use nostr_sdk::prelude::Keys;
use serde::{Deserialize, Serialize};
use sqlx::{Pool, Sqlite};
use tracing::info;

use crate::telegram;

/// JSON key that identifies a Telegram-control DM.
pub const MARKER: &str = "satonero_telegram";
/// Only this version is understood; a future one is refused rather than
/// silently misread.
const VERSION: &str = "v1";

#[derive(Debug, Deserialize)]
struct Request {
    /// Carried under the `satonero_telegram` key; holds the wire version.
    #[serde(rename = "satonero_telegram")]
    version: String,
    #[serde(default)]
    op: String,
    #[serde(default)]
    token: Option<String>,
}

#[derive(Debug, Serialize)]
struct Response<'a> {
    satonero_telegram: &'a str,
    ok: bool,
    op: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<StatusPayload>,
}

#[derive(Debug, Serialize)]
struct StatusPayload {
    state: String,
    bot_username: Option<String>,
    bot_id: Option<i64>,
    linked: bool,
    /// One-time deep link carrying the pairing nonce. Only populated by the
    /// `connect` response; status reads leave it absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    start_link: Option<String>,
}

/// True when `text` is a Telegram-control DM rather than a normal message.
pub fn is_telegram_dm(text: &str) -> bool {
    // The `satonero_telegram` KEY must be present (that is what `Request`'s
    // rename enforces); its VALUE is the wire version we understand.
    text.trim_start().starts_with('{')
        && serde_json::from_str::<Request>(text)
            .map(|r| r.version == VERSION)
            .unwrap_or(false)
}

/// Handles one Telegram-control DM.
///
/// `identity` must be the *verified* identity from the unwrapped ciphertext —
/// never a value read out of the JSON body. The token is never echoed back.
pub async fn handle(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    identity: &str,
    text: &str,
) -> Result<String, MostroError> {
    // A control DM is a few hundred bytes; anything larger is not ours (and a
    // huge body is a cheap way to make the node parse attacker-controlled
    // JSON). Reject before parsing.
    const MAX_CONTROL_DM_BYTES: usize = 1024;
    if text.len() > MAX_CONTROL_DM_BYTES {
        return Err(MostroCantDo(
            mostro_core::error::CantDoReason::InvalidPayload,
        ));
    }

    let req: Request = serde_json::from_str(text)
        .map_err(|_| MostroCantDo(mostro_core::error::CantDoReason::InvalidPayload))?;

    if req.version != VERSION {
        return Err(MostroCantDo(
            mostro_core::error::CantDoReason::InvalidPayload,
        ));
    }
    if !identity.starts_with("v1") && req.op.is_empty() && req.token.is_none() {
        // Defensive: an empty operation is never valid.
        return Err(MostroCantDo(
            mostro_core::error::CantDoReason::InvalidAction,
        ));
    }

    let response = match req.op.as_str() {
        "connect" => {
            let Some(token) = req.token.as_deref() else {
                return Ok(error_body("connect", "missing token"));
            };
            match telegram::connect(pool, node_keys, identity, token).await {
                Ok(status) => {
                    info!("telegram: bot connected for a user");
                    Response {
                        satonero_telegram: VERSION,
                        ok: true,
                        op: "connect",
                        error: None,
                        status: Some(status.into()),
                    }
                }
                Err(e) => {
                    // Report the reason without ever including the token.
                    let reason = match e {
                        MostroCantDo(_) => "invalid token",
                        _ => "telegram rejected the bot",
                    };
                    Response {
                        satonero_telegram: VERSION,
                        ok: false,
                        op: "connect",
                        error: Some(reason),
                        status: None,
                    }
                }
            }
        }
        "status" => match telegram::status(pool, identity).await {
            Ok(status) => Response {
                satonero_telegram: VERSION,
                ok: true,
                op: "status",
                error: None,
                status: Some(status.into()),
            },
            Err(_) => return Ok(error_body("status", "could not read status")),
        },
        "disconnect" => match telegram::disconnect(pool, identity).await {
            Ok(_) => Response {
                satonero_telegram: VERSION,
                ok: true,
                op: "disconnect",
                error: None,
                status: Some(telegram::LinkStatus::absent().into()),
            },
            Err(_) => return Ok(error_body("disconnect", "could not disconnect")),
        },
        _ => return Ok(error_body(&req.op, "unknown op")),
    };

    serde_json::to_string(&response)
        .map_err(|_| MostroInternalErr(mostro_core::error::ServiceError::MessageSerializationError))
}

fn error_body(op: &str, reason: &str) -> String {
    format!(
        "{{\"satonero_telegram\":\"{VERSION}\",\"ok\":false,\"op\":\"{}\",\"error\":\"{}\"}}",
        op.replace('"', ""),
        reason.replace('"', "")
    )
}

impl From<telegram::LinkStatus> for StatusPayload {
    fn from(s: telegram::LinkStatus) -> Self {
        StatusPayload {
            state: s.state,
            bot_username: s.bot_username,
            bot_id: s.bot_id,
            linked: s.linked,
            start_link: s.start_link,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognises_only_our_control_dms() {
        assert!(is_telegram_dm(
            r#"{"satonero_telegram":"v1","op":"status"}"#
        ));
        assert!(!is_telegram_dm("hello there"));
        assert!(!is_telegram_dm(r#"{"hello":"world"}"#));
        assert!(!is_telegram_dm(""));
    }

    #[test]
    fn parses_connect_with_token() {
        let req: Request =
            serde_json::from_str(r#"{"satonero_telegram":"v1","op":"connect","token":"123:abc"}"#)
                .unwrap();
        assert_eq!(req.op, "connect");
        assert_eq!(req.token.as_deref(), Some("123:abc"));
    }

    #[test]
    fn error_bodies_never_echo_a_token() {
        let body = error_body("connect", "invalid token");
        assert!(!body.contains("123:abc"));
        assert!(body.contains("\"ok\":false"));
    }

    #[test]
    fn connect_response_carries_the_pairing_start_link() {
        let start_link = "https://t.me/satonero_bot?start=abc123".to_string();
        let response = Response {
            satonero_telegram: VERSION,
            ok: true,
            op: "connect",
            error: None,
            status: Some(StatusPayload::from(telegram::LinkStatus {
                state: "pending".into(),
                bot_username: Some("satonero_bot".into()),
                bot_id: Some(42),
                linked: false,
                start_link: Some(start_link.clone()),
            })),
        };
        let body = serde_json::to_string(&response).unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["status"]["start_link"], start_link);
        assert!(!body.contains("token"));
    }
}
