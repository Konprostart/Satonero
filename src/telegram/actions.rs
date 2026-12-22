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
    /// Only read by the `notifications` op: the user's new switch value.
    #[serde(default)]
    enabled: Option<bool>,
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
    /// The user's own notification switch, so the app can show the real
    /// daemon value instead of a local-only preference.
    notifications_enabled: bool,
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
    handle_inner(pool, node_keys, identity, text, None).await
}

/// Handles one Telegram-control DM with single-flight protection.
///
/// A repeat of the same `(identity, SendDm, request_id)` joins the attempt
/// already running instead of running the operation twice; a completed
/// `Done` or an `OutcomeUnknown` is replayed from the guard. `TooManyRequests`
/// is returned when the guard is full and nothing safe can be evicted.
pub async fn handle_with_request_id(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    identity: &str,
    text: &str,
    request_id: Option<u64>,
    guard: &crate::telegram::attempt::AttemptGuardRegistry,
) -> Result<String, MostroError> {
    // Without a correlation id there is nothing to key on; run directly.
    let Some(request_id) = request_id else {
        return handle(pool, node_keys, identity, text).await;
    };

    let key = (
        identity.to_string(),
        mostro_core::message::Action::SendDm.to_string(),
        request_id,
    );

    match guard.claim(key) {
        Err(crate::telegram::attempt::GuardError::Full) => Err(MostroCantDo(
            mostro_core::error::CantDoReason::TooManyRequests,
        )),
        Ok(crate::telegram::attempt::Claim::Replay(outcome)) => Ok(outcome_body(outcome)),
        Ok(crate::telegram::attempt::Claim::Own(mut g)) => {
            let result = handle_inner(pool, node_keys, identity, text, Some(&mut g)).await;
            let outcome = match &result {
                Ok(body) => crate::telegram::attempt::AttemptOutcome::Done(Ok(body.clone())),
                Err(MostroCantDo(reason)) => {
                    crate::telegram::attempt::AttemptOutcome::Done(Err(reason.clone()))
                }
                Err(_) => crate::telegram::attempt::AttemptOutcome::OutcomeUnknown,
            };
            g.finish(outcome);
            result
        }
        Ok(crate::telegram::attempt::Claim::Wait { mut rx, finished }) => {
            if let Some(outcome) = finished {
                return Ok(outcome_body(outcome));
            }
            loop {
                if let Some(outcome) = rx.borrow_and_update().clone() {
                    return Ok(outcome_body(outcome));
                }
                match rx.changed().await {
                    Ok(()) => continue,
                    Err(_) => return Ok(error_body("", "could not confirm the request")),
                }
            }
        }
    }
}

/// Turns a cached outcome into the body the caller returns.
fn outcome_body(outcome: crate::telegram::attempt::AttemptOutcome) -> String {
    use crate::telegram::attempt::AttemptOutcome;
    match outcome {
        AttemptOutcome::Done(Ok(body)) => body,
        AttemptOutcome::Done(Err(_)) => error_body("", "rejected by the node"),
        AttemptOutcome::OutcomeUnknown => error_body("", "unknown outcome"),
        AttemptOutcome::FailedBeforeExecution(reason) => error_body("", &reason),
    }
}

async fn handle_inner(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    identity: &str,
    text: &str,
    mut guard: Option<&mut crate::telegram::attempt::AttemptGuard>,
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
            match telegram::connect_guarded(pool, node_keys, identity, token, guard.as_deref_mut())
                .await
            {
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
                        _ => "telegram unreachable",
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
        "disconnect" => {
            match telegram::disconnect_guarded(pool, identity, guard.as_deref_mut()).await {
                Ok(_) => Response {
                    satonero_telegram: VERSION,
                    ok: true,
                    op: "disconnect",
                    error: None,
                    status: Some(telegram::LinkStatus::absent().into()),
                },
                Err(_) => return Ok(error_body("disconnect", "could not disconnect")),
            }
        }
        "notifications" => {
            let Some(enabled) = req.enabled else {
                return Ok(error_body("notifications", "missing enabled"));
            };
            match telegram::set_notifications_guarded(pool, identity, enabled, guard.as_deref_mut())
                .await
            {
                Ok(status) => Response {
                    satonero_telegram: VERSION,
                    ok: true,
                    op: "notifications",
                    error: None,
                    status: Some(status.into()),
                },
                Err(_) => return Ok(error_body("notifications", "could not save setting")),
            }
        }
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
            notifications_enabled: s.notifications_enabled,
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
                notifications_enabled: true,
            })),
        };
        let body = serde_json::to_string(&response).unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["status"]["start_link"], start_link);
        assert_eq!(value["status"]["notifications_enabled"], true);
        assert!(!body.contains("token"));
    }

    #[test]
    fn parses_the_notifications_op() {
        let req: Request = serde_json::from_str(
            r#"{"satonero_telegram":"v1","op":"notifications","enabled":false}"#,
        )
        .unwrap();
        assert_eq!(req.op, "notifications");
        assert_eq!(req.enabled, Some(false));
        assert!(is_telegram_dm(
            r#"{"satonero_telegram":"v1","op":"notifications","enabled":true}"#
        ));
    }

    #[test]
    fn status_payload_always_reports_the_notifications_flag() {
        let absent = StatusPayload::from(telegram::LinkStatus::absent());
        assert!(!absent.notifications_enabled);
        let body = serde_json::to_string(&absent).unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["notifications_enabled"], false);
    }

    async fn pool_with_linked_user() -> (Pool<Sqlite>, Keys) {
        use sqlx::sqlite::SqlitePoolOptions;
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            r#"
            CREATE TABLE telegram_link (
                master_pubkey TEXT PRIMARY KEY,
                bot_token_enc BLOB NOT NULL,
                bot_username TEXT NOT NULL,
                bot_id INTEGER NOT NULL,
                chat_id INTEGER,
                update_offset INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL DEFAULT 'pending',
                generation INTEGER NOT NULL DEFAULT 1,
                linked_at INTEGER,
                created_at INTEGER NOT NULL,
                pairing_hash TEXT,
                pairing_expires INTEGER,
                notifications_enabled INTEGER NOT NULL DEFAULT 1
            )
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();
        let keys = Keys::generate();
        let sealed = telegram::crypto::encrypt(&keys, "111:test-token").unwrap();
        sqlx::query(
            "INSERT INTO telegram_link
                (master_pubkey, bot_token_enc, bot_username, bot_id, chat_id,
                 update_offset, state, linked_at, created_at, generation,
                 pairing_hash, pairing_expires, notifications_enabled)
             VALUES ('alice', ?1, 'bot111', 111, 5555, 0, 'linked', 1, 1, 1, NULL, NULL, 1)",
        )
        .bind(sealed)
        .execute(&pool)
        .await
        .unwrap();
        (pool, keys)
    }

    #[tokio::test]
    async fn notifications_op_flips_the_persisted_switch_and_status_reports_it() {
        let (pool, keys) = pool_with_linked_user().await;

        let off = handle(
            &pool,
            &keys,
            "alice",
            r#"{"satonero_telegram":"v1","op":"notifications","enabled":false}"#,
        )
        .await
        .unwrap();
        let off: serde_json::Value = serde_json::from_str(&off).unwrap();
        assert_eq!(off["ok"], true);
        assert_eq!(off["op"], "notifications");
        assert_eq!(off["status"]["notifications_enabled"], false);
        // The link itself is untouched: still linked, same chat, bot still known.
        assert_eq!(off["status"]["state"], "linked");
        assert_eq!(off["status"]["linked"], true);
        assert_eq!(off["status"]["bot_username"], "bot111");

        // A later status read reports the persisted value, not a default.
        let status = handle(
            &pool,
            &keys,
            "alice",
            r#"{"satonero_telegram":"v1","op":"status"}"#,
        )
        .await
        .unwrap();
        let status: serde_json::Value = serde_json::from_str(&status).unwrap();
        assert_eq!(status["status"]["notifications_enabled"], false);
        assert_eq!(status["status"]["linked"], true);

        // Back on: still no new pairing.
        let on = handle(
            &pool,
            &keys,
            "alice",
            r#"{"satonero_telegram":"v1","op":"notifications","enabled":true}"#,
        )
        .await
        .unwrap();
        let on: serde_json::Value = serde_json::from_str(&on).unwrap();
        assert_eq!(on["status"]["notifications_enabled"], true);
        assert_eq!(on["status"]["linked"], true);
        assert_eq!(on["status"]["state"], "linked");
        // Never a token in any reply.
        assert!(!on.to_string().contains("test-token"));
    }

    #[tokio::test]
    async fn notifications_op_without_a_bot_returns_the_absent_status() {
        let (pool, keys) = pool_with_linked_user().await;
        let body = handle(
            &pool,
            &keys,
            "nobody",
            r#"{"satonero_telegram":"v1","op":"notifications","enabled":false}"#,
        )
        .await
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["ok"], true);
        assert_eq!(value["status"]["state"], "none");
        assert_eq!(value["status"]["notifications_enabled"], false);
    }

    #[tokio::test]
    async fn notifications_op_without_the_enabled_field_is_an_error_body() {
        let (pool, keys) = pool_with_linked_user().await;
        let body = handle(
            &pool,
            &keys,
            "alice",
            r#"{"satonero_telegram":"v1","op":"notifications"}"#,
        )
        .await
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["ok"], false);
        assert_eq!(value["error"], "missing enabled");
    }

    #[tokio::test]
    async fn disconnect_removes_the_link_and_reports_absent_status() {
        let (pool, keys) = pool_with_linked_user().await;
        let body = handle(
            &pool,
            &keys,
            "alice",
            r#"{"satonero_telegram":"v1","op":"disconnect"}"#,
        )
        .await
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["ok"], true);
        assert_eq!(value["op"], "disconnect");
        assert_eq!(value["status"]["state"], "none");
        assert_eq!(value["status"]["linked"], false);
        assert_eq!(value["status"]["notifications_enabled"], false);
        assert!(!body.contains("test-token"));

        // A later status read is also absent; the stored bot is really gone.
        let status = handle(
            &pool,
            &keys,
            "alice",
            r#"{"satonero_telegram":"v1","op":"status"}"#,
        )
        .await
        .unwrap();
        let status: serde_json::Value = serde_json::from_str(&status).unwrap();
        assert_eq!(status["status"]["state"], "none");
        assert!(telegram::status(&pool, "alice")
            .await
            .unwrap()
            .bot_id
            .is_none());
    }
}
