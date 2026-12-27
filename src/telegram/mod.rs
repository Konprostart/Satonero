//! Per-user Telegram bots.
//!
//! Each user connects their own bot (token from @BotFather). The node
//! validates it with `getMe`, stores it sealed with NIP-44, long-polls it with
//! `getUpdates`, binds `/start`'s chat id to the user's master public key, and
//! pushes trade notifications. Nothing here touches the trading path: every
//! entry point is best-effort and errors are logged, never propagated.

pub mod actions;
pub mod api;
pub mod attempt;
pub mod crypto;
pub mod db;
pub mod notify;
pub mod outbox;
pub mod pairing;
pub mod poll;

pub use actions::{handle as handle_dm, is_telegram_dm};
pub use db::TelegramLink;
pub use notify::TradeEvent;
pub use poll::PollRegistry;

use mostro_core::error::MostroError::{self, *};
use mostro_core::error::ServiceError;
use nostr_sdk::prelude::Keys;
use sqlx::{Pool, Sqlite};

/// Public view of a user's link. Never carries the token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkStatus {
    pub state: String,
    pub bot_username: Option<String>,
    pub bot_id: Option<i64>,
    pub linked: bool,
    /// Deep link carrying the pairing nonce. Present only in the reply to the
    /// `connect` that minted it — the app puts it behind "Open my Telegram
    /// bot", and it is never stored or returned again.
    pub start_link: Option<String>,
    /// The user's own notification switch. Reported so the app can show the
    /// real daemon state instead of a local-only preference.
    pub notifications_enabled: bool,
}

impl LinkStatus {
    pub fn absent() -> Self {
        Self {
            state: "none".to_string(),
            bot_username: None,
            bot_id: None,
            linked: false,
            start_link: None,
            notifications_enabled: false,
        }
    }

    /// Serialised for the app. By construction there is no token field.
    pub fn to_payload(&self) -> String {
        format!(
            "{{\"state\":\"{}\",\"bot_username\":{},\"bot_id\":{},\"linked\":{},\"start_link\":{},\"notifications_enabled\":{}}}",
            self.state,
            match &self.bot_username {
                Some(u) => format!("\"{u}\""),
                None => "null".to_string(),
            },
            match self.bot_id {
                Some(id) => id.to_string(),
                None => "null".to_string(),
            },
            self.linked,
            match &self.start_link {
                Some(l) => format!("\"{l}\""),
                None => "null".to_string(),
            },
            self.notifications_enabled
        )
    }
}

/// True when a serialized DM payload may carry a Telegram control secret
/// (a bot token or the single-use pairing nonce) and must be redacted from
/// logs.
pub fn must_redact_for_log(payload: &str) -> bool {
    payload.contains("satonero_telegram") || payload.contains("start_link")
}

/// Validates a token, stores it sealed, and reports the bot identity.
pub async fn connect(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    master_pubkey: &str,
    token: &str,
) -> Result<LinkStatus, MostroError> {
    connect_guarded(pool, node_keys, master_pubkey, token, None).await
}

/// [`connect`] with the attempt guard: marks the side-effect boundary right
/// before the link row is written.
pub async fn connect_guarded(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    master_pubkey: &str,
    token: &str,
    guard: Option<&mut crate::telegram::attempt::AttemptGuard>,
) -> Result<LinkStatus, MostroError> {
    if !crypto::looks_like_token(token) {
        return Err(MostroCantDo(
            mostro_core::error::CantDoReason::InvalidParameters,
        ));
    }

    // Prove the token is live before storing anything. A rejected token is
    // the user's mistake (CantDo → the app says "Invalid bot token"); a
    // transport failure means the node could not reach Telegram and must not
    // be reported as a bad token.
    let me = api::get_me(token).await.map_err(|e| {
        if api::is_auth_error(&e) || e.status == Some(400) {
            MostroCantDo(mostro_core::error::CantDoReason::InvalidParameters)
        } else {
            MostroInternalErr(ServiceError::IOError(format!("telegram getMe: {e}")))
        }
    })?;
    if !me.is_bot {
        return Err(MostroCantDo(
            mostro_core::error::CantDoReason::InvalidParameters,
        ));
    }

    let sealed = crypto::encrypt(node_keys, token)?;

    // Mint the pairing challenge. Only its hash is stored; the plaintext goes
    // into the deep link returned below and nowhere else.
    let challenge = pairing::mint();
    let expires = pairing::expires_at(chrono::Utc::now().timestamp());
    let username = me.username.as_deref().unwrap_or(&me.first_name).to_string();

    // Side effect begins here: the upsert bumps `generation` and replaces the
    // pairing challenge, invalidating any deep link already handed out. An
    // interruption from this point on is `OutcomeUnknown`, not a retryable
    // failure.
    if let Some(g) = guard {
        g.begin_effect();
    }

    db::upsert_link(
        pool,
        master_pubkey,
        &sealed,
        &username,
        me.id,
        &challenge.hash,
        expires,
    )
    .await?;

    // Report the persisted row rather than assuming a fresh link. Re-saving
    // the same bot keeps its existing chat binding and the user's explicit
    // notifications toggle, while a different bot starts pending and on.
    let row = db::get_link(pool, master_pubkey).await?.ok_or_else(|| {
        MostroInternalErr(ServiceError::DbAccessError(
            "telegram link missing after upsert".into(),
        ))
    })?;
    let linked = row.chat_id.is_some() && row.state == db::STATE_LINKED;

    // `t.me/<bot>?start=<nonce>`: the user opening this in Telegram makes
    // their `/start` carry the nonce, which is what proves they are the one
    // who holds the token. Once the chat is already linked no new pairing
    // link is needed.
    let start_link = if linked {
        None
    } else {
        Some(format!(
            "https://t.me/{}?start={}",
            username.trim_start_matches('@'),
            challenge.nonce
        ))
    };

    Ok(LinkStatus {
        state: row.state,
        bot_username: Some(row.bot_username),
        bot_id: Some(row.bot_id),
        linked,
        start_link,
        notifications_enabled: row.notifications_enabled,
    })
}

/// Reads a user's current link state (without the token).
pub async fn status(pool: &Pool<Sqlite>, master_pubkey: &str) -> Result<LinkStatus, MostroError> {
    match db::get_link(pool, master_pubkey).await? {
        None => Ok(LinkStatus::absent()),
        Some(l) => Ok(LinkStatus {
            state: l.state.clone(),
            bot_username: Some(l.bot_username),
            bot_id: Some(l.bot_id),
            linked: l.chat_id.is_some() && l.state == "linked",
            // A fresh challenge is only ever handed out by `connect`; a status
            // read must not resurrect one.
            start_link: None,
            notifications_enabled: l.notifications_enabled,
        }),
    }
}

/// Turns trade notifications on or off for a user's linked bot.
///
/// This only flips the preference: the token, bot identity and bound chat_id
/// are left untouched, so re-enabling needs no new `/start` pairing. A user
/// with no bot connected gets the unchanged absent status back.
pub async fn set_notifications(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    enabled: bool,
) -> Result<LinkStatus, MostroError> {
    set_notifications_guarded(pool, master_pubkey, enabled, None).await
}

/// [`set_notifications`] with the attempt guard: marks the side-effect
/// boundary right before the preference is written.
pub async fn set_notifications_guarded(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    enabled: bool,
    guard: Option<&mut crate::telegram::attempt::AttemptGuard>,
) -> Result<LinkStatus, MostroError> {
    if let Some(g) = guard {
        g.begin_effect();
    }
    let updated = db::set_notifications_enabled(pool, master_pubkey, enabled).await?;
    if !updated {
        return Ok(LinkStatus::absent());
    }
    status(pool, master_pubkey).await
}

/// Removes the link and stops its poll lane.
pub async fn disconnect(pool: &Pool<Sqlite>, master_pubkey: &str) -> Result<bool, MostroError> {
    disconnect_guarded(pool, master_pubkey, None).await
}

/// [`disconnect`] with the attempt guard: marks the side-effect boundary right
/// before the link row is deleted.
pub async fn disconnect_guarded(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    guard: Option<&mut crate::telegram::attempt::AttemptGuard>,
) -> Result<bool, MostroError> {
    if let Some(g) = guard {
        g.begin_effect();
    }
    db::delete_link(pool, master_pubkey).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telegram_control_payloads_are_redacted() {
        assert!(must_redact_for_log(
            r#"{"satonero_telegram":"v1","op":"status"}"#
        ));
        assert!(must_redact_for_log(
            r#"{"start_link":"https://t.me/bot?start=nonce"}"#
        ));
        assert!(!must_redact_for_log(r#"{"hello":"world"}"#));
    }
}
