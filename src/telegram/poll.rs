//! Long-poll loop for every linked user bot.
//!
//! One poll lane per bot. Lanes are started on demand (when a user connects)
//! and resumed from the stored `update_offset` after a restart, so no update
//! is reprocessed and none is skipped. Failures back off exponentially and
//! never take the node down.

use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use mostro_core::error::MostroError;
use nostr_sdk::prelude::Keys;
use sqlx::{Pool, Sqlite};
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use super::api;
use super::crypto;
use super::db;

/// Upper bound on concurrently running per-user long-poll tasks. This keeps a
/// burst of connected bots from turning the daemon into an unbounded task and
/// outbound-connection pool; further pending links are picked up on later
/// scheduler ticks as lanes end.
const MAX_ACTIVE_LANES: usize = 128;

/// How many deleteWebhook attempts a lane makes before marking the link as
/// error. Telegram answers 409 while an old webhook is still set, so a
/// transient failure deserves a small bounded retry, not an infinite
/// getUpdates loop.
const WEBHOOK_RETRY_ATTEMPTS: usize = 5;
const WEBHOOK_RETRY_MAX: Duration = Duration::from_secs(30);

const POLL_BACKOFF_INITIAL: Duration = Duration::from_secs(1);
const POLL_BACKOFF_MAX: Duration = Duration::from_secs(60);

/// Which bots already have a lane running.
#[derive(Default)]
pub struct PollRegistry {
    active: Mutex<HashSet<String>>,
}

impl PollRegistry {
    pub fn new() -> Self {
        Self::default()
    }
}

fn is_pollable_state(state: &str) -> bool {
    state == db::STATE_PENDING || state == db::STATE_LINKED
}

/// One scheduler tick: make sure every pending/linked bot has a lane.
///
/// Called from the node's scheduler, like the other cycles. Lanes exit by
/// themselves when the link is deleted or replaced.
pub async fn run_poll_tick(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    registry: Arc<PollRegistry>,
) -> Result<usize, MostroError> {
    let links = db::polls_pending(pool).await?;
    let mut started = 0usize;

    for link in links {
        let key = link.master_pubkey.clone();
        {
            let mut active = registry.active.lock().await;
            if active.contains(&key) {
                continue;
            }
            if active.len() >= MAX_ACTIVE_LANES {
                warn!(
                    "telegram: poll lane limit {MAX_ACTIVE_LANES} reached; deferring remaining bots"
                );
                break;
            }
            active.insert(key.clone());
        }

        let pool = pool.clone();
        let keys = node_keys.clone();
        let registry = registry.clone();
        let bot_id = link.bot_id;
        let generation = link.generation;
        tokio::spawn(async move {
            info!("telegram: poll lane started for bot {bot_id} (gen {generation})");
            if let Err(e) = poll_lane(&pool, &keys, &key, generation).await {
                warn!("telegram: poll lane for bot {bot_id} ended: {e}");
            }
            registry.active.lock().await.remove(&key);
        });
        started += 1;
    }

    Ok(started)
}

/// Clear a pending webhook with a bounded retry and a clear terminal state.
///
/// Returns `Ok(true)` when Telegram accepted deleteWebhook, and `Ok(false)`
/// when the lane must stop (authentication failure or exhausted retries).
/// Every failure path marks the exact generation as `error` unless a newer
/// generation has already replaced it, so the status endpoint can explain why
/// polling stopped and the old lane cannot affect the new one.
async fn clear_webhook_with_retry<F, Fut>(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    bot_id: i64,
    generation: i64,
    token: String,
    mut delete_webhook: F,
    initial_delay: Duration,
) -> Result<bool, MostroError>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = Result<bool, api::TelegramError>>,
{
    let mut delay = initial_delay;
    for attempt in 1..=WEBHOOK_RETRY_ATTEMPTS {
        match delete_webhook(token.clone()).await {
            Ok(_) => return Ok(true),
            Err(e) if api::is_auth_error(&e) => {
                warn!(
                    "telegram: bot {bot_id} token rejected while clearing webhook: {e}; marking error"
                );
                db::mark_link_error(pool, master_pubkey, generation).await?;
                return Ok(false);
            }
            Err(e) if attempt == WEBHOOK_RETRY_ATTEMPTS => {
                warn!(
                    "telegram: deleteWebhook for bot {bot_id} failed after {WEBHOOK_RETRY_ATTEMPTS} attempts: {e}; marking error"
                );
                db::mark_link_error(pool, master_pubkey, generation).await?;
                return Ok(false);
            }
            Err(e) => {
                warn!(
                    "telegram: deleteWebhook for bot {bot_id} failed: {e}; retrying in {:?}",
                    delay
                );
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(WEBHOOK_RETRY_MAX);
            }
        }
    }
    Ok(false)
}

/// Drives one bot until its link disappears, is replaced, or fails terminally.
async fn poll_lane(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    master_pubkey: &str,
    generation: i64,
) -> Result<(), MostroError> {
    let link = match db::get_link(pool, master_pubkey).await? {
        Some(l) if is_pollable_state(&l.state) => l,
        _ => {
            info!("telegram: link gone for {master_pubkey}, lane stopping");
            return Ok(());
        }
    };
    if link.generation != generation {
        info!(
            "telegram: bot {} generation changed before start; lane stopping",
            link.bot_id
        );
        return Ok(());
    }
    let token = match crypto::decrypt(node_keys, &link.bot_token_enc) {
        Ok(t) => t,
        Err(e) => {
            warn!(
                "telegram: cannot open token for bot {}: {e}; marking error",
                link.bot_id
            );
            db::mark_link_error(pool, master_pubkey, generation).await?;
            return Ok(());
        }
    };

    if !clear_webhook_with_retry(
        pool,
        master_pubkey,
        link.bot_id,
        generation,
        token.clone(),
        |token| async move { api::delete_webhook(&token).await },
        Duration::from_secs(1),
    )
    .await?
    {
        return Ok(());
    }

    // Steady state: long-poll forever, advancing the stored offset.
    let mut backoff = POLL_BACKOFF_INITIAL;
    loop {
        let link = match db::get_link(pool, master_pubkey).await? {
            Some(l) if is_pollable_state(&l.state) => l,
            _ => {
                info!("telegram: link gone for {master_pubkey}, lane stopping");
                return Ok(());
            }
        };
        // A connect (new token, or the same token re-saved) bumps the
        // generation. This lane holds the previous bot's token and offset, so
        // it must stop instead of draining updates with credentials the user
        // has replaced.
        if link.generation != generation {
            info!(
                "telegram: bot {} replaced (gen {generation} -> {}), lane stopping",
                link.bot_id, link.generation
            );
            return Ok(());
        }
        let token = match crypto::decrypt(node_keys, &link.bot_token_enc) {
            Ok(t) => t,
            Err(e) => {
                warn!(
                    "telegram: cannot open token for bot {}: {e}; marking error",
                    link.bot_id
                );
                db::mark_link_error(pool, master_pubkey, generation).await?;
                return Ok(());
            }
        };

        match api::get_updates(&token, link.update_offset, api::LONG_POLL_SECONDS).await {
            Ok(updates) => {
                backoff = POLL_BACKOFF_INITIAL;

                // A disconnect or token replacement may have happened while
                // the long poll was open. Do not process updates fetched with
                // the old generation in that case.
                let still_current = matches!(
                    db::get_link(pool, master_pubkey).await?,
                    Some(l) if is_pollable_state(&l.state)
                        && l.generation == generation
                        && l.bot_id == link.bot_id
                );
                if !still_current {
                    info!(
                        "telegram: bot {} lane became stale during getUpdates; dropping fetched updates",
                        link.bot_id
                    );
                    return Ok(());
                }

                let mut next_offset = link.update_offset;

                for update in updates {
                    next_offset = next_offset.max(update.update_id + 1);

                    let Some(message) = update.message else {
                        continue;
                    };
                    // Private chats with the bot only; ignore groups/channels.
                    if message.chat.chat_type != "private" {
                        continue;
                    }
                    let Some(text) = message.text.as_deref() else {
                        continue;
                    };
                    // The deep link carries the pairing nonce; a bare `/start`
                    // proves nothing, so it is ignored rather than allowed to
                    // claim the bot.
                    let Some(payload) = api::parse_start(text) else {
                        continue;
                    };
                    let payload = payload.trim();
                    if !crate::telegram::pairing::looks_like_nonce(payload) {
                        // Bare `/start`, a stray payload, or someone else's
                        // command: nothing to bind.
                        continue;
                    }

                    // Only a nonce we minted and have not used yet binds. The
                    // hash, bot, generation and expiry are all checked inside
                    // this one statement, and it clears the challenge, so two
                    // racing `/start`s cannot both win.
                    let hash = crate::telegram::pairing::hash_nonce(payload);
                    match db::consume_pairing_and_bind(
                        pool,
                        &hash,
                        link.bot_id,
                        generation,
                        message.chat.id,
                        next_offset,
                    )
                    .await
                    {
                        Ok(true) => {
                            info!(
                                "telegram: bot {} paired to a chat (generation {generation})",
                                link.bot_id
                            );
                            let _ = api::send_message(
                                &token,
                                message.chat.id,
                                "Satonero is connected. You will be notified here about your trades.",
                            )
                            .await;
                        }
                        Ok(false) => {
                            // Wrong, expired, already-used or stale-generation
                            // nonce. Say nothing: answering would confirm to a
                            // prober that the bot exists and is unclaimed.
                            debug!("telegram: bot {} rejected a /start payload", link.bot_id);
                        }
                        Err(e) => warn!("telegram: pairing failed: {e}"),
                    }
                }

                if next_offset != link.update_offset {
                    let stored =
                        db::set_offset(pool, master_pubkey, link.bot_id, generation, next_offset)
                            .await?;
                    if !stored {
                        info!(
                            "telegram: bot {} offset update rejected (stale generation); lane stopping",
                            link.bot_id
                        );
                        return Ok(());
                    }
                }
            }
            Err(e) if api::is_auth_error(&e) => {
                warn!(
                    "telegram: bot {} token rejected by getUpdates: {e}; marking error",
                    link.bot_id
                );
                db::mark_link_error(pool, master_pubkey, generation).await?;
                return Ok(());
            }
            Err(e) => {
                // Network blips and 429s are expected; back off and retry.
                warn!("telegram: getUpdates for bot {} failed: {e}", link.bot_id);
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(POLL_BACKOFF_MAX);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn pool_with_link() -> Pool<Sqlite> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE telegram_link (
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
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        let expires = chrono::Utc::now().timestamp() + 600;
        db::upsert_link(&pool, "alice", "sealed", "bot111", 111, "hash", expires)
            .await
            .unwrap();
        pool
    }

    #[tokio::test]
    async fn delete_webhook_retries_transient_failures() {
        let pool = pool_with_link().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_closure = calls.clone();
        let ok = clear_webhook_with_retry(
            &pool,
            "alice",
            111,
            1,
            "sealed-token".to_string(),
            move |_token| {
                let call = calls_for_closure.fetch_add(1, Ordering::SeqCst);
                async move {
                    if call < 2 {
                        Err(api::TelegramError {
                            status: Some(500),
                            description: "temporary".into(),
                            retry_after: None,
                        })
                    } else {
                        Ok(true)
                    }
                }
            },
            Duration::from_millis(1),
        )
        .await
        .unwrap();
        assert!(ok);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        let link = db::get_link(&pool, "alice").await.unwrap().unwrap();
        assert_eq!(link.state, db::STATE_PENDING);
    }

    #[tokio::test]
    async fn delete_webhook_auth_error_marks_link_error() {
        let pool = pool_with_link().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_closure = calls.clone();
        let ok = clear_webhook_with_retry(
            &pool,
            "alice",
            111,
            1,
            "sealed-token".to_string(),
            move |_token| {
                calls_for_closure.fetch_add(1, Ordering::SeqCst);
                async move {
                    Err(api::TelegramError {
                        status: Some(401),
                        description: "Unauthorized".into(),
                        retry_after: None,
                    })
                }
            },
            Duration::from_millis(1),
        )
        .await
        .unwrap();
        assert!(!ok);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let link = db::get_link(&pool, "alice").await.unwrap().unwrap();
        assert_eq!(link.state, db::STATE_ERROR);
        assert!(db::polls_pending(&pool).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn revoked_token_is_recognized_and_stops_polling() {
        let pool = pool_with_link().await;
        let error = api::TelegramError {
            status: Some(401),
            description: "Unauthorized".into(),
            retry_after: None,
        };
        assert!(api::is_auth_error(&error));
        assert!(db::mark_link_error(&pool, "alice", 1).await.unwrap());
        let link = db::get_link(&pool, "alice").await.unwrap().unwrap();
        assert_eq!(link.state, db::STATE_ERROR);
        assert!(db::polls_pending(&pool).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn delete_webhook_exhausts_retries_and_marks_error() {
        let pool = pool_with_link().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_closure = calls.clone();
        let ok = clear_webhook_with_retry(
            &pool,
            "alice",
            111,
            1,
            "sealed-token".to_string(),
            move |_token| {
                calls_for_closure.fetch_add(1, Ordering::SeqCst);
                async move {
                    Err(api::TelegramError {
                        status: Some(409),
                        description: "Conflict".into(),
                        retry_after: None,
                    })
                }
            },
            Duration::from_millis(1),
        )
        .await
        .unwrap();
        assert!(!ok);
        assert_eq!(calls.load(Ordering::SeqCst), WEBHOOK_RETRY_ATTEMPTS);
        let link = db::get_link(&pool, "alice").await.unwrap().unwrap();
        assert_eq!(link.state, db::STATE_ERROR);
    }
}
