//! Long-poll loop for every linked user bot.
//!
//! One poll lane per bot. Lanes are started on demand (when a user connects)
//! and resumed from the stored `update_offset` after a restart, so no update
//! is reprocessed and none is skipped. Failures back off exponentially and
//! never take the node down.

use std::collections::HashSet;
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

/// Drives one bot until its link disappears.
async fn poll_lane(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    master_pubkey: &str,
    generation: i64,
) -> Result<(), MostroError> {
    // A webhook set on the bot makes getUpdates answer 409, so clear it once
    // before the loop. This is what makes a freshly pasted token work.
    let mut backoff = Duration::from_secs(1);

    // Clear any webhook first: getUpdates answers 409 while one is set, which
    // is the usual reason a freshly pasted token appears to do nothing.
    let link = match db::get_link(pool, master_pubkey).await? {
        Some(l) if l.state != "disabled" => l,
        _ => {
            info!("telegram: link gone for {master_pubkey}, lane stopping");
            return Ok(());
        }
    };

    let token = match crypto::decrypt(node_keys, &link.bot_token_enc) {
        Ok(t) => t,
        Err(e) => {
            warn!(
                "telegram: cannot open token for bot {}: {e}; disabling lane",
                link.bot_id
            );
            return Ok(());
        }
    };

    if let Err(e) = api::delete_webhook(&token).await {
        debug!(
            "telegram: deleteWebhook for bot {} failed: {e}",
            link.bot_id
        );
    }

    // Steady state: long-poll forever, advancing the stored offset.
    loop {
        let link = match db::get_link(pool, master_pubkey).await? {
            Some(l) if l.state != "disabled" => l,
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
            Err(_) => return Ok(()),
        };

        match api::get_updates(&token, link.update_offset, api::LONG_POLL_SECONDS).await {
            Ok(updates) => {
                backoff = Duration::from_secs(1);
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
                    let _ = db::set_offset(pool, master_pubkey, next_offset).await;
                }
            }
            Err(e) => {
                // Network blips and 429s are expected; back off and retry.
                warn!("telegram: getUpdates for bot {} failed: {e}", link.bot_id);
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
        }
    }
}
