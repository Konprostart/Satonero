//! Persistence for the Telegram integration.
//!
//! Everything here is additive: two new tables, no change to `orders` or any
//! trading column.

use mostro_core::error::MostroError::{self, *};
use mostro_core::error::ServiceError;
use sqlx::{Pool, Sqlite};

/// One user's linked bot.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct TelegramLink {
    pub master_pubkey: String,
    pub bot_token_enc: String,
    pub bot_username: String,
    pub bot_id: i64,
    pub chat_id: Option<i64>,
    pub update_offset: i64,
    pub state: String,
    pub linked_at: Option<i64>,
    /// Bumped on every connect; a poll lane stops when this changes.
    pub generation: i64,
}

fn db_err<E: std::fmt::Display>(e: E) -> MostroError {
    MostroInternalErr(ServiceError::DbAccessError(e.to_string()))
}

/// Inserts or replaces a user's bot. Replacing keeps a previously known
/// `chat_id` only when the bot id is unchanged — a new bot needs a new
/// `/start`.
pub async fn upsert_link(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    token_enc: &str,
    bot_username: &str,
    bot_id: i64,
) -> Result<(), MostroError> {
    let now = chrono::Utc::now().timestamp();
    sqlx::query(
        "INSERT INTO telegram_link
            (master_pubkey, bot_token_enc, bot_username, bot_id, chat_id,
             update_offset, state, linked_at, created_at, generation)
         VALUES (?1, ?2, ?3, ?4, NULL, 0, 'pending', NULL, ?5, 1)
         ON CONFLICT(master_pubkey) DO UPDATE SET
            generation    = telegram_link.generation + 1,
            bot_token_enc = excluded.bot_token_enc,
            bot_username  = excluded.bot_username,
            bot_id        = excluded.bot_id,
            chat_id       = CASE
                              WHEN telegram_link.bot_id = excluded.bot_id
                              THEN telegram_link.chat_id
                              ELSE NULL END,
            state         = CASE
                              WHEN telegram_link.bot_id = excluded.bot_id
                                   AND telegram_link.chat_id IS NOT NULL
                              THEN 'linked'
                              ELSE 'pending' END,
            linked_at     = CASE
                              WHEN telegram_link.bot_id = excluded.bot_id
                              THEN telegram_link.linked_at
                              ELSE NULL END,
            update_offset = CASE
                              WHEN telegram_link.bot_id = excluded.bot_id
                              THEN telegram_link.update_offset
                              ELSE 0 END",
    )
    .bind(master_pubkey)
    .bind(token_enc)
    .bind(bot_username)
    .bind(bot_id)
    .bind(now)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(())
}

/// Fetches one user's link.
pub async fn get_link(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
) -> Result<Option<TelegramLink>, MostroError> {
    sqlx::query_as::<_, TelegramLink>(
        "SELECT master_pubkey, bot_token_enc, bot_username, bot_id, chat_id,
                update_offset, state, linked_at, generation
         FROM telegram_link WHERE master_pubkey = ?1",
    )
    .bind(master_pubkey)
    .fetch_optional(pool)
    .await
    .map_err(db_err)
}

/// Every link that still needs polling: pending (no `/start` yet) or linked
/// (so the offset keeps advancing). Disabled rows are skipped.
pub async fn polls_pending(pool: &Pool<Sqlite>) -> Result<Vec<TelegramLink>, MostroError> {
    sqlx::query_as::<_, TelegramLink>(
        "SELECT master_pubkey, bot_token_enc, bot_username, bot_id, chat_id,
                update_offset, state, linked_at, generation
         FROM telegram_link WHERE state IN ('pending', 'linked')",
    )
    .fetch_all(pool)
    .await
    .map_err(db_err)
}

/// Binds `/start`'s `chat_id` to the user and records the consumed offset.
pub async fn bind_chat(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    chat_id: i64,
    update_offset: i64,
) -> Result<bool, MostroError> {
    let now = chrono::Utc::now().timestamp();
    let res = sqlx::query(
        "UPDATE telegram_link
         SET chat_id = ?2, state = 'linked', linked_at = ?3, update_offset = ?4
         WHERE master_pubkey = ?1",
    )
    .bind(master_pubkey)
    .bind(chat_id)
    .bind(now)
    .bind(update_offset)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() > 0)
}

/// Advances the poll offset without changing the link state.
pub async fn set_offset(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    update_offset: i64,
) -> Result<(), MostroError> {
    sqlx::query("UPDATE telegram_link SET update_offset = ?2 WHERE master_pubkey = ?1")
        .bind(master_pubkey)
        .bind(update_offset)
        .execute(pool)
        .await
        .map_err(db_err)?;
    Ok(())
}

/// Removes a user's bot entirely.
pub async fn delete_link(pool: &Pool<Sqlite>, master_pubkey: &str) -> Result<bool, MostroError> {
    let res = sqlx::query("DELETE FROM telegram_link WHERE master_pubkey = ?1")
        .bind(master_pubkey)
        .execute(pool)
        .await
        .map_err(db_err)?;
    Ok(res.rows_affected() > 0)
}

/// Claims the right to send one notification for `(order_id, event)`.
///
/// Returns `true` for the first caller only; a duplicate or retried trade
/// event gets `false` and must not send a second message.
pub async fn claim_notification(
    pool: &Pool<Sqlite>,
    order_id: &str,
    event: &str,
    chat_id: i64,
) -> Result<bool, MostroError> {
    let now = chrono::Utc::now().timestamp();
    let res = sqlx::query(
        "INSERT OR IGNORE INTO telegram_notification
            (order_id, event, chat_id, sent_at)
         VALUES (?1, ?2, ?3, ?4)",
    )
    .bind(order_id)
    .bind(event)
    .bind(chat_id)
    .bind(now)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() > 0)
}

/// Releases a claim that failed to send, so a retry can deliver it.
pub async fn release_notification(
    pool: &Pool<Sqlite>,
    order_id: &str,
    event: &str,
) -> Result<(), MostroError> {
    sqlx::query("DELETE FROM telegram_notification WHERE order_id = ?1 AND event = ?2")
        .bind(order_id)
        .bind(event)
        .execute(pool)
        .await
        .map_err(db_err)?;
    Ok(())
}

/// The identity (`master_*_pubkey`) a user trades under for `order_id`.
///
/// Uses the same columns the rest of the node already treats as the user
/// identity, so no trading code changes.
pub async fn identity_for_order(
    pool: &Pool<Sqlite>,
    order_id: &str,
) -> Result<Vec<String>, MostroError> {
    #[derive(sqlx::FromRow)]
    struct Row {
        master_buyer_pubkey: Option<String>,
        master_seller_pubkey: Option<String>,
        buyer_pubkey: Option<String>,
        seller_pubkey: Option<String>,
    }

    let row: Option<Row> = sqlx::query_as(
        "SELECT master_buyer_pubkey, master_seller_pubkey,
                buyer_pubkey, seller_pubkey
         FROM orders WHERE id = ?1",
    )
    .bind(order_id)
    .fetch_optional(pool)
    .await
    .map_err(db_err)?;

    let Some(row) = row else {
        return Ok(vec![]);
    };
    // Prefer the master identity (stable across sessions), fall back to the
    // session key when the node only knows that.
    Ok([
        row.master_buyer_pubkey.or(row.buyer_pubkey),
        row.master_seller_pubkey.or(row.seller_pubkey),
    ]
    .into_iter()
    .flatten()
    .collect())
}
