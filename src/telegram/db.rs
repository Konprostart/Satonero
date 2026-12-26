//! Persistence for the Telegram integration.
//!
//! Everything here is additive: two new tables, no change to `orders` or any
//! trading column.

use mostro_core::error::MostroError::{self, *};
use mostro_core::error::ServiceError;
use sqlx::{Pool, Sqlite};

/// Pollable link states. An `error` row is kept for the user to see, but it no
/// longer gets a poll lane or a new attempt with a token Telegram rejected.
pub const STATE_PENDING: &str = "pending";
pub const STATE_LINKED: &str = "linked";
pub const STATE_ERROR: &str = "error";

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
    /// SHA-256 of the live `/start` nonce, or NULL when there is none.
    pub pairing_hash: Option<String>,
    /// Absolute expiry for `pairing_hash`, in unix seconds.
    pub pairing_expires: Option<i64>,
    /// The user's own switch for push notifications. Independent of the link
    /// state: 0 keeps the token and chat_id but stops delivery.
    pub notifications_enabled: bool,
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
    pairing_hash: &str,
    pairing_expires: i64,
) -> Result<(), MostroError> {
    let now = chrono::Utc::now().timestamp();
    sqlx::query(
        "INSERT INTO telegram_link
            (master_pubkey, bot_token_enc, bot_username, bot_id, chat_id,
             update_offset, state, linked_at, created_at, generation,
             pairing_hash, pairing_expires)
         VALUES (?1, ?2, ?3, ?4, NULL, 0, 'pending', NULL, ?5, 1, ?6, ?7)
         ON CONFLICT(master_pubkey) DO UPDATE SET
            generation    = telegram_link.generation + 1,
            -- A new connect always mints a new challenge; the previous one
            -- stops being valid the moment this row is written.
            pairing_hash    = excluded.pairing_hash,
            pairing_expires = excluded.pairing_expires,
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
                              ELSE 0 END,
            -- A different bot is a fresh connection and starts with
            -- notifications on; re-saving the same bot keeps the user's
            -- explicit toggle preference.
            notifications_enabled = CASE
                              WHEN telegram_link.bot_id = excluded.bot_id
                              THEN telegram_link.notifications_enabled
                              ELSE 1 END",
    )
    .bind(master_pubkey)
    .bind(token_enc)
    .bind(bot_username)
    .bind(bot_id)
    .bind(now)
    .bind(pairing_hash)
    .bind(pairing_expires)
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
                update_offset, state, linked_at, generation,
                pairing_hash, pairing_expires, notifications_enabled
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
                update_offset, state, linked_at, generation,
                pairing_hash, pairing_expires, notifications_enabled
         FROM telegram_link WHERE state IN ('pending', 'linked')",
    )
    .fetch_all(pool)
    .await
    .map_err(db_err)
}

/// Consumes a pairing challenge and binds the chat it proves.
///
/// This is the only path that may set a `chat_id`, and it succeeds only when
/// every condition holds in one statement:
///
/// - the stored `pairing_hash` equals the hash of the nonce the user sent,
/// - that challenge has not expired,
/// - the row still belongs to `bot_id`, so a nonce minted for one bot cannot
///   pair another,
/// - the row is at the `generation` the caller observed, so a token swap or a
///   newer `connect` invalidates every outstanding challenge.
///
/// The challenge is cleared in the same UPDATE, so a nonce is consumed exactly
/// once: a replay, or a second `/start` racing the first, matches zero rows.
/// Returns `true` only for the single caller that won.
pub async fn consume_pairing_and_bind(
    pool: &Pool<Sqlite>,
    pairing_hash: &str,
    bot_id: i64,
    generation: i64,
    chat_id: i64,
    update_offset: i64,
) -> Result<bool, MostroError> {
    let now = chrono::Utc::now().timestamp();
    let res = sqlx::query(
        "UPDATE telegram_link
         SET chat_id = ?5,
             state = 'linked',
             linked_at = ?6,
             update_offset = ?7,
             pairing_hash = NULL,
             pairing_expires = NULL
         WHERE pairing_hash = ?1
           AND bot_id = ?2
           AND generation = ?3
           AND pairing_expires IS NOT NULL
           AND pairing_expires > ?4",
    )
    .bind(pairing_hash)
    .bind(bot_id)
    .bind(generation)
    .bind(now)
    .bind(chat_id)
    .bind(now)
    .bind(update_offset)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() == 1)
}

/// Advances the poll offset only for the exact bot generation that fetched
/// the updates. A lane replaced by a newer token must not overwrite the new
/// lane's offset. Returns `false` when the row is gone, disabled/error, or
/// belongs to another generation.
pub async fn set_offset(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    bot_id: i64,
    generation: i64,
    update_offset: i64,
) -> Result<bool, MostroError> {
    let res = sqlx::query(
        "UPDATE telegram_link
         SET update_offset = ?4
         WHERE master_pubkey = ?1
           AND bot_id = ?2
           AND generation = ?3
           AND state IN ('pending', 'linked')",
    )
    .bind(master_pubkey)
    .bind(bot_id)
    .bind(generation)
    .bind(update_offset)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() == 1)
}

/// Marks the current generation's link as failed after Telegram rejects its
/// token (401/403) or polling cannot be established. The row is retained for
/// status/diagnostics, its one-time challenge is cleared, and `polls_pending`
/// stops selecting it.
pub async fn mark_link_error(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    generation: i64,
) -> Result<bool, MostroError> {
    let res = sqlx::query(
        "UPDATE telegram_link
         SET state = 'error',
             pairing_hash = NULL,
             pairing_expires = NULL
         WHERE master_pubkey = ?1
           AND generation = ?2",
    )
    .bind(master_pubkey)
    .bind(generation)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() == 1)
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

/// Turns the user's trade notifications on or off without touching the token,
/// the bot identity or the bound `chat_id`.
///
/// Returns `true` when a link row was updated, `false` when the user has no
/// bot connected (there is nothing to toggle yet).
pub async fn set_notifications_enabled(
    pool: &Pool<Sqlite>,
    master_pubkey: &str,
    enabled: bool,
) -> Result<bool, MostroError> {
    let res = sqlx::query(
        "UPDATE telegram_link SET notifications_enabled = ?2
         WHERE master_pubkey = ?1",
    )
    .bind(master_pubkey)
    .bind(enabled)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() == 1)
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

/// Releases a claim that failed to send, so a retry can deliver it. The
/// claim is per recipient: releasing one participant's failed send must not
/// erase the other participant's successful claim for the same trade event.
pub async fn release_notification(
    pool: &Pool<Sqlite>,
    order_id: &str,
    event: &str,
    chat_id: i64,
) -> Result<(), MostroError> {
    sqlx::query(
        "DELETE FROM telegram_notification
         WHERE order_id = ?1 AND event = ?2 AND chat_id = ?3",
    )
    .bind(order_id)
    .bind(event)
    .bind(chat_id)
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
         FROM orders WHERE id = ?1 OR id = ?2",
    )
    .bind(order_id)
    // Production SQLite rows store `orders.id` as SQLx's 16-byte UUID BLOB
    // (`Uuid::as_bytes()`), while older/test fixtures use a TEXT UUID. Match
    // both: the TEXT bind keeps legacy rows working, and the Uuid bind
    // reproduces the exact BLOB encoding used by the rest of the daemon.
    .bind(uuid::Uuid::parse_str(order_id).ok())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telegram::pairing;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::time::Duration;

    /// Same shape as the two migrations, in one in-memory database, so the
    /// pairing rules are tested without touching the node's own schema.
    async fn setup() -> Pool<Sqlite> {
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
        pool
    }

    /// Connect: mint a challenge for `user`'s bot and store only its hash.
    async fn connect(pool: &Pool<Sqlite>, user: &str, bot_id: i64) -> pairing::Challenge {
        let challenge = pairing::mint();
        let exp = pairing::expires_at(chrono::Utc::now().timestamp());
        upsert_link(
            pool,
            user,
            "sealed",
            &format!("bot{bot_id}"),
            bot_id,
            &challenge.hash,
            exp,
        )
        .await
        .unwrap();
        challenge
    }

    async fn generation_of(pool: &Pool<Sqlite>, user: &str) -> i64 {
        get_link(pool, user).await.unwrap().unwrap().generation
    }

    async fn chat_of(pool: &Pool<Sqlite>, user: &str) -> Option<i64> {
        get_link(pool, user).await.unwrap().unwrap().chat_id
    }

    /// Attempts a `/start` the way the poll lane does. A missing row means
    /// there is nothing to bind, so the attempt simply loses.
    async fn try_bind(pool: &Pool<Sqlite>, user: &str, nonce: &str, chat: i64) -> bool {
        let Some(link) = get_link(pool, user).await.unwrap() else {
            return false;
        };
        consume_pairing_and_bind(
            pool,
            &pairing::hash_nonce(nonce),
            link.bot_id,
            link.generation,
            chat,
            1,
        )
        .await
        .unwrap()
    }

    /// 1. The nonce we handed to the app pairs the chat that sent it.
    #[tokio::test]
    async fn a_valid_nonce_binds_the_originating_chat() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;

        assert!(try_bind(&pool, "alice", &c.nonce, 5555).await);
        assert_eq!(chat_of(&pool, "alice").await, Some(5555));
        assert_eq!(
            get_link(&pool, "alice").await.unwrap().unwrap().state,
            "linked"
        );
    }

    /// 2. A bare `/start` has no payload, so it never reaches the binder; the
    ///    poll loop demands a nonce shape. Nothing binds.
    #[tokio::test]
    async fn a_bare_start_cannot_bind() {
        let pool = setup().await;
        connect(&pool, "alice", 111).await;

        // `parse_start("/start")` yields an empty payload.
        assert!(!pairing::looks_like_nonce(""));
        // Even if a caller forced it through, the empty payload hashes to a
        // value no challenge matches.
        assert!(!try_bind(&pool, "alice", "", 5555).await);
        assert_eq!(chat_of(&pool, "alice").await, None);
    }

    /// 3. A wrong nonce never binds.
    #[tokio::test]
    async fn a_wrong_nonce_cannot_bind() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;
        let other = pairing::mint();

        assert_ne!(other.nonce, c.nonce);
        assert!(!try_bind(&pool, "alice", &other.nonce, 5555).await);
        assert_eq!(chat_of(&pool, "alice").await, None);
    }

    /// 4. An expired challenge never binds.
    #[tokio::test]
    async fn an_expired_nonce_cannot_bind() {
        let pool = setup().await;
        let c = pairing::mint();
        // Store it already expired.
        let past = chrono::Utc::now().timestamp() - 1;
        upsert_link(&pool, "alice", "sealed", "bot111", 111, &c.hash, past)
            .await
            .unwrap();

        assert!(!try_bind(&pool, "alice", &c.nonce, 5555).await);
        assert_eq!(chat_of(&pool, "alice").await, None);
    }

    /// 5. A used nonce cannot move the chat to a second Telegram account.
    #[tokio::test]
    async fn a_replayed_nonce_cannot_change_the_chat() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;

        assert!(try_bind(&pool, "alice", &c.nonce, 5555).await);
        // The same nonce a second time, from a different chat.
        assert!(!try_bind(&pool, "alice", &c.nonce, 6666).await);
        assert_eq!(chat_of(&pool, "alice").await, Some(5555));
    }

    /// 5b. A connected link cannot be hijacked by a later bare payload either.
    #[tokio::test]
    async fn an_already_linked_row_ignores_any_further_start() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;
        assert!(try_bind(&pool, "alice", &c.nonce, 5555).await);

        // No challenge is stored any more, so every further attempt loses.
        let link = get_link(&pool, "alice").await.unwrap().unwrap();
        assert!(link.pairing_hash.is_none());
        assert!(!try_bind(&pool, "alice", "anythingAtAll", 6666).await);
        assert_eq!(chat_of(&pool, "alice").await, Some(5555));
    }

    /// 6. A second Connect invalidates the first Connect's nonce.
    #[tokio::test]
    async fn a_new_connect_invalidates_the_old_nonce() {
        let pool = setup().await;
        let first = connect(&pool, "alice", 111).await;
        let second = connect(&pool, "alice", 111).await;

        assert!(!try_bind(&pool, "alice", &first.nonce, 5555).await);
        assert_eq!(chat_of(&pool, "alice").await, None);
        // The newest one still works.
        assert!(try_bind(&pool, "alice", &second.nonce, 5555).await);
    }

    /// 7. Replacing the token (new bot) invalidates the outstanding nonce.
    #[tokio::test]
    async fn replacing_the_token_invalidates_the_old_nonce() {
        let pool = setup().await;
        let old = connect(&pool, "alice", 111).await;
        // A different bot: same user, new token.
        connect(&pool, "alice", 999).await;

        assert!(!try_bind(&pool, "alice", &old.nonce, 5555).await);
        assert_eq!(chat_of(&pool, "alice").await, None);
    }

    /// 8. Disconnect removes the row, so no nonce can bind it.
    #[tokio::test]
    async fn disconnect_invalidates_the_nonce() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;
        assert!(delete_link(&pool, "alice").await.unwrap());

        assert!(!try_bind(&pool, "alice", &c.nonce, 5555).await);
        assert!(get_link(&pool, "alice").await.unwrap().is_none());
    }

    /// 9. A challenge minted in an older generation cannot bind after a
    ///    Connect bumped it.
    #[tokio::test]
    async fn an_old_generation_nonce_cannot_bind() {
        let pool = setup().await;
        let c = pairing::mint();
        let exp = pairing::expires_at(chrono::Utc::now().timestamp());
        upsert_link(&pool, "alice", "sealed", "bot111", 111, &c.hash, exp)
            .await
            .unwrap();

        let stale_generation = generation_of(&pool, "alice").await;
        // A newer connect bumps the row's generation but keeps this hash only
        // if it were the same challenge; simulate the race by binding with the
        // generation observed BEFORE the bump.
        let newer = connect(&pool, "alice", 111).await;
        assert_ne!(generation_of(&pool, "alice").await, stale_generation);

        let link = get_link(&pool, "alice").await.unwrap().unwrap();
        let bound = consume_pairing_and_bind(
            &pool,
            &newer.hash,
            link.bot_id,
            stale_generation, // the generation the old lane captured
            5555,
            1,
        )
        .await
        .unwrap();
        assert!(!bound, "a stale generation must not pair");
        assert_eq!(chat_of(&pool, "alice").await, None);
    }

    /// 10. Two simultaneous `/start`s with the same nonce: exactly one wins.
    #[tokio::test]
    async fn two_racing_starts_cannot_both_consume_the_nonce() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;

        let a = try_bind(&pool, "alice", &c.nonce, 5555).await;
        let b = try_bind(&pool, "alice", &c.nonce, 6666).await;

        assert!(a ^ b, "exactly one attempt may win");
        let chat = chat_of(&pool, "alice").await;
        assert!(chat == Some(5555) || chat == Some(6666));
        assert_eq!(
            get_link(&pool, "alice")
                .await
                .unwrap()
                .unwrap()
                .pairing_hash,
            None,
            "the challenge is consumed"
        );
    }

    /// 11. One user's nonce cannot pair another user's row.
    #[tokio::test]
    async fn one_user_cannot_bind_another_users_chat() {
        let pool = setup().await;
        connect(&pool, "alice", 111).await;
        let bob = connect(&pool, "bob", 222).await;

        // Alice's row has no challenge, so Bob's nonce must not touch it.
        assert!(!try_bind(&pool, "alice", &bob.nonce, 5555).await);
        assert_eq!(chat_of(&pool, "alice").await, None);
        // And Bob's own row still pairs correctly.
        assert!(try_bind(&pool, "bob", &bob.nonce, 6666).await);
        assert_eq!(chat_of(&pool, "bob").await, Some(6666));
    }

    /// 12. The stored value is a hash, and the status payload never carries a
    ///     nonce or a token.
    #[tokio::test]
    async fn storage_and_status_never_expose_the_nonce() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;

        let stored = get_link(&pool, "alice").await.unwrap().unwrap();
        let stored_hash = stored.pairing_hash.unwrap();
        assert_ne!(stored_hash, c.nonce, "the plaintext nonce is never stored");
        assert_eq!(stored_hash, pairing::hash_nonce(&c.nonce));

        let status = crate::telegram::LinkStatus {
            state: "pending".into(),
            bot_username: Some("bot111".into()),
            bot_id: Some(111),
            linked: false,
            start_link: None,
            notifications_enabled: true,
        };
        let payload = status.to_payload();
        assert!(!payload.contains(&c.nonce));
        assert!(!payload.contains("token"));
        assert!(!payload.contains("sealed"));
    }

    #[tokio::test]
    async fn stale_generation_cannot_update_the_offset() {
        let pool = setup().await;
        let _ = connect(&pool, "alice", 111).await;
        let old_generation = generation_of(&pool, "alice").await;
        assert!(set_offset(&pool, "alice", 111, old_generation, 7)
            .await
            .unwrap());

        // A reconnect bumps generation and replaces the bot.
        let _ = connect(&pool, "alice", 111).await;
        let new_generation = generation_of(&pool, "alice").await;
        assert_ne!(old_generation, new_generation);

        // The old lane still holds old_generation and must not write.
        assert!(!set_offset(&pool, "alice", 111, old_generation, 99)
            .await
            .unwrap());
        assert_eq!(
            get_link(&pool, "alice")
                .await
                .unwrap()
                .unwrap()
                .update_offset,
            7
        );

        // The current generation may advance it.
        assert!(set_offset(&pool, "alice", 111, new_generation, 99)
            .await
            .unwrap());
        assert_eq!(
            get_link(&pool, "alice")
                .await
                .unwrap()
                .unwrap()
                .update_offset,
            99
        );
    }

    #[tokio::test]
    async fn marking_error_stops_polling() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;
        let generation = generation_of(&pool, "alice").await;

        assert!(mark_link_error(&pool, "alice", generation).await.unwrap());
        let link = get_link(&pool, "alice").await.unwrap().unwrap();
        assert_eq!(link.state, STATE_ERROR);
        assert!(link.pairing_hash.is_none());
        assert!(link.pairing_expires.is_none());
        assert!(polls_pending(&pool).await.unwrap().is_empty());
        assert!(!try_bind(&pool, "alice", &c.nonce, 5555).await);
    }

    #[tokio::test]
    async fn two_concurrent_starts_on_file_db_have_one_winner() {
        let path = std::env::temp_dir().join(format!(
            "mostro-telegram-racing-{}-{}.db",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let options = SqliteConnectOptions::new()
            .filename(&path)
            .create_if_missing(true)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(options)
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
        let c = connect(&pool, "alice", 111).await;
        let hash = c.hash.clone();
        let (first, second) = tokio::join!(
            consume_pairing_and_bind(&pool, &hash, 111, 1, 5555, 1),
            consume_pairing_and_bind(&pool, &hash, 111, 1, 6666, 1),
        );
        let first = first.unwrap();
        let second = second.unwrap();
        assert!(first ^ second, "exactly one concurrent /start may win");
        let chat = chat_of(&pool, "alice").await.unwrap();
        assert!(chat == 5555 || chat == 6666);
        assert!(get_link(&pool, "alice")
            .await
            .unwrap()
            .unwrap()
            .pairing_hash
            .is_none());
        pool.close().await;
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn disconnect_removes_the_poll_row() {
        let pool = setup().await;
        let _ = connect(&pool, "alice", 111).await;
        let generation = generation_of(&pool, "alice").await;

        assert!(delete_link(&pool, "alice").await.unwrap());
        assert!(get_link(&pool, "alice").await.unwrap().is_none());
        assert!(polls_pending(&pool).await.unwrap().is_empty());
        assert!(!set_offset(&pool, "alice", 111, generation, 42)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn notifications_toggle_persists_without_touching_the_link() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;
        assert!(try_bind(&pool, "alice", &c.nonce, 5555).await);

        let before = get_link(&pool, "alice").await.unwrap().unwrap();
        assert!(before.notifications_enabled, "fresh connect starts on");
        assert_eq!(before.chat_id, Some(5555));

        // Off: the link, token, bot and chat_id stay exactly as they were.
        assert!(set_notifications_enabled(&pool, "alice", false)
            .await
            .unwrap());
        let off = get_link(&pool, "alice").await.unwrap().unwrap();
        assert!(!off.notifications_enabled);
        assert_eq!(off.state, before.state);
        assert_eq!(off.bot_id, before.bot_id);
        assert_eq!(off.bot_username, before.bot_username);
        assert_eq!(off.bot_token_enc, before.bot_token_enc);
        assert_eq!(off.chat_id, Some(5555));
        assert_eq!(off.linked_at, before.linked_at);
        assert_eq!(off.generation, before.generation);

        // On again: no new /start, no new connect, same pairing stays valid.
        assert!(set_notifications_enabled(&pool, "alice", true)
            .await
            .unwrap());
        let on = get_link(&pool, "alice").await.unwrap().unwrap();
        assert!(on.notifications_enabled);
        assert_eq!(on.state, before.state);
        assert_eq!(on.chat_id, Some(5555));
        assert_eq!(on.generation, before.generation);
    }

    #[tokio::test]
    async fn notifications_toggle_without_a_link_updates_nothing() {
        let pool = setup().await;
        assert!(!set_notifications_enabled(&pool, "nobody", true)
            .await
            .unwrap());
        assert!(get_link(&pool, "nobody").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn reconnecting_same_bot_keeps_toggle_but_new_bot_starts_on() {
        let pool = setup().await;
        let c = connect(&pool, "alice", 111).await;
        assert!(try_bind(&pool, "alice", &c.nonce, 5555).await);
        assert!(set_notifications_enabled(&pool, "alice", false)
            .await
            .unwrap());

        // Same bot re-saved: chat binding and the explicit off switch remain.
        let _same_bot = connect(&pool, "alice", 111).await;
        let same = get_link(&pool, "alice").await.unwrap().unwrap();
        assert!(!same.notifications_enabled);
        assert_eq!(same.chat_id, Some(5555));
        assert_eq!(same.state, STATE_LINKED);

        // A different bot is a fresh connection: old chat is cleared and
        // notifications start enabled until the new chat pairs.
        let other = connect(&pool, "alice", 222).await;
        let fresh = get_link(&pool, "alice").await.unwrap().unwrap();
        assert!(fresh.notifications_enabled);
        assert_eq!(fresh.chat_id, None);
        assert_eq!(fresh.state, STATE_PENDING);
        assert!(try_bind(&pool, "alice", &other.nonce, 6666).await);
        let linked = get_link(&pool, "alice").await.unwrap().unwrap();
        assert_eq!(linked.chat_id, Some(6666));
        assert_eq!(linked.state, STATE_LINKED);
    }
}

#[cfg(test)]
mod order_identity_tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    async fn orders_pool() -> Pool<Sqlite> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE orders (
                id char(36) PRIMARY KEY NOT NULL,
                master_buyer_pubkey char(64),
                master_seller_pubkey char(64),
                buyer_pubkey char(64),
                seller_pubkey char(64)
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    /// Production stores `orders.id` through SQLx's Uuid encoder, which is a
    /// 16-byte BLOB (`Uuid::as_bytes()`), not a hyphenated TEXT value.
    #[tokio::test]
    async fn identity_lookup_finds_a_blob_uuid_order() {
        let pool = orders_pool().await;
        let id = uuid::Uuid::new_v4();
        sqlx::query("INSERT INTO orders (id, master_seller_pubkey) VALUES (?1, ?2)")
            .bind(id)
            .bind("seller-identity")
            .execute(&pool)
            .await
            .unwrap();
        let stored: String = sqlx::query_scalar("SELECT typeof(id) FROM orders")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored, "blob");

        let identities = identity_for_order(&pool, &id.to_string()).await.unwrap();
        assert_eq!(identities, vec!["seller-identity".to_string()]);
    }

    #[tokio::test]
    async fn identity_lookup_keeps_a_text_uuid_order_working() {
        let pool = orders_pool().await;
        let id = uuid::Uuid::new_v4();
        sqlx::query("INSERT INTO orders (id, master_seller_pubkey) VALUES (?1, ?2)")
            .bind(id.to_string())
            .bind("text-seller")
            .execute(&pool)
            .await
            .unwrap();
        let stored: String = sqlx::query_scalar("SELECT typeof(id) FROM orders")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored, "text");

        let identities = identity_for_order(&pool, &id.to_string()).await.unwrap();
        assert_eq!(identities, vec!["text-seller".to_string()]);
    }

    #[tokio::test]
    async fn identity_lookup_returns_empty_for_unknown_orders() {
        let pool = orders_pool().await;
        let missing = uuid::Uuid::new_v4();
        assert!(identity_for_order(&pool, &missing.to_string())
            .await
            .unwrap()
            .is_empty());
        assert!(identity_for_order(&pool, "not-a-uuid")
            .await
            .unwrap()
            .is_empty());
    }
}
