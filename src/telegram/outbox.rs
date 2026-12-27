//! Durable Telegram notification outbox.
//!
//! A SQLite trigger enqueues notifications in the same transaction as an
//! `orders.status` update. A single worker claims one row per lease, revalidates
//! the recipient's current link, sends through the existing Bot API client, and
//! records the legacy `telegram_notification` claim only after a successful
//! send. Delivery is at-least-once, not exactly-once: a crash after Telegram
//! accepts a message and before the final DB transaction can cause a duplicate
//! after lease expiry.

use std::future::Future;
use std::sync::LazyLock;
use std::time::Duration;

use chrono::Utc;
use mostro_core::error::MostroError::{self, MostroInternalErr};
use mostro_core::error::ServiceError;
use nostr_sdk::prelude::Keys;
use rand::Rng;
use sqlx::{FromRow, Pool, Sqlite};
use tokio::sync::Notify;
use tracing::{info, warn};
use uuid::Uuid;

use super::api;
use super::crypto;
use super::db;
use super::notify::TradeEvent;

/// Lease duration for one outbox row. Telegram HTTP calls time out at 30s
/// (60s for the fallback client), and the worker claims one row at a time.
pub const LEASE_SECS: i64 = 120;

/// Mandatory polling interval for the worker. `wake()` only reduces latency.
pub const POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Notifications older than this are skipped during startup reconciliation.
pub const STALE_HORIZON_SECS: i64 = 24 * 60 * 60;

/// Maximum exponential backoff delay.
pub const MAX_BACKOFF_SECS: u64 = 3600;

const BASE_BACKOFF_SECS: u64 = 5;
const LAST_ERROR_MAX_CHARS: usize = 512;

const OUTBOX_COLUMNS: &[&str] = &[
    "order_id",
    "event",
    "recipient_pubkey",
    "chat_id",
    "state",
    "attempts",
    "next_attempt_at",
    "lease_until",
    "lease_token",
    "last_error",
    "created_at",
    "sent_at",
];

const CREATE_OUTBOX: &str = r#"
CREATE TABLE IF NOT EXISTS telegram_outbox (
    order_id TEXT NOT NULL,
    event TEXT NOT NULL CHECK (event IN ('taken','fiat-sent','success','canceled')),
    recipient_pubkey TEXT NOT NULL,
    chat_id INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending','sending','sent','failed','skipped')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL DEFAULT 0,
    lease_until INTEGER,
    lease_token TEXT,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    sent_at INTEGER,
    PRIMARY KEY (order_id, event, recipient_pubkey),
    UNIQUE (order_id, event, chat_id)
)
"#;

const CREATE_CLAIM_INDEX: &str = r#"
CREATE INDEX IF NOT EXISTS idx_telegram_outbox_claim
    ON telegram_outbox (state, next_attempt_at, lease_until)
"#;

const CREATE_LEASE_INDEX: &str = r#"
CREATE INDEX IF NOT EXISTS idx_telegram_outbox_lease
    ON telegram_outbox (state, lease_until)
"#;

const CREATE_CREATED_INDEX: &str = r#"
CREATE INDEX IF NOT EXISTS idx_telegram_outbox_created
    ON telegram_outbox (created_at)
"#;

#[cfg(test)]
const TRIGGER_NAME: &str = "trg_orders_telegram_outbox";

const CREATE_TRIGGER: &str = r#"
CREATE TRIGGER trg_orders_telegram_outbox
AFTER UPDATE OF status ON orders
FOR EACH ROW
WHEN OLD.status IS NOT NEW.status
 AND NEW.status IN (
    'active',
    'fiat-sent',
    'success',
    'canceled',
    'cooperatively-canceled',
    'canceled-by-admin'
 )
 AND NOT (NEW.status = 'active' AND NEW.cashu_escrow_locked_at IS NOT NULL)
BEGIN
  INSERT OR IGNORE INTO telegram_outbox
    (order_id, event, recipient_pubkey, chat_id,
     state, attempts, next_attempt_at, created_at)
  SELECT
    CASE
      WHEN typeof(NEW.id) = 'blob' AND length(NEW.id) = 16 THEN
        lower(printf('%s-%s-%s-%s-%s',
          substr(hex(NEW.id), 1, 8),
          substr(hex(NEW.id), 9, 4),
          substr(hex(NEW.id), 13, 4),
          substr(hex(NEW.id), 17, 4),
          substr(hex(NEW.id), 21, 12)))

      WHEN typeof(NEW.id) = 'text' AND length(NEW.id) = 32
           AND NEW.id NOT GLOB '*[^0-9a-fA-F]*' THEN
        lower(printf('%s-%s-%s-%s-%s',
          substr(NEW.id, 1, 8),
          substr(NEW.id, 9, 4),
          substr(NEW.id, 13, 4),
          substr(NEW.id, 17, 4),
          substr(NEW.id, 21, 12)))

      WHEN typeof(NEW.id) = 'text' AND length(NEW.id) = 36
           AND substr(NEW.id, 9, 1) = '-'
           AND substr(NEW.id, 14, 1) = '-'
           AND substr(NEW.id, 19, 1) = '-'
           AND substr(NEW.id, 24, 1) = '-' THEN
        lower(NEW.id)

      ELSE NEW.id
    END,
    CASE NEW.status
      WHEN 'active' THEN 'taken'
      WHEN 'fiat-sent' THEN 'fiat-sent'
      WHEN 'success' THEN 'success'
      ELSE 'canceled'
    END,
    link.master_pubkey,
    link.chat_id,
    'pending',
    0,
    0,
    CAST(strftime('%s','now') AS INTEGER)
  FROM (
    SELECT COALESCE(NULLIF(NEW.master_buyer_pubkey, ''), NULLIF(NEW.buyer_pubkey, '')) AS pubkey
    UNION
    SELECT COALESCE(NULLIF(NEW.master_seller_pubkey, ''), NULLIF(NEW.seller_pubkey, ''))
  ) ids
  JOIN telegram_link link ON link.master_pubkey = ids.pubkey
  WHERE ids.pubkey IS NOT NULL
    AND link.state = 'linked'
    AND link.notifications_enabled = 1
    AND link.chat_id IS NOT NULL
    AND (
      (typeof(NEW.id) = 'blob' AND length(NEW.id) = 16)
      OR typeof(NEW.id) = 'text'
    );
END
"#;

const CLAIM_SQL: &str = r#"
UPDATE telegram_outbox
SET state = 'sending',
    attempts = attempts + 1,
    lease_until = ?1,
    lease_token = ?2
WHERE rowid = (
  SELECT rowid
  FROM telegram_outbox
  WHERE (state = 'pending' AND next_attempt_at <= ?3)
     OR (state = 'sending' AND lease_until <= ?3)
  ORDER BY next_attempt_at, rowid
  LIMIT 1
)
AND (
  (state = 'pending' AND next_attempt_at <= ?4)
  OR
  (state = 'sending' AND lease_until <= ?4)
)
RETURNING order_id, event, recipient_pubkey, chat_id, attempts, lease_token, created_at
"#;

static WAKE: LazyLock<Notify> = LazyLock::new(Notify::new);

/// Wake the outbox worker after a status update. This is only a latency hint;
/// the worker always polls and never relies on a wake signal for correctness.
pub fn wake() {
    WAKE.notify_one();
}

fn db_err<E: std::fmt::Display>(e: E) -> MostroError {
    MostroInternalErr(ServiceError::DbAccessError(e.to_string()))
}

/// Installs the durable outbox table, indexes, and trigger inside a single
/// SQLite transaction. This deliberately runs outside SQLx migrations so that
/// an older image can still open a database that already has these objects.
pub async fn ensure_telegram_outbox_schema(pool: &Pool<Sqlite>) -> Result<(), MostroError> {
    let mut tx = pool.begin().await.map_err(db_err)?;

    let existing: Option<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'telegram_outbox'",
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(db_err)?;
    if existing.is_some() {
        let mut found: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info('telegram_outbox')")
                .fetch_all(&mut *tx)
                .await
                .map_err(db_err)?;
        found.sort();
        let mut expected: Vec<String> = OUTBOX_COLUMNS.iter().map(|s| s.to_string()).collect();
        expected.sort();
        if found != expected {
            return Err(MostroInternalErr(ServiceError::DbAccessError(format!(
                "telegram_outbox schema is incompatible: expected columns {expected:?}, found {found:?}"
            ))));
        }
    }

    for statement in [
        CREATE_OUTBOX,
        CREATE_CLAIM_INDEX,
        CREATE_LEASE_INDEX,
        CREATE_CREATED_INDEX,
    ] {
        sqlx::query(statement)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
    }

    sqlx::query("DROP TRIGGER IF EXISTS trg_orders_telegram_outbox")
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
    sqlx::query(CREATE_TRIGGER)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

    tx.commit().await.map_err(db_err)?;
    Ok(())
}

/// Counters returned by startup reconciliation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileStats {
    pub legacy_claims: u64,
    pub stale: u64,
    pub missing_orders: u64,
}

/// Reconciles rows left by a previous image before the worker starts.
pub async fn reconcile_on_startup(pool: &Pool<Sqlite>) -> Result<ReconcileStats, MostroError> {
    let now = Utc::now().timestamp();
    let cutoff = now.saturating_sub(STALE_HORIZON_SECS);

    let legacy_claims = sqlx::query(
        "UPDATE telegram_outbox
         SET state = 'skipped',
             lease_until = NULL,
             lease_token = NULL,
             last_error = 'reconciliation: legacy telegram_notification claim exists'
         WHERE state = 'pending'
           AND EXISTS (
             SELECT 1 FROM telegram_notification n
             WHERE n.order_id = telegram_outbox.order_id
               AND n.event = telegram_outbox.event
               AND n.chat_id = telegram_outbox.chat_id
           )",
    )
    .execute(pool)
    .await
    .map_err(db_err)?
    .rows_affected();

    let stale = sqlx::query(
        "UPDATE telegram_outbox
         SET state = 'skipped',
             lease_until = NULL,
             lease_token = NULL,
             last_error = 'reconciliation: stale pending notification'
         WHERE state = 'pending' AND created_at < ?1",
    )
    .bind(cutoff)
    .execute(pool)
    .await
    .map_err(db_err)?
    .rows_affected();

    let pending: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT order_id, event, recipient_pubkey FROM telegram_outbox WHERE state = 'pending'",
    )
    .fetch_all(pool)
    .await
    .map_err(db_err)?;

    let mut missing_orders = 0u64;
    for (order_id, event, recipient_pubkey) in pending {
        if !order_exists(pool, &order_id).await? {
            missing_orders += sqlx::query(
                "UPDATE telegram_outbox
                 SET state = 'skipped',
                     lease_until = NULL,
                     lease_token = NULL,
                     last_error = 'reconciliation: order not found'
                 WHERE order_id = ?1 AND event = ?2 AND recipient_pubkey = ?3
                   AND state = 'pending'",
            )
            .bind(&order_id)
            .bind(&event)
            .bind(&recipient_pubkey)
            .execute(pool)
            .await
            .map_err(db_err)?
            .rows_affected();
        }
    }

    Ok(ReconcileStats {
        legacy_claims,
        stale,
        missing_orders,
    })
}

async fn order_exists(pool: &Pool<Sqlite>, order_id: &str) -> Result<bool, MostroError> {
    let uuid = Uuid::parse_str(order_id).ok();
    let found: Option<i64> =
        sqlx::query_scalar("SELECT 1 FROM orders WHERE id = ?1 OR id = ?2 LIMIT 1")
            .bind(order_id)
            .bind(uuid)
            .fetch_optional(pool)
            .await
            .map_err(db_err)?;
    Ok(found.is_some())
}

async fn legacy_claim_exists(
    pool: &Pool<Sqlite>,
    order_id: &str,
    event: &str,
    chat_id: i64,
) -> Result<bool, MostroError> {
    let found: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM telegram_notification
         WHERE order_id = ?1 AND event = ?2 AND chat_id = ?3 LIMIT 1",
    )
    .bind(order_id)
    .bind(event)
    .bind(chat_id)
    .fetch_optional(pool)
    .await
    .map_err(db_err)?;
    Ok(found.is_some())
}

#[derive(Debug, FromRow)]
struct OutboxRow {
    order_id: String,
    event: String,
    recipient_pubkey: String,
    chat_id: i64,
    attempts: i64,
    lease_token: String,
    created_at: i64,
}

async fn claim_one(pool: &Pool<Sqlite>, now: i64) -> Result<Option<OutboxRow>, MostroError> {
    let lease_token = Uuid::new_v4().to_string();
    sqlx::query_as::<_, OutboxRow>(CLAIM_SQL)
        .bind(now.saturating_add(LEASE_SECS))
        .bind(&lease_token)
        .bind(now)
        .bind(now)
        .fetch_optional(pool)
        .await
        .map_err(db_err)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProcessOutcome {
    Sent,
    Retried,
    Failed,
    Skipped,
}

fn sanitize_error(message: &str) -> String {
    message.chars().take(LAST_ERROR_MAX_CHARS).collect()
}

pub(crate) fn is_retryable(e: &api::TelegramError) -> bool {
    match e.status {
        None => true,
        Some(408) | Some(429) => true,
        Some(status) if status >= 500 => true,
        Some(_) => false,
    }
}

pub(crate) fn retry_delay_secs(attempts: u64, retry_after: Option<u64>) -> u64 {
    let exponent = attempts.saturating_sub(1).min(16);
    let base = BASE_BACKOFF_SECS
        .saturating_mul(1u64 << exponent)
        .min(MAX_BACKOFF_SECS);
    let jitter = if base == 0 {
        0
    } else {
        rand::thread_rng().gen_range(0..=base)
    };
    let delay = jitter.max(retry_after.unwrap_or(0));
    delay.min(MAX_BACKOFF_SECS)
}

async fn finish_state(
    pool: &Pool<Sqlite>,
    row: &OutboxRow,
    state: &str,
    error: &str,
) -> Result<bool, MostroError> {
    let result = sqlx::query(
        "UPDATE telegram_outbox
         SET state = ?1,
             lease_until = NULL,
             lease_token = NULL,
             last_error = ?2
         WHERE order_id = ?3
           AND event = ?4
           AND recipient_pubkey = ?5
           AND state = 'sending'
           AND lease_token = ?6",
    )
    .bind(state)
    .bind(sanitize_error(error))
    .bind(&row.order_id)
    .bind(&row.event)
    .bind(&row.recipient_pubkey)
    .bind(&row.lease_token)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(result.rows_affected() == 1)
}

async fn finish_retry(
    pool: &Pool<Sqlite>,
    row: &OutboxRow,
    next_attempt_at: i64,
    error: &str,
) -> Result<bool, MostroError> {
    let result = sqlx::query(
        "UPDATE telegram_outbox
         SET state = 'pending',
             next_attempt_at = ?1,
             lease_until = NULL,
             lease_token = NULL,
             last_error = ?2
         WHERE order_id = ?3
           AND event = ?4
           AND recipient_pubkey = ?5
           AND state = 'sending'
           AND lease_token = ?6",
    )
    .bind(next_attempt_at)
    .bind(sanitize_error(error))
    .bind(&row.order_id)
    .bind(&row.event)
    .bind(&row.recipient_pubkey)
    .bind(&row.lease_token)
    .execute(pool)
    .await
    .map_err(db_err)?;
    Ok(result.rows_affected() == 1)
}

async fn finish_sent(
    pool: &Pool<Sqlite>,
    row: &OutboxRow,
    chat_id: i64,
) -> Result<bool, MostroError> {
    let sent_at = Utc::now().timestamp();
    let mut tx = pool.begin().await.map_err(db_err)?;

    sqlx::query(
        "INSERT OR IGNORE INTO telegram_notification
            (order_id, event, chat_id, sent_at)
         VALUES (?1, ?2, ?3, ?4)",
    )
    .bind(&row.order_id)
    .bind(&row.event)
    .bind(chat_id)
    .bind(sent_at)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;

    let result = sqlx::query(
        "UPDATE telegram_outbox
         SET state = 'sent',
             sent_at = ?1,
             lease_until = NULL,
             lease_token = NULL,
             last_error = NULL
         WHERE order_id = ?2
           AND event = ?3
           AND recipient_pubkey = ?4
           AND state = 'sending'
           AND lease_token = ?5",
    )
    .bind(sent_at)
    .bind(&row.order_id)
    .bind(&row.event)
    .bind(&row.recipient_pubkey)
    .bind(&row.lease_token)
    .execute(&mut *tx)
    .await
    .map_err(db_err)?;

    tx.commit().await.map_err(db_err)?;
    if result.rows_affected() == 0 {
        warn!(
            order_id = %row.order_id,
            event = %row.event,
            "telegram outbox: lease was lost while sending; legacy claim kept"
        );
    }
    Ok(result.rows_affected() == 1)
}

/// Claims and processes at most one outbox row.
pub(crate) async fn process_one<F, Fut>(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    send: &mut F,
) -> Result<Option<ProcessOutcome>, MostroError>
where
    F: FnMut(String, i64, String) -> Fut,
    Fut: Future<Output = Result<(), api::TelegramError>>,
{
    let Some(row) = claim_one(pool, Utc::now().timestamp()).await? else {
        return Ok(None);
    };

    let Some(event) = TradeEvent::from_key(&row.event) else {
        finish_state(pool, &row, "failed", "unknown outbox event").await?;
        return Ok(Some(ProcessOutcome::Failed));
    };

    if Utc::now().timestamp().saturating_sub(row.created_at) > STALE_HORIZON_SECS {
        finish_state(pool, &row, "skipped", "stale notification").await?;
        return Ok(Some(ProcessOutcome::Skipped));
    }

    if !order_exists(pool, &row.order_id).await? {
        finish_state(pool, &row, "skipped", "order not found").await?;
        return Ok(Some(ProcessOutcome::Skipped));
    }

    if legacy_claim_exists(pool, &row.order_id, &row.event, row.chat_id).await? {
        finish_state(pool, &row, "skipped", "legacy claim exists").await?;
        return Ok(Some(ProcessOutcome::Skipped));
    }

    let Some(link) = db::get_link(pool, &row.recipient_pubkey).await? else {
        finish_state(pool, &row, "skipped", "link missing").await?;
        return Ok(Some(ProcessOutcome::Skipped));
    };
    if link.state != db::STATE_LINKED {
        finish_state(pool, &row, "skipped", "link not linked").await?;
        return Ok(Some(ProcessOutcome::Skipped));
    }
    if !link.notifications_enabled {
        finish_state(pool, &row, "skipped", "notifications disabled").await?;
        return Ok(Some(ProcessOutcome::Skipped));
    }
    let Some(chat_id) = link.chat_id else {
        finish_state(pool, &row, "skipped", "chat missing").await?;
        return Ok(Some(ProcessOutcome::Skipped));
    };
    if chat_id != row.chat_id {
        finish_state(pool, &row, "skipped", "chat changed").await?;
        return Ok(Some(ProcessOutcome::Skipped));
    }

    let token = match crypto::decrypt(node_keys, &link.bot_token_enc) {
        Ok(token) => token,
        Err(e) => {
            warn!(
                order_id = %row.order_id,
                event = %row.event,
                "telegram outbox: token decrypt failed: {e}"
            );
            finish_state(pool, &row, "failed", "token decrypt failed").await?;
            return Ok(Some(ProcessOutcome::Failed));
        }
    };

    let text = format!(
        "{}\nOrder: {}\n\nOpen Satonero for details.",
        event.line(),
        &row.order_id[..row.order_id.len().min(8)]
    );

    match send(token, chat_id, text).await {
        Ok(()) => {
            finish_sent(pool, &row, chat_id).await?;
            info!(
                order_id = %row.order_id,
                event = %row.event,
                "telegram outbox: delivered"
            );
            Ok(Some(ProcessOutcome::Sent))
        }
        Err(e) => {
            let error = sanitize_error(&e.to_string());
            if is_retryable(&e) {
                let delay = retry_delay_secs(row.attempts.max(0) as u64, e.retry_after);
                let next_attempt_at = Utc::now().timestamp().saturating_add(delay as i64);
                finish_retry(pool, &row, next_attempt_at, &error).await?;
                warn!(
                    order_id = %row.order_id,
                    event = %row.event,
                    attempts = row.attempts,
                    delay_secs = delay,
                    "telegram outbox: retry scheduled: {error}"
                );
                Ok(Some(ProcessOutcome::Retried))
            } else {
                finish_state(pool, &row, "failed", &error).await?;
                warn!(
                    order_id = %row.order_id,
                    event = %row.event,
                    "telegram outbox: permanent failure: {error}"
                );
                Ok(Some(ProcessOutcome::Failed))
            }
        }
    }
}

/// Worker loop. Polling is mandatory; `wake()` only wakes it earlier.
pub async fn run_worker(
    pool: std::sync::Arc<Pool<Sqlite>>,
    node_keys: Keys,
    poll_interval: Duration,
) {
    run_worker_with(
        &pool,
        &node_keys,
        poll_interval,
        |token, chat_id, text| async move { api::send_message(&token, chat_id, &text).await },
    )
    .await;
}

pub(crate) async fn run_worker_with<F, Fut>(
    pool: &Pool<Sqlite>,
    node_keys: &Keys,
    poll_interval: Duration,
    mut send: F,
) where
    F: FnMut(String, i64, String) -> Fut,
    Fut: Future<Output = Result<(), api::TelegramError>>,
{
    loop {
        match process_one(pool, node_keys, &mut send).await {
            Ok(Some(_)) => continue,
            Ok(None) => wait_for_wake_or_timeout(poll_interval).await,
            Err(e) => {
                warn!("telegram outbox: worker error: {e}");
                tokio::time::sleep(poll_interval).await;
            }
        }
    }
}

async fn wait_for_wake_or_timeout(interval: Duration) {
    tokio::select! {
        _ = tokio::time::sleep(interval) => {}
        _ = WAKE.notified() => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;
    use std::sync::{Arc, Mutex};

    async fn setup() -> (Pool<Sqlite>, Keys) {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE orders (
                id char(36) PRIMARY KEY NOT NULL,
                status varchar(10) NOT NULL,
                master_buyer_pubkey char(64),
                master_seller_pubkey char(64),
                buyer_pubkey char(64),
                seller_pubkey char(64),
                cashu_escrow_locked_at integer
            )",
        )
        .execute(&pool)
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
        sqlx::query(
            "CREATE TABLE telegram_notification (
                order_id TEXT NOT NULL,
                event TEXT NOT NULL,
                chat_id INTEGER NOT NULL,
                sent_at INTEGER NOT NULL,
                PRIMARY KEY (order_id, event, chat_id)
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        ensure_telegram_outbox_schema(&pool).await.unwrap();
        let keys = Keys::generate();
        (pool, keys)
    }

    async fn link(
        pool: &Pool<Sqlite>,
        keys: &Keys,
        pubkey: &str,
        chat_id: Option<i64>,
        enabled: bool,
    ) {
        let sealed = crypto::encrypt(keys, &format!("{}-token", pubkey)).unwrap();
        sqlx::query(
            "INSERT INTO telegram_link
                (master_pubkey, bot_token_enc, bot_username, bot_id, chat_id,
                 state, linked_at, created_at, notifications_enabled)
             VALUES (?1, ?2, ?3, ?4, ?5, 'linked', 1, 1, ?6)",
        )
        .bind(pubkey)
        .bind(sealed)
        .bind(format!("bot-{pubkey}"))
        .bind(1_i64)
        .bind(chat_id)
        .bind(enabled as i64)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn order(
        pool: &Pool<Sqlite>,
        id: &[u8],
        status: &str,
        buyer: Option<&str>,
        seller: Option<&str>,
        cashu_locked: Option<i64>,
    ) {
        sqlx::query(
            "INSERT INTO orders
                (id, status, master_buyer_pubkey, master_seller_pubkey,
                 buyer_pubkey, seller_pubkey, cashu_escrow_locked_at)
             VALUES (?1, ?2, ?3, ?4, ?3, ?4, ?5)",
        )
        .bind(id)
        .bind(status)
        .bind(buyer)
        .bind(seller)
        .bind(cashu_locked)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn outbox_rows(pool: &Pool<Sqlite>) -> Vec<(String, String, String, i64)> {
        sqlx::query_as(
            "SELECT order_id, event, state, chat_id FROM telegram_outbox
             ORDER BY order_id, event, recipient_pubkey",
        )
        .fetch_all(pool)
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn ensure_schema_is_idempotent_and_creates_objects() {
        let (pool, _) = setup().await;
        ensure_telegram_outbox_schema(&pool).await.unwrap();
        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx_telegram_outbox_%'
             ORDER BY name",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            indexes,
            vec![
                "idx_telegram_outbox_claim",
                "idx_telegram_outbox_created",
                "idx_telegram_outbox_lease"
            ]
        );
        let trigger: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND name = ?1",
        )
        .bind(TRIGGER_NAME)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(trigger, 1);
    }

    #[tokio::test]
    async fn ensure_schema_rejects_incompatible_table() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE telegram_outbox (order_id TEXT PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        let err = ensure_telegram_outbox_schema(&pool).await.unwrap_err();
        assert!(err.to_string().contains("incompatible"));
    }

    #[tokio::test]
    async fn trigger_normalizes_blob_and_text_uuids_and_rolls_back_atomically() {
        let (pool, keys) = setup().await;
        link(&pool, &keys, "buyer", Some(1001), true).await;
        let id = uuid::Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
        order(
            &pool,
            id.as_bytes(),
            "waiting-payment",
            Some("buyer"),
            None,
            None,
        )
        .await;
        sqlx::query("UPDATE orders SET status = 'active' WHERE id = ?1")
            .bind(&id.as_bytes()[..])
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            outbox_rows(&pool).await,
            vec![(
                "11111111-2222-4333-8444-555555555555".to_string(),
                "taken".to_string(),
                "pending".to_string(),
                1001
            )]
        );

        // A second order in a transaction that rolls back must not leave a row.
        let id2 = uuid::Uuid::new_v4();
        order(
            &pool,
            id2.as_bytes(),
            "waiting-payment",
            Some("buyer"),
            None,
            None,
        )
        .await;
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("UPDATE orders SET status = 'canceled' WHERE id = ?1")
            .bind(&id2.as_bytes()[..])
            .execute(&mut *tx)
            .await
            .unwrap();
        let inside: i64 =
            sqlx::query_scalar("SELECT count(*) FROM telegram_outbox WHERE order_id = ?1")
                .bind(id2.to_string())
                .fetch_one(&mut *tx)
                .await
                .unwrap();
        assert_eq!(inside, 1);
        tx.rollback().await.unwrap();
        let after: i64 =
            sqlx::query_scalar("SELECT count(*) FROM telegram_outbox WHERE order_id = ?1")
                .bind(id2.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(after, 0);
    }

    #[tokio::test]
    async fn trigger_recipient_selection_dedupe_and_cashu_suppression() {
        let (pool, keys) = setup().await;
        link(&pool, &keys, "buyer", Some(1001), true).await;
        link(&pool, &keys, "seller", Some(1002), true).await;
        let id = uuid::Uuid::new_v4();
        order(
            &pool,
            id.as_bytes(),
            "waiting-payment",
            Some("buyer"),
            Some("seller"),
            None,
        )
        .await;
        sqlx::query("UPDATE orders SET status = 'fiat-sent' WHERE id = ?1")
            .bind(&id.as_bytes()[..])
            .execute(&pool)
            .await
            .unwrap();
        let rows = outbox_rows(&pool).await;
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.1 == "fiat-sent"));

        let cashu = uuid::Uuid::new_v4();
        order(
            &pool,
            cashu.as_bytes(),
            "waiting-payment",
            Some("buyer"),
            Some("seller"),
            None,
        )
        .await;
        sqlx::query(
            "UPDATE orders SET status = 'active', cashu_escrow_locked_at = 1 WHERE id = ?1",
        )
        .bind(&cashu.as_bytes()[..])
        .execute(&pool)
        .await
        .unwrap();
        assert!(!outbox_rows(&pool)
            .await
            .iter()
            .any(|r| r.0 == cashu.to_string()));

        // Same chat for both recipients produces one row.
        let same = uuid::Uuid::new_v4();
        link(&pool, &keys, "seller2", Some(1001), true).await;
        order(
            &pool,
            same.as_bytes(),
            "waiting-payment",
            Some("buyer"),
            Some("seller2"),
            None,
        )
        .await;
        sqlx::query("UPDATE orders SET status = 'success' WHERE id = ?1")
            .bind(&same.as_bytes()[..])
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            outbox_rows(&pool)
                .await
                .into_iter()
                .filter(|r| r.0 == same.to_string())
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn process_one_revalidates_link_and_records_claim_after_send() {
        let (pool, keys) = setup().await;
        link(&pool, &keys, "buyer", Some(1001), true).await;
        let id = uuid::Uuid::new_v4();
        order(
            &pool,
            id.as_bytes(),
            "waiting-payment",
            Some("buyer"),
            None,
            None,
        )
        .await;
        sqlx::query("UPDATE orders SET status = 'active' WHERE id = ?1")
            .bind(&id.as_bytes()[..])
            .execute(&pool)
            .await
            .unwrap();
        let calls = Arc::new(Mutex::new(Vec::<(String, i64, String)>::new()));
        let capture = calls.clone();
        let mut send = move |token: String, chat_id: i64, text: String| {
            let capture = capture.clone();
            async move {
                capture.lock().unwrap().push((token, chat_id, text));
                Ok(())
            }
        };
        assert_eq!(
            process_one(&pool, &keys, &mut send).await.unwrap(),
            Some(ProcessOutcome::Sent)
        );
        {
            let calls = calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].1, 1001);
            assert!(calls[0].0.contains("buyer-token"));
        }
        let claim: i64 =
            sqlx::query_scalar("SELECT count(*) FROM telegram_notification WHERE order_id = ?1")
                .bind(id.to_string())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(claim, 1);
        assert_eq!(outbox_rows(&pool).await[0].2, "sent");
    }

    #[tokio::test]
    async fn process_one_revalidation_skips_without_sending() {
        for case in [
            "disabled",
            "chat_changed",
            "legacy",
            "stale",
            "unlinked",
            "link_missing",
            "order_missing",
        ] {
            let (pool, keys) = setup().await;
            link(&pool, &keys, "buyer", Some(1001), true).await;
            let id = uuid::Uuid::new_v4();
            order(
                &pool,
                id.as_bytes(),
                "waiting-payment",
                Some("buyer"),
                None,
                None,
            )
            .await;
            sqlx::query("UPDATE orders SET status = 'active' WHERE id = ?1")
                .bind(&id.as_bytes()[..])
                .execute(&pool)
                .await
                .unwrap();
            match case {
                "disabled" => {
                    sqlx::query("UPDATE telegram_link SET notifications_enabled = 0 WHERE master_pubkey = 'buyer'")
                        .execute(&pool).await.unwrap();
                }
                "chat_changed" => {
                    sqlx::query(
                        "UPDATE telegram_link SET chat_id = 2002 WHERE master_pubkey = 'buyer'",
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                "legacy" => {
                    sqlx::query("INSERT INTO telegram_notification(order_id,event,chat_id,sent_at) VALUES (?1,'taken',1001,1)")
                        .bind(id.to_string()).execute(&pool).await.unwrap();
                }
                "stale" => {
                    sqlx::query("UPDATE telegram_outbox SET created_at = created_at - 100000 WHERE order_id = ?1")
                        .bind(id.to_string()).execute(&pool).await.unwrap();
                }
                "unlinked" => {
                    sqlx::query(
                        "UPDATE telegram_link SET state = 'pending' WHERE master_pubkey = 'buyer'",
                    )
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                "link_missing" => {
                    sqlx::query("DELETE FROM telegram_link WHERE master_pubkey = 'buyer'")
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                "order_missing" => {
                    sqlx::query("DELETE FROM orders WHERE id = ?1")
                        .bind(&id.as_bytes()[..])
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }
            let mut send = |_token: String, _chat: i64, _text: String| async { Ok(()) };
            assert_eq!(
                process_one(&pool, &keys, &mut send).await.unwrap(),
                Some(ProcessOutcome::Skipped),
                "{case}"
            );
            assert_eq!(outbox_rows(&pool).await[0].2, "skipped", "{case}");
        }
    }

    #[tokio::test]
    async fn retry_policy_and_retry_after_cap() {
        assert!(is_retryable(&api::TelegramError {
            status: None,
            description: String::new(),
            retry_after: None
        }));
        assert!(is_retryable(&api::TelegramError {
            status: Some(408),
            description: String::new(),
            retry_after: None
        }));
        assert!(is_retryable(&api::TelegramError {
            status: Some(429),
            description: String::new(),
            retry_after: Some(30)
        }));
        assert!(is_retryable(&api::TelegramError {
            status: Some(503),
            description: String::new(),
            retry_after: None
        }));
        assert!(!is_retryable(&api::TelegramError {
            status: Some(400),
            description: String::new(),
            retry_after: None
        }));
        assert!(!is_retryable(&api::TelegramError {
            status: Some(401),
            description: String::new(),
            retry_after: None
        }));

        assert!(retry_delay_secs(1, None) <= 5);
        assert_eq!(retry_delay_secs(1, Some(30)), 30);
        assert_eq!(retry_delay_secs(100, Some(9999)), MAX_BACKOFF_SECS);
    }

    #[tokio::test]
    async fn retryable_errors_stay_pending_and_permanent_and_decrypt_fail() {
        let (pool, keys) = setup().await;
        link(&pool, &keys, "buyer", Some(1001), true).await;
        let id = uuid::Uuid::new_v4();
        order(
            &pool,
            id.as_bytes(),
            "waiting-payment",
            Some("buyer"),
            None,
            None,
        )
        .await;
        sqlx::query("UPDATE orders SET status = 'active' WHERE id = ?1")
            .bind(&id.as_bytes()[..])
            .execute(&pool)
            .await
            .unwrap();
        let mut send = |_token: String, _chat: i64, _text: String| async {
            Err::<(), api::TelegramError>(api::TelegramError {
                status: Some(429),
                description: "Too Many Requests".into(),
                retry_after: Some(30),
            })
        };
        assert_eq!(
            process_one(&pool, &keys, &mut send).await.unwrap(),
            Some(ProcessOutcome::Retried)
        );
        let (state, next, claims): (String, i64, i64) = sqlx::query_as(
            "SELECT o.state, o.next_attempt_at, (SELECT count(*) FROM telegram_notification WHERE order_id = o.order_id)
             FROM telegram_outbox o WHERE o.order_id = ?1",
        )
        .bind(id.to_string())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(state, "pending");
        assert!(next >= Utc::now().timestamp() + 29);
        assert_eq!(claims, 0);

        // Decrypt failure is terminal failed, never sent.
        sqlx::query(
            "UPDATE telegram_outbox SET state='pending', next_attempt_at=0 WHERE order_id=?1",
        )
        .bind(id.to_string())
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE telegram_link SET bot_token_enc = 'not-a-token' WHERE master_pubkey='buyer'",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut send = |_token: String, _chat: i64, _text: String| async { Ok(()) };
        assert_eq!(
            process_one(&pool, &keys, &mut send).await.unwrap(),
            Some(ProcessOutcome::Failed)
        );
        assert_eq!(outbox_rows(&pool).await[0].2, "failed");
    }

    #[tokio::test]
    async fn startup_reconciliation_skips_legacy_stale_and_missing_order() {
        let (pool, keys) = setup().await;
        link(&pool, &keys, "buyer", Some(1001), true).await;
        let now = Utc::now().timestamp();
        for (label, created_at, legacy) in [
            ("legacy", now, true),
            ("stale", now - STALE_HORIZON_SECS - 1, false),
            ("missing", now, false),
            ("valid", now, false),
        ] {
            sqlx::query(
                "INSERT INTO telegram_outbox(order_id,event,recipient_pubkey,chat_id,state,created_at)
                 VALUES (?1,'taken','buyer',1001,'pending',?2)",
            )
            .bind(label)
            .bind(created_at)
            .execute(&pool)
            .await
            .unwrap();
            if legacy {
                sqlx::query("INSERT INTO telegram_notification(order_id,event,chat_id,sent_at) VALUES (?1,'taken',1001,1)")
                    .bind(label).execute(&pool).await.unwrap();
            }
        }
        sqlx::query(
            "INSERT INTO orders(id,status,master_buyer_pubkey) VALUES ('valid','active','buyer')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let stats = reconcile_on_startup(&pool).await.unwrap();
        assert_eq!(stats.legacy_claims, 1);
        assert_eq!(stats.stale, 1);
        assert_eq!(stats.missing_orders, 1);
        let states: Vec<(String, String)> =
            sqlx::query_as("SELECT order_id, state FROM telegram_outbox ORDER BY order_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            states,
            vec![
                ("legacy".to_string(), "skipped".to_string()),
                ("missing".to_string(), "skipped".to_string()),
                ("stale".to_string(), "skipped".to_string()),
                ("valid".to_string(), "pending".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn worker_polls_without_wake_signal() {
        let (pool, keys) = setup().await;
        link(&pool, &keys, "buyer", Some(1001), true).await;
        let id = uuid::Uuid::new_v4();
        order(
            &pool,
            id.as_bytes(),
            "waiting-payment",
            Some("buyer"),
            None,
            None,
        )
        .await;
        sqlx::query("UPDATE orders SET status = 'active' WHERE id = ?1")
            .bind(&id.as_bytes()[..])
            .execute(&pool)
            .await
            .unwrap();
        let sent = Arc::new(Mutex::new(0usize));
        let sent_clone = sent.clone();
        let pool2 = pool.clone();
        let keys2 = keys.clone();
        let handle = tokio::spawn(async move {
            run_worker_with(
                &pool2,
                &keys2,
                Duration::from_millis(10),
                move |_t, _c, _x| {
                    let sent = sent_clone.clone();
                    async move {
                        *sent.lock().unwrap() += 1;
                        Ok(())
                    }
                },
            )
            .await;
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        handle.abort();
        assert_eq!(*sent.lock().unwrap(), 1);
        assert_eq!(outbox_rows(&pool).await[0].2, "sent");
    }

    #[tokio::test]
    async fn trigger_normalizes_text_uuid_variants_and_legacy_text() {
        let (pool, keys) = setup().await;
        link(&pool, &keys, "buyer", Some(1001), true).await;
        let canonical = "11111111-2222-4333-8444-555555555555";
        for (input, expected) in [
            (canonical.to_uppercase(), canonical.to_string()),
            (
                "11111111222243338444555555555555".to_string(),
                canonical.to_string(),
            ),
            ("legacy-order-1".to_string(), "legacy-order-1".to_string()),
        ] {
            sqlx::query(
                "INSERT INTO orders(id,status,master_buyer_pubkey) VALUES (?1,'waiting-payment','buyer')",
            )
            .bind(&input)
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query("UPDATE orders SET status = 'active' WHERE id = ?1")
                .bind(&input)
                .execute(&pool)
                .await
                .unwrap();
            assert!(outbox_rows(&pool)
                .await
                .iter()
                .any(|r| r.0 == expected && r.1 == "taken"));
        }
    }

    #[tokio::test]
    async fn trigger_master_fallback_and_link_filters() {
        let (pool, keys) = setup().await;
        link(&pool, &keys, "buyer", Some(1001), true).await;
        link(&pool, &keys, "seller", Some(1002), false).await;
        let id = uuid::Uuid::new_v4();
        // master buyer is NULL; buyer_pubkey is the fallback identity.
        sqlx::query(
            "INSERT INTO orders(id,status,buyer_pubkey,seller_pubkey)
             VALUES (?1,'waiting-payment','buyer','seller')",
        )
        .bind(&id.as_bytes()[..])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("UPDATE orders SET status = 'fiat-sent' WHERE id = ?1")
            .bind(&id.as_bytes()[..])
            .execute(&pool)
            .await
            .unwrap();
        let rows = outbox_rows(&pool).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, id.to_string());
        assert_eq!(rows[0].1, "fiat-sent");
    }

    #[tokio::test]
    async fn claim_reclaims_expired_lease_and_rejects_stale_token() {
        let (pool, _keys) = setup().await;
        let now = Utc::now().timestamp();
        sqlx::query(
            "INSERT INTO telegram_outbox(order_id,event,recipient_pubkey,chat_id,state,created_at)
             VALUES ('order-1','taken','buyer',1001,'pending',?1)",
        )
        .bind(now)
        .execute(&pool)
        .await
        .unwrap();
        let first = claim_one(&pool, now).await.unwrap().unwrap();
        assert!(claim_one(&pool, now).await.unwrap().is_none());
        sqlx::query("UPDATE telegram_outbox SET lease_until = ?1 WHERE order_id = 'order-1'")
            .bind(now - 1)
            .execute(&pool)
            .await
            .unwrap();
        let second = claim_one(&pool, now).await.unwrap().unwrap();
        assert_ne!(first.lease_token, second.lease_token);
        assert_eq!(second.attempts, 2);
        assert!(!finish_state(&pool, &first, "failed", "stale")
            .await
            .unwrap());
        assert!(finish_state(&pool, &second, "skipped", "reclaimed")
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn retryable_statuses_retry_and_4xx_fails() {
        for error in [None, Some(408), Some(429), Some(500), Some(503)] {
            let (pool, keys) = setup().await;
            link(&pool, &keys, "buyer", Some(1001), true).await;
            let id = uuid::Uuid::new_v4();
            order(
                &pool,
                id.as_bytes(),
                "waiting-payment",
                Some("buyer"),
                None,
                None,
            )
            .await;
            sqlx::query("UPDATE orders SET status = 'active' WHERE id = ?1")
                .bind(&id.as_bytes()[..])
                .execute(&pool)
                .await
                .unwrap();
            let mut send = move |_t: String, _c: i64, _x: String| async move {
                Err::<(), api::TelegramError>(api::TelegramError {
                    status: error,
                    description: "test".into(),
                    retry_after: if error == Some(429) { Some(1) } else { None },
                })
            };
            assert_eq!(
                process_one(&pool, &keys, &mut send).await.unwrap(),
                Some(ProcessOutcome::Retried)
            );
            assert_eq!(outbox_rows(&pool).await[0].2, "pending");
        }

        for status in [Some(400), Some(401), Some(403), Some(404)] {
            let (pool, keys) = setup().await;
            link(&pool, &keys, "buyer", Some(1001), true).await;
            let id = uuid::Uuid::new_v4();
            order(
                &pool,
                id.as_bytes(),
                "waiting-payment",
                Some("buyer"),
                None,
                None,
            )
            .await;
            sqlx::query("UPDATE orders SET status = 'active' WHERE id = ?1")
                .bind(&id.as_bytes()[..])
                .execute(&pool)
                .await
                .unwrap();
            let mut send = move |_t: String, _c: i64, _x: String| async move {
                Err::<(), api::TelegramError>(api::TelegramError {
                    status,
                    description: "permanent".into(),
                    retry_after: None,
                })
            };
            assert_eq!(
                process_one(&pool, &keys, &mut send).await.unwrap(),
                Some(ProcessOutcome::Failed)
            );
            assert_eq!(outbox_rows(&pool).await[0].2, "failed");
        }
    }

    #[tokio::test]
    async fn two_concurrent_claims_get_only_one_row() {
        let path =
            std::env::temp_dir().join(format!("mostro-outbox-{}.sqlite", uuid::Uuid::new_v4()));
        let url = format!("sqlite://{}?mode=rwc", path.display());
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE orders (
                id char(36) PRIMARY KEY NOT NULL,
                status varchar(10) NOT NULL,
                master_buyer_pubkey char(64),
                master_seller_pubkey char(64),
                buyer_pubkey char(64),
                seller_pubkey char(64),
                cashu_escrow_locked_at integer
            )",
        )
        .execute(&pool)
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
        sqlx::query(
            "CREATE TABLE telegram_notification (
                order_id TEXT NOT NULL,
                event TEXT NOT NULL,
                chat_id INTEGER NOT NULL,
                sent_at INTEGER NOT NULL,
                PRIMARY KEY (order_id, event, chat_id)
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        ensure_telegram_outbox_schema(&pool).await.unwrap();
        let keys = Keys::generate();
        link(&pool, &keys, "buyer", Some(1001), true).await;
        let id = uuid::Uuid::new_v4();
        order(
            &pool,
            id.as_bytes(),
            "waiting-payment",
            Some("buyer"),
            None,
            None,
        )
        .await;
        sqlx::query("UPDATE orders SET status = 'active' WHERE id = ?1")
            .bind(&id.as_bytes()[..])
            .execute(&pool)
            .await
            .unwrap();
        let now = Utc::now().timestamp();
        let (a, b) = tokio::join!(claim_one(&pool, now), claim_one(&pool, now));
        let claimed = [a.unwrap(), b.unwrap()]
            .into_iter()
            .filter(Option::is_some)
            .count();
        assert_eq!(claimed, 1);
        pool.close().await;
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn spawn_notify_order_is_wake_only() {
        let (pool, keys) = setup().await;
        let id = uuid::Uuid::new_v4();
        order(&pool, id.as_bytes(), "active", Some("buyer"), None, None).await;
        super::super::notify::spawn_notify_order(
            &pool,
            &keys,
            id.to_string(),
            super::super::notify::TradeEvent::Taken,
        );
        // No trigger fired because no status UPDATE occurred; the shim itself
        // never writes an outbox row and never calls the Telegram API.
        assert!(outbox_rows(&pool).await.is_empty());
    }
}
