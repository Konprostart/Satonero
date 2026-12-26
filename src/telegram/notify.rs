//! Outbound Telegram notifications for trade events.
//!
//! Every send is gated twice: the user must have a linked `chat_id`, and the
//! `(order_id, event, chat_id)` pair must not already have been sent (see
//! [`super::db::claim_notification`]). A Telegram failure releases that
//! recipient's claim and is logged — it never propagates into the trading path.

use std::collections::HashSet;
use std::future::Future;

use mostro_core::error::MostroError::{self};
use sqlx::{Pool, Sqlite};
use tracing::{info, warn};

use super::api;
use super::crypto;
use super::db;

/// Trade events worth a push. The payload text is deliberately coarse: the
/// order id and status only, never amounts, invoices or party keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TradeEvent {
    NewOrder,
    Taken,
    FiatSent,
    PaymentFailed,
    Success,
    Canceled,
    Dispute,
}

impl TradeEvent {
    pub fn key(self) -> &'static str {
        match self {
            TradeEvent::NewOrder => "new-order",
            TradeEvent::Taken => "taken",
            TradeEvent::FiatSent => "fiat-sent",
            TradeEvent::PaymentFailed => "payment-failed",
            TradeEvent::Success => "success",
            TradeEvent::Canceled => "canceled",
            TradeEvent::Dispute => "dispute",
        }
    }

    fn line(self) -> &'static str {
        match self {
            TradeEvent::NewOrder => "New order available",
            TradeEvent::Taken => "Your order was taken",
            TradeEvent::FiatSent => "Fiat marked as sent",
            TradeEvent::PaymentFailed => "Payment failed",
            TradeEvent::Success => "Trade completed",
            TradeEvent::Canceled => "Order canceled",
            TradeEvent::Dispute => "A dispute was opened",
        }
    }
}

/// Notifies every participant of `order_id` who has a linked bot.
///
/// Best-effort by design: nothing here may fail a trade. Errors are logged
/// without the token.
pub async fn notify_order(
    pool: &Pool<Sqlite>,
    node_keys: &nostr_sdk::prelude::Keys,
    order_id: &str,
    event: TradeEvent,
) -> Result<usize, MostroError> {
    notify_order_with(
        pool,
        node_keys,
        order_id,
        event,
        |token, chat_id, text| async move { api::send_message(&token, chat_id, &text).await },
    )
    .await
}

/// Schedules a best-effort notification pass without delaying the trade
/// handler that emitted the event.
///
/// Telegram calls can take up to the HTTP timeout per recipient; awaiting
/// them from a trading path would let a Telegram outage slow or block trades.
/// The spawned task logs every failure and never propagates an error into
/// trading.
pub fn spawn_notify_order(
    pool: &Pool<Sqlite>,
    node_keys: &nostr_sdk::prelude::Keys,
    order_id: impl Into<String>,
    event: TradeEvent,
) {
    let pool = pool.clone();
    let node_keys = node_keys.clone();
    let order_id = order_id.into();
    #[cfg(test)]
    test_capture::record(&order_id, event);
    tokio::spawn(async move {
        if let Err(e) = notify_order(&pool, &node_keys, &order_id, event).await {
            warn!("telegram: notification skipped for order {order_id}: {e}");
        }
    });
}

#[cfg(test)]
pub(crate) mod test_capture {
    //! Test-only recorder for `spawn_notify_order` call-sites. Production
    //! spawning and delivery are untouched; flow tests assert which event a
    //! handler dispatched without any Telegram network call.

    use super::TradeEvent;
    use std::sync::Mutex;

    static SPAWNED: Mutex<Vec<(String, TradeEvent)>> = Mutex::new(Vec::new());

    pub(crate) fn record(order_id: &str, event: TradeEvent) {
        SPAWNED.lock().unwrap().push((order_id.to_string(), event));
    }

    pub(crate) fn drain_for(order_id: &str) -> Vec<TradeEvent> {
        let mut spawned = SPAWNED.lock().unwrap();
        let matching: Vec<TradeEvent> = spawned
            .iter()
            .filter(|(id, _)| id == order_id)
            .map(|(_, event)| *event)
            .collect();
        spawned.retain(|(id, _)| id != order_id);
        matching
    }
}

/// Core notification loop with an injectable sender seam for tests. Production
/// passes `api::send_message`; tests pass a recorder without touching Telegram.
async fn notify_order_with<F, Fut>(
    pool: &Pool<Sqlite>,
    node_keys: &nostr_sdk::prelude::Keys,
    order_id: &str,
    event: TradeEvent,
    mut send: F,
) -> Result<usize, MostroError>
where
    F: FnMut(String, i64, String) -> Fut,
    Fut: Future<Output = Result<(), api::TelegramError>>,
{
    let identities = db::identity_for_order(pool, order_id).await?;
    if identities.is_empty() {
        return Ok(0);
    }

    // A user can be both sides in rare cases; never double-send to one chat.
    let mut seen_chats: HashSet<i64> = HashSet::new();
    let mut sent = 0usize;

    for identity in identities {
        let link = match db::get_link(pool, &identity).await {
            Ok(Some(l)) => l,
            Ok(None) => continue,
            Err(e) => {
                warn!("telegram: cannot read link for order {order_id}: {e}");
                continue;
            }
        };
        if link.state != "linked" {
            continue;
        }
        // The user's own switch: a linked bot with notifications turned off
        // must not receive trade events. The token and chat_id stay stored,
        // so turning it back on delivers again with no new pairing.
        if !link.notifications_enabled {
            continue;
        }
        let Some(chat_id) = link.chat_id else {
            continue;
        };
        if !seen_chats.insert(chat_id) {
            continue;
        }

        // Claim first: whoever wins this insert is the only sender for this
        // recipient and event. A second participant has a different chat_id
        // and therefore a different claim.
        match db::claim_notification(pool, order_id, event.key(), chat_id).await {
            Ok(true) => {}
            Ok(false) => continue, // already delivered to this chat
            Err(e) => {
                warn!("telegram: cannot claim notification for order {order_id}: {e}");
                continue;
            }
        }

        let token = match crypto::decrypt(node_keys, &link.bot_token_enc) {
            Ok(t) => t,
            Err(e) => {
                warn!("telegram: cannot open token for order {order_id}: {e}");
                let _ = db::release_notification(pool, order_id, event.key(), chat_id).await;
                continue;
            }
        };

        let text = format!(
            "{}\nOrder: {}\n\nOpen Satonero for details.",
            event.line(),
            &order_id[..order_id.len().min(8)]
        );

        match send(token, chat_id, text).await {
            Ok(()) => {
                sent += 1;
                info!("telegram: {event:?} delivered for order {order_id}");
            }
            Err(e) => {
                // Release only this recipient's claim so another participant's
                // successful claim is not erased and a retry can still deliver.
                let _ = db::release_notification(pool, order_id, event.key(), chat_id).await;
                warn!("telegram: {event:?} not delivered for order {order_id}: {e}");
            }
        }
    }

    Ok(sent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;
    use std::sync::{Arc, Mutex};

    async fn setup() -> (Pool<Sqlite>, nostr_sdk::prelude::Keys) {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE orders (
                id TEXT PRIMARY KEY,
                master_buyer_pubkey TEXT,
                master_seller_pubkey TEXT,
                buyer_pubkey TEXT,
                seller_pubkey TEXT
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
        sqlx::query(
            "INSERT INTO orders (id, master_buyer_pubkey, master_seller_pubkey, buyer_pubkey, seller_pubkey)
             VALUES ('order-1', 'buyer', 'seller', 'buyer', 'seller')",
        )
        .execute(&pool)
        .await
        .unwrap();

        let keys = nostr_sdk::prelude::Keys::generate();
        let expires = chrono::Utc::now().timestamp() + 600;
        for (identity, bot_id, chat_id) in [("buyer", 111, 1001_i64), ("seller", 222, 1002_i64)] {
            let token = crypto::encrypt(&keys, &format!("{bot_id}:test-token")).unwrap();
            db::upsert_link(
                &pool,
                identity,
                &token,
                &format!("bot{bot_id}"),
                bot_id,
                "hash",
                expires,
            )
            .await
            .unwrap();
            sqlx::query(
                "UPDATE telegram_link SET chat_id = ?2, state = 'linked', linked_at = ?3
                 WHERE master_pubkey = ?1",
            )
            .bind(identity)
            .bind(chat_id)
            .bind(chrono::Utc::now().timestamp())
            .execute(&pool)
            .await
            .unwrap();
        }
        (pool, keys)
    }

    #[tokio::test]
    async fn both_linked_participants_get_the_event_once() {
        let (pool, keys) = setup().await;
        let calls: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));

        let calls_for_send = calls.clone();
        let sent = notify_order_with(
            &pool,
            &keys,
            "order-1",
            TradeEvent::FiatSent,
            move |_token, chat_id, _text| {
                let calls = calls_for_send.clone();
                async move {
                    calls.lock().unwrap().push(chat_id);
                    Ok::<(), api::TelegramError>(())
                }
            },
        )
        .await
        .unwrap();

        let mut delivered = calls.lock().unwrap().clone();
        delivered.sort_unstable();
        assert_eq!(sent, 2);
        assert_eq!(delivered, vec![1001, 1002]);

        // Replaying the same event must not produce a second message for
        // either recipient.
        let calls_for_replay = calls.clone();
        let replayed = notify_order_with(
            &pool,
            &keys,
            "order-1",
            TradeEvent::FiatSent,
            move |_token, chat_id, _text| {
                let calls = calls_for_replay.clone();
                async move {
                    calls.lock().unwrap().push(chat_id);
                    Ok::<(), api::TelegramError>(())
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(replayed, 0);
        assert_eq!(calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn failed_send_releases_only_that_recipients_claim() {
        let (pool, keys) = setup().await;
        let calls: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
        let calls_for_send = calls.clone();
        let sent = notify_order_with(
            &pool,
            &keys,
            "order-1",
            TradeEvent::Canceled,
            move |_token, chat_id, _text| {
                let calls = calls_for_send.clone();
                async move {
                    calls.lock().unwrap().push(chat_id);
                    if chat_id == 1001 {
                        Err(api::TelegramError {
                            status: Some(500),
                            description: "temporary".into(),
                        })
                    } else {
                        Ok(())
                    }
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(sent, 1);
        let mut delivered = calls.lock().unwrap().clone();
        delivered.sort_unstable();
        assert_eq!(delivered, vec![1001, 1002]);

        // Buyer's failed claim was released; seller's successful claim stays.
        // A retry delivers only to the buyer.
        let calls_for_retry = calls.clone();
        let retried = notify_order_with(
            &pool,
            &keys,
            "order-1",
            TradeEvent::Canceled,
            move |_token, chat_id, _text| {
                let calls = calls_for_retry.clone();
                async move {
                    calls.lock().unwrap().push(chat_id);
                    Ok::<(), api::TelegramError>(())
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(retried, 1);
        assert_eq!(calls.lock().unwrap().last().copied(), Some(1001));
    }

    #[tokio::test]
    async fn notifications_off_skips_only_that_user() {
        let (pool, keys) = setup().await;
        // Buyer turned notifications off; seller left them on.
        assert!(db::set_notifications_enabled(&pool, "buyer", false)
            .await
            .unwrap());
        let calls: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
        let calls_for_send = calls.clone();
        let sent = notify_order_with(
            &pool,
            &keys,
            "order-1",
            TradeEvent::NewOrder,
            move |_token, chat_id, _text| {
                let calls = calls_for_send.clone();
                async move {
                    calls.lock().unwrap().push(chat_id);
                    Ok::<(), api::TelegramError>(())
                }
            },
        )
        .await
        .unwrap();

        assert_eq!(sent, 1);
        assert_eq!(calls.lock().unwrap().clone(), vec![1002]);
        // The disabled link still exists with its token and chat_id intact.
        let buyer = db::get_link(&pool, "buyer").await.unwrap().unwrap();
        assert!(!buyer.notifications_enabled);
        assert_eq!(buyer.chat_id, Some(1001));
        assert_eq!(buyer.state, "linked");
    }

    #[tokio::test]
    async fn re_enabling_delivers_again_with_no_new_pairing() {
        let (pool, keys) = setup().await;
        assert!(db::set_notifications_enabled(&pool, "buyer", false)
            .await
            .unwrap());
        assert!(db::set_notifications_enabled(&pool, "buyer", true)
            .await
            .unwrap());

        // No /start, no connect: the same bound chat receives the next event.
        let calls: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
        let calls_for_send = calls.clone();
        let sent = notify_order_with(
            &pool,
            &keys,
            "order-1",
            TradeEvent::NewOrder,
            move |_token, chat_id, _text| {
                let calls = calls_for_send.clone();
                async move {
                    calls.lock().unwrap().push(chat_id);
                    Ok::<(), api::TelegramError>(())
                }
            },
        )
        .await
        .unwrap();

        let mut delivered = calls.lock().unwrap().clone();
        delivered.sort_unstable();
        assert_eq!(sent, 2);
        assert_eq!(delivered, vec![1001, 1002]);
    }

    #[tokio::test]
    async fn all_disabled_sends_nothing_and_never_fails() {
        let (pool, keys) = setup().await;
        for who in ["buyer", "seller"] {
            assert!(db::set_notifications_enabled(&pool, who, false)
                .await
                .unwrap());
        }
        let calls: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
        let calls_for_send = calls.clone();
        let sent = notify_order_with(
            &pool,
            &keys,
            "order-1",
            TradeEvent::Dispute,
            move |_token, chat_id, _text| {
                let calls = calls_for_send.clone();
                async move {
                    calls.lock().unwrap().push(chat_id);
                    Ok::<(), api::TelegramError>(())
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(sent, 0);
        assert!(calls.lock().unwrap().is_empty());
    }

    /// Production stores `orders.id` as a 16-byte UUID BLOB. A synthetic order
    /// in that exact shape must still flow through the real notification
    /// pipeline (identity lookup, claim, token decrypt, sender).
    #[tokio::test]
    async fn blob_uuid_order_flows_through_the_notification_pipeline() {
        let (pool, keys) = setup().await;
        let order_id = uuid::Uuid::new_v4();
        sqlx::query(
            "INSERT INTO orders (id, master_buyer_pubkey, master_seller_pubkey)
             VALUES (?1, 'buyer', 'seller')",
        )
        .bind(order_id)
        .execute(&pool)
        .await
        .unwrap();
        let stored: String = sqlx::query_scalar("SELECT typeof(id) FROM orders WHERE id = ?1")
            .bind(order_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored, "blob");

        let calls: Arc<Mutex<Vec<(i64, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let calls_for_send = calls.clone();
        let sent = notify_order_with(
            &pool,
            &keys,
            &order_id.to_string(),
            TradeEvent::Taken,
            move |_token, chat_id, text| {
                let calls = calls_for_send.clone();
                async move {
                    calls.lock().unwrap().push((chat_id, text));
                    Ok::<(), api::TelegramError>(())
                }
            },
        )
        .await
        .unwrap();

        let delivered = calls.lock().unwrap().clone();
        assert_eq!(sent, 2);
        assert_eq!(delivered.len(), 2);
        for (_chat_id, text) in delivered {
            assert!(text.contains("Your order was taken"));
            assert!(text.contains(&order_id.to_string()[..8]));
        }
    }
}
