//! Outbound Telegram notifications for trade events.
//!
//! Every send is gated twice: the user must have a linked `chat_id`, and the
//! `(order_id, event)` pair must not already have been sent (see
//! [`super::db::claim_notification`]). A Telegram failure releases the claim
//! and is logged — it never propagates into the trading path.

use std::collections::HashSet;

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
        let Some(chat_id) = link.chat_id else {
            continue;
        };
        if !seen_chats.insert(chat_id) {
            continue;
        }

        // Claim first: whoever wins this insert is the only sender.
        match db::claim_notification(pool, order_id, event.key(), chat_id).await {
            Ok(true) => {}
            Ok(false) => continue, // already delivered
            Err(e) => {
                warn!("telegram: cannot claim notification for order {order_id}: {e}");
                continue;
            }
        }

        let token = match crypto::decrypt(node_keys, &link.bot_token_enc) {
            Ok(t) => t,
            Err(e) => {
                warn!("telegram: cannot open token for order {order_id}: {e}");
                let _ = db::release_notification(pool, order_id, event.key()).await;
                continue;
            }
        };

        let text = format!(
            "{}\nOrder: {}\n\nOpen Satonero for details.",
            event.line(),
            &order_id[..order_id.len().min(8)]
        );

        match api::send_message(&token, chat_id, &text).await {
            Ok(()) => {
                sent += 1;
                info!("telegram: {event:?} delivered for order {order_id}");
            }
            Err(e) => {
                // Release so a later trade event on the same order can retry.
                let _ = db::release_notification(pool, order_id, event.key()).await;
                warn!("telegram: {event:?} not delivered for order {order_id}: {e}");
            }
        }
    }

    Ok(sent)
}
