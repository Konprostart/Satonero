use crate::app::context::AppContext;
use crate::app::fiat_sent::cashu_escrow_locktime;
use crate::cashu::CashuClient;
use crate::util::{enqueue_order_msg, update_order_event};
use mostro_core::db::Crud;
use mostro_core::prelude::*;
use sqlx::Row;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

/// One pass of the Cashu redeem watcher.
///
/// Only `SettledHoldInvoice` Cashu orders are considered. The watcher marks an
/// order `Success` when every escrow proof is reported `Spent` by the mint
/// **before** the seller-recovery locktime, which means the buyer redeemed the
/// token (the seller cannot reclaim it yet). A guarded UPDATE prevents a
/// duplicate transition.
pub async fn watch_once(ctx: &AppContext) {
    if !crate::config::Settings::is_cashu_enabled() {
        return;
    }
    let pool = ctx.pool();
    let my_keys = ctx.keys();

    let rows = match sqlx::query(
        "SELECT id, cashu_escrow_token, cashu_mint_url \
         FROM orders WHERE status = ? AND cashu_mint_url IS NOT NULL",
    )
    .bind(Status::SettledHoldInvoice.to_string())
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            tracing::warn!("cashu watch: failed to load orders: {e}");
            return;
        }
    };

    for row in rows {
        let order_id: uuid::Uuid = match row.try_get("id") {
            Ok(id) => id,
            Err(_) => continue,
        };
        let token: Option<String> = row.try_get("cashu_escrow_token").ok();
        let mint_url: Option<String> = row.try_get("cashu_mint_url").ok();
        let (Some(token), Some(mint_url)) = (token, mint_url) else {
            continue;
        };

        // The seller can reclaim the funds once the locktime passes, so a
        // spent proof after that point is not proof of a buyer redeem.
        let locktime = match cashu_escrow_locktime(&token) {
            Ok(value) => value,
            Err(_) => continue,
        };
        let now = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_secs(),
            Err(_) => continue,
        };
        if now >= locktime {
            continue;
        }

        let parsed_token = match cdk::nuts::Token::from_str(&token) {
            Ok(token) => token,
            Err(_) => continue,
        };
        let ys: Vec<cdk::nuts::PublicKey> = parsed_token
            .token_secrets()
            .iter()
            .filter_map(|secret| cdk::dhke::hash_to_curve(secret.as_bytes()).ok())
            .collect();
        if ys.len() != parsed_token.token_secrets().len() || ys.is_empty() {
            continue;
        }

        let client = match CashuClient::connect(&mint_url).await {
            Ok(client) => client,
            Err(_) => continue,
        };
        let states = match client.check_state(ys).await {
            Ok(states) => states,
            Err(_) => continue,
        };
        if states.states.len() != parsed_token.token_secrets().len() {
            continue;
        }
        if !states
            .states
            .iter()
            .all(|state| state.state == cdk::nuts::State::Spent)
        {
            continue;
        }

        let order = match Order::by_id(pool, order_id).await {
            Ok(Some(order)) => order,
            _ => continue,
        };
        if order.status != Status::SettledHoldInvoice.to_string() {
            continue;
        }
        let buyer_pubkey = match order.get_buyer_pubkey() {
            Ok(pubkey) => pubkey,
            Err(_) => continue,
        };

        let order_updated = match update_order_event(my_keys, Status::Success, &order).await {
            Ok(updated) => updated,
            Err(_) => continue,
        };
        let result =
            sqlx::query("UPDATE orders SET status = ?, event_id = ? WHERE id = ? AND status = ?")
                .bind(&order_updated.status)
                .bind(&order_updated.event_id)
                .bind(order_updated.id)
                .bind(Status::SettledHoldInvoice.to_string())
                .execute(pool)
                .await;

        if let Ok(result) = result {
            if result.rows_affected() > 0 {
                enqueue_order_msg(
                    None,
                    Some(order.id),
                    Action::PurchaseCompleted,
                    None,
                    buyer_pubkey,
                    None,
                )
                .await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::context::test_utils::{test_settings, TestContextBuilder};
    use sqlx::SqlitePool;
    use std::sync::Arc;

    #[tokio::test]
    async fn watch_once_does_not_panic_on_empty_database() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!().run(&pool).await.unwrap();
        let ctx = TestContextBuilder::new()
            .with_pool(Arc::new(pool))
            .with_settings(test_settings())
            .build();
        watch_once(&ctx).await;
    }
}
