use crate::app::bond;
use crate::app::context::AppContext;
use crate::app::dispute::close_dispute_after_resolution;
use crate::escrow::EscrowBackend;
use crate::lightning::invoice::{decode_invoice, validate_payout_invoice};
use crate::lightning::{
    claim_payout_slot, LndConnector, PaymentLookup, PaymentMessage, PayoutCaps, PayoutGateReason,
    SlotVerdict, PAYOUT_SEND_PAYMENT_TIMEOUT,
};
use crate::lnurl::resolv_ln_address;
use crate::nip33::{new_order_event_with_created_at, order_to_tags};
use crate::util::{
    bytes_to_string, enqueue_order_msg, get_order, mark_orderbook_publish_failed,
    monotonic_order_event_timestamp, settle_seller_hold_invoice, update_order_event,
};
use crate::Result;
use bitcoin::hashes::hex::FromHex;

use fedimint_tonic_lnd::lnrpc::payment::PaymentStatus;
use lnurl::lightning_address::LightningAddress;
use lnurl::lnurl::LnUrl;
use mostro_core::db::Crud;
use mostro_core::prelude::*;
use nostr_sdk::prelude::*;
use sqlx::{Pool, Sqlite};
use std::cmp::Ordering;
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::mpsc::channel;
use tokio::sync::Semaphore;
use tokio::time::timeout;
use tracing::{info, warn};

/// Escalation step of the buyer payout routing fee cap for `no_route_streak`
/// consecutive no-route failures (`0` → step `1`, the plain cap) (#1163).
fn escalation_step(no_route_streak: i64) -> u32 {
    u32::try_from(no_route_streak)
        .unwrap_or(0)
        .saturating_add(1)
}

/// Routing fee cap, in sats, for the next payout of `amount` sats to the
/// buyer of `order_id`, after `streak` consecutive no-route failures
/// ([`escalation_step`]). Bond payouts and the dev fee never escalate: they
/// keep [`crate::lightning::routing_fee_cap_sats`].
fn buyer_payout_fee_cap_for_streak(
    ctx: &AppContext,
    order_id: uuid::Uuid,
    amount: i64,
    streak: i64,
) -> i64 {
    let attempt = escalation_step(streak);
    let cap =
        crate::lightning::routing_fee_cap_for_attempt(amount, &ctx.settings().mostro, attempt);
    if attempt > 1 {
        info!(
            "Order {order_id}: payout after {streak} consecutive no-route failure(s); routing fee cap raised to {cap} sats"
        );
    }
    cap
}

/// Whether a failed record a lookup returned (`record_ns`, its
/// [`crate::lightning::payment_record_created_ns`]) is this attempt's, given
/// the record the order's last release accounted for (`accounted_ns`,
/// [`crate::db::payout_failed_record_ns`]). A lookup by hash can return an
/// earlier attempt's failure: LND refuses an expired invoice before it
/// records a new attempt, so the old record is what it finds (CodeRabbit
/// review on #1167). Such a record must not raise the next cap or count in
/// the health window a second time.
///
/// LND replaces the record when it accepts a new payment for the hash, so
/// the same value is the same record, whatever the clocks say: the two
/// values are both LND's, compared for equality, and mostrod's clock takes no
/// part. Comparing the record's time with the claim's failed both ways: a
/// retry started in the second the old record resolved in took it as its
/// own, and an LND clock behind mostrod's made a fresh failure look old.
///
/// A record no release accounted for is this attempt's, also when it is in
/// fact older: a failure LND reached after reconciliation gave the payment up
/// as unknown was never counted with its reason. Without either value nothing
/// tells them apart, and the record is taken as this attempt's: that extends
/// the streak by one bounded step at most, where the opposite guess would
/// send a real no-route failure back to the first cap.
fn failure_is_this_attempts(record_ns: Option<i64>, accounted_ns: Option<i64>) -> bool {
    match (record_ns, accounted_ns) {
        (Some(record_ns), Some(accounted_ns)) => record_ns != accounted_ns,
        _ => true,
    }
}

/// [`failure_is_this_attempts`] for the failed record a lookup returned for
/// `order_id`. Read while the caller's claim is held or observed: only the
/// release of that claim writes the value, and the caller's own release is
/// guarded by it. On a failed read the caller keeps the claim, for
/// reconciliation to compare again: assuming a new failure could count the
/// same one twice.
async fn looked_up_failure_is_this_attempts(
    pool: &Pool<Sqlite>,
    order_id: uuid::Uuid,
    record_ns: Option<i64>,
) -> Result<bool, MostroError> {
    let accounted_ns = crate::db::payout_failed_record_ns(pool, order_id).await?;
    Ok(failure_is_this_attempts(record_ns, accounted_ns))
}

/// Cap on concurrently running payout send tasks. Since `do_payment` returns
/// right after claiming, the scheduler retry loop can fan a backlog of N
/// failed payouts into N background tasks; this semaphore makes the sends
/// queue instead of fanning out. It bounds concurrent *payment streams*, NOT
/// LND connections: `LndConnector::new()` runs before the claim (a connect
/// blip must never leave a marker set), so a backlog still opens N
/// connections that sit idle while queued — a deliberate trade for the
/// fail-fast-before-claim property.
///
/// The queue puts an unbounded wait between the claim and the send, with two
/// hazards, both closed by `touch_order_payout_claim`:
/// - **double payout**: reconciliation re-arms the claim and the buyer
///   supplies a fresh invoice under a *different* hash — a case neither the
///   pre-send duplicate guard nor LND's duplicate rejection can catch.
///   Closed by the revalidating touch right after the permit: a task whose
///   claim was re-armed or replaced while it queued drops its send.
/// - **spurious failure**: a queued-but-never-sent payout ages past the
///   reconcile grace window and is re-armed as failed, burning the buyer's
///   retry budget and eventually re-prompting for an invoice that was never
///   needed. Closed by the heartbeat touch while waiting (see
///   [`PAYOUT_QUEUE_HEARTBEAT`]), which keeps the claim younger than grace.
///
/// Fixed for now; could become a settings knob later.
static PAYOUT_DISPATCH_SEMAPHORE: Semaphore = Semaphore::const_new(8);

/// Refresh cadence for a payout claim while its task waits for a send
/// permit. Derived from — and strictly below — the reconciler's minimum
/// grace window, so a queued claim is always re-stamped before it becomes
/// eligible for reconciliation.
const PAYOUT_QUEUE_HEARTBEAT: Duration =
    Duration::from_secs(crate::scheduler::MIN_GRACE_SECS as u64 * 2 / 3);

/// How many times a claim heartbeat retries a failed write before giving the
/// dispatch up, and the delay it starts from (doubling each time, so five
/// attempts span ~1.5s — comfortably inside the reconcile grace window).
///
/// SQLite answers a contended write with `SQLITE_BUSY`, and the slot gate
/// makes contention routine: a payout can be gated for as long as an abusive
/// payee holds its HTLCs, heartbeating all the while alongside every other
/// gated payout and the reconciler. Treating that as fatal would drop a
/// perfectly healthy payout, let reconciliation re-arm it as failed, and burn
/// the buyer's retry budget over a lock that cleared in milliseconds — the
/// exact outcome "a gated payout is delayed, not lost" promises not to have.
const PAYOUT_HEARTBEAT_ATTEMPTS: u32 = 8;
const PAYOUT_HEARTBEAT_BACKOFF: Duration = Duration::from_millis(100);
/// Ceiling on one backoff step, so eight attempts span ~10s rather than
/// doubling into the reconcile grace window (`MIN_GRACE_SECS`, 30s).
const PAYOUT_HEARTBEAT_MAX_BACKOFF: Duration = Duration::from_secs(2);

/// What a claim heartbeat found.
enum ClaimHeartbeat {
    /// The claim is still ours, re-stamped at this timestamp.
    Refreshed(i64),
    /// Reconciliation re-armed or replaced the claim: a newer payout owns
    /// this order and this dispatch must not go out.
    Lost,
    /// The claim could not be written after [`PAYOUT_HEARTBEAT_ATTEMPTS`]
    /// tries (~10s, still inside the reconcile grace window). The marker is
    /// kept, so reconciliation can still resolve it.
    Unwritable(MostroError),
}

/// Re-stamp a payout claim, retrying a failed write before giving up.
///
/// Only a write that keeps failing ends the dispatch; `Ok(None)` — the claim
/// genuinely no longer ours — ends it immediately, because retrying that
/// would send a payout a newer claim has superseded.
async fn heartbeat_payout_claim(
    ctx: &AppContext,
    order_id: uuid::Uuid,
    payout_hash: &str,
    payout_claimed_at: i64,
) -> ClaimHeartbeat {
    let mut backoff = PAYOUT_HEARTBEAT_BACKOFF;
    let mut last_error = None;
    for attempt in 1..=PAYOUT_HEARTBEAT_ATTEMPTS {
        match crate::db::touch_order_payout_claim(
            ctx.pool(),
            order_id,
            payout_hash,
            Some(payout_claimed_at),
        )
        .await
        {
            Ok(Some(refreshed_at)) => return ClaimHeartbeat::Refreshed(refreshed_at),
            Ok(None) => return ClaimHeartbeat::Lost,
            Err(e) => {
                if attempt < PAYOUT_HEARTBEAT_ATTEMPTS {
                    warn!(
                        "Order {order_id}: payout claim heartbeat attempt {attempt} failed ({e}); retrying in {backoff:?}"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(PAYOUT_HEARTBEAT_MAX_BACKOFF);
                }
                last_error = Some(e);
            }
        }
    }
    ClaimHeartbeat::Unwritable(last_error.unwrap_or_else(|| {
        MostroInternalErr(ServiceError::DbAccessError(
            "claim heartbeat exhausted its attempts".to_string(),
        ))
    }))
}

/// Run [`check_failure_retries`] and surface bookkeeping failures instead of
/// silently dropping them. On success, preserves the existing retry-count log.
///
/// While our own Lightning node cannot pay (not synced to chain, or not
/// reachable — `ctx.lnd_sync()`), the failure is not the buyer's: it is
/// recorded without consuming a payment attempt and without notifying the
/// buyer, and `job_retry_failed_payments` pays the order once the node
/// recovers (#1063). Before this, three failed retries during an LND stall
/// sent the buyer an `add-invoice` for a payment that was never theirs to fix.
///
/// `attempt_started_at` is when the failed payment was sent (or claimed),
/// when known: a failure that arrives after LND recovered is still not
/// counted if payments were deferred at any moment since then.
/// Whether the failed payout of an order was our own node's fault (it could
/// not pay: LND not synced to chain or not reachable), so the failure must be
/// deferred rather than counted as a payment attempt (#1063).
///
/// `attempt_started_at` is the unix time the payout was sent, when known: a
/// failure that arrives after LND recovered is still not counted if payments
/// were deferred at any moment since then. `None` asks whether payments are
/// deferred now.
///
/// The caller uses this to keep the deferral out of the payout failure write
/// too: a deferred failure must not raise the no-route streak or record the
/// failure record as accounted for (#1163/#1167).
fn payout_failure_is_ours(ctx: &AppContext, attempt_started_at: Option<i64>) -> bool {
    let now = chrono::Utc::now().timestamp();
    let snapshot = ctx.lnd_sync().snapshot();
    match attempt_started_at {
        Some(started_at) => snapshot.deferred_since(started_at, now),
        None => snapshot.defers_outgoing_payments(now),
    }
}

async fn check_failure_retries_or_log(
    ctx: &AppContext,
    order: &Order,
    request_id: Option<u64>,
    attempt_started_at: Option<i64>,
) {
    if payout_failure_is_ours(ctx, attempt_started_at) {
        warn!(
            "Order id {}: payout failed while LND is not synced to chain or not reachable; \
             not counting it as a payment attempt",
            order.id
        );
        if let Err(e) = defer_payout_durably(ctx.pool(), order.id).await {
            tracing::error!(
                "Order id {}: could not record the deferred payout: {e}",
                order.id
            );
        }
        return;
    }
    match check_failure_retries(ctx, order, request_id).await {
        Ok(failed_payment) => {
            info!(
                "Order id {} has {} failed payments retries",
                failed_payment.id, failed_payment.payment_attempts
            );
        }
        Err(e) => {
            warn!(
                "Order id {}: check_failure_retries failed: {:?}",
                order.id, e
            );
        }
    }
}

/// Check if order has failed payment retries
pub async fn check_failure_retries(
    ctx: &AppContext,
    order: &Order,
    request_id: Option<u64>,
) -> Result<Order, MostroError> {
    let mut order = order.clone();

    let pool = ctx.pool();

    // Get max number of retries
    let ln_settings = &ctx.settings().lightning;
    let retries_number = ln_settings.payment_attempts as i64;

    let is_first_failure = order.payment_attempts == 0;

    // Count payment retries up to limit
    order.count_failed_payment(retries_number);

    // Persist before anything that can fail. The flag is what keeps a settled
    // order selectable by `find_failed_payment`, so it must not depend on the
    // notification path below succeeding: resolving the buyer pubkey, and the
    // three payload checks in the retries-exhausted branch, all return early.
    // An order reaching here with an unusable buyer key would otherwise end up
    // with neither the flag nor a payout marker — invisible to every recovery
    // job, exactly the state this bookkeeping exists to prevent. Writing first
    // also means the buyer is never told about a failure that was not stored.
    //
    // Only the payment-retry fields, to avoid overwriting fields modified by
    // concurrent processes (dev_fee_paid, dev_fee_payment_hash, status, etc.)
    sqlx::query("UPDATE orders SET failed_payment = ?, payment_attempts = ? WHERE id = ?")
        .bind(order.failed_payment)
        .bind(order.payment_attempts)
        .bind(order.id)
        .execute(pool)
        .await
        .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;

    let buyer_pubkey = order.get_buyer_pubkey().map_err(MostroInternalErr)?;

    // Only send notification on first failure
    if is_first_failure {
        // Create payment failed payload with retry configuration
        let payment_failed_info = PaymentFailedInfo {
            payment_attempts: ln_settings.payment_attempts.saturating_sub(1),
            payment_retries_interval: ln_settings.payment_retries_interval,
        };

        enqueue_order_msg(
            request_id,
            Some(order.id),
            Action::PaymentFailed,
            Some(Payload::PaymentFailed(payment_failed_info)),
            buyer_pubkey,
            None,
        )
        .await;
    } else if order.payment_attempts >= retries_number {
        // Clone order
        let mut order_payment_failed = order.clone();
        // Update amount notified to the buyer (only Mostro fee, not dev fee)
        order_payment_failed.amount = order_payment_failed.amount.saturating_sub(order.fee);
        if order_payment_failed.amount <= 0 {
            return Err(MostroCantDo(CantDoReason::InvalidAmount));
        }
        // Check errors
        if mostro_core::order::Kind::from_str(&order.kind).is_err() {
            return Err(MostroCantDo(CantDoReason::InvalidOrderKind));
        }
        // Check status
        if order_payment_failed.get_order_status().is_err() {
            return Err(MostroInternalErr(ServiceError::InvalidOrderStatus));
        }

        // Send message to buyer indicating payment failed
        enqueue_order_msg(
            request_id,
            Some(order.id),
            Action::AddInvoice,
            Some(Payload::Order(SmallOrder::from(
                order_payment_failed.clone(),
            ))),
            buyer_pubkey,
            None,
        )
        .await;
    }

    Ok(order)
}

/// Handles the release action for an order, managing the release of funds and subsequent order flow.
///
/// This function is responsible for processing the release of funds in a trade, which is a critical
/// step in the order lifecycle. It verifies the seller's identity, manages the settlement of hold
/// invoices, and coordinates the creation of child orders for range orders. The function also
/// handles notifications to both buyer and seller about the release status.
///
/// # Arguments
///
/// * `ctx` - Application context containing the database pool and other dependencies
/// * `msg` - The message containing the release request and associated metadata
/// * `event` - The unwrapped gift event containing the seller's signature and verification data
/// * `my_keys` - The Mostro node's keys used for signing events and messages
/// * `escrow` - Escrow backend used to settle the held funds (Lightning
///   hold-invoice pass-through today; see `crate::escrow`)
///
/// # Returns
///
/// Returns a `Result<(), MostroError>` where:
/// * `Ok(())` indicates successful release of funds and order processing
/// * `Err(MostroError)` indicates an error occurred during the process
///
/// # Flow
///
/// 1. Validates the request:
///    - Verifies the seller's identity matches the order
///    - Checks if the order status allows for release
///
/// 2. Processes the release:
///    - Settles the seller's hold invoice
///    - Updates the order status to SettledHoldInvoice
///    - Notifies the buyer about the release
///
/// 3. Handles child orders (for range orders):
///    - Creates and processes child orders if applicable
///    - Sends notifications to next traders in the sequence
///
/// 4. Sends notifications:
///    - Notifies seller about hold invoice settlement
///    - Requests rating from seller
///    - Initiates payment to buyer
///
/// # Errors
///
/// This function may return the following errors:
/// * `MostroCantDo(CantDoReason::InvalidPeer)` - If the seller's identity doesn't match
/// * `MostroCantDo(CantDoReason::NotAllowedByStatus)` - If the order status doesn't allow release
/// * `MostroInternalErr(ServiceError::DbAccessError)` - If database operations fail
/// * `MostroInternalErr(ServiceError::NostrError)` - If there are issues with Nostr operations
/// * `MostroInternalErr(ServiceError::InvoiceInvalidError)` - If there are issues with the invoice
///
/// # Security Considerations
///
/// * Only the seller can release funds for their order
/// * The seller's identity is verified through the event signature
/// * Hold invoices are settled only after proper verification
pub async fn release_action(
    ctx: &AppContext,
    msg: Message,
    event: &UnwrappedMessage,
    my_keys: &Keys,
    escrow: &mut dyn EscrowBackend,
) -> Result<(), MostroError> {
    let pool = ctx.pool();
    // Get request id
    let request_id = msg.get_inner_message_kind().request_id;
    // Get order
    let mut order = get_order(&msg, pool).await?;
    // Get seller pubkey hex
    let seller_pubkey = order.get_seller_pubkey().map_err(MostroInternalErr)?;
    // We send a message to buyer indicating seller released funds
    let buyer_pubkey = order.get_buyer_pubkey().map_err(MostroInternalErr)?;

    // Check if the pubkey is the seller pubkey - Only the seller can release funds
    if seller_pubkey != event.sender {
        return Err(MostroCantDo(CantDoReason::InvalidPeer));
    }

    // Cashu Track B (step 2): seller releases a Cashu escrow. No Lightning
    // settle, invoice or LND state is touched; the buyer redeems the token
    // directly and the daemon only advances the status. Seller-recovery and
    // anti-reuse (Track A) stay untouched.
    if order.cashu_mint_url.is_some() {
        if order.check_status(Status::FiatSent).is_err() {
            return Err(MostroCantDo(CantDoReason::NotAllowedByStatus));
        }

        order = update_order_event(my_keys, Status::SettledHoldInvoice, &order)
            .await
            .map_err(|e| MostroInternalErr(ServiceError::NostrError(e.to_string())))?;

        let result =
            sqlx::query("UPDATE orders SET status = ?, event_id = ? WHERE id = ? AND status = ?")
                .bind(&order.status)
                .bind(&order.event_id)
                .bind(order.id)
                .bind(Status::FiatSent.to_string())
                .execute(pool)
                .await
                .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;

        if result.rows_affected() == 0 {
            return Ok(());
        }

        enqueue_order_msg(
            None,
            Some(order.id),
            Action::Released,
            None,
            buyer_pubkey,
            None,
        )
        .await;
        return Ok(());
    }

    // Check if order is in status fiat sent or dispute
    if order.check_status(Status::FiatSent).is_err() && order.check_status(Status::Dispute).is_err()
    {
        return Err(MostroCantDo(CantDoReason::NotAllowedByStatus));
    }

    // Get next trade key
    let next_trade = msg
        .get_inner_message_kind()
        .get_next_trade_key()
        .map_err(MostroInternalErr)?;

    // Settle seller hold invoice
    settle_seller_hold_invoice(event, escrow, Action::Released, false, &order).await?;
    // Update order event with status SettledHoldInvoice
    order = update_order_event(my_keys, Status::SettledHoldInvoice, &order)
        .await
        .map_err(|e| MostroInternalErr(ServiceError::NostrError(e.to_string())))?;

    // Persist the status change to DB before calling do_payment.
    // do_payment spawns async tasks that capture an Order copy; without this
    // explicit write the settled-hold-invoice status only lived in memory and
    // was persisted as a side-effect of the full-row writes in
    // check_failure_retries / payment_success (now replaced by targeted updates).
    let result = sqlx::query(
        "UPDATE orders SET status = ?, event_id = ?, hold_settled_at = ? \
             WHERE id = ? AND status IN (?, ?)",
    )
    .bind(&order.status)
    .bind(&order.event_id)
    .bind(chrono::Utc::now().timestamp())
    .bind(order.id)
    .bind(Status::FiatSent.to_string())
    .bind(Status::Dispute.to_string())
    .execute(pool)
    .await
    .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;

    // The DB UPDATE can lose to the settlement callback
    // (`hold_invoice_settlement`): LND's SETTLED replay may land between our
    // `settle_seller_hold_invoice` call and this UPDATE, and the callback
    // performs the very same transition itself (status settle-hold-invoice +
    // hold_settled_at + payout_payment_hash, guarded on the pre-settlement
    // state) before we do. In that case it also enqueued `Released` and
    // started `do_payment`; everything *else* in the release (dispute close,
    // child order, bonds, seller notices) is still ours to do — returning
    // here would silently drop it.
    //
    // So a failed CAS is not automatically "somebody else finished": only
    // when the row matches the callback's shape — `settled-hold-invoice` and
    // the payout hash of *our* buyer invoice — is the callback the winner.
    // Any other status (cancelled, a finished trade, another payout's hash)
    // still means the order is no longer ours to release.
    let won_by_callback = if result.rows_affected() == 0 {
        let settled_hash = order
            .buyer_invoice
            .as_deref()
            .and_then(|invoice| decode_invoice(invoice).ok())
            .map(|invoice| bytes_to_string(invoice.payment_hash().as_ref()));
        let row: Option<(String, Option<String>)> =
            sqlx::query_as("SELECT status, payout_payment_hash FROM orders WHERE id = ?")
                .bind(order.id)
                .fetch_optional(pool)
                .await
                .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;
        // Only the row that already reached `settled-hold-invoice` with the
        // payout hash of *our* buyer invoice is the callback's shape: the
        // callback (or a concurrent release) made the transition, so this
        // release still owns the rest of the work (only the parts the
        // callback already did — `Released`, `do_payment` — are skipped
        // below). Any other status, or a missing/different hash, means the
        // order is no longer ours to release.
        matches!(
            &row,
            Some((status, Some(hash)))
                if *status == Status::SettledHoldInvoice.to_string()
                    && settled_hash.as_deref() == Some(hash.as_str())
        )
    } else {
        false
    };

    if result.rows_affected() == 0 && !won_by_callback {
        tracing::warn!(
            "Order {} not transitioned to settled-hold-invoice: status changed concurrently",
            order.id
        );
        return Ok(());
    }

    // If there was an active dispute on this order, close it since the seller
    // released the funds, resolving the situation. `Released`, not `Settled`:
    // the outcome is the same for the buyer, but `Settled` is what a solver's
    // `admin-settle` writes, and keeping the two apart is what lets anyone
    // reading the dispute tell a trade the users resolved themselves from
    // one a solver decided.
    close_dispute_after_resolution(ctx, &order, DisputeStatus::Released, my_keys, "release").await;

    if !won_by_callback {
        // The callback already sent `Released` for the buyer when it won the
        // transition; sending it twice would duplicate the notice.
        enqueue_order_msg(
            None,
            Some(order.id),
            Action::Released,
            None,
            buyer_pubkey,
            None,
        )
        .await;
    }

    // Handle child order for range orders. A spawned remainder means the
    // range continues, so the maker stays committed and its bond stays
    // `Locked`. No remainder means the range is fully consumed (or this was
    // a fixed-amount order) — resolve the maker bond at close (Phase 6
    // settle-at-close, or the Phase 5 release for a non-range maker bond).
    match get_child_order(ctx, order.clone(), my_keys).await {
        Ok((Some(child_order), Some(event))) => {
            let child_order_id = child_order.id;
            // The hold invoice is already settled at this point, so a child
            // failure must never abort the release: skip the remainder,
            // resolve the maker bond and continue to the buyer payout. The
            // child order is persisted before its event is published so a
            // persistence failure never leaves a ghost order on the book.
            match handle_child_order(child_order, &order, next_trade, ctx.pool(), request_id).await
            {
                Ok(()) => {
                    let client = ctx.nostr_client();
                    // A per-relay rejection resolves to `Ok` with the
                    // refusing relays in `output.failed`; both that and a
                    // full send error leave the book divergent somewhere,
                    // so queue the child for the reconciler.
                    match client.send_event(&event).await {
                        Ok(output) if output.failed.is_empty() => {}
                        Ok(output) => {
                            tracing::warn!(
                                "child order event rejected by {} relay(s) for order id: {}: {:?}; queued for republish by the orderbook reconciler",
                                output.failed.len(),
                                child_order_id,
                                output.failed
                            );
                            mark_orderbook_publish_failed(child_order_id);
                        }
                        Err(_) => {
                            tracing::warn!("Failed sending child order event for order id: {}; queued for republish by the orderbook reconciler", child_order_id);
                            mark_orderbook_publish_failed(child_order_id);
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        order_id = %order.id,
                        error = %e,
                        "handle_child_order failed (e.g. Release without NextTrade); skipping remainder, resolving maker bond and continuing with buyer payout"
                    );
                    bond::resolve_range_maker_bond_at_close_or_warn(pool, &order, "release_action")
                        .await;
                }
            }
        }
        Ok(_) => {
            bond::resolve_range_maker_bond_at_close_or_warn(pool, &order, "release_action").await;
        }
        Err(e) => {
            // `get_child_order` only *computes* the remainder (it neither
            // persists nor publishes a child), so on error no remainder
            // exists on the book — the range has effectively ended. Resolve
            // the maker bond at close rather than leaving it Locked until
            // the LND CLTV safety net. (mostro does not retry child-order
            // creation anywhere; the lost remainder is a pre-existing
            // limitation, logged here.)
            tracing::warn!(
                order_id = %order.id,
                error = %e,
                "get_child_order failed; resolving maker bond at close (no remainder was created)"
            );
            bond::resolve_range_maker_bond_at_close_or_warn(pool, &order, "release_action").await;
        }
    }

    // We send a HoldInvoicePaymentSettled message to seller, the client should
    // indicate *funds released* message to seller
    enqueue_order_msg(
        request_id,
        Some(order.id),
        Action::HoldInvoicePaymentSettled,
        None,
        seller_pubkey,
        None,
    )
    .await;

    // We send a message to seller indicating seller released funds
    enqueue_order_msg(
        None,
        Some(order.id),
        Action::Rate,
        None,
        seller_pubkey,
        None,
    )
    .await;

    // Phase 1/6: release the taker bond(s) on this slice. The maker bond is
    // handled by `resolve_range_maker_bond_at_close_or_warn` above — its
    // single HTLC may span a whole range, so releasing it here would
    // wrongly cancel a bond still committed to a continuing range. A failed
    // bond release is logged but does not block trade finalization.
    bond::release_taker_bonds_for_order_or_warn(pool, order.id, "release_action").await;

    // Finally we try to pay buyer's invoice. When the callback won the
    // transition it already started this payout (`do_payment` under the
    // recovery claim); running it again is safe — the claim CAS makes the
    // second call a no-op — so it is kept as a safety net if the callback's
    // own call was deferred (LND not synced) or errored before the claim.
    let _ = do_payment(ctx, order, request_id).await;

    Ok(())
}

/// Helper function to handle buy order case in child order creation
fn handle_buy_child_order(
    child_order: &mut Order,
    order: &Order,
    normal_buyer_idkey: Option<String>,
) -> Result<(Option<String>, Option<i64>), MostroError> {
    let next_buyer_pubkey = order.next_trade_pubkey.clone().ok_or_else(|| {
        MostroInternalErr(ServiceError::UnexpectedError(
            "Next trade buyer pubkey is missing".to_string(),
        ))
    })?;

    child_order.buyer_pubkey = Some(next_buyer_pubkey.clone());
    child_order.trade_index_buyer = order.next_trade_index;
    child_order.creator_pubkey = next_buyer_pubkey.clone();
    // if user is in full privacy mode, use the next trade key
    // if user is in normal mode, use the master buyer pubkey
    match normal_buyer_idkey {
        Some(idkey) => {
            child_order.master_buyer_pubkey = Some(idkey);
        }
        None => {
            child_order.master_buyer_pubkey = Some(next_buyer_pubkey);
        }
    }

    Ok((
        child_order.buyer_pubkey.clone(),
        child_order.trade_index_buyer,
    ))
}

/// Helper function to handle sell order case in child order creation
fn handle_sell_child_order(
    child_order: &mut Order,
    next_trade: Option<(String, u32)>,
    normal_seller_idkey: Option<String>,
) -> Result<(Option<String>, Option<i64>), MostroError> {
    let (next_trade_pubkey, next_trade_index) = next_trade.ok_or_else(|| {
        MostroInternalErr(ServiceError::UnexpectedError(
            "Next trade seller pubkey is missing".to_string(),
        ))
    })?;

    let next_trade_pubkey = PublicKey::from_str(&next_trade_pubkey)
        .map_err(|_| MostroInternalErr(ServiceError::InvalidPubkey))?;

    child_order.seller_pubkey = Some(next_trade_pubkey.to_string());
    child_order.trade_index_seller = Some(next_trade_index as i64);
    child_order.creator_pubkey = next_trade_pubkey.to_string();
    // if user is in full privacy mode, use the next trade key as master seller pubkey
    // if user is in normal mode, use the master seller pubkey as master seller pubkey
    match normal_seller_idkey {
        Some(idkey) => {
            child_order.master_seller_pubkey = Some(idkey);
        }
        None => {
            child_order.master_seller_pubkey = Some(next_trade_pubkey.to_string());
        }
    }

    Ok((
        child_order.seller_pubkey.clone(),
        child_order.trade_index_seller,
    ))
}

/// Manages the creation and update of child orders in a range order sequence.
///
/// This function handles the creation and setup of child orders for range orders, which are orders
/// that can be split into multiple smaller orders. It manages assignment of pubkeys, sets up
/// trade indices, and handles notifications to the next trader in the sequence.
///
/// # Arguments
///
/// * `child_order` - The child order to be created/updated. This is a new order derived from the parent order.
/// * `order` - The parent order from which the child order is derived. Contains the original order details.
/// * `next_trade` - Optional tuple containing the next trader's information:
///   - First element: The public key of the next trader
///   - Second element: The trade index for the next trade
/// * `pool` - Database connection pool for storing the child order
/// * `request_id` - Optional request ID used for message queuing and tracking
///
/// # Returns
///
/// Returns a `Result<(), MostroError>` where:
/// * `Ok(())` indicates successful creation and setup of the child order
/// * `Err(MostroError)` indicates an error occurred during the process
///
/// # Flow
///
/// 1. Determines if users are in rating mode or full privacy mode
/// 2. Based on order type (buy/sell):
///    - For buy orders: Sets up buyer-specific fields and assigns buyer pubkey
///    - For sell orders: Sets up seller-specific fields and assigns seller pubkey
/// 3. Creates a new pending child order
/// 4. If next trade information is available:
///    - Enqueues a notification message to the next trader
/// 5. Stores the child order in the database
///
/// # Errors
///
/// This function may return the following errors:
/// * `MostroInternalErr(ServiceError::UnexpectedError)` - If the order type or creator is invalid
/// * `MostroInternalErr(ServiceError::DbAccessError)` - If database operations fail
/// * `MostroInternalErr(ServiceError::NostrError)` - If there are issues with Nostr operations
async fn handle_child_order(
    mut child_order: Order,
    order: &Order,
    next_trade: Option<(String, u32)>,
    pool: &Pool<Sqlite>,
    request_id: Option<u64>,
) -> Result<(), MostroError> {
    // Check if users are in rating mode or full privacy mode - if a key is Some the user in in normal mode
    // if a key is None the user is in full privacy mode
    let (normal_buyer_idkey, normal_seller_idkey) =
        order.is_full_privacy_order().map_err(|_| {
            MostroInternalErr(ServiceError::UnexpectedError(
                "Error creating order event".to_string(),
            ))
        })?;

    let (notification_pubkey, new_trade_index) = if order.is_buy_order().is_ok()
        && order.buyer_pubkey.as_ref() == Some(&order.creator_pubkey)
    {
        handle_buy_child_order(&mut child_order, order, normal_buyer_idkey)?
    } else if order.is_sell_order().is_ok()
        && order.seller_pubkey.as_ref() == Some(&order.creator_pubkey)
    {
        handle_sell_child_order(&mut child_order, next_trade, normal_seller_idkey)?
    } else {
        return Err(MostroInternalErr(ServiceError::UnexpectedError(
            "Invalid order type or creator".to_string(),
        )));
    };

    // Prepare new pending child order
    let new_order = child_order.as_new_order();

    // Validate the notification data before touching the database
    let Some(destination_pubkey) = notification_pubkey else {
        return Err(MostroInternalErr(ServiceError::UnexpectedError(
            "Next trade index or pubkey is missing - user cannot be notified".to_string(),
        )));
    };
    let destination_pubkey = PublicKey::from_str(&destination_pubkey)
        .map_err(|_| MostroInternalErr(ServiceError::NostrError("Invalid pubkey".to_string())))?;

    // Create the child order in database before queueing its notification,
    // so the queue never delivers a NewOrder message for a row that does
    // not exist (e.g. on a transient insert failure).
    child_order
        .create(pool)
        .await
        .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;

    enqueue_order_msg(
        request_id,
        new_order.id,
        Action::NewOrder,
        Some(Payload::Order(new_order)),
        destination_pubkey,
        new_trade_index,
    )
    .await;

    Ok(())
}

/// Dispatch the buyer payout for a settled-hold-invoice order.
///
/// `Ok(())` means the payout was *dispatched* (or a claim already exists),
/// not that it settled: everything up to and including the idempotency claim
/// runs inline — bounded work only — and the `send_payment` call itself runs
/// in a background task so a payment that never reaches a terminal state
/// (hold invoice, HTLC stuck in route) cannot freeze the event loop. The
/// task is bounded by [`PAYOUT_SEND_PAYMENT_TIMEOUT`]; on timeout the claim
/// marker is kept and `reconcile_inflight_payout` owns the outcome.
///
/// Lightning Addresses **and** bech32 LNURLs are resolved via
/// [`resolv_ln_address`] under the LNURL host policy. A non-empty `pr` must
/// decode as BOLT11 and pass [`validate_payout_invoice`] (chain match, final
/// CLTV bound, not already expired) before LND submission. *Every* pre-claim
/// failure — destination resolve, invoice decode, payout validation, LND
/// client setup, the claim write itself — goes through
/// [`check_failure_retries_or_log`] here before returning `Err`, so a settled
/// order is never left invisible to both recovery jobs (see
/// [`dispatch_payout`]). `send_payment` RPC errors and streamed
/// `PaymentStatus::Failed` updates bump the same retry bookkeeping from the
/// background task. Callers such as `release_action` ignore the result after
/// hold settlement — retries are driven by the failed-payment job.
pub async fn do_payment(
    ctx: &AppContext,
    order: Order,
    request_id: Option<u64>,
) -> Result<(), MostroError> {
    // Our own node cannot pay right now (#1063): do not even try. The order
    // is left where `job_retry_failed_payments` finds it once LND recovers,
    // with no attempt consumed and no notice to the buyer.
    if ctx
        .lnd_sync()
        .defers_outgoing_payments(chrono::Utc::now().timestamp())
    {
        warn!(
            "Order id {}: deferring the buyer payout, LND is not synced to chain or not reachable",
            order.id
        );
        return defer_payout_durably(ctx.pool(), order.id).await;
    }
    // Single bookkeeping point for the pre-claim paths. An `Err` out of
    // `dispatch_payout` means the buyer was not paid *and* no payout marker
    // was left behind, so the order has to be marked `failed_payment` here:
    // otherwise it is selected by neither `find_failed_payment` (which needs
    // the flag) nor `find_inflight_payouts` (which needs the marker), and it
    // sits in settled-hold-invoice forever with the buyer never notified and
    // no retry ever attempted.
    match dispatch_payout(ctx, &order, request_id, None).await {
        Ok(()) => Ok(()),
        Err(e) => {
            check_failure_retries_or_log(ctx, &order, request_id, None).await;
            Err(e)
        }
    }
}

/// [`do_payment`] for a caller that already holds the payout claim — the
/// reconciliation worker after its `reclaim_order_payout` won the stale
/// claim. The passed token is used as the claim as-is (see
/// `dispatch_payout`'s `held_claim`), so the resend happens under the token
/// the reclaim returned instead of losing the ordinary claim CAS.
pub(crate) async fn do_payment_with_claim(
    ctx: &AppContext,
    order: Order,
    request_id: Option<u64>,
    claim_token: i64,
) -> Result<(), MostroError> {
    if ctx
        .lnd_sync()
        .defers_outgoing_payments(chrono::Utc::now().timestamp())
    {
        warn!(
            "Order id {}: deferring the buyer payout, LND is not synced to chain or not reachable",
            order.id
        );
        return defer_payout_durably(ctx.pool(), order.id).await;
    }
    match dispatch_payout(ctx, &order, request_id, Some(claim_token)).await {
        Ok(()) => Ok(()),
        Err(e) => {
            check_failure_retries_or_log(ctx, &order, request_id, None).await;
            Err(e)
        }
    }
}

/// Body of [`do_payment`]: the bounded inline work — resolve the payout
/// destination, connect to LND, persist the idempotency claim — and the spawn
/// of the background dispatch task. See [`do_payment`] for the contract this
/// implements.
///
/// **Every `Err` returned from here is treated as a payment failure** by
/// [`do_payment`], which runs [`check_failure_retries_or_log`] on it. That
/// holds exactly today — this function is only reached once the order itself
/// has been validated, so every error exit means "the buyer could not be
/// paid" — and centralizing it is what keeps the bookkeeping off the
/// individual `?` sites, where it was repeatedly forgotten. Keep it that way:
/// an error that is *not* a payment failure would burn a retry and send the
/// buyer a spurious `PaymentFailed`.
///
/// Two paths deliberately return `Ok(())` and so skip that bookkeeping: a
/// lost claim CAS (another payout is already in flight for this order), and
/// all post-claim work, which runs in the spawned task and does its own — the
/// task keeps or releases the claim marker, and `reconcile_inflight_payout`
/// owns whatever it leaves behind.
async fn dispatch_payout(
    ctx: &AppContext,
    order: &Order,
    request_id: Option<u64>,
    held_claim: Option<i64>,
) -> Result<(), MostroError> {
    let payment_request = match order.buyer_invoice.as_ref() {
        Some(req) => req.to_string(),
        _ => return Err(MostroInternalErr(ServiceError::InvoiceInvalidError)),
    };

    let ln_addr = LightningAddress::from_str(&payment_request);
    // Calculate buyer's portion after subtracting only the Mostro fee
    // Dev fee is NOT charged to buyer - it's paid by mostrod from its earnings
    let amount = (order.amount as u64).saturating_sub(order.fee as u64);
    if amount == 0 {
        return Err(MostroInternalErr(ServiceError::InvoiceInvalidError));
    }
    // `is_valid_invoice` accepts a Lightning Address *and* an encoded LNURL, so
    // both have to be resolved to a BOLT11 invoice here. An unresolved LNURL
    // reaches `send_payment`, fails to decode and burns the retry budget
    // instead of ever paying the buyer.
    let payout_destination = match &ln_addr {
        Ok(addr) => Some(addr.to_string()),
        Err(_) if LnUrl::from_str(&payment_request).is_ok() => Some(payment_request.clone()),
        Err(_) => None,
    };

    let payment_request = match payout_destination {
        // Resolving a payout destination is a network round-trip to a host the
        // buyer chose. When it yields no usable invoice — forbidden host (SSRF
        // policy), unreachable, LNURL-level ERROR, malformed or unpayable `pr`
        // — that is a payment failure and gets the same bookkeeping as a failed
        // `send_payment`: the `Err` returns to `do_payment`, which marks the
        // order and notifies the buyer.
        Some(destination) => match resolv_ln_address(&destination, amount, None).await {
            Ok(pr) if !pr.is_empty() => match decode_invoice(&pr) {
                // The LNURL server picked this invoice, not the buyer, so it
                // never went through `validate_invoice`. Apply the payout rules
                // before handing it to LND.
                Ok(invoice) => match validate_payout_invoice(&invoice) {
                    Ok(()) => pr,
                    Err(e) => {
                        warn!(
                            "Order id {}: payout address returned unpayable invoice: {:?}",
                            order.id, e
                        );
                        return Err(e);
                    }
                },
                Err(e) => {
                    warn!(
                        "Order id {}: payout address returned malformed invoice: {:?}",
                        order.id, e
                    );
                    return Err(MostroInternalErr(ServiceError::LnAddressParseError));
                }
            },
            outcome => {
                match outcome {
                    Err(e) => warn!(
                        "Order id {}: could not resolve payout address: {:?}",
                        order.id, e
                    ),
                    _ => warn!("Order id {}: payout address returned no invoice", order.id),
                }
                return Err(MostroInternalErr(ServiceError::LnAddressParseError));
            }
        },
        None => payment_request,
    };

    // Resolve the buyer pubkey *before* claiming: a malformed order fails
    // here without a claim, so no marker is ever left set for a payout that
    // was never dispatched.
    let buyer_pubkey = order.get_buyer_pubkey().map_err(MostroInternalErr)?;

    // Connect to LND *before* claiming: if the connection fails, `?` returns
    // here without a claim, so a transient connect blip never leaves a marker
    // set with no payment behind it.
    let mut ln_client_payment = LndConnector::new().await?;

    // Idempotency claim: persist the payout invoice's `payment_hash` (and the
    // claim timestamp) immediately before dispatch. While the marker is set,
    // `find_failed_payment` skips this order and `pay_new_invoice` rejects
    // invoice swaps, so no second payout can be dispatched for the same settled
    // escrow. This CAS also loses to a concurrent claim (two scheduler ticks
    // racing) — only the winner pays. Cleared on a confirmed-terminal outcome or
    // by reconciliation; the timestamp keeps reconciliation from acting on this
    // payout until LND has surely registered it (closing the reconcile-vs-send
    // race). The dispatch task re-validates and refreshes this claim
    // (`touch_order_payout_claim`) after its semaphore wait, so the window
    // between the (refreshed) claim and LND registering the payment is only
    // the send call itself even when the task queued behind a backlog.
    let payout_hash = decode_invoice(&payment_request)
        .map(|inv| bytes_to_string(inv.payment_hash().as_ref()))
        .map_err(|_| MostroInternalErr(ServiceError::InvoiceInvalidError))?;
    // Destination of this payout, for the per-destination arm of the slot
    // gate below. `get_payee_pub_key` recovers the key from the signature
    // when the invoice omits the `n` field, so this is always available, and
    // it is hex-encoded to match the pubkeys LND reports on route hops.
    let payout_destination_pubkey = decode_invoice(&payment_request)
        .map(|inv| inv.get_payee_pub_key().to_string())
        .map_err(|_| MostroInternalErr(ServiceError::InvoiceInvalidError))?;

    // Reconcile on entry: if a payout hash is already recorded for this
    // invoice, ask LND what became of it before claiming or sending again.
    // A settlement-recovery row carries the hash while `payout_claimed_at`
    // is still NULL — nothing was sent, so the recovery claim below takes
    // it and the send happens. A row whose earlier send already reached
    // LND must not be sent a second time:
    //
    // - `Succeeded`  → finalize, no send (the same idempotent path reconcile
    //                  takes; `payment_success` is guarded on the status);
    // - `InFlight` / `Initiated` → the attempt is real and still running:
    //                  leave it to the watcher/reconciler, no send;
    // - `Failed`     → a real terminal failure: let the claim/retry flow
    //                  below run normally (the hash is reused, which is
    //                  what the retry budget is for);
    // - `Unknown` / `NotFound` (`Ok(None)`) → LND has no record. Fall
    //                  through: the recovery claim decides whether this is
    //                  the first send (claim NULL → send) or a claimed one
    //                  still inside its grace window (claim set → wait).
    // - lookup error → same as `NotFound`: LND could not answer, which is
    //                  not evidence the payment does not exist. The claim
    //                  gate still protects the send.
    if crate::db::order_payout_hash(ctx.pool(), order.id)
        .await?
        .as_deref()
        == Some(payout_hash.as_str())
    {
        match Vec::<u8>::from_hex(&payout_hash) {
            Ok(bytes) if bytes.len() == 32 => {
                match ln_client_payment.lookup_payment(&bytes).await {
                    Ok(Some(found)) if found.status == PaymentStatus::Succeeded => {
                        let mut current = order.clone();
                        if let Ok(buyer_pubkey) = current.get_buyer_pubkey() {
                            let my_keys = ctx.keys().clone();
                            let _ = payment_success(
                                ctx,
                                &mut current,
                                buyer_pubkey,
                                &my_keys,
                                request_id,
                                // LND's own settle time when it recorded it; the
                                // CAS commit instant otherwise.
                                found.resolved_at,
                                found.fee_sat,
                            )
                            .await;
                        }
                        return Ok(());
                    }
                    Ok(Some(found))
                        if matches!(
                            found.status,
                            PaymentStatus::InFlight | PaymentStatus::Initiated
                        ) =>
                    {
                        info!(
                            order_id = %order.id,
                            "payout {payout_hash} is still in flight at LND; not sending again"
                        );
                        return Ok(());
                    }
                    Ok(Some(found)) => {
                        if matches!(found.status, PaymentStatus::Failed | PaymentStatus::Unknown) {
                            // fall through to the claim gate
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        info!(
                            order_id = %order.id,
                            "payout {payout_hash} lookup failed ({e}); continuing to the claim gate"
                        );
                    }
                }
            }
            _ => {}
        }
    }

    // A reconciler that took a stale claim over already owns the claim (the
    // `reclaim_order_payout` CAS returned this token). That token must be
    // used as-is: the ordinary `claim_order_payout` CAS only matches a row
    // with `payout_claimed_at IS NULL`, so it would lose against the claim
    // we just won and skip the resend.
    let payout_claimed_at = match held_claim {
        Some(token) => token,
        None => match crate::db::claim_order_payout(ctx.pool(), order.id, &payout_hash).await? {
            Some(token) => token,
            None => {
                warn!(
                    "Order {}: a payout is already in flight (or status changed); skipping duplicate send_payment",
                    order.id
                );
                return Ok(());
            }
        },
    };

    // Get Mostro keys from context
    let my_keys = ctx.keys().clone();

    // Clone ctx and the order for the background task
    let ctx = ctx.clone();
    let order = order.clone();

    // From here on the payout runs OFF the event loop: `send_payment` waits
    // for LND's payment stream to reach a terminal state, which a locked-in
    // but unresolved HTLC (hold invoice, HTLC stuck in route) can delay
    // indefinitely — awaiting it inline froze the whole daemon. The claim
    // persisted above is what makes backgrounding safe: whatever happens to
    // this task (RPC error, timeout, process restart), reconciliation can
    // always finish or fail the payout by hash, so it is never lost or paid
    // twice.
    tokio::spawn(async move {
        // The claim token; refreshed by every successful touch below.
        let mut payout_claimed_at = payout_claimed_at;

        // Slot gate, BEFORE the dispatch semaphore. The semaphore bounds
        // how many sends run at once, but a send returns after
        // PAYOUT_SEND_PAYMENT_TIMEOUT while the HTLC it created stays
        // locked in — a payee that never settles keeps it, and the slot
        // behind it, until the CLTV expires. So the semaphore alone cannot
        // stop unresolved payouts from accumulating until the node runs
        // out of HTLC slots.
        //
        // Two ceilings, and the per-destination one does the real work:
        // holding an HTLC requires controlling the node that receives it,
        // so the HTLCs an abusive payee refuses to settle all share a
        // destination. That makes a handful of unresolved payments to one
        // pubkey a far sharper signal than a large node-wide total, and it
        // prices the attack in funded channels — a new destination node per
        // `max_inflight_payouts_per_destination` held HTLCs. The node-wide
        // cap stays as a backstop for congestion with no single culprit.
        //
        // Wait rather than fail: the claim is durable and heartbeated, so a
        // gated payout is delayed, not lost, and it goes out by itself once
        // the node has room. Failing here would burn the buyer's retry budget
        // over a condition they did not cause.
        //
        // The wait happens WITHOUT a dispatch permit. A gated payout can
        // wait for as long as the held HTLCs take to expire; holding a
        // permit through that would let one payee sitting at its cap park
        // every permit with a few more cheap trades to itself, and no
        // payout to anyone else would leave the node.
        //
        // The count comes from LND plus what this process has already
        // booked (`claim_payout_slot`): LND alone is a snapshot, and every
        // task reading the same snapshot would pass together; the payout
        // rows are never counted, because a row is claimed before its send
        // and a backlog would gate itself into a standstill.
        //
        // A node that cannot answer — or does not answer within
        // PAYOUT_INFLIGHT_COUNT_TIMEOUT — is not a reason to strand a
        // payout, so the gate fails open, the same call the duplicate guard
        // in `send_payment` makes for the same reason.
        let caps = PayoutCaps::from_settings(&ctx.settings().lightning);
        let mut reservation = loop {
            let held = match claim_payout_slot(
                &mut ln_client_payment,
                &payout_destination_pubkey,
                caps,
            )
            .await
            {
                Ok(SlotVerdict::Reserved(reservation)) => break Some(reservation),
                Ok(SlotVerdict::Held { counted, reason }) => (counted, reason),
                Err(e) => {
                    warn!(
                        "Order {}: in-flight payout count unavailable ({e}); dispatching hash {} without the slot gate",
                        order.id, payout_hash
                    );
                    break None;
                }
            };
            match held {
                (counted, PayoutGateReason::Destination) => warn!(
                    "Order {}: {} payments already in flight to {} (cap {}); holding payout of hash {} — a destination sitting on unresolved HTLCs is not settling them",
                    order.id,
                    counted.to_destination,
                    payout_destination_pubkey,
                    caps.per_destination,
                    payout_hash
                ),
                (counted, PayoutGateReason::Total) => warn!(
                    "Order {}: {} payments already in flight node-wide (cap {}); holding payout of hash {} until the node has room",
                    order.id, counted.total, caps.total, payout_hash
                ),
            }
            tokio::time::sleep(PAYOUT_QUEUE_HEARTBEAT).await;
            match heartbeat_payout_claim(&ctx, order.id, &payout_hash, payout_claimed_at).await {
                ClaimHeartbeat::Refreshed(refreshed_at) => payout_claimed_at = refreshed_at,
                ClaimHeartbeat::Lost => {
                    warn!(
                        "Order {}: payout claim was re-armed or replaced while gated; dropping stale dispatch of hash {}",
                        order.id, payout_hash
                    );
                    return;
                }
                ClaimHeartbeat::Unwritable(e) => {
                    warn!(
                        "Order {}: could not heartbeat payout claim while gated ({e}); dropping dispatch of hash {} — reconciliation will resolve the kept marker",
                        order.id, payout_hash
                    );
                    return;
                }
            }
        };

        // Bound concurrent sends (see PAYOUT_DISPATCH_SEMAPHORE). While
        // queued, heartbeat the claim: re-validate and re-stamp it every
        // PAYOUT_QUEUE_HEARTBEAT so it never ages past the reconcile grace
        // window — without this, reconciliation would treat a queued-but-
        // never-sent payout as failed, burning the buyer's retry budget for
        // a payment that was never attempted. The acquire future is pinned
        // OUTSIDE the loop so the task keeps its FIFO position in the
        // semaphore queue across heartbeats. The semaphore is static and
        // never closed, so acquire() only errs if it were closed; proceeding
        // unpermitted in that impossible case beats silently dropping a
        // claimed payout. The permit is then held for the send and the
        // RPC-error reconcile via RAII — the watcher is a sibling task and
        // finishes its bookkeeping outside the bound. The slot reservation
        // booked above is held through this wait on purpose: it is what
        // keeps the gate honest for the tasks behind this one.
        let acquire = PAYOUT_DISPATCH_SEMAPHORE.acquire();
        tokio::pin!(acquire);
        let _permit = loop {
            tokio::select! {
                permit = &mut acquire => break permit,
                _ = tokio::time::sleep(PAYOUT_QUEUE_HEARTBEAT) => {
                    match heartbeat_payout_claim(&ctx, order.id, &payout_hash, payout_claimed_at).await {
                        ClaimHeartbeat::Refreshed(refreshed_at) => payout_claimed_at = refreshed_at,
                        ClaimHeartbeat::Lost => {
                            warn!(
                                "Order {}: payout claim was re-armed or replaced while queued; dropping stale dispatch of hash {}",
                                order.id, payout_hash
                            );
                            return;
                        }
                        ClaimHeartbeat::Unwritable(e) => {
                            warn!(
                                "Order {}: could not heartbeat payout claim while queued ({e}); dropping dispatch of hash {} — reconciliation will resolve the kept marker",
                                order.id, payout_hash
                            );
                            return;
                        }
                    }
                }
            }
        };

        // Final re-validation now that the queue wait is over, refreshing
        // the timestamp in the same CAS (the last heartbeat may be up to a
        // full PAYOUT_QUEUE_HEARTBEAT old). If reconciliation re-armed the
        // claim while this task queued (the buyer may already have supplied
        // a fresh invoice under a different hash), a newer payout owns the
        // order and this invoice must NOT be sent. On a DB error, dropping
        // the send is also the safe direction: the kept marker is
        // recoverable by reconciliation, a blind send is not. The refreshed
        // timestamp is the claim token from here on — it restarts the
        // reconcile grace clock and invalidates any pre-touch snapshot a
        // reconciler already holds.
        payout_claimed_at = match crate::db::touch_order_payout_claim(
            ctx.pool(),
            order.id,
            &payout_hash,
            Some(payout_claimed_at),
        )
        .await
        {
            Ok(Some(refreshed_at)) => refreshed_at,
            Ok(None) => {
                warn!(
                    "Order {}: payout claim was re-armed or replaced while queued; dropping stale dispatch of hash {}",
                    order.id, payout_hash
                );
                return;
            }
            Err(e) => {
                warn!(
                    "Order {}: could not re-validate payout claim after queue ({e}); dropping dispatch of hash {} — reconciliation will resolve the kept marker",
                    order.id, payout_hash
                );
                return;
            }
        };

        // The waits above can be long: if our node stopped being able to
        // pay meanwhile, give the claim back as deferred instead of sending.
        if defer_after_wait(&ctx, order.id, &payout_hash, payout_claimed_at).await {
            return;
        }
        let send_started_at = chrono::Utc::now().timestamp();

        let (tx, mut rx) = channel::<PaymentMessage>(100);

        // Start the status watcher BEFORE `send_payment` and run them
        // concurrently: `send_payment` forwards every LND update through `tx`
        // and blocks when the channel fills, so a watcher started only after
        // it returns could deadlock the payment on a chatty stream. The
        // watcher ends on its own when `tx` drops (send_payment returned or
        // its future was dropped by the timeout).
        // Routing fee cap for this attempt: raised after each consecutive
        // no-route failure (#1163/#1167). The streak is read from the order at
        // dispatch so a retry after a no-route failure gets a higher cap; a
        // fresh order (streak 0) gets the plain `routing_fee_cap_sats`.
        let no_route_streak = crate::db::payout_no_route_streak(ctx.pool(), order.id)
            .await
            .unwrap_or(None)
            .unwrap_or(0);
        let fee_cap =
            buyer_payout_fee_cap_for_streak(&ctx, order.id, amount as i64, no_route_streak);
        let watcher = {
            let ctx = ctx.clone();
            let payout_hash = payout_hash.clone();
            let mut order = order.clone();
            // The reservation rides with the watcher: it ends when LND
            // first reports the payment, or with the watcher if it never
            // does (the send errored before anything went out).
            let mut reservation = reservation.take();
            async move {
                // Receiving msgs from send_payment()
                while let Some(msg) = rx.recv().await {
                    // LND now reports this payment itself, so the slot
                    // booked at the gate is no longer needed to keep the
                    // count honest — and keeping it would count the
                    // payment twice for as long as the send runs.
                    reservation.take();
                    if let Ok(status) = PaymentStatus::try_from(msg.payment.status) {
                        match status {
                            PaymentStatus::Succeeded => {
                                let paid = crate::lightning::paid::PaymentPaid::from_payment(
                                    &msg.payment,
                                    crate::lightning::routing_fee_cap_sats(msg.payment.value_sat),
                                );
                                info!(
                                    "Order Id {}: Invoice with hash: {} paid! {paid}",
                                    order.id, msg.payment.payment_hash
                                );
                                // Release our claim only if the order actually
                                // reached Success. If finalization fails, keep the
                                // marker so reconciliation retries it — clearing it
                                // here would strand a paid order with no recovery.
                                if payment_success(
                                    &ctx,
                                    &mut order,
                                    buyer_pubkey,
                                    &my_keys,
                                    request_id,
                                    Some(chrono::Utc::now().timestamp()),
                                    paid.fee_sat,
                                )
                                .await
                                .unwrap_or(false)
                                {
                                    let _ = clear_payout_marker_durably(
                                        ctx.pool(),
                                        order.id,
                                        &payout_hash,
                                        Some(payout_claimed_at),
                                    )
                                    .await;
                                }
                            }
                            PaymentStatus::Failed => {
                                warn!(
                                    "Order Id {}: Invoice with hash: {} has failed: {}",
                                    order.id,
                                    msg.payment.payment_hash,
                                    crate::lightning::failure::PayoutFailure::from_payment(
                                        &msg.payment,
                                        crate::lightning::routing_fee_cap_sats(
                                            msg.payment.value_sat
                                        ),
                                    )
                                );
                                // Release our own claim (scoped to this hash and
                                // the per-claim timestamp) and re-arm retry. Only
                                // do the failure bookkeeping and buyer
                                // notification if we still owned the claim, so a
                                // stale watcher never pollutes a newer payout's
                                // retry state or notifies against it — even when
                                // the retry reused the same invoice/hash.
                                //
                                // The failure's streak and record identity go in
                                // the same guarded write (#1163/#1167), so they
                                // stay under the claim CAS. A payout that failed
                                // while our own node could not pay (deferral) is
                                // not a payment attempt: leave the streak and the
                                // accounted record untouched.
                                let deferred = payout_failure_is_ours(&ctx, Some(send_started_at));
                                let counts_toward_no_route = !deferred
                                    && crate::lightning::failure::PayoutFailure::from_payment(
                                        &msg.payment,
                                        crate::lightning::routing_fee_cap_sats(
                                            msg.payment.value_sat,
                                        ),
                                    )
                                    .class()
                                        == crate::lightning::failure::FailureClass::NoRoute;
                                let extends = if deferred {
                                    None
                                } else {
                                    Some(counts_toward_no_route)
                                };
                                let failed_record_ns = if deferred {
                                    None
                                } else {
                                    crate::lightning::payment_record_created_ns(&msg.payment)
                                };
                                if crate::db::fail_order_payout(
                                    ctx.pool(),
                                    order.id,
                                    &payout_hash,
                                    Some(payout_claimed_at),
                                    extends,
                                    failed_record_ns,
                                )
                                .await
                                .unwrap_or(false)
                                {
                                    // Counted once, by whoever wins the
                                    // guarded re-arm.
                                    let side =
                                        crate::lightning::failure::failure_side(&msg.payment);
                                    let attempt = ctx.health_stats().record_payout_failure(
                                        chrono::Utc::now().timestamp(),
                                        order.id,
                                        crate::app::health::stats::failure_reason_key(
                                            msg.payment.failure_reason,
                                        ),
                                        side,
                                    );
                                    // No route before any HTLC went out: probe the
                                    // invoice's route hints off this path, in case
                                    // only the payee's last channel is missing
                                    // (#1168). Runs at most once per counted
                                    // failure (`probes_no_route` needs a
                                    // Node-side no-route with no HTLC attempts).
                                    if crate::lightning::reachability::probes_no_route(
                                        &msg.payment,
                                        side,
                                    ) {
                                        crate::lightning::reachability::spawn_no_route_probe(
                                            ctx.health_stats().clone(),
                                            order.id,
                                            attempt,
                                            msg.payment.payment_request.clone(),
                                            crate::lightning::reachability::PayoutLimits {
                                                amount_sat: msg.payment.value_sat,
                                                fee_cap_sat: fee_cap,
                                                cltv_limit:
                                                    crate::lightning::ceiling::CLTV_CEILING_REFUSAL
                                                        .probe_ceiling(
                                                        crate::lightning::payment_cltv_limit_blocks(
                                                            ctx.settings()
                                                                .lightning
                                                                .payment_cltv_limit,
                                                            ctx.settings()
                                                                .lightning
                                                                .max_final_cltv_expiry_delta,
                                                        ),
                                                    ),
                                            },
                                        );
                                    }
                                    check_failure_retries_or_log(
                                        &ctx,
                                        &order,
                                        request_id,
                                        Some(send_started_at),
                                    )
                                    .await;
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        };
        tokio::spawn(watcher);

        let send_outcome = timeout(
            PAYOUT_SEND_PAYMENT_TIMEOUT,
            ln_client_payment.send_payment_with_fee_cap(
                &payment_request,
                amount as i64,
                fee_cap,
                tx,
            ),
        )
        .await;

        // The status lookup is only meaningful after an RPC-level send
        // failure: it is what decides between keeping the marker and
        // re-arming. `None` alongside an Ok(Err) send means the hash was
        // unusable (should not happen — it was built from the invoice).
        let lookup = match &send_outcome {
            Ok(Err(_)) => match Vec::<u8>::from_hex(&payout_hash) {
                Ok(bytes) if bytes.len() == 32 => {
                    Some(ln_client_payment.lookup_payment(&bytes).await)
                }
                _ => None,
            },
            _ => None,
        };

        // LND reports the payment failed although the send RPC errored: a
        // final failed attempt for the health event's payout counters, at
        // the time LND failed it and with its reason (Codex review on #1066).
        let failed_lookup = match &lookup {
            Some(Ok(Some(found))) if found.status == PaymentStatus::Failed => Some(*found),
            _ => None,
        };
        let lookup = lookup.map(|result| result.map(|found| found.map(|found| found.status)));
        match classify_dispatch(send_outcome, lookup) {
            // The send stream ended. Usually a terminal update was delivered
            // and the watcher finishes the bookkeeping — but send_payment's
            // `while let Ok(Some(..))` swallows a mid-stream gRPC error, so
            // this also covers a stream that died or EOF'd with no terminal
            // update. In that case the watcher exits without acting, the
            // claim marker stays set, and reconciliation resolves the real
            // outcome by payment hash.
            DispatchVerdict::StreamEnded => {}
            DispatchVerdict::KeepMarker(cause) => {
                warn!(
                    "Order Id {}: keeping payout claim for hash {}: {cause}",
                    order.id, payout_hash
                );
            }
            DispatchVerdict::ReArm(cause) => {
                warn!(
                    "Order Id {}: payout dispatch failed ({cause}); re-arming retry for hash {}",
                    order.id, payout_hash
                );
                // The failure's streak and record identity go in the same
                // guarded write (#1163/#1167); a deferred (our own node
                // could not pay) failure is not a payment attempt and leaves
                // both untouched. A failed record already accounted for is an
                // earlier attempt's on the same hash: it must not raise the
                // next cap either (#1167).
                let deferred = payout_failure_is_ours(&ctx, Some(send_started_at));
                let failed = failed_lookup
                    .filter(|failed| failed.resolved_at.is_some())
                    .map(|failed| (failed, failed.record_created_ns));
                let accounted = match failed {
                    Some((_, record_ns)) => {
                        looked_up_failure_is_this_attempts(ctx.pool(), order.id, record_ns)
                            .await
                            .unwrap_or(true)
                    }
                    _ => false,
                };
                let extends = if deferred || !accounted {
                    // A deferred failure, or no fresh failed record: leave the
                    // streak as it is.
                    None
                } else {
                    Some(failed.is_some_and(|(f, _)| {
                        f.failure_reason
                            == fedimint_tonic_lnd::lnrpc::PaymentFailureReason::FailureReasonNoRoute
                                as i32
                    }))
                };
                let failed_record_ns = if deferred {
                    None
                } else {
                    failed.and_then(|(_, record_ns)| record_ns)
                };
                if crate::db::fail_order_payout(
                    ctx.pool(),
                    order.id,
                    &payout_hash,
                    Some(payout_claimed_at),
                    extends,
                    failed_record_ns,
                )
                .await
                .unwrap_or(false)
                {
                    // Counted only with LND's own time, as in reconciliation:
                    // a record with no resolution time is not placed in the
                    // window at an invented moment.
                    if let Some((failed, at)) =
                        failed_lookup.and_then(|failed| failed.resolved_at.map(|at| (failed, at)))
                    {
                        if accounted && !deferred {
                            ctx.health_stats().record_payout_failure(
                                at,
                                order.id,
                                crate::app::health::stats::failure_reason_key(
                                    failed.failure_reason,
                                ),
                                failed.failure_side,
                            );
                        }
                    }
                    check_failure_retries_or_log(&ctx, &order, request_id, Some(send_started_at))
                        .await;
                }
            }
        }
    });

    Ok(())
}

/// [`crate::db::clear_order_payout`] after a finalized payout, retried with
/// the same short backoff as [`defer_payout_durably`]. Once the order is
/// `success`, `find_inflight_payouts` never revisits it, so a marker left by
/// a single failed write would stay forever (inert, but misleading).
async fn clear_payout_marker_durably(
    pool: &Pool<Sqlite>,
    order_id: uuid::Uuid,
    payout_hash: &str,
    claimed_at: Option<i64>,
) -> Result<bool, MostroError> {
    let mut last_error =
        match crate::db::clear_order_payout(pool, order_id, payout_hash, claimed_at).await {
            Ok(cleared) => return Ok(cleared),
            Err(e) => e,
        };
    for delay in DEFER_PAYOUT_RETRY_DELAYS {
        warn!(
            "Order {order_id}: could not clear the payout marker ({last_error}); retrying in {delay:?}"
        );
        tokio::time::sleep(delay).await;
        match crate::db::clear_order_payout(pool, order_id, payout_hash, claimed_at).await {
            Ok(cleared) => return Ok(cleared),
            Err(e) => last_error = e,
        }
    }
    tracing::error!(
        "Order {order_id}: could not clear the payout marker of a finalized payout ({last_error})"
    );
    Err(last_error)
}

/// Pauses between the attempts of [`defer_payout_durably`].
const DEFER_PAYOUT_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_millis(250),
    Duration::from_secs(1),
    Duration::from_secs(4),
];

/// [`crate::db::mark_payout_deferred`], retried with a short backoff. The
/// mark is what makes a deferred payout discoverable by
/// `job_retry_failed_payments` (`failed_payment = true`): `release` and
/// `admin-settle` do not act on `do_payment`'s error, so a single busy
/// SQLite would otherwise leave the order settled with no payout and no
/// recovery job looking at it. Returns the last error if every attempt fails.
async fn defer_payout_durably(
    pool: &Pool<Sqlite>,
    order_id: uuid::Uuid,
) -> Result<(), MostroError> {
    let mut last_error = match crate::db::mark_payout_deferred(pool, order_id).await {
        Ok(marked) => {
            warn_if_nothing_deferred(order_id, marked);
            return Ok(());
        }
        Err(e) => e,
    };
    for delay in DEFER_PAYOUT_RETRY_DELAYS {
        warn!(
            "Order id {order_id}: could not mark the payout deferred ({last_error}); retrying in {delay:?}"
        );
        tokio::time::sleep(delay).await;
        match crate::db::mark_payout_deferred(pool, order_id).await {
            Ok(marked) => {
                warn_if_nothing_deferred(order_id, marked);
                return Ok(());
            }
            Err(e) => last_error = e,
        }
    }
    tracing::error!(
        "Order id {order_id}: could not mark the payout deferred after {} attempts ({last_error}); \
         the buyer payout of this settled order needs attention",
        DEFER_PAYOUT_RETRY_DELAYS.len() + 1
    );
    Err(last_error)
}

/// The mark found nothing to mark: the order is not `settled-hold-invoice`
/// with no payout in flight. Not an error for the caller (the order is not
/// ours to pay in that state), but said out loud, since no recovery job will
/// look at it.
fn warn_if_nothing_deferred(order_id: uuid::Uuid, marked: bool) {
    if !marked {
        warn!(
            "Order id {order_id}: nothing to defer, the order is not settled-hold-invoice \
             without a payout in flight"
        );
    }
}

/// After the slot gate and the dispatch semaphore, whose waits can be long:
/// if payments are deferred now, release the claim as a deferred payout
/// (`failed_payment` set, attempts untouched, buyer not notified) for
/// `job_retry_failed_payments` to send once LND recovers. Returns whether it
/// did, in which case nothing must be sent.
async fn defer_after_wait(
    ctx: &AppContext,
    order_id: uuid::Uuid,
    payout_hash: &str,
    payout_claimed_at: i64,
) -> bool {
    if !ctx
        .lnd_sync()
        .defers_outgoing_payments(chrono::Utc::now().timestamp())
    {
        return false;
    }
    warn!(
        "Order {order_id}: LND stopped being synced or reachable while this payout waited; \
         deferring hash {payout_hash}"
    );
    if let Err(e) = crate::db::fail_order_payout(
        ctx.pool(),
        order_id,
        payout_hash,
        Some(payout_claimed_at),
        None,
        None,
    )
    .await
    {
        warn!("Order {order_id}: could not release the deferred payout claim ({e}); reconciliation will");
    }
    true
}

/// What the dispatch task must do with its claim once the bounded send has
/// ended (see `do_payment`).
#[derive(Debug, PartialEq)]
enum DispatchVerdict {
    /// The send stream ended; the watcher owns any bookkeeping. Nothing to
    /// do with the claim here.
    StreamEnded,
    /// KEEP the claim marker (with this cause): the payment may still
    /// settle, so reconciliation owns the outcome and no second payout is
    /// ever dispatched.
    KeepMarker(String),
    /// Release the claim (scoped to hash + token) and re-arm retry now, with
    /// this cause: LND confirms nothing is or will be in flight for it.
    ReArm(String),
}

/// Classify the outcome of the bounded `send_payment` into what happens to
/// the payout claim. Pure — the LND status lookup is a parameter — so the
/// central safety invariant of the background dispatch ("a timed-out send
/// keeps the claim") is under test rather than under a comment.
///
/// - A timed-out send KEEPS the marker: dropping the send future closes our
///   side of the gRPC stream but does NOT cancel the payment — a locked-in
///   HTLC cannot be cancelled by the sender and may still settle later (up
///   to its CLTV). Re-arming against it risks a double payout; kept, the
///   payout is delayed by at most the reconciler cadence, never lost.
/// - An RPC-level send failure resolves the claim by what LND reports for
///   the hash: initiated / in flight / settled / lookup error → KEEP (the payment may
///   still settle); failed / unknown / no record / unusable hash → re-arm
///   retry now (and notify the buyer) instead of waiting for the
///   grace-delayed reconciliation job.
fn classify_dispatch(
    send_outcome: Result<Result<(), MostroError>, tokio::time::error::Elapsed>,
    lookup: Option<Result<Option<PaymentStatus>, MostroError>>,
) -> DispatchVerdict {
    match send_outcome {
        Ok(Ok(())) => DispatchVerdict::StreamEnded,
        Err(_) => DispatchVerdict::KeepMarker(format!(
            "no terminal state after {}s; a locked-in HTLC cannot be cancelled by the sender and may still settle — reconciliation will resolve it",
            PAYOUT_SEND_PAYMENT_TIMEOUT.as_secs()
        )),
        // LND refused the send because a payment for this hash already
        // exists: `AlreadyExists: payment is in transition` (still on its
        // way) or `AlreadyExists: invoice is already paid` (settled). That is
        // not a failed attempt - the payment is real and its outcome is
        // LND's to report, so keep the claim (reconciliation reads the final
        // state) and never burn a retry over it. Checked before the lookup
        // match: the answer does not depend on what the status lookup
        // returned, and a transient lookup miss must not demote a duplicate
        // refusal into a retry.
        Ok(Err(ref send_err))
            if crate::lightning::is_payment_already_exists(&send_err.to_string()) =>
        {
            DispatchVerdict::KeepMarker(format!(
                "send refused as a duplicate ({send_err}); LND already has this payment"
            ))
        }
        Ok(Err(send_err)) => match lookup {
            // `Initiated` counts as pending: LND registered the payment and
            // may still attempt HTLCs even though the send RPC errored.
            Some(Ok(Some(PaymentStatus::InFlight)))
            | Some(Ok(Some(PaymentStatus::Initiated)))
            | Some(Ok(Some(PaymentStatus::Succeeded))) => {
                DispatchVerdict::KeepMarker(format!(
                    "send errored ({send_err}) but LND reports the payment pending or settled"
                ))
            }
            Some(Err(lookup_err)) => DispatchVerdict::KeepMarker(format!(
                "send errored ({send_err}) and the status lookup failed ({lookup_err}); the payment may still settle"
            )),
            // Failed / Unknown / no record — or an unusable hash (None),
            // which cannot confirm an in-flight payment: nothing to wait
            // for.
            Some(Ok(_)) | None => DispatchVerdict::ReArm(format!("{send_err}")),
        },
    }
}

/// Finalize a paid order: transition `settled-hold-invoice` → `Success` and
/// notify the buyer, but only after the status CAS actually commits.
///
/// Returns `Ok(true)` when the order is now terminal — this call committed the
/// transition, or a concurrent task already did — meaning the caller may safely
/// release the payout marker. Returns `Ok(false)` when the transition could not
/// be built/persisted (`update_order_event` failed): the caller must KEEP the
/// marker so reconciliation retries finalization, otherwise the buyer would be
/// paid on an order stranded in `settled-hold-invoice` with no recovery hook.
///
/// Buyer notifications (`PurchaseCompleted`, `Rate`) are enqueued only after a
/// successful commit, so a retried finalization never spams the buyer.
///
/// `succeeded_at` is when LND settled the payout, for the health event: now
/// for the live watcher, LND's own record for a payout recovered by
/// reconciliation (possibly hours old). `None` when unknown: the success is
/// then left out of the time-bounded health metrics (the one-hour window
/// and the last successful payout) rather than counted as recent.
/// ... `routing_fee` is the fee LND reports it paid for the payout, in sats
/// rounded up. It is written to `orders.routing_fee` in the same guarded
/// UPDATE as the status, so a failure never leaves a fee on an unfinalized
/// order.
async fn payment_success(
    ctx: &AppContext,
    order: &mut Order,
    buyer_pubkey: PublicKey,
    my_keys: &Keys,
    request_id: Option<u64>,
    succeeded_at: Option<i64>,
    routing_fee: i64,
) -> Result<bool> {
    let pool = ctx.pool();

    let order_updated = match update_order_event(my_keys, Status::Success, order).await {
        Ok(updated) => updated,
        // Could not build/publish the Success event: leave the order in
        // settled-hold-invoice and signal "not finalized" so the caller keeps
        // the marker for reconciliation.
        Err(_) => return Ok(false),
    };

    // Only update status, event_id and the payout's routing fee to avoid
    // overwriting fields modified by concurrent processes (dev_fee_paid,
    // dev_fee_payment_hash, etc.)
    // The WHERE guard prevents double success transitions from concurrent tasks.
    //
    // `success_at` is the immutable "when did this order reach Success" stamp
    // (migrations/20261002120100_order_success_at.sql). It is bound only in
    // this guarded UPDATE, so a repeat finalization — whose WHERE no longer
    // matches — can never overwrite the first value. The stamp is LND's own
    // settle time when the caller knows it, otherwise the instant this CAS
    // commits: the order reached Success now, and leaving it NULL would make
    // the recompute read the trade as predating every snapshot (§10.7).
    let success_at = succeeded_at.unwrap_or_else(|| chrono::Utc::now().timestamp());
    let result = sqlx::query(
        "UPDATE orders SET status = ?, event_id = ?, routing_fee = ?, success_at = ? WHERE id = ? AND status = ?",
    )
    .bind(&order_updated.status)
    .bind(&order_updated.event_id)
    .bind(routing_fee)
    .bind(success_at)
    .bind(order_updated.id)
    .bind(Status::SettledHoldInvoice.to_string())
    .execute(pool)
    .await
    .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;

    if result.rows_affected() == 0 {
        // Another task already finalized this order: it is terminal, so the
        // caller may release the marker, but the notifications were already
        // sent by that task — do not duplicate them.
        tracing::warn!(
            "Order {} not transitioned to success: already processed by another task",
            order_updated.id
        );
        return Ok(true);
    }

    // Committed by us: the payout is counted for the health event here,
    // atomically with finalization in effect (only the task that wins this
    // status CAS gets here), so it is counted once and never lost to a
    // later cleanup failure.
    // Memory only here; the time is persisted in the background, so the
    // database cannot delay or fail the buyer's notifications below.
    if let Some(at) = succeeded_at {
        ctx.health_stats()
            .record_payout_success(at, order_updated.id);
        ctx.health_stats()
            .persist_last_success_in_background(ctx.pool_arc());
    }

    // Telegram: a completed trade is the event users most want on their
    // phone. Best-effort by design — `notify_order` claims an idempotency row
    // per (order, event, chat) and runs off the trade path, so it can never
    // delay settlement, duplicate a message, or fail the buyer's notices.
    crate::telegram::notify::spawn_notify_order(
        pool,
        my_keys,
        order_updated.id.to_string(),
        crate::telegram::TradeEvent::Success,
    );

    // Committed by us — notify the buyer now.
    enqueue_order_msg(
        None,
        Some(order_updated.id),
        Action::PurchaseCompleted,
        None,
        buyer_pubkey,
        None,
    )
    .await;
    enqueue_order_msg(
        request_id,
        Some(order_updated.id),
        Action::Rate,
        None,
        buyer_pubkey,
        None,
    )
    .await;
    Ok(true)
}

/// The one LND capability `reconcile_inflight_payout` needs: query a payment's
/// status by hash, with the time it reached it. Behind a trait (mirroring
/// [`crate::app::cancel`]'s `CancelLightning`) so the reconcile branches are
/// unit-testable with a stub instead of a live node.
pub trait PayoutStatusLookup {
    fn lookup_payment<'a>(
        &'a mut self,
        payment_hash: &'a [u8],
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<PaymentLookup>, MostroError>>
                + Send
                + 'a,
        >,
    >;
}

impl PayoutStatusLookup for LndConnector {
    fn lookup_payment<'a>(
        &'a mut self,
        payment_hash: &'a [u8],
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<PaymentLookup>, MostroError>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move { LndConnector::lookup_payment(self, payment_hash).await })
    }
}

/// Reconcile a single in-flight buyer payout against LND.
///
/// Called by the scheduler for every order whose `payout_payment_hash` is set.
/// This is the counterpart to `do_payment`'s in-process status watcher: it
/// resolves the durable marker for payouts whose watcher never delivered a
/// terminal update — a held/stranded HTLC, or a payout whose watcher task was
/// lost across a restart. Without it, such an order would stay locked forever
/// (regressing the do-payment-stuck bug); with it, the marker is authoritative
/// only until LND confirms the real outcome:
///
/// - `Succeeded` → finalize as `Success` (idempotent via the status CAS) and
///   clear the marker.
/// - `Failed` / `Unknown` / not found → clear the marker, re-arm retry, and run
///   the same failure bookkeeping as the in-process watcher (advance
///   `payment_attempts`, notify the buyer). Re-arming is safe because LND itself
///   rejects a second `SendPaymentV2` for a payment hash it already has in
///   flight or settled, so a fresh dispatch of the same invoice cannot
///   double-pay.
/// - `InFlight` → leave as is; the payout is genuinely pending.
///
/// `claim_token` is the per-claim identity observed for this marker — the
/// monotonic `payout_claim_seq` (not the wall-clock stamp, which can collide
/// inside one second). Every release is scoped to it so a claim replaced
/// between the snapshot and here is never clobbered. `None` is a recovery
/// row: the settlement recovery wrote the hash but never claimed it.
pub async fn reconcile_inflight_payout(
    ctx: &AppContext,
    ln_client: &mut impl PayoutStatusLookup,
    order_id: uuid::Uuid,
    payout_payment_hash: &str,
    claim_token: Option<i64>,
) -> Result<(), MostroError> {
    let pool = ctx.pool();

    // A payment hash is exactly 32 bytes (64 hex chars). Decode with the same
    // `FromHex` used across the codebase and length-check it; a bad-hex or
    // wrong-length marker is corrupt, so treat it as malformed and re-arm rather
    // than sending a truncated hash to LND.
    let hash_bytes = match Vec::<u8>::from_hex(payout_payment_hash) {
        Ok(bytes) if bytes.len() == 32 => bytes,
        _ => {
            warn!("Order {order_id}: malformed payout_payment_hash; clearing and re-arming retry");
            crate::db::fail_order_payout(
                pool,
                order_id,
                payout_payment_hash,
                claim_token,
                None,
                None,
            )
            .await?;
            return Ok(());
        }
    };

    let lookup = ln_client.lookup_payment(&hash_bytes).await;
    // When LND says the payment reached its final state: an outcome
    // recovered here may be hours old, so the health metrics count it at
    // that time, or not at all when LND gives none.
    let failure_reason = match &lookup {
        Ok(Some(found)) => found.failure_reason,
        _ => 0,
    };
    let failure_side = match &lookup {
        Ok(Some(found)) => found.failure_side,
        _ => crate::lightning::failure::PayoutSide::Node,
    };
    let resolved_at = match &lookup {
        Ok(Some(found)) => found.resolved_at,
        _ => None,
    };
    let failed_record_ns = match &lookup {
        Ok(Some(found)) if found.status == PaymentStatus::Failed => found.record_created_ns,
        _ => None,
    };
    let fee_sat = match &lookup {
        Ok(Some(found)) => found.fee_sat,
        _ => 0,
    };
    match lookup.map(|found| found.map(|found| found.status)) {
        Ok(Some(PaymentStatus::Succeeded)) => {
            // Clear the marker only once the order is actually finalized. If
            // finalization fails (or the buyer key is unreadable), keep the
            // marker so a later tick retries it instead of stranding a paid
            // order in settled-hold-invoice.
            let finalized = match Order::by_id(pool, order_id).await {
                Ok(Some(mut order)) => {
                    let my_keys = ctx.keys().clone();
                    match order.get_buyer_pubkey() {
                        Ok(buyer_pubkey) => payment_success(
                            ctx,
                            &mut order,
                            buyer_pubkey,
                            &my_keys,
                            None,
                            resolved_at,
                            fee_sat,
                        )
                        .await
                        .unwrap_or(false),
                        Err(_) => false,
                    }
                }
                _ => false,
            };
            if finalized {
                clear_payout_marker_durably(pool, order_id, payout_payment_hash, claim_token)
                    .await?;
            }
        }
        // `Ok(None)` is NOT a failure. LND answers NotFound for a payment it
        // has never seen — which is what a payout that was never sent looks
        // like, and also what a just-sent payment looks like for a moment
        // before the node registers it. Treating it as Failed was calling
        // fail_order_payout on orders whose payout had not even been attempted
        // (the restart recovery leaves claim_token NULL, so the grace
        // window does not cover it): payment_attempts went up and the buyer
        // got a PaymentFailed for a payment nobody tried to make.
        //
        // So this waits instead of failing. The order keeps its
        // payout_payment_hash and stays in `settled-hold-invoice`; the next
        // tick asks LND again. If the payout really was never sent, one of the
        // paths that does send it (do_payment from the recovery CAS, now that
        // it has the AppContext) handles it; if it was sent and LND has since
        // registered it, this same match resolves it as Succeeded or
        // InFlight.
        Ok(None) => {
            // LND has no record of this payment. Two very different cases:
            //
            // - `claim_token == NULL`: nobody ever claimed the payout
            //   (the settlement recovery writes the hash, then either
            //   crashes or does its own `do_payment`). Nothing was sent to
            //   LND, so the recovery continues here: `do_payment` takes the
            //   recovery claim on the hash this row already carries and
            //   sends the payout. A transient NotFound right after a send
            //   can't fool it either - `do_payment` claims first, and the
            //   claim fails if another path is already in flight.
            //
            // - `claim_token != NULL`: a claim exists. `find_inflight_payouts`
            //   only handed this row over because its claim is at or before
            //   `claimed_before` - the grace window has already elapsed, so the
            //   single NotFound is no longer explained by "LND has not
            //   registered it yet" (regtest 0.19.1-beta: NotFound lasts a
            //   moment, never the whole grace). The claim is stale: take it
            //   over atomically against the exact value observed, and only
            //   then resend the same hash. If another process already took it
            //   over (or the claim moved on) `reclaim_order_payout` matches
            //   zero rows and this tick leaves it alone - the winner owns it.
            // What this tick resends under: `None` means the recovery claim
            // path (no token yet — `do_payment` takes the recovery claim on
            // the hash the row carries); `Some(token)` is the token this
            // process won from `reclaim_order_payout`.
            let resend = match claim_token {
                None => Some(None),
                Some(stale) => {
                    crate::db::reclaim_order_payout(pool, order_id, payout_payment_hash, stale)
                        .await?
                        .map(Some)
                }
            };
            if let Some(claim_token) = resend {
                if let Ok(Some(order)) = Order::by_id(pool, order_id).await {
                    let sent = match claim_token {
                        Some(token) => do_payment_with_claim(ctx, order.clone(), None, token).await,
                        None => do_payment(ctx, order.clone(), None).await,
                    };
                    if let Err(e) = sent {
                        warn!(
                            order_id = %order.id,
                            "recovery payout for unknown-to-LND hash {payout_payment_hash} failed: {e}"
                        );
                    }
                }
            } else {
                tracing::debug!(
                    "Order {order_id}: payout {payout_payment_hash} claim already taken over by another process; waiting"
                );
            }
        }
        lookup @ (Ok(Some(PaymentStatus::Failed)) | Ok(Some(PaymentStatus::Unknown))) => {
            // Snapshot the order *before* re-arming so the bookkeeping sees the
            // pre-failure state: `fail_order_payout` sets failed_payment = true,
            // and `count_failed_payment` treats an already-failed order as a
            // subsequent failure (no first-failure notice / attempt bump). This
            // mirrors the in-process watcher, which passes its pre-failure copy.
            let pre = Order::by_id(pool, order_id).await.ok().flatten();
            // Only a payment LND reports as Failed reached a final state (an
            // unknown or missing record is not an attempt). A failed record
            // already accounted for is an earlier attempt's on the same hash:
            // it is neither counted again nor made to raise the next cap
            // (#1167).
            let this_attempt = match &lookup {
                Ok(Some(PaymentStatus::Failed)) => {
                    looked_up_failure_is_this_attempts(pool, order_id, failed_record_ns)
                        .await
                        .unwrap_or(true)
                }
                _ => false,
            };
            // A reconciled failure that happened while our own node could not
            // pay is deferred, not a payment attempt (#1063): no streak change
            // and no accounted record. `resolved_at` is when LND resolved the
            // attempt (a real timestamp) — NOT `claim_token`, which is a claim
            // sequence, not a time. With no resolution time, ask whether
            // payments are deferred now.
            let deferred = payout_failure_is_ours(ctx, resolved_at);
            let extends = if deferred || !this_attempt {
                None
            } else {
                Some(
                    failure_reason
                        == fedimint_tonic_lnd::lnrpc::PaymentFailureReason::FailureReasonNoRoute
                            as i32,
                )
            };
            let failed_record_ns = if deferred { None } else { failed_record_ns };
            // Re-arm retry, and — only if we still owned this claim — run the
            // same failure bookkeeping the in-process watcher does, so a payout
            // that resolves only through reconciliation (watcher lost across a
            // restart) still advances payment_attempts and notifies the buyer.
            if crate::db::fail_order_payout(
                pool,
                order_id,
                payout_payment_hash,
                claim_token,
                extends,
                failed_record_ns,
            )
            .await?
            {
                // Counted once, by whoever wins the guarded re-arm, at the
                // time LND failed it.
                if let Some(at) = resolved_at.filter(|_| this_attempt) {
                    if !deferred {
                        ctx.health_stats().record_payout_failure(
                            at,
                            order_id,
                            crate::app::health::stats::failure_reason_key(failure_reason),
                            failure_side,
                        );
                    }
                }
                if let Some(order) = pre {
                    // The claim is stamped before the send, so it bounds it.
                    check_failure_retries_or_log(ctx, &order, None, resolved_at).await;
                }
            }
        }
        Ok(Some(PaymentStatus::InFlight)) | Ok(Some(PaymentStatus::Initiated)) => {
            // Still pending (`Initiated` = registered by LND, no HTLC attempted
            // yet) — do not re-dispatch; a later tick will reconcile.
        }
        Err(e) => {
            warn!("Order {order_id}: payout reconciliation lookup failed: {e}");
        }
    }

    Ok(())
}

/// Check if order is range type
/// Add parent range id and update max amount
/// publish a new replaceable kind nostr event with the status updated
/// and update on local database the status and new event id
pub async fn get_child_order(
    ctx: &AppContext,
    order: Order,
    my_keys: &Keys,
) -> Result<(Option<Order>, Option<Event>), MostroError> {
    let (Some(max_amount), Some(min_amount)) = (order.max_amount, order.min_amount) else {
        return Ok((None, None));
    };

    if let Some(new_max) = max_amount.checked_sub(order.fiat_amount) {
        let mut new_order = create_base_order(&order)?;

        match new_max.cmp(&min_amount) {
            Ordering::Equal => {
                let (order, event) = order_for_equal(ctx, new_max, &mut new_order, my_keys).await?;
                return Ok((Some(order), Some(event)));
            }
            Ordering::Greater => {
                let (order, event) =
                    order_for_greater(ctx, new_max, &mut new_order, my_keys).await?;
                return Ok((Some(order), Some(event)));
            }
            Ordering::Less => {
                return Ok((None, None));
            }
        }
    }

    Ok((None, None))
}

fn create_base_order(order: &Order) -> Result<Order, MostroError> {
    let mut new_order = order.clone();
    new_order.id = uuid::Uuid::new_v4();
    new_order.status = Status::Pending.to_string();
    new_order.amount = 0;
    new_order.hash = None;
    new_order.preimage = None;
    new_order.buyer_invoice = None;
    new_order.taken_at = 0;
    new_order.invoice_held_at = 0;
    new_order.range_parent_id = Some(order.id);
    // The next-trade rotation is consumed by the time a child is spawned —
    // it is how the child got its counterparty. Never carry it forward.
    new_order.next_trade_index = None;
    new_order.next_trade_pubkey = None;

    match new_order.get_order_kind().map_err(MostroInternalErr)? {
        mostro_core::order::Kind::Sell => {
            new_order.buyer_pubkey = None;
            new_order.master_buyer_pubkey = None;
            new_order.trade_index_buyer = None;
        }
        mostro_core::order::Kind::Buy => {
            new_order.seller_pubkey = None;
            new_order.master_seller_pubkey = None;
            new_order.trade_index_seller = None;
        }
    }

    Ok(new_order)
}

async fn create_order_event(
    ctx: &AppContext,
    new_order: &mut Order,
    my_keys: &Keys,
) -> Result<Event, MostroError> {
    let pool = ctx.pool();

    // Extract user for rating tag
    let identity_pubkey = match new_order.is_sell_order() {
        Ok(_) => new_order
            .get_master_seller_pubkey()
            .map_err(MostroInternalErr)?,
        Err(_) => new_order
            .get_master_buyer_pubkey()
            .map_err(MostroInternalErr)?,
    };

    // If user has sent the order with his identity key means that he wants to be rate so we can just
    // check if we have identity key in db - if present we have to send reputation tags otherwise no.
    let mostro_pubkey = my_keys.public_key().to_hex();
    let tags = match crate::db::is_user_present(pool, identity_pubkey.to_string()).await {
        Ok(user) => order_to_tags(
            new_order,
            Some((user.total_rating, user.total_reviews, user.created_at)),
            Some(&mostro_pubkey),
        )?,
        Err(_) => order_to_tags(new_order, Some((0.0, 0, 0)), Some(&mostro_pubkey))?,
    };

    // Prepare new child order event for sending (kind 38383 for orders).
    // Stamp it through the monotonic registry so a same-second follow-up
    // revision of the child order cannot tie on `created_at`.
    let event = if let Some(tags) = tags {
        let created_at = monotonic_order_event_timestamp(new_order.id, Timestamp::now());
        new_order_event_with_created_at(my_keys, "", new_order.id.to_string(), tags, created_at)
            .map_err(|e| MostroInternalErr(ServiceError::NostrError(e.to_string())))?
    } else {
        return Err(MostroInternalErr(ServiceError::UnexpectedError(
            "Error creating order event".to_string(),
        )));
    };

    new_order.event_id = event.id.to_string();
    Ok(event)
}

async fn order_for_equal(
    ctx: &AppContext,
    new_max: i64,
    new_order: &mut Order,
    my_keys: &Keys,
) -> Result<(Order, Event), MostroError> {
    new_order.fiat_amount = new_max;
    new_order.max_amount = None;
    new_order.min_amount = None;
    let event = create_order_event(ctx, new_order, my_keys).await?;

    Ok((new_order.clone(), event))
}

async fn order_for_greater(
    ctx: &AppContext,
    new_max: i64,
    new_order: &mut Order,
    my_keys: &Keys,
) -> Result<(Order, Event), MostroError> {
    new_order.max_amount = Some(new_max);
    new_order.fiat_amount = 0;
    let event = create_order_event(ctx, new_order, my_keys).await?;

    Ok((new_order.clone(), event))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::context::test_utils::{test_settings, TestContextBuilder};
    use crate::app::context::AppContext;
    use crate::config::{MESSAGE_QUEUES, MOSTRO_CONFIG};
    use async_trait::async_trait;
    use nostr_sdk::prelude::{Keys, Timestamp};
    use sqlx::SqlitePool;
    use std::sync::Arc;

    /// The `MOSTRO_CONFIG` OnceLock is process-global: set it to the shared
    /// `test_settings()` defaults (idempotent across concurrent tests).
    fn init_global_config() {
        let _ = MOSTRO_CONFIG.set(test_settings());
    }

    async fn create_test_pool() -> SqlitePool {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!().run(&pool).await.unwrap();
        pool
    }

    fn build_ctx(pool: &SqlitePool) -> AppContext {
        TestContextBuilder::new()
            .with_pool(Arc::new(pool.clone()))
            .with_settings(test_settings())
            .build()
    }

    /// Build an `UnwrappedMessage` whose trade key (rumor author / `sender`)
    /// is `pubkey`, mirroring the fixture used by the cancel handler tests.
    fn create_unwrapped_message_with_pubkey(pubkey: PublicKey) -> UnwrappedMessage {
        UnwrappedMessage {
            message: Message::Order(MessageKind::new(
                Some(uuid::Uuid::new_v4()),
                Some(1),
                None,
                Action::Release,
                None,
            )),
            signature: None,
            sender: pubkey,
            identity: Keys::generate().public_key(),
            created_at: Timestamp::now(),
        }
    }

    /// Sell order in `FiatSent` with a preimage so the hold invoice can be
    /// settled. Master keys equal the trade keys (normal mode, deterministic).
    fn fiat_sent_sell_order(seller: PublicKey, buyer: PublicKey) -> Order {
        Order {
            id: uuid::Uuid::new_v4(),
            status: Status::FiatSent.to_string(),
            kind: mostro_core::order::Kind::Sell.to_string(),
            fiat_code: "USD".to_string(),
            creator_pubkey: seller.to_string(),
            seller_pubkey: Some(seller.to_string()),
            master_seller_pubkey: Some(seller.to_string()),
            buyer_pubkey: Some(buyer.to_string()),
            master_buyer_pubkey: Some(buyer.to_string()),
            preimage: Some("aa".to_string()),
            amount: 21_000,
            fee: 21,
            fiat_amount: 40,
            ..Default::default()
        }
    }

    fn release_message(order_id: uuid::Uuid, payload: Option<Payload>) -> Message {
        Message::new_order(Some(order_id), Some(1), None, Action::Release, payload)
    }

    /// Actions queued on the process-global order queue for a given order id.
    /// The queue is shared across concurrently running tests, so assertions
    /// must always filter by our own order id.
    async fn queued_actions_for(order_id: uuid::Uuid) -> Vec<Action> {
        MESSAGE_QUEUES
            .queue_order_msg
            .read()
            .await
            .iter()
            .filter(|(msg, _)| msg.get_inner_message_kind().id == Some(order_id))
            .map(|(msg, _)| msg.get_inner_message_kind().action.clone())
            .collect()
    }

    /// Assert a pre-claim payout failure left the order recoverable: the
    /// failure bookkeeping ran, so the row carries the retry flag and its
    /// first attempt, the buyer was told, and no payout marker was left
    /// behind for a payment that was never sent. Without the flag the order
    /// is invisible to `find_failed_payment`, and without a marker it is
    /// invisible to `find_inflight_payouts` — it would sit in
    /// settled-hold-invoice forever.
    async fn assert_payout_failure_recorded(pool: &SqlitePool, order_id: uuid::Uuid) {
        let db_order = Order::by_id(pool, order_id).await.unwrap().unwrap();
        assert!(
            db_order.failed_payment,
            "a pre-claim payout failure must set failed_payment"
        );
        assert_eq!(
            db_order.payment_attempts, 1,
            "the failure must count exactly once"
        );
        let marker: Option<String> =
            sqlx::query_scalar("SELECT payout_payment_hash FROM orders WHERE id = ?")
                .bind(order_id)
                .fetch_one(pool)
                .await
                .unwrap();
        assert!(
            marker.is_none(),
            "no payout marker may be left for a payment that was never sent"
        );
        assert!(queued_actions_for(order_id)
            .await
            .contains(&Action::PaymentFailed));
    }

    struct StubEscrow;

    #[async_trait]
    impl EscrowBackend for StubEscrow {
        async fn create_hold_invoice(
            &mut self,
            _description: &str,
            _amount: i64,
        ) -> Result<(String, Vec<u8>, Vec<u8>), MostroError> {
            Ok(("lnbc1".to_string(), vec![0u8; 32], vec![1u8; 32]))
        }

        async fn settle_hold_invoice(&mut self, _preimage: &str) -> Result<(), MostroError> {
            Ok(())
        }

        async fn cancel_hold_invoice(&mut self, _hash: &str) -> Result<(), MostroError> {
            Ok(())
        }
    }

    struct FailingSettleEscrow;

    #[async_trait]
    impl EscrowBackend for FailingSettleEscrow {
        async fn create_hold_invoice(
            &mut self,
            _description: &str,
            _amount: i64,
        ) -> Result<(String, Vec<u8>, Vec<u8>), MostroError> {
            Ok(("lnbc1".to_string(), vec![0u8; 32], vec![1u8; 32]))
        }

        async fn settle_hold_invoice(&mut self, _preimage: &str) -> Result<(), MostroError> {
            Err(MostroInternalErr(ServiceError::HoldInvoiceError(
                "stub settle failure".to_string(),
            )))
        }

        async fn cancel_hold_invoice(&mut self, _hash: &str) -> Result<(), MostroError> {
            Ok(())
        }
    }

    // ---------------------------------------------------------------
    // check_failure_retries
    // ---------------------------------------------------------------

    /// An LND sync state that has reported `synced_to_chain = false` for the
    /// last `secs` seconds, polled like `job_lnd_sync_monitor` does.
    fn lnd_unsynced_for(secs: i64) -> crate::app::health::lnd_sync::LndSyncState {
        use crate::app::health::lnd_sync::{LndObservation, LndSyncState};
        let state = LndSyncState::new();
        let now = chrono::Utc::now().timestamp();
        let observation = LndObservation {
            synced_to_chain: false,
            block_height: 971_349,
            best_header_timestamp: now - secs,
            network: Some("mainnet".to_string()),
            peers: 19,
            channels_active: 8,
            channels_inactive: 0,
            channels_pending: 0,
        };
        let mut at = now - secs;
        while at < now {
            state.observe(observation.clone(), at);
            at += 15;
        }
        state.observe(observation, now);
        state
    }

    fn settled_order(seller: PublicKey, buyer: PublicKey) -> Order {
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        order.buyer_invoice = Some("buyer@example.com".to_string());
        order.payment_attempts = 0;
        order.failed_payment = false;
        order
    }

    #[tokio::test]
    async fn payout_attempt_not_consumed_while_lnd_unsynced() {
        // Arrange: our own node has been stuck on a stale chain for 2 min.
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool).with_lnd_sync(lnd_unsynced_for(120));
        let order = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();

        // Act: a payout fails (incorrect_payment_details, as on 2026-10-14).
        check_failure_retries_or_log(&ctx, &order, None, None).await;

        // Assert: left for the retry job, no attempt burned, buyer not told.
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert!(db_order.failed_payment, "the retry job must still find it");
        assert_eq!(db_order.payment_attempts, 0);
        let queued = queued_actions_for(order.id).await;
        assert!(!queued.contains(&Action::PaymentFailed));
        assert!(!queued.contains(&Action::AddInvoice));
    }

    #[tokio::test]
    async fn payout_attempt_counted_when_lnd_is_synced() {
        let pool = create_test_pool().await;
        // A few seconds of `false` while a block arrives is normal.
        let ctx = build_ctx(&pool).with_lnd_sync(lnd_unsynced_for(10));
        let order = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();

        check_failure_retries_or_log(&ctx, &order, None, None).await;

        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert!(db_order.failed_payment);
        assert_eq!(db_order.payment_attempts, 1);
        assert!(queued_actions_for(order.id)
            .await
            .contains(&Action::PaymentFailed));
    }

    /// A payout that failed while our own node could not pay (LND unsynced) is
    /// deferred, never a payment attempt: the failure write must not raise the
    /// no-route streak or record the failure record as accounted for (#1163/#1167).
    #[tokio::test]
    async fn a_deferred_payout_failure_leaves_the_streak_and_record_untouched() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool).with_lnd_sync(lnd_unsynced_for(120));

        // Deferral holds at the moment of the failure: `payout_failure_is_ours`
        // with no known attempt start asks whether payments are deferred now.
        assert!(payout_failure_is_ours(&ctx, None));

        // A deferred failure goes through the same guarded write, with both
        // fields left as `None` — the streak and the accounted record stay put.
        let order = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();
        let hash = "e".repeat(64);
        let token = crate::db::claim_order_payout(&pool, order.id, &hash)
            .await
            .unwrap();
        assert!(
            crate::db::fail_order_payout(&pool, order.id, &hash, token, None, None)
                .await
                .unwrap()
        );

        assert_eq!(
            crate::db::payout_no_route_streak(&pool, order.id)
                .await
                .unwrap(),
            Some(0),
            "a deferred failure must not raise the cap streak"
        );
        assert_eq!(
            crate::db::payout_failed_record_ns(&pool, order.id)
                .await
                .unwrap(),
            None,
            "a deferred failure must not record a failed record"
        );
    }

    /// A counted no-route failure (LND synced) bumps the streak and stores the
    /// failed record identity in the same write as the claim release.
    #[tokio::test]
    async fn a_counted_no_route_failure_bumps_the_streak_and_records_the_failure() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool).with_lnd_sync(lnd_unsynced_for(10));
        assert!(
            !payout_failure_is_ours(&ctx, None),
            "10s unsynced is not a deferral"
        );

        let order = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();
        let hash = "f".repeat(64);
        let token = crate::db::claim_order_payout(&pool, order.id, &hash)
            .await
            .unwrap();
        assert!(
            crate::db::fail_order_payout(&pool, order.id, &hash, token, Some(true), Some(777))
                .await
                .unwrap()
        );

        assert_eq!(
            crate::db::payout_no_route_streak(&pool, order.id)
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            crate::db::payout_failed_record_ns(&pool, order.id)
                .await
                .unwrap(),
            Some(777)
        );
    }

    #[tokio::test]
    async fn do_payment_defers_while_lnd_unsynced() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool).with_lnd_sync(lnd_unsynced_for(120));
        let order = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();

        // Nothing is sent: an LND call would fail in this test.
        do_payment(&ctx, order.clone(), None).await.unwrap();

        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());
        assert!(db_order.failed_payment, "the retry job picks it up later");
        assert_eq!(db_order.payment_attempts, 0);
        assert!(crate::db::find_failed_payment(&pool)
            .await
            .unwrap()
            .iter()
            .any(|o| o.id == order.id));
        assert!(!queued_actions_for(order.id)
            .await
            .contains(&Action::PaymentFailed));
    }

    /// Codex review on #1065: a payout sent before LND went bad, whose
    /// failure arrives after it recovered, is not the buyer's failure.
    #[tokio::test]
    async fn a_failure_after_recovery_is_not_counted_if_the_send_was_deferred() {
        use crate::app::health::lnd_sync::{LndObservation, LndSyncState};
        let pool = create_test_pool().await;
        let now = chrono::Utc::now().timestamp();
        let observation = |synced| LndObservation {
            synced_to_chain: synced,
            block_height: 971_349,
            best_header_timestamp: now,
            network: None,
            peers: 1,
            channels_active: 1,
            channels_inactive: 0,
            channels_pending: 0,
        };
        let state = LndSyncState::new();
        let sent_at = now - 200;
        state.observe(observation(true), sent_at);
        let mut at = now - 180;
        while at <= now - 30 {
            state.observe(observation(false), at);
            at += 15;
        }
        state.observe(observation(true), now);
        let ctx = build_ctx(&pool).with_lnd_sync(state);
        let order = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();

        check_failure_retries_or_log(&ctx, &order, None, Some(sent_at)).await;

        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert!(db_order.failed_payment);
        assert_eq!(db_order.payment_attempts, 0, "not the buyer's attempt");

        // A send that started after the spell ended counts as usual.
        let later = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();
        check_failure_retries_or_log(&ctx, &later, None, Some(now + 1)).await;
        let db_later = Order::by_id(&pool, later.id).await.unwrap().unwrap();
        assert_eq!(db_later.payment_attempts, 1);
    }

    /// Codex review on #1065: a payout that waited at the slot gate or the
    /// dispatch semaphore while LND went bad is given back, not sent.
    #[tokio::test]
    async fn a_payout_that_waited_into_a_deferral_is_given_back() {
        let pool = create_test_pool().await;
        let order = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();
        let hash = "b".repeat(64);
        let token = crate::db::claim_order_payout(&pool, order.id, &hash)
            .await
            .unwrap()
            .expect("claimed");

        let healthy = build_ctx(&pool);
        assert!(!defer_after_wait(&healthy, order.id, &hash, token).await);
        assert!(Order::by_id(&pool, order.id).await.unwrap().is_some());

        let stuck = build_ctx(&pool).with_lnd_sync(lnd_unsynced_for(120));
        assert!(defer_after_wait(&stuck, order.id, &hash, token).await);
        let payout: Option<String> =
            sqlx::query_scalar("SELECT payout_payment_hash FROM orders WHERE id = ?")
                .bind(order.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(payout, None, "claim released");
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert!(db_order.failed_payment, "left for the retry job");
        assert_eq!(db_order.payment_attempts, 0);
    }

    /// Codex review on #1066: a transient database error while marking a
    /// deferred payout must not leave the order invisible to the retry job.
    #[tokio::test]
    async fn a_deferred_payout_mark_is_retried_until_it_lands() {
        let pool = create_test_pool().await;
        let order = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();
        for stmt in [
            "CREATE TABLE busy (x INTEGER)",
            "INSERT INTO busy VALUES (1)",
            "CREATE TRIGGER busy_orders BEFORE UPDATE OF failed_payment ON orders \
             WHEN (SELECT COUNT(*) FROM busy) > 0 BEGIN SELECT RAISE(ABORT, 'busy'); END",
        ] {
            sqlx::query(stmt).execute(&pool).await.unwrap();
        }
        // The database recovers shortly after the first attempt fails.
        let unblock = {
            let pool = pool.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                sqlx::query("DROP TRIGGER busy_orders")
                    .execute(&pool)
                    .await
                    .unwrap();
            })
        };

        defer_payout_durably(&pool, order.id).await.unwrap();
        unblock.await.unwrap();

        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert!(db_order.failed_payment, "the retry job can find it");
        assert!(crate::db::find_failed_payment(&pool)
            .await
            .unwrap()
            .iter()
            .any(|o| o.id == order.id));
    }

    #[tokio::test]
    async fn mark_payout_deferred_never_touches_an_inflight_payout() {
        let pool = create_test_pool().await;
        let order = settled_order(Keys::generate().public_key(), Keys::generate().public_key())
            .create(&pool)
            .await
            .unwrap();
        crate::db::claim_order_payout(&pool, order.id, &"ab".repeat(32))
            .await
            .unwrap()
            .expect("claimed");

        let marked = crate::db::mark_payout_deferred(&pool, order.id)
            .await
            .unwrap();

        assert!(!marked, "the caller is told nothing was marked");
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert!(!db_order.failed_payment);
    }

    #[tokio::test]
    async fn check_failure_retries_notifies_buyer_on_first_failure() {
        // Arrange
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.payment_attempts = 0;
        order.failed_payment = false;
        let order = order.create(&pool).await.unwrap();

        // Act
        let result = check_failure_retries(&ctx, &order, None).await;

        // Assert
        let updated = result.unwrap();
        assert!(updated.failed_payment);
        assert_eq!(updated.payment_attempts, 1);
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert!(db_order.failed_payment);
        assert_eq!(db_order.payment_attempts, 1);
        assert!(queued_actions_for(order.id)
            .await
            .contains(&Action::PaymentFailed));
    }

    #[tokio::test]
    async fn check_failure_retries_sends_add_invoice_when_retries_exhausted() {
        // Arrange: custom per-ctx settings with a 3-attempt budget.
        let pool = create_test_pool().await;
        let mut settings = test_settings();
        settings.lightning.payment_attempts = 3;
        let ctx = TestContextBuilder::new()
            .with_pool(Arc::new(pool.clone()))
            .with_settings(settings)
            .build();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.payment_attempts = 3;
        order.failed_payment = true;
        order.amount = 5_000;
        order.fee = 100;
        let order = order.create(&pool).await.unwrap();

        // Act
        let result = check_failure_retries(&ctx, &order, None).await;

        // Assert
        let updated = result.unwrap();
        assert_eq!(updated.payment_attempts, 3);
        assert!(queued_actions_for(order.id)
            .await
            .contains(&Action::AddInvoice));
    }

    #[tokio::test]
    async fn check_failure_retries_rejects_non_positive_amount() {
        // Arrange: amount minus fee is zero on the retry-exhausted branch.
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.payment_attempts = 1;
        order.failed_payment = true;
        order.amount = 100;
        order.fee = 100;

        // Act
        let result = check_failure_retries(&ctx, &order, None).await;

        // Assert
        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::InvalidAmount))
        ));
    }

    #[tokio::test]
    async fn check_failure_retries_rejects_invalid_order_kind() {
        // Arrange
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.payment_attempts = 1;
        order.failed_payment = true;
        order.kind = "bogus-kind".to_string();

        // Act
        let result = check_failure_retries(&ctx, &order, None).await;

        // Assert
        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::InvalidOrderKind))
        ));
    }

    #[tokio::test]
    async fn check_failure_retries_rejects_invalid_order_status() {
        // Arrange
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.payment_attempts = 1;
        order.failed_payment = true;
        order.status = "bogus-status".to_string();

        // Act
        let result = check_failure_retries(&ctx, &order, None).await;

        // Assert
        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::InvalidOrderStatus))
        ));
    }

    // ---------------------------------------------------------------
    // release_action
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn release_action_rejects_non_seller_sender() {
        // Arrange
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let order = fiat_sent_sell_order(seller, buyer)
            .create(&pool)
            .await
            .unwrap();
        let intruder = Keys::generate().public_key();
        let event = create_unwrapped_message_with_pubkey(intruder);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        // Act
        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        // Assert
        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::InvalidPeer))
        ));
    }

    #[tokio::test]
    async fn release_action_rejects_order_with_wrong_status() {
        // Arrange: Active is neither FiatSent nor Dispute.
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::Active.to_string();
        let order = order.create(&pool).await.unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        // Act
        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        // Assert
        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::NotAllowedByStatus))
        ));
    }

    #[tokio::test]
    async fn release_action_propagates_escrow_settle_failure() {
        // Arrange
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let order = fiat_sent_sell_order(seller, buyer)
            .create(&pool)
            .await
            .unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = FailingSettleEscrow;

        // Act
        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        // Assert: escrow error propagates and the order does not move.
        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::HoldInvoiceError(_)))
        ));
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::FiatSent.to_string());
    }

    #[tokio::test]
    async fn release_action_settles_and_notifies_on_happy_path() {
        // Arrange: non-range order, no buyer invoice (do_payment fails fast).
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let order = fiat_sent_sell_order(seller, buyer)
            .create(&pool)
            .await
            .unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        // Act
        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        // Assert
        assert!(result.is_ok());
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());
        let actions = queued_actions_for(order.id).await;
        assert!(actions.contains(&Action::Released));
        assert!(actions.contains(&Action::HoldInvoicePaymentSettled));
        assert!(actions.contains(&Action::Rate));
    }

    /// Escrow stub that makes the settlement callback win the race: inside
    /// `settle_hold_invoice` (the LND SettleInvoice call) it performs the
    /// same DB transition `hold_invoice_settlement` does — status + escrow
    /// timestamp + payout hash — and enqueues `Released`, exactly like the
    /// SETTLED replay would while `release_action` is still between the
    /// settle call and its own DB write.
    struct CallbackWinsEscrow {
        pool: sqlx::SqlitePool,
        order_id: uuid::Uuid,
        hold_hash: String,
        payout_invoice: String,
        buyer: PublicKey,
    }

    #[async_trait]
    impl EscrowBackend for CallbackWinsEscrow {
        async fn create_hold_invoice(
            &mut self,
            _description: &str,
            _amount: i64,
        ) -> Result<(String, Vec<u8>, Vec<u8>), MostroError> {
            Ok(("lnbc1".to_string(), vec![0u8; 32], vec![1u8; 32]))
        }

        async fn settle_hold_invoice(&mut self, _preimage: &str) -> Result<(), MostroError> {
            let payout_hash = crate::util::bytes_to_string(
                decode_invoice(&self.payout_invoice)
                    .unwrap()
                    .payment_hash()
                    .as_ref(),
            );
            let now = chrono::Utc::now().timestamp();
            let updated = sqlx::query(
                "UPDATE orders SET status = ?, hold_settled_at = ?, payout_payment_hash = ? \
                 WHERE id = ? AND status IN (?, ?) \
                   AND (hold_settled_at IS NULL OR hold_settled_at = 0)",
            )
            .bind(Status::SettledHoldInvoice.to_string())
            .bind(now)
            .bind(&payout_hash)
            .bind(self.order_id)
            .bind(Status::FiatSent.to_string())
            .bind(Status::Dispute.to_string())
            .execute(&self.pool)
            .await
            .unwrap();
            assert_eq!(updated.rows_affected(), 1, "callback wins the transition");
            // The callback's `Released` notice (it sends one when it wins).
            enqueue_order_msg(
                None,
                Some(self.order_id),
                Action::Released,
                None,
                self.buyer,
                None,
            )
            .await;
            let _ = &self.hold_hash;
            Ok(())
        }

        async fn cancel_hold_invoice(&mut self, _hash: &str) -> Result<(), MostroError> {
            Ok(())
        }
    }

    /// P2, callback wins: the settlement callback completes the transition
    /// while `release_action` is between LND settle and its DB write. The
    /// manual release must NOT drop the rest of its work — child order, bond
    /// resolution, dispute close, seller notices — and must not duplicate
    /// the buyer's `Released`.
    #[tokio::test]
    async fn release_action_continues_when_the_settlement_callback_won() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let next_seller = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.buyer_invoice = Some(EXPIRED_INVOICE.to_string());
        order.status = Status::Dispute.to_string();
        order.seller_dispute = true;
        order.max_amount = Some(100);
        order.min_amount = Some(10);
        order.fiat_amount = 40;
        order.next_trade_pubkey = Some(Keys::generate().public_key().to_string());
        order.next_trade_index = Some(9);
        let order = order.create(&pool).await.unwrap();
        Dispute::new(order.id, Status::Dispute.to_string())
            .create(&pool)
            .await
            .unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(
            order.id,
            Some(Payload::NextTrade(next_seller.to_string(), 2)),
        );
        let my_keys = Keys::generate();
        let mut escrow = CallbackWinsEscrow {
            pool: pool.clone(),
            order_id: order.id,
            hold_hash: "zz".repeat(32),
            payout_invoice: EXPIRED_INVOICE.to_string(),
            buyer,
        };

        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;
        assert!(result.is_ok(), "release must still succeed: {result:?}");

        // The order is settled (callback's transition stands) ...
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());

        // ... the release's own remaining work happened: dispute closed,
        // seller notices queued, and the range child order created.
        let dispute = crate::db::find_dispute_by_order_id(&pool, order.id)
            .await
            .unwrap();
        assert_eq!(dispute.status, DisputeStatus::Released.to_string());
        let actions = queued_actions_for(order.id).await;
        assert!(
            actions.contains(&Action::HoldInvoicePaymentSettled),
            "seller notice must not be skipped: {actions:?}"
        );
        assert!(
            actions.contains(&Action::Rate),
            "seller rate must not be skipped"
        );
        let child: Order =
            sqlx::query_as::<_, Order>("SELECT * FROM orders WHERE range_parent_id = ?")
                .bind(order.id)
                .fetch_one(&pool)
                .await
                .expect("the range child order must not be skipped");
        assert_eq!(child.status, Status::Pending.to_string());

        // The buyer's Released notice is sent once — by the callback — not
        // duplicated by the release.
        let released_count = actions.iter().filter(|a| **a == Action::Released).count();
        assert_eq!(
            released_count, 1,
            "Released must be enqueued exactly once, got {released_count}"
        );
    }

    /// P2, release wins: when the manual release makes the transition first,
    /// a later settlement callback is a no-op and nothing is duplicated.
    #[tokio::test]
    async fn release_action_wins_and_a_late_callback_is_a_noop() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.buyer_invoice = Some(EXPIRED_INVOICE.to_string());
        order.hash = Some("70".repeat(32));
        let order = order.create(&pool).await.unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;
        assert!(result.is_ok());

        let after_release = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(after_release.status, Status::SettledHoldInvoice.to_string());
        let released_before = queued_actions_for(order.id)
            .await
            .iter()
            .filter(|a| **a == Action::Released)
            .count();

        // The SETTLED replay arrives late: the callback sees the order already
        // transitioned and does nothing.
        let outcome = crate::flow::hold_invoice_settlement(
            order.hash.as_deref().unwrap(),
            &pool,
            Some(&ctx),
            &my_keys,
        )
        .await;
        assert!(outcome.is_ok());
        let released_after = queued_actions_for(order.id)
            .await
            .iter()
            .filter(|a| **a == Action::Released)
            .count();
        assert_eq!(
            released_after, released_before,
            "a late callback must not send a second Released"
        );
        let after_callback = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(
            after_callback.status,
            Status::SettledHoldInvoice.to_string()
        );
    }

    /// P2, repeated callbacks: the callback itself is idempotent — a second
    /// SETTLED replay for the same invoice is a no-op and does not re-notify.
    #[tokio::test]
    async fn settlement_callback_is_idempotent_when_repeated() {
        init_global_config();
        let pool = create_test_pool().await;
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.buyer_invoice = Some(EXPIRED_INVOICE.to_string());
        order.hash = Some("71".repeat(32));
        let order = order.create(&pool).await.unwrap();
        let my_keys = Keys::generate();
        let hash = order.hash.clone().unwrap();

        // First callback: takes the transition.
        crate::flow::hold_invoice_settlement(&hash, &pool, None, &my_keys)
            .await
            .unwrap();
        let after_first = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(after_first.status, Status::SettledHoldInvoice.to_string());
        let first_released = queued_actions_for(order.id)
            .await
            .iter()
            .filter(|a| **a == Action::Released)
            .count();
        assert_eq!(
            first_released, 1,
            "the winning callback sends Released once"
        );

        // Second callback (a duplicate replay): no-op.
        crate::flow::hold_invoice_settlement(&hash, &pool, None, &my_keys)
            .await
            .unwrap();
        let second_released = queued_actions_for(order.id)
            .await
            .iter()
            .filter(|a| **a == Action::Released)
            .count();
        assert_eq!(
            second_released, first_released,
            "a repeated callback must not duplicate Released"
        );
    }

    #[tokio::test]
    async fn release_action_closes_open_dispute() {
        // Arrange: disputed order with an open dispute row.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::Dispute.to_string();
        order.seller_dispute = true;
        let order = order.create(&pool).await.unwrap();
        Dispute::new(order.id, Status::Dispute.to_string())
            .create(&pool)
            .await
            .unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        // Act
        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        // Assert: order settled and dispute auto-closed as Released — not
        // Settled, which is reserved for a solver's admin-settle.
        assert!(result.is_ok());
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());
        let dispute = crate::db::find_dispute_by_order_id(&pool, order.id)
            .await
            .unwrap();
        assert_eq!(dispute.status, DisputeStatus::Released.to_string());
    }

    #[tokio::test]
    async fn release_action_creates_child_order_for_range_order() {
        // Arrange: sell range order with remaining budget and a next-trade key.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let next_seller = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.max_amount = Some(100);
        order.min_amount = Some(10);
        order.fiat_amount = 40;
        order.next_trade_pubkey = Some(Keys::generate().public_key().to_string());
        order.next_trade_index = Some(9);
        let order = order.create(&pool).await.unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(
            order.id,
            Some(Payload::NextTrade(next_seller.to_string(), 2)),
        );
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        // Act
        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        // Assert: a pending child order carries the remaining range.
        assert!(result.is_ok());
        let child: Order =
            sqlx::query_as::<_, Order>("SELECT * FROM orders WHERE range_parent_id = ?")
                .bind(order.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(child.status, Status::Pending.to_string());
        assert_eq!(child.max_amount, Some(60));
        assert_eq!(child.fiat_amount, 0);
        assert_eq!(child.seller_pubkey, Some(next_seller.to_string()));
        assert_eq!(child.trade_index_seller, Some(2));
        assert_eq!(child.next_trade_pubkey, None);
        assert_eq!(child.next_trade_index, None);
        assert!(queued_actions_for(child.id)
            .await
            .contains(&Action::NewOrder));
    }

    #[tokio::test]
    async fn release_action_still_succeeds_when_child_order_creation_fails() {
        // Arrange: range order whose child event cannot be built (no master
        // seller pubkey), driving the `Err` arm of the child-order match.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.master_seller_pubkey = None;
        order.max_amount = Some(100);
        order.min_amount = Some(10);
        let order = order.create(&pool).await.unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        // Act
        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        // Assert: release completes, no child order was persisted.
        assert!(result.is_ok());
        let children = sqlx::query("SELECT id FROM orders WHERE range_parent_id = ?")
            .bind(order.id)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert!(children.is_empty());
    }

    #[tokio::test]
    async fn release_action_pays_buyer_when_release_omits_next_trade_on_sell_range() {
        // Arrange: sell range with a valid remainder, so get_child_order
        // returns Ok(Some, Some), but the Release carries no NextTrade —
        // handle_child_order fails after the hold invoice was settled.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.max_amount = Some(100);
        order.min_amount = Some(10);
        order.fiat_amount = 40;
        let order = order.create(&pool).await.unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        // Act
        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        // Assert: release completes instead of aborting, the remainder is
        // skipped (no child row) and the buyer-payout flow still runs.
        assert!(result.is_ok());
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());
        let children = sqlx::query("SELECT id FROM orders WHERE range_parent_id = ?")
            .bind(order.id)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert!(children.is_empty());
        let actions = queued_actions_for(order.id).await;
        assert!(actions.contains(&Action::Released));
        assert!(actions.contains(&Action::HoldInvoicePaymentSettled));
        assert!(actions.contains(&Action::Rate));
    }

    // ---------------------------------------------------------------
    // handle_buy_child_order / handle_sell_child_order
    // ---------------------------------------------------------------

    #[test]
    fn handle_buy_child_order_requires_next_trade_pubkey() {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let order = fiat_sent_sell_order(seller, buyer);
        let mut child = order.clone();

        let result = handle_buy_child_order(&mut child, &order, None);

        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::UnexpectedError(_)))
        ));
    }

    #[test]
    fn handle_buy_child_order_uses_identity_key_in_normal_mode() {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let next_buyer = Keys::generate().public_key();
        let idkey = Keys::generate().public_key().to_string();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.next_trade_pubkey = Some(next_buyer.to_string());
        order.next_trade_index = Some(5);
        let mut child = order.clone();

        let (notify_pubkey, trade_index) =
            handle_buy_child_order(&mut child, &order, Some(idkey.clone())).unwrap();

        assert_eq!(notify_pubkey, Some(next_buyer.to_string()));
        assert_eq!(trade_index, Some(5));
        assert_eq!(child.master_buyer_pubkey, Some(idkey));
        assert_eq!(child.creator_pubkey, next_buyer.to_string());
    }

    #[test]
    fn handle_buy_child_order_uses_trade_key_in_full_privacy_mode() {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let next_buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.next_trade_pubkey = Some(next_buyer.to_string());
        order.next_trade_index = Some(7);
        let mut child = order.clone();

        handle_buy_child_order(&mut child, &order, None).unwrap();

        assert_eq!(child.master_buyer_pubkey, Some(next_buyer.to_string()));
    }

    #[test]
    fn handle_sell_child_order_requires_next_trade() {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut child = fiat_sent_sell_order(seller, buyer);

        let result = handle_sell_child_order(&mut child, None, None);

        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::UnexpectedError(_)))
        ));
    }

    #[test]
    fn handle_sell_child_order_rejects_invalid_pubkey() {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut child = fiat_sent_sell_order(seller, buyer);

        let result =
            handle_sell_child_order(&mut child, Some(("not-a-pubkey".to_string(), 1)), None);

        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::InvalidPubkey))
        ));
    }

    #[test]
    fn handle_sell_child_order_sets_seller_fields_for_both_privacy_modes() {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let next_seller = Keys::generate().public_key();
        let idkey = Keys::generate().public_key().to_string();

        // Normal mode: identity key becomes the master seller pubkey.
        let mut child = fiat_sent_sell_order(seller, buyer);
        let (notify_pubkey, trade_index) = handle_sell_child_order(
            &mut child,
            Some((next_seller.to_string(), 3)),
            Some(idkey.clone()),
        )
        .unwrap();
        assert_eq!(notify_pubkey, Some(next_seller.to_string()));
        assert_eq!(trade_index, Some(3));
        assert_eq!(child.master_seller_pubkey, Some(idkey));
        assert_eq!(child.creator_pubkey, next_seller.to_string());

        // Full privacy mode: the next trade key doubles as master pubkey.
        let mut child = fiat_sent_sell_order(seller, buyer);
        handle_sell_child_order(&mut child, Some((next_seller.to_string(), 3)), None).unwrap();
        assert_eq!(child.master_seller_pubkey, Some(next_seller.to_string()));
    }

    // ---------------------------------------------------------------
    // handle_child_order
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn handle_child_order_creates_buy_child_when_creator_is_buyer() {
        // Arrange
        let pool = create_test_pool().await;
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let next_buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.kind = mostro_core::order::Kind::Buy.to_string();
        order.creator_pubkey = buyer.to_string();
        order.next_trade_pubkey = Some(next_buyer.to_string());
        order.next_trade_index = Some(4);
        let child = create_base_order(&order).unwrap();

        // Act
        let result = handle_child_order(child.clone(), &order, None, &pool, None).await;

        // Assert: child persisted and next buyer notified.
        assert!(result.is_ok());
        let db_child = Order::by_id(&pool, child.id).await.unwrap().unwrap();
        assert_eq!(db_child.buyer_pubkey, Some(next_buyer.to_string()));
        assert_eq!(db_child.trade_index_buyer, Some(4));
        assert_eq!(db_child.next_trade_pubkey, None);
        assert_eq!(db_child.next_trade_index, None);
        assert!(queued_actions_for(child.id)
            .await
            .contains(&Action::NewOrder));
    }

    #[tokio::test]
    async fn handle_child_order_creates_sell_child_when_creator_is_seller() {
        // Arrange
        let pool = create_test_pool().await;
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let next_seller = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        // Seed the rotation on the parent. `create_base_order` is the only
        // path that builds a child, so this is the shape production sees.
        order.next_trade_pubkey = Some(Keys::generate().public_key().to_string());
        order.next_trade_index = Some(9);
        let child = create_base_order(&order).unwrap();

        // Act
        let result = handle_child_order(
            child.clone(),
            &order,
            Some((next_seller.to_string(), 6)),
            &pool,
            None,
        )
        .await;

        // Assert
        assert!(result.is_ok());
        let db_child = Order::by_id(&pool, child.id).await.unwrap().unwrap();
        assert_eq!(db_child.seller_pubkey, Some(next_seller.to_string()));
        assert_eq!(db_child.trade_index_seller, Some(6));
        assert_eq!(db_child.next_trade_pubkey, None);
        assert_eq!(db_child.next_trade_index, None);
    }

    #[tokio::test]
    async fn handle_child_order_rejects_invalid_type_or_creator() {
        // Arrange: sell order whose creator is the buyer — neither branch fits.
        let pool = create_test_pool().await;
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.creator_pubkey = buyer.to_string();
        let child = order.clone();

        // Act
        let result = handle_child_order(child, &order, None, &pool, None).await;

        // Assert
        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::UnexpectedError(_)))
        ));
    }

    #[tokio::test]
    async fn handle_child_order_fails_when_next_trade_is_missing() {
        // Arrange: sell-creator branch without a next trade key.
        let pool = create_test_pool().await;
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let order = fiat_sent_sell_order(seller, buyer);
        let child = order.clone();

        // Act
        let result = handle_child_order(child, &order, None, &pool, None).await;

        // Assert
        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::UnexpectedError(_)))
        ));
    }

    // ---------------------------------------------------------------
    // create_base_order / get_child_order
    // ---------------------------------------------------------------

    #[test]
    fn create_base_order_resets_trade_state_for_sell_orders() {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.next_trade_pubkey = Some(Keys::generate().public_key().to_string());
        order.next_trade_index = Some(9);

        let base = create_base_order(&order).unwrap();

        assert_ne!(base.id, order.id);
        assert_eq!(base.status, Status::Pending.to_string());
        assert_eq!(base.amount, 0);
        assert_eq!(base.preimage, None);
        assert_eq!(base.buyer_invoice, None);
        assert_eq!(base.range_parent_id, Some(order.id));
        // Sell orders clear the buyer side.
        assert_eq!(base.buyer_pubkey, None);
        assert_eq!(base.master_buyer_pubkey, None);
        assert_eq!(base.trade_index_buyer, None);
        // ... and keep the seller side.
        assert_eq!(base.seller_pubkey, order.seller_pubkey);
        // ... and drop the consumed next-trade rotation.
        assert_eq!(base.next_trade_pubkey, None);
        assert_eq!(base.next_trade_index, None);
    }

    #[test]
    fn create_base_order_clears_seller_side_for_buy_orders() {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.kind = mostro_core::order::Kind::Buy.to_string();

        let base = create_base_order(&order).unwrap();

        assert_eq!(base.seller_pubkey, None);
        assert_eq!(base.master_seller_pubkey, None);
        assert_eq!(base.trade_index_seller, None);
        assert_eq!(base.buyer_pubkey, order.buyer_pubkey);
    }

    #[test]
    fn create_base_order_rejects_invalid_kind() {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.kind = "bogus-kind".to_string();

        assert!(create_base_order(&order).is_err());
    }

    #[tokio::test]
    async fn get_child_order_returns_none_for_non_range_order() {
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let order = fiat_sent_sell_order(seller, buyer);
        let my_keys = Keys::generate();

        let (child, event) = get_child_order(&ctx, order, &my_keys).await.unwrap();

        assert!(child.is_none());
        assert!(event.is_none());
    }

    #[tokio::test]
    async fn get_child_order_consumes_range_when_remainder_equals_min() {
        // Arrange: user present in db → rating branch of create_order_event.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.max_amount = Some(100);
        order.min_amount = Some(50);
        order.fiat_amount = 50;
        crate::db::add_new_user(
            &pool,
            mostro_core::user::User::new(seller.to_string(), 0, 0, 0, 0, 0),
        )
        .await
        .unwrap();
        let my_keys = Keys::generate();

        // Act
        let (child, event) = get_child_order(&ctx, order, &my_keys).await.unwrap();

        // Assert: the child becomes a fixed-amount order at the minimum.
        let child = child.unwrap();
        let event = event.unwrap();
        assert_eq!(child.fiat_amount, 50);
        assert_eq!(child.max_amount, None);
        assert_eq!(child.min_amount, None);
        assert_eq!(child.event_id, event.id.to_string());
    }

    #[tokio::test]
    async fn get_child_order_keeps_range_when_remainder_exceeds_min() {
        // Arrange: user absent from db → fallback rating branch.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.max_amount = Some(100);
        order.min_amount = Some(10);
        order.fiat_amount = 40;
        let my_keys = Keys::generate();

        // Act
        let (child, event) = get_child_order(&ctx, order, &my_keys).await.unwrap();

        // Assert: the child keeps a shrunk range.
        let child = child.unwrap();
        assert!(event.is_some());
        assert_eq!(child.max_amount, Some(60));
        assert_eq!(child.min_amount, Some(10));
        assert_eq!(child.fiat_amount, 0);
    }

    #[tokio::test]
    async fn get_child_order_returns_none_when_remainder_below_min() {
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.max_amount = Some(100);
        order.min_amount = Some(80);
        order.fiat_amount = 50;
        let my_keys = Keys::generate();

        let (child, event) = get_child_order(&ctx, order, &my_keys).await.unwrap();

        assert!(child.is_none());
        assert!(event.is_none());
    }

    #[tokio::test]
    async fn get_child_order_returns_none_on_subtraction_overflow() {
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.max_amount = Some(i64::MIN);
        order.min_amount = Some(0);
        order.fiat_amount = 1;
        let my_keys = Keys::generate();

        let (child, event) = get_child_order(&ctx, order, &my_keys).await.unwrap();

        assert!(child.is_none());
        assert!(event.is_none());
    }

    // ---------------------------------------------------------------
    // do_payment / payment_success
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn do_payment_fails_without_buyer_invoice() {
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        let order = order.create(&pool).await.unwrap();
        let order_id = order.id;

        let result = do_payment(&ctx, order, None).await;

        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::InvoiceInvalidError))
        ));
        assert_payout_failure_recorded(&pool, order_id).await;
    }

    #[tokio::test]
    async fn do_payment_fails_when_amount_is_consumed_by_fee() {
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.buyer_invoice = Some("lnbc1notchecked".to_string());
        order.amount = 100;
        order.fee = 100;
        order.status = Status::SettledHoldInvoice.to_string();
        let order = order.create(&pool).await.unwrap();
        let order_id = order.id;

        let result = do_payment(&ctx, order, None).await;

        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::InvoiceInvalidError))
        ));
        assert_payout_failure_recorded(&pool, order_id).await;
    }

    /// An unusable buyer pubkey fails inside `dispatch_payout` *and* inside
    /// the bookkeeping's own `get_buyer_pubkey` call. The retry state is still
    /// persisted, because it is written before the notification path — without
    /// that ordering the settled order would again carry neither the flag nor
    /// a payout marker. No message is enqueued: there is no key to send one to.
    #[tokio::test]
    async fn do_payment_records_the_failure_when_the_buyer_pubkey_is_unusable() {
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.buyer_invoice = Some("lnbc1notchecked".to_string());
        order.buyer_pubkey = None;
        order.status = Status::SettledHoldInvoice.to_string();
        let order = order.create(&pool).await.unwrap();
        let order_id = order.id;

        let result = do_payment(&ctx, order, None).await;

        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::InvalidPubkey))
        ));
        let db_order = Order::by_id(&pool, order_id).await.unwrap().unwrap();
        assert!(
            db_order.failed_payment,
            "the retry flag must survive a failed notification"
        );
        assert_eq!(db_order.payment_attempts, 1);
        assert!(
            queued_actions_for(order_id).await.is_empty(),
            "no buyer key, so nothing can be notified"
        );
    }

    /// Regression test for the stranded-order class: this exit is reached
    /// through `?`, and before the bookkeeping moved into `do_payment` it
    /// left a settled order with neither the retry flag nor a payout marker
    /// — invisible to both recovery jobs, with the buyer never notified.
    #[tokio::test]
    async fn do_payment_fails_fast_when_lnd_is_unreachable() {
        // Arrange: with the global config set to test defaults, the LND cert
        // path is invalid, so LndConnector::new() returns an error without
        // any network access.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.buyer_invoice = Some("lnbc1notchecked".to_string());
        order.status = Status::SettledHoldInvoice.to_string();
        let order = order.create(&pool).await.unwrap();
        let order_id = order.id;

        // Act
        let result = do_payment(&ctx, order, None).await;

        // Assert
        assert!(result.is_err());
        assert_payout_failure_recorded(&pool, order_id).await;
    }

    /// An expired regtest invoice: rejected by `validate_payout_invoice` on
    /// every chain, either for the currency or for having expired, so the
    /// assertion below does not depend on what `LN_STATUS` holds.
    const EXPIRED_INVOICE: &str = "lnbcrt500u1p3lzwdzpp5t9kgwgwd07y2lrwdscdnkqu4scrcgpm5pt9uwx0rxn5rxawlxlvqdqqcqzpgxqyz5vqsp5a6k7syfxeg8jy63rteywwjla5rrg2pvhedx8ajr2ltm4seydhsqq9qyyssq0n2uwlumsx4d0mtjm8tp7jw3y4da6p6z9gyyjac0d9xugf72lhh4snxpugek6n83geafue9ndgrhuhzk98xcecu2t3z56ut35mkammsqscqp0n";

    /// Stand-in LNURL-pay server: the well-known endpoint points at its own
    /// callback, which hands back `EXPIRED_INVOICE`.
    async fn start_lnurl_test_server() -> (String, tokio::task::JoinHandle<()>) {
        use axum::{routing::get, Json, Router};
        use serde_json::json;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let callback = format!("http://127.0.0.1:{port}/callback");

        let app = Router::new()
            .route(
                "/.well-known/lnurlp/payout",
                get(move || {
                    let callback = callback.clone();
                    async move {
                        Json(json!({
                            "tag": "payRequest",
                            "callback": callback,
                            "minSendable": 1,
                            "maxSendable": 100_000_000_000u64,
                            "metadata": "[[\"text/plain\",\"payout\"]]"
                        }))
                    }
                }),
            )
            .route(
                "/callback",
                get(|| async { Json(json!({ "pr": EXPIRED_INVOICE })) }),
            );

        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let lnurl = LnUrl {
            url: format!("http://127.0.0.1:{port}/.well-known/lnurlp/payout"),
        }
        .encode();

        (lnurl, handle)
    }

    /// An encoded LNURL is a payout destination `is_valid_invoice` accepts, so
    /// `do_payment` has to resolve it and validate the invoice it gets back.
    /// Reaching `InvoiceInvalidError` proves both happened: unresolved, the
    /// LNURL string would have travelled on to the LND connector instead.
    #[tokio::test]
    async fn do_payment_resolves_and_validates_an_encoded_lnurl() {
        init_global_config();
        // The mock LNURL server binds on loopback, which the LNURL host policy
        // forbids in production. Take the policy lock before flipping the flag
        // so a concurrent test cannot observe private hosts as allowed.
        let _policy_lock = crate::lnurl::AllowPrivateLnurlHostsGuard::lock_policy().await;
        let _allow_private = crate::lnurl::AllowPrivateLnurlHostsGuard::enable();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let (lnurl, server) = start_lnurl_test_server().await;

        let mut order = fiat_sent_sell_order(seller, buyer);
        order.buyer_invoice = Some(lnurl);
        order.status = Status::SettledHoldInvoice.to_string();
        let order = order.create(&pool).await.unwrap();
        let order_id = order.id;

        let result = do_payment(&ctx, order, None).await;

        assert!(
            matches!(
                result,
                Err(MostroInternalErr(ServiceError::InvoiceInvalidError))
            ),
            "the resolved invoice must be rejected before LND is contacted: {result:?}"
        );
        // This branch used to run the bookkeeping inline; `do_payment` now
        // owns it. `payment_attempts == 1` pins that it runs exactly once —
        // counting twice would silently halve the buyer's retry budget.
        assert_payout_failure_recorded(&pool, order_id).await;

        server.abort();
    }

    /// Produce a real `tokio::time::error::Elapsed` (it has no public
    /// constructor): a zero-duration timeout over a pending future.
    async fn elapsed() -> tokio::time::error::Elapsed {
        timeout(Duration::ZERO, std::future::pending::<()>())
            .await
            .unwrap_err()
    }

    fn send_err() -> MostroError {
        MostroInternalErr(ServiceError::LnPaymentError("boom".to_string()))
    }

    #[tokio::test]
    async fn dispatch_stream_end_needs_no_claim_action() {
        assert_eq!(
            classify_dispatch(Ok(Ok(())), None),
            DispatchVerdict::StreamEnded
        );
    }

    #[tokio::test]
    async fn dispatch_timeout_keeps_the_marker() {
        // The central safety invariant of the background dispatch: a
        // timed-out send must NEVER re-arm retry — the HTLC may still
        // settle, and re-arming against it risks a double payout.
        match classify_dispatch(Err(elapsed().await), None) {
            DispatchVerdict::KeepMarker(cause) => assert!(
                cause.contains(&format!(
                    "no terminal state after {}s",
                    PAYOUT_SEND_PAYMENT_TIMEOUT.as_secs()
                )),
                "cause must name the timeout: {cause}"
            ),
            other => panic!("a timed-out send must keep the marker, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn dispatch_rpc_error_with_inflight_payment_keeps_the_marker() {
        match classify_dispatch(Ok(Err(send_err())), Some(Ok(Some(PaymentStatus::InFlight)))) {
            DispatchVerdict::KeepMarker(cause) => {
                assert!(cause.contains("boom"), "cause must carry the send error")
            }
            other => panic!("an in-flight payment must keep the marker, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn dispatch_rpc_error_with_settled_payment_keeps_the_marker() {
        assert!(matches!(
            classify_dispatch(
                Ok(Err(send_err())),
                Some(Ok(Some(PaymentStatus::Succeeded)))
            ),
            DispatchVerdict::KeepMarker(_)
        ));
    }

    /// The duplicate refusal LND 0.19.1-beta returns (`AlreadyExists: ...`)
    /// must keep the claim and never re-arm retry: the payment is already at
    /// LND and its outcome is LND's to report.
    #[tokio::test]
    async fn dispatch_already_exists_keeps_the_marker() {
        for msg in [
            "AlreadyExists: payment is in transition",
            "AlreadyExists: invoice is already paid",
        ] {
            let err = MostroInternalErr(ServiceError::LnPaymentError(msg.to_string()));
            match classify_dispatch(Ok(Err(err)), None) {
                DispatchVerdict::KeepMarker(cause) => {
                    assert!(cause.contains(msg), "cause must name the refusal: {cause}")
                }
                other => panic!("{msg} must keep the marker, got {other:?}"),
            }
        }
    }

    /// The duplicate refusal keeps the claim even when the status lookup
    /// missed - a transient NotFound must not demote it into a retry.
    #[tokio::test]
    async fn dispatch_already_exists_keeps_the_marker_even_when_lookup_says_none() {
        let err = MostroInternalErr(ServiceError::LnPaymentError(
            "AlreadyExists: payment is in transition".to_string(),
        ));
        assert!(matches!(
            classify_dispatch(Ok(Err(err)), Some(Ok(None))),
            DispatchVerdict::KeepMarker(_)
        ));
    }

    /// An unrelated RPC error still re-arms retry when LND has no record:
    /// only the duplicate shapes are special.
    #[tokio::test]
    async fn dispatch_plain_rpc_error_with_no_record_still_rearms() {
        assert!(matches!(
            classify_dispatch(Ok(Err(send_err())), Some(Ok(None))),
            DispatchVerdict::ReArm(_)
        ));
    }

    #[tokio::test]
    async fn dispatch_rpc_error_with_initiated_payment_keeps_the_marker() {
        // `Initiated`: LND registered the payment but attempted no HTLC
        // yet. It may still go in flight and settle, so re-arming would
        // risk a double payout.
        assert!(matches!(
            classify_dispatch(
                Ok(Err(send_err())),
                Some(Ok(Some(PaymentStatus::Initiated)))
            ),
            DispatchVerdict::KeepMarker(_)
        ));
    }

    #[tokio::test]
    async fn dispatch_rpc_error_with_failed_lookup_keeps_the_marker() {
        // An unanswerable lookup cannot rule out an in-flight payment, so
        // the conservative direction is to keep the claim.
        assert!(matches!(
            classify_dispatch(
                Ok(Err(send_err())),
                Some(Err(MostroInternalErr(ServiceError::LnPaymentError(
                    "lookup down".to_string()
                ))))
            ),
            DispatchVerdict::KeepMarker(_)
        ));
    }

    #[tokio::test]
    async fn dispatch_rpc_error_with_failed_payment_rearms() {
        match classify_dispatch(Ok(Err(send_err())), Some(Ok(Some(PaymentStatus::Failed)))) {
            DispatchVerdict::ReArm(cause) => {
                assert!(cause.contains("boom"), "cause must carry the send error")
            }
            other => panic!("a failed payment must re-arm retry, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn dispatch_rpc_error_with_unknown_payment_rearms() {
        assert!(matches!(
            classify_dispatch(Ok(Err(send_err())), Some(Ok(Some(PaymentStatus::Unknown)))),
            DispatchVerdict::ReArm(_)
        ));
    }

    #[tokio::test]
    async fn dispatch_rpc_error_with_no_lnd_record_rearms() {
        assert!(matches!(
            classify_dispatch(Ok(Err(send_err())), Some(Ok(None))),
            DispatchVerdict::ReArm(_)
        ));
    }

    #[tokio::test]
    async fn dispatch_rpc_error_with_unusable_hash_rearms() {
        // No lookup was possible (hash undecodable): an in-flight payment
        // cannot be confirmed, so re-arm rather than strand the payout.
        assert!(matches!(
            classify_dispatch(Ok(Err(send_err())), None),
            DispatchVerdict::ReArm(_)
        ));
    }

    #[tokio::test]
    async fn payment_success_transitions_settled_order_to_success() {
        // Arrange
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        let mut order = order.create(&pool).await.unwrap();
        let my_keys = Keys::generate();

        // Act
        let result = payment_success(
            &ctx,
            &mut order,
            buyer,
            &my_keys,
            None,
            Some(chrono::Utc::now().timestamp()),
            0,
        )
        .await;

        // Assert: committed the transition (returns true) and notified the buyer.
        assert!(result.unwrap(), "a committed finalization returns true");
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Success.to_string());
        let actions = queued_actions_for(order.id).await;
        assert!(actions.contains(&Action::PurchaseCompleted));
        assert!(actions.contains(&Action::Rate));
    }

    #[tokio::test]
    async fn payment_success_skips_orders_already_processed() {
        // Arrange: DB row is Active, so the guarded UPDATE matches no rows.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::Active.to_string();
        let mut order = order.create(&pool).await.unwrap();
        let my_keys = Keys::generate();

        // Act
        let result = payment_success(
            &ctx,
            &mut order,
            buyer,
            &my_keys,
            None,
            Some(chrono::Utc::now().timestamp()),
            0,
        )
        .await;

        // Assert: the guarded UPDATE matched no rows (already finalized
        // elsewhere), so the call reports terminal (`true`) — the caller may
        // release the marker — but sends no duplicate notifications, and the
        // status is left untouched.
        assert!(
            result.unwrap(),
            "a no-op CAS (already processed) is terminal and returns true"
        );
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Active.to_string());
        let actions = queued_actions_for(order.id).await;
        assert!(!actions.contains(&Action::PurchaseCompleted));
        assert!(!actions.contains(&Action::Rate));
    }

    #[tokio::test]
    async fn payment_success_records_the_routing_fee() {
        // Arrange
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        let mut order = order.create(&pool).await.unwrap();
        let my_keys = Keys::generate();

        // Act
        let result = payment_success(
            &ctx,
            &mut order,
            buyer,
            &my_keys,
            None,
            Some(chrono::Utc::now().timestamp()),
            7,
        )
        .await;

        // Assert: the fee LND paid lands in orders.routing_fee with Success.
        assert!(result.unwrap());
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Success.to_string());
        assert_eq!(db_order.routing_fee, 7);
    }

    /// The immutable Success stamp as stored on the row.
    async fn success_at_of(pool: &SqlitePool, id: uuid::Uuid) -> Option<i64> {
        sqlx::query_scalar::<_, Option<i64>>("SELECT success_at FROM orders WHERE id = ?")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn payment_success_stamps_success_at_with_lnds_settle_time() {
        // The caller passes when LND settled the payout; that is the instant
        // stamped, not the wall clock of this test.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        let mut order = order.create(&pool).await.unwrap();
        let my_keys = Keys::generate();
        let settled_at = 1_700_000_123i64;

        let result =
            payment_success(&ctx, &mut order, buyer, &my_keys, None, Some(settled_at), 0).await;

        assert!(result.unwrap());
        assert_eq!(
            success_at_of(&pool, order.id).await,
            Some(settled_at),
            "success_at is LND's settle time, not the test's clock"
        );
    }

    #[tokio::test]
    async fn payment_success_stamps_success_at_when_lnds_time_is_unknown() {
        // `succeeded_at: None` means the node does not know when LND settled
        // it. The order still reached Success now, so the CAS stamps its own
        // commit instant rather than leaving the immutable column NULL — a
        // NULL would be read as "succeeded before every snapshot".
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        let mut order = order.create(&pool).await.unwrap();
        let my_keys = Keys::generate();
        let before = chrono::Utc::now().timestamp();

        let result = payment_success(&ctx, &mut order, buyer, &my_keys, None, None, 0).await;

        let after = chrono::Utc::now().timestamp();
        assert!(result.unwrap());
        let stamped = success_at_of(&pool, order.id).await;
        let at = stamped.expect("the Success CAS always stamps success_at");
        assert!(
            at >= before && at <= after,
            "the stamp is the CAS commit instant ({before}..={after}), got {at}"
        );
        // Not counted into the time-bounded health metrics either: `None` still
        // means "when unknown" for those.
        assert!(ctx.health_stats().last_success_in_memory().is_none());
    }

    #[tokio::test]
    async fn a_repeated_finalization_never_rewrites_success_at() {
        // A second `payment_success` on an already-Success order matches no
        // rows in the guarded UPDATE, so the original stamp survives.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        let mut order = order.create(&pool).await.unwrap();
        let my_keys = Keys::generate();
        let first_at = 1_700_000_111i64;

        assert!(
            payment_success(&ctx, &mut order, buyer, &my_keys, None, Some(first_at), 0)
                .await
                .unwrap()
        );
        assert_eq!(success_at_of(&pool, order.id).await, Some(first_at));

        // Re-run with a different timestamp: the WHERE guard (`status =
        // settled-hold-invoice`) no longer matches, so the row is untouched.
        let again = payment_success(
            &ctx,
            &mut order,
            buyer,
            &my_keys,
            None,
            Some(1_700_000_999),
            0,
        )
        .await;
        assert!(again.unwrap(), "a no-op CAS is still terminal");
        assert_eq!(
            success_at_of(&pool, order.id).await,
            Some(first_at),
            "the original success_at must survive a repeated finalization"
        );
    }

    #[tokio::test]
    async fn an_invalid_cas_leaves_success_at_unset() {
        // The order is not in settled-hold-invoice, so the guarded UPDATE
        // matches nothing: neither the status nor success_at changes.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::Active.to_string();
        let mut order = order.create(&pool).await.unwrap();
        let my_keys = Keys::generate();

        let result = payment_success(
            &ctx,
            &mut order,
            buyer,
            &my_keys,
            None,
            Some(1_700_000_123),
            0,
        )
        .await;

        assert!(result.unwrap());
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Active.to_string());
        assert_eq!(
            success_at_of(&pool, order.id).await,
            None,
            "a CAS that matched no row must not stamp success_at"
        );
    }

    #[tokio::test]
    async fn a_reconciled_success_stamps_lnds_resolved_at_and_clears_the_marker() {
        // End to end through the reconciler: LND's resolved_at becomes
        // success_at, and the existing payout_payment_hash cleanup is
        // unchanged — both in the same finalized transition.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let resolved_at = 1_700_000_321i64;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Succeeded),
            error: false,
            resolved_at: Some(resolved_at),
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Success.to_string());
        assert_eq!(
            success_at_of(&pool, id).await,
            Some(resolved_at),
            "the reconciled payout stamps LND's own settle time"
        );
        assert!(
            marker_of(&pool, id).await.is_none(),
            "marker released after finalize, unchanged"
        );
    }

    #[tokio::test]
    async fn a_reconciled_success_without_lnds_time_stamps_the_cas_instant() {
        // LND resolved the payment but left no settle time: the order still
        // reached Success now, so the immutable stamp is the CAS commit
        // instant — never NULL (NULL reads as "succeeded before any
        // snapshot"). The health metrics still stay out of this one, since
        // they treat an unknown time as unknown.
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let before = chrono::Utc::now().timestamp();
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Succeeded),
            error: false,
            resolved_at: None,
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();
        let after = chrono::Utc::now().timestamp();

        let at = success_at_of(&pool, id)
            .await
            .expect("the Success CAS always stamps success_at");
        assert!(
            at >= before && at <= after,
            "stamp is the CAS commit instant ({before}..={after}), got {at}"
        );
        assert!(ctx.health_stats().last_success_in_memory().is_none());
    }

    // --- reconcile_inflight_payout branch coverage (stubbed LND) ---

    /// Configurable LND stub: returns a fixed `PaymentStatus` (or an error) for
    /// every `lookup_payment_status`, so the four reconcile branches can be
    /// exercised without a live node.
    struct StubLnClient {
        status: Option<PaymentStatus>,
        error: bool,
        /// When LND resolved the payment (`PaymentLookup::resolved_at`).
        resolved_at: Option<i64>,
    }

    /// LND's reason for every `Failed` the stub reports: `no_route`, so a
    /// test can tell a mapped reason from the `other` fallback.
    const STUB_FAILURE_REASON: i32 =
        fedimint_tonic_lnd::lnrpc::PaymentFailureReason::FailureReasonNoRoute as i32;

    /// The routing fee the stub reports, for every status: a failed lookup
    /// carries one too, so a test can tell that only a success writes it.
    const STUB_FEE_SAT: i64 = 7;

    impl PayoutStatusLookup for StubLnClient {
        fn lookup_payment<'a>(
            &'a mut self,
            _payment_hash: &'a [u8],
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<Option<PaymentLookup>, MostroError>>
                    + Send
                    + 'a,
            >,
        > {
            let status = self.status;
            let error = self.error;
            let resolved_at = self.resolved_at;
            Box::pin(async move {
                if error {
                    Err(MostroInternalErr(ServiceError::LnPaymentError(
                        "stub".to_string(),
                    )))
                } else {
                    Ok(status.map(|status| PaymentLookup {
                        status,
                        resolved_at,
                        record_created_ns: None,
                        fee_sat: STUB_FEE_SAT,
                        failure_reason: match status {
                            PaymentStatus::Failed => STUB_FAILURE_REASON,
                            _ => 0,
                        },
                        failure_side: crate::lightning::failure::PayoutSide::Node,
                        htlc_in_flight: false,
                    }))
                }
            })
        }
    }

    /// Create a `settled-hold-invoice` order and claim a payout marker on it,
    /// returning `(order_id, payout_hash, claim_token)`.
    async fn settled_order_with_marker(pool: &SqlitePool) -> (uuid::Uuid, String, i64) {
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        let order = order.create(pool).await.unwrap();
        let hash = "a".repeat(64);
        let token = crate::db::claim_order_payout(pool, order.id, &hash)
            .await
            .unwrap()
            .expect("claim must win on a fresh order");
        (order.id, hash, token)
    }

    /// The claim identity token (`payout_claim_seq`), not the wall-clock
    /// `payout_claimed_at` — tests must compare the token with the token.
    async fn claim_seq_of(pool: &SqlitePool, id: uuid::Uuid) -> Option<i64> {
        sqlx::query_scalar::<_, Option<i64>>("SELECT payout_claim_seq FROM orders WHERE id = ?")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    async fn marker_of(pool: &SqlitePool, id: uuid::Uuid) -> Option<String> {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT payout_payment_hash FROM orders WHERE id = ?",
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn reconcile_succeeded_finalizes_and_clears_marker() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Succeeded),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Success.to_string());
        assert!(
            marker_of(&pool, id).await.is_none(),
            "marker released after finalize"
        );
    }

    /// The happy path: the claim is still ours and comes back re-stamped
    /// with a token later dispatch can keep using.
    #[tokio::test]
    async fn reconcile_succeeded_records_the_routing_fee() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Succeeded),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.routing_fee, STUB_FEE_SAT);
    }

    #[tokio::test]
    async fn reconcile_failed_leaves_the_routing_fee_untouched() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        sqlx::query("UPDATE orders SET routing_fee = 3 WHERE id = ?")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Failed),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert!(db_order.failed_payment, "the failure was processed");
        assert_eq!(db_order.routing_fee, 3);
    }

    #[tokio::test]
    async fn claim_heartbeat_refreshes_a_claim_that_is_still_ours() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;

        let beat = heartbeat_payout_claim(&ctx, id, &hash, token).await;

        assert!(
            matches!(beat, ClaimHeartbeat::Refreshed(_)),
            "a live claim must come back refreshed"
        );
    }

    /// A claim reconciliation re-armed belongs to a newer payout: retrying
    /// the write would be retrying the wrong answer, so this ends the
    /// dispatch at once rather than looping.
    #[tokio::test]
    async fn claim_heartbeat_reports_a_claim_that_is_no_longer_ours() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;

        let beat = heartbeat_payout_claim(&ctx, id, &hash, token - 1).await;

        assert!(
            matches!(beat, ClaimHeartbeat::Lost),
            "a stale token must not pass as a refresh"
        );
    }

    /// The regression this retry exists for: SQLite answers a contended
    /// write with `database is locked`, and the slot gate makes that
    /// routine — a payout can be gated for hours, heartbeating alongside
    /// every other gated payout and the reconciler. A database that cannot
    /// be written at all must still terminate, and say so, rather than
    /// spin; a database that is merely busy is retried, which is what keeps
    /// a healthy gated payout from being dropped and re-armed as failed.
    #[tokio::test]
    async fn claim_heartbeat_gives_up_only_after_retrying_an_unwritable_database() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        // Every write from here on fails, the way a permanently locked
        // database would answer.
        pool.close().await;

        let started = std::time::Instant::now();
        let beat = heartbeat_payout_claim(&ctx, id, &hash, token).await;

        assert!(
            matches!(beat, ClaimHeartbeat::Unwritable(_)),
            "an unwritable database must end the dispatch, not hang it"
        );
        // Five attempts at 100ms doubling: it really retried rather than
        // giving up on the first error.
        assert!(
            started.elapsed() >= PAYOUT_HEARTBEAT_BACKOFF * 3,
            "the heartbeat gave up without retrying: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn reconcile_failed_rearms_and_runs_bookkeeping() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Failed),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        assert!(marker_of(&pool, id).await.is_none(), "marker released");
        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert!(db_order.failed_payment, "retry re-armed");
        assert_eq!(
            db_order.payment_attempts, 1,
            "bookkeeping advanced payment_attempts"
        );
        assert!(
            queued_actions_for(id)
                .await
                .contains(&Action::PaymentFailed),
            "buyer notified on first failure"
        );
    }

    /// Codex review on #1066: a failed payout is counted once, by whoever
    /// wins the guarded re-arm. A second reconcile of the same (already
    /// released) claim, or one with a stale token, must not count it again.
    #[tokio::test]
    async fn a_failed_payout_is_counted_once() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Failed),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };
        let now = chrono::Utc::now().timestamp();

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();
        // The same snapshot reconciled again (another tick, or the watcher
        // racing): the claim is already gone.
        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();
        // A stale token that never owned the claim.
        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token - 1))
            .await
            .unwrap();

        let window = ctx.health_stats().payout_window(now);
        assert_eq!(window.failed, 1);
        assert_eq!(window.succeeded, 0);
        // Codex review on #1066: a reconciled failure keeps LND's reason
        // instead of falling back to `other`.
        assert_eq!(window.failure_reasons.get("no_route"), Some(&1));
        assert_eq!(window.failure_reasons.get("other"), None);
    }

    /// Codex review on #1066: a success is counted when the order is
    /// finalized, not when the marker is cleared, so a failing cleanup can
    /// neither lose it nor count it twice; the cleanup is retried.
    #[tokio::test]
    async fn a_paid_payout_is_counted_even_if_the_marker_cleanup_fails() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        sqlx::query(
            "CREATE TRIGGER busy_marker BEFORE UPDATE OF payout_payment_hash ON orders \
             WHEN NEW.payout_payment_hash IS NULL BEGIN SELECT RAISE(ABORT, 'busy'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
        let unblock = {
            let pool = pool.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                sqlx::query("DROP TRIGGER busy_marker")
                    .execute(&pool)
                    .await
                    .unwrap();
            })
        };
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Succeeded),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };
        let now = chrono::Utc::now().timestamp();

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();
        unblock.await.unwrap();

        assert_eq!(ctx.health_stats().payout_window(now).succeeded, 1);
        assert!(marker_of(&pool, id).await.is_none(), "cleanup retried");
        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Success.to_string());
    }

    /// Codex review on #1066: the success time's database write is off the
    /// finalization path; if it fails, the buyer is still notified, the
    /// claim is still cleared and the success is still known.
    #[tokio::test]
    async fn a_payout_is_finalized_even_if_the_success_time_cannot_be_saved() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        sqlx::query(
            "CREATE TRIGGER no_last_success BEFORE INSERT ON daemon_state \
             WHEN NEW.key = 'health_last_payout_success_at' \
             BEGIN SELECT RAISE(ABORT, 'busy'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Succeeded),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };
        let now = chrono::Utc::now().timestamp();

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Success.to_string());
        assert!(marker_of(&pool, id).await.is_none());
        assert!(queued_actions_for(id)
            .await
            .contains(&Action::PurchaseCompleted));
        assert_eq!(ctx.health_stats().payout_window(now).succeeded, 1);
        assert!(ctx.health_stats().last_success_in_memory().is_some());
    }

    #[tokio::test]
    async fn a_paid_payout_is_counted_once() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Succeeded),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };
        let now = chrono::Utc::now().timestamp();

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();
        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        let window = ctx.health_stats().payout_window(now);
        assert_eq!(window.succeeded, 1);
        assert_eq!(window.failed, 0);
    }

    /// Codex review on #1066: a payout recovered by reconciliation is
    /// counted at the time LND resolved it, so an hours-old success neither
    /// lands in the one-hour window nor looks like a recent payout.
    #[tokio::test]
    async fn a_reconciled_success_is_counted_at_lnds_time() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let now = chrono::Utc::now().timestamp();
        let settled_at = now - 3 * 3600;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Succeeded),
            error: false,
            resolved_at: Some(settled_at),
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Success.to_string());
        assert_eq!(ctx.health_stats().payout_window(now).succeeded, 0);
        assert_eq!(
            ctx.health_stats().last_success_in_memory(),
            Some(settled_at)
        );
    }

    /// Without LND's time, a recovered outcome stays out of the
    /// time-bounded metrics; the order is still finalized or re-armed.
    #[tokio::test]
    async fn a_reconciled_outcome_without_lnds_time_is_not_counted() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let now = chrono::Utc::now().timestamp();

        let (paid, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Succeeded),
            error: false,
            resolved_at: None,
        };
        reconcile_inflight_payout(&ctx, &mut ln, paid, &hash, Some(token))
            .await
            .unwrap();
        let db_order = Order::by_id(&pool, paid).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::Success.to_string());
        assert!(ctx.health_stats().last_success_in_memory().is_none());

        let (failed, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Failed),
            error: false,
            resolved_at: None,
        };
        reconcile_inflight_payout(&ctx, &mut ln, failed, &hash, Some(token))
            .await
            .unwrap();
        assert!(marker_of(&pool, failed).await.is_none(), "re-armed");

        let window = ctx.health_stats().payout_window(now);
        assert_eq!(window.attempts(), 0);
    }

    /// An hours-old failure recovered by reconciliation cannot trip the
    /// failure-rate rule; a recent one counts.
    #[tokio::test]
    async fn reconcile_lookup_error_keeps_the_claim_without_false_failure() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: None,
            error: true, // transport / gRPC failure, not a verdict on the payment
            resolved_at: None,
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        assert_eq!(
            marker_of(&pool, id).await.as_deref(),
            Some(hash.as_str()),
            "an unknown LND error must keep the claim"
        );
        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());
        assert!(
            !db_order.failed_payment,
            "an unknown LND error must not produce a false payment-failed"
        );
        assert_eq!(db_order.payment_attempts, 0, "no retry may be consumed");
        assert!(
            !queued_actions_for(id)
                .await
                .contains(&Action::PaymentFailed),
            "the buyer must not be told a payment failed when LND could not be asked"
        );
        assert_eq!(
            ctx.health_stats()
                .payout_window(chrono::Utc::now().timestamp())
                .failed,
            0
        );
    }

    /// LND reports `Unknown` for the hash: the payment existed but its final
    /// state is not known. Reconciliation re-arms the retry, but an `Unknown`
    /// is NOT a counted failure and must not be reported as one to the health
    /// counters (only a real `Failed` is).
    #[tokio::test]
    async fn reconcile_unknown_status_rearms_without_counting_a_failure() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::Unknown),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        assert!(
            marker_of(&pool, id).await.is_none(),
            "an unknown-status marker is re-armed, not kept"
        );
        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());
        assert!(db_order.failed_payment, "the retry job can pick it up");
        assert_eq!(
            ctx.health_stats()
                .payout_window(chrono::Utc::now().timestamp())
                .failed,
            0,
            "an Unknown is not a counted failure"
        );
        assert_eq!(db_order.payment_attempts, 1, "the retry is consumed once");
    }

    /// A transient `NotFound` (LND has not registered the payment yet, which
    /// regtest 0.19.1-beta reports for a moment after a send starts) must
    /// never be misread as a failure: a claim inside the grace window is
    /// filtered out by `find_inflight_payouts` and never reaches
    /// reconciliation, so nothing can re-arm retry or queue `PaymentFailed`
    /// for it. Only claims older than the grace cut-off are handed over.
    #[tokio::test]
    async fn reconcile_transient_not_found_is_filtered_by_grace() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;

        // A fresh claim (the claim just stamped) is inside the grace window:
        // the scheduler's selection must not hand it to reconciliation at all.
        let now = chrono::Utc::now().timestamp();
        let fresh = crate::db::find_inflight_payouts(&pool, now - 30)
            .await
            .unwrap();
        assert!(
            !fresh.iter().any(|(order_id, _, _)| *order_id == id),
            "a fresh claim must not be selected for reconciliation during grace"
        );

        // And when it does reach reconcile (grace elapsed → stale claim), the
        // NotFound path is a reclaim, not a failure verdict: the claim keeps
        // its hash and no PaymentFailed is emitted by the NotFound itself.
        let mut ln = StubLnClient {
            status: None, // Ok(None) - transient NotFound
            error: false,
            resolved_at: None,
        };
        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        assert_eq!(
            marker_of(&pool, id).await.as_deref(),
            Some(hash.as_str()),
            "NotFound must not clear the marker"
        );
    }

    /// An hours-old failure recovered by reconciliation cannot trip the
    /// failure-rate rule; a recent one counts.
    #[tokio::test]
    async fn a_reconciled_failure_is_counted_at_lnds_time() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let now = chrono::Utc::now().timestamp();
        for resolved_at in [now - 3 * 3600, now - 60] {
            let (id, hash, token) = settled_order_with_marker(&pool).await;
            let mut ln = StubLnClient {
                status: Some(PaymentStatus::Failed),
                error: false,
                resolved_at: Some(resolved_at),
            };
            reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
                .await
                .unwrap();
        }

        assert_eq!(ctx.health_stats().payout_window(now).failed, 1);
    }

    #[tokio::test]
    async fn reconcile_inflight_is_a_noop() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: Some(PaymentStatus::InFlight),
            error: false,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        assert_eq!(
            marker_of(&pool, id).await.as_deref(),
            Some(hash.as_str()),
            "an in-flight payout keeps its marker"
        );
        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());
        assert!(!db_order.failed_payment, "in-flight must not re-arm retry");
    }

    /// `Ok(None)` on a claimed row (`payout_claimed_at` set). Only stale
    /// claims reach reconciliation (the grace window is applied by
    /// `find_inflight_payouts`; a fresh claim is never handed here), so a
    /// NotFound is treated as "the send never reached LND": the claim is
    /// taken over atomically and the resend is dispatched under the new
    /// token — NOT a failure verdict. The marker keeps its hash and the
    /// NotFound itself never calls `fail_order_payout` (no direct
    /// re-arm/`payment-failed` from a NotFound).
    #[tokio::test]
    async fn reconcile_not_found_with_claim_reclaims_and_keeps_the_marker() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;
        let mut ln = StubLnClient {
            status: None, // Ok(None) - LND has no record
            error: false,
            resolved_at: None,
        };

        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        assert_eq!(
            marker_of(&pool, id).await.as_deref(),
            Some(hash.as_str()),
            "the marker must keep its hash on NotFound"
        );
        // The claim token (the monotonic seq) moved strictly forward (reclaim)
        // instead of the row being cleared/re-armed by a failure path.
        let new_token = claim_seq_of(&pool, id).await;
        assert!(
            new_token.is_some(),
            "the stale claim must be taken over, not cleared"
        );
        assert!(
            new_token.unwrap() > token,
            "the reclaim token must strictly advance: {token} -> {new_token:?}"
        );
        let db_order = Order::by_id(&pool, id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());
    }

    /// `Ok(None)` on a recovery row (`payout_claimed_at` NULL): nothing was
    /// ever sent, so the recovery continues - `do_payment` takes the recovery
    /// claim on the hash the row already carries. Without a live LND the send
    /// itself fails, but the claim marker must be taken and the row must not
    /// be marked failed by the NotFound.
    /// A stale claim (`payout_claimed_at` set, LND says NotFound) is taken
    /// over and the payout retried: the claim timestamp moves, the marker
    /// keeps its hash. Without a live LND `do_payment` cannot send, but the
    /// reclaim must have happened - the row is no longer stuck on the old
    /// claim.
    #[tokio::test]
    async fn reconcile_not_found_with_stale_claim_reclaims_and_retries() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let (id, hash, token) = settled_order_with_marker(&pool).await;

        let mut ln = StubLnClient {
            status: None,
            error: false,
            resolved_at: None,
        };

        // The reconcile caller passes the claim it observed; grace has
        // already elapsed by the time `find_inflight_payouts` hands the row
        // over, so any observed token is stale.
        reconcile_inflight_payout(&ctx, &mut ln, id, &hash, Some(token))
            .await
            .unwrap();

        let after = claim_seq_of(&pool, id).await;
        match after {
            Some(new_token) => assert!(
                new_token > token,
                "the claim token (seq) must strictly advance on a reclaim: {token} -> {new_token}"
            ),
            None => panic!("the marker hash must stay after a reclaim"),
        }
        assert_eq!(
            marker_of(&pool, id).await.as_deref(),
            Some(hash.as_str()),
            "the payout hash must be unchanged by the reclaim"
        );
    }

    #[tokio::test]
    async fn reconcile_not_found_without_claim_attempts_the_recovery_payout() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);

        // A recovery row: hash written, no claim timestamp.
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        let order = order.create(&pool).await.unwrap();
        let hash = "b".repeat(64);
        sqlx::query("UPDATE orders SET payout_payment_hash = ?1 WHERE id = ?2")
            .bind(&hash)
            .bind(order.id)
            .execute(&pool)
            .await
            .unwrap();

        let mut ln = StubLnClient {
            status: None,
            error: false,
            resolved_at: None,
        };

        reconcile_inflight_payout(&ctx, &mut ln, order.id, &hash, None)
            .await
            .unwrap();

        // The recovery path itself must not have finalised the order as
        // Success (no payment happened - do_payment cannot reach LND here)
        // and must not have cancelled it. `do_payment` may have recorded a
        // failure of its own (its LND connect fails in a test), but the row
        // stays in settled-hold-invoice, still recoverable.
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(
            db_order.status,
            Status::SettledHoldInvoice.to_string(),
            "the recovery path must leave the order recoverable"
        );
        assert_eq!(
            db_order.status, "settled-hold-invoice",
            "NotFound with no claim must not move the order off settled-hold-invoice"
        );
    }

    #[tokio::test]
    async fn reconcile_malformed_hash_rearms_without_lookup() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::SettledHoldInvoice.to_string();
        let order = order.create(&pool).await.unwrap();
        // Force a corrupt (non-32-byte) marker directly; the claim token is
        // the monotonic seq (1000 here), the wall-clock stamp the grace reads.
        sqlx::query(
            "UPDATE orders SET payout_payment_hash = ?, payout_claimed_at = ?, \
                    payout_claim_seq = ? WHERE id = ?",
        )
        .bind("abc")
        .bind(1000_i64)
        .bind(1000_i64)
        .bind(order.id)
        .execute(&pool)
        .await
        .unwrap();

        // Stub set to error to prove it is never consulted for a malformed hash.
        let mut ln = StubLnClient {
            status: None,
            error: true,
            resolved_at: Some(chrono::Utc::now().timestamp()),
        };
        reconcile_inflight_payout(&ctx, &mut ln, order.id, "abc", Some(1000))
            .await
            .unwrap();

        assert!(
            marker_of(&pool, order.id).await.is_none(),
            "malformed marker cleared"
        );
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert!(db_order.failed_payment, "malformed marker re-arms retry");
    }

    #[tokio::test]
    async fn release_action_cashu_fiat_sent_to_settled_hold_invoice() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.cashu_mint_url = Some("https://mint.example.com".to_string());
        order.cashu_escrow_token = Some("cashu-token".to_string());
        let order = order.create(&pool).await.unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        assert!(result.is_ok());
        let db_order = Order::by_id(&pool, order.id).await.unwrap().unwrap();
        assert_eq!(db_order.status, Status::SettledHoldInvoice.to_string());
        let queued = queued_actions_for(order.id).await;
        assert!(queued.contains(&Action::Released));
    }

    #[tokio::test]
    async fn release_action_cashu_rejects_non_seller_sender() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.cashu_mint_url = Some("https://mint.example.com".to_string());
        order.cashu_escrow_token = Some("cashu-token".to_string());
        let order = order.create(&pool).await.unwrap();
        let intruder = Keys::generate().public_key();
        let event = create_unwrapped_message_with_pubkey(intruder);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::InvalidPeer))
        ));
    }

    #[tokio::test]
    async fn release_action_cashu_rejects_wrong_status() {
        init_global_config();
        let pool = create_test_pool().await;
        let ctx = build_ctx(&pool);
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let mut order = fiat_sent_sell_order(seller, buyer);
        order.status = Status::Active.to_string();
        order.cashu_mint_url = Some("https://mint.example.com".to_string());
        order.cashu_escrow_token = Some("cashu-token".to_string());
        let order = order.create(&pool).await.unwrap();
        let event = create_unwrapped_message_with_pubkey(seller);
        let msg = release_message(order.id, None);
        let my_keys = Keys::generate();
        let mut escrow = StubEscrow;

        let result = release_action(&ctx, msg, &event, &my_keys, &mut escrow).await;

        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::NotAllowedByStatus))
        ));
    }
}
