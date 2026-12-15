use crate::app::bond::{self, BondSlashReason};
use crate::app::context::AppContext;
use crate::db::{
    ensure_dispute_finalize_permission, find_dispute_by_order_id, is_assigned_solver,
    is_dispute_taken_by_admin,
};
use crate::nip33::{create_dispute_event_tags, new_dispute_event};
use crate::util::{enqueue_order_msg, get_order, settle_seller_hold_invoice, update_order_event};

use mostro_core::db::Crud;
use mostro_core::prelude::*;
use nostr_sdk::prelude::*;
use std::str::FromStr;
use tracing::error;

use super::release::do_payment;

pub async fn admin_settle_action<L>(
    ctx: &AppContext,
    msg: Message,
    event: &UnwrappedMessage,
    my_keys: &Keys,
    ln_client: &mut L,
) -> Result<(), MostroError>
where
    L: crate::escrow::EscrowBackend + crate::app::bond::slash::SettleLightning + Send,
{
    let pool = ctx.pool();
    // Get request id
    let request_id = msg.get_inner_message_kind().request_id;
    // Get order
    let order = get_order(&msg, pool).await?;

    match is_assigned_solver(pool, &event.identity.to_string(), order.id).await {
        Ok(false) => {
            // Check if admin has taken over the dispute
            if is_dispute_taken_by_admin(pool, order.id, &my_keys.public_key().to_string()).await? {
                return Err(MostroCantDo(
                    mostro_core::error::CantDoReason::DisputeTakenByAdmin,
                ));
            } else {
                return Err(MostroCantDo(
                    mostro_core::error::CantDoReason::IsNotYourDispute,
                ));
            }
        }
        Err(e) => {
            return Err(MostroInternalErr(ServiceError::DbAccessError(
                e.to_string(),
            )));
        }
        _ => {}
    }

    ensure_dispute_finalize_permission(
        pool,
        &event.identity.to_string(),
        &my_keys.public_key().to_string(),
        order.id,
    )
    .await?;

    // Was order cooperatively cancelled?
    if order.check_status(Status::CooperativelyCanceled).is_ok() {
        enqueue_order_msg(
            request_id,
            Some(order.id),
            Action::CooperativeCancelAccepted,
            None,
            event.identity,
            msg.get_inner_message_kind().trade_index,
        )
        .await;

        return Ok(());
    }

    if let Err(cause) = order.check_status(Status::Dispute) {
        return Err(MostroCantDo(cause));
    }

    // Phase 2: extract and validate the optional `BondResolution` payload
    // here — after the status guards above (which are non-destructive
    // early returns, so an admin retry against an already-cooperatively-
    // cancelled or out-of-dispute order still gets the prior status-
    // driven response) and before any trade-side mutation
    // (`settle_seller_hold_invoice` / `update_order_event` below). On a
    // `slash_*=true` for a side with no `Locked` bond row we return
    // `CantDo(InvalidPayload)` and the trade does not settle; the solver
    // resends a corrected directive. Absent payload ≡
    // `BondResolution { false, false }` ≡ Phase 1 behaviour (release all
    // active bonds, slash none). See `docs/ANTI_ABUSE_BOND.md` §7.3.
    let bond_resolution = bond::extract_bond_resolution(&msg);
    bond::validate_bond_resolution(pool, &order, &bond_resolution).await?;

    // Resolve the dispute initiator *before* the settle (#805, same class as
    // the fix applied to `admin_cancel`). `settle_seller_hold_invoice` is
    // irreversible: resolving the initiator afterwards meant a rejected
    // request had already moved the escrow, and the early return then also
    // skipped the `AdminSettled` fan-out and the bond resolution below.
    let dispute_initiator = match (order.seller_dispute, order.buyer_dispute) {
        (true, false) => "seller",
        (false, true) => "buyer",
        (seller_dispute, buyer_dispute) => {
            // Only reachable through a corrupted row — `dispute_action`
            // gates on `Active`/`FiatSent`, so exactly one flag is set by
            // the time an order reaches `Dispute`.
            error!(
                order_id = %order.id,
                seller_dispute,
                buyer_dispute,
                "admin_settle: ambiguous dispute initiator flags; refusing before the escrow is settled"
            );
            return Err(MostroInternalErr(ServiceError::DisputeEventError));
        }
    };

    // Settle seller hold invoice
    settle_seller_hold_invoice(event, ln_client, Action::AdminSettled, true, &order)
        .await
        .map_err(|e| MostroInternalErr(ServiceError::LnNodeError(e.to_string())))?;
    // Update order event
    let order_updated = update_order_event(my_keys, Status::SettledHoldInvoice, &order)
        .await
        .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;

    // Persist the status change to DB before calling do_payment (same reason as release_action)
    let result = sqlx::query(
        "UPDATE orders SET status = ?, event_id = ?, hold_settled_at = ? \
             WHERE id = ? AND status = ?",
    )
    .bind(&order_updated.status)
    .bind(&order_updated.event_id)
    .bind(chrono::Utc::now().timestamp())
    .bind(order_updated.id)
    .bind(Status::Dispute.to_string())
    .execute(pool)
    .await
    .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;

    // The DB UPDATE can lose to the settlement callback
    // (`hold_invoice_settlement`): LND's SETTLED replay may land between our
    // `settle_seller_hold_invoice` call and this UPDATE, and the callback
    // performs the same transition itself (status + hold_settled_at +
    // payout_payment_hash, guarded on the pre-settlement state) before we do.
    // The callback also starts the buyer payout, but everything *else* here —
    // the dispute row/Settled event, the `AdminSettled` fan-out, the bond
    // resolution and the range maker close — is still ours to do. Returning
    // early would silently drop all of it.
    //
    // A failed CAS is not proof "somebody else finished": only the row that
    // is already `settled-hold-invoice` with the payout hash of *our* buyer
    // invoice is the callback's shape. Any other status or hash means the
    // order is no longer ours to settle.
    let won_by_callback = if result.rows_affected() == 0 {
        let settled_hash = order_updated
            .buyer_invoice
            .as_deref()
            .and_then(|invoice| crate::lightning::invoice::decode_invoice(invoice).ok())
            .map(|invoice| crate::util::bytes_to_string(invoice.payment_hash().as_ref()));
        let row: Option<(String, Option<String>)> =
            sqlx::query_as("SELECT status, payout_payment_hash FROM orders WHERE id = ?")
                .bind(order_updated.id)
                .fetch_optional(pool)
                .await
                .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;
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
            order_updated.id
        );
        return Ok(());
    }

    // we check if there is a dispute
    let dispute = find_dispute_by_order_id(pool, order.id).await;

    if let Ok(mut d) = dispute {
        let dispute_id = d.id;
        let opened_at = d.created_at;
        // we update the dispute
        d.status = DisputeStatus::Settled.to_string();
        d.update(pool)
            .await
            .map_err(|e| MostroInternalErr(ServiceError::DbAccessError(e.to_string())))?;

        // We create a tag to show status of the dispute
        let tags = create_dispute_event_tags(
            DisputeStatus::Settled.to_string(),
            dispute_initiator,
            opened_at,
            ctx.settings().mostro.name.as_deref(),
        );

        // nip33 kind with dispute id as identifier (kind 38386 for disputes)
        let event = new_dispute_event(my_keys, "", dispute_id.to_string(), tags)
            .map_err(|e| MostroInternalErr(ServiceError::NostrError(e.to_string())))?;

        // Print event dispute with update
        tracing::info!("Dispute event to be published: {event:#?}");

        let client = ctx.nostr_client();
        if let Err(e) = client.send_event(&event).await {
            error!("Failed to send dispute settlement event: {}", e);
        }
    }

    // Send message to event creator
    enqueue_order_msg(
        request_id,
        Some(order_updated.id),
        Action::AdminSettled,
        None,
        event.sender,
        msg.get_inner_message_kind().trade_index,
    )
    .await;

    // Send message to seller and buyer
    if let Some(ref seller_pubkey) = order_updated.seller_pubkey {
        enqueue_order_msg(
            None,
            Some(order_updated.id),
            Action::AdminSettled,
            None,
            PublicKey::from_str(seller_pubkey)
                .map_err(|_| MostroInternalErr(ServiceError::InvalidPubkey))?,
            msg.get_inner_message_kind().trade_index,
        )
        .await;
    }
    // Send message to buyer
    if let Some(ref buyer_pubkey) = order_updated.buyer_pubkey {
        enqueue_order_msg(
            None,
            Some(order_updated.id),
            Action::AdminSettled,
            None,
            PublicKey::from_str(buyer_pubkey)
                .map_err(|_| MostroInternalErr(ServiceError::InvalidPubkey))?,
            msg.get_inner_message_kind().trade_index,
        )
        .await;
    }
    // Phase 2: apply the solver's `BondResolution` (release-by-default
    // when absent, otherwise slash the flagged sides). Slashed bonds
    // have their hold invoices settled immediately; the recipient
    // payout (asking the winning counterparty for a bolt11,
    // `send_payment`, retries, forfeiture on the long-stop window) is
    // still Phase 3's job.
    // #768: notify each slashed party with a best-effort `BondSlashed`
    // forfeiture notice, mirroring the timeout-slash path. Only confirmed
    // slashes are returned, so a dropped settle never produces an untruthful
    // notice and an idempotent retry never re-notifies.
    match bond::apply_bond_resolution(
        pool,
        ln_client,
        &order_updated,
        &bond_resolution,
        BondSlashReason::LostDispute,
    )
    .await
    {
        Ok(slashed_rows) => {
            for slashed in &slashed_rows {
                bond::notify_bond_slashed(&order_updated, slashed).await;
            }
        }
        Err(e) => {
            tracing::warn!(
                order_id = %order_updated.id,
                "admin_settle: bond resolution apply failed: {}", e
            );
        }
    }

    // Phase 6: a dispute resolution ends the range (no remainder is
    // republished), so resolve the maker bond at close — settle the parent
    // HTLC once and refund the unslashed remainder if any slice was slashed,
    // otherwise release. A no-op for non-range maker bonds (already handled
    // inline by `apply_bond_resolution`) and for orders with no maker bond.
    if let Err(e) = bond::resolve_range_maker_bond_at_close(pool, ln_client, &order_updated).await {
        tracing::warn!(
            order_id = %order_updated.id,
            "admin_settle: maker bond close failed: {}", e
        );
    }

    let _ = do_payment(ctx, order_updated, request_id).await;

    Ok(())
}

#[cfg(test)]
mod handler_tests {
    use super::*;
    use crate::app::context::test_utils::{test_settings, TestContextBuilder};
    use crate::lightning::LndConnector;
    use async_trait::async_trait;
    use sqlx::SqlitePool;
    use std::sync::Arc;

    async fn setup_pool() -> Arc<SqlitePool> {
        let pool = Arc::new(SqlitePool::connect("sqlite::memory:").await.unwrap());
        sqlx::migrate!("./migrations")
            .run(pool.as_ref())
            .await
            .unwrap();
        pool
    }

    fn build_ctx(pool: Arc<SqlitePool>) -> AppContext {
        let _ = crate::config::MOSTRO_CONFIG.set(test_settings());
        TestContextBuilder::new()
            .with_pool(pool)
            .with_settings(test_settings())
            .build()
    }

    /// Real `LndConnector` against a dead endpoint: `connect` is lazy so it
    /// always builds, but every RPC fails fast. Handlers take `&mut
    /// LndConnector` by value, so tests must supply one even for paths that
    /// return before any LND call.
    async fn dead_lnd() -> LndConnector {
        let dir = std::env::temp_dir().join(format!("mostro-test-lnd-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let cert = dir.join("tls.cert");
        let mac = dir.join("admin.macaroon");
        std::fs::write(&cert, b"").unwrap();
        std::fs::write(&mac, [1u8, 2u8]).unwrap();
        let client = fedimint_tonic_lnd::connect(
            "https://127.0.0.1:1".to_string(),
            cert.to_str().unwrap().to_string(),
            mac.to_str().unwrap().to_string(),
        )
        .await
        .expect("lazy connect never dials");
        LndConnector { client }
    }

    /// `event.identity` is the seal signer the admin-gating checks against;
    /// `sender` is the trade key.
    fn admin_event(identity: PublicKey) -> UnwrappedMessage {
        UnwrappedMessage {
            message: Message::new_order(None, Some(1), None, Action::AdminSettle, None),
            signature: None,
            sender: Keys::generate().public_key(),
            identity,
            created_at: Timestamp::now(),
        }
    }

    fn dispute_order(seller: PublicKey, buyer: PublicKey) -> Order {
        Order {
            id: uuid::Uuid::new_v4(),
            status: Status::Dispute.to_string(),
            kind: mostro_core::order::Kind::Sell.to_string(),
            fiat_code: "USD".to_string(),
            creator_pubkey: seller.to_string(),
            seller_pubkey: Some(seller.to_string()),
            buyer_pubkey: Some(buyer.to_string()),
            amount: 21_000,
            fee: 210,
            ..Default::default()
        }
    }

    async fn assign_solver(pool: &SqlitePool, order_id: uuid::Uuid, solver: &PublicKey) {
        // `Dispute::new` always starts in `Initiated`; the admin-takeover
        // detection queries for `in-progress`, so set it explicitly.
        let mut dispute = Dispute::new(order_id, Status::Dispute.to_string());
        dispute.status = DisputeStatus::InProgress.to_string();
        dispute.solver_pubkey = Some(solver.to_string());
        dispute.create(pool).await.unwrap();
    }

    fn settle_msg(order_id: uuid::Uuid) -> Message {
        Message::new_order(Some(order_id), Some(1), None, Action::AdminSettle, None)
    }

    async fn queued_actions_for(destination: PublicKey) -> Vec<Action> {
        crate::config::MESSAGE_QUEUES
            .queue_order_msg
            .read()
            .await
            .iter()
            .filter(|(_, pk)| *pk == destination)
            .map(|(m, _)| m.get_inner_message_kind().action.clone())
            .collect()
    }

    #[tokio::test]
    async fn fails_when_order_missing() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool);
        let mut ln = dead_lnd().await;
        let admin = Keys::generate();

        let result = admin_settle_action(
            &ctx,
            settle_msg(uuid::Uuid::new_v4()),
            &admin_event(admin.public_key()),
            &admin,
            &mut ln,
        )
        .await;

        assert!(matches!(result, Err(MostroCantDo(CantDoReason::NotFound))));
    }

    #[tokio::test]
    async fn rejects_caller_not_assigned_and_no_admin_takeover() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let mut ln = dead_lnd().await;
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();

        let order = dispute_order(seller, buyer)
            .create(ctx.pool())
            .await
            .unwrap();

        // No dispute row → not assigned and not taken by admin.
        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(Keys::generate().public_key()),
            &admin,
            &mut ln,
        )
        .await;

        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::IsNotYourDispute))
        ));
    }

    #[tokio::test]
    async fn reports_admin_takeover_when_dispute_in_progress_with_admin() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let mut ln = dead_lnd().await;
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();

        let order = dispute_order(seller, buyer)
            .create(ctx.pool())
            .await
            .unwrap();
        // Dispute is in-progress and taken over by the admin (mostro) key.
        assign_solver(ctx.pool(), order.id, &admin.public_key()).await;

        // Caller is some unrelated solver key, not assigned.
        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(Keys::generate().public_key()),
            &admin,
            &mut ln,
        )
        .await;

        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::DisputeTakenByAdmin))
        ));
    }

    /// Caller is the assigned solver but is neither the admin key nor a
    /// read-write solver user row → `ensure_dispute_finalize_permission`
    /// rejects with `NotAuthorized`.
    #[tokio::test]
    async fn rejects_assigned_solver_without_write_permission() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let mut ln = dead_lnd().await;
        let admin = Keys::generate();
        let solver = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();

        let order = dispute_order(seller, buyer)
            .create(ctx.pool())
            .await
            .unwrap();
        assign_solver(ctx.pool(), order.id, &solver.public_key()).await;

        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(solver.public_key()),
            &admin,
            &mut ln,
        )
        .await;

        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::NotAuthorized))
        ));
    }

    /// A cooperatively-cancelled order short-circuits: the admin (whose
    /// identity == the mostro key, so the finalize-permission admin
    /// shortcut applies) is acknowledged and the handler returns `Ok`
    /// before any settle.
    #[tokio::test]
    async fn cooperatively_cancelled_order_acknowledges_admin() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let mut ln = dead_lnd().await;
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();

        let mut order = dispute_order(seller, buyer);
        order.status = Status::CooperativelyCanceled.to_string();
        let order = order.create(ctx.pool()).await.unwrap();
        // Admin identity is the assigned solver → finalize permission via
        // the caller==admin shortcut.
        assign_solver(ctx.pool(), order.id, &admin.public_key()).await;

        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(admin.public_key()),
            &admin,
            &mut ln,
        )
        .await;

        assert!(
            result.is_ok(),
            "coop-cancel must ack and return Ok: {result:?}"
        );
        assert!(queued_actions_for(admin.public_key())
            .await
            .contains(&Action::CooperativeCancelAccepted));
    }

    /// An order that is neither cooperatively-cancelled nor in dispute is
    /// rejected by the status guard.
    #[tokio::test]
    async fn rejects_order_not_in_dispute() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let mut ln = dead_lnd().await;
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();

        let mut order = dispute_order(seller, buyer);
        order.status = Status::Active.to_string();
        let order = order.create(ctx.pool()).await.unwrap();
        assign_solver(ctx.pool(), order.id, &admin.public_key()).await;

        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(admin.public_key()),
            &admin,
            &mut ln,
        )
        .await;

        assert!(matches!(
            result,
            Err(MostroCantDo(CantDoReason::InvalidOrderStatus))
        ));
    }

    /// Same invariant as `admin_cancel` (#805): with the initiator flags
    /// unset, the request must be rejected *before* the irreversible
    /// `settle_seller_hold_invoice`. Pre-fix the initiator was resolved
    /// after the settle, so this order reached the settle seam and returned
    /// `LnNodeError` — the escrow moved on a request that was then rejected,
    /// skipping the `AdminSettled` fan-out and the bond resolution.
    #[tokio::test]
    async fn dispute_without_initiator_flag_errors_before_settling() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let mut ln = dead_lnd().await;
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();

        // Neither side flagged as initiator; `preimage` is left as the
        // dispute-order default so the settle seam is genuinely reachable.
        let order = dispute_order(seller, buyer)
            .create(ctx.pool())
            .await
            .unwrap();
        assign_solver(ctx.pool(), order.id, &admin.public_key()).await;

        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(admin.public_key()),
            &admin,
            &mut ln,
        )
        .await;

        assert!(
            matches!(
                result,
                Err(MostroInternalErr(ServiceError::DisputeEventError))
            ),
            "expected the initiator check to reject before the settle, got {result:?}"
        );

        let stored = Order::by_id(ctx.pool(), order.id).await.unwrap().unwrap();
        assert_eq!(stored.status, Status::Dispute.to_string());
    }

    // ---- settlement callback race (admin_settle) -------------------------
    //
    // The admin path has the same seam as `release_action`: the LND
    // SettleInvoice call happens before the admin's DB UPDATE, and the
    // SETTLED callback (`flow::hold_invoice_settlement`) may perform the
    // same transition first. The admin's UPDATE then matches zero rows —
    // and must not skip the dispute close, the `AdminSettled` fan-out, the
    // bond resolution and the payout.

    /// Escrow stub whose `settle_hold_invoice` (the LND SettleInvoice call)
    /// performs the callback's transition first, then returns Ok: the admin
    /// update will find zero rows and must continue the rest of its work.
    struct CallbackWinsAdminEscrow {
        pool: Arc<SqlitePool>,
        order_id: uuid::Uuid,
        payout_invoice: String,
    }

    #[async_trait]
    impl crate::escrow::EscrowBackend for CallbackWinsAdminEscrow {
        async fn create_hold_invoice(
            &mut self,
            _description: &str,
            _amount: i64,
        ) -> Result<(String, Vec<u8>, Vec<u8>), MostroError> {
            Ok(("lnbc1".to_string(), vec![0u8; 32], vec![1u8; 32]))
        }

        async fn settle_hold_invoice(&mut self, _preimage: &str) -> Result<(), MostroError> {
            let payout_hash = crate::util::bytes_to_string(
                crate::lightning::invoice::decode_invoice(&self.payout_invoice)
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
            .execute(self.pool.as_ref())
            .await
            .unwrap();
            assert_eq!(updated.rows_affected(), 1, "callback wins the transition");
            Ok(())
        }

        async fn cancel_hold_invoice(&mut self, _hash: &str) -> Result<(), MostroError> {
            Ok(())
        }
    }

    impl crate::app::bond::slash::SettleLightning for CallbackWinsAdminEscrow {
        fn settle_hold_invoice<'a>(
            &'a mut self,
            _preimage: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), MostroError>> + Send + 'a>>
        {
            Box::pin(async { Ok(()) })
        }
    }

    /// Escrow stub that just settles successfully (the admin wins the DB
    /// UPDATE itself; no callback).
    struct SettleOkEscrow;

    #[async_trait]
    impl crate::escrow::EscrowBackend for SettleOkEscrow {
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

    impl crate::app::bond::slash::SettleLightning for SettleOkEscrow {
        fn settle_hold_invoice<'a>(
            &'a mut self,
            _preimage: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), MostroError>> + Send + 'a>>
        {
            Box::pin(async { Ok(()) })
        }
    }

    /// The same invoice fixture the release tests use: a real regtest bolt11
    /// so the payout hash path has something to decode.
    const ADMIN_TEST_INVOICE: &str = "lnbcrt500u1p3lzwdzpp5t9kgwgwd07y2lrwdscdnkqu4scrcgpm5pt9uwx0rxn5rxawlxlvqdqqcqzpgxqyz5vqsp5a6k7syfxeg8jy63rteywwjla5rrg2pvhedx8ajr2ltm4seydhsqq9qyyssq0n2uwlumsx4d0mtjm8tp7jw3y4da6p6z9gyyjac0d9xugf72lhh4snxpugek6n83geafue9ndgrhuhzk98xcecu2t3z56ut35mkammsqscqp0n";

    async fn dispute_with_invoice(
        pool: &SqlitePool,
        seller: PublicKey,
        buyer: PublicKey,
        invoice: Option<&str>,
        hash: Option<&str>,
    ) -> Order {
        let mut order = dispute_order(seller, buyer);
        order.seller_dispute = true;
        order.buyer_invoice = invoice.map(|s| s.to_string());
        order.hash = hash.map(|s| s.to_string());
        order.preimage = Some("aa".repeat(32));
        order.create(pool).await.unwrap()
    }

    async fn actions_for_order(order_id: uuid::Uuid) -> Vec<Action> {
        crate::config::MESSAGE_QUEUES
            .queue_order_msg
            .read()
            .await
            .iter()
            .filter(|(msg, _)| msg.get_inner_message_kind().id == Some(order_id))
            .map(|(msg, _)| msg.get_inner_message_kind().action.clone())
            .collect()
    }

    async fn payout_hash_of(pool: &SqlitePool, id: uuid::Uuid) -> Option<String> {
        sqlx::query_scalar::<_, Option<String>>(
            "SELECT payout_payment_hash FROM orders WHERE id = ?",
        )
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    /// The admin's DB UPDATE can lose to the settlement callback that
    /// completed the transition first (see P2 in release_action). The admin
    /// must NOT return early: it still owns the dispute close, the
    /// `AdminSettled` fan-out, the bond resolution and the payout.
    #[tokio::test]
    async fn admin_settle_continues_when_the_settlement_callback_won() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let order = dispute_with_invoice(
            ctx.pool(),
            seller,
            buyer,
            Some(ADMIN_TEST_INVOICE),
            Some("aa".repeat(32).as_str()),
        )
        .await;
        assign_solver(ctx.pool(), order.id, &admin.public_key()).await;
        let mut escrow = CallbackWinsAdminEscrow {
            pool: pool.clone(),
            order_id: order.id,
            payout_invoice: ADMIN_TEST_INVOICE.to_string(),
        };

        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(admin.public_key()),
            &admin,
            &mut escrow,
        )
        .await;
        assert!(
            result.is_ok(),
            "admin settle must still succeed: {result:?}"
        );

        // The callback's transition stands, with the payout hash written.
        let stored = Order::by_id(ctx.pool(), order.id).await.unwrap().unwrap();
        assert_eq!(stored.status, Status::SettledHoldInvoice.to_string());
        assert!(
            payout_hash_of(ctx.pool(), order.id).await.is_some(),
            "the payout hash must be the callback's (same invoice)"
        );

        // The dispute fan-out was NOT skipped (it is the admin's own work —
        // the callback does not send AdminSettled).
        let actions = actions_for_order(order.id).await;
        assert!(
            actions.contains(&Action::AdminSettled),
            "AdminSettled must not be skipped after a callback win: {actions:?}"
        );
    }

    /// The admin wins the UPDATE itself: the callback that arrives later is
    /// a no-op (the row is already settled), and the admin completes its
    /// work.
    #[tokio::test]
    async fn admin_settle_wins_and_a_late_callback_is_a_noop() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let hold_hash = "70".repeat(32);
        let order = dispute_with_invoice(
            ctx.pool(),
            seller,
            buyer,
            Some(ADMIN_TEST_INVOICE),
            Some(hold_hash.as_str()),
        )
        .await;
        assign_solver(ctx.pool(), order.id, &admin.public_key()).await;
        let mut escrow = SettleOkEscrow;

        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(admin.public_key()),
            &admin,
            &mut escrow,
        )
        .await;
        assert!(result.is_ok(), "admin settle must succeed: {result:?}");
        let stored = Order::by_id(ctx.pool(), order.id).await.unwrap().unwrap();
        assert_eq!(stored.status, Status::SettledHoldInvoice.to_string());
        let before = actions_for_order(order.id).await;
        let admin_settled_before = before
            .iter()
            .filter(|a| **a == Action::AdminSettled)
            .count();

        // A late SETTLED replay: the order is already settled, the callback
        // does nothing and sends nothing new.
        crate::flow::hold_invoice_settlement(&hold_hash, ctx.pool(), Some(&ctx), &admin)
            .await
            .unwrap();
        let after = actions_for_order(order.id).await;
        let admin_settled_after = after.iter().filter(|a| **a == Action::AdminSettled).count();
        assert_eq!(
            admin_settled_after, admin_settled_before,
            "a late callback must not re-send AdminSettled"
        );
        let stored_after = Order::by_id(ctx.pool(), order.id).await.unwrap().unwrap();
        assert_eq!(stored_after.status, Status::SettledHoldInvoice.to_string());
    }

    /// A repeated callback for the same invoice is a no-op: it converges on
    /// the same settled row and does not add messages.
    #[tokio::test]
    async fn settlement_callback_repeated_is_idempotent_after_admin_settle() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let hold_hash = "71".repeat(32);
        let order = dispute_with_invoice(
            ctx.pool(),
            seller,
            buyer,
            Some(ADMIN_TEST_INVOICE),
            Some(hold_hash.as_str()),
        )
        .await;
        assign_solver(ctx.pool(), order.id, &admin.public_key()).await;
        let mut escrow = SettleOkEscrow;
        admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(admin.public_key()),
            &admin,
            &mut escrow,
        )
        .await
        .unwrap();

        let first = actions_for_order(order.id).await;
        crate::flow::hold_invoice_settlement(&hold_hash, ctx.pool(), None, &admin)
            .await
            .unwrap();
        crate::flow::hold_invoice_settlement(&hold_hash, ctx.pool(), None, &admin)
            .await
            .unwrap();
        let second = actions_for_order(order.id).await;
        assert_eq!(first, second, "a repeated callback must add nothing");
        let stored = Order::by_id(ctx.pool(), order.id).await.unwrap().unwrap();
        assert_eq!(stored.status, Status::SettledHoldInvoice.to_string());
    }

    /// Escrow stub that settles, then makes the row look like another
    /// payout owns it: status `settled-hold-invoice` with a *foreign* payout
    /// hash. The admin's UPDATE then matches zero rows, but the row is not
    /// the callback's shape for this invoice — the admin must stop at the
    /// early return and send nothing.
    struct ForeignHashEscrow {
        pool: Arc<SqlitePool>,
        order_id: uuid::Uuid,
    }

    #[async_trait]
    impl crate::escrow::EscrowBackend for ForeignHashEscrow {
        async fn create_hold_invoice(
            &mut self,
            _description: &str,
            _amount: i64,
        ) -> Result<(String, Vec<u8>, Vec<u8>), MostroError> {
            Ok(("lnbc1".to_string(), vec![0u8; 32], vec![1u8; 32]))
        }

        async fn settle_hold_invoice(&mut self, _preimage: &str) -> Result<(), MostroError> {
            let updated = sqlx::query(
                "UPDATE orders SET status = ?, hold_settled_at = ?, payout_payment_hash = ? \
                 WHERE id = ? AND status IN (?, ?)",
            )
            .bind(Status::SettledHoldInvoice.to_string())
            .bind(chrono::Utc::now().timestamp())
            .bind("zz".repeat(32))
            .bind(self.order_id)
            .bind(Status::FiatSent.to_string())
            .bind(Status::Dispute.to_string())
            .execute(self.pool.as_ref())
            .await
            .unwrap();
            assert_eq!(updated.rows_affected(), 1, "foreign winner took the row");
            Ok(())
        }

        async fn cancel_hold_invoice(&mut self, _hash: &str) -> Result<(), MostroError> {
            Ok(())
        }
    }

    impl crate::app::bond::slash::SettleLightning for ForeignHashEscrow {
        fn settle_hold_invoice<'a>(
            &'a mut self,
            _preimage: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), MostroError>> + Send + 'a>>
        {
            Box::pin(async { Ok(()) })
        }
    }

    /// A zero-row UPDATE is only "the callback won" when the row is
    /// `settled-hold-invoice` with the payout hash of *our* buyer invoice.
    /// A foreign payout hash (another invoice claimed the row) is NOT the
    /// callback's shape: the admin stops at the early return and does not
    /// send anything.
    #[tokio::test]
    async fn admin_settle_stops_when_a_concurrent_settler_has_a_different_hash() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();
        let order = dispute_with_invoice(
            ctx.pool(),
            seller,
            buyer,
            Some(ADMIN_TEST_INVOICE),
            Some("72".repeat(32).as_str()),
        )
        .await;
        assign_solver(ctx.pool(), order.id, &admin.public_key()).await;
        let mut escrow = ForeignHashEscrow {
            pool: pool.clone(),
            order_id: order.id,
        };

        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(admin.public_key()),
            &admin,
            &mut escrow,
        )
        .await;
        assert!(
            result.is_ok(),
            "the handler returns Ok after the early return: {result:?}"
        );

        // The order carries the foreign payout hash and nothing was sent by
        // the admin (no AdminSettled fan-out, no dispute close).
        assert_eq!(
            payout_hash_of(ctx.pool(), order.id).await.as_deref(),
            Some("zz".repeat(32).as_str()),
            "the foreign winner's hash must stand"
        );
        let actions = actions_for_order(order.id).await;
        assert!(
            !actions.contains(&Action::AdminSettled),
            "the admin must not send AdminSettled when the row is not its callback's shape: {actions:?}"
        );
    }

    /// A genuine dispute settle reaches `settle_seller_hold_invoice`, which
    /// short-circuits on the missing preimage before any LND call and is
    /// mapped to `LnNodeError`. The LND settle + `do_payment` tail beyond
    /// this seam requires a live node and is covered by integration tests.
    #[tokio::test]
    async fn dispute_order_reaches_settle_seam() {
        let pool = setup_pool().await;
        let ctx = build_ctx(pool.clone());
        let mut ln = dead_lnd().await;
        let admin = Keys::generate();
        let seller = Keys::generate().public_key();
        let buyer = Keys::generate().public_key();

        let mut order = dispute_order(seller, buyer);
        order.seller_dispute = true;
        order.preimage = None; // settle short-circuits with InvalidInvoice
        let order = order.create(ctx.pool()).await.unwrap();
        assign_solver(ctx.pool(), order.id, &admin.public_key()).await;

        let result = admin_settle_action(
            &ctx,
            settle_msg(order.id),
            &admin_event(admin.public_key()),
            &admin,
            &mut ln,
        )
        .await;

        assert!(matches!(
            result,
            Err(MostroInternalErr(ServiceError::LnNodeError(_)))
        ));
    }
}

#[cfg(test)]
mod tests {
    use mostro_core::error::CantDoReason;

    /// Test that our error handling logic correctly identifies admin takeover vs regular disputes
    /// This tests the core business logic of issue #302 without complex database setup
    #[test]
    fn test_dispute_error_types() {
        // Test that we have the correct error types available
        // This ensures our mostro-core dependency includes the new DisputeTakenByAdmin variant

        // Original error for regular dispute issues
        let regular_error = CantDoReason::IsNotYourDispute;
        assert_eq!(format!("{:?}", regular_error), "IsNotYourDispute");

        // New error for admin takeover scenarios
        let admin_error = CantDoReason::DisputeTakenByAdmin;
        assert_eq!(format!("{:?}", admin_error), "DisputeTakenByAdmin");

        // New error for authenticated callers lacking enough permissions
        let unauthorized_error = CantDoReason::NotAuthorized;
        assert_eq!(format!("{:?}", unauthorized_error), "NotAuthorized");

        // Verify they are different error types
        assert_ne!(regular_error, admin_error);
        assert_ne!(admin_error, unauthorized_error);
    }
}
