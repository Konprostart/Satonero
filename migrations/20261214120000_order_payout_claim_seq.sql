-- Monotonic per-order sequence that identifies a payout claim.
--
-- `payout_claimed_at` is the wall-clock stamp used only for the reconciliation
-- grace window; it has one-second resolution, so a claim (or a reclaim, or a
-- heartbeat refresh) landing in the same second as the claim it replaces
-- produced an identical value. A stale caller's CAS (touch / clear / fail,
-- all scoped to the claim token) could then still match the new claim.
-- The sequence is incremented atomically by every claim CAS, so each claim
-- gets a value no previous claim ever had — across releases too.
ALTER TABLE orders ADD COLUMN payout_claim_seq integer;

-- Backfill only the claims that are live at upgrade time: a row that already
-- carries a payout hash *and* a claim timestamp was claimed by the old code
-- (which had no sequence). Without a token the reconciliation could not
-- reclaim it — `reclaim_order_payout` matches on `payout_claim_seq = ?`, and
-- a NULL sequence reads as "never claimed" (the recovery-row shape).
--
-- Rows with `payout_claimed_at IS NULL` are deliberately left NULL: that is
-- the recovery-row shape (`payout_payment_hash` written by the settlement
-- recovery, never claimed), and `claim_order_payout` takes it over on the
-- same hash. Rows with no payout hash are not claims at all.
UPDATE orders
SET payout_claim_seq = 1
WHERE payout_payment_hash IS NOT NULL
  AND payout_claimed_at IS NOT NULL
  AND payout_claim_seq IS NULL;
