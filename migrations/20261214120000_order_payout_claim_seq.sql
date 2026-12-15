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
