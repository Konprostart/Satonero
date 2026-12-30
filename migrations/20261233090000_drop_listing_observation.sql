-- Remove the relay-observation table.
--
-- The observer-based "first author the daemon saw" signal was found to be
-- unsafe as ownership evidence (a relay snapshot / live arrival order / a
-- dropped original event can make an attacker the "first seen" author). The
-- registry now uses the signed kind-30019 event presented by its signer at
-- publish time (POST /marketplace/listings/register), not relay observation.
--
-- Only the observation table is removed. `listing_ownership` (the ownership
-- registry) and `listing_promotions` (promotion history) are NOT touched.
-- No ownership or promotion data is deleted.

DROP TABLE IF EXISTS listing_observation;
