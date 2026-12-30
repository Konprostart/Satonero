-- Marketplace listing id claims (server-issued listing identity).
--
-- The server ISSUES the listing id before the listing is published. The app
-- calls POST /marketplace/listings/claim (NIP-98 authenticated), receives a
-- fresh random listing id bound to its own pubkey, and only then signs the
-- kind-30019 listing event with that id and publishes it.
--
-- Ownership registration (POST /marketplace/listings/register) is accepted
-- ONLY for a listing id that was claimed by the same pubkey. A listing id that
-- was never issued by the server can never be registered, and a copy of
-- somebody else's listing id can never be registered by the copier (the claim
-- names the owner). The relay is never used as ownership evidence.
--
-- `registered_at` / `event_id` record the promotion to `listing_ownership`.
--
-- Isolated from the trading schema.

CREATE TABLE IF NOT EXISTS listing_claims (
    listing_id TEXT PRIMARY KEY NOT NULL,   -- server-issued listing id (UUIDv4, lowercase)
    owner_pubkey TEXT NOT NULL,             -- hex pubkey the id was issued to
    claimed_at INTEGER NOT NULL,            -- unix seconds
    registered_at INTEGER,                  -- unix seconds when promoted to listing_ownership
    event_id TEXT                           -- the signed listing event registered for this id
);

CREATE INDEX IF NOT EXISTS idx_listing_claims_owner
    ON listing_claims (owner_pubkey);
