-- Marketplace listing ownership registry.
--
-- The authoritative record of who owns a Marketplace listing (kind-30019
-- listing_id). An owner is registered ONCE, when the listing is first
-- published and the owner proves possession of the original listing event
-- (`POST /marketplace/listings/register` with a NIP-98 signed request and the
-- exact original event id).
--
-- The registry is append-only in the sense that it never happens to be
-- rewritten: `owner_pubkey` is set on INSERT and is never updated. A promotion
-- purchase reads this row and never creates it.
--
-- Isolated from the trading schema.

CREATE TABLE IF NOT EXISTS listing_ownership (
    listing_id TEXT PRIMARY KEY NOT NULL,          -- Marketplace listing id (content.listingId / d-tag suffix)
    owner_pubkey TEXT NOT NULL,                    -- hex pubkey of the original event author (NIP-98 verified)
    original_event_id TEXT NOT NULL,               -- Nostr event id of the first verified listing event
    registered_at INTEGER NOT NULL,                -- unix seconds when the ownership was first registered
    last_verified_event_id TEXT,                   -- most recent event of this listing verified for the owner
    updated_at INTEGER                             -- unix seconds of the last verification
);

CREATE INDEX IF NOT EXISTS idx_listing_ownership_owner
    ON listing_ownership (owner_pubkey);
