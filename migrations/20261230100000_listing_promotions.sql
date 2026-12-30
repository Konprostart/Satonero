-- Marketplace listing promotions (paid featured listings).
-- Isolated from the trading schema: no foreign key to orders, no hold
-- invoices — a promotion is paid with a plain Lightning invoice created on
-- the operator node and is only activated once LND reports it settled.

CREATE TABLE IF NOT EXISTS listing_promotions (
    id TEXT PRIMARY KEY NOT NULL,                 -- promotion uuid
    listing_id TEXT NOT NULL,                     -- Marketplace listing id (Nostr event listingId)
    seller_pubkey TEXT NOT NULL,                  -- hex pubkey of the listing owner
    payment_hash TEXT NOT NULL UNIQUE,            -- LND payment hash (hex), one promotion per payment
    invoice TEXT NOT NULL,                        -- bolt11 invoice to pay
    amount_sats INTEGER NOT NULL,                 -- price in sats (authoritative, server-side)
    duration_days INTEGER NOT NULL,               -- purchased duration in days
    status TEXT NOT NULL DEFAULT 'pending',       -- pending | paid | active | expired | cancelled
    created_at INTEGER NOT NULL,                  -- unix seconds
    paid_at INTEGER,                              -- unix seconds when LND reported settled
    starts_at INTEGER,                            -- unix seconds
    expires_at INTEGER,                           -- unix seconds
    nostr_event_id TEXT                           -- last kind-30078 event that published this promotion
);

CREATE INDEX IF NOT EXISTS idx_listing_promotions_listing
    ON listing_promotions (listing_id);

CREATE INDEX IF NOT EXISTS idx_listing_promotions_status_expiry
    ON listing_promotions (status, expires_at);
