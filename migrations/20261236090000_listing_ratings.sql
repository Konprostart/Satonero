-- Marketplace seller ratings: one verified rating per completed Satonero Order
-- per participant (rater). This is the GLOBAL, server-authoritative reputation
-- the Marketplace shows on a seller's profile and listing.
--
-- Every row is backed by a real Satonero Order id in the daemon's own `orders`
-- table. The backend (NOT the client) decides whether the rater may rate:
--   * the order must exist and be finished (`status = 'success'`);
--   * the rater must be a participant of that order (master_buyer_pubkey or
--     master_seller_pubkey);
--   * the ratee is derived as the counterparty of the rater — never taken
--     from the request body, so a client cannot rate an arbitrary pubkey;
--   * a rater may rate a given order at most once (UNIQUE below) and cannot
--     rate themselves.
--
-- A rating never punishes the seller automatically: it only adds to the public
-- aggregate. The ratee's `seller_pubkey` is the public seller identity (the
-- marketplace listing author) so the aggregate is keyed by the same pubkey the
-- listing carries.
--
-- Isolated from the trading schema (no FK, no trigger, no change to `orders`).

CREATE TABLE IF NOT EXISTS listing_ratings (
    id TEXT PRIMARY KEY NOT NULL,            -- rating row uuid
    order_id TEXT NOT NULL,                  -- Satonero Order id (orders.id)
    rater_pubkey TEXT NOT NULL,              -- identity pubkey of the participant who rates (NIP-98)
    ratee_pubkey TEXT NOT NULL,              -- identity pubkey of the counterparty (seller or buyer)
    rating INTEGER NOT NULL CHECK (rating BETWEEN 1 AND 5),
    created_at INTEGER NOT NULL,             -- unix seconds
    UNIQUE (order_id, rater_pubkey),         -- one rating per order per rater
    CHECK (rater_pubkey <> ratee_pubkey)     -- no self-rating
);

CREATE INDEX IF NOT EXISTS idx_listing_ratings_ratee
    ON listing_ratings (ratee_pubkey);

CREATE INDEX IF NOT EXISTS idx_listing_ratings_order
    ON listing_ratings (order_id);
