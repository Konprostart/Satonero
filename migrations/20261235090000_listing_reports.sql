-- Marketplace listing reports (moderation queue signal).
--
-- A buyer can report a Marketplace listing they consider fraudulent, misleading,
-- prohibited, abusive or spam. A report is ONLY a signal for a human moderator:
-- it never removes the listing, never punishes the seller and never changes the
-- trading schema. No foreign key to orders, no hold invoices.
--
-- Privacy: the reporter is identified ONLY by the NIP-98 authenticated pubkey
-- stored in `reporter_pubkey`. That value is never exposed through any public
-- endpoint and never returned to a seller or another user.
--
-- Duplicate protection: one report per (listing_id, reporter_pubkey). A second
-- report from the same pubkey for the same listing is refused (409) and leaves
-- the first row untouched.
--
-- Isolated from the trading schema.

CREATE TABLE IF NOT EXISTS listing_reports (
    id TEXT PRIMARY KEY NOT NULL,              -- report uuid
    listing_id TEXT NOT NULL,                  -- Marketplace listing id (validated)
    reporter_pubkey TEXT NOT NULL,             -- hex pubkey of the NIP-98 caller (private)
    reason TEXT NOT NULL,                      -- scam_fraud | fake_misleading | prohibited_item | harassment_abusive | spam | other
    explanation TEXT,                          -- optional free text, length-bounded
    created_at INTEGER NOT NULL,               -- unix seconds
    UNIQUE (listing_id, reporter_pubkey)
);

CREATE INDEX IF NOT EXISTS idx_listing_reports_listing
    ON listing_reports (listing_id);

CREATE INDEX IF NOT EXISTS idx_listing_reports_created
    ON listing_reports (created_at);
