-- Server-side observation of Marketplace listing events (kind 30019).
--
-- The daemon's observer task watches the relays for kind-30019 listing events
-- and records what it saw:
--   * the author(s) present in the initial catch-up snapshot ("backlog"),
--   * the author of the first event seen in the live stream afterwards.
--
-- This is the operator's OWN record of who published a listing first. It is
-- evidence for the first-registration decision; it is NOT the ownership
-- registry (see `listing_ownership`, written only by
-- POST /marketplace/listings/register).
--
-- Why separate backlog and live:
--   * In the backlog snapshot the arrival order is relay-defined and NOT
--     meaningful. Exactly one backlog author is conclusive; several backlog
--     authors are AMBIGUOUS (controlled verification required).
--   * In the live stream the arrival order IS meaningful: the first live
--     author (when the listing had no backlog) is the first publisher.
--
-- Isolated from the trading schema.

CREATE TABLE IF NOT EXISTS listing_observation (
    listing_id TEXT PRIMARY KEY NOT NULL,       -- Marketplace listing id
    backlog_authors INTEGER NOT NULL DEFAULT 0, -- distinct authors in the startup snapshot
    backlog_author TEXT,                        -- one backlog author (meaningful if backlog_authors = 1)
    live_author TEXT,                           -- author of the first live event observed
    live_event_id TEXT,                         -- its event id
    first_seen_at INTEGER NOT NULL,             -- unix seconds of the first observation
    last_seen_at INTEGER NOT NULL               -- unix seconds of the last observation
);
