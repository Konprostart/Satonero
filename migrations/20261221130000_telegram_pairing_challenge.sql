-- Pairing challenge for Telegram `/start`.
--
-- Before this, the first `/start` a bot received bound the chat to whoever
-- sent it — the node's long poll is already running with the user's token, so
-- anyone who knew the bot's handle could take over the notifications of the
-- user who connected it.
--
-- Every `connect` now mints a 32-byte random nonce, hands it to the app (which
-- puts it in the `t.me/<bot>?start=<nonce>` link) and stores ONLY its SHA-256
-- hash. A `/start` binds a chat only if the payload hashes to a stored,
-- unexpired row for the same `master_pubkey`, `bot_id` and `generation`; the
-- row is consumed in the same statement, so a nonce works at most once.
--
-- Both columns are nullable: a row without a live challenge (already linked,
-- or legacy) simply cannot be bound by a `/start`.
ALTER TABLE telegram_link ADD COLUMN pairing_hash TEXT;
ALTER TABLE telegram_link ADD COLUMN pairing_expires INTEGER;

-- A `/start` looks the challenge up by hash, never by pubkey.
CREATE INDEX IF NOT EXISTS idx_telegram_link_pairing_hash
    ON telegram_link(pairing_hash);
