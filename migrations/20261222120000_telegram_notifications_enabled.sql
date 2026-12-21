-- Per-user Telegram notification toggle.
--
-- `notifications_enabled` is the user's own switch for whether the node should
-- push trade events to their linked bot. It is separate from the link state:
-- disabling notifications keeps the token, the bot identity and the bound
-- chat_id, so switching them back on later needs no new /start pairing.
--
-- Default 1 keeps every existing linked user receiving notifications exactly
-- as before this migration. A fresh `connect` also starts with 1, so the
-- app's toggle and this column agree from the first connect.
--
-- Additive only: no other column or table is touched. Rollback is dropping the
-- column (SQLite >= 3.35): ALTER TABLE telegram_link DROP COLUMN
-- notifications_enabled — a rebuild that keeps old claims is not needed.
ALTER TABLE telegram_link
    ADD COLUMN notifications_enabled INTEGER NOT NULL DEFAULT 1;
