-- Per-user Telegram bot linking.
--
-- Each Satonero user connects their OWN Telegram bot: they paste the token
-- from @BotFather into the app, the node validates it with `getMe`, and the
-- node then long-polls that bot with `getUpdates` until the user presses
-- /start. The resulting `chat_id` is bound to the user's master public key.
--
-- The token is never stored in clear text: `bot_token_enc` holds an
-- AES-256-GCM ciphertext (nonce || ciphertext || tag) under a key read from
-- the node environment. It is never returned by any API.
CREATE TABLE IF NOT EXISTS telegram_link (
    -- One bot per user identity. A re-connect replaces the row.
    master_pubkey   TEXT PRIMARY KEY,
    -- AES-256-GCM blob; never logged, never returned.
    bot_token_enc   BLOB NOT NULL,
    -- From getMe; used to build the t.me/<username> link and to show state.
    bot_username    TEXT NOT NULL,
    bot_id          INTEGER NOT NULL,
    -- NULL until the user presses /start in a private chat with their bot.
    chat_id         INTEGER,
    -- getUpdates offset for this bot, so a restart resumes where it stopped.
    update_offset   INTEGER NOT NULL DEFAULT 0,
    -- 'pending' (no /start yet), 'linked' (chat_id bound), 'disabled'.
    state           TEXT NOT NULL DEFAULT 'pending',
    -- Bumped on every connect. A poll lane captures it at start and stops as
    -- soon as it changes, so replacing a token can never leave the previous
    -- bot (or its offset) polling in the background.
    generation      INTEGER NOT NULL DEFAULT 1,
    linked_at       INTEGER,
    created_at      INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telegram_link_state
    ON telegram_link(state);

-- Idempotency for outbound notifications: one row per (order, event), so a
-- retried or duplicated trade event can never produce a second Telegram
-- message for the same thing.
CREATE TABLE IF NOT EXISTS telegram_notification (
    order_id    TEXT NOT NULL,
    event       TEXT NOT NULL,
    chat_id     INTEGER NOT NULL,
    sent_at     INTEGER NOT NULL,
    PRIMARY KEY (order_id, event)
);
