-- Notification idempotency is per recipient, not per order event. Two linked
-- participants of the same order must each receive the event once, while a
-- retry for one recipient must still be ignored. Rebuild the table so existing
-- claims are preserved; no rows are deleted by this migration.
CREATE TABLE telegram_notification_per_chat (
    order_id    TEXT NOT NULL,
    event       TEXT NOT NULL,
    chat_id     INTEGER NOT NULL,
    sent_at     INTEGER NOT NULL,
    PRIMARY KEY (order_id, event, chat_id)
);

INSERT OR IGNORE INTO telegram_notification_per_chat
    (order_id, event, chat_id, sent_at)
SELECT order_id, event, chat_id, sent_at
FROM telegram_notification;

DROP TABLE telegram_notification;
ALTER TABLE telegram_notification_per_chat RENAME TO telegram_notification;
