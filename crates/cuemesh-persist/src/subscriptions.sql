-- Migration 006 (both engines). A singleton counter fences stale readers even
-- if a subscription was deleted and an identically named one was later created.
CREATE TABLE IF NOT EXISTS feed_subscription_clock (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1), revision BIGINT NOT NULL CHECK (revision >= 0)
);
INSERT INTO feed_subscription_clock(singleton,revision) VALUES(1,0) ON CONFLICT(singleton) DO NOTHING;
CREATE TABLE IF NOT EXISTS feed_subscriptions (
    id TEXT PRIMARY KEY NOT NULL, revision BIGINT NOT NULL UNIQUE, config TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS feed_consumer_progress (
    revision BIGINT NOT NULL REFERENCES feed_subscriptions(revision) ON DELETE CASCADE,
    consumer TEXT NOT NULL, acknowledged BIGINT NOT NULL CHECK (acknowledged >= 0),
    offered BIGINT NOT NULL CHECK (offered >= acknowledged),
    -- Internal scan cursor skips known nonmatches after a terminal/empty poll;
    -- unlike offered, this is NOT externally visible or an ACK authorization.
    scanned BIGINT NOT NULL CHECK (scanned >= offered), PRIMARY KEY(revision,consumer)
);
CREATE INDEX IF NOT EXISTS feed_source_seq ON feed_entries(source,seq);
CREATE INDEX IF NOT EXISTS feed_kind_seq ON feed_entries(kind,seq);
CREATE INDEX IF NOT EXISTS feed_style_seq ON feed_entries(style,seq) WHERE style IS NOT NULL;
CREATE INDEX IF NOT EXISTS feed_observed_seq ON feed_entries(observed_ms,seq);
