-- Durable 5-tuple idempotent connector receipt ledger.
-- Reused across SQLite and PostgreSQL account-private stores.
CREATE TABLE IF NOT EXISTS connector_receipts (
    tenant_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    capability TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    provider TEXT NOT NULL,
    catalog_revision BIGINT NOT NULL CHECK (catalog_revision > 0),
    binding_revision BIGINT NOT NULL CHECK (binding_revision > 0),
    receipt_id TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_fingerprint TEXT NOT NULL,
    recorded_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    dedupe_window_secs BIGINT,
    receipt_json TEXT NOT NULL,
    PRIMARY KEY (tenant_id, account_id, connection_id, capability, idempotency_key)
);
CREATE INDEX IF NOT EXISTS connector_receipts_by_connection
    ON connector_receipts (tenant_id, account_id, connection_id, recorded_at);
