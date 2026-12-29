-- Installed application metadata only, in the existing account store.
-- Tombstones reserve IDs without retaining the live descriptor.
CREATE TABLE IF NOT EXISTS app_registry_records (
    scope_key TEXT NOT NULL,
    app_id TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    removed INTEGER NOT NULL DEFAULT 0 CHECK (removed IN (0, 1)),
    definition_json TEXT,
    PRIMARY KEY (scope_key, app_id),
    CHECK ((removed = 0 AND definition_json IS NOT NULL)
        OR (removed = 1 AND definition_json IS NULL))
);
CREATE INDEX IF NOT EXISTS app_registry_live
    ON app_registry_records(scope_key, removed, app_id);

-- A receipt and its metadata mutation commit in the same write reservation.
CREATE TABLE IF NOT EXISTS app_registry_receipts (
    scope_key TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    request_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    PRIMARY KEY (scope_key, subject_id, request_key)
);
