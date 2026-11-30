-- Step 2: webhook processing + HubSpot -> Zoho push (spec §7.3, §7.0-2).

-- Inbox processing state (spec §7.3-3): attempts, backoff and the last error.
ALTER TABLE webhook_inbox ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE webhook_inbox ADD COLUMN next_attempt_at TEXT;
ALTER TABLE webhook_inbox ADD COLUMN detail TEXT;
CREATE INDEX webhook_inbox_due ON webhook_inbox (state, next_attempt_at);

-- op_ledger gains state 'held' (intent recorded while Zoho writes are disabled,
-- ZOHO_WRITES_ENABLED != 1) and email_norm (the key a later resolve pass searches
-- Zoho by, so an 'unknown' create is settled by read, never re-created blindly).
-- SQLite cannot alter a CHECK constraint, so the table is rebuilt.
CREATE TABLE op_ledger_new (
  op_id        TEXT PRIMARY KEY,
  kind         TEXT NOT NULL,
  zoho_module  TEXT,
  zoho_id      TEXT,
  hubspot_id   TEXT,
  payload_hash TEXT,
  state        TEXT NOT NULL CHECK (state IN ('started','done','failed','unknown','held')),
  detail       TEXT,
  created_at   TEXT NOT NULL,
  updated_at   TEXT NOT NULL,
  email_norm   TEXT
);
INSERT INTO op_ledger_new (op_id, kind, zoho_module, zoho_id, hubspot_id, payload_hash, state, detail, created_at, updated_at)
  SELECT op_id, kind, zoho_module, zoho_id, hubspot_id, payload_hash, state, detail, created_at, updated_at FROM op_ledger;
DROP TABLE op_ledger;
ALTER TABLE op_ledger_new RENAME TO op_ledger;
CREATE INDEX op_ledger_open ON op_ledger (state, zoho_module, zoho_id);
CREATE INDEX op_ledger_hubspot ON op_ledger (kind, hubspot_id, state);

-- Holds raised by the push path are keyed by the HubSpot id (zoho_id may be null).
CREATE INDEX quarantine_open_hubspot ON quarantine (hubspot_id) WHERE resolved_at IS NULL;
