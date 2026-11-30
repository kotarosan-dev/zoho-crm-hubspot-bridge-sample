-- State store for the Zoho CRM <-> HubSpot bridge (spec §7.1, §7.0, §9).
-- All timestamps are ISO 8601 UTC strings. No tokens or full PII payloads are
-- stored beyond what the sync needs (spec §7.2-7).

-- ID map (spec §7.0-2, §9.2 "照合は ①ID 対応表"). One row per linked Zoho record.
CREATE TABLE link_map (
  zoho_module         TEXT NOT NULL CHECK (zoho_module IN ('Leads','Contacts','Accounts')),
  zoho_id             TEXT NOT NULL,
  hubspot_object_type TEXT NOT NULL CHECK (hubspot_object_type IN ('contacts','companies')),
  hubspot_id          TEXT NOT NULL,
  email_norm          TEXT,
  created_at          TEXT NOT NULL,
  updated_at          TEXT NOT NULL,
  PRIMARY KEY (zoho_module, zoho_id)
);
CREATE UNIQUE INDEX link_map_hubspot ON link_map (hubspot_object_type, hubspot_id);
CREATE INDEX link_map_email ON link_map (email_norm);

-- Old -> new ID history, e.g. Lead -> Contact conversion (spec §9.4).
CREATE TABLE link_history (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  hubspot_object_type TEXT NOT NULL,
  hubspot_id          TEXT NOT NULL,
  old_zoho_module     TEXT NOT NULL,
  old_zoho_id         TEXT NOT NULL,
  new_zoho_module     TEXT NOT NULL,
  new_zoho_id         TEXT NOT NULL,
  reason              TEXT NOT NULL,
  created_at          TEXT NOT NULL
);
CREATE INDEX link_history_old ON link_history (old_zoho_module, old_zoho_id);

-- Operation ledger (spec §7.0-2). started -> done | failed | unknown.
-- unknown/started rows are resolved next run by read-before-retry.
CREATE TABLE op_ledger (
  op_id        TEXT PRIMARY KEY,
  kind         TEXT NOT NULL,
  zoho_module  TEXT,
  zoho_id      TEXT,
  hubspot_id   TEXT,
  payload_hash TEXT,
  state        TEXT NOT NULL CHECK (state IN ('started','done','failed','unknown')),
  detail       TEXT,
  created_at   TEXT NOT NULL,
  updated_at   TEXT NOT NULL
);
CREATE INDEX op_ledger_open ON op_ledger (state, zoho_module, zoho_id);

-- Durable webhook inbox (spec §7.3-2, G1/G14). Used from step 2 (P0-2).
CREATE TABLE webhook_inbox (
  dedupe_key        TEXT PRIMARY KEY,           -- subscriptionType + objectId + eventId
  subscription_type TEXT NOT NULL,
  object_id         TEXT NOT NULL,
  event_id          TEXT NOT NULL,
  raw_body          TEXT NOT NULL,
  received_at       TEXT NOT NULL,
  processed_at      TEXT,
  state             TEXT NOT NULL DEFAULT 'received'
                    CHECK (state IN ('received','running','done','retry_wait','manual'))
);
CREATE INDEX webhook_inbox_state ON webhook_inbox (state, received_at);

-- Quarantine / human-review holds (spec §9.5 G20, plus conflict holds §7.2-2, §9.2, §9.4).
-- Records with an unresolved row are excluded from all jobs.
CREATE TABLE quarantine (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  source      TEXT NOT NULL,                    -- e.g. 'pull:Leads'
  zoho_id     TEXT,
  hubspot_id  TEXT,
  reason      TEXT NOT NULL,                    -- 'conflict:*' or 'quarantine:*'
  payload     TEXT,
  created_at  TEXT NOT NULL,
  resolved_at TEXT
);
CREATE INDEX quarantine_open_zoho ON quarantine (zoho_id) WHERE resolved_at IS NULL;
CREATE UNIQUE INDEX quarantine_open_unique ON quarantine (source, zoho_id, reason) WHERE resolved_at IS NULL;

-- Composite cursor per job (spec §7.0-3, §7.2-1).
CREATE TABLE sync_cursor (
  job                  TEXT PRIMARY KEY,        -- 'pull:Leads', 'deleted:Leads', ...
  cursor_modified_time TEXT,
  cursor_id            TEXT,
  updated_at           TEXT NOT NULL
);

-- Field-group hashes, updated only after a successful verify (spec §7.2-3, G9).
CREATE TABLE field_hash (
  hubspot_object_type TEXT NOT NULL,
  hubspot_id          TEXT NOT NULL,
  group_name          TEXT NOT NULL,
  hash                TEXT NOT NULL,
  updated_at          TEXT NOT NULL,
  PRIMARY KEY (hubspot_object_type, hubspot_id, group_name)
);

-- Single global lock with expiry and fencing number (spec §7.1).
CREATE TABLE locks (
  name       TEXT PRIMARY KEY,
  owner      TEXT NOT NULL,
  fence      INTEGER NOT NULL,
  expires_at INTEGER NOT NULL                   -- epoch ms
);

-- Reprocessing ledger, decoupled from the cursor (spec §7.0-3, §7.2-5).
CREATE TABLE retry_queue (
  zoho_module     TEXT NOT NULL,
  zoho_id         TEXT NOT NULL,
  reason          TEXT NOT NULL,
  attempts        INTEGER NOT NULL DEFAULT 0,
  next_attempt_at TEXT NOT NULL,
  state           TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','manual')),
  updated_at      TEXT NOT NULL,
  PRIMARY KEY (zoho_module, zoho_id)
);

-- Tombstones: deleted IDs are never re-created in either direction (spec §9.3, G6).
CREATE TABLE tombstone (
  side        TEXT NOT NULL CHECK (side IN ('zoho','hubspot')),
  object_type TEXT NOT NULL,                    -- Zoho module or HubSpot object type
  object_id   TEXT NOT NULL,
  detail      TEXT,
  created_at  TEXT NOT NULL,
  released_at TEXT,
  PRIMARY KEY (side, object_type, object_id)
);

-- Associations created by the bridge (spec §5: only these may be removed).
CREATE TABLE bridge_assoc (
  hubspot_contact_id TEXT PRIMARY KEY,
  hubspot_company_id TEXT NOT NULL,
  created_at         TEXT NOT NULL
);

-- Run-level sync log with consumption (spec §7.2-7, §7.5). No tokens / PII.
CREATE TABLE sync_run (
  run_id      TEXT PRIMARY KEY,
  job         TEXT NOT NULL,
  started_at  TEXT NOT NULL,
  finished_at TEXT,
  outcome     TEXT,
  hubspot_requests INTEGER,
  zoho_requests    INTEGER,
  summary     TEXT
);
