/**
 * D1 state store (spec §7.1, P0-5). Single global lock with expiry + fencing
 * number: commits of cursor / hashes / links are guarded so a stale holder
 * cannot commit (spec §7.1, TC-217).
 */
import type { CursorPos } from "./cursor.js";
import { FencingError } from "./errors.js";

export const GLOBAL_LOCK = "global";
const MAX_RETRY_ATTEMPTS = 5; // spec §7.2-5 default
const D1_PARAM_CHUNK = 90; // D1 allows max 100 bound parameters per statement

export interface LinkRow {
  zoho_module: string;
  zoho_id: string;
  hubspot_object_type: string;
  hubspot_id: string;
  email_norm: string | null;
}

export interface LockHandle {
  name: string;
  owner: string;
  fence: number;
}

export interface OpenOp {
  op_id: string;
  kind: string;
  zoho_module: string | null;
  zoho_id: string | null;
  hubspot_id: string | null;
  state: string;
  email_norm?: string | null;
  created_at?: string;
  payload_hash?: string | null;
  detail?: string | null;
}

export interface InboxInsert {
  dedupeKey: string;
  subscriptionType: string;
  objectId: string;
  eventId: string;
  /** The single event object as received (JSON), not the whole POST body. */
  rawEvent: string;
}

export interface InboxRow {
  dedupe_key: string;
  subscription_type: string;
  object_id: string;
  event_id: string;
  raw_body: string;
  state: string;
  attempts: number;
}

export function nowIso(): string {
  return new Date().toISOString();
}

export class Store {
  constructor(readonly db: D1Database, private lock: LockHandle | null = null) {}

  // ------------------------------------------------------------------- lock

  /** Acquire the lock if free or expired (takeover bumps the fence). Null if held. */
  async acquireLock(name: string, owner: string, ttlMs: number): Promise<LockHandle | null> {
    const now = Date.now();
    const row = await this.db
      .prepare(
        `INSERT INTO locks (name, owner, fence, expires_at) VALUES (?1, ?2, 1, ?3)
         ON CONFLICT(name) DO UPDATE SET owner = excluded.owner, fence = locks.fence + 1, expires_at = excluded.expires_at
         WHERE locks.expires_at < ?4
         RETURNING owner, fence`,
      )
      .bind(name, owner, now + ttlMs, now)
      .first<{ owner: string; fence: number }>();
    if (!row || row.owner !== owner) return null;
    this.lock = { name, owner, fence: row.fence };
    return this.lock;
  }

  async renewLock(ttlMs: number): Promise<void> {
    const l = this.requireLock();
    const r = await this.db
      .prepare(`UPDATE locks SET expires_at = ?1 WHERE name = ?2 AND owner = ?3 AND fence = ?4 AND expires_at >= ?5`)
      .bind(Date.now() + ttlMs, l.name, l.owner, l.fence, Date.now())
      .run();
    if (!r.meta.changes) throw new FencingError("lock lost before renewal");
  }

  async releaseLock(): Promise<void> {
    if (!this.lock) return;
    const l = this.lock;
    await this.db
      .prepare(`DELETE FROM locks WHERE name = ?1 AND owner = ?2 AND fence = ?3`)
      .bind(l.name, l.owner, l.fence)
      .run();
    this.lock = null;
  }

  /** Throws unless we still hold the lock with our fence and it has not expired. */
  async assertFence(): Promise<void> {
    const l = this.requireLock();
    const row = await this.db
      .prepare(`SELECT 1 AS ok FROM locks WHERE name = ?1 AND owner = ?2 AND fence = ?3 AND expires_at >= ?4`)
      .bind(l.name, l.owner, l.fence, Date.now())
      .first<{ ok: number }>();
    if (!row) throw new FencingError(`fence ${l.fence} is stale`);
  }

  private requireLock(): LockHandle {
    if (!this.lock) throw new FencingError("lock not held");
    return this.lock;
  }

  /** SQL guard appended to fenced writes; params are ?91..?94. */
  private fenceGuard(): { sql: string; params: [string, string, number, number] } {
    const l = this.requireLock();
    return {
      sql: `EXISTS (SELECT 1 FROM locks WHERE name = ?91 AND owner = ?92 AND fence = ?93 AND expires_at >= ?94)`,
      params: [l.name, l.owner, l.fence, Date.now()],
    };
  }

  /** Bind positional params ?1..?n plus the fence guard params at ?91..?94. */
  private fenced(sqlWithGuard: (guard: string) => string, params: unknown[]): D1PreparedStatement {
    const g = this.fenceGuard();
    const all: unknown[] = new Array(94).fill(null);
    params.forEach((p, i) => (all[i] = p));
    g.params.forEach((p, i) => (all[90 + i] = p));
    return this.db.prepare(sqlWithGuard(g.sql)).bind(...all);
  }

  private async runFenced(stmts: D1PreparedStatement[]): Promise<void> {
    const results = await this.db.batch(stmts);
    if (results.some((r) => !r.meta.changes)) {
      // Guard failed for at least one statement. D1 batch is one transaction, but a
      // no-op (guard false) is not an error, so detect it here and refuse to proceed.
      await this.assertFence();
    }
  }

  // ----------------------------------------------------------------- cursor

  async getCursor(job: string): Promise<CursorPos | null> {
    const row = await this.db
      .prepare(`SELECT cursor_modified_time, cursor_id FROM sync_cursor WHERE job = ?1`)
      .bind(job)
      .first<{ cursor_modified_time: string | null; cursor_id: string | null }>();
    if (!row?.cursor_modified_time || !row.cursor_id) return null;
    return { modifiedTime: row.cursor_modified_time, id: row.cursor_id };
  }

  async setCursor(job: string, pos: CursorPos): Promise<void> {
    await this.runFenced([
      this.fenced(
        (g) => `INSERT INTO sync_cursor (job, cursor_modified_time, cursor_id, updated_at)
                SELECT ?1, ?2, ?3, ?4 WHERE ${g}
                ON CONFLICT(job) DO UPDATE SET cursor_modified_time = excluded.cursor_modified_time,
                  cursor_id = excluded.cursor_id, updated_at = excluded.updated_at`,
        [job, pos.modifiedTime, pos.id, nowIso()],
      ),
    ]);
  }

  // ------------------------------------------------------------------ links

  async getLinks(module: string, zohoIds: string[]): Promise<Map<string, LinkRow>> {
    const out = new Map<string, LinkRow>();
    for (const chunk of chunks(zohoIds)) {
      const ph = chunk.map((_, i) => `?${i + 2}`).join(",");
      const rs = await this.db
        .prepare(`SELECT * FROM link_map WHERE zoho_module = ?1 AND zoho_id IN (${ph})`)
        .bind(module, ...chunk)
        .all<LinkRow>();
      for (const r of rs.results) out.set(r.zoho_id, r);
    }
    return out;
  }

  async getLinkByHubspot(objectType: string, hubspotId: string): Promise<LinkRow | null> {
    return this.db
      .prepare(`SELECT * FROM link_map WHERE hubspot_object_type = ?1 AND hubspot_id = ?2`)
      .bind(objectType, hubspotId)
      .first<LinkRow>();
  }

  async listLinks(module: string): Promise<LinkRow[]> {
    const rs = await this.db.prepare(`SELECT * FROM link_map WHERE zoho_module = ?1`).bind(module).all<LinkRow>();
    return rs.results;
  }

  linkStmt(row: LinkRow): D1PreparedStatement {
    const t = nowIso();
    return this.fenced(
      (g) => `INSERT INTO link_map (zoho_module, zoho_id, hubspot_object_type, hubspot_id, email_norm, created_at, updated_at)
              SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?6 WHERE ${g}
              ON CONFLICT(zoho_module, zoho_id) DO UPDATE SET hubspot_object_type = excluded.hubspot_object_type,
                hubspot_id = excluded.hubspot_id, email_norm = excluded.email_norm, updated_at = excluded.updated_at`,
      [row.zoho_module, row.zoho_id, row.hubspot_object_type, row.hubspot_id, row.email_norm, t],
    );
  }

  async upsertLink(row: LinkRow): Promise<void> {
    await this.runFenced([this.linkStmt(row)]);
  }

  /** Re-key a link (Lead -> Contact conversion) and keep the history (spec §9.4). */
  async moveLink(from: { module: string; id: string }, to: LinkRow, reason: string): Promise<void> {
    const t = nowIso();
    await this.runFenced([
      this.fenced(
        (g) => `INSERT INTO link_history (hubspot_object_type, hubspot_id, old_zoho_module, old_zoho_id, new_zoho_module, new_zoho_id, reason, created_at)
                SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8 WHERE ${g}`,
        [to.hubspot_object_type, to.hubspot_id, from.module, from.id, to.zoho_module, to.zoho_id, reason, t],
      ),
      this.fenced((g) => `DELETE FROM link_map WHERE zoho_module = ?1 AND zoho_id = ?2 AND ${g}`, [from.module, from.id]),
      this.linkStmt(to),
    ]);
  }

  // ----------------------------------------------------------------- hashes

  async getHashes(objectType: string, hubspotIds: string[]): Promise<Map<string, Record<string, string>>> {
    const out = new Map<string, Record<string, string>>();
    for (const chunk of chunks(hubspotIds)) {
      const ph = chunk.map((_, i) => `?${i + 2}`).join(",");
      const rs = await this.db
        .prepare(`SELECT hubspot_id, group_name, hash FROM field_hash WHERE hubspot_object_type = ?1 AND hubspot_id IN (${ph})`)
        .bind(objectType, ...chunk)
        .all<{ hubspot_id: string; group_name: string; hash: string }>();
      for (const r of rs.results) {
        const m = out.get(r.hubspot_id) ?? {};
        m[r.group_name] = r.hash;
        out.set(r.hubspot_id, m);
      }
    }
    return out;
  }

  hashStmts(objectType: string, hubspotId: string, hashes: Record<string, string>): D1PreparedStatement[] {
    const t = nowIso();
    return Object.entries(hashes).map(([group, hash]) =>
      this.fenced(
        (g) => `INSERT INTO field_hash (hubspot_object_type, hubspot_id, group_name, hash, updated_at)
                SELECT ?1, ?2, ?3, ?4, ?5 WHERE ${g}
                ON CONFLICT(hubspot_object_type, hubspot_id, group_name) DO UPDATE SET hash = excluded.hash, updated_at = excluded.updated_at`,
        [objectType, hubspotId, group, hash, t],
      ),
    );
  }

  /** Commit some group hashes only (e.g. the lead_status observation marker). Fenced. */
  async commitHashes(objectType: string, hubspotId: string, hashes: Record<string, string>): Promise<void> {
    const stmts = this.hashStmts(objectType, hubspotId, hashes);
    if (stmts.length) await this.runFenced(stmts);
  }

  /** Commit link + hashes together after a successful verify (spec §7.2-3). */
  async commitVerified(link: LinkRow, hashes: Record<string, string>): Promise<void> {
    await this.runFenced([this.linkStmt(link), ...this.hashStmts(link.hubspot_object_type, link.hubspot_id, hashes)]);
  }

  // ----------------------------------------------------------------- ledger

  async ledgerStart(
    kind: string,
    zohoModule: string | null,
    zohoId: string | null,
    hubspotId: string | null,
    payloadHash: string | null,
    opts: { state?: "started" | "held"; emailNorm?: string | null; detail?: string } = {},
  ): Promise<string> {
    const opId = crypto.randomUUID();
    const t = nowIso();
    await this.db
      .prepare(
        `INSERT INTO op_ledger (op_id, kind, zoho_module, zoho_id, hubspot_id, payload_hash, state, created_at, updated_at, email_norm, detail)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?8, ?7, ?7, ?9, ?10)`,
      )
      .bind(opId, kind, zohoModule, zohoId, hubspotId, payloadHash, t, opts.state ?? "started", opts.emailNorm ?? null, opts.detail ?? null)
      .run();
    return opId;
  }

  async ledgerFinish(
    opId: string,
    state: "done" | "failed" | "unknown",
    detail?: string,
    hubspotId?: string,
    zoho?: { module: string; id: string },
  ): Promise<void> {
    await this.db
      .prepare(
        `UPDATE op_ledger SET state = ?2, detail = ?3, hubspot_id = COALESCE(?4, hubspot_id),
           zoho_module = COALESCE(?6, zoho_module), zoho_id = COALESCE(?7, zoho_id), updated_at = ?5 WHERE op_id = ?1`,
      )
      .bind(opId, state, detail ?? null, hubspotId ?? null, nowIso(), zoho?.module ?? null, zoho?.id ?? null)
      .run();
  }

  /**
   * Ops left 'started' (crash) or 'unknown' (ambiguous response) by earlier runs.
   * `kindLike` / `kindNotLike` keep the pull and the push from settling each other's
   * ops (the push's 'push:*' ops must only be resolved by its own read-before-retry).
   */
  async openOps(before: string, filter: { kindLike?: string; kindNotLike?: string } = {}): Promise<OpenOp[]> {
    const rs = await this.db
      .prepare(
        `SELECT op_id, kind, zoho_module, zoho_id, hubspot_id, state, email_norm, created_at, payload_hash, detail FROM op_ledger
         WHERE state IN ('started','unknown') AND created_at < ?1
           AND (?2 IS NULL OR kind LIKE ?2) AND (?3 IS NULL OR kind NOT LIKE ?3)
         ORDER BY created_at LIMIT 200`,
      )
      .bind(before, filter.kindLike ?? null, filter.kindNotLike ?? null)
      .all<OpenOp>();
    return rs.results;
  }

  /** Latest op of a kind for one HubSpot object (any state), or null. */
  async latestOpForHubspot(kind: string, hubspotId: string): Promise<OpenOp | null> {
    return this.db
      .prepare(
        `SELECT op_id, kind, zoho_module, zoho_id, hubspot_id, state, email_norm, created_at, payload_hash, detail FROM op_ledger
         WHERE kind = ?1 AND hubspot_id = ?2 ORDER BY created_at DESC, rowid DESC LIMIT 1`,
      )
      .bind(kind, hubspotId)
      .first<OpenOp>();
  }

  /**
   * Held intents waiting for Zoho writes to be enabled, oldest first. Holds for a
   * missing required field ('held: missing_*') are NOT replayable: they wait for the
   * field to be filled (a later event or the §7.4 re-evaluation), so they are excluded
   * here to keep them from occupying the replay slots every run.
   */
  async heldOps(kind: string, limit: number): Promise<OpenOp[]> {
    const rs = await this.db
      .prepare(
        `SELECT op_id, kind, zoho_module, zoho_id, hubspot_id, state, email_norm, created_at, payload_hash, detail FROM op_ledger
         WHERE kind = ?1 AND state = 'held' AND (detail IS NULL OR detail NOT LIKE 'held: missing\\_%' ESCAPE '\\')
         ORDER BY created_at LIMIT ?2`,
      )
      .bind(kind, limit)
      .all<OpenOp>();
    return rs.results;
  }

  /** Finishes an op only if it is still 'started' (never overwrites a settled outcome). */
  async ledgerFailIfStarted(opId: string, detail: string): Promise<void> {
    await this.db
      .prepare(`UPDATE op_ledger SET state = 'failed', detail = ?2, updated_at = ?3 WHERE op_id = ?1 AND state = 'started'`)
      .bind(opId, detail.slice(0, 500), nowIso())
      .run();
  }

  /** Turns a 'started' op into 'held' (decided not to write; nothing was sent to Zoho). */
  async ledgerHoldIfStarted(opId: string, detail: string): Promise<void> {
    await this.db
      .prepare(`UPDATE op_ledger SET state = 'held', detail = ?2, updated_at = ?3 WHERE op_id = ?1 AND state = 'started'`)
      .bind(opId, detail.slice(0, 500), nowIso())
      .run();
  }

  /** Closes a held intent (released for replay, or superseded). */
  async ledgerCloseHeld(opId: string, detail: string): Promise<void> {
    await this.db
      .prepare(`UPDATE op_ledger SET state = 'failed', detail = ?2, updated_at = ?3 WHERE op_id = ?1 AND state = 'held'`)
      .bind(opId, detail, nowIso())
      .run();
  }

  /** Bumps a held intent instead of recording a duplicate one. */
  async ledgerTouch(opId: string, detail: string): Promise<void> {
    await this.db.prepare(`UPDATE op_ledger SET detail = ?2, updated_at = ?3 WHERE op_id = ?1`).bind(opId, detail, nowIso()).run();
  }

  // ------------------------------------------------- quarantine / tombstone

  async addQuarantine(source: string, zohoId: string | null, hubspotId: string | null, reason: string, payload?: unknown): Promise<void> {
    await this.db
      .prepare(
        `INSERT INTO quarantine (source, zoho_id, hubspot_id, reason, payload, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT DO NOTHING`,
      )
      .bind(source, zohoId, hubspotId, reason, payload === undefined ? null : JSON.stringify(payload), nowIso())
      .run();
  }

  /** Auto-resolve a hold whose cause disappeared (only used for 'skip:*' reasons). */
  async resolveQuarantine(zohoId: string, reasonPrefix: string): Promise<void> {
    await this.db
      .prepare(`UPDATE quarantine SET resolved_at = ?3 WHERE zoho_id = ?1 AND resolved_at IS NULL AND reason LIKE ?2`)
      .bind(zohoId, `${reasonPrefix}%`, nowIso())
      .run();
  }

  /** Resolves open holds of one HubSpot object with the given reason (cause gone, e.g. last name filled). */
  async resolveQuarantineByHubspot(hubspotId: string, reason: string): Promise<number> {
    const r = await this.db
      .prepare(`UPDATE quarantine SET resolved_at = ?3 WHERE hubspot_id = ?1 AND resolved_at IS NULL AND reason = ?2`)
      .bind(hubspotId, reason, nowIso())
      .run();
    return r.meta.changes;
  }

  /**
   * Zoho ids with an unresolved conflict/quarantine hold. 'skip:*' rows are
   * records only (e.g. no email) and do not block processing.
   */
  async heldZohoIds(zohoIds: string[]): Promise<Set<string>> {
    const out = new Set<string>();
    for (const chunk of chunks(zohoIds)) {
      const ph = chunk.map((_, i) => `?${i + 1}`).join(",");
      const rs = await this.db
        .prepare(`SELECT DISTINCT zoho_id FROM quarantine WHERE resolved_at IS NULL AND reason NOT LIKE 'skip:%' AND zoho_id IN (${ph})`)
        .bind(...chunk)
        .all<{ zoho_id: string }>();
      for (const r of rs.results) out.add(r.zoho_id);
    }
    return out;
  }

  /** True when the HubSpot object has an unresolved conflict/quarantine hold ('skip:*' excluded). */
  async isHubspotHeld(hubspotId: string): Promise<boolean> {
    const r = await this.db
      .prepare(`SELECT 1 AS x FROM quarantine WHERE resolved_at IS NULL AND reason NOT LIKE 'skip:%' AND hubspot_id = ?1 LIMIT 1`)
      .bind(hubspotId)
      .first<{ x: number }>();
    return !!r;
  }

  async isTombstoned(side: "zoho" | "hubspot", objectType: string, objectId: string): Promise<boolean> {
    const r = await this.db
      .prepare(`SELECT 1 AS x FROM tombstone WHERE side = ?1 AND object_type = ?2 AND object_id = ?3 AND released_at IS NULL`)
      .bind(side, objectType, objectId)
      .first<{ x: number }>();
    return !!r;
  }

  /** Links whose stored normalised email equals `emailNorm` (any module). */
  async linksByEmail(emailNorm: string): Promise<LinkRow[]> {
    const rs = await this.db.prepare(`SELECT * FROM link_map WHERE email_norm = ?1`).bind(emailNorm).all<LinkRow>();
    return rs.results;
  }

  async tombstonedZohoIds(module: string, zohoIds: string[]): Promise<Set<string>> {
    const out = new Set<string>();
    for (const chunk of chunks(zohoIds)) {
      const ph = chunk.map((_, i) => `?${i + 2}`).join(",");
      const rs = await this.db
        .prepare(`SELECT object_id FROM tombstone WHERE side = 'zoho' AND object_type = ?1 AND released_at IS NULL AND object_id IN (${ph})`)
        .bind(module, ...chunk)
        .all<{ object_id: string }>();
      for (const r of rs.results) out.add(r.object_id);
    }
    return out;
  }

  async addTombstone(side: "zoho" | "hubspot", objectType: string, objectId: string, detail: string): Promise<void> {
    await this.db
      .prepare(
        `INSERT INTO tombstone (side, object_type, object_id, detail, created_at) VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(side, object_type, object_id) DO NOTHING`,
      )
      .bind(side, objectType, objectId, detail, nowIso())
      .run();
  }

  // ------------------------------------------------------------ retry queue

  /** Add / bump a reprocessing entry; after MAX attempts it becomes 'manual' (spec §7.2-5). */
  async enqueueRetry(module: string, zohoId: string, reason: string): Promise<void> {
    const t = Date.now();
    await this.db
      .prepare(
        `INSERT INTO retry_queue (zoho_module, zoho_id, reason, attempts, next_attempt_at, state, updated_at)
         VALUES (?1, ?2, ?3, 1, ?4, 'pending', ?5)
         ON CONFLICT(zoho_module, zoho_id) DO UPDATE SET
           reason = excluded.reason,
           attempts = retry_queue.attempts + 1,
           state = CASE WHEN retry_queue.attempts + 1 >= ?6 THEN 'manual' ELSE retry_queue.state END,
           next_attempt_at = excluded.next_attempt_at,
           updated_at = excluded.updated_at`,
      )
      // First retry after 15 min; growth is handled by the attempts-based delay below.
      .bind(module, zohoId, reason.slice(0, 500), new Date(t + 15 * 60_000).toISOString(), nowIso(), MAX_RETRY_ATTEMPTS)
      .run();
    // Exponential backoff: 15 min * 2^(attempts-1).
    await this.db
      .prepare(
        `UPDATE retry_queue SET next_attempt_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+' || (15 * (1 << (attempts - 1))) || ' minutes')
         WHERE zoho_module = ?1 AND zoho_id = ?2`,
      )
      .bind(module, zohoId)
      .run();
  }

  async dueRetries(module: string, limit: number): Promise<string[]> {
    const rs = await this.db
      .prepare(
        `SELECT zoho_id FROM retry_queue WHERE zoho_module = ?1 AND state = 'pending' AND next_attempt_at <= ?2
         ORDER BY next_attempt_at LIMIT ?3`,
      )
      .bind(module, nowIso(), limit)
      .all<{ zoho_id: string }>();
    return rs.results.map((r) => r.zoho_id);
  }

  async clearRetry(module: string, zohoId: string): Promise<void> {
    await this.db.prepare(`DELETE FROM retry_queue WHERE zoho_module = ?1 AND zoho_id = ?2`).bind(module, zohoId).run();
  }

  // ----------------------------------------------------------- associations

  async getAssoc(contactHsId: string): Promise<string | null> {
    const r = await this.db
      .prepare(`SELECT hubspot_company_id FROM bridge_assoc WHERE hubspot_contact_id = ?1`)
      .bind(contactHsId)
      .first<{ hubspot_company_id: string }>();
    return r?.hubspot_company_id ?? null;
  }

  async setAssoc(contactHsId: string, companyHsId: string | null): Promise<void> {
    if (companyHsId === null) {
      await this.db.prepare(`DELETE FROM bridge_assoc WHERE hubspot_contact_id = ?1`).bind(contactHsId).run();
      return;
    }
    await this.db
      .prepare(
        `INSERT INTO bridge_assoc (hubspot_contact_id, hubspot_company_id, created_at) VALUES (?1, ?2, ?3)
         ON CONFLICT(hubspot_contact_id) DO UPDATE SET hubspot_company_id = excluded.hubspot_company_id`,
      )
      .bind(contactHsId, companyHsId, nowIso())
      .run();
  }

  // ------------------------------------------------------- webhook inbox

  /**
   * Durable receipt (spec §7.0-1 G1, §7.3-2-4): every event of one POST in ONE
   * transaction (D1 batch). INSERT OR IGNORE on the dedupe key makes a redelivery a
   * no-op. Throws if the transaction fails -> the caller must NOT acknowledge.
   * Not lock-guarded on purpose: receipt never waits for the global lock (§7.1).
   */
  async insertInbox(rows: InboxInsert[]): Promise<{ inserted: number; duplicates: number }> {
    if (!rows.length) return { inserted: 0, duplicates: 0 };
    const t = nowIso();
    const stmts = rows.map((r) =>
      this.db
        .prepare(
          `INSERT OR IGNORE INTO webhook_inbox (dedupe_key, subscription_type, object_id, event_id, raw_body, received_at, state, attempts)
           VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'received', 0)`,
        )
        .bind(r.dedupeKey, r.subscriptionType, r.objectId, r.eventId, r.rawEvent, t),
    );
    const res = await this.db.batch(stmts);
    const inserted = res.filter((r) => r.meta.changes > 0).length;
    return { inserted, duplicates: rows.length - inserted };
  }

  /**
   * Rows left 'running' when the lock is (re)acquired belong to a run that died
   * (processing always holds the single lock), so they go back to retry_wait (§7.3-3).
   */
  async recoverRunningInbox(): Promise<number> {
    const r = await this.db
      .prepare(`UPDATE webhook_inbox SET state = 'retry_wait', next_attempt_at = ?1, detail = 'recovered: run died while running' WHERE state = 'running'`)
      .bind(nowIso())
      .run();
    return r.meta.changes;
  }

  /** Due rows in arrival order: received, or retry_wait whose backoff has elapsed. */
  async dueInbox(limit: number): Promise<InboxRow[]> {
    const rs = await this.db
      .prepare(
        `SELECT dedupe_key, subscription_type, object_id, event_id, raw_body, state, attempts FROM webhook_inbox
         WHERE state = 'received' OR (state = 'retry_wait' AND next_attempt_at <= ?1)
         ORDER BY received_at, rowid LIMIT ?2`,
      )
      .bind(nowIso(), limit)
      .all<InboxRow>();
    return rs.results;
  }

  async markInbox(
    dedupeKey: string,
    state: "running" | "done" | "retry_wait" | "manual" | "received",
    detail: string | null,
    opts: { nextAttemptAt?: string; bumpAttempts?: boolean } = {},
  ): Promise<void> {
    await this.db
      .prepare(
        `UPDATE webhook_inbox SET state = ?2, detail = COALESCE(?3, detail), next_attempt_at = ?4,
           attempts = attempts + ?5, processed_at = CASE WHEN ?2 IN ('done','manual') THEN ?6 ELSE processed_at END
         WHERE dedupe_key = ?1`,
      )
      .bind(dedupeKey, state, detail === null ? null : detail.slice(0, 500), opts.nextAttemptAt ?? null, opts.bumpAttempts ? 1 : 0, nowIso())
      .run();
  }

  /** Dedupe-key retention (spec §7.1: 14 days, draft). Only finished rows are purged. */
  async purgeInbox(olderThanIso: string): Promise<number> {
    const r = await this.db
      .prepare(`DELETE FROM webhook_inbox WHERE state = 'done' AND received_at < ?1`)
      .bind(olderThanIso)
      .run();
    return r.meta.changes;
  }

  // ---------------------------------------------------------------- run log

  async runStart(runId: string, job: string): Promise<void> {
    await this.db.prepare(`INSERT INTO sync_run (run_id, job, started_at) VALUES (?1, ?2, ?3)`).bind(runId, job, nowIso()).run();
  }

  async runFinish(runId: string, outcome: string, hubspotRequests: number, zohoRequests: number, summary: unknown): Promise<void> {
    await this.db
      .prepare(
        `UPDATE sync_run SET finished_at = ?2, outcome = ?3, hubspot_requests = ?4, zoho_requests = ?5, summary = ?6 WHERE run_id = ?1`,
      )
      .bind(runId, nowIso(), outcome, hubspotRequests, zohoRequests, JSON.stringify(summary))
      .run();
  }
}

function chunks<T>(arr: T[]): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < arr.length; i += D1_PARAM_CHUNK) out.push(arr.slice(i, i + D1_PARAM_CHUNK));
  return out;
}
