/**
 * HubSpot client (Service Key token, Bearer — P0-9 / F-09).
 *
 * API version: date-based paths /2026-09/ by default; semantic (v3, or v4 for
 * associations) only as fallback when the date-based route answers 404 for the
 * route itself (F-13, P0-9). A 404 whose body says OBJECT_NOT_FOUND is a real
 * "record not found" and never triggers the fallback. The working mode is cached
 * per endpoint family so the probe costs one extra call at most.
 *
 * Throttle: ~50 requests / 10 s (half of the 100 / 10 s burst limit, F-10 and
 * P0-7 "自前停止値 = 50%"); Search additionally <= 4 / s (F-11: 5 / s).
 */
import { AuthError, Budget, HttpError, RateLimitError, excerpt } from "./errors.js";

export const HUBSPOT_BASE = "https://api.hubapi.com";
export const HUBSPOT_DATE_VERSION = "2026-09";
const BATCH_MAX = 100; // F-12

export type ObjectType = "contacts" | "companies";

export interface HubSpotObject {
  id: string;
  properties: Record<string, string | null>;
  archived?: boolean;
}

export interface BatchError {
  status?: string;
  category?: string;
  message?: string;
  context?: Record<string, string[]>;
}

export interface BatchResult {
  results: HubSpotObject[];
  errors: BatchError[];
}

export interface BatchInput {
  id: string;
  properties: Record<string, string>;
}

type Family = "objects" | "associations";
type Mode = "date" | "legacy";

export interface HubSpotClientOptions {
  fetchImpl?: typeof fetch;
  minIntervalMs?: number;
  searchMinIntervalMs?: number;
  sleep?: (ms: number) => Promise<void>;
}

export class HubSpotClient {
  private readonly fetchImpl: typeof fetch;
  private readonly minIntervalMs: number;
  private readonly searchMinIntervalMs: number;
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly modes: Partial<Record<Family, Mode>> = {};
  private lastRequestAt = 0;
  private lastSearchAt = 0;
  /** Number of HTTP requests sent (for the consumption log, spec §7.5). */
  requests = 0;

  constructor(private readonly token: string, private readonly budget: Budget, opts: HubSpotClientOptions = {}) {
    if (!token) throw new AuthError("hubspot", "HUBSPOT_TOKEN is not set");
    this.fetchImpl = opts.fetchImpl ?? ((...a) => fetch(...a));
    this.minIntervalMs = opts.minIntervalMs ?? 200;
    this.searchMinIntervalMs = opts.searchMinIntervalMs ?? 250;
    this.sleep = opts.sleep ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
  }

  // ------------------------------------------------------------------ objects

  /** Batch upsert keyed by a unique property (idProperty), chunks of 100. */
  async batchUpsert(objectType: ObjectType, inputs: BatchInput[], idProperty: string): Promise<BatchResult> {
    return this.chunked(inputs, (chunk) =>
      this.objects("POST", `${objectType}/batch/upsert`, {
        inputs: chunk.map((i) => ({ id: i.id, idProperty, properties: i.properties })),
      }),
    );
  }

  /** Batch update by HubSpot record id. Missing ids come back as errors (no re-create). */
  async batchUpdate(objectType: ObjectType, inputs: BatchInput[]): Promise<BatchResult> {
    return this.chunked(inputs, (chunk) =>
      this.objects("POST", `${objectType}/batch/update`, { inputs: chunk.map((i) => ({ id: i.id, properties: i.properties })) }),
    );
  }

  /** Batch read by HubSpot id, or by a unique property when idProperty is given. */
  async batchRead(objectType: ObjectType, ids: string[], properties: string[], idProperty?: string): Promise<BatchResult> {
    const unique = [...new Set(ids)];
    return this.chunked(unique, (chunk) =>
      this.objects("POST", `${objectType}/batch/read`, {
        properties,
        ...(idProperty ? { idProperty } : {}),
        inputs: chunk.map((id) => ({ id })),
      }),
    );
  }

  /** Single object; null when not found. `archived` reads archived records (P0-10). */
  async getObject(
    objectType: ObjectType,
    id: string,
    properties: string[],
    opts: { idProperty?: string; archived?: boolean } = {},
  ): Promise<HubSpotObject | null> {
    const q = new URLSearchParams();
    if (properties.length) q.set("properties", properties.join(","));
    if (opts.idProperty) q.set("idProperty", opts.idProperty);
    if (opts.archived) q.set("archived", "true");
    const res = await this.objects("GET", `${objectType}/${encodeURIComponent(id)}?${q}`, undefined, { notFoundOk: true });
    return (res as HubSpotObject | null) ?? null;
  }

  /**
   * Archive (= HubSpot delete). NOT used by the sync jobs: the bridge never
   * propagates deletions (spec §9.3). Exists for fixture clean-up only.
   */
  async archiveObject(objectType: ObjectType, id: string): Promise<void> {
    await this.objects("DELETE", `${objectType}/${encodeURIComponent(id)}`, undefined, { notFoundOk: true });
  }

  // ------------------------------------------------------------------- search
  // Search is auxiliary (spec §7.2-9): separate rate limit, eventual consistency
  // (P0-4 observed indexing lag). Matching uses batchRead first.

  async searchByEmail(email: string, properties: string[]): Promise<HubSpotObject[]> {
    const res = (await this.search("contacts", {
      filterGroups: [{ filters: [{ propertyName: "email", operator: "EQ", value: email }] }],
      properties,
      limit: 10,
    })) as { results?: HubSpotObject[] };
    return res.results ?? [];
  }

  /** Total object count via Search (used for the 1,000-contact guard, spec §7.2-8). */
  async countObjects(objectType: ObjectType): Promise<number> {
    const res = (await this.search(objectType, { limit: 1, properties: ["hs_object_id"] })) as { total?: number };
    if (typeof res.total !== "number") throw new Error("search response without total");
    return res.total;
  }

  private async search(objectType: ObjectType, body: unknown): Promise<unknown> {
    const wait = this.lastSearchAt + this.searchMinIntervalMs - Date.now();
    if (wait > 0) await this.sleep(wait);
    this.lastSearchAt = Date.now();
    return this.objects("POST", `${objectType}/search`, body);
  }

  // ------------------------------------------------------------- associations

  /** Default (unlabelled) association, e.g. contact -> company. */
  async associateDefault(from: ObjectType, fromId: string, to: ObjectType, toId: string): Promise<void> {
    // TODO(P0-verify): the date-based association route is assumed to mirror the
    // object routes; if it 404s, the v4 route is used and cached.
    await this.request(
      "associations",
      "PUT",
      `/crm/objects/${HUBSPOT_DATE_VERSION}/${from}/${enc(fromId)}/associations/default/${to}/${enc(toId)}`,
      `/crm/v4/objects/${from}/${enc(fromId)}/associations/default/${to}/${enc(toId)}`,
    );
  }

  /** Removes all associations between two records (only ones the bridge created — spec §5). */
  async removeAssociation(from: ObjectType, fromId: string, to: ObjectType, toId: string): Promise<void> {
    await this.request(
      "associations",
      "DELETE",
      `/crm/objects/${HUBSPOT_DATE_VERSION}/${from}/${enc(fromId)}/associations/${to}/${enc(toId)}`,
      `/crm/v4/objects/${from}/${enc(fromId)}/associations/${to}/${enc(toId)}`,
      undefined,
      { notFoundOk: true },
    );
  }

  /**
   * Batch default associations (one request per 100 pairs). Batch form is used
   * because per-pair calls would exhaust the Workers Free 50-subrequest limit.
   * TODO(P0-verify): date-based association batch route assumed; v4 fallback.
   */
  async batchAssociateDefault(from: ObjectType, to: ObjectType, pairs: { fromId: string; toId: string }[]): Promise<BatchResult> {
    return this.chunked(pairs, (chunk) =>
      this.request(
        "associations",
        "POST",
        `/crm/associations/${HUBSPOT_DATE_VERSION}/${from}/${to}/batch/associate/default`,
        `/crm/v4/associations/${from}/${to}/batch/associate/default`,
        { inputs: chunk.map((p) => ({ from: { id: p.fromId }, to: { id: p.toId } })) },
      ),
    );
  }

  /** Batch removal of all association types between pairs (bridge-created only, spec §5). */
  async batchRemoveAssociations(from: ObjectType, to: ObjectType, pairs: { fromId: string; toId: string }[]): Promise<BatchResult> {
    return this.chunked(pairs, (chunk) =>
      this.request(
        "associations",
        "POST",
        `/crm/associations/${HUBSPOT_DATE_VERSION}/${from}/${to}/batch/archive`,
        `/crm/v4/associations/${from}/${to}/batch/archive`,
        { inputs: chunk.map((p) => ({ from: { id: p.fromId }, to: [{ id: p.toId }] })) },
      ),
    );
  }

  // ----------------------------------------------------------------- internals

  private objects(method: string, rest: string, body?: unknown, opts: { notFoundOk?: boolean } = {}): Promise<unknown> {
    return this.request(
      "objects",
      method,
      `/crm/objects/${HUBSPOT_DATE_VERSION}/${rest}`,
      `/crm/v3/objects/${rest}`,
      body,
      opts,
    );
  }

  private async chunked<T>(items: T[], call: (chunk: T[]) => Promise<unknown>): Promise<BatchResult> {
    const out: BatchResult = { results: [], errors: [] };
    for (let i = 0; i < items.length; i += BATCH_MAX) {
      const res = (await call(items.slice(i, i + BATCH_MAX))) as Partial<BatchResult> | null;
      out.results.push(...(res?.results ?? []));
      out.errors.push(...(res?.errors ?? []));
    }
    return out;
  }

  private async request(
    family: Family,
    method: string,
    datePath: string,
    legacyPath: string,
    body?: unknown,
    opts: { notFoundOk?: boolean } = {},
  ): Promise<unknown> {
    const mode = this.modes[family] ?? "date";
    const first = await this.send(method, mode === "date" ? datePath : legacyPath, body);
    if (first.status === 404 && mode === "date" && !isObjectNotFound(first.text)) {
      // Route itself unknown on the date-based version -> semantic fallback.
      const second = await this.send(method, legacyPath, body);
      if (second.status !== 404 || isObjectNotFound(second.text)) this.modes[family] = "legacy";
      return this.finish(second, legacyPath, opts);
    }
    if (mode === "date" && first.status !== 404) this.modes[family] = "date";
    return this.finish(first, mode === "date" ? datePath : legacyPath, opts);
  }

  private finish(r: { status: number; text: string }, path: string, opts: { notFoundOk?: boolean }): unknown {
    if (r.status === 404 && opts.notFoundOk) return null;
    if (r.status === 429) throw new RateLimitError("hubspot", path);
    if (r.status === 401) throw new AuthError("hubspot", `HTTP 401 at ${path}`);
    if (r.status < 200 || r.status >= 300) throw new HttpError("hubspot", r.status, excerpt(r.text), path);
    if (r.text === "") return null;
    return JSON.parse(r.text) as unknown; // 200 or 207 multi-status
  }

  private async send(method: string, path: string, body?: unknown): Promise<{ status: number; text: string }> {
    this.budget.take();
    const wait = this.lastRequestAt + this.minIntervalMs - Date.now();
    if (wait > 0) await this.sleep(wait);
    this.lastRequestAt = Date.now();
    this.requests++;
    const res = await this.fetchImpl(`${HUBSPOT_BASE}${path}`, {
      method,
      headers: {
        Authorization: `Bearer ${this.token}`,
        ...(body !== undefined ? { "Content-Type": "application/json" } : {}),
      },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    });
    return { status: res.status, text: await res.text() };
  }
}

function isObjectNotFound(text: string): boolean {
  try {
    const j = JSON.parse(text) as { category?: string };
    return j.category === "OBJECT_NOT_FOUND";
  } catch {
    return false;
  }
}

function enc(s: string): string {
  return encodeURIComponent(s);
}

/** Batch error -> the input ids it refers to (HubSpot puts them in context.ids). */
export function errorIds(e: BatchError): string[] {
  return e.context?.ids ?? [];
}
