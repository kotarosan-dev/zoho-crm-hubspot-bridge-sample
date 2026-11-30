/**
 * Zoho CRM v8 client, JP data centre (Phase0-実測契約表 P0-6):
 *   API base  https://www.zohoapis.jp/crm/v8
 *   auth      "Zoho-oauthtoken <token>"
 *   token     https://accounts.zoho.jp/oauth/v2/token (refresh_token grant)
 * The pull only READS from Zoho (current scopes are READ, P0-6). The only writes are
 * createRecord (Lead creation) and updateRecord (Lead_Status propagation) on the
 * HubSpot->Zoho push path, both refused unless the client was built with
 * { writesEnabled: true } (env ZOHO_WRITES_ENABLED=1).
 *
 * Token cache: in memory per isolate. TODO(§7.6): persist token+expiry in D1 and
 * refresh only inside the global lock, as the spec requires for multi-isolate runs.
 */
import { assertZohoId } from "./cursor.js";
import { AuthError, Budget, HttpError, RateLimitError, excerpt } from "./errors.js";
import { normalizeEmail, type ZohoRecord } from "./mapping.js";

export const ZOHO_API_BASE = "https://www.zohoapis.jp/crm/v8";
export const ZOHO_TOKEN_URL = "https://accounts.zoho.jp/oauth/v2/token";

export type ZohoModule = "Leads" | "Contacts" | "Accounts";
const MODULES: readonly string[] = ["Leads", "Contacts", "Accounts"];

export interface ZohoCredentials {
  clientId: string;
  clientSecret: string;
  refreshToken: string;
}

export interface CoqlResult {
  data: ZohoRecord[];
  more: boolean;
}

/** Per-record failure in a 2xx/4xx write response (data[].status = "error"). Not ambiguous. */
export class ZohoRecordError extends Error {
  constructor(readonly code: string, readonly detailText: string, readonly duplicateId?: string) {
    super(`zoho record error ${code}: ${detailText}`);
    this.name = "ZohoRecordError";
  }
}

/** Zoho writes are switched off (ZOHO_WRITES_ENABLED != 1). */
export class ZohoWritesDisabledError extends Error {
  constructor() {
    super("Zoho writes are disabled (ZOHO_WRITES_ENABLED != 1)");
    this.name = "ZohoWritesDisabledError";
  }
}

export interface DeletedEntry {
  id: string;
  type?: string; // "recycle" | "permanent"
  deleted_time?: string;
  display_name?: string;
}

/** One row of GET /Leads?converted=true, normalised. */
export interface ConvertedLead {
  id: string;
  email: string | null;
  convertedContactId: string | null;
  convertedAccountId: string | null;
}

const tokenCache =new Map<string, { token: string; expiresAt: number }>();

export class ZohoClient {
  private readonly fetchImpl: typeof fetch;
  private readonly writesEnabled: boolean;
  requests = 0;

  constructor(
    private readonly creds: ZohoCredentials,
    private readonly budget: Budget,
    opts: { fetchImpl?: typeof fetch; writesEnabled?: boolean } = {},
  ) {
    if (!creds.clientId || !creds.clientSecret || !creds.refreshToken) {
      throw new AuthError("zoho", "Zoho OAuth secrets are not set");
    }
    this.fetchImpl = opts.fetchImpl ?? ((...a) => fetch(...a));
    this.writesEnabled = opts.writesEnabled === true;
  }

  /** Access token from cache, refreshed 5 minutes before expiry. */
  async getAccessToken(force = false): Promise<string> {
    const cached = tokenCache.get(this.creds.clientId);
    if (!force && cached && cached.expiresAt - 5 * 60_000 > Date.now()) return cached.token;

    this.budget.take();
    this.requests++;
    const res = await this.fetchImpl(ZOHO_TOKEN_URL, {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: new URLSearchParams({
        grant_type: "refresh_token",
        refresh_token: this.creds.refreshToken,
        client_id: this.creds.clientId,
        client_secret: this.creds.clientSecret,
      }),
    });
    const text = await res.text();
    if (res.status === 429) throw new RateLimitError("zoho", "oauth/token");
    let j: { access_token?: string; expires_in?: number; error?: string } = {};
    try {
      j = JSON.parse(text) as typeof j;
    } catch {
      /* handled below */
    }
    // Zoho answers HTTP 200 with {"error": "..."} for a revoked/invalid refresh token.
    if (!res.ok || !j.access_token) {
      tokenCache.delete(this.creds.clientId);
      throw new AuthError("zoho", `token refresh rejected (HTTP ${res.status}, error=${j.error ?? "?"}) — needs re-authorisation`);
    }
    tokenCache.set(this.creds.clientId, {
      token: j.access_token,
      expiresAt: Date.now() + (j.expires_in ?? 3600) * 1000,
    });
    return j.access_token;
  }

  /** COQL (POST /coql). HTTP 204 = no rows (知見集 §2.3). */
  async coql(query: string): Promise<CoqlResult> {
    const r = await this.call("POST", "/coql", { select_query: query });
    if (r === null) return { data: [], more: false };
    const j = r as { data?: ZohoRecord[]; info?: { more_records?: boolean } };
    return { data: j.data ?? [], more: j.info?.more_records === true };
  }

  /**
   * Single record; null when Zoho says it does not exist (204/404, or
   * INVALID_DATA on the id). TODO(P0-verify): confirm which of these Zoho v8
   * returns for a deleted id; callers only use null together with the
   * deleted-records list, never alone.
   */
  async getRecord(module: ZohoModule, id: string): Promise<ZohoRecord | null> {
    checkModule(module);
    try {
      const r = (await this.call("GET", `/${module}/${assertZohoId(id)}`)) as { data?: ZohoRecord[] } | null;
      return r?.data?.[0] ?? null;
    } catch (e) {
      if (e instanceof HttpError && (e.status === 404 || (e.status === 400 && e.bodyExcerpt.includes("INVALID_DATA")))) {
        return null;
      }
      throw e;
    }
  }

  /** Deleted records (recycle bin + permanent). P0-6: GET /Leads/deleted?type=all works. */
  async listDeleted(module: ZohoModule, page = 1, perPage = 200): Promise<{ data: DeletedEntry[]; more: boolean }> {
    checkModule(module);
    const q = new URLSearchParams({ type: "all", page: String(page), per_page: String(perPage) });
    const r = (await this.call("GET", `/${module}/deleted?${q}`)) as
      | { data?: DeletedEntry[]; info?: { more_records?: boolean } }
      | null;
    return { data: r?.data ?? [], more: r?.info?.more_records === true };
  }

  /**
   * Converted Leads via the records list API: GET /Leads?converted=true.
   *
   * Measured on the live org (2026-11-12): once a Lead is converted it disappears from
   * COQL (module queries and `id =`) and GET /Leads/{id} answers 204. This list is the
   * ONLY channel that still shows it, with the Converted_Contact / Converted_Account
   * lookups. The list is org-wide (not narrowed by ZOHO_SCOPE_FILTER); callers decide
   * relevance from their own link map.
   *
   * Pages page=1.. (per_page 200) until a short page / more_records=false. Budget-aware:
   * stops (complete=false) before a page would leave fewer than `reserve` requests for
   * the rest of the run, or after `maxPages`. HTTP 204 = no converted Leads.
   * sort_by=Modified_Time desc puts recent conversions first so a capped read still sees
   * them. TODO(P0-verify): the sort parameters were not part of the measured call.
   */
  async listConvertedLeads(opts: { maxPages?: number; perPage?: number; reserve?: number } = {}): Promise<{ rows: ConvertedLead[]; complete: boolean }> {
    const perPage = opts.perPage ?? 200;
    const maxPages = opts.maxPages ?? 5;
    const reserve = opts.reserve ?? 0;
    const rows: ConvertedLead[] = [];
    for (let page = 1; page <= maxPages; page++) {
      // +1: a token refresh may precede the page request.
      if (this.budget.remaining < reserve + 2) return { rows, complete: false };
      const q = new URLSearchParams({
        converted: "true",
        fields: "id,Email,Converted_Contact,Converted_Account,Converted_Deal",
        page: String(page),
        per_page: String(perPage),
        sort_by: "Modified_Time",
        sort_order: "desc",
      });
      const r = (await this.call("GET", `/Leads?${q}`)) as { data?: ZohoRecord[]; info?: { more_records?: boolean } } | null;
      const data = r?.data ?? [];
      for (const d of data) {
        const id = String(d.id ?? "");
        if (!/^\d+$/.test(id)) continue;
        rows.push({
          id,
          email: normalizeEmail(d.Email) ?? null,
          convertedContactId: lookupId(d.Converted_Contact),
          convertedAccountId: lookupId(d.Converted_Account),
        });
      }
      if (data.length < perPage || r?.info?.more_records === false) return { rows, complete: true };
    }
    return { rows, complete: false };
  }

  /**
   * Insert ONE record (POST /{module}) and return its id.
   *  - "trigger": [] so the shared org's workflows / approvals / blueprints do not run
   *    on bridge-created fixtures (知見集 §1-4, §3.3: omitting trigger runs them).
   *  - Every data[] element's code is checked: Zoho answers 201/202/207, and even 200
   *    with a failure inside (知見集 §1-3, §3.1). A per-record failure throws
   *    ZohoRecordError (not ambiguous: nothing was created).
   *  - 5xx/408/network errors propagate as-is: the caller treats them as UNKNOWN and
   *    settles them by searching, never by re-creating (§7.0-2 step 5).
   *  - call() retries once on 401 (expired token). A 401 is an auth rejection, so the
   *    write was not applied and the retry cannot duplicate it. TODO(P0-verify).
   */
  async createRecord(module: ZohoModule, fields: Record<string, string>): Promise<string> {
    checkModule(module);
    if (!this.writesEnabled) throw new ZohoWritesDisabledError();
    let r: unknown;
    try {
      r = await this.call("POST", `/${module}`, { data: [fields], trigger: [] });
    } catch (e) {
      // A 4xx with a per-record error body is a definite failure (not ambiguous).
      if (e instanceof HttpError && e.status >= 400 && e.status < 500 && e.status !== 408) {
        const rec = firstDataElement(safeJson(e.bodyExcerpt));
        if (rec) throw recordError(rec);
      }
      throw e;
    }
    const rec = firstDataElement(r);
    if (!rec) throw new HttpError("zoho", 502, "create: response without data[] (outcome unknown)", `/${module}`);
    const id = rec.details?.id;
    if (rec.status === "success" && rec.code === "SUCCESS" && typeof id === "string" && id) return assertZohoId(id);
    throw recordError(rec);
  }

  /**
   * Update ONE record (PUT /{module}/{id}). Same contract as createRecord:
   *  - refused unless writesEnabled; "trigger": [] (知見集 §3.3: the v8 Update page
   *    does not document trigger, but [] was measured to stop workflows, 08-22);
   *  - every data[] code is checked; a per-record failure throws ZohoRecordError;
   *  - 5xx / network errors propagate (caller: outcome unknown, settle by reading).
   * An update is an absolute set, so re-applying it is harmless (idempotent).
   */
  async updateRecord(module: ZohoModule, id: string, fields: Record<string, string>): Promise<void> {
    checkModule(module);
    if (!this.writesEnabled) throw new ZohoWritesDisabledError();
    const path = `/${module}/${assertZohoId(id)}`;
    let r: unknown;
    try {
      r = await this.call("PUT", path, { data: [fields], trigger: [] });
    } catch (e) {
      if (e instanceof HttpError && e.status >= 400 && e.status < 500 && e.status !== 408) {
        const rec = firstDataElement(safeJson(e.bodyExcerpt));
        if (rec) throw recordError(rec);
      }
      throw e;
    }
    const rec = firstDataElement(r);
    if (!rec) throw new HttpError("zoho", 502, "update: response without data[] (outcome unknown)", path);
    if (rec.status === "success" && rec.code === "SUCCESS") return;
    throw recordError(rec);
  }

  private async call(method: string, path: string, body?: unknown, retried = false): Promise<unknown> {
    const token = await this.getAccessToken();
    this.budget.take();
    this.requests++;
    const res = await this.fetchImpl(`${ZOHO_API_BASE}${path}`, {
      method,
      headers: {
        Authorization: `Zoho-oauthtoken ${token}`,
        ...(body !== undefined ? { "Content-Type": "application/json" } : {}),
      },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    });
    const text = await res.text();
    if (res.status === 204 || (res.ok && text === "")) return null;
    if (res.status === 429) throw new RateLimitError("zoho", path);
    if (res.status === 401 && !retried) {
      // Expired/invalid access token -> refresh once (P0-6: 401 -> refresh -> 200 measured).
      await this.getAccessToken(true);
      return this.call(method, path, body, true);
    }
    if (res.status === 401) throw new AuthError("zoho", `HTTP 401 at ${path} after refresh`);
    if (!res.ok) throw new HttpError("zoho", res.status, excerpt(text), path);
    return JSON.parse(text) as unknown;
  }
}

interface WriteResultElement {
  code?: string;
  status?: string;
  message?: string;
  details?: { id?: string; api_name?: string; duplicate_record?: { id?: string } } & Record<string, unknown>;
}

function firstDataElement(r: unknown): WriteResultElement | undefined {
  const d = (r as { data?: unknown } | null)?.data;
  return Array.isArray(d) && d.length ? (d[0] as WriteResultElement) : undefined;
}

function recordError(rec: WriteResultElement): ZohoRecordError {
  const dup = rec.details?.duplicate_record?.id ?? (rec.code === "DUPLICATE_DATA" ? rec.details?.id : undefined);
  return new ZohoRecordError(rec.code ?? "UNKNOWN", `${rec.message ?? ""} ${rec.details?.api_name ?? ""}`.trim().slice(0, 200), dup);
}

function safeJson(s: string): unknown {
  try {
    return JSON.parse(s) as unknown;
  } catch {
    return null;
  }
}

/** Zoho lookup value ({ id, name } or null) -> numeric id string, or null. */
function lookupId(v: unknown): string | null {
  const id = v && typeof v === "object" ? String((v as Record<string, unknown>).id ?? "") : "";
  return /^\d+$/.test(id) ? id : null;
}

function checkModule(m: string): void {
  if (!MODULES.includes(m)) throw new Error(`module not allowed: ${m}`);
}

/** Escapes a string literal for COQL (single quotes). Callers validate the shape first. */
export function coqlString(s: string): string {
  return `'${s.replace(/\\/g, "\\\\").replace(/'/g, "\\'")}'`;
}
