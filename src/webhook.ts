/**
 * POST /webhooks/hubspot — durable receipt only (spec §7.0-1 G1, §7.3-2, G13/G14).
 *
 * Order is fixed by the spec and nothing below may be reordered:
 *   1. size: Content-Length or the streamed byte count > 1 MB -> 413 (nothing parsed)
 *   2. signature over the RAW body bytes -> 401 (nothing stored, no API call)
 *   3. JSON -> 400; portalId / appId mismatch -> 401
 *   4. every event of the POST INSERT OR IGNORE'd into webhook_inbox in ONE D1
 *      transaction (dedupe key = subscriptionType + objectId + eventId)
 *      -> on failure 500, i.e. no ACK, so HubSpot redelivers
 *   5. 200 only after that commit; processing is triggered separately (index.ts)
 *
 * No HubSpot / Zoho request is ever made here; processing lives in process.ts.
 *
 * TODO-P02: the signature contract of the project-based app has not been measured
 * live yet (Phase0-実測契約表 P0-2). Everything that may change is configurable
 * (WEBHOOK_SIG_VERSION, WEBHOOK_TOLERANCE_SECONDS, WEBHOOK_PUBLIC_URL) or marked
 * TODO-P02 below.
 */
import type { Env } from "./env.js";
import { Store, type InboxInsert } from "./store.js";

/** TODO-P02: max body size. HubSpot sends <= 100 events per POST; 1 MB is generous. */
export const MAX_BODY_BYTES = 1024 * 1024;
const DEFAULT_TOLERANCE_SECONDS = 300;

export type SigVersion = "v1" | "v2" | "v3";

export interface WebhookDeps {
  /** Clock for the v3 timestamp check (tests). */
  now?: () => number;
}

export interface WebhookResult {
  response: Response;
  /** Rows newly committed by this POST (0 for a pure redelivery). */
  inserted: number;
}

/** Normalised view of one HubSpot webhook event (fields the bridge reads). */
export interface HubSpotEvent {
  eventId: string;
  subscriptionType: string;
  objectId: string;
  portalId?: string;
  appId?: string;
  objectTypeId?: string;
  propertyName?: string;
  occurredAt?: number;
}

export async function handleHubSpotWebhook(request: Request, env: Env, deps: WebhookDeps = {}): Promise<WebhookResult> {
  if (request.method !== "POST") return reply(405, { error: "method not allowed" });

  // Fail closed on missing configuration. 503 (not 401) so HubSpot redelivers once fixed.
  const secret = env.WEBHOOK_SECRET ?? "";
  const portalId = (env.PORTAL_ID ?? "").trim();
  const version = parseSigVersion(env.WEBHOOK_SIG_VERSION);
  if (!secret || !portalId || !version) return reply(503, { error: "webhook receiver not configured" });

  // 1. size, before anything is parsed.
  const body = await readBodyLimited(request, MAX_BODY_BYTES);
  if (body === null) return reply(413, { error: "payload too large" });

  // 2. signature on the raw bytes, before any store write or API call.
  const now = deps.now ?? Date.now;
  const sig = await verifySignature(request, body, {
    secret,
    version,
    toleranceMs: positiveInt(env.WEBHOOK_TOLERANCE_SECONDS, DEFAULT_TOLERANCE_SECONDS) * 1000,
    publicUrl: env.WEBHOOK_PUBLIC_URL,
    now: now(),
  });
  if (!sig.ok) return reply(401, { error: "invalid signature", reason: sig.reason });

  // 3. JSON + shape + tenant checks.
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: false }).decode(body));
  } catch {
    return reply(400, { error: "body is not valid JSON" });
  }
  const events = parseEvents(parsed);
  if (!events.ok) return reply(400, { error: events.error });
  const appId = (env.HUBSPOT_APP_ID ?? "").trim();
  for (const e of events.events) {
    if (e.event.portalId !== portalId) return reply(401, { error: "portalId mismatch" });
    if (appId && e.event.appId !== appId) return reply(401, { error: "appId mismatch" });
  }

  // 4. durable receipt: one transaction for the whole POST.
  const rows: InboxInsert[] = events.events.map(({ event, raw }) => ({
    dedupeKey: dedupeKey(event),
    subscriptionType: event.subscriptionType,
    objectId: event.objectId,
    eventId: event.eventId,
    rawEvent: raw,
  }));
  let res: { inserted: number; duplicates: number };
  try {
    res = await new Store(env.DB).insertInbox(rows);
  } catch (e) {
    // Not committed -> no ACK -> HubSpot redelivers (G1).
    console.log(JSON.stringify({ job: "webhook", outcome: "store_failed", error: e instanceof Error ? e.name : "unknown" }));
    return reply(500, { error: "receipt not recorded" });
  }

  // 5. ACK only now.
  return { response: json(200, { received: rows.length, inserted: res.inserted, duplicates: res.duplicates }), inserted: res.inserted };
}

/**
 * Dedupe key (spec §7.3-5 G14): subscriptionType + objectId + eventId, "|"-joined.
 * Components are validated to never contain "|".
 * TODO-P02: confirm eventId uniqueness scope live; recompose the key if it is not
 * unique per (subscriptionType, objectId) — e.g. add propertyName or occurredAt.
 */
export function dedupeKey(e: Pick<HubSpotEvent, "subscriptionType" | "objectId" | "eventId">): string {
  return `${e.subscriptionType}|${e.objectId}|${e.eventId}`;
}

// ------------------------------------------------------------------ body

/** Reads at most `max` bytes; null if the body is larger (Content-Length or streamed). */
export async function readBodyLimited(request: Request, max: number): Promise<Uint8Array | null> {
  const cl = request.headers.get("content-length");
  if (cl !== null && /^\d+$/.test(cl) && Number(cl) > max) return null;
  if (!request.body) return new Uint8Array(0);
  const reader = request.body.getReader();
  const parts: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    const chunk = value as Uint8Array;
    total += chunk.byteLength;
    if (total > max) {
      await reader.cancel().catch(() => undefined);
      return null;
    }
    parts.push(chunk);
  }
  const out = new Uint8Array(total);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
}

// ------------------------------------------------------------- signature

export function parseSigVersion(v: string | undefined): SigVersion | null {
  const s = (v ?? "").trim().toLowerCase();
  if (s === "") return "v3"; // HubSpot's documented current scheme is the default
  return s === "v1" || s === "v2" || s === "v3" ? s : null;
}

export interface VerifyOptions {
  secret: string;
  version: SigVersion;
  toleranceMs: number;
  publicUrl?: string | undefined;
  now: number;
}

/**
 * HubSpot request validation (developers.hubspot.com "Validating requests"):
 *   v3: header X-HubSpot-Signature-v3 = base64(HMAC-SHA256(secret, method + uri + body + timestamp))
 *       with X-HubSpot-Request-Timestamp (ms); reject when |now - ts| > tolerance (5 min).
 *   v2: header X-HubSpot-Signature = hex(SHA-256(secret + method + uri + body)).
 *   v1: header X-HubSpot-Signature = hex(SHA-256(secret + body)).
 * v1/v2 carry no timestamp: replays are only absorbed by the inbox dedupe key.
 * TODO-P02: which version the project-based app sends, and the exact URI it signs.
 */
export async function verifySignature(
  request: Request,
  body: Uint8Array,
  o: VerifyOptions,
): Promise<{ ok: true } | { ok: false; reason: string }> {
  const h = request.headers;
  const declared = h.get("x-hubspot-signature-version");
  const enc = new TextEncoder();

  if (o.version === "v3") {
    const given = h.get("x-hubspot-signature-v3");
    const ts = h.get("x-hubspot-request-timestamp");
    if (!given || !ts) return { ok: false, reason: "missing v3 signature or timestamp header" };
    if (!/^\d{1,16}$/.test(ts)) return { ok: false, reason: "bad timestamp" };
    if (Math.abs(o.now - Number(ts)) > o.toleranceMs) return { ok: false, reason: "timestamp outside tolerance" };
    const uri = signedUri(request, o.publicUrl);
    const key = await crypto.subtle.importKey("raw", enc.encode(o.secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    const mac = await crypto.subtle.sign("HMAC", key, concat(enc.encode(request.method + uri), body, enc.encode(ts)));
    return constantTimeEqual(toBase64(new Uint8Array(mac)), given.trim()) ? { ok: true } : { ok: false, reason: "v3 mismatch" };
  }

  const given = h.get("x-hubspot-signature");
  if (!given) return { ok: false, reason: "missing X-HubSpot-Signature" };
  // If HubSpot states the version, it must match the configured one (no downgrade).
  if (declared && declared.trim().toLowerCase() !== o.version) return { ok: false, reason: "signature version mismatch" };
  const prefix = o.version === "v2" ? o.secret + request.method + signedUri(request, o.publicUrl) : o.secret;
  const digest = await crypto.subtle.digest("SHA-256", concat(enc.encode(prefix), body));
  return constantTimeEqual(toHex(new Uint8Array(digest)), given.trim().toLowerCase())
    ? { ok: true }
    : { ok: false, reason: `${o.version} mismatch` };
}

/**
 * The URI HubSpot signed: full URL (scheme, host, path, query). HubSpot's docs say
 * to decode these percent-escapes before signing: %3A : %2F / %3F ? %40 @ %21 !
 * %24 $ %27 ' %28 ( %29 ) %2A * %2C , %3B ;   TODO-P02: confirm with a live request.
 */
export function signedUri(request: Request, publicUrl?: string): string {
  const base = publicUrl && publicUrl.trim() ? publicUrl.trim() : request.url;
  return base.replace(/%(3A|2F|3F|40|21|24|27|28|29|2A|2C|3B)/gi, (_, hex: string) => String.fromCharCode(parseInt(hex, 16)));
}

function concat(...parts: Uint8Array[]): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.byteLength, 0));
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
}

function toBase64(b: Uint8Array): string {
  let s = "";
  for (const x of b) s += String.fromCharCode(x);
  return btoa(s);
}

function toHex(b: Uint8Array): string {
  return [...b].map((x) => x.toString(16).padStart(2, "0")).join("");
}

/** Length-independent constant-time compare (lengths of valid signatures are fixed). */
export function constantTimeEqual(a: string, b: string): boolean {
  const n = Math.max(a.length, b.length);
  let diff = a.length ^ b.length;
  for (let i = 0; i < n; i++) diff |= (a.charCodeAt(i) | 0) ^ (b.charCodeAt(i) | 0);
  return diff === 0;
}

// ---------------------------------------------------------------- events

const ID_RE = /^[0-9A-Za-z_-]{1,64}$/;
const TYPE_RE = /^[A-Za-z0-9_.-]{1,100}$/;

/**
 * Validates the POST body: a JSON array of event objects. Any malformed event
 * rejects the whole POST with 400 (nothing stored) — a partial receipt would be
 * acknowledged and the rest silently lost.
 * Numeric ids are kept as their decimal string. TODO-P02: if live eventIds exceed
 * 2^53, JSON.parse rounds them (two distinct ids could then share a key); switch to
 * extracting ids from the raw text if the measurement shows such values.
 */
export function parseEvents(
  parsed: unknown,
): { ok: true; events: { event: HubSpotEvent; raw: string }[] } | { ok: false; error: string } {
  if (!Array.isArray(parsed)) return { ok: false, error: "body must be a JSON array of events" };
  const out: { event: HubSpotEvent; raw: string }[] = [];
  for (const [i, v] of parsed.entries()) {
    if (typeof v !== "object" || v === null || Array.isArray(v)) return { ok: false, error: `event ${i} is not an object` };
    const o = v as Record<string, unknown>;
    const eventId = idString(o.eventId);
    const objectId = idString(o.objectId);
    const subscriptionType = typeof o.subscriptionType === "string" ? o.subscriptionType : "";
    if (!eventId || !objectId || !TYPE_RE.test(subscriptionType)) {
      return { ok: false, error: `event ${i} lacks a valid eventId / objectId / subscriptionType` };
    }
    const event: HubSpotEvent = { eventId, objectId, subscriptionType };
    const portalId = idString(o.portalId);
    const appId = idString(o.appId);
    if (portalId) event.portalId = portalId;
    if (appId) event.appId = appId;
    if (typeof o.objectTypeId === "string") event.objectTypeId = o.objectTypeId;
    if (typeof o.propertyName === "string") event.propertyName = o.propertyName;
    if (typeof o.occurredAt === "number") event.occurredAt = o.occurredAt;
    out.push({ event, raw: JSON.stringify(o) });
  }
  return { ok: true, events: out };
}

function idString(v: unknown): string | undefined {
  // Integers beyond 2^53 are rendered exactly as parsed (BigInt), so a redelivery of
  // the same text still yields the same key.
  if (typeof v === "number" && Number.isInteger(v) && v >= 0) return Number.isSafeInteger(v) ? String(v) : BigInt(v).toString();
  if (typeof v === "string" && ID_RE.test(v)) return v;
  return undefined;
}

// ---------------------------------------------------------------- helpers

function reply(status: number, body: unknown): WebhookResult {
  return { response: json(status, body), inserted: 0 };
}

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

function positiveInt(v: string | undefined, d: number): number {
  const n = v ? Number.parseInt(v, 10) : NaN;
  return Number.isFinite(n) && n > 0 ? n : d;
}
