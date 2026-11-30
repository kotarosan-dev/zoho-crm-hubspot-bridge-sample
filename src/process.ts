/**
 * Webhook processing (spec §7.3-3/4), separate from receipt (webhook.ts).
 *
 *   processInbox(env)  — takes the single global lock (§7.1), recovers rows left
 *                        'running' by a dead run, purges finished rows past the 14-day
 *                        dedupe retention, replays 'held' intents once Zoho writes are
 *                        enabled, then drains due inbox rows in arrival order.
 *   resolveUnknown(env)— takes the lock and settles 'push:*' ops left started/unknown
 *                        by SEARCHING Zoho (never by re-creating; §7.0-2 step 5).
 *
 * Per event the values in the payload are NOT used: the contact is re-read from
 * HubSpot (current state, §7.3-4). Relevant events (§7.3-1, §9.1):
 *   contact creation                               -> push path if unlinked
 *   contact propertyChange on email / firstname /
 *     lastname / hs_lead_status                    -> push path if unlinked
 *   propertyChange hs_lead_status, link_map says
 *     zoho_module=Leads                            -> Lead_Status propagation (HubSpot owns
 *                                                     lead status while the record is a Lead)
 *   propertyChange hs_lead_status, link_map says
 *     zoho_module=Contacts                         -> recorded only (ownership ended at
 *                                                     conversion)
 *   other events on a contact with zoho_record_id  -> recorded only (Zoho owns those
 *                                                     fields, §9.1)
 *   contact deletion                               -> HubSpot-side tombstone (§9.3),
 *                                                     nothing deleted in Zoho
 *   anything else                                  -> recorded as ignored
 * HubSpot link-prop writes are confirmed by ONE batch read at the end of the run
 * (§7.3-8); the inbox rows that depend on them are finalised only after that read.
 * Inbox states: received -> running -> done | retry_wait -> manual (5 attempts,
 * exponential backoff, §7.3-3). A manual row can be put back with state='received'.
 */
import type { Env } from "./env.js";
import { Budget, isFatal } from "./errors.js";
import { HubSpotClient } from "./hubspot.js";
import {
  CONTACT_PUSH_PROPS,
  DEFAULT_UNKNOWN_SETTLE_MS,
  LEAD_STATUS_KIND,
  PUSH_KIND,
  flushHsVerify,
  pushContact,
  pushLeadStatus,
  settleOpenOp,
  type PushCtx,
  type PushOutcome,
} from "./push.js";
import { GLOBAL_LOCK, Store, nowIso, type InboxRow } from "./store.js";
import { ZohoClient } from "./zoho.js";

const LOCK_TTL_MS = 10 * 60_000;
const DEFAULT_BUDGET = 45; // Workers Free: 50 external subrequests per invocation
const MAX_ROWS_PER_RUN = 50;
const MAX_ATTEMPTS = 5; // §7.3-3 draft default
const BACKOFF_BASE_MS = 5 * 60_000; // 5, 10, 20, 40 min
const RETENTION_MS = 14 * 24 * 3600_000; // dedupe keys kept 14 days (§7.1 draft)
const HELD_REPLAY_PER_RUN = 5;
/**
 * Worst-case requests for one pushed contact: HS read, token, 2 COQL, create, verify read,
 * HS write (a link instead: scope COQL, no create/verify). Lead status: HS read, token,
 * read, update, verify read.
 */
const PER_CONTACT_COST = 7;
/** Kept back for the end-of-run HubSpot batch read-back (flushHsVerify). */
const VERIFY_RESERVE = 1;

/** Contact properties whose change can start the push path (task brief; §7.3-1). */
export const PUSH_TRIGGER_PROPS: ReadonlySet<string> = new Set(["email", "firstname", "lastname", "hs_lead_status"]);

export interface ProcessDeps {
  fetchImpl?: typeof fetch;
  hubspotMinIntervalMs?: number;
  /** Shared request budget (e.g. what the cron's pull left over in the same invocation). */
  budget?: Budget;
  unknownSettleMs?: number;
}

export interface ProcessSummary {
  runId: string;
  job: "process" | "resolve";
  outcome: "ok" | "stopped" | "error" | "skipped_locked" | "refused";
  reason?: string;
  rows: number;
  counts: Partial<Record<PushOutcome["result"] | "ignored" | "recorded" | "tombstoned" | "coalesced" | "not_found" | "retry" | "manual" | "unverified", number>>;
  notes: string[];
  hubspotRequests: number;
  zohoRequests: number;
}

type Kind = "creation" | "propertyChange" | "deletion" | "other";

interface RowResult {
  state: "done" | "retry";
  detail: string;
  count: keyof ProcessSummary["counts"];
  /** Done only once the run's HubSpot read-back confirms this contact's link props. */
  verifyHsId?: string;
}

// ------------------------------------------------------------------ entries

export async function processInbox(env: Env, deps: ProcessDeps = {}): Promise<ProcessSummary> {
  return withRun(env, deps, "process", async (ctx, summary) => {
    await ctx.store.recoverRunningInbox();
    await ctx.store.purgeInbox(new Date(Date.now() - RETENTION_MS).toISOString());

    if (ctx.push.writesEnabled) await replayHeld(ctx, summary);

    const rows = await ctx.store.dueInbox(MAX_ROWS_PER_RUN);
    const seen = new Set<string>();
    const deferred: { row: InboxRow; r: RowResult }[] = [];
    for (const row of rows) {
      if (ctx.budget.limit - ctx.budget.spent < PER_CONTACT_COST + VERIFY_RESERVE) {
        summary.notes.push("budget: stopping before the next row; remaining rows stay due");
        break;
      }
      summary.rows++;
      await ctx.store.markInbox(row.dedupe_key, "running", null);
      let r: RowResult;
      try {
        r = await handleRow(ctx, row, seen);
      } catch (e) {
        if (isFatal(e)) {
          // Stop the run; the row is due again immediately (no attempt consumed).
          // Deferred rows stay 'running' and are recovered + re-evaluated by the next run.
          await ctx.store.markInbox(row.dedupe_key, "retry_wait", `stopped: ${errText(e)}`, { nextAttemptAt: nowIso() });
          throw e;
        }
        r = { state: "retry", detail: `error: ${errText(e)}`, count: "failed" };
      }
      bump(summary, r.count);
      if (r.state === "done" && r.verifyHsId) deferred.push({ row, r });
      else await finishRow(ctx, summary, row, r);
    }

    // §7.3-8: one batch read-back for every HubSpot link write of this run (replays included).
    const verified = await flushHsVerify(ctx.push);
    for (const { row, r } of deferred) {
      if (verified.get(r.verifyHsId!) === true) {
        await finishRow(ctx, summary, row, r);
      } else {
        bump(summary, "unverified");
        await finishRow(ctx, summary, row, { state: "retry", detail: `${r.detail}; HubSpot link props not confirmed by read-back`, count: "unverified" });
      }
    }
  });
}

async function finishRow(ctx: RunCtx, summary: ProcessSummary, row: InboxRow, r: RowResult): Promise<void> {
  if (r.state === "done") {
    await ctx.store.markInbox(row.dedupe_key, "done", r.detail);
  } else if (row.attempts + 1 >= MAX_ATTEMPTS) {
    await ctx.store.markInbox(row.dedupe_key, "manual", `manual after ${MAX_ATTEMPTS} attempts: ${r.detail}`, { bumpAttempts: true });
    bump(summary, "manual");
  } else {
    const next = new Date(Date.now() + BACKOFF_BASE_MS * 2 ** row.attempts).toISOString();
    await ctx.store.markInbox(row.dedupe_key, "retry_wait", r.detail, { nextAttemptAt: next, bumpAttempts: true });
    bump(summary, "retry");
  }
}

export async function resolveUnknown(env: Env, deps: ProcessDeps = {}): Promise<ProcessSummary> {
  return withRun(env, deps, "resolve", async (ctx, summary) => {
    const ops = await ctx.store.openOps(nowIso(), { kindLike: "push:%" });
    for (const op of ops) {
      if (ctx.budget.limit - ctx.budget.spent < PER_CONTACT_COST + VERIFY_RESERVE) break;
      summary.rows++;
      const out = await settleOpenOp(ctx.push, op);
      bump(summary, out.result);
      summary.notes.push(`${op.op_id}: ${out.result} (${out.detail})`);
    }
    // A link write that is not confirmed puts its op back to 'unknown' (settled next time).
    const verified = await flushHsVerify(ctx.push);
    for (const [hsId, ok] of verified) if (!ok) { bump(summary, "unverified"); summary.notes.push(`hubspot ${hsId}: link props not confirmed`); }
  });
}

// ------------------------------------------------------------------ per row

async function handleRow(ctx: RunCtx, row: InboxRow, seen: Set<string>): Promise<RowResult> {
  let ev: Record<string, unknown>;
  try {
    ev = JSON.parse(row.raw_body) as Record<string, unknown>;
  } catch {
    return { state: "done", detail: "unreadable stored event", count: "ignored" };
  }
  const kind = classify(ev);
  const hsId = row.object_id;

  if (kind === "other") return { state: "done", detail: `ignored:${row.subscription_type}`, count: "ignored" };
  if (kind === "deletion") {
    // §9.3: tombstone only; the Zoho record is kept. TODO: Zoho-side hs_deleted flag
    // needs the Zoho sync-flag field and write slot (not granted yet).
    await ctx.store.addTombstone("hubspot", "contacts", hsId, "contact deletion webhook");
    return { state: "done", detail: "tombstoned (deletion is not propagated)", count: "tombstoned" };
  }
  const prop = kind === "propertyChange" && typeof ev.propertyName === "string" ? ev.propertyName : "";
  if (kind === "propertyChange" && !PUSH_TRIGGER_PROPS.has(prop)) {
    return { state: "done", detail: `ignored:property:${prop || "?"}`, count: "ignored" };
  }
  const isLeadStatus = prop === "hs_lead_status";

  // One evaluation per contact and action per run: the current state is read anyway.
  // Lead-status propagation is its own action, so a name change earlier in the same
  // run does not swallow it.
  const key = isLeadStatus ? `${hsId}:lead_status` : hsId;
  if (seen.has(key)) return coalesced();
  seen.add(key);

  const contact = await ctx.push.hs.getObject("contacts", hsId, CONTACT_PUSH_PROPS);
  if (!contact || contact.archived) return { state: "done", detail: "contact not found / archived", count: "not_found" };

  const link = await ctx.store.getLinkByHubspot("contacts", hsId);
  if (isLeadStatus && link) {
    if (link.zoho_module !== "Leads") {
      return { state: "done", detail: `recorded only: lead status not synced, linked to Zoho ${link.zoho_module} (ownership ended at conversion, §9.1)`, count: "recorded" };
    }
    return toRow(await pushLeadStatus(ctx.push, contact, link), hsId);
  }

  if ((contact.properties.zoho_record_id ?? "").trim()) {
    // Linked: Zoho owns name / email after creation (§9.1); nothing is pushed.
    return { state: "done", detail: `recorded only: linked to Zoho ${contact.properties.zoho_module ?? "?"}`, count: "recorded" };
  }

  // Unlinked: the push path, once per contact per run.
  if (isLeadStatus) {
    if (seen.has(hsId)) return coalesced();
    seen.add(hsId);
  }
  return toRow(await pushContact(ctx.push, contact), hsId);
}

function coalesced(): RowResult {
  return { state: "done", detail: "coalesced: contact already evaluated in this run", count: "coalesced" };
}

function toRow(out: PushOutcome, hsId: string): RowResult {
  const retry = out.retry === true || out.result === "failed" || out.result === "unknown";
  const r: RowResult = { state: retry ? "retry" : "done", detail: `${out.result}: ${out.detail}`, count: out.result };
  // markLinkedOutcome queued the HubSpot write for the run's read-back.
  if (!retry && out.verifyPending) r.verifyHsId = hsId;
  return r;
}

/**
 * Event kind. Accepts the classic names (contact.creation / contact.propertyChange /
 * contact.deletion) and the generic object form (object.* with objectTypeId "0-1").
 * TODO-P02: confirm which form the project-based app's subscriptions deliver.
 */
export function classify(ev: Record<string, unknown>): Kind {
  const t = typeof ev.subscriptionType === "string" ? ev.subscriptionType : "";
  const [scope, action] = t.split(".");
  const isContact = scope === "contact" || (scope === "object" && ev.objectTypeId === "0-1");
  if (!isContact) return "other";
  if (action === "creation") return "creation";
  if (action === "propertyChange") return "propertyChange";
  if (action === "deletion") return "deletion";
  return "other"; // merge, restore, associationChange, privacyDeletion: v1 out of scope (§9.5)
}

/**
 * Once writes are enabled, held intents are replayed from the CURRENT contact state:
 * creates (check-before-create applies) and lead-status propagations. Holds for a
 * missing required field are not replayed (store.heldOps excludes them).
 */
async function replayHeld(ctx: RunCtx, summary: ProcessSummary): Promise<void> {
  const creates = await ctx.store.heldOps(PUSH_KIND, HELD_REPLAY_PER_RUN);
  const statuses = await ctx.store.heldOps(LEAD_STATUS_KIND, HELD_REPLAY_PER_RUN);
  for (const op of [...creates, ...statuses].slice(0, HELD_REPLAY_PER_RUN)) {
    if (ctx.budget.limit - ctx.budget.spent < PER_CONTACT_COST + VERIFY_RESERVE) return;
    const contact = op.hubspot_id ? await ctx.push.hs.getObject("contacts", op.hubspot_id, CONTACT_PUSH_PROPS) : null;
    if (!contact || contact.archived) {
      await ctx.store.ledgerCloseHeld(op.op_id, "superseded: contact gone");
      continue;
    }
    let out: PushOutcome;
    if (op.kind === LEAD_STATUS_KIND) {
      const link = await ctx.store.getLinkByHubspot("contacts", contact.id);
      if (!link || link.zoho_module !== "Leads") {
        await ctx.store.ledgerCloseHeld(op.op_id, "superseded: no longer linked to a Zoho Lead (ownership ended)");
        continue;
      }
      out = await pushLeadStatus(ctx.push, contact, link); // closes the held op itself
    } else {
      if ((contact.properties.zoho_record_id ?? "").trim()) {
        await ctx.store.ledgerCloseHeld(op.op_id, "superseded: already linked");
        continue;
      }
      out = await pushContact(ctx.push, contact); // closes the held op itself
    }
    // If the replay stopped before reaching the op (skipped: unmapped value, tombstone,
    // hold, no email), close it so it does not occupy the replay slots forever.
    await ctx.store.ledgerCloseHeld(op.op_id, `superseded: ${out.result}: ${out.detail}`.slice(0, 500));
    bump(summary, out.result);
    summary.notes.push(`replayed held ${op.op_id} (${op.kind}): ${out.result}`);
  }
}

// ------------------------------------------------------------------ plumbing

interface RunCtx {
  store: Store;
  push: PushCtx;
  budget: Budget;
}

async function withRun(
  env: Env,
  deps: ProcessDeps,
  job: ProcessSummary["job"],
  body: (ctx: RunCtx, summary: ProcessSummary) => Promise<void>,
): Promise<ProcessSummary> {
  const runId = crypto.randomUUID();
  const summary: ProcessSummary = { runId, job, outcome: "ok", rows: 0, counts: {}, notes: [], hubspotRequests: 0, zohoRequests: 0 };

  const scope = (env.ZOHO_SCOPE_FILTER ?? "").trim();
  if (!scope) {
    summary.outcome = "refused";
    summary.reason = "ZOHO_SCOPE_FILTER is empty: refusing to match against the shared Zoho org without a fixture scope";
    return summary;
  }

  const store = new Store(env.DB);
  if (!(await store.acquireLock(GLOBAL_LOCK, runId, LOCK_TTL_MS))) {
    summary.outcome = "skipped_locked";
    return summary;
  }
  let hs: HubSpotClient | undefined;
  let zoho: ZohoClient | undefined;
  try {
    await store.runStart(runId, job);
    const budget = deps.budget ?? new Budget(intOr(env.SUBREQUEST_BUDGET, DEFAULT_BUDGET));
    const fetchOpt = deps.fetchImpl ? { fetchImpl: deps.fetchImpl } : {};
    const writesEnabled = (env.ZOHO_WRITES_ENABLED ?? "").trim() === "1";
    hs = new HubSpotClient(env.HUBSPOT_TOKEN, budget, {
      ...fetchOpt,
      ...(deps.hubspotMinIntervalMs !== undefined ? { minIntervalMs: deps.hubspotMinIntervalMs, searchMinIntervalMs: deps.hubspotMinIntervalMs } : {}),
    });
    zoho = new ZohoClient(
      { clientId: env.ZOHO_CLIENT_ID, clientSecret: env.ZOHO_CLIENT_SECRET, refreshToken: env.ZOHO_REFRESH_TOKEN },
      budget,
      { ...fetchOpt, writesEnabled },
    );
    const field = (env.ZOHO_HUBSPOT_ID_FIELD ?? "").trim();
    if (field && !/^[A-Za-z][A-Za-z0-9_]{0,99}$/.test(field)) throw new Error("ZOHO_HUBSPOT_ID_FIELD is not a valid API name");
    const push: PushCtx = {
      store, hs, zoho, writesEnabled, scope,
      hubspotIdField: field || undefined,
      unknownSettleMs: deps.unknownSettleMs ?? DEFAULT_UNKNOWN_SETTLE_MS,
      pendingHsVerify: [],
    };
    await body({ store, push, budget }, summary);
  } catch (e) {
    summary.outcome = isFatal(e) ? "stopped" : "error";
    summary.reason = errText(e);
  } finally {
    summary.hubspotRequests = hs?.requests ?? 0;
    summary.zohoRequests = zoho?.requests ?? 0;
    try {
      await store.runFinish(runId, summary.outcome, summary.hubspotRequests, summary.zohoRequests, summary);
    } finally {
      await store.releaseLock();
    }
  }
  return summary;
}

function bump(s: ProcessSummary, k: keyof ProcessSummary["counts"]): void {
  s.counts[k] = (s.counts[k] ?? 0) + 1;
}

function errText(e: unknown): string {
  return e instanceof Error ? `${e.name}: ${e.message}`.slice(0, 300) : String(e).slice(0, 300);
}

function intOr(v: string | undefined, d: number): number {
  const n = v ? Number.parseInt(v, 10) : NaN;
  return Number.isFinite(n) && n > 0 ? n : d;
}
