/**
 * Zoho -> HubSpot pull (spec §7.2), run by cron and POST /jobs/pull.
 *
 *   lock (single global, fenced §7.1)
 *   -> resolve open ops left by earlier runs (read-before-retry, §7.0-2 step 5)
 *   -> per module in order Accounts, Leads, Contacts (§5 G18: Companies before Contacts)
 *        due retries (reprocessing ledger, §7.0-3 / §7.2-5)
 *        composite-cursor window via COQL (Modified_Time, id) with overlap (§7.2-1)
 *        match: ID map -> external id read -> normalised email (§9.2)
 *        operation: link / create / update / convert (§7.2-2 G12, §9.4)
 *        write -> verify by read-back -> management props -> link + hashes (§7.2-3)
 *        cursor committed per page once every record is verified or queued (§7.2-6)
 *   -> conversion sweep: GET /Leads?converted=true -> re-key the SAME HubSpot contact from
 *      the Lead to its Converted_Contact (§9.4). Measured 2026-11-12: converted Leads are
 *      invisible to COQL and GET-by-id, so this list is the only conversion signal.
 *   -> deletion detection: Zoho deleted list -> tombstone + zoho_sync_status=zoho_deleted (§9.3)
 *
 * The bridge never deletes HubSpot records (§9.3) and never moves lifecycle backward (P0-10).
 * Lead status (§9.1): hs_lead_status is written ONLY when the pull creates the HubSpot
 * contact (seed). Link / update / convert never write it; a later Zoho-side change is
 * observed-only (observeLeadStatus).
 *
 * Not in this step (see README):
 *   - Writing the HubSpot ID back to Zoho on link/create (§7.2-2 ①): needs the Zoho
 *     HubSpot-ID field and Zoho write scope, both gated on the HQ signal (§2 Phase 2).
 *   - Daily full reconciliation / re-evaluation (§7.4). The webhook path (§7.3) is in
 *     webhook.ts / process.ts / push.ts (step 2).
 */
import {
  assertZohoId,
  buildPageQuery,
  compareCursor,
  keysetCondition,
  scopedWhere,
  windowStart,
  windowStartCondition,
  type CursorPos,
} from "./cursor.js";
import type { Env } from "./env.js";
import { Budget, HttpError, isFatal } from "./errors.js";
import { HubSpotClient, errorIds, type BatchError, type HubSpotObject, type ObjectType } from "./hubspot.js";
import {
  COMPANY_GROUPS,
  COMPANY_PULL_GROUPS,
  CONTACT_GROUPS,
  CONTACT_PULL_GROUPS,
  advanceLifecycle,
  contactHashInput,
  diffProps,
  hashFieldGroups,
  lifecycleTargetForModule,
  normalizeEmail,
  verifyProps,
  zohoAccountToHubSpotCompanyProps,
  zohoLeadOrContactToHubSpotProps,
  type ContactModule,
  type HubSpotProps,
  type LifecycleStage,
  type MappedContact,
  type ZohoRecord,
} from "./mapping.js";
import { GLOBAL_LOCK, Store, nowIso, type LinkRow } from "./store.js";
import { ZohoClient, type ConvertedLead, type ZohoModule } from "./zoho.js";

// ----------------------------------------------------------------- settings

const MODULE_ORDER: readonly ZohoModule[] = ["Accounts", "Leads", "Contacts"];
const PAGE_SIZE = 200; // COQL default page (知見集 §2.3); 1 credit per call
const WINDOW_MAX = 1000; // per module per run (§7.2-1 "1 回の窓の上限件数"; P0-6 to tune)
const OVERLAP_SECONDS = 120; // re-read overlap at the window start (§7.0-3)
const LOCK_TTL_MS = 14 * 60_000; // below the 15-min cron interval
const DEFAULT_BUDGET = 45; // Workers Free: 50 external subrequests per invocation
const DEFAULT_CONTACT_STOP_AT = 950; // §7.2-8 (Free CRM: 1,000 contacts, F-01)
const DELETED_PAGES_MAX = 2;
const DELETED_CONFIRM_MAX = 5;

const FIELDS: Readonly<Record<ZohoModule, readonly string[]>> = {
  Accounts: ["id", "Account_Name", "Phone", "Website", "Billing_Street", "Billing_City", "Billing_State", "Billing_Code", "Modified_Time"],
  // P0-verify ANSWERED (live org, 2026-11-12): converted Leads are NOT visible to COQL
  // (module queries drop them; `id =` answers 204) and GET /Leads/{id} answers 204 too.
  // Only GET /Leads?converted=true (records list API) shows them, with Converted_Contact.
  // Conversion is therefore detected by sweepConversions(); Converted__s /
  // Converted_Contact stay selected here only as a harmless secondary path.
  Leads: ["id", "First_Name", "Last_Name", "Email", "Phone", "Company", "Lead_Status", "Converted__s", "Converted_Contact", "Modified_Time"],
  Contacts: ["id", "First_Name", "Last_Name", "Email", "Phone", "Account_Name", "Account_Name.Account_Name", "Modified_Time"],
};

const CONTACT_READ_PROPS = [
  "firstname", "lastname", "phone", "company", "email", "lifecyclestage", "hs_lead_status",
  "zoho_record_id", "zoho_module", "zoho_sync_status",
];
const COMPANY_READ_PROPS = ["name", "phone", "website", "domain", "address", "city", "state", "zip", "zoho_account_id"];

const ID_PROPERTY: Readonly<Record<ObjectType, string>> = { contacts: "zoho_record_id", companies: "zoho_account_id" };

// ---------------------------------------------------------------- types

export interface ModuleSummary {
  fetched: number;
  retried: number;
  created: number;
  linked: number;
  updated: number;
  converted: number;
  unchanged: number;
  skipped: number;
  held: number;
  failed: number;
  deletedMarked: number;
  /** Zoho-side Lead_Status changes after creation: recorded only, never synced (§9.1). */
  leadStatusObserved: number;
  cursor?: CursorPos;
}

export interface PullSummary {
  runId: string;
  trigger: "cron" | "manual";
  outcome: "ok" | "stopped" | "error" | "skipped_locked" | "refused";
  reason?: string;
  modules: Partial<Record<ZohoModule, ModuleSummary>>;
  notes: string[];
  escalations: string[];
  hubspotRequests: number;
  zohoRequests: number;
}

type Op = "create" | "link" | "update" | "convert";

interface Plan {
  module: ZohoModule;
  zohoId: string;
  objectType: ObjectType;
  op: Op;
  hubspotId?: string;
  /** Desired props before diffing against the current HubSpot state. */
  desired: HubSpotProps;
  lifecycleTarget?: LifecycleStage;
  /** Props actually sent (after diff). */
  write: HubSpotProps;
  hashes: Record<string, string>;
  emailNorm: string | null;
  oldLink?: { module: ZohoModule; id: string };
  /** Where a failure is queued (conversion from the Leads side queues the Lead). */
  retryKey: { module: ZohoModule; id: string };
  currentSyncStatus?: string | null;
  /** Contacts only: manage the contact->company association for this plan. */
  manageAssociation?: boolean;
  zohoAccountId?: string;
  /** If set, the record stays in the retry queue after commit (e.g. unresolved reference). */
  keepRetryReason?: string;
  opId?: string;
  ambiguous?: boolean;
}

interface EmailIndex {
  byEmail: Map<string, { module: ZohoModule; id: string }[]>;
  leadByConvertedContact: Map<string, string>;
  complete: boolean;
}

interface Ctx {
  store: Store;
  hs: HubSpotClient;
  zoho: ZohoClient;
  scope: string;
  summary: PullSummary;
  runStartedAt: string;
  contactStopAt: number;
  emailIndex?: EmailIndex;
  /** Zoho Contacts processed this run (not held / tombstoned): the sweep's "fetched this run". */
  fetchedContacts: Map<string, MappedContact>;
  /**
   * Unlinked Contacts whose email matched a HubSpot contact still keyed to a Lead. Only
   * the conversion sweep can confirm the source Lead now, so the decision waits for it.
   */
  deferredConversions: Map<string, { hubspotId: string; leadId: string }>;
  /** Lead ids seen in this run's converted-lead list (never treated as deletions). */
  convertedLeadIds: Set<string>;
}

// ------------------------------------------------------------------- entry

/** Test seams only; production uses the defaults (global fetch, real throttle). */
export interface PullDeps {
  fetchImpl?: typeof fetch;
  hubspotMinIntervalMs?: number;
}

export async function runPull(env: Env, trigger: "cron" | "manual", deps: PullDeps = {}): Promise<PullSummary> {
  const runId = crypto.randomUUID();
  const summary: PullSummary = {
    runId, trigger, outcome: "ok", modules: {}, notes: [], escalations: [], hubspotRequests: 0, zohoRequests: 0,
  };

  const scope = (env.ZOHO_SCOPE_FILTER ?? "").trim();
  if (!scope) {
    summary.outcome = "refused";
    summary.reason = "ZOHO_SCOPE_FILTER is empty: refusing to pull from the shared Zoho org without a fixture scope";
    return summary;
  }

  const store = new Store(env.DB);
  const lock = await store.acquireLock(GLOBAL_LOCK, runId, LOCK_TTL_MS);
  if (!lock) {
    summary.outcome = "skipped_locked";
    return summary;
  }

  const runStartedAt = nowIso();
  let hs: HubSpotClient | undefined;
  let zoho: ZohoClient | undefined;
  try {
    await store.runStart(runId, "pull");
    const budget = new Budget(intOr(env.SUBREQUEST_BUDGET, DEFAULT_BUDGET));
    const fetchOpt = deps.fetchImpl ? { fetchImpl: deps.fetchImpl } : {};
    hs = new HubSpotClient(env.HUBSPOT_TOKEN, budget, {
      ...fetchOpt,
      ...(deps.hubspotMinIntervalMs !== undefined ? { minIntervalMs: deps.hubspotMinIntervalMs, searchMinIntervalMs: deps.hubspotMinIntervalMs } : {}),
    });
    zoho = new ZohoClient(
      { clientId: env.ZOHO_CLIENT_ID, clientSecret: env.ZOHO_CLIENT_SECRET, refreshToken: env.ZOHO_REFRESH_TOKEN },
      budget,
      fetchOpt,
    );
    const ctx: Ctx = {
      store, hs, zoho, scope, summary, runStartedAt,
      contactStopAt: intOr(env.CONTACT_CREATE_STOP_AT, DEFAULT_CONTACT_STOP_AT),
      fetchedContacts: new Map(), deferredConversions: new Map(), convertedLeadIds: new Set(),
    };

    await resolveOpenOps(ctx);
    for (const m of MODULE_ORDER) await pullModule(ctx, m);
    await sweepConversions(ctx);
    await store.renewLock(LOCK_TTL_MS);
    await detectDeletions(ctx);
  } catch (e) {
    summary.outcome = isFatal(e) ? "stopped" : "error";
    summary.reason = e instanceof Error ? `${e.name}: ${e.message}` : String(e);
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

// ------------------------------------------------------- open op recovery

/**
 * Ops left 'started' (crash) or 'unknown' (ambiguous response) by earlier runs.
 * Creates are resolved by reading HubSpot by external id (never re-created blindly);
 * other ops are idempotent and recomputed from current state, so they are closed.
 */
async function resolveOpenOps(ctx: Ctx): Promise<void> {
  // 'push:*' ops belong to the HubSpot->Zoho path (push.ts) and are settled only there.
  const ops = await ctx.store.openOps(ctx.runStartedAt, { kindNotLike: "push:%" });
  if (!ops.length) return;
  const creates = new Map<ObjectType, typeof ops>();
  for (const op of ops) {
    const [kind, objectType] = op.kind.split(":") as [string, ObjectType | undefined];
    if (kind === "create" && objectType && op.zoho_id && op.zoho_module) {
      creates.set(objectType, [...(creates.get(objectType) ?? []), op]);
    } else {
      await ctx.store.ledgerFinish(op.op_id, "failed", "superseded: recomputed from current state next pass");
    }
  }
  for (const [objectType, list] of creates) {
    const idProp = ID_PROPERTY[objectType];
    const read = await ctx.hs.batchRead(objectType, list.map((o) => o.zoho_id!), ["email", idProp], idProp);
    const found = new Map(read.results.map((r) => [r.properties[idProp] ?? "", r]));
    for (const op of list) {
      const hit = found.get(op.zoho_id!);
      const module = op.zoho_module as ZohoModule;
      if (hit) {
        const existing = await ctx.store.getLinkByHubspot(objectType, hit.id);
        if (!existing) {
          await ctx.store.upsertLink({
            zoho_module: module, zoho_id: op.zoho_id!, hubspot_object_type: objectType, hubspot_id: hit.id,
            email_norm: normalizeEmail(hit.properties.email) ?? null,
          });
        }
        await ctx.store.ledgerFinish(op.op_id, "done", "resolved_by_read: exists", hit.id);
      } else {
        await ctx.store.ledgerFinish(op.op_id, "failed", "resolved_by_read: not created");
      }
      // Re-run the record through the normal path (verify + hashes) on the next pass.
      await ctx.store.enqueueRetry(module, op.zoho_id!, "reverify_after_open_op");
    }
  }
}

// ------------------------------------------------------------- per module

async function pullModule(ctx: Ctx, module: ZohoModule): Promise<void> {
  const ms = moduleSummary(ctx, module);

  // 1) Reprocessing ledger first (decoupled from the cursor, §7.0-3).
  const due = await ctx.store.dueRetries(module, 100); // COQL IN: max 100 values
  if (due.length) {
    const inList = due.map((id) => `'${assertZohoId(id)}'`).join(", ");
    const { data } = await ctx.zoho.coql(buildPageQuery(module, FIELDS[module], scopedWhere(ctx.scope, `id in (${inList})`), PAGE_SIZE));
    ms.retried += data.length;
    if (data.length) await processRecords(ctx, module, data);
    const got = new Set(data.map((r) => String(r.id)));
    for (const id of due) {
      // Not returned: out of scope or deleted. Deletion detection handles the latter.
      if (!got.has(id)) await ctx.store.enqueueRetry(module, id, "not_returned_by_zoho");
    }
  }

  // 2) Composite-cursor window.
  const job = `pull:${module}`;
  let cursor = await ctx.store.getCursor(job);
  let cond = windowStartCondition(windowStart(cursor, OVERLAP_SECONDS));
  let processed = 0;
  while (processed < WINDOW_MAX) {
    const query = buildPageQuery(module, FIELDS[module], scopedWhere(ctx.scope, cond), PAGE_SIZE);
    const { data, more } = await ctx.zoho.coql(query);
    if (!data.length) break;
    ms.fetched += data.length;

    // Every record ends verified, held, skipped, or queued; fatal errors throw and
    // leave the cursor where it was (TC-211).
    await processRecords(ctx, module, data);

    const last = data[data.length - 1]!;
    const pos: CursorPos = { modifiedTime: String(last.Modified_Time), id: String(last.id) };
    if (!cursor || compareCursor(pos, cursor) > 0) {
      await ctx.store.setCursor(job, pos); // fenced
      cursor = pos;
      ms.cursor = pos;
    }
    processed += data.length;
    await ctx.store.renewLock(LOCK_TTL_MS);
    if (!more) break;
    cond = keysetCondition(pos);
  }
}

async function processRecords(ctx: Ctx, module: ZohoModule, data: ZohoRecord[]): Promise<void> {
  const valid = data.filter((r) => /^\d+$/.test(String(r.id ?? "")) && typeof r.Modified_Time === "string");
  if (valid.length !== data.length) note(ctx, `${module}: ${data.length - valid.length} record(s) without id/Modified_Time ignored`);
  if (module === "Accounts") await processAccounts(ctx, valid);
  else await processContacts(ctx, module, valid);
}

// --------------------------------------------------------------- Accounts

async function processAccounts(ctx: Ctx, data: ZohoRecord[]): Promise<void> {
  const module: ZohoModule = "Accounts";
  const ms = moduleSummary(ctx, module);
  const mapped = data.map(zohoAccountToHubSpotCompanyProps);
  const ids = mapped.map((m) => m.zohoId);
  const [held, tomb, links] = await Promise.all([
    ctx.store.heldZohoIds(ids),
    ctx.store.tombstonedZohoIds(module, ids),
    ctx.store.getLinks(module, ids),
  ]);
  const stored = await ctx.store.getHashes("companies", [...links.values()].map((l) => l.hubspot_id));

  const plans: Plan[] = [];
  const unlinked: { zohoId: string; props: HubSpotProps; hashes: Record<string, string> }[] = [];
  for (const m of mapped) {
    if (held.has(m.zohoId) || tomb.has(m.zohoId)) { ms.held++; continue; }
    const hashes = await hashFieldGroups(m.props, COMPANY_GROUPS);
    const link = links.get(m.zohoId);
    if (link) {
      if (sameHashes(stored.get(link.hubspot_id), hashes, COMPANY_PULL_GROUPS)) {
        ms.unchanged++;
        await ctx.store.clearRetry(module, m.zohoId);
        continue;
      }
      plans.push(basePlan(module, m.zohoId, "companies", "update", m.props, hashes, null, link.hubspot_id));
    } else {
      unlinked.push({ zohoId: m.zohoId, props: m.props, hashes });
    }
  }

  if (unlinked.length) {
    // Check-before-create by external id (§7.0-2 step 3): adopts records created by an
    // earlier run whose response was lost.
    const read = await guarded(ctx, unlinked.map((u) => ({ module, id: u.zohoId })), "precheck_read_failed", () =>
      ctx.hs.batchRead("companies", unlinked.map((u) => u.zohoId), COMPANY_READ_PROPS, "zoho_account_id"),
    );
    if (read) {
      const found = byProp(read.results, "zoho_account_id");
      for (const u of unlinked) {
        const hit = found.get(u.zohoId);
        plans.push(
          hit
            ? basePlan(module, u.zohoId, "companies", "update", u.props, u.hashes, null, hit.id)
            : basePlan(module, u.zohoId, "companies", "create", { ...u.props, zoho_account_id: u.zohoId }, u.hashes, null),
        );
      }
    }
  }

  const verified = await writeAndVerify(ctx, "companies", plans);
  await commitPlans(ctx, verified);
}

// ------------------------------------------------------- Leads / Contacts

async function processContacts(ctx: Ctx, module: ContactModule, data: ZohoRecord[]): Promise<void> {
  const ms = moduleSummary(ctx, module);
  const src = `pull:${module}`;
  const mapped = data.map((r) => ({ r, m: zohoLeadOrContactToHubSpotProps(r, module) }));
  const ids = mapped.map(({ m }) => m.zohoId);
  const [held, tomb, links] = await Promise.all([
    ctx.store.heldZohoIds(ids),
    ctx.store.tombstonedZohoIds(module, ids),
    ctx.store.getLinks(module, ids),
  ]);
  const stored = await ctx.store.getHashes("contacts", [...links.values()].map((l) => l.hubspot_id));

  const plans: Plan[] = [];
  const unlinked: { m: MappedContact; hashes: Record<string, string> }[] = [];
  const leadConversions: { m: MappedContact; link: LinkRow }[] = [];

  for (const { r, m } of mapped) {
    if (held.has(m.zohoId) || tomb.has(m.zohoId)) { ms.held++; continue; }
    for (const n of m.notes) note(ctx, `${module} ${m.zohoId}: ${n}`);
    if (module === "Contacts") ctx.fetchedContacts.set(m.zohoId, m);
    const link = links.get(m.zohoId);

    // §9.4 conversion seen from the Lead: the Lead itself names the new Contact
    // (Converted_Contact) -> the source is confirmed by Zoho data. Secondary path: under
    // the measured behaviour COQL never returns converted Leads, so sweepConversions()
    // is the authoritative detector.
    if (module === "Leads" && m.convertedContactId) {
      if (link) leadConversions.push({ m, link });
      else ms.skipped++; // never synced as a Lead; the Contacts pass handles the Contact
      continue;
    }
    if (module === "Leads" && r.Converted__s === true) {
      await hold(ctx, src, m.zohoId, link?.hubspot_id ?? null, "conflict:converted_without_contact_id");
      ms.held++;
      continue;
    }

    if (link) {
      // §9.1: email is set at creation only; a later change is a key change -> conflict.
      // A link without email_norm (moved by a conversion) adopts the current email.
      if (link.email_norm && m.emailNorm !== link.email_norm) {
        await hold(ctx, src, m.zohoId, link.hubspot_id, "conflict:email_changed", { from: link.email_norm, to: m.emailNorm ?? null });
        ms.held++;
        continue;
      }
      const hashes = await hashFieldGroups(contactHashInput(m), CONTACT_GROUPS);
      const prev = stored.get(link.hubspot_id);
      if (module === "Leads") await observeLeadStatus(ctx, m, link.hubspot_id, prev, hashes);
      if (link.email_norm && sameHashes(prev, hashes, CONTACT_PULL_GROUPS)) {
        ms.unchanged++;
        await ctx.store.clearRetry(module, m.zohoId);
        continue;
      }
      plans.push(contactPlan(m, "update", hashes, link.hubspot_id));
      continue;
    }

    if (!m.emailNorm) {
      // §7.2-2: no email -> not synced, recorded. Auto-resolved once an email appears.
      await hold(ctx, src, m.zohoId, null, "skip:no_email");
      ms.skipped++;
      continue;
    }
    await ctx.store.resolveQuarantine(m.zohoId, "skip:no_email");
    unlinked.push({ m, hashes: await hashFieldGroups(contactHashInput(m), CONTACT_GROUPS) });
  }

  // Lead-side conversions: re-key the same HubSpot contact to the new Contact id.
  if (leadConversions.length) {
    const targets = await ctx.store.getLinks("Contacts", leadConversions.map((c) => c.m.convertedContactId!));
    for (const { m, link } of leadConversions) {
      const cid = m.convertedContactId!;
      const t = targets.get(cid);
      if (t && t.hubspot_id !== link.hubspot_id) {
        // Converted into a Contact already linked to another HubSpot contact (TC-216
        // "既存 Contact への変換" with two HubSpot records) -> human decision.
        await hold(ctx, src, m.zohoId, link.hubspot_id, "conflict:conversion_target_linked_elsewhere", { contactId: cid, other: t.hubspot_id });
        ms.held++;
        continue;
      }
      plans.push({
        ...basePlan("Contacts", cid, "contacts", "convert", { zoho_record_id: cid, zoho_module: "Contacts" }, {}, null, link.hubspot_id),
        lifecycleTarget: lifecycleTargetForModule("Contacts"),
        oldLink: { module: "Leads", id: m.zohoId },
        retryKey: { module: "Leads", id: m.zohoId },
      });
    }
  }

  if (unlinked.length) await planUnlinkedContacts(ctx, module, unlinked, plans);

  const verified = await writeAndVerify(ctx, "contacts", plans);
  if (module === "Contacts") await syncAssociations(ctx, verified);
  await commitPlans(ctx, verified);
}

/**
 * Lead status ownership (§9.1): HubSpot owns it while zoho_module=Leads, so a Zoho-side
 * Lead_Status change on an already-linked Lead is NOT drift to repair and is NOT written
 * to HubSpot. It is recorded as observed-only (run summary note + counter) once per
 * change: the lead_status hash is an observation marker (raw Zoho value), stored here
 * right away. The push stores the hash of the value it wrote itself, so the bridge's
 * own HubSpot->Zoho write is not reported.
 */
async function observeLeadStatus(
  ctx: Ctx,
  m: MappedContact,
  hubspotId: string,
  prev: Record<string, string> | undefined,
  fresh: Record<string, string>,
): Promise<void> {
  if (prev?.lead_status === fresh.lead_status) return;
  if (prev?.lead_status !== undefined) {
    moduleSummary(ctx, "Leads").leadStatusObserved++;
    note(ctx, `Leads ${m.zohoId}: observed_only:lead_status_changed_in_zoho -> "${m.leadStatusRaw || "-None-"}" (HubSpot owns lead status while Leads; not synced, §9.1)`);
  }
  await ctx.store.commitHashes("contacts", hubspotId, { lead_status: fresh.lead_status! });
}

async function planUnlinkedContacts(
  ctx: Ctx,
  module: ContactModule,
  unlinked: { m: MappedContact; hashes: Record<string, string> }[],
  plans: Plan[],
): Promise<void> {
  const src = `pull:${module}`;
  const ms = moduleSummary(ctx, module);
  const idx = await getEmailIndex(ctx);
  let rest = unlinked;

  // (a) Contact-side conversion via the scoped Lead index (Lead.Converted_Contact = this id).
  //     Secondary path: COQL hides converted Leads (measured), so this rarely fires; the
  //     conversion sweep after the module pulls is authoritative.
  if (module === "Contacts") {
    const leadIds = rest.map((u) => idx.leadByConvertedContact.get(u.m.zohoId)).filter((x): x is string => !!x);
    const leadLinks = leadIds.length ? await ctx.store.getLinks("Leads", leadIds) : new Map<string, LinkRow>();
    const next: typeof rest = [];
    for (const u of rest) {
      const leadId = idx.leadByConvertedContact.get(u.m.zohoId);
      const ll = leadId ? leadLinks.get(leadId) : undefined;
      if (leadId && ll) plans.push(convertPlan(u.m, u.hashes, ll.hubspot_id, leadId));
      else next.push(u);
    }
    rest = next;
  }
  if (!rest.length) return;

  // (b) Check-before-create by external id (adopt records whose create response was lost).
  const keys = rest.map((u) => ({ module, id: u.m.zohoId }));
  const pre = await guarded(ctx, keys, "precheck_read_failed", () =>
    ctx.hs.batchRead("contacts", rest.map((u) => u.m.zohoId), CONTACT_READ_PROPS, "zoho_record_id"),
  );
  if (!pre) return;
  const byZohoId = byProp(pre.results, "zoho_record_id");
  const next: typeof rest = [];
  for (const u of rest) {
    const hit = byZohoId.get(u.m.zohoId);
    if (!hit) { next.push(u); continue; }
    // link_map is unique per HubSpot id: a hit still linked to another Zoho record cannot
    // be adopted here. A Contact whose HubSpot contact is still linked to a Lead is an
    // interrupted conversion (HubSpot re-keyed, link not moved) -> the sweep finishes it.
    const other = await ctx.store.getLinkByHubspot("contacts", hit.id);
    if (other && !(other.zoho_module === module && other.zoho_id === u.m.zohoId)) {
      if (module === "Contacts" && other.zoho_module === "Leads") {
        ctx.deferredConversions.set(u.m.zohoId, { hubspotId: hit.id, leadId: other.zoho_id });
        await ctx.store.enqueueRetry("Contacts", u.m.zohoId, "awaiting_conversion_sweep");
      } else {
        await hold(ctx, src, u.m.zohoId, hit.id, "conflict:hubspot_record_linked_to_other_zoho_record", { other: `${other.zoho_module}/${other.zoho_id}` });
        ms.held++;
      }
      continue;
    }
    plans.push(contactPlan(u.m, "update", u.hashes, hit.id));
  }
  rest = next;
  if (!rest.length) return;

  // (c) Duplicate email inside Zoho (scoped) -> none synced, conflict (§9.2, TC-206/TC-215).
  const candidates: typeof rest = [];
  for (const u of rest) {
    const others = (idx.byEmail.get(u.m.emailNorm!) ?? []).filter((e) => !(e.module === module && e.id === u.m.zohoId));
    if (others.length) {
      await hold(ctx, src, u.m.zohoId, null, "conflict:duplicate_email_in_zoho", { others });
      ms.held++;
    } else if (!idx.complete) {
      await ctx.store.enqueueRetry(module, u.m.zohoId, "email_index_incomplete");
      ms.failed++;
    } else {
      candidates.push(u);
    }
  }
  if (!candidates.length) return;

  // (d) Match existing HubSpot contacts by normalised email (§7.2-2 ①).
  const byEmail = await findContactsByEmail(ctx, module, candidates.map((u) => u.m));
  if (!byEmail) return;
  for (const u of candidates) {
    const hit = byEmail.get(u.m.emailNorm!);
    if (!hit) {
      plans.push(contactPlan(u.m, "create", u.hashes));
      continue;
    }
    const ext = (hit.properties.zoho_record_id ?? "").trim();
    if (ext === "") {
      plans.push(contactPlan(u.m, "link", u.hashes, hit.id));
      continue;
    }
    // Existing contact carries another Zoho id. Only a conversion whose source Lead
    // is confirmed from Zoho data may re-key it (§9.4); otherwise conflict (TC-204/215).
    // A converted Lead cannot be read back any more (COQL and GET /Leads/{id} answer 204,
    // measured), so the decision is deferred to the conversion sweep, which converts or
    // holds it. The retry entry makes the next run re-fetch it if this run stops first.
    if (module === "Contacts" && hit.properties.zoho_module === "Leads" && /^\d+$/.test(ext)) {
      ctx.deferredConversions.set(u.m.zohoId, { hubspotId: hit.id, leadId: ext });
      await ctx.store.enqueueRetry("Contacts", u.m.zohoId, "awaiting_conversion_sweep");
      continue;
    }
    await hold(ctx, src, u.m.zohoId, hit.id, "conflict:email_matches_contact_linked_to_other_zoho_record", { existing: ext });
    ms.held++;
  }
}

/** Batch read by email (idProperty=email, strongly consistent); Search only as fallback (§7.2-9). */
async function findContactsByEmail(ctx: Ctx, module: ContactModule, ms: MappedContact[]): Promise<Map<string, HubSpotObject> | null> {
  const emails = ms.map((m) => m.emailNorm!);
  const keys = ms.map((m) => ({ module: module as ZohoModule, id: m.zohoId }));
  try {
    const read = await ctx.hs.batchRead("contacts", emails, CONTACT_READ_PROPS, "email");
    return byEmailMap(read.results);
  } catch (e) {
    if (isFatal(e)) throw e;
    const idPropertyUnsupported = e instanceof HttpError && e.status === 400;
    if (!idPropertyUnsupported) {
      await queueAll(ctx, keys, `email_match_failed: ${errText(e)}`);
      return null;
    }
  }
  // Fallback: Search API (eventually consistent, P0-4) one email at a time.
  const out = new Map<string, HubSpotObject>();
  try {
    for (const email of emails) {
      const hits = await ctx.hs.searchByEmail(email, CONTACT_READ_PROPS);
      const exact = hits.filter((h) => normalizeEmail(h.properties.email) === email);
      if (exact[0]) out.set(email, exact[0]);
    }
    return out;
  } catch (e) {
    if (isFatal(e)) throw e;
    await queueAll(ctx, keys, `email_search_failed: ${errText(e)}`);
    return null;
  }
}

/**
 * Scoped e-mail index of live Leads/Contacts + Lead->Contact conversion map. Converted
 * Leads are invisible to COQL (measured), so they never count as live duplicates; the
 * Converted__s / Converted_Contact skip below is kept for safety only.
 */
async function getEmailIndex(ctx: Ctx): Promise<EmailIndex> {
  if (ctx.emailIndex) return ctx.emailIndex;
  const idx: EmailIndex = { byEmail: new Map(), leadByConvertedContact: new Map(), complete: true };
  for (const module of ["Leads", "Contacts"] as const) {
    const fields = module === "Leads" ? ["id", "Email", "Converted__s", "Converted_Contact"] : ["id", "Email"];
    let lastId = "0";
    let pages = 0;
    for (;;) {
      const q = `select ${fields.join(", ")} from ${module} where (${ctx.scope}) and id > '${assertZohoId(lastId)}' order by id asc limit 0, 2000`;
      const { data, more } = await ctx.zoho.coql(q);
      for (const r of data) {
        const id = String(r.id);
        if (module === "Leads") {
          const cc = r.Converted_Contact && typeof r.Converted_Contact === "object"
            ? String((r.Converted_Contact as Record<string, unknown>).id ?? "")
            : "";
          if (cc) idx.leadByConvertedContact.set(cc, id);
          if (cc || r.Converted__s === true) continue; // converted Leads are not live duplicates
        }
        const e = normalizeEmail(r.Email);
        if (e) idx.byEmail.set(e, [...(idx.byEmail.get(e) ?? []), { module, id }]);
      }
      if (!more || !data.length) break;
      if (++pages >= 3) { idx.complete = false; break; }
      lastId = String(data[data.length - 1]!.id);
    }
  }
  ctx.emailIndex = idx;
  return idx;
}

// --------------------------------------------------- write / verify / commit

async function writeAndVerify(ctx: Ctx, objectType: ObjectType, input: Plan[]): Promise<Plan[]> {
  if (!input.length) return [];
  const idProp = ID_PROPERTY[objectType];
  const readProps = objectType === "contacts" ? CONTACT_READ_PROPS : COMPANY_READ_PROPS;
  let plans = input;

  // 1) Pre-read existing records: existence, ownership of the external id, diff.
  const existing = plans.filter((p) => p.op !== "create");
  if (existing.length) {
    const read = await guarded(ctx, existing.map((p) => p.retryKey), "preread_failed", () =>
      ctx.hs.batchRead(objectType, existing.map((p) => p.hubspotId!), readProps),
    );
    const cur = new Map((read?.results ?? []).map((r) => [r.id, r]));
    const keep: Plan[] = [];
    for (const p of plans) {
      if (p.op === "create") { keep.push(p); continue; }
      if (!read) continue; // already queued by guarded()
      const c = cur.get(p.hubspotId!);
      if (!c) {
        // Missing / archived / merged on the HubSpot side: never re-create (§7.4, §9.5).
        await hold(ctx, `pull:${p.retryKey.module}`, p.retryKey.id, p.hubspotId ?? null, "quarantine:hubspot_record_missing_or_archived");
        moduleSummary(ctx, p.retryKey.module).held++;
        continue;
      }
      const ext = (c.properties[idProp] ?? "").trim();
      if (!externalIdOk(p, ext)) {
        await hold(ctx, `pull:${p.retryKey.module}`, p.retryKey.id, p.hubspotId ?? null, "conflict:hubspot_external_id_mismatch", { found: ext });
        moduleSummary(ctx, p.retryKey.module).held++;
        continue;
      }
      p.currentSyncStatus = c.properties.zoho_sync_status ?? null;
      const desired = { ...p.desired };
      if (p.lifecycleTarget) {
        const lc = advanceLifecycle(c.properties.lifecyclestage, p.lifecycleTarget);
        if (lc) desired.lifecyclestage = lc;
      }
      p.write = diffProps(desired, c.properties);
      keep.push(p);
    }
    plans = keep;
  }
  for (const p of plans) {
    if (p.op === "create") p.write = { ...p.desired, ...(p.lifecycleTarget ? { lifecyclestage: p.lifecycleTarget } : {}) };
  }

  // 2) Contact cap guard before creating (§7.2-8, TC-213).
  if (objectType === "contacts") plans = await applyContactCap(ctx, plans);

  // 3) Ledger + writes.
  for (const p of plans) {
    if (Object.keys(p.write).length) {
      p.opId = await ctx.store.ledgerStart(`${p.op}:${objectType}`, p.module, p.zohoId, p.hubspotId ?? null, null);
    }
  }
  const failed = new Set<Plan>();
  const creates = plans.filter((p) => p.op === "create");
  if (creates.length) {
    try {
      const res = await ctx.hs.batchUpsert(objectType, creates.map((p) => ({ id: p.zohoId, properties: p.write })), idProp);
      markBatchErrors(res.errors, creates, (p) => p.zohoId, failed);
    } catch (e) {
      if (isFatal(e)) throw e;
      if (isAmbiguous(e)) creates.forEach((p) => (p.ambiguous = true)); // resolved by the verify read below
      else creates.forEach((p) => failed.add(p));
      ctx.summary.notes.push(`${objectType} upsert error: ${errText(e)}`);
    }
  }
  const updates = plans.filter((p) => p.op !== "create" && Object.keys(p.write).length);
  if (updates.length) {
    try {
      const res = await ctx.hs.batchUpdate(objectType, updates.map((p) => ({ id: p.hubspotId!, properties: p.write })));
      markBatchErrors(res.errors, updates, (p) => p.hubspotId!, failed);
    } catch (e) {
      if (isFatal(e)) throw e;
      if (isAmbiguous(e)) updates.forEach((p) => (p.ambiguous = true));
      else updates.forEach((p) => failed.add(p));
      ctx.summary.notes.push(`${objectType} update error: ${errText(e)}`);
    }
  }

  // 4) Verify by read-back (§7.2-3). Creates are read by external id, which also
  //    yields the HubSpot id and settles ambiguous creates without re-creating.
  const verified: Plan[] = [];
  const toVerifyCreate = creates.filter((p) => !failed.has(p));
  const toVerifyUpdate = updates.filter((p) => !failed.has(p));
  const readCreate = toVerifyCreate.length
    ? await guarded(ctx, [], "", () => ctx.hs.batchRead(objectType, toVerifyCreate.map((p) => p.zohoId), readProps, idProp), true)
    : { results: [], errors: [] };
  const readUpdate = toVerifyUpdate.length
    ? await guarded(ctx, [], "", () => ctx.hs.batchRead(objectType, toVerifyUpdate.map((p) => p.hubspotId!), readProps), true)
    : { results: [], errors: [] };
  const createdById = byProp(readCreate?.results ?? [], idProp);
  const updatedById = new Map((readUpdate?.results ?? []).map((r) => [r.id, r]));

  for (const p of plans) {
    const wrote = Object.keys(p.write).length > 0;
    if (failed.has(p)) {
      await failPlan(ctx, p, "write_rejected");
      continue;
    }
    if (!wrote) { verified.push(p); continue; } // pre-read already equal: nothing to write
    const readOk = p.op === "create" ? readCreate !== null : readUpdate !== null;
    const r = p.op === "create" ? createdById.get(p.zohoId) : updatedById.get(p.hubspotId!);
    if (!readOk || !r) {
      await failPlan(ctx, p, readOk ? "verify_not_found" : "verify_read_failed", p.ambiguous || !readOk ? "unknown" : "failed");
      continue;
    }
    if (p.op === "create") p.hubspotId = r.id;
    const mismatch = verifyProps(p.write, r.properties);
    if (mismatch.length) {
      await failPlan(ctx, p, `verify_mismatch:${mismatch.join(",")}`);
      continue;
    }
    verified.push(p);
  }

  // 5) Management props after verify (contacts only; §4 #3/#4, §7.2-3).
  if (objectType === "contacts") {
    const stamp = nowIso();
    const needs = verified.filter((p) => p.op === "create" || Object.keys(p.write).length > 0 || p.currentSyncStatus !== "synced");
    if (needs.length) {
      try {
        const res = await ctx.hs.batchUpdate("contacts", needs.map((p) => ({
          id: p.hubspotId!, properties: { zoho_sync_status: "synced", zoho_last_synced_at: stamp },
        })));
        const bad = new Set<Plan>();
        markBatchErrors(res.errors, needs, (p) => p.hubspotId!, bad);
        for (const p of bad) {
          verified.splice(verified.indexOf(p), 1);
          await failPlan(ctx, p, "mgmt_props_rejected");
        }
      } catch (e) {
        if (isFatal(e)) throw e;
        for (const p of needs) {
          verified.splice(verified.indexOf(p), 1);
          await failPlan(ctx, p, `mgmt_props_failed: ${errText(e)}`, "unknown");
        }
      }
    }
    // Only records already linked to us (update/convert); never flag a contact we
    // failed to link or create.
    await markErrorStatus(ctx, plans.filter((p) => p.hubspotId && !verified.includes(p) && (p.op === "update" || p.op === "convert")));
  }
  return verified;
}

async function commitPlans(ctx: Ctx, verified: Plan[]): Promise<void> {
  for (const p of verified) {
    const link: LinkRow = {
      zoho_module: p.module, zoho_id: p.zohoId, hubspot_object_type: p.objectType, hubspot_id: p.hubspotId!,
      email_norm: p.emailNorm,
    };
    if (p.oldLink) await ctx.store.moveLink(p.oldLink, link, "lead_conversion");
    await ctx.store.commitVerified(link, p.hashes); // fenced: link + hashes
    if (p.opId) await ctx.store.ledgerFinish(p.opId, "done", "verified", p.hubspotId);
    if (p.keepRetryReason) await ctx.store.enqueueRetry(p.retryKey.module, p.retryKey.id, p.keepRetryReason);
    else await ctx.store.clearRetry(p.retryKey.module, p.retryKey.id);
    const ms = moduleSummary(ctx, p.retryKey.module);
    if (p.op === "create") ms.created++;
    else if (p.op === "link") ms.linked++;
    else if (p.op === "convert") ms.converted++;
    else if (Object.keys(p.write).length) ms.updated++;
    else ms.unchanged++;
  }
}

/** Contact -> company default association, only for associations the bridge owns (§5). */
async function syncAssociations(ctx: Ctx, verified: Plan[]): Promise<void> {
  const managed = verified.filter((p) => p.manageAssociation);
  if (!managed.length) return;
  const accountIds = managed.map((p) => p.zohoAccountId).filter((x): x is string => !!x);
  const companyLinks = accountIds.length ? await ctx.store.getLinks("Accounts", accountIds) : new Map<string, LinkRow>();

  const adds: { p: Plan; fromId: string; toId: string }[] = [];
  const removes: { p: Plan; fromId: string; toId: string }[] = [];
  for (const p of managed) {
    const target = p.zohoAccountId ? companyLinks.get(p.zohoAccountId)?.hubspot_id ?? null : null;
    if (p.zohoAccountId && !target) {
      // Unresolved reference (§5 G18, TC-220): keep the record queued and do not
      // commit the association hash, so it is retried after the company syncs.
      delete p.hashes.association;
      p.keepRetryReason = "unresolved_ref:account";
      continue;
    }
    const current = await ctx.store.getAssoc(p.hubspotId!);
    if (current === target) continue;
    if (current) removes.push({ p, fromId: p.hubspotId!, toId: current });
    if (target) adds.push({ p, fromId: p.hubspotId!, toId: target });
  }

  const failedPlans = new Set<Plan>();
  if (removes.length) {
    try {
      await ctx.hs.batchRemoveAssociations("contacts", "companies", removes);
      for (const r of removes) if (!adds.some((a) => a.p === r.p)) await ctx.store.setAssoc(r.fromId, null);
    } catch (e) {
      if (isFatal(e)) throw e;
      removes.forEach((r) => failedPlans.add(r.p));
    }
  }
  const toAdd = adds.filter((a) => !failedPlans.has(a.p));
  if (toAdd.length) {
    try {
      const res = await ctx.hs.batchAssociateDefault("contacts", "companies", toAdd);
      if (res.errors.length) toAdd.forEach((a) => failedPlans.add(a.p)); // conservative: retry all in batch
      else for (const a of toAdd) await ctx.store.setAssoc(a.fromId, a.toId);
    } catch (e) {
      if (isFatal(e)) throw e;
      toAdd.forEach((a) => failedPlans.add(a.p));
    }
  }
  for (const p of failedPlans) {
    delete p.hashes.association;
    p.keepRetryReason = "association_failed";
  }
}

// ------------------------------------------------------- conversion sweep

const SWEEP_PAGES_MAX = 5; // up to 1,000 converted Leads (newest first) per run
const SWEEP_RESERVE = 12; // requests kept back for the sweep's writes + deletion detection

/**
 * Lead -> Contact conversion (§9.4, TC-214), driven by GET /Leads?converted=true: the
 * only channel that still shows a converted Lead (measured 2026-11-12: COQL and
 * GET /Leads/{id} both hide it). Runs after the module pulls, before detectDeletions
 * (so a moved Lead link is never mistaken for a deletion), under runPull's global lock.
 *
 * For each converted Lead L naming a Contact C:
 *  - C must be known to the bridge: a Contacts link exists, or C was fetched by this
 *    run's Contacts pull. Otherwise (out of scope / not synced yet) skip silently; if C
 *    is in scope, a later Contacts pull fetches it and the sweep picks it up then.
 *  - C already linked and L no longer linked -> done (idempotent, no HubSpot call). C
 *    linked while L is still linked (necessarily to another HubSpot contact: link_map is
 *    unique per HubSpot id) -> conflict hold.
 *  - C unlinked: H = Leads link of L, else the contact the Contacts pull deferred, else a
 *    HubSpot read by zoho_record_id=L; none -> skip. Then the normal convert plan
 *    (pre-read, external id check, diff, op ledger, write, read-back verify, management
 *    props, association, link move + link_history 'lead_conversion').
 * Failures queue C (Contacts retry), so the next run re-fetches it and the sweep retries.
 * Ambiguous writes leave a 'convert:contacts' op (state unknown) that the next run
 * supersedes; C is re-fetched from the retry queue, the Contacts pull finds H (by
 * zoho_record_id=C if the write landed, else by email) still linked to L and defers it,
 * and the sweep re-runs the same convert plan: no duplicate, writes only what differs.
 */
async function sweepConversions(ctx: Ctx): Promise<void> {
  const ms = moduleSummary(ctx, "Contacts");
  let list: ConvertedLead[] = [];
  let complete = false;
  try {
    ({ rows: list, complete } = await ctx.zoho.listConvertedLeads({ maxPages: SWEEP_PAGES_MAX, reserve: SWEEP_RESERVE }));
    if (!complete) note(ctx, `conversion sweep: converted-lead list read partially (${list.length} row(s); page/budget cap)`);
  } catch (e) {
    if (isFatal(e)) throw e;
    note(ctx, `conversion sweep: converted-lead list failed: ${errText(e)}`);
  }
  for (const r of list) ctx.convertedLeadIds.add(r.id);

  const touched = new Set<string>(); // contact ids the sweep decided on (converted, held, queued)
  const pairs = list.filter((r): r is ConvertedLead & { convertedContactId: string } => !!r.convertedContactId);
  const cLinks = pairs.length ? await ctx.store.getLinks("Contacts", [...new Set(pairs.map((p) => p.convertedContactId))]) : new Map<string, LinkRow>();
  const relevant = pairs.filter((p) => cLinks.has(p.convertedContactId) || ctx.fetchedContacts.has(p.convertedContactId));

  if (relevant.length) {
    const lLinks = await ctx.store.getLinks("Leads", relevant.map((p) => p.id));
    const held = await ctx.store.heldZohoIds(relevant.map((p) => p.convertedContactId));
    const plans: Plan[] = [];
    const planned = new Map<string, string>(); // contact id -> HubSpot id planned in this sweep
    const lookup: { leadId: string; contactId: string }[] = [];
    const plan = async (leadId: string, cid: string, hubspotId: string): Promise<void> => {
      const m = ctx.fetchedContacts.get(cid)!;
      plans.push(convertPlan(m, await hashFieldGroups(contactHashInput(m), CONTACT_GROUPS), hubspotId, leadId));
      planned.set(cid, hubspotId);
      touched.add(cid);
    };
    const holdElsewhere = async (leadId: string, cid: string, hubspotId: string, other: string): Promise<void> => {
      // Converted into a Contact already tied to another HubSpot contact (TC-216 with two
      // HubSpot records) -> human decision.
      await hold(ctx, "pull:Contacts", cid, hubspotId, "conflict:conversion_target_linked_elsewhere", { leadId, contactId: cid, other });
      await ctx.store.clearRetry("Contacts", cid);
      ms.held++;
      touched.add(cid);
    };

    for (const { id: leadId, convertedContactId: cid } of relevant) {
      const tC = cLinks.get(cid);
      const lL = lLinks.get(leadId);
      if (tC) {
        // Already converted (link moved), or the Lead was never linked: nothing to do.
        // Both links present means two HubSpot contacts (link_map is unique per HubSpot id).
        if (lL && !held.has(cid)) await holdElsewhere(leadId, cid, lL.hubspot_id, tC.hubspot_id);
        continue;
      }
      if (held.has(cid)) {
        await ctx.store.clearRetry("Contacts", cid); // waits for the hold's manual release
        touched.add(cid);
        note(ctx, `conversion: lead ${leadId} -> contact ${cid} waits: the contact is held in quarantine`);
        continue;
      }
      const prev = planned.get(cid);
      if (prev !== undefined) {
        // Several converted Leads name the same Contact: the first one re-keys it.
        if (lL && lL.hubspot_id !== prev) await holdElsewhere(leadId, cid, lL.hubspot_id, prev);
        continue;
      }
      if (lL) { await plan(leadId, cid, lL.hubspot_id); continue; }
      const d = ctx.deferredConversions.get(cid);
      if (d && d.leadId === leadId) { await plan(leadId, cid, d.hubspotId); continue; }
      lookup.push({ leadId, contactId: cid });
    }

    // No link for the Lead: find the HubSpot contact still keyed to it (idProperty read).
    for (let i = 0; i < lookup.length; i += 100) {
      const batch = lookup.slice(i, i + 100);
      const read = await guarded(ctx, batch.map((l) => ({ module: "Contacts" as ZohoModule, id: l.contactId })), "conversion_lookup_failed", () =>
        ctx.hs.batchRead("contacts", batch.map((l) => l.leadId), CONTACT_READ_PROPS, "zoho_record_id"),
      );
      if (!read) { batch.forEach((l) => touched.add(l.contactId)); continue; } // queued for retry
      const byLead = byProp(read.results, "zoho_record_id");
      for (const l of batch) {
        const hit = byLead.get(l.leadId);
        if (hit && !planned.has(l.contactId)) await plan(l.leadId, l.contactId, hit.id);
      }
    }

    const verified = await writeAndVerify(ctx, "contacts", plans);
    await syncAssociations(ctx, verified);
    await commitPlans(ctx, verified); // link move + history, Contacts.converted++
    for (const p of verified) {
      await ctx.store.clearRetry("Leads", p.oldLink!.id);
      await ctx.store.resolveQuarantine(p.zohoId, "skip:no_email");
      note(ctx, `conversion: lead ${p.oldLink!.id} -> contact ${p.zohoId}`);
    }
  }

  // Contacts the pull deferred and the sweep did not settle: no conversion confirms the
  // match -> the original conflict hold (TC-204/215). With an incomplete list the
  // conversion may simply not have been read, so they stay queued for the next run.
  for (const [cid, d] of ctx.deferredConversions) {
    if (touched.has(cid)) continue;
    if (complete) {
      await hold(ctx, "pull:Contacts", cid, d.hubspotId, "conflict:email_matches_contact_linked_to_other_zoho_record", { existing: d.leadId });
      await ctx.store.clearRetry("Contacts", cid);
      ms.held++;
    } else {
      note(ctx, `Contacts ${cid}: conversion not confirmed (converted-lead list incomplete); retried next run`);
      ms.failed++;
    }
  }
}

// ------------------------------------------------------------- deletions

/**
 * Zoho deletions (§9.3 G6): IDs in the Zoho deleted list that are linked and not
 * live any more -> tombstone; HubSpot contact kept and flagged zoho_deleted.
 * Companies: tombstone only (deletion propagation for Companies is out of v1, §9.5).
 */
async function detectDeletions(ctx: Ctx): Promise<void> {
  for (const module of MODULE_ORDER) {
    const links = await ctx.store.listLinks(module);
    if (!links.length) continue;
    const linked = new Map(links.map((l) => [l.zoho_id, l]));
    const job = `deleted:${module}`;
    const cursor = await ctx.store.getCursor(job);
    const since = cursor ? Date.parse(cursor.modifiedTime) - OVERLAP_SECONDS * 1000 : 0;
    let newest: string | null = null;
    let candidates: LinkRow[] = [];
    for (let page = 1; page <= DELETED_PAGES_MAX; page++) {
      const { data, more } = await ctx.zoho.listDeleted(module, page);
      let reachedOld = false;
      for (const d of data) {
        const t = d.deleted_time ? Date.parse(d.deleted_time) : NaN;
        if (d.deleted_time && (!newest || t > Date.parse(newest))) newest = d.deleted_time;
        if (!Number.isNaN(t) && t < since) { reachedOld = true; continue; }
        const l = linked.get(String(d.id));
        if (l) candidates.push(l);
      }
      if (!more || reachedOld) break;
    }
    // A converted Lead also answers 204 to GET-by-id (measured): never take it for a deletion.
    const conv = module === "Leads" ? candidates.filter((c) => ctx.convertedLeadIds.has(c.zoho_id)) : [];
    for (const c of conv) note(ctx, `Leads ${c.zoho_id}: in the deleted list but converted; not tombstoned`);
    candidates = candidates.filter((c) => !conv.includes(c));
    const tomb = await ctx.store.tombstonedZohoIds(module, candidates.map((c) => c.zoho_id));
    const confirmed: LinkRow[] = [];
    for (const c of candidates.filter((c) => !tomb.has(c.zoho_id)).slice(0, DELETED_CONFIRM_MAX)) {
      // Individual read must also say "not live" (§7.4) before acting.
      if ((await ctx.zoho.getRecord(module, c.zoho_id)) === null) {
        await ctx.store.addTombstone("zoho", module, c.zoho_id, `deleted in Zoho; hubspot ${c.hubspot_object_type}/${c.hubspot_id} kept`);
        confirmed.push(c);
      }
    }
    const contacts = confirmed.filter((c) => c.hubspot_object_type === "contacts");
    if (contacts.length) {
      const opIds = await Promise.all(contacts.map((c) => ctx.store.ledgerStart("mark_deleted:contacts", module, c.zoho_id, c.hubspot_id, null)));
      try {
        const res = await ctx.hs.batchUpdate("contacts", contacts.map((c) => ({ id: c.hubspot_id, properties: { zoho_sync_status: "zoho_deleted" } })));
        const bad = new Set(res.errors.flatMap(errorIds));
        for (const [i, c] of contacts.entries()) {
          await ctx.store.ledgerFinish(opIds[i]!, bad.has(c.hubspot_id) ? "failed" : "done");
          if (!bad.has(c.hubspot_id)) moduleSummary(ctx, module).deletedMarked++;
        }
      } catch (e) {
        if (isFatal(e)) throw e;
        for (const id of opIds) await ctx.store.ledgerFinish(id, isAmbiguous(e) ? "unknown" : "failed", errText(e));
      }
    }
    if (newest && (!cursor || Date.parse(newest) > Date.parse(cursor.modifiedTime))) {
      await ctx.store.setCursor(job, { modifiedTime: newest, id: "0" });
    }
  }
}

// --------------------------------------------------------------- helpers

function basePlan(
  module: ZohoModule, zohoId: string, objectType: ObjectType, op: Op, desired: HubSpotProps,
  hashes: Record<string, string>, emailNorm: string | null, hubspotId?: string,
): Plan {
  return {
    module, zohoId, objectType, op, desired, hashes, emailNorm, write: {},
    retryKey: { module, id: zohoId }, ...(hubspotId ? { hubspotId } : {}),
  };
}

function contactPlan(m: MappedContact, op: Op, hashes: Record<string, string>, hubspotId?: string): Plan {
  // update: Zoho-owned business props only (§9.1). link: + external id + module.
  // create: + create-only props (email, lead status) + external id + module.
  const desired: HubSpotProps =
    op === "create"
      ? { ...m.always, ...m.createOnly, zoho_record_id: m.zohoId, zoho_module: m.module }
      : op === "link"
        ? { ...m.always, zoho_record_id: m.zohoId, zoho_module: m.module }
        : { ...m.always, zoho_module: m.module };
  return {
    ...basePlan(m.module, m.zohoId, "contacts", op, desired, hashes, m.emailNorm ?? null, hubspotId),
    lifecycleTarget: m.lifecycleTarget,
    manageAssociation: m.module === "Contacts",
    ...(m.zohoAccountId ? { zohoAccountId: m.zohoAccountId } : {}),
  };
}

/** Contact-side conversion: same HubSpot contact re-keyed from Lead to Contact (§9.4). */
function convertPlan(m: MappedContact, hashes: Record<string, string>, hubspotId: string, leadId: string): Plan {
  return {
    ...basePlan("Contacts", m.zohoId, "contacts", "convert",
      { ...m.always, zoho_record_id: m.zohoId, zoho_module: "Contacts" }, hashes, m.emailNorm ?? null, hubspotId),
    lifecycleTarget: m.lifecycleTarget,
    oldLink: { module: "Leads", id: leadId },
    manageAssociation: true,
    ...(m.zohoAccountId ? { zohoAccountId: m.zohoAccountId } : {}),
  };
}

function externalIdOk(p: Plan, ext: string): boolean {
  switch (p.op) {
    case "update": return ext === p.zohoId;
    case "link": return ext === "";
    case "convert": return ext === p.zohoId || ext === p.oldLink?.id;
    default: return true;
  }
}

async function applyContactCap(ctx: Ctx, plans: Plan[]): Promise<Plan[]> {
  const creates = plans.filter((p) => p.op === "create");
  if (!creates.length) return plans;
  const count = await ctx.hs.countObjects("contacts");
  const room = Math.max(0, ctx.contactStopAt - count);
  if (room >= creates.length) return plans;
  const blocked = new Set(creates.slice(room));
  ctx.summary.escalations.push(
    `ESCALATE: contact cap guard (§7.2-8): ${count} contacts, stop at ${ctx.contactStopAt}; ${blocked.size} create(s) deferred`,
  );
  for (const p of blocked) await ctx.store.enqueueRetry(p.retryKey.module, p.retryKey.id, "contact_cap_reached");
  return plans.filter((p) => !blocked.has(p));
}

async function failPlan(ctx: Ctx, p: Plan, reason: string, state: "failed" | "unknown" = "failed"): Promise<void> {
  if (p.opId) await ctx.store.ledgerFinish(p.opId, state, reason);
  await ctx.store.enqueueRetry(p.retryKey.module, p.retryKey.id, reason);
  moduleSummary(ctx, p.retryKey.module).failed++;
}

/** Best effort: flag contacts whose sync failed as zoho_sync_status=error. */
async function markErrorStatus(ctx: Ctx, plans: Plan[]): Promise<void> {
  if (!plans.length) return;
  try {
    await ctx.hs.batchUpdate("contacts", plans.map((p) => ({ id: p.hubspotId!, properties: { zoho_sync_status: "error" } })));
  } catch (e) {
    if (isFatal(e)) throw e;
  }
}

function markBatchErrors(errors: BatchError[], plans: Plan[], key: (p: Plan) => string, failed: Set<Plan>): void {
  if (!errors.length) return;
  // Errors that cannot be attributed to an input are left to the verify read,
  // which decides per record.
  const ids = new Set(errors.flatMap(errorIds));
  for (const p of plans) if (ids.has(key(p))) failed.add(p);
}

/**
 * Runs a HubSpot call; on a non-fatal failure queues the given records and returns null.
 * With `soft`, nothing is queued (the caller decides per record).
 */
async function guarded<T>(
  ctx: Ctx,
  keys: { module: ZohoModule; id: string }[],
  reason: string,
  call: () => Promise<T>,
  soft = false,
): Promise<T | null> {
  try {
    return await call();
  } catch (e) {
    if (isFatal(e)) throw e;
    ctx.summary.notes.push(`${reason || "call"}: ${errText(e)}`);
    if (!soft) await queueAll(ctx, keys, `${reason}: ${errText(e)}`);
    return null;
  }
}

async function queueAll(ctx: Ctx, keys: { module: ZohoModule; id: string }[], reason: string): Promise<void> {
  for (const k of keys) {
    await ctx.store.enqueueRetry(k.module, k.id, reason);
    moduleSummary(ctx, k.module).failed++;
  }
}

async function hold(ctx: Ctx, source: string, zohoId: string, hubspotId: string | null, reason: string, payload?: unknown): Promise<void> {
  await ctx.store.addQuarantine(source, zohoId, hubspotId, reason, payload);
}

function sameHashes(stored: Record<string, string> | undefined, fresh: Record<string, string>, groups: readonly string[]): boolean {
  return !!stored && groups.every((g) => stored[g] !== undefined && stored[g] === fresh[g]);
}

function byProp(results: HubSpotObject[], prop: string): Map<string, HubSpotObject> {
  return new Map(results.map((r) => [(r.properties[prop] ?? "").trim(), r]));
}

function byEmailMap(results: HubSpotObject[]): Map<string, HubSpotObject> {
  const out = new Map<string, HubSpotObject>();
  for (const r of results) {
    const e = normalizeEmail(r.properties.email);
    if (e) out.set(e, r);
  }
  return out;
}

function isAmbiguous(e: unknown): boolean {
  // Network errors (fetch TypeError) and 5xx/408 leave the write outcome unknown.
  return (e instanceof HttpError && e.ambiguous) || e instanceof TypeError;
}

function errText(e: unknown): string {
  return e instanceof Error ? e.message.slice(0, 300) : String(e).slice(0, 300);
}

function note(ctx: Ctx, s: string): void {
  if (ctx.summary.notes.length < 200 && !ctx.summary.notes.includes(s)) ctx.summary.notes.push(s);
}

function moduleSummary(ctx: Ctx, module: ZohoModule): ModuleSummary {
  return (ctx.summary.modules[module] ??= {
    fetched: 0, retried: 0, created: 0, linked: 0, updated: 0, converted: 0, unchanged: 0, skipped: 0, held: 0, failed: 0, deletedMarked: 0,
    leadStatusObserved: 0,
  });
}

function intOr(v: string | undefined, d: number): number {
  const n = v ? Number.parseInt(v, 10) : NaN;
  return Number.isFinite(n) && n > 0 ? n : d;
}
