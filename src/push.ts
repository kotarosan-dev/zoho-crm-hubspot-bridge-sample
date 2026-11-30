/**
 * HubSpot -> Zoho (spec §7.3, §7.0-2, §8(b)①, §9.1).
 *
 * A) Lead creation for an UNLINKED HubSpot contact (a form-created contact becomes a Zoho Lead).
 *   Order (§7.0-2):
 *     ② tombstone / quarantine check (nothing recorded when blocked)
 *     ① op_ledger intent ('started'; or 'held' when Zoho writes are disabled — then STOP,
 *        no Zoho call at all, not even the search)
 *     ③ search Zoho: link_map by email, then COQL Leads + Contacts by Email
 *        (and by the HubSpot-ID field when ZOHO_HUBSPOT_ID_FIELD is set)
 *          1 match  -> LINK instead of creating (decision recorded in op_ledger). No name
 *                      is needed to link. A link to a Zoho LEAD also seeds Lead_Status
 *                      once from hs_lead_status (seedLeadStatusAtLink, §9.1); a link to
 *                      a Zoho Contact does not (ownership has ended).
 *          2+ match -> conflict hold (§9.2), nothing written
 *     required fields (§7.3-7 G8), checked only now that a CREATE is needed: Last_Name
 *        missing -> NOT created, no placeholder: quarantine 'missing_last_name' + op
 *        'held' + HubSpot zoho_sync_status=error. No Zoho write. The hold is resolved
 *        when the contact has a last name again (next event for it, or the §7.4
 *        re-evaluation once implemented).
 *     ④ none -> create the Lead (zoho.createRecord, trigger: []). Lead_Status is seeded
 *        from hs_lead_status via the HS->Zoho canonical table when it maps (§9.1:
 *        HubSpot owns lead status while the record is a Lead).
 *     ⑤ outcome unknown (5xx / network) -> op 'unknown'; settled ONLY by reading
 *        (settleOpenOp / resolveUnknown), never by blind re-create
 *   Verify (§7.3-8): after an acknowledged create the Lead is read back by id (Email,
 *   seeded Lead_Status). Mismatch / not readable -> op 'unknown' with the Zoho id
 *   recorded; the settle step reads by that id and links — it never creates again.
 *   On success: link_map (module Leads) -> op 'done' -> HubSpot management props
 *   zoho_record_id / zoho_module / zoho_sync_status=synced (+ zoho_last_synced_at), which
 *   are confirmed by ONE batch read per run (flushHsVerify); a mismatch marks the op
 *   'unknown' so the resolve pass settles it (again by id, no re-create).
 *
 * B) Lead_Status propagation for a contact LINKED to a Zoho Lead (pushLeadStatus):
 *   hs_lead_status -> Lead_Status (canonical table), only while link_map says
 *   zoho_module=Leads and the Zoho Lead is not converted (ownership ends at
 *   conversion). Unmapped values (OPEN, OPEN_DEAL, unknown) are recorded, not written.
 *   Idempotent via op_ledger kind 'push:lead_status' (payload = target value) and a
 *   read-before-write; held when Zoho writes are disabled; verified by read-back.
 */
import { assertZohoId, scopedWhere } from "./cursor.js";
import { HttpError, isFatal } from "./errors.js";
import type { HubSpotClient, HubSpotObject } from "./hubspot.js";
import { leadStatusGroupHash, mapHsLeadStatusToZoho, normalizeEmail, zohoLeadStatusRaw, type ZohoRecord } from "./mapping.js";
import { nowIso, type LinkRow, type OpenOp, type Store } from "./store.js";
import { ZohoRecordError, coqlString, type ZohoClient } from "./zoho.js";

/** op_ledger kind for HubSpot -> Zoho Lead creation. */
export const PUSH_KIND = "push:create:Leads";
/** op_ledger kind for hs_lead_status -> Lead_Status propagation. */
export const LEAD_STATUS_KIND = "push:lead_status";

/** HubSpot contact properties the push reads. */
export const CONTACT_PUSH_PROPS = [
  "email", "firstname", "lastname", "phone", "company", "hs_lead_status",
  "zoho_record_id", "zoho_module", "zoho_sync_status",
];

/** Required Zoho Leads fields (P0-8: Last_Name is the only one). Checked before creating (§7.3-7). */
export const LEAD_REQUIRED_FIELDS = ["Last_Name"] as const;
/** Quarantine reason for a missing required field (Last_Name). */
export const MISSING_LAST_NAME = "missing_last_name";

/** An unknown create younger than this is not declared "not created" (search lag, §7.3-6 / P0-8). */
export const DEFAULT_UNKNOWN_SETTLE_MS = 60_000;

const SEARCH_MODULES = ["Leads", "Contacts"] as const;
type SearchModule = (typeof SEARCH_MODULES)[number];

/** HubSpot link-prop write awaiting the run's batch read-back (§7.3-8). */
export interface PendingHsVerify {
  hsId: string;
  module: SearchModule;
  zohoId: string;
  opId?: string;
}

export interface PushCtx {
  store: Store;
  hs: HubSpotClient;
  zoho: ZohoClient;
  writesEnabled: boolean;
  /** ZOHO_SCOPE_FILTER: an email match outside the fixture scope is never linked. */
  scope: string;
  hubspotIdField?: string | undefined;
  unknownSettleMs: number;
  /** Filled by markLinkedOutcome, drained by flushHsVerify (one batch read per run). */
  pendingHsVerify: PendingHsVerify[];
}

export type PushResult =
  | "created" | "linked" | "already_linked" | "held" | "skipped" | "conflict" | "failed" | "unknown"
  | "updated" | "unchanged";

export interface PushOutcome {
  result: PushResult;
  detail: string;
  zohoModule?: SearchModule;
  zohoId?: string;
  opId?: string;
  /** The Zoho side is settled but HubSpot still needs a write: process the event again. */
  retry?: boolean;
  /** HubSpot link props were written; final only after flushHsVerify confirms them. */
  verifyPending?: boolean;
}

interface ZohoMatch {
  module: SearchModule;
  id: string;
}

// ------------------------------------------------------------------ entry

export async function pushContact(ctx: PushCtx, contact: HubSpotObject): Promise<PushOutcome> {
  const hsId = contact.id;
  const p = contact.properties;

  // ② blocked records: nothing is recorded, nothing is called.
  if (await ctx.store.isTombstoned("hubspot", "contacts", hsId)) return { result: "skipped", detail: "tombstoned" };

  const link = await ctx.store.getLinkByHubspot("contacts", hsId);
  // A missing-last-name hold ends when its cause is gone (name filled, or linked meanwhile).
  if (link || (p.lastname ?? "").trim()) await ctx.store.resolveQuarantineByHubspot(hsId, MISSING_LAST_NAME);
  if (await ctx.store.isHubspotHeld(hsId)) return { result: "skipped", detail: "on_hold:quarantine" };

  // Already linked in the bridge's own map (e.g. the HubSpot write failed last time): repair HubSpot only.
  if (link) {
    const module = link.zoho_module as SearchModule;
    return markLinkedOutcome(ctx, hsId, { module, id: link.zoho_id }, "already_linked", "link_map hit; HubSpot props repaired");
  }

  const emailNorm = normalizeEmail(p.email);
  if (!emailNorm) return { result: "skipped", detail: "no_email (§7.2-2: not synced, recorded only)" };

  const prior = await ctx.store.latestOpForHubspot(PUSH_KIND, hsId);

  if (ctx.writesEnabled && prior && (prior.state === "started" || prior.state === "unknown")) {
    // ⑤ a previous create may have happened: settle by reading before anything else.
    const settled = await settleOpenOp(ctx, prior);
    if (settled.result !== "failed" || settled.detail !== "resolved_by_read: not created") return settled;
  }

  // Required fields (§7.3-7) are checked only once a CREATE is actually needed, i.e.
  // after the search in createOrLink: a nameless contact can still link to an existing
  // Zoho record (linking needs no name).
  const { fields, notes, missing } = buildLeadFields(contact, emailNorm, ctx.hubspotIdField);

  // ① with writes disabled: record the intent once (coalesced) and stop. No Zoho call
  // (not even the search), so a missing name is not judged yet: the held intent is
  // replayed once writes are enabled, and the search-then-name check runs then.
  if (!ctx.writesEnabled) {
    if (prior?.state === "held") {
      await ctx.store.ledgerTouch(prior.op_id, "held: Zoho writes disabled (coalesced)");
      return { result: "held", detail: "intent already held", opId: prior.op_id };
    }
    const opId = await ctx.store.ledgerStart(PUSH_KIND, "Leads", null, hsId, null, {
      state: "held", emailNorm, detail: "held: Zoho writes disabled (ZOHO_WRITES_ENABLED != 1)",
    });
    return { result: "held", detail: "intent recorded; Zoho writes disabled", opId };
  }

  if (prior?.state === "held") await ctx.store.ledgerCloseHeld(prior.op_id, "released: writes enabled, replayed");

  // ① intent
  const opId = await ctx.store.ledgerStart(PUSH_KIND, "Leads", null, hsId, null, { emailNorm });
  try {
    return await createOrLink(ctx, contact, emailNorm, opId, fields, notes, missing);
  } catch (e) {
    // Anything thrown before Zoho answered (429, auth, budget, D1) leaves no Zoho write.
    // createOrLink marks ambiguous / post-create failures itself; here only definite ones remain.
    // Only an op still 'started' is closed here; a settled outcome (done / unknown /
    // held conflict) recorded before a later error is kept as is.
    await ctx.store.ledgerFailIfStarted(opId, `error before Zoho write: ${errText(e)}`).catch(() => undefined);
    throw e;
  }
}

async function createOrLink(
  ctx: PushCtx,
  contact: HubSpotObject,
  emailNorm: string,
  opId: string,
  fields: Record<string, string>,
  notes: string[],
  missing: string[],
): Promise<PushOutcome> {
  const hsId = contact.id;
  // ③ search: the bridge's own map first, then Zoho.
  const mapped = (await ctx.store.linksByEmail(emailNorm)).filter((l) => l.hubspot_object_type === "contacts");
  if (mapped.some((l) => l.hubspot_id !== hsId)) {
    return conflict(ctx, opId, hsId, null, "conflict:email_linked_to_other_hubspot_contact");
  }
  const matches = await findZohoMatches(ctx, emailNorm, hsId);
  if (matches.length > 1) {
    return conflict(ctx, opId, hsId, null, "conflict:multiple_zoho_records_same_email", matches);
  }
  if (matches.length === 1) {
    const m = matches[0]!;
    const other = (await ctx.store.getLinks(m.module, [m.id])).get(m.id);
    if (other && other.hubspot_id !== hsId) {
      return conflict(ctx, opId, hsId, m.id, "conflict:zoho_record_linked_to_other_hubspot_contact");
    }
    if (!(await inScope(ctx, m))) {
      // Shared org: never bind a HubSpot contact to another prototype's record.
      return conflict(ctx, opId, hsId, m.id, "conflict:email_matches_out_of_scope_zoho_record");
    }
    const link: LinkRow = { zoho_module: m.module, zoho_id: m.id, hubspot_object_type: "contacts", hubspot_id: hsId, email_norm: emailNorm };
    await ctx.store.upsertLink(link);
    const linkDetail = `linked_existing:${m.module} (check-before-create found it; no create)`;
    await ctx.store.ledgerFinish(opId, "done", linkDetail, hsId, m);
    const out = await markLinkedOutcome(ctx, hsId, m, "linked", `linked to existing Zoho ${m.module}`, opId);
    if (m.module !== "Leads") return out; // Contacts: lead-status ownership has ended (§9.1)
    const seed = await seedLeadStatusAtLink(ctx, contact, link);
    await ctx.store.ledgerTouch(opId, `${linkDetail}; ${seed}`.slice(0, 500));
    return { ...out, detail: `${out.detail}; ${seed}` };
  }

  // Required fields (§7.3-7): a CREATE is needed now. Never create with a placeholder.
  if (missing.length) return holdMissingRequired(ctx, opId, hsId, missing);

  // ④ create
  let zohoId: string;
  try {
    zohoId = await ctx.zoho.createRecord("Leads", fields);
  } catch (e) {
    if (e instanceof ZohoRecordError) {
      if (e.code === "DUPLICATE_DATA") {
        return conflict(ctx, opId, hsId, e.duplicateId ?? null, "conflict:zoho_duplicate_data");
      }
      await ctx.store.ledgerFinish(opId, "failed", `zoho_rejected:${e.code}: ${e.detailText}`);
      return { result: "failed", detail: `zoho_rejected:${e.code}`, opId };
    }
    if (isAmbiguous(e)) {
      await ctx.store.ledgerFinish(opId, "unknown", `create outcome unknown: ${errText(e)}`);
      return { result: "unknown", detail: "create outcome unknown; settle by search before any retry", opId };
    }
    if (isFatal(e)) throw e; // not sent / not applied (429, auth, budget) -> caller stops the run
    await ctx.store.ledgerFinish(opId, "failed", `create failed: ${errText(e)}`);
    return { result: "failed", detail: `create failed: ${errText(e)}`, opId };
  }

  const m: ZohoMatch = { module: "Leads", id: zohoId };

  // §7.3-8 verify: read the created Lead back by id. From here on the create is a fact,
  // so every failure path records the Zoho id and 'unknown' (settled by id, never re-created).
  let rec: ZohoRecord | null;
  try {
    rec = await ctx.zoho.getRecord("Leads", zohoId);
  } catch (e) {
    await ctx.store.ledgerFinish(opId, "unknown", `created ${zohoId}; verify read failed: ${errText(e)}`, hsId, m);
    if (isFatal(e)) throw e;
    return { result: "unknown", detail: "created; verify read failed; settle by id (no re-create)", opId, zohoId };
  }
  const mismatch = verifyLeadReadBack(rec, fields);
  if (mismatch.length) {
    await ctx.store.ledgerFinish(opId, "unknown", `created ${zohoId}; verify_mismatch:${mismatch.join(",")} (§7.3-8) — settle by id, never re-create`, hsId, m);
    return { result: "unknown", detail: `created; verify_mismatch:${mismatch.join(",")}`, opId, zohoId };
  }

  await ctx.store.upsertLink({ zoho_module: "Leads", zoho_id: zohoId, hubspot_object_type: "contacts", hubspot_id: hsId, email_norm: emailNorm });
  await ctx.store.ledgerFinish(opId, "done", ["created", "verified", ...notes].join("; "), hsId, m);
  // Lead_Status as Zoho holds it now: the pull will not report it as a Zoho-side change.
  await ctx.store.commitHashes("contacts", hsId, { lead_status: await leadStatusGroupHash(rec!.Lead_Status) });
  return markLinkedOutcome(ctx, hsId, m, "created", ["created Zoho Lead", ...notes].join("; "), opId);
}

/** Field names that differ between what was sent on create and the read-back. */
export function verifyLeadReadBack(rec: ZohoRecord | null, sent: Readonly<Record<string, string>>): string[] {
  if (!rec) return ["not_readable"];
  const out: string[] = [];
  if (normalizeEmail(rec.Email) !== normalizeEmail(sent.Email)) out.push("Email");
  if (sent.Lead_Status !== undefined && zohoLeadStatusRaw(rec.Lead_Status) !== sent.Lead_Status) out.push("Lead_Status");
  return out;
}

/**
 * The search found nothing to link, so a CREATE would be needed, but a required field
 * is missing (§7.3-7): the started op becomes 'held' (no Zoho write happened), the
 * contact is quarantined and HubSpot zoho_sync_status=error.
 */
async function holdMissingRequired(
  ctx: PushCtx,
  opId: string,
  hsId: string,
  missing: string[],
): Promise<PushOutcome> {
  const reason = missing.includes("Last_Name") ? MISSING_LAST_NAME : `missing_${missing[0]!.toLowerCase()}`;
  await ctx.store.addQuarantine("push:contacts", null, hsId, reason, { missing });
  // Detail prefix 'held: missing_' keeps it out of the writes-enabled replay (store.heldOps).
  await ctx.store.ledgerHoldIfStarted(opId,
    `held: ${reason} (§7.3-7: no Zoho match to link; not created, no placeholder; waits for ${missing.join(",")} to be filled)`);
  try {
    // §7.3-7 "error": lets the §7.4 re-evaluation find it. Best effort; the D1 hold is the record.
    await ctx.hs.batchUpdate("contacts", [{ id: hsId, properties: { zoho_sync_status: "error" } }]);
  } catch (e) {
    if (isFatal(e)) throw e;
  }
  return { result: "held", detail: reason, opId };
}

// ---------------------------------------------------------------- settle

/**
 * Settles a 'push:*' op left 'started' / 'unknown' by READING (§7.0-2 step 5).
 *  - lead-status ops: read the Lead; applied -> done, otherwise failed (the next event
 *    re-evaluates; an update is idempotent).
 *  - create ops with a recorded Zoho id (the create was acknowledged; verify or the
 *    HubSpot link write was not confirmed): read by id -> link. Not readable -> quarantine.
 *    Never created again.
 *  - create ops without an id: search Zoho. Exactly one in-scope record -> link, op done.
 *    Several -> conflict. None -> op 'failed' with "resolved_by_read: not created" (the
 *    caller may then create; that is a checked decision, not a blind retry) — unless the
 *    op is younger than the settle window, in which case it stays unknown (search may lag).
 */
export async function settleOpenOp(ctx: PushCtx, op: OpenOp, nowMs = Date.now()): Promise<PushOutcome> {
  if (op.kind === LEAD_STATUS_KIND) return settleLeadStatusOp(ctx, op);
  const hsId = op.hubspot_id ?? "";
  const emailNorm = op.email_norm ?? "";

  if (op.zoho_id && hsId) {
    const module = (op.zoho_module === "Contacts" ? "Contacts" : "Leads") as SearchModule;
    const rec = await ctx.zoho.getRecord(module, op.zoho_id);
    if (!rec) return conflict(ctx, op.op_id, hsId, op.zoho_id, "quarantine:acknowledged_zoho_record_not_readable");
    const m: ZohoMatch = { module, id: op.zoho_id };
    const other = (await ctx.store.getLinks(module, [m.id])).get(m.id);
    if (other && other.hubspot_id !== hsId) return conflict(ctx, op.op_id, hsId, m.id, "conflict:zoho_record_linked_to_other_hubspot_contact");
    const mismatch = verifyLeadReadBack(rec, { Email: emailNorm });
    await ctx.store.upsertLink({ zoho_module: module, zoho_id: m.id, hubspot_object_type: "contacts", hubspot_id: hsId, email_norm: emailNorm || null });
    const was = op.detail ? `; was: ${op.detail}` : "";
    await ctx.store.ledgerFinish(op.op_id, "done",
      `resolved_by_read: exists by id (no second create)${mismatch.length ? `; differs:${mismatch.join(",")}` : ""}${was}`.slice(0, 500), hsId, m);
    return markLinkedOutcome(ctx, hsId, m, "linked", "unknown op settled by reading the recorded id", op.op_id);
  }

  if (!hsId || !emailNorm) {
    await ctx.store.ledgerFinish(op.op_id, "failed", "unresolvable: no hubspot id / email recorded");
    return { result: "failed", detail: "resolved_by_read: not created", opId: op.op_id };
  }
  const matches = (await findZohoMatches(ctx, emailNorm, hsId)).filter((m) => m.module === "Leads");
  if (matches.length > 1) return conflict(ctx, op.op_id, hsId, null, "conflict:multiple_zoho_leads_after_unknown_create", matches);
  if (matches.length === 1) {
    const m = matches[0]!;
    const other = (await ctx.store.getLinks(m.module, [m.id])).get(m.id);
    if (other && other.hubspot_id !== hsId) return conflict(ctx, op.op_id, hsId, m.id, "conflict:zoho_record_linked_to_other_hubspot_contact");
    await ctx.store.upsertLink({ zoho_module: "Leads", zoho_id: m.id, hubspot_object_type: "contacts", hubspot_id: hsId, email_norm: emailNorm });
    await ctx.store.ledgerFinish(op.op_id, "done", "resolved_by_read: exists (no second create)", hsId, m);
    return markLinkedOutcome(ctx, hsId, m, "linked", "unknown create settled by search", op.op_id);
  }
  const age = nowMs - Date.parse(op.created_at ?? nowIso());
  if (age < ctx.unknownSettleMs) {
    return { result: "unknown", detail: "not found yet; inside the search-lag window, kept unknown", opId: op.op_id };
  }
  await ctx.store.ledgerFinish(op.op_id, "failed", "resolved_by_read: not created");
  return { result: "failed", detail: "resolved_by_read: not created", opId: op.op_id };
}

// ------------------------------------------------------- lead status (B)

/**
 * hs_lead_status -> Zoho Lead_Status for a contact linked to a Zoho Lead (§9.1).
 * The caller has checked link.zoho_module === "Leads"; conversion is re-checked on
 * the Zoho record itself before writing.
 */
export async function pushLeadStatus(ctx: PushCtx, contact: HubSpotObject, link: LinkRow): Promise<PushOutcome> {
  const hsId = contact.id;
  const zohoId = link.zoho_id;
  if (link.zoho_module !== "Leads") return { result: "skipped", detail: "lead_status: linked to Zoho Contacts; ownership ended at conversion (§9.1)" };
  if (await ctx.store.isTombstoned("hubspot", "contacts", hsId)) return { result: "skipped", detail: "tombstoned" };
  if ((await ctx.store.tombstonedZohoIds("Leads", [zohoId])).size) return { result: "skipped", detail: "tombstoned (zoho)" };
  if ((await ctx.store.isHubspotHeld(hsId)) || (await ctx.store.heldZohoIds([zohoId])).size) {
    return { result: "skipped", detail: "on_hold:quarantine" };
  }
  const hsRecordId = (contact.properties.zoho_record_id ?? "").trim();
  if (hsRecordId && hsRecordId !== zohoId) {
    return { result: "skipped", detail: `lead_status: HubSpot zoho_record_id ${hsRecordId} differs from link_map ${zohoId}; not written` };
  }

  const ls = mapHsLeadStatusToZoho(contact.properties.hs_lead_status);
  if (ls.kind === "none") return { result: "skipped", detail: "lead_status: empty in HubSpot; not written" };
  if (ls.kind === "unmapped") return { result: "skipped", detail: `lead_status_unmapped:${ls.raw} (no Zoho counterpart; recorded, not written)` };
  const target = ls.value;
  const payload = `Lead_Status=${target}`;
  const m: ZohoMatch = { module: "Leads", id: zohoId };

  const prior = await ctx.store.latestOpForHubspot(LEAD_STATUS_KIND, hsId);
  if (prior?.state === "done" && prior.payload_hash === payload && prior.zoho_id === zohoId) {
    return { result: "unchanged", detail: `lead_status: ${target} already propagated (op ledger)`, opId: prior.op_id };
  }

  if (!ctx.writesEnabled) {
    if (prior?.state === "held") {
      await ctx.store.ledgerTouch(prior.op_id, `held: Zoho writes disabled (coalesced; latest ${payload})`);
      return { result: "held", detail: "lead_status intent already held", opId: prior.op_id };
    }
    const opId = await ctx.store.ledgerStart(LEAD_STATUS_KIND, "Leads", zohoId, hsId, payload, {
      state: "held", detail: "held: Zoho writes disabled (ZOHO_WRITES_ENABLED != 1)",
    });
    return { result: "held", detail: "lead_status intent recorded; Zoho writes disabled", opId };
  }
  if (prior?.state === "held") await ctx.store.ledgerCloseHeld(prior.op_id, "released: writes enabled, replayed");
  if (prior && (prior.state === "started" || prior.state === "unknown")) {
    await ctx.store.ledgerFinish(prior.op_id, "failed", "superseded: re-evaluated from the current state (update is idempotent)");
  }

  const opId = await ctx.store.ledgerStart(LEAD_STATUS_KIND, "Leads", zohoId, hsId, payload);
  try {
    // Read before write: existence, conversion (ownership end) and the current value.
    const before = await ctx.zoho.getRecord("Leads", zohoId);
    if (!before) {
      await ctx.store.ledgerFinish(opId, "failed", "zoho lead not readable (converted or deleted?); not written");
      return { result: "skipped", detail: "lead_status: Zoho Lead not readable; not written", opId };
    }
    if (isConvertedLead(before)) {
      await ctx.store.ledgerFinish(opId, "failed", "lead converted in Zoho: lead-status ownership ended (§9.1); not written");
      return { result: "skipped", detail: "lead_status: Lead converted; ownership ended", opId };
    }
    if (zohoLeadStatusRaw(before.Lead_Status) === target) {
      await ctx.store.ledgerFinish(opId, "done", "already equal in Zoho (no write)", hsId, m);
      await ctx.store.commitHashes("contacts", hsId, { lead_status: await leadStatusGroupHash(target) });
      return { result: "unchanged", detail: `lead_status: Zoho already ${target}`, opId };
    }

    try {
      await ctx.zoho.updateRecord("Leads", zohoId, { Lead_Status: target });
    } catch (e) {
      if (e instanceof ZohoRecordError) {
        await ctx.store.ledgerFinish(opId, "failed", `zoho_rejected:${e.code}: ${e.detailText}`);
        return { result: "failed", detail: `lead_status zoho_rejected:${e.code}`, opId };
      }
      if (isAmbiguous(e)) {
        await ctx.store.ledgerFinish(opId, "unknown", `update outcome unknown: ${errText(e)}`);
        return { result: "unknown", detail: "lead_status update outcome unknown; settled by reading", opId };
      }
      throw e; // fatal (not applied) or other definite failure: closed by the outer catch
    }

    // §7.3-8 verify by read-back.
    let after: ZohoRecord | null;
    try {
      after = await ctx.zoho.getRecord("Leads", zohoId);
    } catch (e) {
      await ctx.store.ledgerFinish(opId, "unknown", `updated; verify read failed: ${errText(e)}`);
      if (isFatal(e)) throw e;
      return { result: "unknown", detail: "lead_status updated; verify read failed", opId };
    }
    if (!after || zohoLeadStatusRaw(after.Lead_Status) !== target) {
      await ctx.store.ledgerFinish(opId, "unknown", `updated; verify_mismatch:Lead_Status (read ${after ? zohoLeadStatusRaw(after.Lead_Status) || "-" : "nothing"})`);
      return { result: "unknown", detail: "lead_status updated; verify mismatch", opId };
    }
    await ctx.store.ledgerFinish(opId, "done", `Lead_Status ${zohoLeadStatusRaw(before.Lead_Status) || "-"} -> ${target}; verified`, hsId, m);
    // The pull must not report the bridge's own write as a Zoho-side change.
    await ctx.store.commitHashes("contacts", hsId, { lead_status: await leadStatusGroupHash(target) });
    return { result: "updated", detail: `lead_status -> ${target}`, opId, zohoModule: "Leads", zohoId };
  } catch (e) {
    await ctx.store.ledgerFailIfStarted(opId, `error: ${errText(e)}`).catch(() => undefined);
    throw e;
  }
}

/**
 * §9.1: when a push links a HubSpot contact to an EXISTING Zoho Lead, HubSpot owns the
 * lead status from then on, so its current hs_lead_status is written to that Lead once,
 * through pushLeadStatus (op ledger kind push:lead_status, ZOHO_WRITES_ENABLED gate ->
 * 'held', read-before-write, conversion check, read-back verify). Callers only use it
 * for Leads links (never Contacts: ownership has ended). Empty / unmapped values are
 * skipped without a Zoho call. Returns a note for the link op's ledger detail.
 * A seed that fails (rejected / unknown) does not undo the link; an unknown write is
 * settled by the resolve pass like any lead-status op. Fatal errors stop the run.
 */
export async function seedLeadStatusAtLink(ctx: PushCtx, contact: HubSpotObject, link: LinkRow): Promise<string> {
  const ls = mapHsLeadStatusToZoho(contact.properties.hs_lead_status);
  if (ls.kind === "none") return "lead_status_seed: skipped (empty in HubSpot)";
  if (ls.kind === "unmapped") return `lead_status_seed: skipped (lead_status_unmapped:${ls.raw})`;
  try {
    const out = await pushLeadStatus(ctx, contact, link);
    return `lead_status_seed: ${out.result}${out.opId ? ` (op ${out.opId})` : ""}: ${out.detail}`;
  } catch (e) {
    if (isFatal(e)) throw e;
    return `lead_status_seed: failed: ${errText(e)}`;
  }
}

async function settleLeadStatusOp(ctx: PushCtx, op: OpenOp): Promise<PushOutcome> {
  const target = (op.payload_hash ?? "").startsWith("Lead_Status=") ? op.payload_hash!.slice("Lead_Status=".length) : "";
  if (!op.zoho_id || !target) {
    await ctx.store.ledgerFinish(op.op_id, "failed", "unresolvable: no zoho id / target recorded");
    return { result: "failed", detail: "lead_status: unresolvable", opId: op.op_id };
  }
  const rec = await ctx.zoho.getRecord("Leads", op.zoho_id);
  if (rec && zohoLeadStatusRaw(rec.Lead_Status) === target) {
    await ctx.store.ledgerFinish(op.op_id, "done", "resolved_by_read: applied");
    if (op.hubspot_id) await ctx.store.commitHashes("contacts", op.hubspot_id, { lead_status: await leadStatusGroupHash(target) });
    return { result: "updated", detail: "lead_status unknown settled by read: applied", opId: op.op_id };
  }
  await ctx.store.ledgerFinish(op.op_id, "failed", "resolved_by_read: not applied (next event re-evaluates)");
  return { result: "failed", detail: "lead_status: resolved_by_read: not applied", opId: op.op_id };
}

function isConvertedLead(rec: ZohoRecord): boolean {
  const cc = rec.Converted_Contact;
  return rec.Converted__s === true || (!!cc && typeof cc === "object" && !!(cc as Record<string, unknown>).id);
}

// ---------------------------------------------------------------- search

/**
 * COQL on Leads and Contacts by Email (and the HubSpot-ID field if configured).
 * The result is re-filtered client-side on the normalised email (§9.2).
 * TODO(P0-verify): whether COQL "Email = " is case-insensitive in this org. Bridge-
 * created Leads store the normalised (lower-case) email, so they are always found.
 */
async function findZohoMatches(ctx: PushCtx, emailNorm: string, hsId: string): Promise<ZohoMatch[]> {
  const out: ZohoMatch[] = [];
  for (const module of SEARCH_MODULES) {
    const f = ctx.hubspotIdField;
    const where = f
      ? `(Email = ${coqlString(emailNorm)} or ${f} = ${coqlString(hsId)})`
      : `Email = ${coqlString(emailNorm)}`;
    const fields = ["id", "Email", ...(f ? [f] : [])];
    const r = await ctx.zoho.coql(`select ${fields.join(", ")} from ${module} where ${where} limit 0, 10`);
    for (const rec of r.data) {
      const byEmail = normalizeEmail(rec.Email) === emailNorm;
      const byHsId = !!f && String(rec[f] ?? "") === hsId;
      if (byEmail || byHsId) out.push({ module, id: assertZohoId(String(rec.id)) });
    }
  }
  return out;
}

async function inScope(ctx: PushCtx, m: ZohoMatch): Promise<boolean> {
  const r = await ctx.zoho.coql(`select id from ${m.module} where ${scopedWhere(ctx.scope, `id = '${assertZohoId(m.id)}'`)} limit 0, 1`);
  return r.data.some((x) => String(x.id) === m.id);
}

// ---------------------------------------------------------------- fields

/**
 * Zoho Lead fields from the HubSpot contact (§9.1: name / phone / company go
 * HubSpot -> Zoho only when the record is created on the HubSpot side; lead status
 * is HubSpot-owned while the record is a Lead, so it is seeded on create).
 * A missing required field is reported in `missing` and never filled with a
 * placeholder (§7.3-7); the caller does not create in that case.
 */
export function buildLeadFields(
  contact: HubSpotObject,
  emailNorm: string,
  hubspotIdField?: string,
): { fields: Record<string, string>; notes: string[]; missing: string[] } {
  const p = contact.properties;
  const notes: string[] = [];
  const t = (v: string | null | undefined) => (v ?? "").trim();
  const fields: Record<string, string> = { Email: emailNorm };
  if (t(p.lastname)) fields.Last_Name = t(p.lastname);
  if (t(p.firstname)) fields.First_Name = t(p.firstname);
  if (t(p.phone)) fields.Phone = t(p.phone);
  if (t(p.company)) fields.Company = t(p.company);
  const ls = mapHsLeadStatusToZoho(p.hs_lead_status);
  if (ls.kind === "mapped") fields.Lead_Status = ls.value;
  else if (ls.kind === "unmapped") notes.push(`lead_status_unmapped:${ls.raw}`);
  if (hubspotIdField) fields[hubspotIdField] = contact.id;
  const missing = LEAD_REQUIRED_FIELDS.filter((f) => !fields[f]);
  return { fields, notes, missing };
}

// ----------------------------------------------------------------- helpers

/**
 * Writes zoho_record_id / zoho_module / zoho_sync_status=synced. A per-record batch error
 * means "not written" (retry). Otherwise the write is confirmed later by ONE batch read
 * for the whole run (flushHsVerify, §7.3-8), so the outcome is marked verifyPending.
 */
async function markLinkedOutcome(
  ctx: PushCtx,
  hsId: string,
  m: ZohoMatch,
  result: "created" | "linked" | "already_linked",
  detail: string,
  opId?: string,
): Promise<PushOutcome> {
  const base: PushOutcome = { result, detail, zohoModule: m.module, zohoId: m.id, ...(opId ? { opId } : {}) };
  const want = { zoho_record_id: m.id, zoho_module: m.module, zoho_sync_status: "synced", zoho_last_synced_at: nowIso() };
  try {
    const res = await ctx.hs.batchUpdate("contacts", [{ id: hsId, properties: want }]);
    if (res.errors.length || !res.results.some((r) => r.id === hsId)) {
      return { ...base, retry: true, detail: `${detail}; HubSpot management props rejected` };
    }
  } catch (e) {
    if (isFatal(e)) throw e;
    return { ...base, retry: true, detail: `${detail}; HubSpot write failed: ${errText(e)}` };
  }
  ctx.pendingHsVerify.push({ hsId, module: m.module, zohoId: m.id, ...(opId ? { opId } : {}) });
  return { ...base, verifyPending: true };
}

/**
 * Confirms every pending HubSpot link write of this run with one batch read (chunks
 * of 100). A mismatch / missing / unreadable record marks its op 'unknown' (the
 * resolve pass settles it by the recorded Zoho id; nothing is created again).
 * Returns hsId -> confirmed.
 */
export async function flushHsVerify(ctx: PushCtx): Promise<Map<string, boolean>> {
  const pending = ctx.pendingHsVerify.splice(0);
  const out = new Map<string, boolean>();
  if (!pending.length) return out;
  let got: Map<string, HubSpotObject> | null = null;
  let why = "";
  try {
    const res = await ctx.hs.batchRead("contacts", pending.map((p) => p.hsId), ["zoho_record_id", "zoho_module", "zoho_sync_status"]);
    got = new Map(res.results.map((r) => [r.id, r]));
  } catch (e) {
    if (isFatal(e)) throw e; // rows stay 'running' -> recovered and re-evaluated next run
    why = `read failed: ${errText(e)}`;
  }
  for (const p of pending) {
    const r = got?.get(p.hsId);
    const ok = !!r && (r.properties.zoho_record_id ?? "") === p.zohoId && (r.properties.zoho_module ?? "") === p.module;
    // Several writes for one contact in a run: the last one counts.
    out.set(p.hsId, ok);
    if (!ok && p.opId) {
      await ctx.store.ledgerFinish(p.opId, "unknown",
        `HubSpot link props not confirmed by read-back (§7.3-8${why ? `; ${why}` : ""}); settled by the resolve pass, no re-create`,
        p.hsId, { module: p.module, id: p.zohoId });
    }
  }
  return out;
}

async function conflict(
  ctx: PushCtx,
  opId: string,
  hsId: string,
  zohoId: string | null,
  reason: string,
  matches?: ZohoMatch[],
): Promise<PushOutcome> {
  await ctx.store.addQuarantine("push:contacts", zohoId, hsId, reason, matches ? { matches } : undefined);
  await ctx.store.ledgerFinish(opId, "failed", `held: ${reason}`);
  try {
    await ctx.hs.batchUpdate("contacts", [{ id: hsId, properties: { zoho_sync_status: "conflict" } }]);
  } catch (e) {
    if (isFatal(e)) throw e; // best effort otherwise: the D1 hold is the record
  }
  return { result: "conflict", detail: reason, opId };
}

function isAmbiguous(e: unknown): boolean {
  // 5xx/408, network errors (fetch TypeError) and an unparseable 2xx body
  // (SyntaxError from JSON.parse) leave the write outcome unknown.
  return (e instanceof HttpError && e.ambiguous) || e instanceof TypeError || e instanceof SyntaxError;
}

function errText(e: unknown): string {
  return e instanceof Error ? `${e.name}: ${e.message}`.slice(0, 300) : String(e).slice(0, 300);
}
