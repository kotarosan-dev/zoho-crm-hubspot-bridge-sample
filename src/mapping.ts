/**
 * PURE mapping functions (no I/O). Zoho CRM record -> HubSpot properties.
 *
 * Spec references are to ../仕様書-v0.2.md and ../Phase0-実測契約表.md.
 * Note: the spec v0.2 has no "§3.2" section; the relevant rules live in
 *   §4  property design (custom properties #1–#5, management properties),
 *   §5  data-model mapping (lifecycle derivation, lead-status table rule G19),
 *   §9.1 ownership matrix, §9.2 email normalisation.
 */

export type ZohoRecord = Record<string, unknown>;
export type ContactModule = "Leads" | "Contacts";
export type HubSpotProps = Record<string, string>;

// ---------------------------------------------------------------------------
// Email (§9.2): trim + lowercase only. Dots and "+suffix" are NOT removed.
// ---------------------------------------------------------------------------

export function normalizeEmail(raw: unknown): string | undefined {
  if (typeof raw !== "string") return undefined;
  const e = raw.trim().toLowerCase();
  // Minimal sanity check only; anything without a single "@" is treated as "no email"
  // (§7.2-2: records without email are not synced, only recorded).
  if (e === "" || e.split("@").length !== 2 || e.startsWith("@") || e.endsWith("@")) return undefined;
  if (/\s/.test(e)) return undefined;
  return e;
}

// ---------------------------------------------------------------------------
// Names (§9.1: Zoho-owned, always synced Zoho->HS).
// Zoho stores First_Name / Last_Name separately; Last_Name is the only required
// field (P0-8). We never split heuristically: a Japanese full name stored in
// Last_Name (e.g. "山田太郎", a placeholder name) stays in lastname as-is.
// ---------------------------------------------------------------------------

export function mapName(record: ZohoRecord): { firstname: string; lastname: string } {
  return { firstname: str(record.First_Name), lastname: str(record.Last_Name) };
}

// ---------------------------------------------------------------------------
// Lead status (§5 G19, §9.1, spec appendix "実装判断の記録").
// Ownership: HubSpot owns it while zoho_module=Leads.
//   Zoho -> HS : at HubSpot-contact creation only (seed).
//   HS -> Zoho : always while the record is a Lead; ownership ends at conversion
//                (zoho_module=Contacts -> never synced either way).
// Source values = the 9 measured Zoho values (P0-8); hs_lead_status internal values
// measured in P0-10: NEW / OPEN / IN_PROGRESS / OPEN_DEAL / UNQUALIFIED /
//   ATTEMPTED_TO_CONTACT / CONNECTED / BAD_TIMING
// The Zoho->HS table is many-to-one (精査前 and Not Contacted -> NEW; Not Qualified,
// Junk Lead, Lost Lead -> UNQUALIFIED), so the HS->Zoho direction uses its own
// canonical table instead of inverting it. Unknown values are never written, only
// recorded (§5).
// ---------------------------------------------------------------------------

export const LEAD_STATUS_MAP: Readonly<Record<string, string>> = Object.freeze({
  "Not Contacted": "NEW",
  "精査前": "NEW", // 未精査 = new (appendix)
  "Attempted to Contact": "ATTEMPTED_TO_CONTACT",
  Contacted: "CONNECTED",
  "Contact in Future": "BAD_TIMING",
  "Pre-Qualified": "IN_PROGRESS",
  "Not Qualified": "UNQUALIFIED",
  "Junk Lead": "UNQUALIFIED", // no HubSpot counterpart; folded into UNQUALIFIED (appendix)
  "Lost Lead": "UNQUALIFIED", // idem
});

/**
 * HS -> Zoho canonical table (appendix). OPEN and OPEN_DEAL have no Zoho
 * counterpart and are deliberately absent (never written, recorded).
 */
export const HS_TO_ZOHO_LEAD_STATUS: Readonly<Record<string, string>> = Object.freeze({
  NEW: "Not Contacted",
  IN_PROGRESS: "Pre-Qualified",
  UNQUALIFIED: "Not Qualified",
  ATTEMPTED_TO_CONTACT: "Attempted to Contact",
  CONNECTED: "Contacted",
  BAD_TIMING: "Contact in Future",
});

/** The Zoho picklist placeholder; means "no value". */
export const LEAD_STATUS_NONE = "-None-";

export type LeadStatusResult =
  | { kind: "none" }
  | { kind: "mapped"; value: string }
  | { kind: "unmapped"; raw: string };

/** Zoho Lead_Status -> hs_lead_status. */
export function mapLeadStatus(raw: unknown): LeadStatusResult {
  const v = zohoLeadStatusRaw(raw);
  if (v === "") return { kind: "none" };
  const mapped = LEAD_STATUS_MAP[v];
  return mapped !== undefined ? { kind: "mapped", value: mapped } : { kind: "unmapped", raw: v };
}

/** hs_lead_status -> Zoho Lead_Status (canonical). OPEN / OPEN_DEAL / unknown -> unmapped. */
export function mapHsLeadStatusToZoho(raw: unknown): LeadStatusResult {
  const v = typeof raw === "string" ? raw.trim() : "";
  if (v === "") return { kind: "none" };
  const mapped = HS_TO_ZOHO_LEAD_STATUS[v];
  return mapped !== undefined ? { kind: "mapped", value: mapped } : { kind: "unmapped", raw: v };
}

/** Raw Zoho Lead_Status as compared/hashed by the bridge ("-None-" and blank -> ""). */
export function zohoLeadStatusRaw(raw: unknown): string {
  const v = typeof raw === "string" ? raw.trim() : "";
  return v === LEAD_STATUS_NONE ? "" : v;
}

// ---------------------------------------------------------------------------
// Lifecycle stage (§5, §9.1: derived by the bridge, never written back to Zoho).
// P0-10: HubSpot silently ignores backward moves via API, so the bridge only
// ever ADVANCES the stage (advanceLifecycle) and never sends a backward value.
// ---------------------------------------------------------------------------

/** HubSpot internal values in forward order (P0-10). */
export const LIFECYCLE_ORDER = [
  "subscriber",
  "lead",
  "marketingqualifiedlead",
  "salesqualifiedlead",
  "opportunity",
  "customer",
  "evangelist",
  "other",
] as const;
export type LifecycleStage = (typeof LIFECYCLE_ORDER)[number];

/**
 * Target per Zoho module (§5: Leads -> lead; Contacts -> "a stage after lead").
 * The spec does not fix the Contacts value ("LC 対応表" is not defined yet).
 * Because API moves are forward-only and irreversible (P0-10), we choose the
 * smallest stage after `lead`. Raising it later is always possible; lowering is not.
 * TODO(spec-LC): confirm the Contacts target in the LC table.
 */
export const LIFECYCLE_TARGET_BY_MODULE: Readonly<Record<ContactModule, LifecycleStage>> = Object.freeze({
  Leads: "lead",
  Contacts: "marketingqualifiedlead",
});

export function lifecycleTargetForModule(module: ContactModule): LifecycleStage {
  return LIFECYCLE_TARGET_BY_MODULE[module];
}

/**
 * Returns the value to write, or undefined when nothing must be written:
 * - current empty -> write target
 * - target strictly after current -> write target
 * - same / backward / unknown current value -> undefined (never move backward)
 */
export function advanceLifecycle(current: unknown, target: LifecycleStage): LifecycleStage | undefined {
  const cur = typeof current === "string" ? current.trim() : "";
  if (cur === "") return target;
  const ci = (LIFECYCLE_ORDER as readonly string[]).indexOf(cur);
  if (ci < 0) return undefined; // unknown/custom stage: do not touch (conservative)
  return LIFECYCLE_ORDER.indexOf(target) > ci ? target : undefined;
}

// ---------------------------------------------------------------------------
// Property groups for hashing (§7.2-3 G9, §7.2-4 G10). Management properties
// (§4 #2–#4: zoho_module, zoho_sync_status, zoho_last_synced_at) and the
// external IDs are excluded from every group.
// ---------------------------------------------------------------------------

export const MANAGEMENT_PROPS = Object.freeze(["zoho_record_id", "zoho_module", "zoho_sync_status", "zoho_last_synced_at", "zoho_account_id"]);

export const CONTACT_GROUPS: Readonly<Record<string, readonly string[]>> = Object.freeze({
  /** 人の基本属性 (Zoho-owned, always). */
  person: ["firstname", "lastname", "phone", "company"],
  /**
   * Lead status: HubSpot-owned while zoho_module=Leads; Zoho->HS on create only.
   * The hash is over the RAW Zoho value (pseudo-property) and is an observation
   * marker only: it is never part of the pull's "anything to write?" decision
   * (CONTACT_PULL_GROUPS), so a Zoho-side change after creation is recorded as
   * observed-only, never repaired towards Zoho. The push stores the hash of the
   * value it wrote so its own write is not reported as a Zoho-side change.
   */
  lead_status: ["_zoho_lead_status"],
  /**
   * Derived lifecycle target. Not one of the groups listed in §7.2-3, kept as its
   * own group so a module change (conversion) is detected independently.
   */
  lifecycle: ["lifecyclestage"],
  /** 関連: the Zoho Account the contact belongs to (pseudo-property). */
  association: ["_zoho_account_id"],
});

export const COMPANY_GROUPS: Readonly<Record<string, readonly string[]>> = Object.freeze({
  /** 会社属性 (Zoho-owned, always). */
  company: ["name", "phone", "website", "domain", "address", "city", "state", "zip"],
});

/** Groups that drive the Zoho->HubSpot "anything to write?" decision (§7.2-4). */
export const CONTACT_PULL_GROUPS = Object.freeze(["person", "lifecycle", "association"]);
export const COMPANY_PULL_GROUPS = Object.freeze(["company"]);

// ---------------------------------------------------------------------------
// Contact mapping (Leads / Contacts -> HubSpot contact).
// ---------------------------------------------------------------------------

export interface MappedContact {
  zohoId: string;
  module: ContactModule;
  emailNorm: string | undefined;
  /** Zoho-owned business props, synced on every change (§9.1). */
  always: HubSpotProps;
  /** Props written only when the HubSpot contact is created (§9.1: email, lead status). */
  createOnly: HubSpotProps;
  lifecycleTarget: LifecycleStage;
  leadStatus: LeadStatusResult;
  /** Raw Zoho Lead_Status ("" for none / Contacts); hashed as an observation marker. */
  leadStatusRaw: string;
  /** Zoho Account id (Contacts only) for the contact->company association (§5). */
  zohoAccountId: string | undefined;
  /** Converted Contact id when a Lead has been converted (§9.4). */
  convertedContactId: string | undefined;
  /** Non-fatal observations to record (unmapped lead status etc.). */
  notes: string[];
}

export function zohoLeadOrContactToHubSpotProps(record: ZohoRecord, module: ContactModule): MappedContact {
  const zohoId = str(record.id);
  const { firstname, lastname } = mapName(record);
  const emailNorm = normalizeEmail(record.Email);
  const notes: string[] = [];

  // Company name: Leads carry a text field; Contacts reference an Account (lookup).
  // COQL returns a joined column as "Account_Name.Account_Name"; REST returns {name}.
  const company =
    module === "Leads"
      ? str(record.Company)
      : str(record["Account_Name.Account_Name"]) || str(lookupField(record.Account_Name, "name"));

  const always: HubSpotProps = {
    firstname,
    lastname,
    phone: str(record.Phone),
    company,
  };

  const createOnly: HubSpotProps = {};
  if (emailNorm) createOnly.email = emailNorm;

  // §9.1: lead status is synced Zoho->HS only when the HubSpot contact is CREATED
  // and only for Leads (createOnly is used by the pull's create plan only).
  const leadStatus: LeadStatusResult = module === "Leads" ? mapLeadStatus(record.Lead_Status) : { kind: "none" };
  const leadStatusRaw = module === "Leads" ? zohoLeadStatusRaw(record.Lead_Status) : "";
  if (leadStatus.kind === "mapped") createOnly.hs_lead_status = leadStatus.value;
  if (leadStatus.kind === "unmapped") notes.push(`lead_status_unmapped:${leadStatus.raw}`);

  const zohoAccountId = module === "Contacts" ? str(lookupField(record.Account_Name, "id")) || undefined : undefined;
  const convertedContactId =
    module === "Leads" ? str(lookupField(record.Converted_Contact, "id")) || undefined : undefined;

  return {
    zohoId,
    module,
    emailNorm,
    always,
    createOnly,
    lifecycleTarget: lifecycleTargetForModule(module),
    leadStatus,
    leadStatusRaw,
    zohoAccountId,
    convertedContactId,
    notes,
  };
}

/** Business-prop view used for hashing a contact (groups in CONTACT_GROUPS). */
export function contactHashInput(m: MappedContact): HubSpotProps {
  return {
    ...m.always,
    _zoho_lead_status: m.leadStatusRaw,
    lifecyclestage: m.lifecycleTarget,
    _zoho_account_id: m.zohoAccountId ?? "",
  };
}

/** The lead_status group hash for a raw Zoho Lead_Status value (same as the pull computes). */
export async function leadStatusGroupHash(zohoValue: unknown, hash: HashFn = sha256Hex): Promise<string> {
  const h = await hashFieldGroups({ _zoho_lead_status: zohoLeadStatusRaw(zohoValue) }, { lead_status: CONTACT_GROUPS.lead_status! }, hash);
  return h.lead_status!;
}

// ---------------------------------------------------------------------------
// Account -> Company (§5: zoho_account_id is the key; domain is auxiliary).
// Billing_Country does not exist in this org (P0-8 field list), so not mapped.
// ---------------------------------------------------------------------------

export interface MappedCompany {
  zohoId: string;
  props: HubSpotProps;
}

export function zohoAccountToHubSpotCompanyProps(record: ZohoRecord): MappedCompany {
  const website = str(record.Website);
  const domain = normalizeDomain(website);
  return {
    zohoId: str(record.id),
    props: {
      name: str(record.Account_Name),
      phone: str(record.Phone),
      website,
      // Only managed when derivable: HubSpot may derive domain from website itself,
      // so sending "" could fight that and never verify.
      ...(domain ? { domain } : {}),
      address: str(record.Billing_Street),
      city: str(record.Billing_City),
      state: str(record.Billing_State),
      zip: str(record.Billing_Code),
    },
  };
}

export function normalizeDomain(website: unknown): string | undefined {
  let w = str(website).toLowerCase();
  if (w === "") return undefined;
  w = w.replace(/^[a-z][a-z0-9+.-]*:\/\//, "");
  w = w.split(/[/?#]/)[0] ?? "";
  w = w.replace(/:\d+$/, "").replace(/^www\./, "").replace(/\.$/, "");
  return /^[a-z0-9-]+(\.[a-z0-9-]+)+$/.test(w) ? w : undefined;
}

// ---------------------------------------------------------------------------
// Field-group hashes (§7.2-3 G9). Same input -> same hash; a change in one
// group changes only that group's hash.
// ---------------------------------------------------------------------------

export type HashFn = (input: string) => Promise<string>;

/** SHA-256 hex via WebCrypto (available in Workers and Node >= 20). */
export const sha256Hex: HashFn = async (input) => {
  const subtle = (globalThis as { crypto?: { subtle?: SubtleLike } }).crypto?.subtle;
  if (!subtle) throw new Error("WebCrypto subtle not available; inject a HashFn");
  const buf = await subtle.digest("SHA-256", new TextEncoder().encode(input));
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
};

interface SubtleLike {
  digest(algorithm: string, data: Uint8Array): Promise<ArrayBuffer>;
}

export async function hashFieldGroups(
  props: Readonly<Record<string, unknown>>,
  groups: Readonly<Record<string, readonly string[]>>,
  hash: HashFn = sha256Hex,
): Promise<Record<string, string>> {
  const out: Record<string, string> = {};
  for (const [group, keys] of Object.entries(groups)) {
    const canonical = [...keys].sort().map((k) => [k, comparable(props[k])]);
    out[group] = await hash(`${group}\n${JSON.stringify(canonical)}`);
  }
  return out;
}

// ---------------------------------------------------------------------------
// Verify / diff helpers (§7.2-3 verify-after-write).
// ---------------------------------------------------------------------------

/** Canonical comparable form: null/undefined/"" are equal; strings trimmed. */
export function comparable(v: unknown): string {
  if (v === null || v === undefined) return "";
  return String(v).trim();
}

/** Props in `desired` whose value differs from `current` (HubSpot read-back). */
export function diffProps(desired: Readonly<HubSpotProps>, current: Readonly<Record<string, unknown>>): HubSpotProps {
  const out: HubSpotProps = {};
  for (const [k, v] of Object.entries(desired)) {
    if (!propEquals(k, v, current[k])) out[k] = v;
  }
  return out;
}

/** List of mismatching keys after a write; empty = verified. */
export function verifyProps(written: Readonly<HubSpotProps>, readBack: Readonly<Record<string, unknown>>): string[] {
  return Object.keys(diffProps(written, readBack));
}

function propEquals(key: string, a: unknown, b: unknown): boolean {
  const ca = comparable(a);
  const cb = comparable(b);
  // HubSpot stores email lowercased.
  if (key === "email") return ca.toLowerCase() === cb.toLowerCase();
  return ca === cb;
}

// ---------------------------------------------------------------------------

function str(v: unknown): string {
  if (typeof v === "string") return v.trim();
  if (typeof v === "number" || typeof v === "bigint") return String(v);
  return "";
}

function lookupField(v: unknown, key: string): unknown {
  return v && typeof v === "object" ? (v as Record<string, unknown>)[key] : undefined;
}
