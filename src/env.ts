/**
 * Worker bindings. Secrets are read from env bindings only (spec §7.6 / §8.2):
 * set them with `wrangler secret put <NAME>` (or .dev.vars for local dev).
 * Never hard-code values.
 */
export interface Env {
  /** D1 state store (Phase0-実測契約表 P0-5). */
  DB: D1Database;

  /** HubSpot Service Key token (Bearer). API use only (P0-9, F-09). */
  HUBSPOT_TOKEN: string;

  /** Zoho OAuth client (Self Client, JP DC; P0-6). */
  ZOHO_CLIENT_ID: string;
  ZOHO_CLIENT_SECRET: string;
  ZOHO_REFRESH_TOKEN: string;

  /**
   * Signature secret of the HubSpot project-based app (webhook verification only).
   * Kept separate from HUBSPOT_TOKEN by design (spec §7.6). Used in step 2 (P0-2).
   */
  WEBHOOK_SECRET: string;

  /** HubSpot portal (Hub) ID; webhook payload portalId must match (spec §7.3-2-3). */
  PORTAL_ID: string;

  /**
   * Bearer token required for manual job routes (POST /jobs/pull).
   * If unset, manual routes are refused (fail closed).
   */
  ADMIN_TOKEN?: string;

  /**
   * Mandatory COQL condition that limits the pull to the synthetic fixtures in the
   * shared Zoho org (one condition, or a parenthesised group). Pull refuses to run
   * while empty, so other prototypes' records can never be pushed to HubSpot.
   */
  ZOHO_SCOPE_FILTER?: string;

  /** Contact count at which new contact creation stops (spec §7.2-8). Default 950. */
  CONTACT_CREATE_STOP_AT?: string;

  /** Max outbound HTTP requests per invocation (Workers Free: 50). Default 45. */
  SUBREQUEST_BUDGET?: string;

  // ------------------------------------------------------------ step 2 (§7.3)

  /**
   * Webhook signature scheme (TODO-P02: confirm against the live project-based app).
   *   v3 (default): X-HubSpot-Signature-v3 = base64(HMAC-SHA256(secret, method+uri+body+timestamp)),
   *                 X-HubSpot-Request-Timestamp within WEBHOOK_TOLERANCE_SECONDS.
   *   v2: X-HubSpot-Signature = hex(SHA-256(secret+method+uri+body)).
   *   v1: X-HubSpot-Signature = hex(SHA-256(secret+body)).
   */
  WEBHOOK_SIG_VERSION?: string;

  /** v3 timestamp tolerance in seconds. Default 300 (5 min, HubSpot docs). */
  WEBHOOK_TOLERANCE_SECONDS?: string;

  /**
   * Public URL HubSpot posts to, if it differs from request.url (e.g. behind a
   * proxy / custom route). The signed URI must be exactly what HubSpot called.
   */
  WEBHOOK_PUBLIC_URL?: string;

  /** Optional: when set, every event's appId must equal it (spec §7.3-2-3). */
  HUBSPOT_APP_ID?: string;

  /**
   * "1" enables Zoho writes (HubSpot->Zoho Lead creation). Anything else: the push
   * records the intent in op_ledger as 'held' and never calls Zoho. The write slot
   * in the shared org is granted separately (§2 Phase 2).
   */
  ZOHO_WRITES_ENABLED?: string;

  /**
   * Optional API name of the Zoho Leads/Contacts field holding the HubSpot contact
   * id (§7.0-2 "外部 ID"). Not created yet (needs the HQ signal); when set, the push
   * searches by it as well as by email and writes it on create.
   */
  ZOHO_HUBSPOT_ID_FIELD?: string;
}
