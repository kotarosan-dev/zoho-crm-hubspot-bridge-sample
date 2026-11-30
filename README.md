# zoho-crm-hubspot-bridge-sample

A prototype two-way bridge between Zoho CRM and HubSpot's free CRM, running on Cloudflare Workers with D1 as its state store. Zoho CRM Leads, Contacts and Accounts sync to HubSpot Contacts and Companies, and contacts created in HubSpot come back to Zoho CRM as Leads.

> **Prototype, not client work.** I built and tested this in my own Zoho CRM organization and my own free HubSpot portal, with synthetic data only. Every result below comes from that environment. Treat the code as a reference implementation, not a product.

## What it does

**Zoho CRM to HubSpot (pull, every 15 minutes).**
- Reads changes with COQL using a composite cursor (`Modified_Time`, then record `id`), so records that share a timestamp are never skipped. The start of each window is re-read on purpose; unchanged records are no-ops.
- Writes with HubSpot batch upsert on unique keys: email for contacts, plus custom unique properties that hold the Zoho record ID (`zoho_record_id` on contacts, `zoho_account_id` on companies).
- Reads every write back and compares it (verify-after-write) before marking the record `synced`.
- Keeps a link map (Zoho ID to HubSpot ID) and per-field-group hashes in D1. If nothing changed in Zoho, nothing is written to HubSpot.

**Lead conversion.** When a Lead is converted in Zoho CRM, the converted Lead stopped being visible through the API in my tests: COQL no longer returned it, and reading it by ID (COQL or `GET /Leads/{id}`) returned 204. The bridge therefore detects conversions by sweeping the converted-Leads list (`GET /Leads?converted=true`) and moves the same HubSpot contact's link from the old Lead to the new Contact, with a row in `link_history`.

**HubSpot to Zoho CRM (push, webhook-driven).**
- A HubSpot project-based app sends contact webhooks to `POST /webhooks/hubspot`.
- The endpoint checks size, verifies the v3 signature on the raw body bytes, validates the payload and portal ID, then records every event in D1 in one transaction. It returns 200 only after that commit. If the record cannot be saved, it returns 500 so HubSpot can retry.
- Processing re-reads the contact from HubSpot instead of trusting event values. A new contact becomes a Zoho Lead through check-before-create (search Zoho Leads and Contacts by email first) and an operation ledger, so retries and duplicate events do not create a second Lead. The Zoho record ID and sync status are written back to HubSpot and read back to confirm.
- `ZOHO_WRITES_ENABLED` is a kill switch. Unless it is `"1"`, the push records its intent as `held` and never calls Zoho. Held intents are replayed (through the same check-before-create) once writes are enabled.

**Field ownership.**

| Data | Owner | Direction |
|---|---|---|
| Names, email and other person/company fields | Zoho CRM | Zoho to HubSpot. After a Lead exists in Zoho, renaming the HubSpot contact does not change Zoho |
| Lead status (`hs_lead_status` / `Lead_Status`) while the Zoho record is a Lead | HubSpot | HubSpot to Zoho on every change; Zoho's value seeds HubSpot only when the bridge creates the contact |
| Lead status after conversion to a Zoho Contact | Nobody | Not synced in either direction |
| Deletions | - | Not propagated in either direction. Deleted IDs are tombstoned so they are never re-created |

Records the bridge cannot handle safely (for example, two Zoho records with the same email, or a missing last name on a push) go to a `quarantine` table instead of stopping the whole run.

## Architecture

```
cron (every 15 min) / POST /jobs/pull
  runPull (src/pull.ts)
    single lock with fencing token
    settle operations left "started" or "unknown" by an earlier run
    Accounts -> Leads -> Contacts
      COQL page by (Modified_Time, id), overlap the window start
      match: link map -> external ID -> normalized email
      create / link / update -> read back and verify -> link map + hashes
    conversion sweep: GET /Leads?converted=true -> relink the same HubSpot contact
    Zoho deleted list -> tombstone + zoho_sync_status=zoho_deleted (no delete in HubSpot)
  then, with the request budget left: resolveUnknown + processInbox

POST /webhooks/hubspot (src/webhook.ts; calls neither HubSpot nor Zoho)
  size check -> v3 signature on raw bytes -> JSON / portalId (/ appId) check
  -> INSERT OR IGNORE all events in one D1 transaction -> 200 after commit (500 on failure)
  -> waitUntil(processInbox)

processInbox (src/process.ts) -> pushContact / pushLeadStatus (src/push.ts)
```

## Repository contents

| Path | Purpose |
|---|---|
| `src/index.ts` | Routes (`GET /health`, `POST /jobs/pull`, `POST /jobs/process`, `POST /webhooks/hubspot`) and the cron handler |
| `src/pull.ts` | Zoho to HubSpot sync job, including the conversion sweep and delete detection |
| `src/webhook.ts` | Webhook receiver: size, signature (v3 / v2 / v1), payload checks, durable receipt |
| `src/process.ts` | Inbox processing and settling of operations whose result was unknown |
| `src/push.ts` | HubSpot to Zoho Lead creation (check-before-create, ledger, verify) and lead status updates |
| `src/mapping.ts`, `src/cursor.ts` | Pure functions: field mapping, email normalization, lead status tables, hashes, composite cursor and COQL building |
| `src/hubspot.ts`, `src/zoho.ts` | API clients (HubSpot date-versioned API with fallback; Zoho CRM v8, Japan data center) |
| `src/store.ts` | D1 access: lock, cursors, link map, ledger, hashes, quarantine, tombstones, retry queue |
| `migrations/` | D1 schema |
| `hubspot-app/` | Reference configuration for the HubSpot project-based app (see below) |
| `wrangler.example.jsonc`, `.dev.vars.example` | Configuration templates with placeholder values |

Code comments refer to sections of my private design notes (`§7.2`, `P0-6` and so on). Those documents are not part of this repository; the comments still describe what each block does.

## Setup

You need Node.js, a Cloudflare account, a Zoho CRM organization, and a HubSpot portal where you can create a project-based app.

```bash
npm install

# 1) Configuration
cp wrangler.example.jsonc wrangler.jsonc
npx wrangler d1 create zoho-hubspot-bridge     # paste the printed database_id into wrangler.jsonc
npm run cf-typegen                              # generates worker-configuration.d.ts
npm run db:migrate:remote                       # or db:migrate:local for local dev

# 2) Secrets (entered interactively; never commit them)
npx wrangler secret put HUBSPOT_TOKEN        # HubSpot Service Key used for the CRM API
npx wrangler secret put ZOHO_CLIENT_ID
npx wrangler secret put ZOHO_CLIENT_SECRET
npx wrangler secret put ZOHO_REFRESH_TOKEN
npx wrangler secret put WEBHOOK_SECRET       # client secret of the project-based app (signature check)
npx wrangler secret put PORTAL_ID            # your HubSpot portal ID
npx wrangler secret put ADMIN_TOKEN          # bearer token for the manual /jobs routes

# 3) Set vars in wrangler.jsonc: ZOHO_SCOPE_FILTER (required), ZOHO_WRITES_ENABLED ("0" to start)

npx wrangler deploy
```

Before the first run:
- **HubSpot properties.** Create `zoho_record_id` (single-line text, unique) on contacts, `zoho_account_id` (single-line text, unique) on companies, and `zoho_module`, `zoho_sync_status` and `zoho_last_synced_at` on contacts.
- **Zoho field (optional).** A text field on Leads, Contacts and Accounts to hold the HubSpot ID; put its API name in `ZOHO_HUBSPOT_ID_FIELD`.
- **Zoho data center.** `src/zoho.ts` targets the Japan data center (`zohoapis.jp`, `accounts.zoho.jp`). Change the domains if your organization is in another data center. I only ran it against a Japan data center organization.
- **Scope filter.** `ZOHO_SCOPE_FILTER` must limit the bridge to the records you intend to sync. The pull and the inbox processing refuse to run while it is empty.
- **Lead status mapping.** `src/mapping.ts` holds the `Lead_Status` values from my test org. Replace them with your own pick-list values.

Manual runs:

```bash
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" https://<your-worker>.workers.dev/jobs/pull
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" https://<your-worker>.workers.dev/jobs/process
```

Each returns a run summary (created, linked, updated, converted, held and failed counts, plus API usage), which is also stored in the `sync_run` table.

### HubSpot project-based app

The webhooks come from a HubSpot project-based app installed in the same portal (private distribution, static auth). It subscribes to contact creation and to property changes on `email`, `firstname`, `lastname` and `hs_lead_status`, with the required scopes `oauth` and `crm.objects.contacts.read`.

The app that actually ran in my tests was created from HubSpot's project template on **platformVersion 2026.09**. The files in `hubspot-app/` are a **platformVersion 2025.2** version, kept here as reference. Both have the same subscriptions, target URL and scopes. Set `targetUrl` in `hubspot-app/src/app/webhooks/webhooks-hsmeta.json` to your Worker, upload with the HubSpot CLI (`hs project upload`), install the app in your portal, and put the app's client secret in `WEBHOOK_SECRET`. If HubSpot rejects the 2025.2 files, generate a fresh project from the current template and copy the subscriptions across.

## Verification results

Tested on 12 and 14 November 2026 in my own environment with synthetic data.

| What I checked | Result |
|---|---|
| Automated tests (mocked HubSpot and Zoho, real D1 schema on SQLite) | 120 of 120 passed |
| First pull against the real APIs | 15 synthetic test records (Accounts, Contacts, Leads) created and linked in HubSpot as companies and contacts, with their associations; records derived from them later (such as the Account created by a Lead conversion) were created and linked as well |
| Second pull with nothing changed in Zoho | 0 HubSpot requests, so 0 writes |
| Lead converted in Zoho | The next pull moved the same HubSpot contact's link from the Lead to the new Contact |
| Live webhook from the project-based app | Delivered about 1 second after the change; v3 signature verified |
| Creating one HubSpot contact | 4 notifications arrived in 1 POST (creation plus email, first name and last name changes); the contact was evaluated once and the other 3 were coalesced, with no duplicate processing |
| New HubSpot contact with Zoho writes enabled | Exactly 1 Zoho Lead created about 7 seconds later; the Zoho record ID and `Synced` status were written back to HubSpot |
| Renaming that contact in HubSpot | Notification arrived; no new Lead |
| HubSpot lead status set to In progress | Zoho `Lead_Status` became Pre-Qualified |

Context:
- The first pull runs used this same code under Node.js with a D1 stand-in, against the real Zoho and HubSpot APIs. After deployment to Cloudflare (cron every 15 minutes), the deployed Worker's pull also found every record unchanged.
- Zoho writes were enabled only for the live push test and switched off again afterwards.
- The mocks in the test suite are not the real APIs; live results are the rows above.

## Limitations and open items

- **Deals are not synced.** Only Zoho Leads, Contacts and Accounts and HubSpot Contacts and Companies.
- **Deletions are not propagated** in either direction.
- **No daily full reconciliation yet** (TODO). Changes that only happen in Zoho to a Lead's status are recorded as observed, not repaired.
- **HubSpot's retry behaviour after a 500 response was not tested.** The durable receipt (commit before 200) is covered by the code and mocked tests only.
- **Webhook bodies contain personal data.** HubSpot's notification body includes property values such as email and names, and the bridge stores the raw body in `webhook_inbox.raw_body`. Decide a retention period and a deletion method before you point this at real data.
- **Single scope, single portal.** One Zoho scope filter and one HubSpot portal per deployment.
- **Known naming quirk.** An inbox row whose held intent was released and replayed successfully is left with `state=failed` (detail `released: writes enabled, replayed`). The behaviour is correct; only the state name is misleading.
- **Test suite not included.** The tests drive real environments in places and are kept private. `npm test` and the second half of `npm run typecheck` need them; use `npx tsc --noEmit` to type-check the Worker code.
- Other TODOs (manual commands to release holds or tombstones, token storage in D1, daily stop values) are noted in the code.

## About

This is a prototype I built and tested in my own Zoho CRM organization and my own free HubSpot portal, using synthetic data only. It isn't client work, no client data was involved, and it comes with no warranty. Read it, test it in your own environment, and decide for yourself what it needs before production.
