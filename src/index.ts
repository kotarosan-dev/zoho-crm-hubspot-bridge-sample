/**
 * Worker entry: HTTP routes + cron.
 *   GET  /health            -> {ok:true}
 *   POST /jobs/pull         -> manual Zoho->HubSpot pull (requires ADMIN_TOKEN bearer)
 *   POST /jobs/process      -> resolveUnknown + processInbox (requires ADMIN_TOKEN bearer)
 *   POST /webhooks/hubspot  -> durable receipt (webhook.ts), then processing via waitUntil
 *   scheduled()             -> pull every 15 min, then drain the inbox with what is left
 *                              of the invocation's subrequest budget (sweep, §7.3-2-5)
 */
import type { Env } from "./env.js";
import { Budget } from "./errors.js";
import { processInbox, resolveUnknown, type ProcessSummary } from "./process.js";
import { runPull } from "./pull.js";
import { handleHubSpotWebhook } from "./webhook.js";

const INVOCATION_BUDGET = 45; // Workers Free: 50 external subrequests per invocation

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);

    if (request.method === "GET" && url.pathname === "/health") {
      return json({ ok: true });
    }

    if (url.pathname === "/jobs/pull") {
      if (request.method !== "POST") return json({ error: "method not allowed" }, 405);
      if (!(await authorised(request, env))) return json({ error: "forbidden" }, 403);
      const summary = await runPull(env, "manual");
      const status = summary.outcome === "ok" ? 200 : summary.outcome === "skipped_locked" ? 409 : summary.outcome === "refused" ? 412 : 503;
      return json(summary, status);
    }

    if (url.pathname === "/jobs/process") {
      if (request.method !== "POST") return json({ error: "method not allowed" }, 405);
      if (!(await authorised(request, env))) return json({ error: "forbidden" }, 403);
      // One budget for both passes: they run in the same invocation.
      const budget = new Budget(budgetLimit(env));
      const resolved = await resolveUnknown(env, { budget });
      const processed = await processInbox(env, { budget });
      const ok = [resolved, processed].every((s) => s.outcome === "ok");
      const locked = [resolved, processed].some((s) => s.outcome === "skipped_locked");
      return json({ resolve: resolved, process: processed }, ok ? 200 : locked ? 409 : 503);
    }

    if (url.pathname === "/webhooks/hubspot") {
      const { response, inserted } = await handleHubSpotWebhook(request, env);
      // Spec §7.3-2-5: after the ACK, start processing at once. If the lock is busy the
      // run skips; the cron sweep picks the rows up.
      if (response.status === 200 && inserted > 0) ctx.waitUntil(processInbox(env).then(logProcess));
      return response;
    }

    return json({ error: "not found" }, 404);
  },

  async scheduled(_controller: ScheduledController, env: Env, ctx: ExecutionContext): Promise<void> {
    ctx.waitUntil(
      (async () => {
        const s = await runPull(env, "cron");
        // Run summary only: no tokens, no record payloads (spec §7.2-7).
        console.log(JSON.stringify({ job: "pull", runId: s.runId, outcome: s.outcome, reason: s.reason, modules: s.modules,
          escalations: s.escalations, hubspotRequests: s.hubspotRequests, zohoRequests: s.zohoRequests }));
        // Inbox sweep with what the pull left of this invocation's subrequest budget.
        const left = budgetLimit(env) - s.hubspotRequests - s.zohoRequests;
        if (left <= 0) return;
        const budget = new Budget(left);
        logProcess(await resolveUnknown(env, { budget }));
        logProcess(await processInbox(env, { budget }));
      })(),
    );
  },
} satisfies ExportedHandler<Env>;

function logProcess(s: ProcessSummary): void {
  console.log(JSON.stringify({ job: s.job, runId: s.runId, outcome: s.outcome, reason: s.reason, rows: s.rows, counts: s.counts,
    hubspotRequests: s.hubspotRequests, zohoRequests: s.zohoRequests }));
}

function budgetLimit(env: Env): number {
  const n = env.SUBREQUEST_BUDGET ? Number.parseInt(env.SUBREQUEST_BUDGET, 10) : NaN;
  return Number.isFinite(n) && n > 0 ? n : INVOCATION_BUDGET;
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

/** Constant-time bearer check against ADMIN_TOKEN; fails closed when unset. */
async function authorised(request: Request, env: Env): Promise<boolean> {
  const expected = env.ADMIN_TOKEN ?? "";
  const header = request.headers.get("Authorization") ?? "";
  const given = header.startsWith("Bearer ") ? header.slice(7) : "";
  if (!expected || !given) return false;
  const enc = new TextEncoder();
  const [a, b] = await Promise.all([
    crypto.subtle.digest("SHA-256", enc.encode(expected)),
    crypto.subtle.digest("SHA-256", enc.encode(given)),
  ]);
  return crypto.subtle.timingSafeEqual(a, b);
}
