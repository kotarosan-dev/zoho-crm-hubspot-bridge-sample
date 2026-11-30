/** Shared error types. Messages never include tokens (spec §7.2-7). */

const EXCERPT_LEN = 500;

export function excerpt(body: string): string {
  return body.length > EXCERPT_LEN ? `${body.slice(0, EXCERPT_LEN)}…` : body;
}

/** Non-2xx HTTP response. `ambiguous` = the write may or may not have been applied. */
export class HttpError extends Error {
  constructor(
    readonly service: "hubspot" | "zoho",
    readonly status: number,
    readonly bodyExcerpt: string,
    readonly path: string,
  ) {
    super(`${service} ${path} -> HTTP ${status}: ${bodyExcerpt}`);
    this.name = "HttpError";
  }

  /** 5xx / 408 responses leave the outcome of a write unknown (spec §7.0-2 step 5). */
  get ambiguous(): boolean {
    return this.status >= 500 || this.status === 408;
  }
}

/** HTTP 429: stop the job, keep cursor and ledger, resume next run (spec §7.5, TC-211). */
export class RateLimitError extends Error {
  constructor(readonly service: "hubspot" | "zoho", readonly path: string) {
    super(`${service} rate limited (429) at ${path}`);
    this.name = "RateLimitError";
  }
}

/** Refresh rejected / token revoked: stop all jobs, state = needs re-authorisation (spec §7.6). */
export class AuthError extends Error {
  constructor(readonly service: "hubspot" | "zoho", detail: string) {
    super(`${service} auth failed: ${detail}`);
    this.name = "AuthError";
  }
}

/**
 * Per-invocation outbound request budget. Workers Free allows 50 external
 * subrequests per invocation, so the pull stops cleanly before hitting it.
 */
export class BudgetExhaustedError extends Error {
  constructor() {
    super("subrequest budget exhausted for this invocation");
    this.name = "BudgetExhaustedError";
  }
}

/** Lock lost / fencing token stale: commits are refused (spec §7.1). */
export class FencingError extends Error {
  constructor(detail: string) {
    super(`fencing check failed: ${detail}`);
    this.name = "FencingError";
  }
}

/** Errors that must abort the whole run (cursor not advanced for the open window). */
export function isFatal(e: unknown): boolean {
  return (
    e instanceof RateLimitError ||
    e instanceof AuthError ||
    e instanceof BudgetExhaustedError ||
    e instanceof FencingError
  );
}

export class Budget {
  private used = 0;
  constructor(readonly limit: number) {}
  take(): void {
    if (this.used >= this.limit) throw new BudgetExhaustedError();
    this.used++;
  }
  get spent(): number {
    return this.used;
  }
  get remaining(): number {
    return Math.max(0, this.limit - this.used);
  }
}
