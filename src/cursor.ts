/**
 * PURE helpers for the composite cursor (Modified_Time, id) — spec §7.0-3, §7.2-1 (G3).
 * P0-6: COQL `ORDER BY Modified_Time ASC, id ASC` works; the id column is lowercase `id`;
 * WHERE is mandatory. Zoho datetimes are ISO 8601 with offset, second precision.
 */

export interface CursorPos {
  modifiedTime: string; // Zoho format, e.g. "2023-12-21T21:45:06+09:00"
  id: string; // numeric string
}

/** Start of time for an empty cursor (COQL needs a concrete WHERE value). */
export const EPOCH_ZOHO = "2000-01-01T00:00:00+00:00";

const DIGITS = /^\d{1,25}$/;

/** IDs are validated as digits before being embedded in COQL (知見集 §2.3). */
export function assertZohoId(id: string): string {
  if (!DIGITS.test(id)) throw new Error(`invalid Zoho id: ${JSON.stringify(id)}`);
  return id;
}

/** Validates a Zoho/ISO datetime string before it is embedded in COQL. */
export function assertZohoDateTime(s: string): string {
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}([+-]\d{2}:\d{2})$/.test(s) || Number.isNaN(Date.parse(s))) {
    throw new Error(`invalid Zoho datetime: ${JSON.stringify(s)}`);
  }
  return s;
}

/** Formats epoch ms as Zoho datetime in UTC with explicit "+00:00" offset. */
export function toZohoDateTime(ms: number): string {
  return new Date(Math.floor(ms / 1000) * 1000).toISOString().replace(/\.\d{3}Z$/, "+00:00");
}

/** Total order on (Modified_Time, id). Times compared as instants, ids numerically. */
export function compareCursor(a: CursorPos, b: CursorPos): number {
  const ta = Date.parse(a.modifiedTime);
  const tb = Date.parse(b.modifiedTime);
  if (ta !== tb) return ta < tb ? -1 : 1;
  const ia = BigInt(a.id);
  const ib = BigInt(b.id);
  return ia === ib ? 0 : ia < ib ? -1 : 1;
}

/**
 * Start of the read window: the stored cursor time minus an overlap, re-read on
 * purpose (§7.0-3 "境界は重ねて取り直して冪等に処理"). Records inside the overlap are
 * processed again; field-group hashes make them no-ops (§7.2-4).
 */
export function windowStart(cursor: CursorPos | null, overlapSeconds: number): CursorPos {
  if (!cursor) return { modifiedTime: EPOCH_ZOHO, id: "0" };
  const ms = Date.parse(cursor.modifiedTime) - overlapSeconds * 1000;
  return { modifiedTime: toZohoDateTime(ms), id: "0" };
}

/**
 * Keyset condition strictly after `pos`. Each and/or joins exactly two terms
 * (COQL bracket rule, 知見集 §2.3).
 */
export function keysetCondition(pos: CursorPos): string {
  const t = assertZohoDateTime(pos.modifiedTime);
  const id = assertZohoId(pos.id);
  return `(Modified_Time > '${t}' or (Modified_Time = '${t}' and id > '${id}'))`;
}

/** First page of a window: everything at or after the window start time. */
export function windowStartCondition(pos: CursorPos): string {
  return `Modified_Time >= '${assertZohoDateTime(pos.modifiedTime)}'`;
}

/** Combines the mandatory scope filter with a cursor condition (2-term and). */
export function scopedWhere(scope: string, cursorCond: string): string {
  const s = scope.trim();
  if (s === "") throw new Error("ZOHO_SCOPE_FILTER is empty");
  return `(${s}) and ${cursorCond}`;
}

export function buildPageQuery(module: string, fields: readonly string[], where: string, limit: number): string {
  if (!/^[A-Za-z_]+$/.test(module)) throw new Error(`invalid module ${module}`);
  return `select ${fields.join(", ")} from ${module} where ${where} order by Modified_Time asc, id asc limit 0, ${limit}`;
}
