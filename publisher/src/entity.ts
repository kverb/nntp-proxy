/**
 * Entity counter rows: provider x client x metric grain carried in
 * the gateway export's counters array alongside the legacy usenet.*
 * rows. Two wire forms are accepted, preferring the structured one:
 *
 *   structured (current gateway):
 *     {"entity":"<provider>","metric":"requests.hit",
 *      "client":"<client>","minute":"...","res":"m","value":2}
 *   dot-key (46b103c gateway):
 *     {"counter":"entity.<provider>.requests.hit.<client>", ...}
 *
 * The dot-key parse splits on the earliest known ".<metric>."
 * marker (never naive dot-splitting), so providers and clients
 * containing dots or spaces survive. This mirrors
 * parseEntityCounter in the gateway's export.go.
 *
 * Entity rows describe the SAME traffic as the legacy totals: they
 * feed the rollup's entity_breakdown view and the AE delta points,
 * never the legacy windows/series/client totals (no double count).
 */

type Rec = Record<string, unknown>;
const isRec = (v: unknown): v is Rec =>
  typeof v === "object" && v !== null && !Array.isArray(v);

export const ENTITY_METRICS = [
  "requests.hit", "requests.miss", "requests.error", "bytes.down", "auth.fail",
] as const;
export type EntityMetric = (typeof ENTITY_METRICS)[number];

const METRIC_SET = new Set<string>(ENTITY_METRICS);

export interface EntityRow {
  provider: string;
  client: string;
  metric: EntityMetric;
  value: number;
}

/** Parse "entity.<provider>.<metric>.<client>" on the metric marker. */
export function parseEntityCounter(
  counter: string,
): { provider: string; client: string; metric: EntityMetric } | null {
  if (!counter.startsWith("entity.")) return null;
  const rest = counter.slice("entity.".length);
  let best: { idx: number; metric: EntityMetric } | null = null;
  for (const m of ENTITY_METRICS) {
    const idx = rest.indexOf("." + m + ".");
    if (idx >= 0 && (best === null || idx < best.idx)) best = { idx, metric: m };
  }
  if (best === null) return null;
  const provider = rest.slice(0, best.idx);
  const client = rest.slice(best.idx + best.metric.length + 2);
  if (!provider || !client) return null;
  return { provider, client, metric: best.metric };
}

/** The dot-key spelling of an entity series (archive + state keys). */
export function entityCounterName(provider: string, metric: string, client: string): string {
  return `entity.${provider}.${metric}.${client}`;
}

const toInt = (v: unknown): number => {
  if (!v) return 0;
  const n = Number(v);
  return Number.isFinite(n) ? Math.trunc(n) : 0;
};

/**
 * Parse one counters-array row as an entity row, preferring the
 * structured object form and falling back to the dot-key form.
 * Returns null for legacy/non-entity/malformed rows.
 */
export function parseEntityRow(row: unknown): EntityRow | null {
  if (!isRec(row)) return null;
  const { entity, metric, client } = row;
  if (
    typeof entity === "string" && entity &&
    typeof metric === "string" && METRIC_SET.has(metric) &&
    typeof client === "string" && client
  ) {
    return { provider: entity, client, metric: metric as EntityMetric, value: toInt(row.value) };
  }
  if (typeof row.counter === "string") {
    const parsed = parseEntityCounter(row.counter);
    if (parsed) return { ...parsed, value: toInt(row.value) };
  }
  return null;
}

/**
 * Cumulative entity totals over one export document:
 * provider -> client -> metric -> summed value across every row
 * (every minute/res tier present in the export). This is the single
 * extraction both the rollup breakdown and the AE delta computation
 * consume, so the two can never disagree.
 */
export type EntityTotals = Map<string, Map<string, Map<EntityMetric, number>>>;

export function extractEntityTotals(exportDoc: unknown): EntityTotals {
  const totals: EntityTotals = new Map();
  if (!isRec(exportDoc)) return totals;
  const counters = Array.isArray(exportDoc.counters) ? exportDoc.counters : [];
  for (const row of counters) {
    const e = parseEntityRow(row);
    if (!e) continue;
    if (!isRec(row) || typeof row.minute !== "string") continue; // match computeRollup
    let byClient = totals.get(e.provider);
    if (!byClient) { byClient = new Map(); totals.set(e.provider, byClient); }
    let byMetric = byClient.get(e.client);
    if (!byMetric) { byMetric = new Map(); byClient.set(e.client, byMetric); }
    byMetric.set(e.metric, (byMetric.get(e.metric) ?? 0) + e.value);
  }
  return totals;
}

export function entityTotalsIsEmpty(totals: EntityTotals): boolean {
  return totals.size === 0;
}
