/**
 * Analytics Engine writes: the hot, ~3-month-retention query layer
 * in front of the permanent R2 archive. AE never replaces the
 * archive or the rollup.
 *
 * AE-NATIVE CUTOVER (this file): points are now DELTAS of the
 * cumulative entity counters (provider x client x metric, from
 * entity.ts), not per-cycle snapshots of the rollup's "all" window.
 * SUM(doubles) per series over post-cutover points is therefore
 * cumulative traffic. The pre-cutover snapshot points (8 doubles,
 * blobs [provider, gateway, ""]) are abandoned in place: their
 * semantics are incompatible, no backfill or migration is done,
 * and queries must use post-cutover data only. Retention expires
 * them naturally.
 *
 * Point shape (dataset nntp_gateway_stats, binding
 * GATEWAY_ANALYTICS). Positions are fixed; append, never reorder:
 *
 *   indexes[0]  provider   -> SQL index1 (the sampled dimension)
 *   blobs[0]    provider   -> blob1
 *   blobs[1]    client     -> blob2
 *   blobs[2]    metric     -> blob3: requests.hit | requests.miss |
 *               requests.error | bytes.down | auth.fail
 *               (bytes and requests are separate metrics)
 *   doubles[0]  delta = current cumulative - previous cumulative
 *
 * Delta state: the previous cycle's cumulative entity counters are
 * kept in the GATEWAY_STATS bucket at STATE_KEY
 * ("state/last-entity-counters.json") as
 *   {version:1, exported_at, counters:{provider:{client:{metric:n}}}}
 *
 * Cycle rules (computeEntityDeltas):
 *  - No usable previous state (first cycle / unreadable / malformed):
 *    write NO points; seed the state with the current totals.
 *  - delta > 0: emit a point. delta == 0: no point (idle series do
 *    not spam AE; SUM is unaffected).
 *  - delta < 0 (gateway restart / counter reset / export window
 *    slide-out): skip the point for that series and reseed it to
 *    the current value; other series are unaffected.
 *  - A series with no previous value (first sighting) is seeded
 *    silently, like a per-series first cycle: emitting its whole
 *    cumulative snapshot as one delta would dump history into a
 *    single 5-minute point.
 *  - A series absent from the current totals drops out of the next
 *    state; if it reappears it is a first sighting again.
 *
 * State advancement vs. write failures (applyWriteOutcome): the
 * next state advances a series ONLY if its point actually landed.
 * A series whose write failed (or was skipped for want of a
 * binding) keeps its previous baseline, so the next cycle retries
 * the full delta -- no silent loss, no double count of a point
 * that never landed. Seeded/reseeded/zero-delta series attempted
 * no point and always advance. Seed cycles write state even
 * without a binding (pure R2 bookkeeping).
 *
 * Failure isolation: writeAnalyticsPoints() never throws. Each
 * point is written in its own try/catch, failures are counted and
 * logged, and publish() calls all of this only after the R2
 * archive and rollup writes have already succeeded -- an AE
 * outage can lose hot-layer points for a cycle, never R2 data.
 */

import {
  ENTITY_METRICS,
  type EntityMetric,
  type EntityTotals,
} from "./entity.ts";

type Rec = Record<string, unknown>;
const isRec = (v: unknown): v is Rec =>
  typeof v === "object" && v !== null && !Array.isArray(v);

export const STATE_KEY = "state/last-entity-counters.json";
export const STATE_VERSION = 1;

/** Plain-object form of EntityTotals, as stored in the state object. */
export type EntityStateCounters = Record<string, Record<string, Record<string, number>>>;

export interface AnalyticsPoint {
  indexes: string[];
  blobs: string[];
  doubles: number[];
}

/** Minimal AE surface used here (satisfied by AnalyticsEngineDataset). */
export interface AnalyticsDataset {
  writeDataPoint(event?: AnalyticsEngineDataPoint): void;
}

const cmpStr = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);

const seriesKey = (provider: string, client: string, metric: string): string =>
  JSON.stringify([provider, client, metric]);

export function totalsToState(totals: EntityTotals): EntityStateCounters {
  const out: EntityStateCounters = {};
  for (const provider of [...totals.keys()].sort(cmpStr)) {
    const byClient: Record<string, Record<string, number>> = {};
    for (const client of [...totals.get(provider)!.keys()].sort(cmpStr)) {
      const byMetric: Record<string, number> = {};
      for (const m of ENTITY_METRICS) {
        const v = totals.get(provider)!.get(client)!.get(m);
        if (v !== undefined) byMetric[m] = v;
      }
      byClient[client] = byMetric;
    }
    out[provider] = byClient;
  }
  return out;
}

/**
 * Parse a state object's text into flat series -> value. Returns
 * null for missing/malformed state, which callers treat as a seed
 * cycle (no points, write fresh state).
 */
export function parseEntityState(text: string | null): Map<string, number> | null {
  if (!text) return null;
  let doc: unknown;
  try { doc = JSON.parse(text); } catch { return null; }
  if (!isRec(doc) || !isRec(doc.counters)) return null;
  const flat = new Map<string, number>();
  for (const [provider, byClient] of Object.entries(doc.counters)) {
    if (!isRec(byClient)) continue;
    for (const [client, byMetric] of Object.entries(byClient)) {
      if (!isRec(byMetric)) continue;
      for (const [metric, v] of Object.entries(byMetric)) {
        const n = Number(v);
        if (Number.isFinite(n)) flat.set(seriesKey(provider, client, metric), n);
      }
    }
  }
  return flat;
}

export function serializeEntityState(totals: EntityTotals, exportedAt: string): string {
  return JSON.stringify({
    version: STATE_VERSION,
    exported_at: exportedAt,
    counters: totalsToState(totals),
  });
}

export interface DeltaPlan {
  /** Points to write, ordered by provider, client, then metric declaration order. */
  points: AnalyticsPoint[];
  /** True when there was no usable previous state (seed cycle). */
  seeded: boolean;
  /** Series skipped+reseeded due to a negative delta ("provider/client/metric"). */
  reseeded: string[];
  /** Series first seen this cycle, seeded silently. */
  firstSeen: number;
  /**
   * Next-state counters BEFORE write outcomes are applied: exactly
   * the current totals. Use applyWriteOutcome() with the write
   * result to get the state that may be persisted.
   */
  nextCounters: EntityStateCounters;
  /** seriesKey -> previous value, for applyWriteOutcome(). Null on seed cycles. */
  previous: Map<string, number> | null;
  /** Flat current values by seriesKey. */
  current: Map<string, number>;
}

/**
 * Diff current cumulative entity totals against the previous
 * cycle's flat state (see header for the cycle rules).
 */
export function computeEntityDeltas(
  totals: EntityTotals,
  previous: Map<string, number> | null,
): DeltaPlan {
  const current = new Map<string, number>();
  const series: Array<{ provider: string; client: string; metric: EntityMetric; value: number }> = [];
  for (const provider of [...totals.keys()].sort(cmpStr)) {
    for (const client of [...totals.get(provider)!.keys()].sort(cmpStr)) {
      for (const metric of ENTITY_METRICS) {
        const v = totals.get(provider)!.get(client)!.get(metric);
        if (v === undefined) continue;
        current.set(seriesKey(provider, client, metric), v);
        series.push({ provider, client, metric, value: v });
      }
    }
  }
  const nextCounters = totalsToState(totals);
  if (previous === null) {
    return { points: [], seeded: true, reseeded: [], firstSeen: series.length, nextCounters, previous, current };
  }
  const points: AnalyticsPoint[] = [];
  const reseeded: string[] = [];
  let firstSeen = 0;
  for (const s of series) {
    const prev = previous.get(seriesKey(s.provider, s.client, s.metric));
    if (prev === undefined) { firstSeen++; continue; } // seed silently
    const delta = s.value - prev;
    if (delta > 0) {
      points.push({ indexes: [s.provider], blobs: [s.provider, s.client, s.metric], doubles: [delta] });
    } else if (delta < 0) {
      reseeded.push(`${s.provider}/${s.client}/${s.metric}`);
    }
    // delta == 0: no point.
  }
  return { points, seeded: false, reseeded, firstSeen, nextCounters, previous, current };
}

export interface AnalyticsWriteResult {
  /** Points handed to AE without a throw. */
  written: number;
  /** Points whose writeDataPoint call threw (logged individually). */
  failed: number;
  /** Points not attempted because no dataset binding is present. */
  skipped: number;
  /** The points that did not land (failed or skipped), for state rollback. */
  unlanded: AnalyticsPoint[];
}

/**
 * Write every point, isolating failures per point: a throw on one
 * series neither stops the remaining writes nor propagates to the
 * caller, so the R2 publish is unaffected. An absent binding (e.g.
 * a deploy predating the AE binding) is a counted skip, not an error.
 */
export function writeAnalyticsPoints(
  dataset: AnalyticsDataset | undefined,
  points: AnalyticsPoint[],
): AnalyticsWriteResult {
  if (!dataset) return { written: 0, failed: 0, skipped: points.length, unlanded: [...points] };
  let written = 0;
  let failed = 0;
  const unlanded: AnalyticsPoint[] = [];
  for (const point of points) {
    try {
      dataset.writeDataPoint(point);
      written++;
    } catch (err) {
      failed++;
      unlanded.push(point);
      console.error(
        `publisher: AE write failed for ${point.blobs.join("/")} : ${String(err)}`,
      );
    }
  }
  return { written, failed, skipped: 0, unlanded };
}

/**
 * Produce the persistable next state from a plan + write outcome:
 * start from the current totals, then roll every series whose
 * point did not land back to its previous baseline so its delta
 * is retried next cycle. On a seed cycle there is nothing to roll
 * back (no points were attempted) and the seed is returned as-is.
 */
export function applyWriteOutcome(plan: DeltaPlan, result: AnalyticsWriteResult): EntityStateCounters {
  const next: EntityStateCounters = JSON.parse(JSON.stringify(plan.nextCounters)) as EntityStateCounters;
  if (plan.previous === null || result.unlanded.length === 0) return next;
  for (const p of result.unlanded) {
    const [provider, client, metric] = p.blobs;
    if (!provider || !client || !metric) continue;
    const prev = plan.previous.get(seriesKey(provider, client, metric));
    if (prev === undefined) continue;
    next[provider] ??= {};
    next[provider][client] ??= {};
    next[provider][client][metric] = prev;
  }
  return next;
}

/** Serialize an already-adjusted counters object as a state document. */
export function serializeEntityCounters(counters: EntityStateCounters, exportedAt: string): string {
  return JSON.stringify({ version: STATE_VERSION, exported_at: exportedAt, counters });
}
