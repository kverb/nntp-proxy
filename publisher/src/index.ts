/**
 * nntp-stats-publisher: standalone replacement for the nookie-hosted
 * publish-rollup.sh + export-rollup.py pair.
 *
 * On each 5-minute cron tick:
 *   1. Fetch the gateway export document (bearer token from the
 *      GATEWAY_EXPORT_TOKEN secret; never logged).
 *   2. Compute the rollup with the faithful TS port in rollup.ts.
 *   3. Validate it the way publish-rollup.sh does; a failed fetch or
 *      an invalid rollup writes NOTHING, so a good rollup is never
 *      overwritten by a partial one.
 *   4. Merge the raw counters/events into the per-day archive
 *      objects (archive.ts).
 *   5. Write rollup/latest.json last of the R2 writes as a
 *      STATUS-ONLY snapshot ({exported_at, status, economics}): the
 *      Rutter gateway page is Analytics-Engine-only for every time
 *      series, table and chart, and reads just live provider status
 *      from this object. No historical series are written here any
 *      more; computeRollup still runs so validation and the status
 *      derivation (pool caps included) are unchanged.
 *   6. Write Analytics Engine DELTA points for the entity counters
 *      (analytics.ts), diffing against the previous cycle's totals
 *      kept in state/last-entity-counters.json, then persist the new
 *      state. AE is the hot query layer in front of the permanent
 *      R2 archive and never replaces it; AE failures are caught and
 *      counted and cannot fail the R2 publish, which has already
 *      completed by the time AE is touched.
 *
 * Economics: the export document carries none; the Python took them
 * from the gateway config on nookie. The Worker resolves them in
 * this order: ECONOMICS_JSON var (either a gateway config document
 * with a "listeners" array, or an already-whitelisted economics
 * map) -> economics carried forward from the rollup already in R2
 * -> {} (pool_cap falls back to 10, matching Python-without-config).
 */

import {
  computeRollup, parseTimestamp, pythonStringify, validateRollup,
  type EconomicsMap,
} from "./rollup.ts";
import { applyArchivePlan, planArchive } from "./archive.ts";
import {
  STATE_KEY, applyWriteOutcome, computeEntityDeltas, parseEntityState,
  serializeEntityCounters, writeAnalyticsPoints,
} from "./analytics.ts";
import { extractEntityTotals } from "./entity.ts";

export interface Env {
  GATEWAY_STATS: R2Bucket;
  /** AE dataset nntp_gateway_stats; optional so a deploy without
   *  the binding still publishes to R2 (points counted as skipped). */
  GATEWAY_ANALYTICS?: AnalyticsEngineDataset;
  GATEWAY_EXPORT_TOKEN: string;
  EXPORT_URL: string;
  ECONOMICS_JSON?: string;
}

const ROLLUP_KEY = "rollup/latest.json";

/** The status-only document written at ROLLUP_KEY: live provider
 * status for the Rutter gateway page, nothing historical. Economics
 * ride along so resolveEconomics can keep carrying them forward
 * from the previous snapshot (pool_cap continuity). */
export function statusSnapshotFromRollup(rollup: Rec): Rec {
  return {
    exported_at: rollup.exported_at,
    status: rollup.status,
    economics: rollup.economics,
  };
}

type Rec = Record<string, unknown>;
const isRec = (v: unknown): v is Rec =>
  typeof v === "object" && v !== null && !Array.isArray(v);

async function resolveEconomics(
  env: Env,
): Promise<{ config?: unknown; economics?: EconomicsMap; source: string }> {
  if (env.ECONOMICS_JSON) {
    try {
      const parsed: unknown = JSON.parse(env.ECONOMICS_JSON);
      if (isRec(parsed) && Array.isArray(parsed.listeners)) {
        return { config: parsed, source: "ECONOMICS_JSON config" };
      }
      if (isRec(parsed)) {
        return { economics: parsed as EconomicsMap, source: "ECONOMICS_JSON map" };
      }
      console.error("publisher: ECONOMICS_JSON is not a JSON object; ignoring");
    } catch {
      console.error("publisher: ECONOMICS_JSON is not valid JSON; ignoring");
    }
  }
  // Carry forward what the previous (possibly nookie-published)
  // rollup had, so economics survive the cutover untouched.
  try {
    const prev = await env.GATEWAY_STATS.get(ROLLUP_KEY);
    if (prev) {
      const doc: unknown = JSON.parse(await prev.text());
      if (isRec(doc) && isRec(doc.economics) && Object.keys(doc.economics).length > 0) {
        return { economics: doc.economics as EconomicsMap, source: "previous snapshot" };
      }
    }
  } catch (err) {
    console.error(`publisher: could not read previous snapshot for economics: ${String(err)}`);
  }
  return { economics: {}, source: "none (empty)" };
}

export async function publish(env: Env): Promise<void> {
  let exportDoc: unknown;
  try {
    const resp = await fetch(env.EXPORT_URL, {
      headers: { Authorization: `Bearer ${env.GATEWAY_EXPORT_TOKEN}` },
      signal: AbortSignal.timeout(60_000),
    });
    if (!resp.ok) {
      console.error(`publisher: export fetch failed: HTTP ${resp.status} from ${env.EXPORT_URL}`);
      return;
    }
    exportDoc = await resp.json();
  } catch (err) {
    console.error(`publisher: export fetch failed: ${String(err)}`);
    return;
  }
  if (!isRec(exportDoc)) {
    console.error("publisher: export document is not a JSON object; writing nothing");
    return;
  }

  const eco = await resolveEconomics(env);
  const rollup = computeRollup(exportDoc, { config: eco.config, economics: eco.economics });
  const invalid = validateRollup(rollup);
  if (invalid) {
    console.error(`publisher: rollup validation failed (${invalid}); writing nothing`);
    return;
  }

  const now = parseTimestamp(exportDoc.exported_at) ?? new Date();
  const plan = planArchive(exportDoc, now);
  const merged = await applyArchivePlan(env.GATEWAY_STATS, plan);

  const body = pythonStringify(statusSnapshotFromRollup(rollup));
  await env.GATEWAY_STATS.put(ROLLUP_KEY, body, {
    httpMetadata: { contentType: "application/json" },
  });

  // Analytics Engine DELTA points, strictly after every R2
  // rollup/archive write: failures are counted and logged (never
  // thrown), and even a failure to compute the deltas or persist
  // the delta state must not fail this publish. The state object
  // holds the previous cycle's cumulative entity counters; see
  // analytics.ts for the cycle rules. Series whose point did not
  // land keep their previous baseline (applyWriteOutcome), so a
  // failed cycle retries its deltas instead of losing them.
  let ae: { written: number; failed: number; skipped: number } = { written: 0, failed: 0, skipped: 0 };
  let aeInfo = "seeded=false, reseeded=0, firstSeen=0, state=not-written";
  try {
    const totals = extractEntityTotals(exportDoc);
    if (totals.size === 0) {
      // Legacy-only export: nothing to delta, and leave any existing
      // baseline untouched rather than wiping it.
      aeInfo = "no entity rows (state untouched)";
    } else {
      let previous: Map<string, number> | null = null;
      try {
        const stateObj = await env.GATEWAY_STATS.get(STATE_KEY);
        previous = parseEntityState(stateObj ? await stateObj.text() : null);
      } catch (err) {
        console.error(`publisher: AE state read failed (seeding this cycle): ${String(err)}`);
        previous = null;
      }
      const plan = computeEntityDeltas(totals, previous);
      const result = writeAnalyticsPoints(env.GATEWAY_ANALYTICS, plan.points);
      ae = result;
      const nextCounters = applyWriteOutcome(plan, result);
      let stateWritten = false;
      try {
        await env.GATEWAY_STATS.put(
          STATE_KEY,
          serializeEntityCounters(nextCounters, String(rollup.exported_at)),
          { httpMetadata: { contentType: "application/json" } },
        );
        stateWritten = true;
      } catch (err) {
        // Points that landed will be re-emitted next cycle against
        // the stale baseline; surface it loudly rather than hide it.
        console.error(`publisher: AE state write failed: ${String(err)}`);
      }
      aeInfo =
        `seeded=${plan.seeded}, reseeded=${plan.reseeded.length}` +
        (plan.reseeded.length ? ` [${plan.reseeded.join(", ")}]` : "") +
        `, firstSeen=${plan.firstSeen}, state=${stateWritten ? "written" : "FAILED"}`;
    }
  } catch (err) {
    console.error(`publisher: AE write failed: ${String(err)}`);
  }
  if (ae.failed > 0) {
    console.error(
      `publisher: AE writes degraded: ${ae.failed} point(s) failed, ${ae.written} written (R2 publish unaffected)`,
    );
  }

  const counters = Array.isArray(exportDoc.counters) ? exportDoc.counters.length : 0;
  const events = Array.isArray(exportDoc.events) ? exportDoc.events.length : 0;
  console.log(
    `publisher: OK ${ROLLUP_KEY} status-only (${body.length} bytes) ` +
    `exported_at=${String(rollup.exported_at)} economics=${eco.source} ` +
    `counters=${counters} events=${events} ` +
    `ae(written=${ae.written}, failed=${ae.failed}, skipped=${ae.skipped}, ${aeInfo}) ` +
    `archive=[${merged.map((m) => `${m.key}:${m.total}`).join(", ")}] ` +
    `skipped(oldCounters=${plan.skippedCountersOld}, badMinute=${plan.skippedCountersBadMinute}, ` +
    `oldEvents=${plan.skippedEventsOld}, noRowid=${plan.skippedEventsNoRowid}, ` +
    `badEventTs=${plan.eventsUnparseableTs})`,
  );
}

export default {
  async scheduled(_event: ScheduledEvent, env: Env, _ctx: ExecutionContext): Promise<void> {
    await publish(env);
  },
  // No HTTP surface: publishing is cron-only, deliberately not
  // triggerable over the wire.
  async fetch(): Promise<Response> {
    return new Response("nntp-stats-publisher: cron only\n", {
      headers: { "content-type": "text/plain; charset=utf-8" },
    });
  },
};
