/**
 * Analytics Engine writes: the hot, ~3-month-retention query layer
 * in front of the permanent R2 archive. AE never replaces the
 * archive or the rollup; one point per provider per publish cycle,
 * written going forward only (no backfill).
 *
 * Points are built from the same data the R2 rollup publishes --
 * windows.all.providers, computed from the export document by
 * computeRollup() -- so AE can never disagree with
 * rollup/latest.json for a cycle. The doubles are therefore a
 * per-cycle SNAPSHOT of the cumulative "all" window, exactly as
 * published in R2: query the latest point per provider (or
 * difference successive points), do not SUM doubles across points.
 *
 * AE schema (dataset nntp_gateway_stats, binding
 * GATEWAY_ANALYTICS). Positions are fixed; append, never reorder:
 *
 *   indexes[0]  provider name          -> SQL index1
 *               (the sampled dimension; ~10 providers)
 *   blobs[0]    provider name          -> blob1 (same value, so
 *               queries can filter/group on it as a column)
 *   blobs[1]    gateway id             -> blob2 (exportDoc
 *               gateway_id, "unknown" when absent, as in archive.ts)
 *   blobs[2]    client                 -> blob3, "" for every
 *               provider point: the export has no per-(provider,
 *               client) grain (client counters are
 *               usenet.client.<user>.attempts|hits|bytes only --
 *               see parse_counter in export-rollup.py), so no
 *               client value is invented and no client rows are
 *               merged into provider points. The slot is reserved
 *               so the schema is stable if that grain ever exists.
 *   doubles     the ProviderStats scalar fields the rollup
 *               publishes, in rollup order (AE_DOUBLE_FIELDS):
 *               [0] attempts (requests)  [1] hits     [2] misses
 *               [3] errors               [4] bytes    [5] sole_source
 *               [6] rescue_attempts      [7] rescue_hits
 *
 * The per-age-bucket attempts/hits breakdown the rollup also
 * publishes is deliberately not duplicated here: the eight scalars
 * are the counters the export carries per provider, and age
 * slicing stays available in the rollup and the R2 archive.
 *
 * Failure isolation: writeAnalyticsPoints() never throws. Each
 * point is written in its own try/catch, failures are counted and
 * logged, and publish() calls it only after the R2 archive and
 * rollup writes have already succeeded -- an AE outage can lose
 * hot-layer points for a cycle, never R2 data.
 */

type Rec = Record<string, unknown>;
const isRec = (v: unknown): v is Rec =>
  typeof v === "object" && v !== null && !Array.isArray(v);

/** ProviderStats scalar fields, in doubles[] order. */
export const AE_DOUBLE_FIELDS = [
  "attempts", "hits", "misses", "errors", "bytes",
  "sole_source", "rescue_attempts", "rescue_hits",
] as const;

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

const toDouble = (v: unknown): number => {
  const n = Number(v);
  return Number.isFinite(n) ? n : 0;
};

/**
 * One AE point per provider in the rollup's windows.all.providers
 * (the provider set the rollup publishes: proxy/unparseable
 * counters already excluded by computeRollup). Providers are
 * emitted sorted by name for deterministic logs and tests.
 * Returns [] for a malformed export/rollup pair.
 */
export function buildAnalyticsPoints(
  exportDoc: unknown,
  rollup: unknown,
): AnalyticsPoint[] {
  if (!isRec(exportDoc) || !isRec(rollup)) return [];
  const gw =
    typeof exportDoc.gateway_id === "string" && exportDoc.gateway_id
      ? exportDoc.gateway_id
      : "unknown";
  const windows = isRec(rollup.windows) ? rollup.windows : {};
  const all = isRec(windows.all) ? windows.all : {};
  const providers = isRec(all.providers) ? all.providers : {};
  const points: AnalyticsPoint[] = [];
  for (const provider of Object.keys(providers).sort(cmpStr)) {
    const stats = providers[provider];
    if (!isRec(stats)) continue;
    points.push({
      indexes: [provider],
      // blob3 (client) is "": the source data has no client at
      // provider grain (see header).
      blobs: [provider, gw, ""],
      doubles: AE_DOUBLE_FIELDS.map((f) => toDouble(stats[f])),
    });
  }
  return points;
}

export interface AnalyticsWriteResult {
  /** Points handed to AE without a throw. */
  written: number;
  /** Points whose writeDataPoint call threw (logged individually). */
  failed: number;
  /** Points not attempted because no dataset binding is present. */
  skipped: number;
}

/**
 * Write every point, isolating failures per point: a throw on one
 * provider neither stops the remaining writes nor propagates to
 * the caller, so the R2 publish is unaffected. An absent binding
 * (e.g. a deploy predating the AE binding) is a counted skip,
 * not an error.
 */
export function writeAnalyticsPoints(
  dataset: AnalyticsDataset | undefined,
  points: AnalyticsPoint[],
): AnalyticsWriteResult {
  if (!dataset) return { written: 0, failed: 0, skipped: points.length };
  let written = 0;
  let failed = 0;
  for (const point of points) {
    try {
      dataset.writeDataPoint(point);
      written++;
    } catch (err) {
      failed++;
      console.error(
        `publisher: AE write failed for provider ${point.blobs[0] ?? "?"}: ${String(err)}`,
      );
    }
  }
  return { written, failed, skipped: 0 };
}
