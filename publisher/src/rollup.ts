/**
 * Faithful TypeScript port of scripts/export-rollup.py (the spec).
 *
 * Parity rules honoured here, because the golden test byte-diffs the
 * output against the Python exporter:
 *  - Object key insertion order matches the Python dict order
 *    everywhere (Python dumps with sort_keys=False).
 *  - Window cutoffs compare the raw `minute` STRINGS, as Python does.
 *  - Series providers/clients are emitted sorted; window providers
 *    and clients keep first-seen order, as Python dicts do.
 *  - Sorting uses plain code-unit comparison (Python str ordering),
 *    never localeCompare.
 *  - pythonStringify() reproduces json.dump(..., indent=2) bytes,
 *    including ensure_ascii \uXXXX escaping.
 *
* Economics: this publisher still ignores exportDoc.economics.
 * The Python script reads economics from a gateway
 * config file (--config / /etc/nntp-proxy/config.json), whitelisting
 * ECO_FIELDS. This port takes that config (or an already-whitelisted
 * economics map, e.g. carried forward from the previous rollup) as
 * an input; with neither, economics is {} and every pool_cap falls
 * back to DEFAULT_POOL_CAP, exactly like the Python without a config.
 */

import { ENTITY_METRICS, parseEntityRow } from "./entity.ts";

export const AGE_BUCKETS = [
  "0-7d", "8-30d", "31-90d", "91-365d", "366-730d", "gt730d", "unknown",
] as const;

// Longest suffixes first: "rescue.attempts" must win over "attempts",
// or provider "X.rescue" would be invented.
const SCALAR_SUFFIXES: ReadonlyArray<readonly [string, string]> = [
  ["rescue.attempts", "rescue_attempts"],
  ["rescue.hits", "rescue_hits"],
  ["sole_source", "sole_source"],
  ["attempts", "attempts"],
  ["hits", "hits"],
  ["misses", "misses"],
  ["errors", "errors"],
  ["bytes", "bytes"],
];

export const ECO_FIELDS = [
  "type", "backbone", "max_connections", "price_cents", "currency",
  "term_months", "renews_at", "block_total_bytes",
  "block_used_baseline_bytes", "block_started_at",
] as const;

export const DEFAULT_POOL_CAP = 10; // mirrors newGateway() in gateway.go

type Rec = Record<string, unknown>;

function isRec(v: unknown): v is Rec {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/** Python `int(value or 0)`: falsy -> 0, floats truncate toward zero. */
function toInt(v: unknown): number {
  if (!v) return 0;
  const n = Number(v);
  return Number.isFinite(n) ? Math.trunc(n) : 0;
}

/** Python str ordering (code points; code units agree on the BMP). */
function cmpStr(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

export interface ProviderStats {
  attempts: number; hits: number; misses: number; errors: number;
  bytes: number; sole_source: number;
  rescue_attempts: number; rescue_hits: number;
  age: Record<string, { attempts: number; hits: number }>;
}

function emptyProvider(): ProviderStats {
  const age: Record<string, { attempts: number; hits: number }> = {};
  for (const b of AGE_BUCKETS) age[b] = { attempts: 0, hits: 0 };
  return {
    attempts: 0, hits: 0, misses: 0, errors: 0, bytes: 0,
    sole_source: 0, rescue_attempts: 0, rescue_hits: 0, age,
  };
}

type ParsedCounter =
  | { kind: "client"; name: string; field: string; bucket: null }
  | { kind: "provider"; name: string; field: string; bucket: string | null };

/** Port of parse_counter(): parse by known suffix, never dot-splitting. */
export function parseCounter(counter: string): ParsedCounter | null {
  if (!counter.startsWith("usenet.")) return null;
  const rest = counter.slice("usenet.".length);
  if (rest.startsWith("proxy.")) return null;
  if (rest.startsWith("client.")) {
    const body = rest.slice("client.".length);
    for (const suffix of ["attempts", "hits", "bytes"] as const) {
      if (body.endsWith("." + suffix) && body.length > suffix.length + 1) {
        return { kind: "client", name: body.slice(0, -(suffix.length + 1)), field: suffix, bucket: null };
      }
    }
    return null;
  }
  for (const bucket of AGE_BUCKETS) {
    for (const field of ["attempts", "hits"] as const) {
      const suffix = `.age.${bucket}.${field}`;
      if (rest.endsWith(suffix) && rest.length > suffix.length) {
        return { kind: "provider", name: rest.slice(0, -suffix.length), field, bucket };
      }
    }
  }
  for (const [suffix, field] of SCALAR_SUFFIXES) {
    if (rest.endsWith("." + suffix) && rest.length > suffix.length + 1) {
      return { kind: "provider", name: rest.slice(0, -(suffix.length + 1)), field, bucket: null };
    }
  }
  return null;
}

/** Parse an RFC3339-ish timestamp to a Date, or null (parse_timestamp). */
export function parseTimestamp(value: unknown): Date | null {
  if (typeof value !== "string" || !value) return null;
  const t = Date.parse(value);
  return Number.isFinite(t) ? new Date(t) : null;
}

/** strftime("%Y-%m-%dT%H:%M:%SZ") in UTC. */
export function formatTs(d: Date): string {
  return d.toISOString().slice(0, 19) + "Z";
}

export type EconomicsMap = Record<string, Record<string, unknown>>;

/**
 * Port of the config -> economics derivation: for each config
 * listener, whitelist ECO_FIELDS from listener.economics, fall back
 * max_connections to the listener's own value then DEFAULT_POOL_CAP.
 * Returns the economics map plus per-provider pool caps.
 */
export function economicsFromConfig(cfg: unknown): {
  economics: EconomicsMap;
  poolCaps: Map<string, number>;
} {
  const economics: EconomicsMap = {};
  const poolCaps = new Map<string, number>();
  const listeners = isRec(cfg) && Array.isArray(cfg.listeners) ? cfg.listeners : [];
  for (const raw of listeners) {
    if (!isRec(raw)) continue;
    const name = raw.name;
    if (typeof name !== "string" || !name) continue;
    const eco = isRec(raw.economics) ? raw.economics : {};
    const entry: Record<string, unknown> = {};
    for (const f of ECO_FIELDS) entry[f] = eco[f] ?? null;
    if (entry.max_connections === null || entry.max_connections === undefined) {
      // listener.get("max_connections", DEFAULT): an explicit null in
      // the listener stays null in the entry, like the Python.
      entry.max_connections =
        "max_connections" in raw ? raw.max_connections : DEFAULT_POOL_CAP;
    }
    economics[name] = entry;
    poolCaps.set(name, toInt(entry.max_connections) || DEFAULT_POOL_CAP);
  }
  return { economics, poolCaps };
}

/** Pool caps for an already-whitelisted economics map (carry-forward). */
function poolCapsFromEconomics(economics: EconomicsMap): Map<string, number> {
  const poolCaps = new Map<string, number>();
  for (const [name, entry] of Object.entries(economics)) {
    poolCaps.set(name, toInt(isRec(entry) ? entry.max_connections : 0) || DEFAULT_POOL_CAP);
  }
  return poolCaps;
}

export interface RollupOptions {
  /** Gateway config document ({listeners: [...]}), Python --config. */
  config?: unknown;
  /** Already-whitelisted economics map; ignored when config is given. */
  economics?: EconomicsMap;
  /** Fallback "now" when exported_at is missing/unparseable. */
  now?: Date;
}

interface Totals { attempts: number; hits: number; bytes: number }
const emptyTotals = (): Totals => ({ attempts: 0, hits: 0, bytes: 0 });

/** Compute the rollup document from a gateway export document. */
export function computeRollup(exportDoc: unknown, opts: RollupOptions = {}): Rec {
  if (!isRec(exportDoc)) throw new Error("export document is not a JSON object");
  const doc = exportDoc;

  let economics: EconomicsMap;
  let poolCaps: Map<string, number>;
  if (opts.config !== undefined) {
    ({ economics, poolCaps } = economicsFromConfig(opts.config));
  } else if (opts.economics !== undefined) {
    economics = opts.economics;
    poolCaps = poolCapsFromEconomics(economics);
  } else {
    economics = {};
    poolCaps = new Map();
  }

  const now = parseTimestamp(doc.exported_at) ?? opts.now ?? new Date();
  const HOUR = 3_600_000;
  const cutoffs: Array<readonly [string, string | null]> = [
    ["24h", formatTs(new Date(now.getTime() - 24 * HOUR))],
    ["30d", formatTs(new Date(now.getTime() - 30 * 24 * HOUR))],
    ["all", null],
  ];

  interface WindowAgg {
    providers: Map<string, ProviderStats>;
    clients: Map<string, Totals>;
  }
  const windows = new Map<string, WindowAgg>();
  for (const [w] of cutoffs) windows.set(w, { providers: new Map(), clients: new Map() });
  const clients = new Map<string, { username: string } & Totals>();

  // Hourly series over the last 14 days (336 buckets, last = current
  // partial hour). Minute rows aggregate into their hour; hour rows
  // land directly; day rows never feed the series.
  const seriesEndHour = new Date(now.getTime());
  seriesEndHour.setUTCMinutes(0, 0, 0);
  const seriesStartMs = seriesEndHour.getTime() - (14 * 24 - 1) * HOUR;
  interface SeriesBucket {
    total: Totals;
    providers: Map<string, Totals>;
    clients: Map<string, Totals>;
  }
  const seriesBuckets = new Map<string, SeriesBucket>();
  const bucketOrder: string[] = [];
  for (let i = 0; i < 14 * 24; i++) {
    const t = formatTs(new Date(seriesStartMs + i * HOUR));
    bucketOrder.push(t);
    seriesBuckets.set(t, { total: emptyTotals(), providers: new Map(), clients: new Map() });
  }
  const seriesBucket = (minute: string, res: unknown): string | null => {
    if (res !== "m" && res !== "h") return null;
    const dt = parseTimestamp(minute);
    if (!dt) return null;
    dt.setUTCMinutes(0, 0, 0);
    const key = formatTs(dt);
    return seriesBuckets.has(key) ? key : null;
  };

  // Entity rows (structured or dot-key) feed only the
  // provider x client x metric breakdown below: they describe the
  // same traffic as the legacy totals, so they must never reach the
  // windows/series/clients aggregation (no double count).
  const entityAgg = new Map<string, Map<string, Map<string, number>>>();

  const counters = Array.isArray(doc.counters) ? doc.counters : [];
  for (const row of counters) {
    if (!isRec(row)) continue;
    const ent = parseEntityRow(row);
    if (ent) {
      if (typeof row.minute !== "string") continue;
      let byClient = entityAgg.get(ent.provider);
      if (!byClient) { byClient = new Map(); entityAgg.set(ent.provider, byClient); }
      let byMetric = byClient.get(ent.client);
      if (!byMetric) { byMetric = new Map(); byClient.set(ent.client, byMetric); }
      byMetric.set(ent.metric, (byMetric.get(ent.metric) ?? 0) + ent.value);
      continue;
    }
    const counter = row.counter;
    if (typeof counter !== "string") continue;
    const minute = row.minute;
    if (typeof minute !== "string") continue;
    const parsed = parseCounter(counter);
    if (!parsed) continue;
    const { kind, name, field, bucket } = parsed;
    const value = toInt(row.value);
    if (kind === "client") {
      let c = clients.get(name);
      if (!c) { c = { username: name, attempts: 0, hits: 0, bytes: 0 }; clients.set(name, c); }
      (c as Totals)[field as keyof Totals] += value;
      for (const [window, cutoff] of cutoffs) {
        if (cutoff !== null && minute < cutoff) continue;
        const wc = windows.get(window)!.clients;
        let entry = wc.get(name);
        if (!entry) { entry = emptyTotals(); wc.set(name, entry); }
        entry[field as keyof Totals] += value;
      }
      const key = seriesBucket(minute, row.res);
      if (key !== null) {
        const sc = seriesBuckets.get(key)!.clients;
        let entry = sc.get(name);
        if (!entry) { entry = emptyTotals(); sc.set(name, entry); }
        entry[field as keyof Totals] += value;
      }
      continue;
    }
    for (const [window, cutoff] of cutoffs) {
      if (cutoff !== null && minute < cutoff) continue;
      const providers = windows.get(window)!.providers;
      let p = providers.get(name);
      if (!p) { p = emptyProvider(); providers.set(name, p); }
      if (bucket !== null) p.age[bucket]![field as "attempts" | "hits"] += value;
      else (p as unknown as Record<string, number>)[field]! += value;
    }
    if (bucket === null && (field === "attempts" || field === "hits" || field === "bytes")) {
      const key = seriesBucket(minute, row.res);
      if (key !== null) {
        const entry = seriesBuckets.get(key)!;
        entry.total[field as keyof Totals] += value;
        let prov = entry.providers.get(name);
        if (!prov) { prov = emptyTotals(); entry.providers.set(name, prov); }
        prov[field as keyof Totals] += value;
      }
    }
  }

  const status: Array<Rec> = [];
  const seen = new Set<string>();
  const statusRows = Array.isArray(doc.gateway_status) ? doc.gateway_status : [];
  for (const row of statusRows) {
    if (!isRec(row)) continue;
    const provider = row.provider;
    if (typeof provider !== "string" || !provider) continue;
    seen.add(provider);
    status.push({
      name: provider,
      state: row.state ?? null,
      breaker: row.breaker ?? null,
      pool_in_use: toInt(row.pool_in_use),
      pool_cap: poolCaps.get(provider) ?? DEFAULT_POOL_CAP,
    });
  }
  for (const name of Object.keys(economics)) {
    if (!seen.has(name)) {
      status.push({
        name, state: "down", breaker: "unknown",
        pool_in_use: 0, pool_cap: poolCaps.get(name) ?? DEFAULT_POOL_CAP,
      });
    }
  }
  status.sort((a, b) => cmpStr(String(a.name), String(b.name)));

  // Latest 20 events, newest first, without rowid.
  const eventRows = (Array.isArray(doc.events) ? doc.events : []).filter(isRec);
  eventRows.sort((a, b) => toInt(b.rowid) - toInt(a.rowid));
  const events = eventRows.slice(0, 20).map((e) => ({
    ts: e.ts ?? null, kind: e.kind ?? null,
    provider: e.provider ?? null, detail: e.detail ?? null,
  }));

  const sortedTotals = (m: Map<string, Totals>): Record<string, Totals> => {
    const out: Record<string, Totals> = {};
    for (const name of [...m.keys()].sort(cmpStr)) out[name] = m.get(name)!;
    return out;
  };
  const series = {
    bucket: "hour",
    points: bucketOrder.map((t) => {
      const b = seriesBuckets.get(t)!;
      return {
        t,
        total: b.total,
        providers: sortedTotals(b.providers),
        clients: sortedTotals(b.clients),
      };
    }),
  };

  const windowsOut: Record<string, unknown> = {};
  for (const [w] of cutoffs) {
    const agg = windows.get(w)!;
    const providers: Record<string, ProviderStats> = {};
    for (const [name, p] of agg.providers) providers[name] = p;
    const wclients: Record<string, Totals> = {};
    for (const [name, c] of agg.clients) wclients[name] = c;
    windowsOut[w] = { providers, clients: wclients };
  }

  // Provider x client x metric breakdown ("all"-window grain):
  // sorted providers/clients, metrics in declaration order, zero
  // metrics omitted. Emitted ONLY when the export carried entity
  // rows, so legacy-only output stays byte-identical to the Python
  // exporter (golden tests).
  let entityBreakdown: Record<string, Record<string, Record<string, number>>> | null = null;
  if (entityAgg.size > 0) {
    entityBreakdown = {};
    for (const provider of [...entityAgg.keys()].sort(cmpStr)) {
      const byClient = entityAgg.get(provider)!;
      const clientsOut: Record<string, Record<string, number>> = {};
      for (const client of [...byClient.keys()].sort(cmpStr)) {
        const byMetric = byClient.get(client)!;
        const metricsOut: Record<string, number> = {};
        for (const m of ENTITY_METRICS) {
          const v = byMetric.get(m) ?? 0;
          if (v !== 0) metricsOut[m] = v;
        }
        if (Object.keys(metricsOut).length > 0) clientsOut[client] = metricsOut;
      }
      if (Object.keys(clientsOut).length > 0) entityBreakdown[provider] = clientsOut;
    }
    if (Object.keys(entityBreakdown).length === 0) entityBreakdown = null;
  }

  return {
    exported_at: formatTs(now),
    windows: windowsOut,
    series,
    status,
    economics,
    events,
    ...(entityBreakdown ? { entity_breakdown: entityBreakdown } : {}),
    clients: [...clients.values()].sort((a, b) => cmpStr(a.username, b.username)),
  };
}

/**
 * Mirror of publish-rollup.sh's validation: exported_at present and
 * windows.all.providers non-empty. Returns an error string or null.
 */
export function validateRollup(doc: Rec): string | null {
  if (!doc.exported_at) return "missing exported_at";
  const windows = isRec(doc.windows) ? doc.windows : {};
  const all = isRec(windows.all) ? windows.all : {};
  const providers = isRec(all.providers) ? all.providers : {};
  if (Object.keys(providers).length === 0) return "windows.all.providers is empty";
  return null;
}

/** json.dump(doc, indent=2) + "\n", byte for byte (ensure_ascii). */
export function pythonStringify(doc: unknown): string {
  const json = JSON.stringify(doc, null, 2);
  let out = "";
  for (let i = 0; i < json.length; i++) {
    const code = json.charCodeAt(i);
    if (code >= 0x7f) out += "\\u" + code.toString(16).padStart(4, "0");
    else out += json[i];
  }
  return out + "\n";
}
