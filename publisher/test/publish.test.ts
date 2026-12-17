/**
 * End-to-end publish() tests: stubbed gateway fetch + in-memory R2
 * (+ fake Analytics Engine dataset). Covers the write order,
 * economics carry-forward, the rule that a failed fetch writes
 * nothing, the AE points written per cycle, and that AE failures
 * never fail the R2 publish.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { publish, type Env } from "../src/index.ts";

const here = dirname(fileURLToPath(import.meta.url));
const live = readFileSync(join(here, "fixtures", "live-export.json"), "utf8");

class FakeBucket {
  store = new Map<string, { text: string; etag: string }>();
  seq = 0;
  async get(key: string) {
    const v = this.store.get(key);
    return v ? { text: async () => v.text, etag: v.etag } : null;
  }
  async put(key: string, value: string, options?: { onlyIf?: { etagMatches?: string } }) {
    const want = options?.onlyIf?.etagMatches;
    if (want && this.store.get(key)?.etag !== want) return null;
    this.store.set(key, { text: value, etag: `e${++this.seq}` });
    return { key };
  }
}

class FakeDataset {
  points: AnalyticsEngineDataPoint[] = [];
  failAll = false;
  writeDataPoint(p?: AnalyticsEngineDataPoint) {
    if (this.failAll) throw new Error("AE unavailable");
    this.points.push(p ?? {});
  }
}

function makeEnv(bucket: FakeBucket, dataset?: FakeDataset): Env {
  return {
    GATEWAY_STATS: bucket as unknown as R2Bucket,
    GATEWAY_ANALYTICS: dataset as unknown as AnalyticsEngineDataset | undefined,
    GATEWAY_EXPORT_TOKEN: "test-token-not-a-secret",
    EXPORT_URL: "https://example.invalid/export",
  };
}

function stubFetch(body: string): () => void {
  const realFetch = globalThis.fetch;
  globalThis.fetch = (async () => new Response(body, { status: 200 })) as typeof fetch;
  return () => { globalThis.fetch = realFetch; };
}

test("publish: writes status-only snapshot + archive, carries economics forward", async () => {
  const bucket = new FakeBucket();
  // Seed a previous rollup as the nookie publisher would have left.
  bucket.store.set("rollup/latest.json", {
    text: JSON.stringify({ economics: { Eweka: { type: "unlimited", max_connections: 42 } } }),
    etag: "seed",
  });
  const realFetch = globalThis.fetch;
  let auth = "";
  globalThis.fetch = (async (_url: unknown, init?: { headers?: Record<string, string> }) => {
    auth = init?.headers?.Authorization ?? "";
    return new Response(live, { status: 200 });
  }) as typeof fetch;
  try {
    await publish(makeEnv(bucket));
  } finally {
    globalThis.fetch = realFetch;
  }
  assert.equal(auth, "Bearer test-token-not-a-secret");
  const keys = [...bucket.store.keys()].sort();
  assert.ok(keys.includes("rollup/latest.json"), keys.join(","));
  assert.ok(keys.some((k) => /^archive\/counters-\d{4}-\d{2}-\d{2}\.jsonl$/.test(k)), keys.join(","));
  const rollup = JSON.parse(bucket.store.get("rollup/latest.json")!.text);
  assert.equal(rollup.economics.Eweka.max_connections, 42); // carried forward
  const eweka = rollup.status.find((s: { name: string }) => s.name === "Eweka");
  assert.equal(eweka.pool_cap, 42);
  // Status-only snapshot: no historical series are written here.
  assert.deepEqual(Object.keys(rollup).sort(), ["economics", "exported_at", "status"]);
  assert.equal("windows" in rollup, false);
  assert.equal("series" in rollup, false);
  assert.equal("entity_breakdown" in rollup, false);
  assert.equal("clients" in rollup, false);
  assert.equal("events" in rollup, false);
  assert.ok(rollup.status.length > 0);
  const archiveKey = keys.find((k) => k.startsWith("archive/counters-"))!;
  const lines = bucket.store.get(archiveKey)!.text.trim().split("\n");
  assert.ok(lines.length > 0);
  const firstRow = JSON.parse(lines[0]!);
  assert.deepEqual(Object.keys(firstRow), ["counter", "minute", "res", "value", "gw", "sv"]);
  assert.equal(firstRow.gw, "example-gateway"); // gateway_id from the live fixture
  assert.equal(firstRow.sv, 1);
});

test("publish: failed fetch writes nothing", async () => {
  const bucket = new FakeBucket();
  bucket.store.set("rollup/latest.json", { text: "GOOD-OLD-ROLLUP", etag: "seed" });
  const realFetch = globalThis.fetch;
  globalThis.fetch = (async () => new Response("nope", { status: 503 })) as typeof fetch;
  try {
    await publish(makeEnv(bucket));
  } finally {
    globalThis.fetch = realFetch;
  }
  assert.equal(bucket.store.get("rollup/latest.json")!.text, "GOOD-OLD-ROLLUP");
  assert.equal(bucket.store.size, 1);
});

test("publish: fetch throwing writes nothing", async () => {
  const bucket = new FakeBucket();
  const realFetch = globalThis.fetch;
  globalThis.fetch = (async () => { throw new Error("network down"); }) as typeof fetch;
  try {
    await publish(makeEnv(bucket));
  } finally {
    globalThis.fetch = realFetch;
  }
  assert.equal(bucket.store.size, 0);
});

const entityDoc = () => JSON.parse(readFileSync(join(here, "fixtures", "entity-export.json"), "utf8"));
type AnyRow = Record<string, unknown>;
/** Overwrite one entity series' (cumulative) value in a fixture copy. */
function setEntityValue(docObj: AnyRow, entity: string, metric: string, client: string, value: number): void {
  for (const r of docObj.counters as AnyRow[]) {
    if (r.entity === entity && r.metric === metric && r.client === client) r.value = value;
  }
}
const STATE_KEY = "state/last-entity-counters.json";
const stateOf = (bucket: FakeBucket) =>
  JSON.parse(bucket.store.get(STATE_KEY)!.text).counters;

test("publish: legacy-only export writes no AE points and no state", async () => {
  const bucket = new FakeBucket();
  const dataset = new FakeDataset();
  const restore = stubFetch(live);
  try {
    await publish(makeEnv(bucket, dataset));
  } finally {
    restore();
  }
  assert.equal(dataset.points.length, 0);
  assert.equal(bucket.store.has(STATE_KEY), false);
  assert.ok(bucket.store.has("rollup/latest.json"));
});

test("publish: AE delta cycles -- seed, deltas, then a negative-delta reseed", async () => {
  const bucket = new FakeBucket();
  const dataset = new FakeDataset();
  const publishDoc = async (docObj: AnyRow) => {
    const restore = stubFetch(JSON.stringify(docObj));
    try { await publish(makeEnv(bucket, dataset)); } finally { restore(); }
  };

  // Cycle 1 (no state): NO points, state seeded with the cumulative totals.
  await publishDoc(entityDoc());
  assert.equal(dataset.points.length, 0);
  assert.equal(stateOf(bucket)["provider-one"].alice["requests.hit"], 2);
  assert.equal(stateOf(bucket)["provider-one"].alice["bytes.down"], 1200);
  assert.equal(stateOf(bucket).gateway.alice["auth.fail"], 1);
  const rollup = JSON.parse(bucket.store.get("rollup/latest.json")!.text);
  assert.deepEqual(Object.keys(rollup).sort(), ["economics", "exported_at", "status"]); // status-only, no series

  // Cycle 2 (counters advanced): only positive deltas become points;
  // indexes=[provider], blobs=[provider, client, metric], doubles=[delta].
  const doc2 = entityDoc();
  setEntityValue(doc2, "provider-one", "requests.hit", "alice", 5);   // +3
  setEntityValue(doc2, "provider-one", "bytes.down", "alice", 2000);  // +800
  setEntityValue(doc2, "gateway", "auth.fail", "alice", 3);           // +2
  doc2.exported_at = "2026-12-16T12:05:00Z";
  await publishDoc(doc2);
  const got = dataset.points.map((p) => [p.indexes, p.blobs, p.doubles]);
  assert.deepEqual(got, [
    [["gateway"], ["gateway", "alice", "auth.fail"], [2]],
    [["provider-one"], ["provider-one", "alice", "requests.hit"], [3]],
    [["provider-one"], ["provider-one", "alice", "bytes.down"], [800]],
  ]);
  assert.equal(stateOf(bucket)["provider-one"].alice["requests.hit"], 5);
  assert.equal(stateOf(bucket)["provider-one"].alice["requests.miss"], 1);

  // Cycle 3 (requests.hit reset downward): that series emits nothing
  // and is reseeded; the rest still delta normally.
  dataset.points = [];
  const doc3 = entityDoc();
  setEntityValue(doc3, "provider-one", "requests.hit", "alice", 1);   // 5 -> 1: skip + reseed
  setEntityValue(doc3, "provider-one", "bytes.down", "alice", 2500);  // +500
  setEntityValue(doc3, "gateway", "auth.fail", "alice", 4);           // +1
  doc3.exported_at = "2026-12-16T12:10:00Z";
  await publishDoc(doc3);
  assert.deepEqual(dataset.points.map((p) => [p.blobs, p.doubles]), [
    [["gateway", "alice", "auth.fail"], [1]],
    [["provider-one", "alice", "bytes.down"], [500]],
  ]);
  assert.equal(stateOf(bucket)["provider-one"].alice["requests.hit"], 1); // reseeded
});

test("publish: AE writes all failing does not fail the R2 publish (and state keeps the retry baseline)", async () => {
  const bucket = new FakeBucket();
  const dataset = new FakeDataset();
  // Cycle 1 seeds state with a working dataset; cycle 2 bumps values
  // but every AE write throws.
  const restore1 = stubFetch(JSON.stringify(entityDoc()));
  try { await publish(makeEnv(bucket, dataset)); } finally { restore1(); }
  assert.equal(stateOf(bucket)["provider-one"].alice["requests.hit"], 2);
  dataset.failAll = true;
  const doc2 = entityDoc();
  setEntityValue(doc2, "provider-one", "requests.hit", "alice", 9);
  doc2.exported_at = "2026-12-16T12:05:00Z";
  const restore = stubFetch(JSON.stringify(doc2));
  const realError = console.error;
  const errors: string[] = [];
  console.error = (...args: unknown[]) => { errors.push(args.map(String).join(" ")); };
  try {
    await publish(makeEnv(bucket, dataset)); // must not throw
  } finally {
    console.error = realError;
    restore();
  }
  // R2 writes are unaffected: rollup + archive landed.
  assert.ok(bucket.store.has("rollup/latest.json"));
  assert.ok([...bucket.store.keys()].some((k) => k.startsWith("archive/counters-")));
  const rollup = JSON.parse(bucket.store.get("rollup/latest.json")!.text);
  assert.deepEqual(Object.keys(rollup).sort(), ["economics", "exported_at", "status"]);
  // Failures were counted and surfaced in the logs.
  assert.ok(errors.some((e) => e.includes("AE writes degraded")), errors.join("\n"));
  // The failed point did not advance its baseline: next cycle retries it.
  assert.equal(stateOf(bucket)["provider-one"].alice["requests.hit"], 2);
});

test("publish: failed fetch writes no AE points either", async () => {
  const bucket = new FakeBucket();
  const dataset = new FakeDataset();
  const realFetch = globalThis.fetch;
  globalThis.fetch = (async () => new Response("nope", { status: 503 })) as typeof fetch;
  try {
    await publish(makeEnv(bucket, dataset));
  } finally {
    globalThis.fetch = realFetch;
  }
  assert.equal(bucket.store.size, 0);
  assert.equal(dataset.points.length, 0);
});
