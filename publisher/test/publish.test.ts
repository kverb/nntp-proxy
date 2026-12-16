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

test("publish: writes rollup + archive, carries economics forward", async () => {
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
  assert.ok(Object.keys(rollup.windows.all.providers).length > 0);
  const archiveKey = keys.find((k) => k.startsWith("archive/counters-"))!;
  const lines = bucket.store.get(archiveKey)!.text.trim().split("\n");
  assert.ok(lines.length > 0);
  const firstRow = JSON.parse(lines[0]!);
  assert.deepEqual(Object.keys(firstRow), ["counter", "minute", "res", "value", "gw", "sv"]);
  assert.equal(firstRow.gw, "nntp-proxy-ord"); // gateway_id from the live fixture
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

test("publish: writes one AE point per provider alongside the R2 rollup", async () => {
  const bucket = new FakeBucket();
  const dataset = new FakeDataset();
  const restore = stubFetch(live);
  try {
    await publish(makeEnv(bucket, dataset));
  } finally {
    restore();
  }
  const rollup = JSON.parse(bucket.store.get("rollup/latest.json")!.text);
  const providers = rollup.windows.all.providers;
  assert.equal(dataset.points.length, Object.keys(providers).length);
  assert.deepEqual(
    dataset.points.map((p) => p.blobs?.[0]),
    Object.keys(providers).sort(),
  );
  for (const p of dataset.points) {
    const name = p.blobs![0] as string;
    assert.deepEqual(p.indexes, [name]);
    assert.deepEqual(p.blobs, [name, "nntp-proxy-ord", ""]); // provider, gateway, client
    const s = providers[name];
    assert.deepEqual(p.doubles, [
      s.attempts, s.hits, s.misses, s.errors, s.bytes,
      s.sole_source, s.rescue_attempts, s.rescue_hits,
    ]);
  }
});

test("publish: AE writes all failing does not fail the R2 publish", async () => {
  const bucket = new FakeBucket();
  const dataset = new FakeDataset();
  dataset.failAll = true;
  const restore = stubFetch(live);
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
  assert.ok(Object.keys(rollup.windows.all.providers).length > 0);
  // Failures were counted and surfaced in the logs.
  assert.ok(errors.some((e) => e.includes("AE writes degraded")), errors.join("\n"));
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
