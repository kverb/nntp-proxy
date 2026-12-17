/**
 * Analytics Engine DELTA tests: entity-row parsing (structured and
 * the 46b103c dot-key fallback), cumulative totals, delta
 * computation, first-cycle seeding, negative-delta reseed,
 * first-sighting seeding, per-series state rollback on write
 * failure, and per-point failure isolation in the writer.
 *
 * The pre-cutover snapshot semantics (and their tests) were
 * removed in the AE-native cutover; those points are abandoned in
 * place.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  ENTITY_METRICS, extractEntityTotals, parseEntityCounter, parseEntityRow,
} from "../src/entity.ts";
import {
  applyWriteOutcome, computeEntityDeltas, parseEntityState,
  serializeEntityState, writeAnalyticsPoints, type AnalyticsPoint,
} from "../src/analytics.ts";

const here = dirname(fileURLToPath(import.meta.url));
const load = (f: string) => JSON.parse(readFileSync(join(here, "fixtures", f), "utf8"));

const MIN = "2026-12-16T11:58:00Z";
const structured = (entity: string, metric: string, client: string, value: number) =>
  ({ entity, metric, client, minute: MIN, res: "m", value });
const dotkey = (counter: string, value: number) =>
  ({ counter, minute: MIN, res: "m", value });
const doc = (counters: unknown[]) => ({ counters });
const totalsOf = (counters: unknown[]) => extractEntityTotals(doc(counters));
const get = (t: ReturnType<typeof totalsOf>, p: string, c: string, m: string) =>
  t.get(p)?.get(c)?.get(m as (typeof ENTITY_METRICS)[number]);

test("entity: structured rows parse for every metric", () => {
  for (const m of ENTITY_METRICS) {
    assert.deepEqual(parseEntityRow(structured("prov", m, "alice", 7)),
      { provider: "prov", client: "alice", metric: m, value: 7 });
  }
  assert.deepEqual(parseEntityRow(structured("gateway", "auth.fail", "alice", 1)),
    { provider: "gateway", client: "alice", metric: "auth.fail", value: 1 });
});

test("entity: structured form is preferred over a counter string on the same row", () => {
  const row = { ...structured("prov", "requests.hit", "alice", 3), counter: "usenet.prov.attempts" };
  assert.equal(parseEntityRow(row)?.metric, "requests.hit");
});

test("entity: dot-key fallback parses dotted provider and dotted client", () => {
  assert.deepEqual(parseEntityCounter("entity.prov.one.requests.hit.bob.smith"),
    { provider: "prov.one", client: "bob.smith", metric: "requests.hit" });
  assert.deepEqual(parseEntityCounter("entity.Newsgroup Ninja.bytes.down.alice"),
    { provider: "Newsgroup Ninja", client: "alice", metric: "bytes.down" });
  assert.deepEqual(parseEntityCounter("entity.gateway.auth.fail.unknown"),
    { provider: "gateway", client: "unknown", metric: "auth.fail" });
  assert.deepEqual(parseEntityRow(dotkey("entity.p.requests.error.alice", 2)),
    { provider: "p", client: "alice", metric: "requests.error", value: 2 });
});

test("entity: malformed and legacy rows do not parse as entity rows", () => {
  assert.equal(parseEntityRow(dotkey("usenet.p.attempts", 1)), null);
  assert.equal(parseEntityRow(dotkey("entity.p.requests.alice", 1)), null); // unknown metric
  assert.equal(parseEntityRow(structured("p", "requests", "alice", 1)), null); // unknown metric
  assert.equal(parseEntityRow(structured("", "requests.hit", "alice", 1)), null);
  assert.equal(parseEntityRow(structured("p", "requests.hit", "", 1)), null);
  assert.equal(parseEntityRow(dotkey("entity.p.requests.hit.", 1)), null); // empty client
  assert.equal(parseEntityRow(null), null);
  assert.equal(parseEntityRow("nope"), null);
});

test("entity: totals sum across rows/tiers and both wire forms agree", () => {
  const structuredRows = [
    structured("prov.one", "requests.hit", "alice", 2),
    structured("prov.one", "requests.hit", "alice", 3),
    structured("prov.one", "bytes.down", "alice", 100),
    structured("prov.one", "requests.miss", "bob.smith", 1),
    structured("gateway", "auth.fail", "alice", 4),
    dotkey("usenet.prov.one.attempts", 999), // legacy: ignored here
  ];
  const dotkeyRows = [
    dotkey("entity.prov.one.requests.hit.alice", 2),
    dotkey("entity.prov.one.requests.hit.alice", 3),
    dotkey("entity.prov.one.bytes.down.alice", 100),
    dotkey("entity.prov.one.requests.miss.bob.smith", 1),
    dotkey("entity.gateway.auth.fail.alice", 4),
    dotkey("usenet.prov.one.attempts", 999),
  ];
  const a = totalsOf(structuredRows);
  const b = totalsOf(dotkeyRows);
  const flat = (t: typeof a) => [...t.entries()].flatMap(([p, cs]) =>
    [...cs.entries()].flatMap(([c, ms]) => [...ms.entries()].map(([m, v]) => [p, c, m, v])));
  assert.deepEqual(flat(a).sort(), flat(b).sort());
  assert.equal(get(a, "prov.one", "alice", "requests.hit"), 5);
  assert.equal(get(a, "prov.one", "alice", "bytes.down"), 100);
  assert.equal(get(a, "gateway", "alice", "auth.fail"), 4);
  assert.equal(a.has("usenet"), false);
});

test("entity: fixture totals match the structured rows", () => {
  const t = extractEntityTotals(load("entity-export.json"));
  assert.equal(get(t, "provider-one", "alice", "requests.hit"), 2);
  assert.equal(get(t, "provider-one", "alice", "bytes.down"), 1200);
  assert.equal(get(t, "provider-one", "bob.smith", "requests.error"), 1);
  assert.equal(get(t, "gateway", "alice", "auth.fail"), 1);
});

test("delta: first cycle with no state writes NO points and seeds", () => {
  const plan = computeEntityDeltas(extractEntityTotals(load("entity-export.json")), null);
  assert.equal(plan.seeded, true);
  assert.deepEqual(plan.points, []);
  assert.equal(plan.nextCounters["provider-one"]!["alice"]!["requests.hit"], 2);
});

test("delta: malformed/absent state parses to null (a seed cycle)", () => {
  assert.equal(parseEntityState(null), null);
  assert.equal(parseEntityState(""), null);
  assert.equal(parseEntityState("not json"), null);
  assert.equal(parseEntityState('{"counters":[]}'), null);
  assert.equal(parseEntityState('{"nope":1}'), null);
});

test("delta: positive deltas emit [provider]/[provider,client,metric]/[delta]; zero emits none", () => {
  const prevText = serializeEntityState(
    totalsOf([structured("p", "requests.hit", "alice", 10),
              structured("p", "bytes.down", "alice", 1000),
              structured("p", "requests.miss", "alice", 3)]), MIN);
  const prev = parseEntityState(prevText);
  const plan = computeEntityDeltas(
    totalsOf([structured("p", "requests.hit", "alice", 14),
              structured("p", "bytes.down", "alice", 1500),
              structured("p", "requests.miss", "alice", 3)]), prev);
  assert.equal(plan.seeded, false);
  // bytes and requests are separate metric points; miss (delta 0) absent.
  // Points are ordered by provider, client, then metric declaration order.
  assert.deepEqual(plan.points, [
    { indexes: ["p"], blobs: ["p", "alice", "requests.hit"], doubles: [4] },
    { indexes: ["p"], blobs: ["p", "alice", "bytes.down"], doubles: [500] },
  ]);
  assert.deepEqual(plan.reseeded, []);
});

test("delta: negative delta skips + reseeds that series only", () => {
  const prev = parseEntityState(serializeEntityState(
    totalsOf([structured("p", "requests.hit", "alice", 100),
              structured("p", "bytes.down", "alice", 1000)]), MIN));
  const plan = computeEntityDeltas(
    totalsOf([structured("p", "requests.hit", "alice", 5), // reset
              structured("p", "bytes.down", "alice", 1200)]), prev);
  assert.deepEqual(plan.points, [
    { indexes: ["p"], blobs: ["p", "alice", "bytes.down"], doubles: [200] },
  ]);
  assert.deepEqual(plan.reseeded, ["p/alice/requests.hit"]);
  // State reseeds the reset series to its current (small) value.
  assert.equal(plan.nextCounters["p"]!["alice"]!["requests.hit"], 5);
  assert.equal(plan.nextCounters["p"]!["alice"]!["bytes.down"], 1200);
});

test("delta: first-sighting series seed silently; vanished series drop from state", () => {
  const prev = parseEntityState(serializeEntityState(
    totalsOf([structured("p", "requests.hit", "alice", 10),
              structured("gone", "requests.hit", "alice", 7)]), MIN));
  const plan = computeEntityDeltas(
    totalsOf([structured("p", "requests.hit", "alice", 12),
              structured("p", "requests.hit", "carol", 40)]), prev);
  assert.deepEqual(plan.points, [
    { indexes: ["p"], blobs: ["p", "alice", "requests.hit"], doubles: [2] },
  ]);
  assert.equal(plan.firstSeen, 1); // carol seeded, no 40-point dump
  assert.equal(plan.nextCounters["p"]!["carol"]!["requests.hit"], 40);
  assert.equal(plan.nextCounters["gone"], undefined);
});

test("delta: state rolls back ONLY the series whose point did not land", () => {
  const prev = parseEntityState(serializeEntityState(
    totalsOf([structured("p", "requests.hit", "alice", 10),
              structured("p", "bytes.down", "alice", 100)]), MIN));
  const plan = computeEntityDeltas(
    totalsOf([structured("p", "requests.hit", "alice", 15),
              structured("p", "bytes.down", "alice", 300)]), prev);
  const realError = console.error;
  console.error = () => {};
  let result;
  try {
    result = writeAnalyticsPoints(
      { writeDataPoint(pt?: AnalyticsEngineDataPoint) {
          if (pt?.blobs?.[2] === "bytes.down") throw new Error("AE down");
        } },
      plan.points);
  } finally { console.error = realError; }
  assert.equal(result.written, 1);
  assert.equal(result.failed, 1);
  const next = applyWriteOutcome(plan, result);
  assert.equal(next["p"]!["alice"]!["requests.hit"], 15); // landed: advanced
  assert.equal(next["p"]!["alice"]!["bytes.down"], 100);   // failed: baseline kept, retried next cycle
  // And with no binding, nothing advances.
  const skipped = writeAnalyticsPoints(undefined, plan.points);
  assert.deepEqual({ w: skipped.written, f: skipped.failed, s: skipped.skipped }, { w: 0, f: 0, s: 2 });
  const nextSkipped = applyWriteOutcome(plan, skipped);
  assert.equal(nextSkipped["p"]!["alice"]!["requests.hit"], 10);
  assert.equal(nextSkipped["p"]!["alice"]!["bytes.down"], 100);
});

test("analytics: writer isolates a failing point and keeps writing the rest", () => {
  const points: AnalyticsPoint[] = [
    { indexes: ["A"], blobs: ["A", "alice", "requests.hit"], doubles: [1] },
    { indexes: ["B"], blobs: ["B", "alice", "requests.hit"], doubles: [1] },
    { indexes: ["C"], blobs: ["C", "alice", "requests.hit"], doubles: [1] },
  ];
  const attempted: string[] = [];
  const errors: unknown[] = [];
  const realError = console.error;
  console.error = (...args: unknown[]) => { errors.push(args); };
  let result;
  try {
    result = writeAnalyticsPoints(
      { writeDataPoint(p?: AnalyticsEngineDataPoint) {
          attempted.push(String(p?.blobs?.[0]));
          if (p?.blobs?.[0] === "B") throw new Error("AE down");
        } },
      points);
  } finally { console.error = realError; }
  assert.deepEqual(attempted, ["A", "B", "C"]);
  assert.equal(result.written, 2);
  assert.equal(result.failed, 1);
  assert.deepEqual(result.unlanded, [points[1]]);
  assert.equal(errors.length, 1);
});

test("analytics: writer never throws when every write fails", () => {
  const points: AnalyticsPoint[] = [
    { indexes: ["A"], blobs: ["A", "alice", "bytes.down"], doubles: [5] },
  ];
  const realError = console.error;
  console.error = () => {};
  try {
    const result = writeAnalyticsPoints(
      { writeDataPoint() { throw new Error("boom"); } }, points);
    assert.deepEqual(
      { w: result.written, f: result.failed, s: result.skipped }, { w: 0, f: 1, s: 0 });
  } finally { console.error = realError; }
});
