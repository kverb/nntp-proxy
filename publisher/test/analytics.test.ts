/**
 * Analytics Engine point tests: provider set, blob/index/double
 * layout and field values for a fixture export, plus per-point
 * failure isolation in the writer.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { computeRollup } from "../src/rollup.ts";
import {
  AE_DOUBLE_FIELDS,
  buildAnalyticsPoints,
  writeAnalyticsPoints,
  type AnalyticsPoint,
} from "../src/analytics.ts";

const here = dirname(fileURLToPath(import.meta.url));
const load = (f: string) => JSON.parse(readFileSync(join(here, "fixtures", f), "utf8"));

test("analytics: AE_DOUBLE_FIELDS mirror the rollup ProviderStats scalars", () => {
  assert.deepEqual([...AE_DOUBLE_FIELDS], [
    "attempts", "hits", "misses", "errors", "bytes",
    "sole_source", "rescue_attempts", "rescue_hits",
  ]);
});

test("analytics: one point per provider for the edge export, exact fields", () => {
  const doc = load("edge-export.json");
  const points = buildAnalyticsPoints(doc, computeRollup(doc));
  // Provider set == windows.all.providers: client counters
  // (alice, bob.smith), usenet.proxy.* and unknown suffixes do
  // not invent providers.
  assert.deepEqual(
    points.map((p) => p.blobs[0]),
    ["Backup", "Newsgroup Ninja", "Usenet.farm"],
  );
  const byName = new Map(points.map((p) => [p.blobs[0], p]));

  const farm = byName.get("Usenet.farm")!;
  assert.deepEqual(farm.indexes, ["Usenet.farm"]); // index1 = provider
  // blob1 provider, blob2 gateway_id, blob3 client ("" -- the
  // export has no client at provider grain).
  assert.deepEqual(farm.blobs, ["Usenet.farm", "edge-gw", ""]);
  // attempts, hits, misses, errors, bytes, sole_source,
  // rescue_attempts, rescue_hits from the fixture's scalar rows.
  assert.deepEqual(farm.doubles, [10, 7, 2, 1, 123456, 3, 4, 2]);

  // "all" window sums every res tier: 20+30 (m) + 40 (h) + 50 (d).
  const ninja = byName.get("Newsgroup Ninja")!;
  assert.deepEqual(ninja.blobs, ["Newsgroup Ninja", "edge-gw", ""]);
  assert.deepEqual(ninja.doubles, [140, 0, 0, 0, 999, 0, 0, 0]);

  // rescue.attempts lands in rescue_attempts (longest-suffix
  // parse), not in attempts under an invented "Backup.rescue".
  const backup = byName.get("Backup")!;
  assert.deepEqual(backup.doubles, [0, 0, 0, 0, 0, 0, 6, 0]);

  for (const p of points) assert.equal(p.doubles.length, AE_DOUBLE_FIELDS.length);
});

test("analytics: live export provider set and gateway blob", () => {
  const doc = load("live-export.json");
  const rollup = computeRollup(doc);
  const points = buildAnalyticsPoints(doc, rollup);
  assert.deepEqual(
    points.map((p) => p.blobs[0]),
    [
      "BulkNews", "Eweka", "NewsDemon", "Newsgroup Ninja",
      "NewsgroupDirect", "Newshosting", "Supernews", "TweakNews",
      "Viper News", "ViperNews",
    ],
  );
  const providers = (rollup.windows as Record<string, { providers: Record<string, Record<string, number>> }>).all.providers;
  for (const p of points) {
    assert.deepEqual(p.indexes, [p.blobs[0]]);
    assert.equal(p.blobs[1], "nntp-proxy-ord"); // gateway_id from the fixture
    assert.equal(p.blobs[2], "");
    const stats = providers[p.blobs[0]!]!;
    assert.deepEqual(p.doubles, AE_DOUBLE_FIELDS.map((f) => stats[f]));
  }
});

test("analytics: missing gateway_id stamps 'unknown'; malformed docs give no points", () => {
  const doc = load("edge-export.json");
  delete doc.gateway_id;
  const points = buildAnalyticsPoints(doc, computeRollup(doc));
  assert.ok(points.length > 0);
  assert.ok(points.every((p) => p.blobs[1] === "unknown"));
  assert.deepEqual(buildAnalyticsPoints(null, {}), []);
  assert.deepEqual(buildAnalyticsPoints({}, null), []);
  assert.deepEqual(buildAnalyticsPoints({}, { windows: {} }), []);
});

test("analytics: writer isolates a failing point and keeps writing the rest", () => {
  const doc = load("edge-export.json");
  const points = buildAnalyticsPoints(doc, computeRollup(doc));
  const attempted: string[] = [];
  const errors: unknown[] = [];
  const realError = console.error;
  console.error = (...args: unknown[]) => { errors.push(args); };
  let result;
  try {
    result = writeAnalyticsPoints(
      {
        writeDataPoint(p?: AnalyticsEngineDataPoint) {
          attempted.push(String(p?.blobs?.[0]));
          if (p?.blobs?.[0] === "Newsgroup Ninja") throw new Error("AE down");
        },
      },
      points,
    );
  } finally {
    console.error = realError;
  }
  assert.deepEqual(attempted, ["Backup", "Newsgroup Ninja", "Usenet.farm"]);
  assert.deepEqual(result, { written: 2, failed: 1, skipped: 0 });
  assert.equal(errors.length, 1); // failure surfaced in logs
});

test("analytics: writer never throws when every write fails", () => {
  const points: AnalyticsPoint[] = [
    { indexes: ["A"], blobs: ["A", "gw", ""], doubles: [1] },
  ];
  const realError = console.error;
  console.error = () => {};
  try {
    const result = writeAnalyticsPoints(
      { writeDataPoint() { throw new Error("boom"); } },
      points,
    );
    assert.deepEqual(result, { written: 0, failed: 1, skipped: 0 });
  } finally {
    console.error = realError;
  }
});

test("analytics: absent binding counts points as skipped, writes nothing", () => {
  const doc = load("edge-export.json");
  const points = buildAnalyticsPoints(doc, computeRollup(doc));
  assert.deepEqual(writeAnalyticsPoints(undefined, points), {
    written: 0, failed: 0, skipped: 3,
  });
});
