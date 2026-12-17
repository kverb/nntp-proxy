/**
 * Rollup entity_breakdown tests: the provider x client x metric
 * view from entity rows (structured and dot-key), its absence for
 * legacy-only input (golden parity), the no-double-count rule,
 * and archive normalization of structured rows.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { computeRollup } from "../src/rollup.ts";
import { planArchive } from "../src/archive.ts";

const here = dirname(fileURLToPath(import.meta.url));
const load = (f: string) => JSON.parse(readFileSync(join(here, "fixtures", f), "utf8"));

test("rollup: fixture yields the provider x client x metric breakdown", () => {
  const rollup = computeRollup(load("entity-export.json"));
  assert.deepEqual(rollup.entity_breakdown, {
    gateway: { alice: { "auth.fail": 1 } },
    "provider-one": {
      alice: { "requests.hit": 2, "requests.miss": 1, "bytes.down": 1200 },
      "bob.smith": { "requests.error": 1 },
    },
  });
});

test("rollup: entity rows never double count into legacy totals", () => {
  const withEntities = computeRollup(load("entity-export.json"));
  type W = Record<string, { providers: Record<string, Record<string, number>> }>;
  const providers = (withEntities.windows as W).all.providers;
  // Exactly the legacy rows: attempts 3, hits 2, misses 1, bytes 1200.
  assert.equal(providers["provider-one"]!.attempts, 3);
  assert.equal(providers["provider-one"]!.hits, 2);
  assert.equal(providers["provider-one"]!.misses, 1);
  assert.equal(providers["provider-one"]!.bytes, 1200);
  // No invented provider for the gateway pseudo-entity.
  assert.deepEqual(Object.keys(providers), ["provider-one"]);
  const alice = (withEntities.clients as Array<Record<string, number | string>>)
    .find((c) => c.username === "alice")!;
  assert.equal(alice.attempts, 3);
  assert.equal(alice.bytes, 1200);
});

test("rollup: dot-key entity rows produce the identical breakdown", () => {
  const structured = load("entity-export.json");
  const dotkeyDoc = JSON.parse(JSON.stringify(structured));
  dotkeyDoc.counters = dotkeyDoc.counters.map((r: Record<string, unknown>) =>
    r.entity
      ? { counter: `entity.${r.entity}.${r.metric}.${r.client}`, minute: r.minute, res: r.res, value: r.value }
      : r);
  assert.deepEqual(
    computeRollup(dotkeyDoc).entity_breakdown,
    computeRollup(structured).entity_breakdown,
  );
});

test("rollup: legacy-only input has NO entity_breakdown key (golden parity)", () => {
  for (const f of ["live-export.json", "edge-export.json"]) {
    const rollup = computeRollup(load(f));
    assert.equal("entity_breakdown" in rollup, false, f);
    // Every field the rollup previously published is still present.
    assert.deepEqual(Object.keys(rollup),
      ["exported_at", "windows", "series", "status", "economics", "events", "clients"]);
  }
});

test("archive: structured entity rows are archived under synthesized dot-keys", () => {
  const doc = load("entity-export.json");
  const plan = planArchive(doc, new Date("2026-12-16T12:00:00Z"));
  assert.equal(plan.skippedCountersBadMinute, 0);
  const rows = [...plan.counterDays.values()].flat();
  const names = rows.map((r) => r.counter).sort();
  assert.ok(names.includes("entity.provider-one.requests.hit.alice"), names.join(","));
  assert.ok(names.includes("entity.gateway.auth.fail.alice"), names.join(","));
  assert.ok(names.includes("entity.provider-one.requests.error.bob.smith"), names.join(","));
  // Every fixture counter row is archived (legacy + entity).
  assert.equal(rows.length, doc.counters.length);
  for (const r of rows) {
    assert.deepEqual(Object.keys(r), ["counter", "minute", "res", "value", "gw", "sv"]);
  }
});
