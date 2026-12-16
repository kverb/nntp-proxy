/** Archive merge/dedupe/day-window tests with an in-memory bucket. */
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  applyArchivePlan, planArchive, mergeCounterJsonl, mergeEventJsonl,
  type ArchiveBucket,
} from "../src/archive.ts";

class FakeBucket implements ArchiveBucket {
  store = new Map<string, { text: string; etag: string }>();
  seq = 0;
  async get(key: string) {
    const v = this.store.get(key);
    if (!v) return null;
    return { text: async () => v.text, etag: v.etag };
  }
  async put(key: string, value: string, options?: { onlyIf?: { etagMatches?: string } }) {
    const want = options?.onlyIf?.etagMatches;
    if (want && this.store.get(key)?.etag !== want) return null; // precondition failed
    this.store.set(key, { text: value, etag: `e${++this.seq}` });
    return { key };
  }
}

const NOW = new Date("2026-12-15T12:00:00Z");

test("plan: only today+yesterday eligible; old/bad rows counted", () => {
  const plan = planArchive({
    counters: [
      { counter: "usenet.A.attempts", minute: "2026-12-15T11:00:00Z", res: "m", value: 1 },
      { counter: "usenet.A.attempts", minute: "2026-12-14T23:59:00Z", res: "m", value: 2 },
      { counter: "usenet.A.attempts", minute: "2026-12-13T23:59:00Z", res: "m", value: 3 }, // too old
      { counter: "usenet.proxy.flush_errors", minute: "2026-12-15T11:00:00Z", res: "m", value: 9 }, // archived raw
      { counter: "usenet.A.attempts", minute: "garbage", res: "m", value: 4 },
    ],
    events: [
      { rowid: 5, ts: "2026-12-14T01:00:00Z", kind: "k", provider: "A", detail: "d" },
      { rowid: 6, ts: "2026-12-01T01:00:00Z", kind: "k", provider: "A", detail: "old" },
      { ts: "2026-12-15T01:00:00Z", kind: "k", provider: "A", detail: "no rowid" },
    ],
  }, NOW);
  assert.deepEqual([...plan.counterDays.keys()].sort(), ["2026-12-14", "2026-12-15"]);
  assert.equal(plan.counterDays.get("2026-12-15")!.length, 2); // incl. proxy row
  assert.deepEqual([...plan.eventDays.keys()], ["2026-12-14"]);
  assert.equal(plan.skippedCountersOld, 1);
  assert.equal(plan.skippedCountersBadMinute, 1);
  assert.equal(plan.skippedEventsOld, 1);
  assert.equal(plan.skippedEventsNoRowid, 1);
});

test("merge counters: latest fetch wins on (gw, counter, minute, res)", () => {
  const existing =
    '{"counter":"usenet.A.attempts","minute":"2026-12-15T11:00:00Z","res":"m","value":1,"gw":"gw-a","sv":1}\n' +
    '{"counter":"usenet.A.hits","minute":"2026-12-15T11:00:00Z","res":"m","value":2,"gw":"gw-a","sv":1}\n';
  const { text, total } = mergeCounterJsonl(existing, [
    { counter: "usenet.A.attempts", minute: "2026-12-15T11:00:00Z", res: "m", value: 42, gw: "gw-a", sv: 1 },
    { counter: "usenet.A.attempts", minute: "2026-12-15T11:00:00Z", res: "h", value: 7, gw: "gw-a", sv: 1 },
  ]);
  assert.equal(total, 3);
  assert.match(text, /attempts.*11:00:00Z","res":"m","value":42/);
  assert.match(text, /"res":"h","value":7/);
});

test("plan: rows carry the gw/sv stamp; missing gateway_id stamps unknown", () => {
  const stamped = planArchive({
    gateway_id: "nntp-proxy-ord",
    counters: [{ counter: "usenet.A.attempts", minute: "2026-12-15T11:00:00Z", res: "m", value: 1 }],
    events: [{ rowid: 3, ts: "2026-12-15T01:00:00Z", kind: "k", provider: "A", detail: "d" }],
  }, NOW);
  const counter = stamped.counterDays.get("2026-12-15")![0]!;
  const event = stamped.eventDays.get("2026-12-15")![0]!;
  assert.equal(counter.gw, "nntp-proxy-ord");
  assert.equal(counter.sv, 1);
  assert.equal(event.gw, "nntp-proxy-ord");
  assert.equal(event.sv, 1);

  const unstamped = planArchive({
    counters: [{ counter: "usenet.A.attempts", minute: "2026-12-15T11:00:00Z", res: "m", value: 1 }],
    events: [{ rowid: 3, ts: "2026-12-15T01:00:00Z", kind: "k", provider: "A", detail: "d" }],
  }, NOW);
  assert.equal(unstamped.counterDays.get("2026-12-15")![0]!.gw, "unknown");
  assert.equal(unstamped.counterDays.get("2026-12-15")![0]!.sv, 1);
  assert.equal(unstamped.eventDays.get("2026-12-15")![0]!.gw, "unknown");
  assert.equal(unstamped.eventDays.get("2026-12-15")![0]!.sv, 1);
});

test("merge counters: same (counter, minute, res) from two gateways both survive", () => {
  const { text, total } = mergeCounterJsonl("", [
    { counter: "usenet.A.attempts", minute: "2026-12-15T11:00:00Z", res: "m", value: 1, gw: "gw-a", sv: 1 },
    { counter: "usenet.A.attempts", minute: "2026-12-15T11:00:00Z", res: "m", value: 2, gw: "gw-b", sv: 1 },
  ]);
  assert.equal(total, 2);
  const rows = text.trim().split("\n").map((l) => JSON.parse(l));
  assert.deepEqual(rows.map((r: { gw: string }) => r.gw), ["gw-a", "gw-b"]);
  assert.deepEqual(rows.map((r: { value: number }) => r.value), [1, 2]);
});

test("merge events: dedupe by (gw, rowid), sorted", () => {
  const existing = '{"rowid":2,"ts":"2026-12-15T01:00:00Z","kind":"old","provider":"A","detail":"x","gw":"gw-a","sv":1}\n';
  const { text, total } = mergeEventJsonl(existing, [
    { rowid: 2, ts: "2026-12-15T01:00:00Z", kind: "new", provider: "A", detail: "y", gw: "gw-a", sv: 1 },
    { rowid: 1, ts: "2026-12-15T00:00:00Z", kind: "k", provider: "A", detail: "z", gw: "gw-a", sv: 1 },
  ]);
  assert.equal(total, 2);
  const lines = text.trim().split("\n");
  assert.match(lines[0]!, /"rowid":1/);
  assert.match(lines[1]!, /"kind":"new"/);
});

test("merge events: same rowid from two gateways both survive; same gateway dedupes", async () => {
  const bucket = new FakeBucket();
  const docA = {
    gateway_id: "gw-a",
    events: [{ rowid: 7, ts: "2026-12-15T01:00:00Z", kind: "k", provider: "A", detail: "from a" }],
  };
  const docB = {
    gateway_id: "gw-b",
    events: [{ rowid: 7, ts: "2026-12-15T01:00:00Z", kind: "k", provider: "A", detail: "from b" }],
  };
  await applyArchivePlan(bucket, planArchive(docA, NOW));
  await applyArchivePlan(bucket, planArchive(docB, NOW));
  const key = "archive/events-2026-12-15.jsonl";
  let rows = bucket.store.get(key)!.text.trim().split("\n").map((l) => JSON.parse(l));
  assert.equal(rows.length, 2);
  assert.deepEqual(rows.map((r: { gw: string }) => r.gw), ["gw-a", "gw-b"]);
  assert.deepEqual(rows.map((r: { detail: string }) => r.detail), ["from a", "from b"]);

  // Re-fetch from gw-a with the same (gw, rowid) still dedupes and the
  // latest fetch wins; the gw-b row is untouched.
  const docA2 = {
    gateway_id: "gw-a",
    events: [{ rowid: 7, ts: "2026-12-15T01:00:00Z", kind: "k", provider: "A", detail: "from a2" }],
  };
  await applyArchivePlan(bucket, planArchive(docA2, NOW));
  rows = bucket.store.get(key)!.text.trim().split("\n").map((l) => JSON.parse(l));
  assert.equal(rows.length, 2);
  assert.deepEqual(rows.map((r: { detail: string }) => r.detail), ["from a2", "from b"]);
});

test("apply: idempotent re-merge of the same fetch", async () => {
  const bucket = new FakeBucket();
  const doc = {
    counters: [{ counter: "usenet.A.attempts", minute: "2026-12-15T11:00:00Z", res: "m", value: 3 }],
    events: [{ rowid: 1, ts: "2026-12-15T01:00:00Z", kind: "k", provider: "A", detail: "d" }],
  };
  await applyArchivePlan(bucket, planArchive(doc, NOW));
  const first = new Map([...bucket.store].map(([k, v]) => [k, v.text]));
  await applyArchivePlan(bucket, planArchive(doc, NOW));
  for (const [k, v] of bucket.store) assert.equal(v.text, first.get(k), k);
});
