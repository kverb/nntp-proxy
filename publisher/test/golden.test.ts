/**
 * GOLDEN TEST: run the Python exporter (scripts/export-rollup.py)
 * and the TS port over the same export documents and diff BYTE FOR
 * BYTE. Fixtures:
 *  - live-export.json: one captured live /export document
 *    (2026-12-15, gateway nntp-proxy-ord). Regenerate with
 *    scripts/publish-rollup.sh's fetch step if the shape changes.
 *  - edge-export.json + edge-config.json: synthetic coverage of
 *    every suffix/age bucket, dotted names, res h/d, window edges,
 *    >20 events, economics-from-config, non-ASCII escaping.
 * exported_at comes from each fixture, so output is deterministic.
 */
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { computeRollup, pythonStringify } from "../src/rollup.ts";

const here = dirname(fileURLToPath(import.meta.url));
const repoRoot = join(here, "..", "..");
const pyExporter = join(repoRoot, "scripts", "export-rollup.py");

function pythonRollup(fixture: string, config?: string): string {
  const args = [pyExporter, join(here, "fixtures", fixture)];
  if (config) args.push("--config", join(here, "fixtures", config));
  // PYTHONHASHSEED irrelevant (no set iteration reaches output), but
  // keep the environment minimal and identical across runs.
  return execFileSync("python3", args, { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });
}

function tsRollup(fixture: string, config?: string): string {
  const doc = JSON.parse(readFileSync(join(here, "fixtures", fixture), "utf8"));
  const cfg = config ? JSON.parse(readFileSync(join(here, "fixtures", config), "utf8")) : undefined;
  return pythonStringify(computeRollup(doc, { config: cfg }));
}

function assertByteEqual(fixture: string, config?: string): void {
  const py = pythonRollup(fixture, config);
  const ts = tsRollup(fixture, config);
  if (py !== ts) {
    const a = py.split("\n"), b = ts.split("\n");
    for (let i = 0; i < Math.max(a.length, b.length); i++) {
      if (a[i] !== b[i]) {
        assert.fail(
          `${fixture}: first differing line ${i + 1}:\n  python: ${a[i]}\n  ts:     ${b[i]}\n` +
          `(python ${py.length} bytes, ts ${ts.length} bytes)`);
      }
    }
    assert.fail(`${fixture}: length differs (python ${py.length}, ts ${ts.length})`);
  }
  assert.deepEqual(JSON.parse(ts), JSON.parse(py));
}

test("golden: live export, no config (economics {})", () => {
  assertByteEqual("live-export.json");
});

test("golden: live export with config economics", () => {
  assertByteEqual("live-export.json", "edge-config.json");
});

test("golden: edge export, no config", () => {
  assertByteEqual("edge-export.json");
});

test("golden: edge export with config economics", () => {
  assertByteEqual("edge-export.json", "edge-config.json");
});
