# nntp-stats-publisher

Standalone Cloudflare Worker replacing the nookie-hosted
`scripts/publish-rollup.sh` + `scripts/export-rollup.py` pair.

Every 5 minutes (cron `*/5 * * * *`) it:

1. Fetches the gateway export document (`EXPORT_URL`, bearer token
   from the `GATEWAY_EXPORT_TOKEN` secret).
2. Computes the stats rollup with a faithful TypeScript port of
   `export-rollup.py` (`src/rollup.ts`) and validates it the way
   `publish-rollup.sh` does.
3. Merges the raw counters and events into per-day archive objects
   (`src/archive.ts`): `archive/counters-YYYY-MM-DD.jsonl` and
   `archive/events-YYYY-MM-DD.jsonl` in the same bucket.
4. Writes `rollup/latest.json` last of the R2 writes.
5. Writes one Analytics Engine point per provider for the cycle
   (`src/analytics.ts`). AE is the hot ~3-month query layer in
   front of the permanent R2 archive, never a replacement for it;
   the doubles are the same cumulative `windows.all` provider
   scalars the rollup publishes (a per-cycle snapshot — read the
   latest point or difference successive points, don't sum across
   points). AE failures are caught, counted, and logged
   (`ae(written=…, failed=…, skipped=…)` on the OK line) and can
   never fail the R2 publish.

A failed fetch or an invalid rollup writes nothing (R2 or AE), so
a good rollup is never overwritten by a partial one.

## Bindings and config

| Name | Kind | Value |
|---|---|---|
| `GATEWAY_STATS` | R2 bucket | `nntp-proxy-stats` (same binding name Rutter reads) |
| `GATEWAY_ANALYTICS` | Analytics Engine dataset | `nntp_gateway_stats` (schema in `src/analytics.ts`) |
| `GATEWAY_EXPORT_TOKEN` | secret | gateway export bearer token |
| `EXPORT_URL` | var | `https://nntp.hallouminati.net:9118/export` |
| `ECONOMICS_JSON` | var (optional) | gateway config or economics map, see below |

## Economics (important)

The gateway now exports an additive `economics` map. This publisher still ignores it and the new `entity.` counters. The Python exporter reads economics from a
gateway config file on nookie (`/etc/nntp-proxy/config.json`),
whitelisting fields; usernames and passwords never reach the
rollup. The Worker cannot read that file, so it resolves economics
in this order:

1. `ECONOMICS_JSON` var: either a gateway config document
   (`{"listeners": [...]}`) or an already-whitelisted economics map.
2. Economics carried forward from the `rollup/latest.json` already
   in R2, so parity holds through the parallel-run cutover.
3. `{}` — every `pool_cap` falls back to 10, exactly like the
   Python run without a config.

## Archive

The gateway keeps only 48h, so the archive is the only long memory
for ODS-style slicing. Every counter row is archived as served
(`counter/minute/res/value`), including rows the rollup skips.
Every archive row, counter and event, also carries the stamp:
`gw`, the export document's `gateway_id` (`"unknown"` when the
document has none), and `sv`, the archive schema version
(`ARCHIVE_SCHEMA_VERSION`, currently 1). Dedupe key is
`(gw, counter, minute, res)`; events dedupe on `(gw, rowid)`,
because rowids are unique only inside one gateway database and a
rebuilt gateway restarts them; on conflict the latest fetch wins.
Read-modify-write touches only
today and yesterday (UTC, by `exported_at`) with an etag
precondition; past days are immutable. Lines are sorted for
diff-stability.

## Tests

```sh
npm test          # golden + archive + publish + analytics tests (needs python3 + node >= 22)
npm run typecheck # needs npm install first
```

The golden test runs the real Python exporter and the TS port over
`test/fixtures/live-export.json` (one captured live export) and a
synthetic edge fixture, and diffs byte for byte.

## Deploy (coordinator only)

```sh
npm install
npx wrangler secret put GATEWAY_EXPORT_TOKEN < ~/.config/nntp-export-token
npx wrangler deploy
```

Then run both publishers in parallel, verify parity in R2, and
retire the nookie cron.
