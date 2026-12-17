# BRIEF3 — provider economics in config + cost section in stats (nntp-proxy v2)

## Goal
Make provider cost a first-class input to the proxy's business logic. v2 step:
capture the economics in config, and make the `stats` report price the traffic
the counters already observe. (Dynamic cost-based routing is the v3 gateway's
job; it will read this same schema.)

## Config schema (backward compatible — existing configs load unchanged)
Each listener gains an OPTIONAL `economics` object:

```json
"economics": {
  "type": "unlimited" | "block",
  "price_cents": 0,              // what we pay per term; 0/null = unknown
  "currency": "USD",
  "term_months": 12,             // subscription term (unlimited)
  "renews_at": "2027-11-24",     // next renewal / expiry date, nullable
  "block_total_bytes": 0,        // block accounts: total block size
  "block_used_baseline_bytes": 0,// block accounts: bytes consumed BEFORE proxy accounting began
  "block_started_at": "2026-11-01", // block accounts: when this block was bought, nullable
  "max_connections": 32,         // provider connection limit (informational in v2)
  "backbone": "Omicron"          // optional free string
}
```

Absent `economics` = provider simply has no cost section. Never log or print
credentials; economics contains no secrets.

## stats cost section
After the existing per-provider report, for each provider WITH economics print:

- unlimited: days until `renews_at` (if set); bytes served in the last 30 days
  (from counters); effective cost per GB = price / bytes served in the current
  term window (only when price > 0 and bytes > 0).
- block: consumed = block_used_baseline_bytes + proxied bytes since
  block_started_at (from the counters table, `usenet.<provider>.bytes`);
  remaining bytes and % used; average burn rate over the last 14 days;
  projected exhaustion date = today + remaining / burn (omit when burn is 0).

Byte totals MUST reuse the same cross-resolution aggregation the existing
stats report already uses for its byte totals (counters live at minute/hour/
day resolutions after compaction; a given period exists at exactly one
resolution — do not double count).

## Tests
- Config with and without `economics` parses; example config updated.
- Block math fixture: baseline + synthetic counter rows -> remaining, % used,
  and exhaustion projection all correct.
- Unlimited: renewal countdown and $/GB math correct on fixture data.
- Provider without economics produces no cost section and no error.

## Constraints
- No new counters; read-only over the existing counters table.
- `go test ./...` must pass. Do not commit. Update README + config.example.json.
