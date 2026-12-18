# nntp-proxy

A TLS-terminating NNTP proxy for observing per-provider article attempts. It is a TLS-terminating MITM gateway. Usenet downloaders must trust the client-facing certificate. Upstream connections use TLS with normal certificate and hostname verification.

I made this for simplifying downloader configuration, and making sharing usenet provider subscriptions easier. Instead of configuring each upstream provider in your download client (like NZBGet), just point one server to this NNTP gateway. The gateway holds the configuration for upstream providers, can track its own statistics per client, recording article success/failure and self-regulate the upstream provider pool. 

## Build and configure

Build with `CGO_ENABLED=0 go build -o nntp-proxy .` (requires Go modules). Copy `config.example.json` to `/etc/nntp-proxy/config.json` and set the certificate, private key, database path, listen address and listeners. Each listener has a unique name, port and upstream `host:port`. The example uses shadow ports 9101–9107. Protect the private key and database with appropriate filesystem permissions. The service account must be able to read the key and write the database directory, including SQLite journal files.

Install the binary as `/usr/local/bin/nntp-proxy`, create the `nntp-proxy` system user and group, install `nntp-proxy.service` in the systemd unit directory, then run `systemctl daemon-reload` and `systemctl enable --now nntp-proxy`. Check the journal for connection errors and the counter flush errors and, if raw logging is enabled, dropped rows. Stop the service cleanly to flush pending counters.

## Single-origin gateway

The same binary also listens on port 9119 with the configured TLS certificate. Configure each client with that server and a unique `clients` username and password; set each provider's upstream `username` and `password` in the listener configuration. These are secrets: restrict the config to mode 0600. The binary warns at startup when group or other permissions are set.

GROUP holds a provider connection for article-number requests. A message-ID request can use the same socket when the selected provider matches. Another GROUP, reauthentication, a failed connection or disconnect releases it. The gateway closes a pinned session after one minute waiting for the next command. Unsupported commands receive a 500 response. Provider attempts also increment `usenet.client.<username>.attempts`, `.hits`, and `.bytes`.

### Connection sharing

Set each listener's `economics.max_connections` to the account limit available to this process (default 10). For two downloaders with 32 connections each and a provider limit of 50, configure 50 on that listener and give the downloaders distinct usernames. When all 64 requests target that provider, up to 50 run and 14 wait. The next slot goes to the waiting username with the fewest active connections. Arrival order breaks ties. Running transfers finish normally, so equal shares are a target under sustained demand.

The pool covers idle, in-flight, pinned, connecting and legacy sockets. Listeners with the same upstream host:port and configured upstream username share the smallest configured cap. Legacy sessions use a fresh socket and count as one scheduling identity. Different endpoints or processes have independent budgets, even if the provider bills them to the same account.

### Provider selection

The gateway ranks unlimited providers ahead of block accounts. It learns article dates from headers and uses the unknown age bucket when the date is unavailable. It loads historical counters once at startup and updates routing in memory. Within each tier, the gateway ranks by hit rate for the age bucket, adding one hit and one miss to smooth small samples. Providers with no history come last within a tier. Configuration order breaks ties.

A backup that mostly sees another provider's misses may have a misleadingly low hit rate. After 20 first-choice hits or misses in a bucket, routing uses those results separately from rescue attempts. New age-bucket counts exclude errors. Historical counts written by earlier versions may include errors.

If the preferred pool is busy, the gateway gives it a head start. For an available unlimited alternative with hit probability `p`, the estimated wait threshold is

```text
alternative hit time − preferred hit time + alternative miss time × (1 − p) / p
```

Timing uses moving averages per command, including body transfer, with a 100 ms initial estimate. The threshold ranges from 10 ms to 15 seconds. With equal hit times and 50 ms misses, a 10% backup gets a 450 ms threshold and a 90% backup gets 10 ms. A provider with fewer than 20 observations gets 500 ms. A backup below 10% with fewer than 20 first-choice observations gets a one-second trial threshold once it has 20 total observations. These are heuristics. A request tries one alternative at a time. After an overflow miss the preferred provider remains eligible for recovery. Set top-level `"disable_overflow": true` to wait for the preferred provider until the queue budget expires before trying another provider.

Queue waits share a 15-second budget per command, separate from network timeouts. Local contention never counts as an upstream failure or article attempt. After the budget expires the gateway may still try immediately available unlimited providers. Block accounts are eligible only after clean misses on the unlimited tier. Five consecutive upstream failures open a five-minute circuit, followed by one recovery probe.

Run `nntp-proxy stats status --config /etc/nntp-proxy/config.json` for provider state, breaker, pool usage and last event. Changed snapshots are published once per second. The pool details show idle and pinned sockets, active and waiting counts by username, cumulative waits, wait milliseconds and queue timeouts since startup. A wait includes a short wait before overflow. Legacy sessions use the empty username. SQLite events include breaker trips and recoveries, upstream authentication failures and block remaining thresholds (25%, 10%, 5%). Pool contention is aggregated in status to avoid writing an event per wait.

### Backbone-aware article recovery

Give providers that share article storage the same `economics.backbone` label. Matching ignores case and surrounding whitespace. Leave unknown backbones empty. A shared label does not merge connection pools. It also leaves providers eligible for ordinary overflow when a preferred provider is busy.

After a genuine message-ID miss, the gateway estimates each remaining provider's chance of finding the article given each earlier miss. For example, if A and B share storage and C is independent, C usually gets the next attempt after A misses. B remains eligible. Before any miss, a network timeout or open circuit favors a different backbone on the next attempt. Errors and local congestion never supply evidence about article availability.

The starting estimates are heuristics with the weight of 20 observations.

| Relationship to the provider that missed | Initial recovery probability |
| --- | ---: |
| Same known backbone | 5% |
| Either backbone unknown | 25% |
| Different known backbones | 40% |

For each ordered pair, results from other ages refine that starting estimate. The current age bucket then updates it using the refined estimate as 20 observations. With multiple previous misses the gateway uses the lowest pairwise estimate to avoid treating correlated misses as independent. The gateway persists per-age counts as `recovery/<candidate>/after/<missed>/<age>/attempts` and `hits` in the normal counter flush, with URL-escaped provider names. It rebuilds all-age totals at startup.

Within the current economic tier the gateway minimizes estimated time per successful recovery, `(queue wait + p × hit time + (1 − p) × miss time) / p`. Queue wait is estimated from queued work, active capacity and command timing. The first recovery choice with multiple providers in one tier has a 1% chance of sampling an immediately available provider in that tier. This gives lower-ranked providers opportunities to learn. Exploration never bypasses the unlimited tier or adds parallel requests.

## Counters and reports

Run `nntp-proxy stats --config /etc/nntp-proxy/config.json --days 30`; omit `--days` for all history. `--db /path/to/stats.db` reads a database directly; with `--db`, use `--sample-rate` to specify the rate used when collecting the data (otherwise it defaults to 1). The report includes attempts, hits, completion, bytes, sole-source, rescue and age hit rates. Existing v1 attempts tables are not read by this command.

Listeners may optionally include an `economics` object as shown in the example. Set `type` to `unlimited` or `block`; `price_cents` is the price for the term (zero or null means unknown), and `currency` is its currency. Unlimited accounts use `term_months` and `renews_at` (YYYY-MM-DD). Block accounts use `block_total_bytes`, `block_used_baseline_bytes` for consumption before proxy accounting, and `block_started_at` (YYYY-MM-DD). Dates may be null or omitted. `max_connections` caps the gateway pool for that provider (default 10); `backbone` informs recovery routing. Legacy listeners share the same connection budget.

With a config, stats adds a cost section for each listener with economics, regardless of `--days`. Unlimited accounts show the last 30 days of bytes, days until renewal when known, and the term price per decimal GB when the renewal date, term, price and traffic are known. The term starts `term_months` before the configured renewal date. Block consumption is the baseline plus proxy bytes since the block start; if the start is omitted, all recorded bytes are used. Remaining bytes are floored at zero. Burn is bytes in the last 14 days divided by 14, limited to the block start if later; the projected date uses this daily average. Cost windows use the same overlapping bucket rule as `--days`, so compacted buckets may include traffic just before a boundary. `--db` alone has no listener economics and therefore no cost sections.

The namespace is `usenet.<provider>.attempts`, `.hits`, `.misses`, `.errors`, `.bytes`, `.age.<bucket>.attempts`, `.age.<bucket>.hits`, `.sole_source`, `.rescue.attempts`, and `.rescue.hits`. Age buckets are `0-7d`, `8-30d`, `31-90d`, `91-365d`, `366-730d`, `gt730d`, and `unknown`. `usenet.proxy.flush_errors` counts failed counter flushes. Age is measured from the article Date at attempt time; misses, BODY and STAT normally have unknown age, as do future or invalid dates. Bytes count the wire multiline block including CRLF, dot-stuffing and the terminator, excluding the status line; HEAD bytes are zero.

By default all message IDs enter a two-hour in-memory join window, capped at 500,000 IDs and evicting the least recently touched first. Sole-source counts IDs with a hit here, a miss elsewhere and no hit elsewhere. Rescue counts attempts on IDs with another provider's miss, regardless of order. Empty IDs are excluded. Results are recorded when an ID is evicted, including at clean shutdown, so recent join metrics lag. Cross-provider activity separated by eviction is not joined.

Set `stats.sample_rate` between 0 and 1 (default 1) to admit a deterministic fraction of message IDs to the join window. Sole-source and rescue counts in the report are estimates scaled by 1/rate; at rate 0 they are zero. Attempts, hits, misses, errors, bytes and age counters are never sampled. Keep the rate fixed for a database: the report uses the configured current rate for all stored join counts, so changing it makes historical estimates inaccurate.

Counters flush every minute to SQLite. Failed flushes retain deltas for retry; clean shutdown attempts a final flush. Run `nntp-proxy compact --config /etc/nntp-proxy/config.json` (or `--db path`) to combine complete minute buckets older than 48 hours into hours, and complete hour buckets older than 90 days into days. Compaction also runs at startup and is idempotent. A `--days` boundary includes any coarser bucket it overlaps, so older data may extend the window by up to one day.

Set `stats.raw_log` to true to additionally write v1 attempt rows for forensics; it defaults to false. AUTHINFO is never logged. Bounded asynchronous taps protect forwarding: tap overflow or protocol confusion disables parsing for that connection. Raw logging uses a bounded queue and can drop rows on overflow or database failure. Statistics are observational and may be incomplete. NZBGet's lockstep behavior is assumed. SQLite stores timestamps in UTC.
