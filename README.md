# nntp-proxy

A TLS-terminating NNTP proxy for observing per-provider article attempts. It is a TLS-terminating MITM gateway. Usenet downloaders must trust the client-facing certificate. Upstream connections use TLS with normal certificate and hostname verification.

I made this for simplifying downloader configuration, and making sharing usenet provider subscriptions easier. Instead of configuring each upstream provider in your download client (like NZBGet), just point one server to this NNTP gateway. The gateway holds the configuration for upstream providers, can track its own statistics per client, recording article success/failure and self-regulate the upstream provider pool. 

## Build and configure

Build with `CGO_ENABLED=0 go build -o nntp-proxy .` (requires Go modules). Copy `config.example.json` to `/etc/nntp-proxy/config.json` and set the certificate, private key, database path, listen address and listeners. Each listener has a unique name, port and upstream `host:port`. The example uses shadow ports 9101–9107. Protect the private key and database with appropriate filesystem permissions. The service account must be able to read the key and write the database directory, including SQLite journal files.

Install the binary as `/usr/local/bin/nntp-proxy`, create the `nntp-proxy` system user and group, install `nntp-proxy.service` in the systemd unit directory, then run `systemctl daemon-reload` and `systemctl enable --now nntp-proxy`. Check the journal for connection errors and the counter flush errors and, if raw logging is enabled, dropped rows. Stop the service cleanly to flush pending counters.

## Single-origin gateway

The same binary also listens on port 9119 with the configured TLS certificate. Configure each client with that server and a unique `clients` username and password; set each provider's upstream `username` and `password` in the listener configuration. These are secrets: restrict the config to mode 0600. The binary warns at startup when group or other permissions are set.

GROUP holds a provider connection for article-number requests until another GROUP or disconnect. Unsupported commands receive a 500 response. Provider attempts also increment `usenet.client.<username>.attempts`, `.hits`, and `.bytes`.

### Provider selection

The gateway does not round-robin, and it does not spread load evenly. For each article it builds a fresh provider order. Article dates are learned from headers; requests without a known date use the unknown bucket. The order is:

1. Block accounts go last. Unmetered providers are always tried first.
2. A provider with recorded attempts for the article's age bucket ranks before one with none.
3. Within that, the higher observed hit rate for the bucket wins. Ties keep configuration order.

The gateway tries providers in that order and returns the first hit. A miss or an error moves the request to the next provider. Because the order follows measured hit rates, one strong provider can carry nearly all traffic while the rest stay idle as fallback. That is the expected state, not a fault.

Each provider has a fixed connection pool, capped by its `max_connections`. Client connections never map one-to-one to upstream connections; each request borrows a pooled connection and returns it. If the first provider's pool is full, a request waits up to 15 seconds for a free slot. On timeout the request counts as a failure for that provider and moves to the next one in the order. Five consecutive failures open a five-minute circuit for that provider: it is skipped entirely, one probe request tests it after the cooldown, and a success restores it.

Run `nntp-proxy stats status --config /etc/nntp-proxy/config.json` for provider state, breaker, pool usage and last event. The SQLite `events` table records breaker trips and recoveries, upstream authentication failures, pool saturation, and block remaining thresholds (25%, 10%, 5%). An external watchdog may consume these events. The article cache is deferred.

## Counters and reports

Run `nntp-proxy stats --config /etc/nntp-proxy/config.json --days 30`; omit `--days` for all history. `--db /path/to/stats.db` reads a database directly; with `--db`, use `--sample-rate` to specify the rate used when collecting the data (otherwise it defaults to 1). The report includes attempts, hits, completion, bytes, sole-source, rescue and age hit rates. Existing v1 attempts tables are not read by this command.

Listeners may optionally include an `economics` object as shown in the example. Set `type` to `unlimited` or `block`; `price_cents` is the price for the term (zero or null means unknown), and `currency` is its currency. Unlimited accounts use `term_months` and `renews_at` (YYYY-MM-DD). Block accounts use `block_total_bytes`, `block_used_baseline_bytes` for consumption before proxy accounting, and `block_started_at` (YYYY-MM-DD). Dates may be null or omitted. `max_connections` caps the gateway pool for that provider (default 10); `backbone` is informational. The legacy listeners retain their original connection behavior.

With a config, stats adds a cost section for each listener with economics, regardless of `--days`. Unlimited accounts show the last 30 days of bytes, days until renewal when known, and the term price per decimal GB when the renewal date, term, price and traffic are known. The term starts `term_months` before the configured renewal date. Block consumption is the baseline plus proxy bytes since the block start; if the start is omitted, all recorded bytes are used. Remaining bytes are floored at zero. Burn is bytes in the last 14 days divided by 14, limited to the block start if later; the projected date uses this daily average. Cost windows use the same overlapping bucket rule as `--days`, so compacted buckets may include traffic just before a boundary. `--db` alone has no listener economics and therefore no cost sections.

The namespace is `usenet.<provider>.attempts`, `.hits`, `.misses`, `.errors`, `.bytes`, `.age.<bucket>.attempts`, `.age.<bucket>.hits`, `.sole_source`, `.rescue.attempts`, and `.rescue.hits`. Age buckets are `0-7d`, `8-30d`, `31-90d`, `91-365d`, `366-730d`, `gt730d`, and `unknown`. `usenet.proxy.flush_errors` counts failed counter flushes. Age is measured from the article Date at attempt time; misses, BODY and STAT normally have unknown age, as do future or invalid dates. Bytes count the wire multiline block including CRLF, dot-stuffing and the terminator, excluding the status line; HEAD bytes are zero.

By default all message IDs enter a two-hour in-memory join window, capped at 500,000 IDs and evicting the least recently touched first. Sole-source counts IDs with a hit here, a miss elsewhere and no hit elsewhere. Rescue counts attempts on IDs with another provider's miss, regardless of order. Empty IDs are excluded. Results are recorded when an ID is evicted, including at clean shutdown, so recent join metrics lag. Cross-provider activity separated by eviction is not joined.

Set `stats.sample_rate` between 0 and 1 (default 1) to admit a deterministic fraction of message IDs to the join window. Sole-source and rescue counts in the report are estimates scaled by 1/rate; at rate 0 they are zero. Attempts, hits, misses, errors, bytes and age counters are never sampled. Keep the rate fixed for a database: the report uses the configured current rate for all stored join counts, so changing it makes historical estimates inaccurate.

Counters flush every minute to SQLite. Failed flushes retain deltas for retry; clean shutdown attempts a final flush. Run `nntp-proxy compact --config /etc/nntp-proxy/config.json` (or `--db path`) to combine complete minute buckets older than 48 hours into hours, and complete hour buckets older than 90 days into days. Compaction also runs at startup and is idempotent. A `--days` boundary includes any coarser bucket it overlaps, so older data may extend the window by up to one day.

Set `stats.raw_log` to true to additionally write v1 attempt rows for forensics; it defaults to false. AUTHINFO is never logged. Bounded asynchronous taps protect forwarding: tap overflow or protocol confusion disables parsing for that connection. Raw logging uses a bounded queue and can drop rows on overflow or database failure. Statistics are observational and may be incomplete. NZBGet's lockstep behavior is assumed. SQLite stores timestamps in UTC.
