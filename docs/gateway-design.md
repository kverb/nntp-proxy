# NNTP Gateway — single-origin client design (Direction, 2026-11-30)

## The change

Today every client configures every provider itself: NZBGet holds seven
server entries, each pointed at a per-provider port on the proxy host
(9101-9107), and NZBGet's own level/retry logic decides who gets asked what.
The proxy observes; the client orchestrates.

The gateway inverts that. Clients configure exactly ONE server:

- host: the gateway (the gateway host), one port, TLS as today
- credentials: the client's own username/password (AUTHINFO), registered
  in the gateway's config on the proxy host

The gateway owns all provider configuration (hosts, credentials, connection
limits, tiers) in that same config file, and orchestrates upstreams itself.

## What the gateway does per request

- Maintains a connection pool per provider, capped at that provider's
  connection limit; client connections never map 1:1 to upstream.
- ARTICLE/BODY/HEAD/STAT by message-id: the gateway picks an ordered list of
  providers (policy below), tries them in order, and returns the first hit.
  The client sees one request and one answer — provider misses and failover
  are invisible to it. Completion becomes the union of all providers.
- GROUP and other session commands are handled against a pinned upstream
  context per client connection.
- A provider that errors or times out is circuit-broken for a cooldown and
  routed around automatically.
- Every attempt still feeds the ODS counters, now also keyed by client, so
  stats answer per-client and per-provider questions from one vantage point.

## What the stats buy dynamically (the point of collecting them)

- Age-aware ordering: route by observed hit rate per article-age bucket
  (fresh articles to whoever serves them cheapest/fastest; old articles
  straight to the high-retention providers instead of asking everyone).
- Block accounts last: metered providers (BulkNews) are asked ONLY when all
  unmetered providers missed — the rescue case. Rescue-rate stats say how
  often that spend actually pays.
- Health-based routing: providers with rising error/miss rates get
  deprioritised automatically rather than by manual NZBGet surgery.

## Migration

- The gateway listens on a NEW port (9119) alongside the existing 910x
  per-provider ports, which keep working unchanged as fallback.
- Proof order: Muse's probe client exercises the gateway end-to-end first
  (auth, hit, miss-then-rescue, block-last ordering). Only then does the operator
  repoint NZBGet to the single gateway entry, at his own pace, same as the
  910x migration.
- NZBGet's seven entries collapse to one (the old entries can be disabled,
  not deleted, until the gateway has carried real traffic for a few days).

## Open choices for the operator

- Client auth: AUTHINFO username/password (recommended) vs dedicated port
  per client. AUTHINFO travels with the client and keys stats per client;
  ports are simpler but sprawl and identify by source, not identity.
- Policy v1 scope: age-aware ordering + block-last + circuit breaking is
  the proposed first cut; anything smarter waits for gateway-era stats.
## Article caching in Cloudflare (2026-11-30 — the v3 kicker)

Articles are immutable and content-addressed by message-id, which makes them
natural cache objects. The gateway becomes read-through / write-through:

- Read path for ARTICLE/BODY/HEAD/STAT by message-id: (1) R2 cache lookup,
  key `articles/<sha256(message-id)>`; (2) on a miss, providers in policy
  order. STAT is answered by object existence; HEAD/BODY/ARTICLE are all
  served from the one stored object (the complete article, headers + body,
  stored raw exactly as the provider served it — yEnc bytes untouched).
- Write path: on a provider hit, the article is written to R2
  asynchronously (never blocking the client's response). Misses are NOT
  cached in R2; "nobody has it" lives briefly in gateway memory only.
- Store: R2 (zero egress, $0.015/GB-month list). The only reader is our own
  gateway, so edge/CDN caching buys little — R2 is the right Cloudflare
  layer. Object metadata carries the message-id, source provider and article
  date, which is exactly the spine the future msgid-keyed relational table
  needs: R2 holds the bytes, the table holds the knowledge.
- Cost control: an R2 lifecycle rule expires cached articles after a TTL
  (proposed 30 days to start). Policy knob: cache everything, or only cache
  articles older than N days (fresh articles are cheap to re-fetch; old
  ones are the retention risk). Decide from measured hit rates.
- Measurement: new counters usenet.cache.hits/.misses/.stores/.bytes_served
  so the cache has to prove its value like everything else.
- The strategic point: every download grows a private article spool whose
  retention is ours, not a provider's. A re-grab, a retry, or a second
  client fetching the same release never touches a provider for articles
  already in the spool — and an article in the spool is immune to provider
  retention loss entirely.
## Provider economics (the operator, 2026-11-30 — v2 captures, v3 optimizes)

- v2 (now): the proxy config gains a per-provider `economics` schema —
  account type (unlimited vs block), price/term/renewal date, block total +
  pre-proxy baseline consumption, max connections, backbone — and the stats
  report prices observed traffic against it: block burn rate and projected
  exhaustion, unlimited $/GB and renewal countdown. (Build: BRIEF3.md.)
- Long term (filed, not built): as renewal windows approach, Muse searches
  for deals on the providers we actually keep (the Nov 28 Black Friday
  lesson applies: same-backbone "deals" are duplication, not savings).
- And as the v3 article spool grows, our own retention reduces what unlimited
  subscriptions are FOR — the cost optimum shifts toward cheap block accounts
  for rescue duty plus the spool, potentially retiring some unlimited subs.
  The economics schema + counters are what make that decision measurable
  instead of vibes.
## Failure notification + response (the operator, 2026-11-30)

The gateway records structured events in its own DB (breaker trip/recover,
auth failure, pool saturation, block-low) and exposes a status read (provider
states, breaker states, pool use). Alerting consumes that — it does not live
in the gateway. Delivery follows the Rutter watchdog pattern the operator set
2026-11-20: a watchdog check polls the events, change-only, silent when
healthy, delivered in the Rutter chat with diagnosis context attached —
never the household Signal group.

Noise rules: a breaker that trips and recovers inside its cooldown is a
digest line, not an alert. Alerts fire on (a) auth failures — they never
self-heal; (b) a provider still benched after hours, not minutes;
(c) ALL providers down at once, which means our side, not theirs;
(d) block accounts crossing low-water marks. Every alert closes with a
recovery message when the state clears.

Action taxonomy — the alert names the class and whose move it is:
- Provider outage (single provider, timeouts/refusals): NO action. The
  gateway routes around it; the breaker half-opens on cooldown and
  self-recovers. Escalate only if still down after ~6h -> provider support
  ticket or drop them at renewal (the counters carry the evidence).
- Auth failure (481): The operator's move — account expired, password changed, or
  sub lapsed. The alert says which provider and when it started failing.
- All providers failing together: The gateway's move — the gateway host egress /
  local network; diagnose the host, not the providers.
- Connection-limit saturation: gateway tuning (pool size) — Muse's move,
  with the numbers attached.
- Block low/exhausted: The operator's move only if the rescue stats justify a
  refill; the alert carries the measured rescue rate so the decision is
  priced, not guessed.

## Provider selection as built (status, 2026-12-18)

The gateway described above is built and in production. Clients use the
single gateway entry; the per-provider ports remain configured as fallback
listeners. The Cloudflare article cache is still deferred. This section is
the precise selection policy the code implements; it refines the policy
sketch in "What the gateway does per request" and "What the stats buy
dynamically" above.

Ordering is computed fresh for every article request. There is no
round-robin and no load spreading:

1. Block accounts (economics type `block`) sort after all unmetered
   providers, whatever their hit rate.
2. Providers with recorded attempts in the article's age bucket sort
   before providers with no history in that bucket.
3. Among providers with history, higher hit rate (hits / attempts) for
   that bucket wins. The sort is stable, so ties keep configuration
   order.

The gateway walks the order and returns the first hit. A miss or an
error advances the walk to the next provider, so completion is the
union of all providers, as designed. One refinement on the original
sketch: error rates do not feed the ranking. Errors feed only the
circuit breaker below; the ranking is hit-rate history alone. A
consequence is that the order is self-reinforcing: the provider with
the best recorded hit rate is asked first for nearly every article,
and while it keeps hitting, the others are never consulted. Long
stretches where a single provider carries all traffic are the normal
output of this policy.

Connections: each provider has a fixed pool sized by its economics
`max_connections` (default 10). Client connections never map 1:1 to
upstream connections; a request borrows a pooled connection and
returns it. If the chosen provider's pool is exhausted, the request
waits up to 15 seconds for a slot. A pool timeout counts as a failure
for that provider and the walk moves to the next provider, so excess
concurrency spills down the order rather than queueing indefinitely.

Circuit breaker: five consecutive failures on a provider open a
five-minute circuit. While open, the provider is skipped entirely.
After the cooldown, one probe request is admitted; a success closes
the circuit and resets the failure count, a failure reopens it.
GROUP pins a provider connection for the session, as designed.
