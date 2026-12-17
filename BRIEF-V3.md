# BRIEF-V3 — single-origin NNTP gateway (R2 article cache DEFERRED)

Builds on the v2 proxy in this repo (ODS counters, economics config, stats CLI
all stay). Design of record: docs/gateway-design.md — read it first; this brief
is the buildable subset. Scope is the gateway only: Ken deferred the R2 article
cache on 2026-11-30 (cost) — see section B for the one design constraint that
deferral imposes. Do not commit.

## A. Gateway (new listener, port 9119, same TLS cert, alongside 9101-9107)

- Clients configure ONE server: the gateway, TLS, with their own AUTHINFO
  username/password. Config gains a `clients` list ({username, password}).
  Unknown credentials are rejected (481). Client identity keys the stats.
- Provider configuration moves server-side: each listener/provider entry
  gains upstream `username`/`password` fields (the gateway authenticates to
  providers itself; Muse populates real values at deploy time — code only
  needs the fields). The config file now holds secrets: load it regardless,
  but warn at startup if its permissions are wider than 0600.
- Upstream connection pool per provider, capped at economics.max_connections
  (default 10 when unset). Client connections never map 1:1 to upstreams.
- ARTICLE/BODY/HEAD/STAT by message-id: choose an ordered provider list
  (policy below), try in order, return the first hit; misses/failover are
  invisible to the client. Every upstream attempt feeds the existing counter
  engine, now also keyed by client: usenet.client.<name>.attempts/.hits/.bytes.
- GROUP: pin the client connection to one upstream for group context;
  article-number requests go to the pinned upstream. Commands the gateway
  cannot honour get a clean 500-class response, never a hang or a dropped
  connection.
- Routing policy v1 (exactly this, no more):
  1. Order unmetered providers by observed hit rate in the article's age
     bucket (from the counters; cold-start = config order).
  2. Metered (economics.type == "block") providers are rescue-only: asked
     only after every unmetered provider missed.
  3. Circuit breaker per provider: after 5 consecutive errors/timeouts,
     bench for 5 minutes; half-open with a single probe; success closes,
     failure re-benches. Breaker state is visible in the status read.
- Events: an `events` table (ts, kind, provider, detail) recording breaker
  trip/recover, upstream auth failure, pool saturation, and block low-water
  crossings (25%/10%/5% remaining). The stats CLI gains a `status` view:
  per-provider state (up/benched/down), breaker state, pool in-use, last
  event per provider. NO alerting transport in the binary — a watchdog
  consumes the events table.

## B. Article cache in Cloudflare R2 — DEFERRED, DO NOT BUILD

Ken deferred the cache on 2026-11-30 (cost). No R2 code, no cache config
section, no cache counters in this build. One design constraint survives the
deferral: keep the gateway's provider-fetch path behind a single function, so
a read-through cache can wrap it later without restructuring the gateway.

## Tests (all must pass; existing v2 tests keep passing)
- Client auth accept/reject; per-client counters land.
- Pool cap respected under concurrent load.
- Failover: first provider 430 -> second serves; client sees one answer.
- Block-last: block provider is not asked until all unmetered miss.
- Breaker: trips after threshold, probes after cooldown, recovers.
- GROUP pinning keeps article-number requests on one upstream.

## Constraints
Pure Go, standard library preferred; `go test ./...` green; README and
config.example.json updated (gateway section, fake values only);
systemd unit unchanged (the gateway is a listener in the same binary).
