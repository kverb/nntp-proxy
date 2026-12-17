Build a protocol-aware NNTP proxy in Go that logs per-article provider statistics while forwarding traffic byte-faithfully.

## Context
A usenet setup: NZBGet is the only client. It connects to a proxy host where today nginx stream runs seven TLS listeners (ports 9001-9007), one per provider, forwarding blindly:
- 9001 Newsgroup Ninja -> news-us.newsgroup.ninja:563
- 9002 Eweka -> news.eweka.nl:563
- 9003 Newshosting -> news.newshosting.com:563
- 9004 ViperNews -> news.vipernews.com:563
- 9005 NewsDemon -> uswest.newsdemon.com:563
- 9006 BulkNews -> news.bulknews.eu:443
- 9007 TweakNews -> news.tweaknews.eu:563
Each NZBGet server entry allows 30-60 concurrent connections. NZBGet assigns each article to one provider and escalates to others on a miss (430), so the full attempt chain per article is observable at the proxy. The owner wants per-provider analytics: raw completion %, sole-source rate (articles a provider had that every other asked provider missed), rescue rate, retention (success by article age), and bytes per provider. NZBGet 26.3 exposes none of this.

## Deliverable: this repo becomes the `nntp-proxy` program.

### Proxy core
- Config (JSON or TOML, your choice; document it): list of listeners {port, name, upstream host:port}, TLS cert/key paths for the client-facing side, sqlite db path, listen address.
- Per connection: terminate TLS from the client (cert paths from config), dial the upstream over TLS (ServerName = upstream host, standard verification), then shuttle bytes full-duplex in both directions. Forwarding must never wait on logging or parsing: the byte path is two copy goroutines; parsers tap copies of the streams.
- NNTP tap parser, per connection:
  - Client->server: line-based command parsing. Recognize ARTICLE, BODY, HEAD, STAT with a <message-id> argument (also tolerate the by-number form: log those with an empty msgid and a flag, they are rare). All other commands pass untracked.
  - Server->client: NNTP is lockstep per connection (one outstanding command). Keep a FIFO of pending article commands. On the response status line for a pending article command: 220/221/222/223 = hit; 430/423 and other 4xx/5xx = miss/error. For ARTICLE/HEAD hits, the following header block contains a `Date:` header - capture it as the article date. For ARTICLE/BODY hits, count the bytes of the multiline block (through the terminating "." line) as the article bytes.
  - Desync safety: any parse confusion (unexpected line, oversized line, mid-block disconnect) -> stop parsing that connection permanently and keep shuttling bytes blindly. A malformed log row is acceptable; a stalled or corrupted byte stream is not.
  - SECURITY: never log AUTHINFO or any credential material. Only article commands produce log rows, and only the fields listed below.
- Log row per completed article attempt: ts_utc, provider (listener name), msgid, command (ARTICLE/BODY/HEAD/STAT), status_code, result (hit/miss/error), response_bytes (block bytes for hits, 0 otherwise), article_date (nullable, from the Date header), latency_ms (command seen -> status line seen).
- Storage: SQLite, pure-Go driver (build must be CGO_ENABLED=0 static). A single writer goroutine batches inserts (flush ~1s or ~500 rows). If the writer falls behind, drop rows and count drops (expose the counter in logs/status) - never block forwarding.
- Line-length and memory safety: cap buffered line length (e.g. 64 KiB) for the parser tap; the byte shuttle itself is unbuffered streaming.

### Stats subcommand
`nntp-proxy rollup [--days N]` reads the sqlite log and prints per-provider:
- attempts, hits, completion %, total response bytes
- sole-source articles: distinct msgids where this provider hit and at least one other provider was tried and missed, and no other provider hit; also sole-source as % of this provider's hits
- rescue rate: among this provider's attempts on msgids where at least one OTHER provider missed, the % that hit
- retention: hit rate by article-age bucket at fetch time (0-7d, 8-30d, 31-90d, 91-365d, 366-730d, >730d) using article_date; attempts with unknown age reported separately
Keep the SQL straightforward; correctness over cleverness.

### Tests (must pass with `go test ./...`)
Using an in-process fake NNTP server and a test client through the proxy:
- ARTICLE hit (220 + headers with Date + body block) logged with date + bytes; ARTICLE miss (430) logged as miss
- HEAD hit captures Date; STAT hit/miss logged
- AUTHINFO exchange produces NO log rows
- Garbage/desync mid-stream: connection keeps forwarding (client still gets its bytes)
- Multiple concurrent connections keep independent parser state
- Rollup math on a seeded sqlite fixture: sole-source and rescue-rate numbers match hand-computed expectations

### Packaging
- `nntp-proxy.service` systemd unit (runs as root or a dedicated user, Restart=on-failure).
- README.md: config format, build (CGO_ENABLED=0 go build), deploy + cutover notes: run first on shadow ports 9101-9107 alongside nginx for validation, then move production ports 9001-9007 over one at a time by stopping the nginx stream listener for that port; nginx config stays as the documented fallback. Note the proxy is a TLS-terminating MITM by design, same as the nginx setup it replaces.
- Do not commit anything. Leave the working tree for review.
