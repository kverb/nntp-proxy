#!/usr/bin/env python3
"""Stats rollup exporter for the NNTP gateway. Runs locally on nookie.

Reads the gateway's HTTPS export document (a file path argument, or
stdin when no argument or "-" is given) and prints ONE rollup JSON
document to stdout. The export document carries counters, events and
gateway_status rows in the gateway DB's field shape, so the rollup
computation below is unchanged from the former sqlite version.
Economics still come from an optional gateway config file (--config,
or /etc/nntp-proxy/config.json when present). This script ignores the new
export economics map, so without a config economics is {} and every pool_cap
falls back to DEFAULT_POOL_CAP. No usernames/passwords from the config
are exported: economics fields are whitelisted.

Counter names (verified against the live DB, see counters.go):
  usenet.<provider>.attempts|hits|misses|errors|bytes|sole_source
  usenet.<provider>.rescue.attempts|rescue.hits
  usenet.<provider>.age.<bucket>.attempts|hits
  usenet.client.<user>.attempts|hits|bytes
Provider names may contain dots and spaces (e.g. "Usenet.farm",
"Newsgroup Ninja"), so counters are parsed by known suffix, never by
naive dot-splitting.

Windows: a (counter, period) exists at exactly one resolution tier
(res 'm'/'h'/'d') at a time, so summing every row whose period start
(the `minute` column) falls inside the window never double counts.
"""
import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone

AGE_BUCKETS = ["0-7d", "8-30d", "31-90d", "91-365d", "366-730d", "gt730d", "unknown"]
# Longest suffixes first: "rescue.attempts" must win over "attempts",
# or provider "X.rescue" would be invented.
SCALAR_SUFFIXES = [
    ("rescue.attempts", "rescue_attempts"),
    ("rescue.hits", "rescue_hits"),
    ("sole_source", "sole_source"),
    ("attempts", "attempts"),
    ("hits", "hits"),
    ("misses", "misses"),
    ("errors", "errors"),
    ("bytes", "bytes"),
]
ECO_FIELDS = [
    "type", "backbone", "max_connections", "price_cents", "currency",
    "term_months", "renews_at", "block_total_bytes",
    "block_used_baseline_bytes", "block_started_at",
]
DEFAULT_POOL_CAP = 10  # mirrors newGateway() in gateway.go


def empty_provider():
    p = {k: 0 for k in ("attempts", "hits", "misses", "errors", "bytes",
                        "sole_source", "rescue_attempts", "rescue_hits")}
    p["age"] = {b: {"attempts": 0, "hits": 0} for b in AGE_BUCKETS}
    return p


def parse_counter(counter):
    """Return (kind, name, field, bucket) or None to skip the counter.

    kind is 'provider' or 'client'. For age counters field is
    'attempts'/'hits' and bucket is the age label.
    """
    if not counter.startswith("usenet."):
        return None
    rest = counter[len("usenet."):]
    if rest.startswith("proxy."):
        return None  # internal engine counters, e.g. usenet.proxy.flush_errors
    if rest.startswith("client."):
        body = rest[len("client."):]
        for suffix in ("attempts", "hits", "bytes"):
            if body.endswith("." + suffix) and len(body) > len(suffix) + 1:
                return ("client", body[: -(len(suffix) + 1)], suffix, None)
        return None
    # Age counters first: ".age.<bucket>.attempts|hits" suffix.
    for bucket in AGE_BUCKETS:
        for field in ("attempts", "hits"):
            suffix = ".age.%s.%s" % (bucket, field)
            if rest.endswith(suffix) and len(rest) > len(suffix):
                return ("provider", rest[: -len(suffix)], field, bucket)
    for suffix, field in SCALAR_SUFFIXES:
        if rest.endswith("." + suffix) and len(rest) > len(suffix) + 1:
            return ("provider", rest[: -(len(suffix) + 1)], field, None)
    return None


def parse_timestamp(value):
    """Parse an RFC3339 timestamp to an aware UTC datetime, or None."""
    if not isinstance(value, str) or not value:
        return None
    try:
        dt = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def main():
    ap = argparse.ArgumentParser(description="NNTP gateway stats rollup exporter")
    ap.add_argument("export", nargs="?", default="-",
                    help="gateway /export JSON file (default: stdin)")
    ap.add_argument("--config", default=None,
                    help="gateway config for economics (default: "
                         "/etc/nntp-proxy/config.json when present)")
    args = ap.parse_args()

    if args.export == "-":
        export = json.load(sys.stdin)
    else:
        with open(args.export, encoding="utf-8") as f:
            export = json.load(f)
    if not isinstance(export, dict):
        print("export document is not a JSON object", file=sys.stderr)
        return 1

    cfg = {}
    config_path = args.config
    if config_path is None and os.path.exists("/etc/nntp-proxy/config.json"):
        config_path = "/etc/nntp-proxy/config.json"
    if config_path is not None:
        with open(config_path, encoding="utf-8") as f:
            cfg = json.load(f)

    # Economics + pool caps from config, whitelisted fields only.
    economics = {}
    pool_caps = {}
    for listener in cfg.get("listeners", []):
        name = listener.get("name")
        if not name:
            continue
        eco = listener.get("economics") or {}
        entry = {field: eco.get(field) for field in ECO_FIELDS}
        if entry["max_connections"] is None:
            entry["max_connections"] = listener.get("max_connections", DEFAULT_POOL_CAP)
        economics[name] = entry
        pool_caps[name] = int(entry["max_connections"] or DEFAULT_POOL_CAP)

    # The rollup describes the export snapshot, so its exported_at is
    # "now" for every window and series cutoff below.
    now = parse_timestamp(export.get("exported_at")) or datetime.now(timezone.utc)
    cutoffs = {
        "24h": (now - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "30d": (now - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "all": None,
    }
    windows = {w: {"providers": {}, "clients": {}} for w in cutoffs}
    clients = {}

    # Hourly series covering the last 14 days (336 hour buckets, the last
    # being the current partial hour). A (counter, period) exists at
    # exactly one resolution tier (compact() in counters.go folds minute
    # rows into hour rows after 48h and hour rows into day rows only
    # after 90d), so within 14 days a bucket is fed either by minute
    # rows (aggregated here into their hour) or by its hour row, never
    # both. Day rows cannot fall inside this horizon and cannot be
    # split into hours, so they do not feed the series.
    series_end_hour = now.replace(minute=0, second=0, microsecond=0)
    series_start_hour = series_end_hour - timedelta(hours=14 * 24 - 1)
    series_buckets = {}
    bucket_order = []
    for i in range(14 * 24):
        t = (series_start_hour + timedelta(hours=i)).strftime("%Y-%m-%dT%H:00:00Z")
        bucket_order.append(t)
        series_buckets[t] = {
            "total": {"attempts": 0, "hits": 0, "bytes": 0},
            "providers": {},
            "clients": {},
        }

    def series_bucket(minute, res):
        if res not in ("m", "h"):
            return None
        try:
            dt = datetime.strptime(minute, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        except (TypeError, ValueError):
            try:
                dt = datetime.fromisoformat(str(minute).replace("Z", "+00:00"))
            except ValueError:
                return None
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            dt = dt.astimezone(timezone.utc)
        key = dt.replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%dT%H:00:00Z")
        return key if key in series_buckets else None

    for row in export.get("counters") or []:
        if not isinstance(row, dict):
            continue
        counter = row.get("counter")
        if not isinstance(counter, str):
            continue
        minute = row.get("minute")
        if not isinstance(minute, str):
            continue
        res = row.get("res")
        parsed = parse_counter(counter)
        if parsed is None:
            continue
        kind, name, field, bucket = parsed
        value = int(row.get("value") or 0)
        if kind == "client":
            # Client counters carry only attempts|hits|bytes (see
            # record() in counters.go): no misses/errors split and
            # no per-client provider grain exists to export.
            c = clients.setdefault(
                name, {"username": name, "attempts": 0, "hits": 0, "bytes": 0})
            c[field] += value
            for window, cutoff in cutoffs.items():
                if cutoff is not None and minute < cutoff:
                    continue
                wc = windows[window]["clients"].setdefault(
                    name, {"attempts": 0, "hits": 0, "bytes": 0})
                wc[field] += value
            key = series_bucket(minute, res)
            if key is not None:
                sc = series_buckets[key]["clients"].setdefault(
                    name, {"attempts": 0, "hits": 0, "bytes": 0})
                sc[field] += value
            continue
        for window, cutoff in cutoffs.items():
            if cutoff is not None and minute < cutoff:
                continue
            providers = windows[window]["providers"]
            p = providers.setdefault(name, empty_provider())
            if bucket is not None:
                p["age"][bucket][field] += value
            else:
                p[field] += value
        if bucket is None and field in ("attempts", "hits", "bytes"):
            key = series_bucket(minute, res)
            if key is not None:
                entry = series_buckets[key]
                entry["total"][field] += value
                prov = entry["providers"].setdefault(
                    name, {"attempts": 0, "hits": 0, "bytes": 0})
                prov[field] += value

    status = []
    seen = set()
    for row in export.get("gateway_status") or []:
        if not isinstance(row, dict):
            continue
        provider = row.get("provider")
        if not provider:
            continue
        seen.add(provider)
        status.append({
            "name": provider, "state": row.get("state"), "breaker": row.get("breaker"),
            "pool_in_use": int(row.get("pool_in_use") or 0),
            "pool_cap": pool_caps.get(provider, DEFAULT_POOL_CAP),
        })
    for name in economics:
        if name not in seen:
            status.append({
                "name": name, "state": "down", "breaker": "unknown",
                "pool_in_use": 0, "pool_cap": pool_caps.get(name, DEFAULT_POOL_CAP),
            })
    status.sort(key=lambda s: s["name"])

    # The export carries the latest 500 events in rowid order; the
    # rollup keeps the latest 20, newest first, without rowid.
    event_rows = [e for e in export.get("events") or [] if isinstance(e, dict)]
    event_rows.sort(key=lambda e: e.get("rowid") or 0, reverse=True)
    events = []
    for e in event_rows[:20]:
        events.append({"ts": e.get("ts"), "kind": e.get("kind"),
                       "provider": e.get("provider"), "detail": e.get("detail")})

    series = {
        "bucket": "hour",
        "points": [
            {
                "t": t,
                "total": series_buckets[t]["total"],
                "providers": {
                    name: series_buckets[t]["providers"][name]
                    for name in sorted(series_buckets[t]["providers"])
                },
                "clients": {
                    name: series_buckets[t]["clients"][name]
                    for name in sorted(series_buckets[t]["clients"])
                },
            }
            for t in bucket_order
        ],
    }

    doc = {
        "exported_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "windows": windows,
        "series": series,
        "status": status,
        "economics": economics,
        "events": events,
        "clients": sorted(clients.values(), key=lambda c: c["username"]),
    }
    json.dump(doc, sys.stdout, indent=2, sort_keys=False)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
