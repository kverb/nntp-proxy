#!/usr/bin/env bash
# Publish the NNTP gateway stats rollup to R2 as rollup/latest.json in
# the dedicated bucket nntp-proxy-stats (rclone remote r2w81st).
# Runs on this host (nookie): fetch the gateway's HTTPS /export with the
# bearer token from ~/.config/nntp-export-token, run export-rollup.py
# locally on that document, validate the JSON, then upload.
# NNTP_EXPORT_URL / NNTP_EXPORT_TOKEN_FILE may override the export URL
# or token file. The token is passed to curl over stdin and never
# printed; any failure before the upload leaves R2 untouched.
set -euo pipefail
EXPORT_URL="${NNTP_EXPORT_URL:-https://nntp.hallouminati.net:9118/export}"
TOKEN_FILE="${NNTP_EXPORT_TOKEN_FILE:-$HOME/.config/nntp-export-token}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EXPORTER="$SCRIPT_DIR/export-rollup.py"
DEST="r2w81st:nntp-proxy-stats/rollup/latest.json"
TMP_EXPORT=$(mktemp /tmp/nntp-export-XXXX.json)
TMP_LOCAL=$(mktemp /tmp/nntp-rollup-XXXX.json)
cleanup() { rm -f "$TMP_EXPORT" "$TMP_LOCAL"; }
trap cleanup EXIT

fail() { echo "publish-rollup: $*" >&2; exit 1; }

[ -f "$EXPORTER" ] || fail "exporter not found: $EXPORTER"
[ -f "$TOKEN_FILE" ] || fail "export token file not found: $TOKEN_FILE"

TOKEN="$(cat "$TOKEN_FILE")" || fail "cannot read export token file: $TOKEN_FILE"
[ -n "$TOKEN" ] || fail "export token file is empty: $TOKEN_FILE"

if ! printf 'header = "Authorization: Bearer %s"\n' "$TOKEN" \
  | curl -fsS --max-time 60 -K - "$EXPORT_URL" -o "$TMP_EXPORT"; then
  unset TOKEN
  fail "export fetch failed: $EXPORT_URL"
fi
unset TOKEN

if ! python3 "$EXPORTER" "$TMP_EXPORT" > "$TMP_LOCAL"; then
  fail "exporter failed on $EXPORT_URL document"
fi

if ! python3 - "$TMP_LOCAL" <<'PYEOF'
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as f:
        doc = json.load(f)
except Exception as e:
    print("invalid JSON: %s" % e, file=sys.stderr); sys.exit(1)
if not doc.get("exported_at"):
    print("missing exported_at", file=sys.stderr); sys.exit(1)
providers = ((doc.get("windows") or {}).get("all") or {}).get("providers") or {}
if not providers:
    print("windows.all.providers is empty", file=sys.stderr); sys.exit(1)
PYEOF
then
  fail "rollup validation failed"
fi

rclone copyto "$TMP_LOCAL" "$DEST" || fail "rclone copyto $DEST failed"
echo "OK rollup/latest.json ($(stat -c %s "$TMP_LOCAL") bytes)"
