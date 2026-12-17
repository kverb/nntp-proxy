#!/usr/bin/env bash
# Nightly consistent snapshot of the NNTP proxy stats DB (on hallouminati) to R2.
# Produces snapshots/attempts-<UTC date>.db and snapshots/latest.db in the
# dedicated bucket nntp-proxy-stats (rclone remote r2w81st).
set -euo pipefail
HOST=root@100.94.65.105
DATE=$(date -u +%F)
TMP_LOCAL=$(mktemp /tmp/nntp-snap-XXXX.db)
cleanup() {
  rm -f "$TMP_LOCAL"
  ssh -o BatchMode=yes "$HOST" 'rm -f /tmp/nntp-snap.db' >/dev/null 2>&1 || true
}
trap cleanup EXIT
ssh -o BatchMode=yes "$HOST" 'python3 -' <<'PYEOF'
import sqlite3, os
if os.path.exists('/tmp/nntp-snap.db'):
    os.remove('/tmp/nntp-snap.db')
c = sqlite3.connect('/var/lib/nntp-proxy/attempts.db')
c.execute("VACUUM INTO '/tmp/nntp-snap.db'")
c.close()
PYEOF
scp -o BatchMode=yes "$HOST":/tmp/nntp-snap.db "$TMP_LOCAL"
rclone copyto "$TMP_LOCAL" "r2w81st:nntp-proxy-stats/snapshots/attempts-$DATE.db"
rclone copyto "$TMP_LOCAL" "r2w81st:nntp-proxy-stats/snapshots/latest.db"
LOCAL_SIZE=$(stat -c %s "$TMP_LOCAL")
REMOTE_SIZE=$(rclone lsjson "r2w81st:nntp-proxy-stats/snapshots/attempts-$DATE.db" | python3 -c "import json,sys; print(json.load(sys.stdin)[0]['Size'])")
if [ "$LOCAL_SIZE" != "$REMOTE_SIZE" ]; then
  echo "SIZE MISMATCH local=$LOCAL_SIZE remote=$REMOTE_SIZE" >&2
  exit 1
fi
echo "snapshot ok: attempts-$DATE.db ($LOCAL_SIZE bytes)"
