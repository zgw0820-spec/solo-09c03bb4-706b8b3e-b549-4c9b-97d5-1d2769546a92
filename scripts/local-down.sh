#!/usr/bin/env bash
# Stop the stack started by local-up.sh.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA="$ROOT/scripts/local-data"
PIDS="$DATA/pids"
for name in gateway-b gateway-a mq new-db old-db stress-once; do
  if [ -f "$PIDS/$name.pid" ]; then
    pid="$(cat "$PIDS/$name.pid")"
    if kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      echo "stopped $name ($pid)"
    fi
    rm -f "$PIDS/$name.pid"
  fi
done
sleep 1
# Hard kill any survivors from our process group listeners on the ports.
for port in 8081 8082 9101 9102 9200; do
  pids="$(ss -ltnp 2>/dev/null | grep ":$port " | grep -oP 'pid=\K[0-9]+' | sort -u || true)"
  for pid in $pids; do kill -KILL "$pid" 2>/dev/null || true; done
done
echo "local stack stopped"
