#!/usr/bin/env bash
# Run the full six-role stack directly with Node (no Docker needed) for local
# validation. Data lives under scripts/local-data (git-ignored).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA="$ROOT/scripts/local-data"
LOG="$DATA/logs"
mkdir -p "$DATA/old" "$DATA/new" "$DATA/mq" "$DATA/reports" "$LOG"

PIDS="$DATA/pids"
mkdir -p "$PIDS"

start() {
  local name="$1"; shift
  if [ -f "$PIDS/$name.pid" ] && kill -0 "$(cat "$PIDS/$name.pid")" 2>/dev/null; then
    echo "[$name] already running pid $(cat "$PIDS/$name.pid")"; return
  fi
  echo "[$name] starting: $*"
  nohup env "$@" node "$ROOT/services/$name/server.js" >"$LOG/$name.log" 2>&1 &
  echo $! >"$PIDS/$name.pid"
}

# Service entry paths differ for gateway/stress naming.
start_svc() {
  local name="$1" script="$2"; shift 2
  if [ -f "$PIDS/$name.pid" ] && kill -0 "$(cat "$PIDS/$name.pid")" 2>/dev/null; then
    echo "[$name] already running pid $(cat "$PIDS/$name.pid")"; return
  fi
  echo "[$name] starting $script"
  nohup env "$@" node "$ROOT/$script" >"$LOG/$name.log" 2>&1 &
  echo $! >"$PIDS/$name.pid"
}

COMMON_OLD="OLDDB_URL=http://127.0.0.1:9101 NEWDB_URL=http://127.0.0.1:9102 MQ_URL=http://127.0.0.1:9200"

start_svc old-db services/olddb/server.js \
  PORT=9101 HOST=127.0.0.1 DATA_DIR="$DATA/old" MQ_URL=http://127.0.0.1:9200 \
  SERVICE_ROLE=old-db SERVICE_NAME=gsb-old-db
start_svc new-db services/newdb/server.js \
  PORT=9102 HOST=127.0.0.1 DATA_DIR="$DATA/new" SHARD_COUNT=4 \
  OLDDB_URL=http://127.0.0.1:9101 MQ_URL=http://127.0.0.1:9200 \
  SERVICE_ROLE=new-db SERVICE_NAME=gsb-new-db
start_svc mq services/mq/server.js \
  PORT=9200 HOST=127.0.0.1 DATA_DIR="$DATA/mq" \
  OLDDB_URL=http://127.0.0.1:9101 \
  SERVICE_ROLE=mq SERVICE_NAME=gsb-mq
start_svc gateway-a services/gateway/server.js \
  GATEWAY_ID=a PORT=8081 HOST=127.0.0.1 PEER_URL=http://127.0.0.1:8082 SELF_URL=http://127.0.0.1:8081 WEB_DIR="$ROOT/web" \
  OLDDB_URL=http://127.0.0.1:9101 NEWDB_URL=http://127.0.0.1:9102 MQ_URL=http://127.0.0.1:9200 \
  REPORT_FILE="$DATA/reports/stress-report.json" \
  SERVICE_ROLE=gateway-a SERVICE_NAME=gsb-gateway-a
start_svc gateway-b services/gateway/server.js \
  GATEWAY_ID=b PORT=8082 HOST=127.0.0.1 PEER_URL=http://127.0.0.1:8081 SELF_URL=http://127.0.0.1:8082 WEB_DIR="$ROOT/web" \
  OLDDB_URL=http://127.0.0.1:9101 NEWDB_URL=http://127.0.0.1:9102 MQ_URL=http://127.0.0.1:9200 \
  REPORT_FILE="$DATA/reports/stress-report.json" \
  SERVICE_ROLE=gateway-b SERVICE_NAME=gsb-gateway-b

echo
echo "Waiting for health..."
for i in $(seq 1 60); do
  ok=1
  for port in 9101 9102 9200 8081 8082; do
    curl -sf -m 2 "http://127.0.0.1:$port/health" >/dev/null || ok=0
  done
  if [ "$ok" = 1 ]; then echo "All services healthy."; break; fi
  sleep 1
done

echo
echo "Gateway A: http://127.0.0.1:8081   Gateway B: http://127.0.0.1:8082"
echo "Logs: $LOG   Stop: bash scripts/local-down.sh"
