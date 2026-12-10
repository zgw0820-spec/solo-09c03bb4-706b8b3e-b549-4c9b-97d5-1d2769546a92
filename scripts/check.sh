#!/usr/bin/env bash
set -euo pipefail
BASE="${1:-http://127.0.0.1:8081}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
exec node "$ROOT/scripts/check.js" "$BASE"
