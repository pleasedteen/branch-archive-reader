#!/usr/bin/env bash
# One-command full-vs-corrupt comparison replay.
# Dependency install is intentionally outside this script's measured budget:
#   npm install        # once (TypeScript devDependency; the service itself has
#                      # zero runtime dependencies)
#   ./scripts/replay.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ ! -d node_modules/typescript ]; then
  echo "[replay] installing dev toolchain (one-time, not counted in the 80s replay budget)"
  npm install --no-audit --no-fund
fi

echo "[replay] compiling TypeScript -> dist/"
npm run build

echo "[replay] running comparison replay (budget 80s)"
exec node dist/replay.js "$@"
