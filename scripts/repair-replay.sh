#!/usr/bin/env bash
# One-command GOOD vs BAD chunk-repair comparison replay for LABARC/2.
# Dependency install is outside the measured 80s budget (same convention as
# scripts/replay.sh):
#   npm install        # once (TypeScript devDependency; runtime deps: none)
#   ./scripts/repair-replay.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ ! -d node_modules/typescript ]; then
  echo "[repair-replay] installing dev toolchain (one-time, not counted in the 80s budget)"
  npm install --no-audit --no-fund
fi

echo "[repair-replay] compiling TypeScript -> dist/"
npm run build

echo "[repair-replay] running good/bad chunk-repair comparison (budget 80s)"
exec node dist/repair-replay.js "$@"
