#!/usr/bin/env bash
# One-command comparison replay for the instrument archive task:
#   two archive classes (1 MiB original + <4 MiB compressed deltas;
#   1 MiB original + a single 192 MiB INSERT followed by edits),
#   the exact off-by-one last-edit corruption topology, restart
#   consistency, and the per-incarnation 160 MiB service RSS gate.
#
# Dependency install is intentionally outside this script's measured budget:
#   npm install        # once (TypeScript devDependency; the service itself
#                      # has zero runtime dependencies)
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

echo "[replay] running instrument comparison replay (budget 80s, RSS <= 160 MiB)"
exec node dist/replay.js "$@"
