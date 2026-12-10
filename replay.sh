#!/usr/bin/env bash
# Convenience entry point for the required one-command comparison replay.
# Equivalent to: ./scripts/replay.sh  (npm run build && node dist/replay.js)
set -euo pipefail
exec "$(dirname "${BASH_SOURCE[0]}")/scripts/replay.sh" "$@"
