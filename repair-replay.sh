#!/usr/bin/env bash
# Convenience entry point for the required good/bad chunk-repair comparison.
# Equivalent to: ./scripts/repair-replay.sh
set -euo pipefail
exec "$(dirname "${BASH_SOURCE[0]}")/scripts/repair-replay.sh" "$@"
