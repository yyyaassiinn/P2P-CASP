#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
if [[ "${1:-}" == "--netem" ]]; then
  shift
  exec python3 linux_netem.py "$@"
fi
exec python3 run_experiments.py --scenario all --runs 5 "$@"
