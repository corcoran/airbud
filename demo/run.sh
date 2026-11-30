#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p demo/.run
AIRBUD_DEMO_PASSWORD=admin exec cargo run -- --config demo/airbud.yaml --cache-dir demo/.run/cache --debug --debug-log demo/.run/debug.log "$@"
