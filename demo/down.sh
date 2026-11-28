#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
docker compose -p airflow-tui-demo -f docker-compose.yml down -v
rm -rf .run
echo "Demo Airflow stopped and its state removed."
