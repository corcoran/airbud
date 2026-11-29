#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose -p airflow-tui-demo -f docker-compose.yml exec -T scheduler python /opt/airflow/seed/seed_history.py
