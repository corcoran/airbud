#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

URL=http://127.0.0.1:18080
COMPOSE=(docker compose -p airbud-demo -f docker-compose.yml)

mkdir -p .run/logs seed
# The Airflow image runs as uid 50000; make the log mount writable for it.
chmod 777 .run/logs

echo "Starting demo Airflow (compose project airbud-demo)..."
"${COMPOSE[@]}" up -d

echo "Waiting up to 180 s for a healthy scheduler..."
deadline=$((SECONDS + 180))
until health=$(curl -fsu admin:admin "$URL/api/v1/health" 2>/dev/null) &&
  [[ "$(jq -r '.scheduler.status' <<<"$health")" == "healthy" ]]; do
  if ((SECONDS >= deadline)); then
    echo "ERROR: scheduler not healthy after 180 s. Check: docker compose -p airbud-demo logs" >&2
    exit 1
  fi
  sleep 3
done
echo "Scheduler is healthy."

# Prints the files in dags/ that Airflow has not reported yet. A file shows up
# as the fileloc of its DAGs, or as an import error when it fails to load.
unparsed() {
  local seen
  seen=$({
    curl -fsu admin:admin "$URL/api/v1/dags?limit=100" |
      jq -r '.dags[].fileloc | split("/") | last'
    curl -fsu admin:admin "$URL/api/v1/importErrors?limit=100" |
      jq -r '.import_errors[].filename | split("/") | last'
  } | sort -u)
  comm -23 <(cd dags && printf '%s\n' *.py | sort) <(printf '%s\n' "$seen")
}

echo "Waiting for the DAG files to be parsed..."
deadline=$((SECONDS + 120))
until missing=$(unparsed) && [[ -z "$missing" ]]; do
  if ((SECONDS >= deadline)); then
    echo "ERROR: Airflow has not parsed these DAG files after 120 s: ${missing//$'\n'/ }" >&2
    exit 1
  fi
  sleep 3
done

echo "Unpausing DAGs (paused_legacy stays paused)..."
for id in $(curl -fsu admin:admin "$URL/api/v1/dags?limit=100" | jq -r '.dags[].dag_id'); do
  [[ "$id" == "paused_legacy" ]] && continue
  curl -fsu admin:admin -X PATCH -H 'Content-Type: application/json' \
    -d '{"is_paused": false}' "$URL/api/v1/dags/$id?update_mask=is_paused" >/dev/null
  echo "  unpaused $id"
done
if [[ "$(curl -s -o /dev/null -w '%{http_code}' -u admin:admin "$URL/api/v1/variables/reports_sites")" != 200 ]]; then
  echo "Seeding 14 days of history (about two minutes)..."
  ./seed/seed.sh
else
  echo "History already seeded. Run demo/seed/seed.sh to seed again."
fi
echo "Demo Airflow ready at $URL (admin/admin)."
