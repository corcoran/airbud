#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

URL=http://127.0.0.1:18080
API="$URL/api/v1"
OUT=tests/fixtures/v1
AUTH=(-u admin:admin)

get() { curl -fsS "${AUTH[@]}" "$@"; }
enc() { jq -rn --arg v "$1" '$v|@uri'; }
save_json() { jq -S . >"$OUT/$1"; echo "  wrote $1"; }

if ! get "$API/health" >/dev/null 2>&1; then
  echo "ERROR: demo Airflow is not reachable at $URL. Run demo/up.sh first." >&2
  exit 1
fi
mkdir -p "$OUT"

echo "Waiting up to 10 minutes for the objects to record..."
deadline=$((SECONDS + 600))
while :; do
  failed=$(get "$API/dags/reports_ingest/dagRuns/~/taskInstances?state=failed&limit=1" 2>/dev/null |
    jq '[.task_instances[] | select(.task_id=="load_rows")] | length' 2>/dev/null || echo 0)
  mapped=$(get "$API/dags/mapped_fanout/dagRuns?limit=100" 2>/dev/null |
    jq '[.dag_runs[] | select(.state=="success" or .state=="failed")] | length' 2>/dev/null || echo 0)
  prices=$(get "$API/dags/prices_every_5m/dagRuns?limit=100" 2>/dev/null | jq '.total_entries' 2>/dev/null || echo 0)
  echo "  failed load_rows: $failed, finished mapped_fanout runs: $mapped, prices_every_5m runs: $prices/3"
  if ((failed >= 1 && mapped >= 1 && prices >= 3)); then break; fi
  if ((SECONDS >= deadline)); then
    echo "ERROR: gave up after 10 minutes waiting for the demo data." >&2
    exit 1
  fi
  sleep 10
done

echo "Recording fixtures into $OUT..."

get "$API/dags?limit=100" | save_json dags.json
get "$API/dags/manual_with_params/details" | save_json dag_details_manual_with_params.json
get "$API/dags/reports_ingest/details" >"$OUT/.details.tmp"
save_json dag_details_reports_ingest.json <"$OUT/.details.tmp"
file_token=$(jq -r '.file_token' "$OUT/.details.tmp")
rm "$OUT/.details.tmp"
get "$API/dags/mapped_fanout/tasks" | save_json tasks_mapped_fanout.json
get "$API/dags/prices_every_5m/dagRuns?order_by=-execution_date&limit=100" | save_json dag_runs_prices_every_5m.json

dag_ids=$(get "$API/dags?limit=100" | jq -c '[.dags[].dag_id]')
get -X POST -H 'Content-Type: application/json' \
  -d "$(jq -cn --argjson ids "$dag_ids" '{dag_ids:$ids, page_limit:100, order_by:"-start_date"}')" \
  "$API/dags/~/dagRuns/list" >"$OUT/.runs.tmp"
save_json dag_runs_batch.json <"$OUT/.runs.tmp"

batch_dags=$(jq -c '[.dag_runs[].dag_id] | unique | .[0:5]' "$OUT/.runs.tmp")
batch_runs=$(jq -c --argjson d "$batch_dags" '[.dag_runs[] | select(.dag_id as $x | $d | index($x)) | .dag_run_id] | unique' "$OUT/.runs.tmp")
rm "$OUT/.runs.tmp"
get -X POST -H 'Content-Type: application/json' \
  -d "$(jq -cn --argjson d "$batch_dags" --argjson r "$batch_runs" '{dag_ids:$d, dag_run_ids:$r, page_limit:100}')" \
  "$API/dags/~/dagRuns/~/taskInstances/list" | save_json task_instances_batch.json

failed_run=$(get "$API/dags/reports_ingest/dagRuns/~/taskInstances?state=failed&limit=100" |
  jq -r '[.task_instances[] | select(.task_id=="load_rows")] | sort_by(.start_date) | last | .dag_run_id')
fr=$(enc "$failed_run")
TI="$API/dags/reports_ingest/dagRuns/$fr/taskInstances/load_rows"
get "$TI" | save_json task_instance_failed.json
get "$TI/tries" | save_json tries.json
try_number=$(jq -r '.try_number' "$OUT/task_instance_failed.json")
try_number=$((try_number > 0 ? try_number : 1))
get -H 'Accept: application/json' "$TI/logs/$try_number" | save_json log_failed.json
get -H 'Accept: text/plain' "$TI/logs/$try_number" >"$OUT/log_failed.txt"
echo "  wrote log_failed.txt"

mapped_run=$(get "$API/dags/mapped_fanout/dagRuns?order_by=-execution_date&limit=100" |
  jq -r '[.dag_runs[] | select(.state=="success" or .state=="failed")][0].dag_run_id')
mr=$(enc "$mapped_run")
get "$API/dags/mapped_fanout/dagRuns/$mr/taskInstances/process/listMapped" | save_json list_mapped.json
get "$API/dags/mapped_fanout/dagRuns/$mr/taskInstances/process/xcomEntries?map_index=0" | save_json xcom_entries.json

get -H 'Accept: text/plain' "$API/dagSources/$file_token" >"$OUT/dag_source_reports_ingest.txt"
echo "  wrote dag_source_reports_ingest.txt"

get "$API/importErrors" | save_json import_errors.json
get "$API/variables?limit=100" | save_json variables.json
get "$API/connections?limit=100" >"$OUT/.conns.tmp"
save_json connections.json <"$OUT/.conns.tmp"
conn_id=$(jq -r '.connections[0].connection_id // empty' "$OUT/.conns.tmp")
rm "$OUT/.conns.tmp"
if [[ -n "$conn_id" ]]; then
  get "$API/connections/$(enc "$conn_id")" | save_json connection.json
else
  echo "  WARNING: connection.json was NOT written because the demo has no connections yet. Re-run this script after the demo seed (Task 19) adds one." >&2
fi
get "$API/eventLogs?limit=100" | save_json event_logs.json
get "$API/version" | save_json version.json
get "$API/health" | save_json health.json
echo "Done."
