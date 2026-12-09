#!/usr/bin/env bash
# Usage: demo/record.sh [--only NAME[,NAME...]] [--keep] [--reuse]
# Env: AIRBUD_BIN (default target/release/airbud; never built here)
#   --only   record just these tapes (names of demo/tapes/*.tape)
#   --keep   leave the demo Airflow running afterwards
#   --reuse  skip up.sh when the demo already answers (implies --keep)
# Writes README images to docs/assets/.
set -euo pipefail
cd "$(dirname "$0")/.."

URL=http://127.0.0.1:18080
ASSETS=docs/assets
TAPES=demo/tapes
GIF_MAX=$((8 * 1024 * 1024))
export AIRBUD_DEMO_PASSWORD=${AIRBUD_DEMO_PASSWORD:-admin}

die() { echo "record.sh: $*" >&2; exit 1; }
log() { echo "record.sh: $*"; }

ONLY="" KEEP=0 REUSE=0
while [ $# -gt 0 ]; do
  case "$1" in
    --only) ONLY=${2:?--only needs tape names}; shift 2 ;;
    --keep) KEEP=1; shift ;;
    --reuse) REUSE=1; KEEP=1; shift ;;
    *) die "unknown flag $1" ;;
  esac
done

# Recording order. The stills and the hero GIF come first, before clear and
# changes make write_* runs that would show up in the DAG list.
ORDER=(dag-list details log today week variables code trigger connection-edit hero clear changes)
# Tapes that start with the splash art. The others run with it off.
SPLASH_TAPES=(hero)

in_list() {
  local x=$1 y
  shift
  for y in "$@"; do
    if [ "$x" = "$y" ]; then return 0; fi
  done
  return 1
}

for f in "$TAPES"/*.tape; do
  n=$(basename "$f" .tape)
  in_list "$n" "${ORDER[@]}" || die "tape $n is not in ORDER in demo/record.sh"
done
for n in "${ORDER[@]}"; do
  [ -f "$TAPES/$n.tape" ] || die "no tape $TAPES/$n.tape"
done

names=()
if [ -n "$ONLY" ]; then
  IFS=, read -r -a wanted <<<"$ONLY"
  for n in "${wanted[@]}"; do
    in_list "$n" "${ORDER[@]}" || die "no tape $TAPES/$n.tape"
  done
  for n in "${ORDER[@]}"; do
    if in_list "$n" "${wanted[@]}"; then names+=("$n"); fi
  done
else
  names=("${ORDER[@]}")
fi

missing=()
for t in docker vhs ffmpeg jq curl; do
  command -v "$t" >/dev/null 2>&1 || missing+=("$t")
done
if [ "$(uname)" = "Darwin" ]; then
  command -v sips >/dev/null 2>&1 || missing+=("sips")
  case "$(ls ~/Library/Fonts /Library/Fonts 2>/dev/null || true)" in
    *[Jj]et[Bb]rains[Mm]ono*) ;;
    *) missing+=("font: brew install --cask font-jetbrains-mono") ;;
  esac
else
  command -v identify >/dev/null 2>&1 || missing+=("identify (imagemagick)")
  case "$(fc-list 2>/dev/null || true)" in
    *"JetBrains Mono"*) ;;
    *) missing+=("font: JetBrains Mono") ;;
  esac
fi
if [ ${#missing[@]} -gt 0 ]; then
  echo "record.sh needs tools that are not installed:" >&2
  printf '  %s\n' "${missing[@]}" >&2
  echo "On macOS: brew install vhs jq && brew install --cask font-jetbrains-mono" >&2
  exit 3
fi

bin=${AIRBUD_BIN:-target/release/airbud}
[ -x "$bin" ] || die "no binary at $bin (run cargo build --release, or set AIRBUD_BIN)"
bin=$(cd "$(dirname "$bin")" && pwd)/$(basename "$bin")

demo_up() { curl -fsu admin:admin "$URL/api/v1/health" >/dev/null 2>&1; }
api() { curl -fsS -u admin:admin "$@"; }

# The manual-only DAGs that tapes change. Their runs exist only while recording.
WRITE_DAGS=(write_clear write_clear_wide write_mark write_trigger)

delete_write_runs() {
  local dag run
  for dag in "${WRITE_DAGS[@]}"; do
    for run in $(api "$URL/api/v1/dags/$dag/dagRuns?limit=100" | jq -r '.dag_runs[].dag_run_id | @uri'); do
      api -X DELETE "$URL/api/v1/dags/$dag/dagRuns/$run" >/dev/null
    done
  done
}

# failed_run DAG_ID: starts a run of DAG_ID and waits until it has failed.
failed_run() {
  local dag=$1 run state deadline
  run=$(api -X POST -H 'Content-Type: application/json' -d '{}' \
    "$URL/api/v1/dags/$dag/dagRuns" | jq -r '.dag_run_id | @uri')
  deadline=$((SECONDS + 180))
  while :; do
    state=$(api "$URL/api/v1/dags/$dag/dagRuns/$run" | jq -r '.state')
    [ "$state" = failed ] && break
    [ "$SECONDS" -lt "$deadline" ] || die "the run of $dag did not fail within 180 s (state: $state)"
    sleep 2
  done
  log "$dag has a failed run"
}

cleanup() {
  if demo_up; then delete_write_runs || true; fi
  if [ "$KEEP" -eq 1 ]; then
    log "kept the demo Airflow running; demo/down.sh stops it"
  else
    demo/down.sh
  fi
}
trap cleanup EXIT

if [ "$REUSE" -eq 1 ] && demo_up; then
  log "reusing the running demo Airflow"
else
  demo/up.sh
fi

mkdir -p "$ASSETS"
work=$(mktemp -d "${TMPDIR:-/tmp}/airbud-record.XXXXXX")
# A fresh cache for each run. The app keeps runs it has seen, so a shared cache
# would still show the write_* runs that delete_write_runs removed.
cache=$work/cache
mkdir -p "$cache"
trap 'rm -rf "$work"; cleanup' EXIT
grep -q '^show_splash: never$' demo/record.yaml || die "demo/record.yaml must set show_splash: never"
sed 's/^show_splash: never$/show_splash: always/' demo/record.yaml > "$work/record-splash.yaml"

VHS_LIMIT=${VHS_LIMIT:-300}

# run_vhs TAPE: runs vhs, and stops it and its children after VHS_LIMIT seconds.
run_vhs() {
  local pid waited=0
  vhs "$1" >/dev/null &
  pid=$!
  while kill -0 "$pid" 2>/dev/null; do
    if [ "$waited" -ge "$VHS_LIMIT" ]; then
      pkill -P "$pid" 2>/dev/null || true
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      return 1
    fi
    sleep 1
    waited=$((waited + 1))
  done
  wait "$pid" 2>/dev/null || true
}

record_tape() {
  local name=$1 tape=$work/$1.tape config=demo/record.yaml
  if in_list "$name" "${SPLASH_TAPES[@]}"; then config=$work/record-splash.yaml; fi
  {
    echo "Output \"$work/$name.gif\""
    echo 'Set Shell bash'
    echo 'Set Width 1440'
    echo 'Set Height 900'
    echo 'Set FontFamily "JetBrains Mono"'
    echo 'Set FontSize 16'
    echo "Set Theme $(tr -d '\n' < demo/theme.json)"
    echo 'Hide'
    echo "Type \"'$bin' --config '$config' --cache-dir '$cache'\""
    echo 'Enter'
    echo 'Show'
    echo 'Sleep 2s'
    sed "s#@OUT@#$ASSETS#g" "$TAPES/$name.tape"
  } > "$tape"

  # Every file the tape names must exist afterwards. vhs sometimes finishes
  # without writing a screenshot and reports no error, and sometimes never
  # finishes, so stop it after VHS_LIMIT seconds and retry.
  local expected=() f attempt ok
  while read -r f; do expected+=("$f"); done < <(
    sed -n "s#^Screenshot @OUT@/\(.*\)\$#$ASSETS/\1#p; s#^Output @OUT@/\(.*\)\$#$ASSETS/\1#p" "$TAPES/$name.tape"
  )
  for attempt in 1 2 3; do
    for f in "${expected[@]}"; do rm -f "$f"; done
    run_vhs "$tape" || echo "record.sh: vhs ran over $VHS_LIMIT s on $name and was stopped" >&2
    ok=1
    for f in "${expected[@]}"; do [ -f "$f" ] || ok=0; done
    [ "$ok" -eq 1 ] && break
    echo "record.sh: vhs wrote no output for $name (attempt $attempt of 3)" >&2
  done
  [ "$ok" -eq 1 ] || die "vhs wrote no output for $name"
  log "recorded $name"
}

delete_write_runs
for n in "${names[@]}"; do
  case $n in
    clear) failed_run write_clear_wide ;;
    changes) failed_run write_clear; failed_run write_mark ;;
  esac
  record_tape "$n"
done

log "checking outputs"
bad=0
for f in "$ASSETS"/*.png; do
  [ -f "$f" ] || continue
  if [ "$(uname)" = "Darwin" ]; then
    w=$(sips -g pixelWidth "$f" | awk '/pixelWidth/ {print $2}')
    h=$(sips -g pixelHeight "$f" | awk '/pixelHeight/ {print $2}')
  else
    read -r w h < <(identify -format '%w %h' "$f")
  fi
  if [ "$w" != 1440 ] || [ "$h" != 900 ]; then
    echo "  $f is ${w}x${h}, expected 1440x900" >&2
    bad=1
  fi
done
for f in "$ASSETS"/*.gif; do
  [ -f "$f" ] || continue
  if [ "$(uname)" = "Darwin" ]; then size=$(stat -f%z "$f"); else size=$(stat -c%s "$f"); fi
  log "$(basename "$f") is $size bytes"
  if [ "$size" -ge "$GIF_MAX" ]; then
    echo "  $f is over 8 MiB; shorten demo/tapes/$(basename "$f" .gif).tape" >&2
    bad=1
  fi
done
[ "$bad" -eq 0 ] || die "output check failed"
log "done: $ASSETS"
