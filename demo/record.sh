#!/usr/bin/env bash
# Usage: demo/record.sh [--only NAME[,NAME...]] [--keep] [--reuse]
# Env: AIRFLOW_TUI_BIN (default target/release/airflow-tui; never built here)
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
export AIRFLOW_TUI_DEMO_PASSWORD=${AIRFLOW_TUI_DEMO_PASSWORD:-admin}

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

names=()
if [ -n "$ONLY" ]; then
  IFS=, read -r -a names <<<"$ONLY"
else
  for f in "$TAPES"/*.tape; do
    n=$(basename "$f" .tape)
    names+=("$n")
  done
fi
for n in "${names[@]}"; do
  [ -f "$TAPES/$n.tape" ] || die "no tape $TAPES/$n.tape"
done

missing=()
for t in docker vhs ttyd ffmpeg jq curl; do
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

bin=${AIRFLOW_TUI_BIN:-target/release/airflow-tui}
[ -x "$bin" ] || die "no binary at $bin (run cargo build --release, or set AIRFLOW_TUI_BIN)"
bin=$(cd "$(dirname "$bin")" && pwd)/$(basename "$bin")

demo_up() { curl -fsu admin:admin "$URL/api/v1/health" >/dev/null 2>&1; }

cleanup() {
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

mkdir -p "$ASSETS" demo/.run/cache
work=$(mktemp -d "${TMPDIR:-/tmp}/airflow-tui-record.XXXXXX")
trap 'rm -rf "$work"; cleanup' EXIT

record_tape() {
  local name=$1 tape=$work/$1.tape
  {
    echo "Output \"$work/$name.gif\""
    echo 'Set Shell bash'
    echo 'Set Width 1440'
    echo 'Set Height 900'
    echo 'Set FontFamily "JetBrains Mono"'
    echo 'Set FontSize 16'
    echo "Set Theme $(tr -d '\n' < demo/theme.json)"
    echo 'Hide'
    echo "Type \"'$bin' --config demo/airflow-tui.yaml --cache-dir demo/.run/cache\""
    echo 'Enter'
    echo 'Show'
    echo 'Sleep 2s'
    sed "s#@OUT@#$ASSETS#g" "$TAPES/$name.tape"
  } > "$tape"

  # Every file the tape names must exist afterwards. vhs sometimes finishes
  # without writing a screenshot and reports no error, so retry.
  local expected=() f attempt ok
  while read -r f; do expected+=("$f"); done < <(
    sed -n "s#^Screenshot @OUT@/\(.*\)\$#$ASSETS/\1#p; s#^Output @OUT@/\(.*\)\$#$ASSETS/\1#p" "$TAPES/$name.tape"
  )
  for attempt in 1 2 3; do
    for f in "${expected[@]}"; do rm -f "$f"; done
    vhs "$tape" >/dev/null || true
    ok=1
    for f in "${expected[@]}"; do [ -f "$f" ] || ok=0; done
    [ "$ok" -eq 1 ] && break
    echo "record.sh: vhs wrote no output for $name (attempt $attempt of 3)" >&2
  done
  [ "$ok" -eq 1 ] || die "vhs wrote no output for $name"
  log "recorded $name"
}

for n in "${names[@]}"; do record_tape "$n"; done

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
if [ -f "$ASSETS/hero.gif" ]; then
  if [ "$(uname)" = "Darwin" ]; then size=$(stat -f%z "$ASSETS/hero.gif"); else size=$(stat -c%s "$ASSETS/hero.gif"); fi
  log "hero.gif is $size bytes"
  if [ "$size" -ge "$GIF_MAX" ]; then
    echo "  hero.gif is over 8 MiB; shorten demo/tapes/hero.tape or lower its size" >&2
    bad=1
  fi
fi
[ "$bad" -eq 0 ] || die "output check failed"
log "done: $ASSETS"
