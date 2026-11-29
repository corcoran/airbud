#!/usr/bin/env bash
# Usage: demo/shot.sh NAME [--config FILE] [VHS commands...]
# Each VHS command is one argument, written to the tape as is:
#   demo/shot.sh help --config demo/e2e.yaml 'Type "?"' 'Sleep 500ms'
# Writes demo/.run/shots/NAME.png (retries up to 3 times: vhs sometimes drops it). Binary: $AIRFLOW_TUI_BIN (default target/release/airflow-tui).
set -euo pipefail
cd "$(dirname "$0")/.."

if [ $# -lt 1 ]; then
  echo "usage: demo/shot.sh NAME [--config FILE] [VHS command...]" >&2
  exit 2
fi
name=$1
shift
config=demo/airflow-tui.yaml
if [ "${1:-}" = "--config" ]; then
  config=${2:?--config needs a file}
  shift 2
fi

missing=()
# The vhs formula pulls in ttyd and ffmpeg, so they are listed only when vhs is already there.
if ! command -v vhs >/dev/null 2>&1; then
  missing+=("brew install vhs")
else
  command -v ttyd >/dev/null 2>&1 || missing+=("brew install ttyd")
  command -v ffmpeg >/dev/null 2>&1 || missing+=("brew install ffmpeg")
fi

has_font=0
if [ "$(uname)" = "Darwin" ]; then
  fonts=$(ls ~/Library/Fonts /Library/Fonts 2>/dev/null || true)
  case "$fonts" in *[Jj]et[Bb]rains[Mm]ono*) has_font=1 ;; esac
  font_cmd="brew install --cask font-jetbrains-mono"
else
  fonts=$(fc-list 2>/dev/null || true)
  case "$fonts" in *"JetBrains Mono"*) has_font=1 ;; esac
  font_cmd="install the JetBrains Mono font with your package manager"
fi
[ "$has_font" = 1 ] || missing+=("$font_cmd")

if [ ${#missing[@]} -gt 0 ]; then
  echo "demo/shot.sh needs tools that are not installed. Run:" >&2
  printf '  %s\n' "${missing[@]}" >&2
  exit 3
fi

bin=${AIRFLOW_TUI_BIN:-target/release/airflow-tui}
if [ -z "${AIRFLOW_TUI_BIN:-}" ]; then
  cargo build --release
fi
if [ ! -x "$bin" ]; then
  echo "binary is not executable: $bin" >&2
  exit 1
fi
bin=$(cd "$(dirname "$bin")" && pwd)/$(basename "$bin")

mkdir -p demo/.run/shots demo/.run/cache
tapedir=$(mktemp -d "${TMPDIR:-/tmp}/airflow-tui-shot.XXXXXX")
tape=$tapedir/shot.tape
trap 'rm -rf "$tapedir"' EXIT
{
  echo "Output \"$tapedir/out.gif\""
  echo 'Set Shell bash'
  echo 'Set Width 1440'
  echo 'Set Height 900'
  echo 'Set FontFamily "JetBrains Mono"'
  echo 'Set FontSize 16'
  echo "Set Theme $(tr -d '\n' < demo/theme.json)"
  echo 'Hide'
  echo "Type \"'$bin' --config '$config' --cache-dir demo/.run/cache\""
  echo 'Enter'
  echo 'Show'
  echo 'Sleep 2s'
  for cmd in "$@"; do echo "$cmd"; done
  echo "Screenshot demo/.run/shots/$name.png"
} > "$tape"

# vhs sometimes finishes without writing the screenshot, with no error. Without
# an Output line it dropped about half of the runs; with one it still drops the
# odd run under load. Retry rather than fail.
rm -f "demo/.run/shots/$name.png"
for attempt in 1 2 3; do
  vhs "$tape" || true
  [ -f "demo/.run/shots/$name.png" ] && break
  echo "vhs wrote no screenshot (attempt $attempt of 3)" >&2
done
test -f "demo/.run/shots/$name.png" || { echo "vhs wrote no screenshot" >&2; exit 1; }
echo "wrote demo/.run/shots/$name.png"
