# Demo environment

These scripts run airbud against a throwaway Airflow with fake data, drive it with scripted keystrokes, and capture the screen. They have two jobs:

- Regenerate the README images in `docs/assets/` (`record.sh`)
- Check UI changes by looking at them, before and after, alongside the tests

Nothing here touches a real Airflow, MWAA or AWS. It all runs in the `airbud-demo` compose project on `127.0.0.1:18080` (login `admin` / `admin`). All runtime state lives in `demo/.run/`, and `down.sh` deletes it.

## Requirements

- Docker (Docker Desktop, OrbStack or colima)
- `brew install vhs` (this also installs ttyd and ffmpeg)
- `brew install --cask font-jetbrains-mono`
- `jq` and `curl`

On Linux the same tools work. `record.sh` and `shot.sh` check for them and print what is missing.

## Regenerating README images

```bash
cargo build --release      # record.sh never builds; it runs target/release/airbud
demo/record.sh             # starts the demo, records every tape, checks the output, stops the demo
```

| Flag / env | Effect |
|---|---|
| `--only NAME[,NAME]` | Record just these tapes (`hero dag-list details log today week variables`) |
| `--keep` | Leave the demo running afterwards |
| `--reuse` | Skip `up.sh` when the demo already answers (implies `--keep`) |
| `AIRBUD_BIN=path` | Record a different binary |

Without `--keep`, `record.sh` runs `down.sh` at the end. That deletes the seeded history, and seeding again takes about two minutes. Use `--reuse` while you iterate.

`record.sh` checks that every PNG is 1440x900 and that `hero.gif` is under 8 MiB. If the GIF is too big, shorten `tapes/hero.tape`. A full run takes several minutes.

Each file in `tapes/` holds only the keystrokes. Tabs are `1` to `4`, and `Tab` switches Today and Daily. `record.sh` adds the size, font, theme and the line that starts the app (against `airbud.yaml`), and replaces `@OUT@` with `docs/assets`. The look lives in `theme.json`.

vhs sometimes finishes without writing an image and reports no error. `record.sh` tries each tape up to three times.

## Poking around by hand

```bash
demo/up.sh
AIRBUD_DEMO_PASSWORD=admin demo/run.sh     # extra arguments go to airbud
demo/down.sh
```

`up.sh` starts Airflow, waits until it is healthy, unpauses the DAGs and seeds the history. `run.sh` builds the working tree with the debug profile and runs it with `--debug` against `airbud.yaml`. Its cache and debug log live in `demo/.run/` (log: `demo/.run/debug.log`), so your real config and cache are untouched.

## For agents

Look at the real binary. Three tools:

- **`examples/screen`** prints the screen as text. It runs the app in a pseudo-terminal, sends keys, waits for some text and prints what is on screen:

  ```bash
  cargo build && cargo run --features e2e --example screen -- --size 100x20 --keys "i ?" --wait "Keys" -- --config demo/e2e.yaml
  ```

  Keys are space-separated names (`down`, `Enter`) or single characters. They are sent all at once, so a key can arrive before a screen has loaded. Raise `--settle-ms` for screens that load data.
- **`tests/e2e_*.rs`** keep assertions. They use `airbud::dev::pty::Tui` (`send`, `wait_for`, `wait_gone`, `screen`, `fg_at`, `wait_exit`). Tests that need the demo are `#[ignore]`; run them with `cargo test --features e2e -- --ignored`.
- **`demo/shot.sh NAME [--config FILE] [VHS command...]`** takes a screenshot to `demo/.run/shots/NAME.png`. Each VHS command is one quoted argument:

  ```bash
  AIRBUD_DEMO_PASSWORD=admin demo/shot.sh help --config demo/e2e.yaml 'Type "?"' 'Sleep 500ms'
  ```

  Open the PNG with an image viewer. Without `AIRBUD_BIN` it runs `cargo build --release` first. It tries up to three times because of the vhs problem above.

`demo/e2e.yaml` points at two dead ports, so it needs no demo and shows the startup screen with failed instances. `demo/airbud.yaml` is the config for the running demo.

## Before/after checks

Use this for any change to what is drawn, once the tests pass. Build the old binary first and keep a copy:

```bash
cargo build --release
cp target/release/airbud /tmp/airbud-before
# ... make the change ...
cargo build --release
demo/up.sh
export AIRBUD_DEMO_PASSWORD=admin
AIRBUD_BIN=/tmp/airbud-before demo/shot.sh before 'Down' 'Enter' 'Sleep 3s'
demo/shot.sh after 'Down' 'Enter' 'Sleep 3s'
```

Compare `demo/.run/shots/before.png` and `after.png` for the intended change and for anything else that moved.

## Seeded data

The demo runs on Airflow 2.10.1 with 14 days of history written straight into Postgres, plus the log files for each task. The scheduler also runs the live DAGs, so the "now" part of the Today tab has real activity.

| DAG | What it shows |
|---|---|
| `prices_every_2m`, `prices_every_5m` | Runs every few minutes. The 5-minute DAG fails now and then |
| `weather_hourly`, `weather_projected`, `weather_6h` | Hourly and six-hourly DAGs. `weather_hourly` has no runs for 10:00, 11:00 and 12:00 on the seed day minus 3 days (`21 ○3` on the Daily tab) |
| `reports_ingest` | Fails with a traceback through the local helper `lib/db_helpers.py`, so the log shows underlined paths |
| `reports_transform`, `reports_publish`, `backup_nightly` | Daily DAGs clustered at 06:00 and 06:15. `backup_nightly` has two late runs |
| `mapped_fanout` | Mapped tasks (`1✗/12`). Always fails |
| `retry_demo` | Runs every 20 minutes. `fetch` fails twice and passes on its third try. `publish` fails both of its tries, so every run fails with a clear error |
| `sensor_wait` | A sensor that defers |
| `manual_with_params` | Manual only, with declared params |
| `cleanup_daily`, `digest_weekly`, `billing_monthly` | A `timedelta` schedule, a weekly and a monthly DAG |
| `pacific_prices` | Daily at 13:30 in `America/Los_Angeles`, set through `start_date`. Airflow reports its zone as UTC, so the DAG view shows `UTC (runs as America/Los_Angeles)` |
| `paused_legacy` | Paused. It stays paused after `up.sh` |
| `write_pause` | Manual only, one task. For testing pause and unpause |
| `write_clear` | Manual only. `extract`, then `load` (always fails), then `publish`. For testing clears |
| `write_clear_wide` | Manual only. Eight tasks: `load_customers` and `report` always fail, and the other six succeed. `notify` is mapped over three channels. For testing the four clear choices and their warnings |
| `write_trigger` | Manual only, with a typed param, a plain param, and a task that reads one undeclared `conf` key. For testing trigger |
| `broken_dag` | Not a DAG. It fails to import, which gives the `broken_dag.py` row at the top of "failing now" |

Tags are a mix of cases (`prices` and `Prices`, `reports` and `REPORTS`) and Jira-like ids (`DEMO-101`). `airbud.yaml` hides the Jira-like ones with `hide_tags_matching`.

Variables: `reports_sites`, `season_end`, `alert_channel`, and `demo_api_key`, which the app hides until you press `r`. Connections: `warehouse` (Postgres, has a password), `notify_http` and `aws_default`.

`seed/seed.sh` seeds again, and replaces only its own rows. `record-fixtures.sh` records API responses into `tests/fixtures/v1/` for the client tests.

## Gotchas

- Run times are relative to the day you seed. The Daily tab's last column is today, so the `weather_hourly` gap moves left each day. Seed again after a few days.
- Which DAG sits in which list group depends on the live runs. `broken_dag.py` is the first row under "failing now", so tapes press `Down` twice to reach `reports_ingest` (after `broken_dag.py` and `mapped_fanout`). If a tape lands on the wrong DAG, check the order on screen.
- The first keys after the app starts can arrive before the DAG list is drawn. The tapes wait two seconds first.
- The Airflow image runs as uid 50000. `up.sh` makes `demo/.run/logs` world-writable so it can write logs there.
- `AIRBUD_DEMO_PASSWORD=admin` must be set for every script that starts the app. `record.sh` sets it for you.
