# Demo environment

These scripts run airbud against a throwaway Airflow with fake data, drive it with scripted keystrokes, and capture the screen. They have two jobs:

- Regenerate the README images in `docs/assets/` (`record.sh`)
- Check UI changes by looking at them, before and after, alongside the tests

Nothing here touches a real Airflow, MWAA or AWS. It all runs in the `airbud-demo` compose project on `127.0.0.1:18080` (login `admin` / `admin`). All runtime state lives in `demo/.run/`, and `down.sh` deletes it.

## Requirements

- Docker (Docker Desktop, OrbStack or colima)
- `brew install vhs` (this also installs ffmpeg)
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
| `--only NAME[,NAME]` | Record just these tapes: `dag-list details log today week variables code trigger connection-edit hero clear changes` |
| `--keep` | Leave the demo running afterwards |
| `--reuse` | Skip `up.sh` when the demo already answers (implies `--keep`) |
| `AIRBUD_BIN=path` | Record a different binary |
| `VHS_LIMIT=seconds` | Stop vhs after this long and try the tape again (default 300) |

Without `--keep`, `record.sh` runs `down.sh` at the end. That deletes the seeded history, and seeding again takes about two minutes. Use `--reuse` while you iterate.

`record.sh` checks that every PNG is 1440x900 and that every GIF is under 8 MiB. If a GIF is too big, shorten its tape. A full run takes about ten minutes.

Each file in `tapes/` holds only the keystrokes. Tabs are `1` to `4`, and `Tab` switches Today and Daily. `record.sh` adds the size, font, theme and the line that starts the app, and replaces `@OUT@` with `docs/assets`. The look lives in `theme.json`.

The app runs against `record.yaml`. It has two instances on the demo Airflow: `staging`, which opens first, and `production` with `production: true`. Its editor is `vi` with line numbers, for the hero GIF. `record.yaml` turns the splash art off. The tapes in `SPLASH_TAPES` in `record.sh` (now only `hero`) run with a copy that turns it on. `airbud.yaml` is for `run.sh` and the e2e tests. Each run of `record.sh` starts with an empty cache, because the app keeps runs it has seen, even ones that are gone from Airflow.

`record.sh` records the tapes in a fixed order, the `ORDER` list in the script. A tape that is not in that list stops the script. The stills and the hero GIF come first. Then `clear` and `changes` change things on the demo:

- Before the first tape, `record.sh` deletes every run of `write_clear`, `write_clear_wide`, `write_mark` and `write_trigger`.
- Before `clear`, it starts a `write_clear_wide` run and waits until it fails. The tape opens the clear dialog on `production` and doesn't confirm it.
- Before `changes`, it does the same for `write_clear` and `write_mark`. The tape clears `write_clear`'s `load` and its downstream task on `production`. It marks `write_mark`'s `load` success, then triggers `write_trigger`.
- At the end, it deletes the `write_*` runs again.

vhs sometimes finishes without writing an image and reports no error. Sometimes it never finishes. `record.sh` stops vhs after `VHS_LIMIT` seconds and tries each tape up to three times.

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
| `write_mark` | Manual only. `extract`, then `load` (always fails). After `load`, `publish` runs and then `notify`. The `ExternalTaskMarker` `link` also runs after `load`. For testing mark |
| `write_mark_linked` | Manual only. `wait` senses `write_mark`'s `link`, then `report` runs. For testing a mark that reaches another DAG |
| `write_trigger` | Manual only, with a typed param, a plain param, and a task that reads one undeclared `conf` key. For testing trigger |
| `broken_dag` | Not a DAG. It fails to import, which gives the `broken_dag.py` row at the top of "failing now" |

Tags are a mix of cases (`prices` and `Prices`, `reports` and `REPORTS`) and Jira-like ids (`DEMO-101`). `airbud.yaml` hides the Jira-like ones with `hide_tags_matching`.

Variables: `reports_sites`, `season_end`, `alert_channel`, and `demo_api_key`, which the app hides until you press `r`. Connections: `warehouse` (Postgres, has a password), `notify_http` and `aws_default`.

`seed/seed.sh` seeds again, and replaces only its own rows. `record-fixtures.sh` records API responses into `tests/fixtures/v1/` for the client tests.

## Gotchas

- Run times are relative to the day you seed. The Daily tab's last column is today, so the `weather_hourly` gap moves left each day. Seed again after a few days.
- Which DAG sits in which list group depends on the live runs. `broken_dag.py` is the first row under "failing now", so tapes press `Down` twice to reach `reports_ingest` (after `broken_dag.py` and `mapped_fanout`). If a tape lands on the wrong DAG, check the order on screen. Tapes reach the `write_*` DAGs with `/`, the name and `Enter`, so the order doesn't matter there.
- The first keys after the app starts can arrive before the DAG list is drawn. The tapes wait two seconds first.
- The Today tab starts at midnight UTC. Just after midnight it shows almost no runs, so record `today` and `hero` during the UTC day.
- The Daily tab needs a few seconds to load each DAG's time zone. Until then, `pacific_prices` shows "missed".
- Don't run `record.sh` while someone runs the `#[ignore]` e2e tests. Both use the `write_*` DAGs, and `record.sh` deletes their runs.
- The compose project mounts `dags/` and `.run/logs` from the folder you start it in. If you run `up.sh` from a git worktree, the demo then uses that worktree's folders, which have none of the seeded logs. Start the demo from the main checkout, and use `record.sh --reuse` in a worktree.
- The Airflow image runs as uid 50000. `up.sh` makes `demo/.run/logs` world-writable so it can write logs there.
- `AIRBUD_DEMO_PASSWORD=admin` must be set for every script that starts the app. `record.sh` sets it for you.
