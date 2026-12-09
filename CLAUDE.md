# airbud

## Project Overview

A Rust Ratatui terminal client for Apache Airflow 2.10.x. It talks to Amazon MWAA (web login token, then the Airflow REST API) and to plain Airflow with basic auth. **v1 is read-only; v2 adds three DAG actions: pause, clear and trigger; v3 adds editing variables and connections. Search exists only on the DAG list and the task log.**

The approved design is `specs/2026-11-28-airbud-design.md` in the author's dev notes, outside this repo.

## Rules

### Test-Driven Development is mandatory

Write the failing test first, run it and see it fail, write the minimum code to pass, run it and see it pass, then commit. For a bug, write a test that reproduces it first. If a test fails, fix the code, not the test.

Cover the happy path, edge cases, error cases and state changes. Unit tests sit inline in a `#[cfg(test)] mod tests` at the bottom of each module. `tests/*.rs` holds the e2e tests, which drive the binary, and a few tests against the demo Airflow.

If a change does not fix the problem, revert it before you try something else. Fixes stacked on a failed attempt hide the real cause.

### Code style

- Never commit code that fails `cargo fmt --check`. Lines stay within 100 characters.
- Clippy runs with `-D warnings`. Common fixes: `is_some_and` or `is_none_or` in place of `map_or` with a bool, `.first()` in place of `.get(0)`, `saturating_sub()` where a subtraction can go below zero, `if let` for a single pattern, a `Default` impl for a type with `new()`, and a boxed variant for a large enum variant.
- Ratatui draw functions may use `#[allow(clippy::too_many_arguments)]`.
- The build has no compiler warnings.

### Scope

- **Reads and writes are separate.** The read client sends only GET, plus the read-only POSTs `/api/v1/dags/~/dagRuns/list` and `/api/v1/dags/~/dagRuns/~/taskInstances/list`, plus the MWAA login `POST /aws_mwaa/login`. Writes go only through `AirflowWriter`, which has eleven writes, the mark preview and the role check: pause (`PATCH /api/v1/dags/{id}?update_mask=is_paused`), clear (`POST /api/v1/dags/{id}/clearTaskInstances`, always with a run id, never the run-clear endpoint), trigger (`POST /api/v1/dags/{id}/dagRuns`), and add, edit and delete of a variable (`POST /api/v1/variables`, `PATCH /api/v1/variables/{key}?update_mask=val`, `description` or `val,description`, and `DELETE /api/v1/variables/{key}`), and add, edit and delete of a connection (`POST /api/v1/connections`, `PATCH /api/v1/connections/{id}?update_mask=` naming only the fields that changed, and `DELETE /api/v1/connections/{id}`), and mark a task or one mapped instance (`PATCH /api/v1/dags/{id}/dagRuns/{run}/taskInstances/{task}[/{map_index}]`, always with `dry_run: false`) or a run (`PATCH /api/v1/dags/{id}/dagRuns/{run}`). Each write names its DAG, variable key or connection id and is never retried. A DAG write sends every option. The mark preview is a clear dry run with a fixed body that always sends `dry_run: true` and follows `ExternalTaskMarker` links. The role check is a clear dry run with a fixed body: always `dry_run: true`, a 1970 window and no run id. It is the one request through the writer that may reach real MWAA, once at connect. A variable edit's mask names only the fields that changed. A connection's password and extra never reach the debug log, the errors page or a fake writer's record. The only resend is the MWAA re-login after a 401, which Airflow refuses before acting. An allow-list under both clients refuses anything else before it is sent.
- `read_only` instances, the probe and `discover` have no writer.
- Writes are tested only against the Docker demo, on the `write_*` DAGs, `write_*` variables and `write_*` connections. Never send a write to real MWAA. The role check is the exception.
- `airbud discover` may call MWAA `ListEnvironments` and `GetEnvironment`. Nothing else in the app does.
- **Search only on two screens.** `/` filters the DAG list (fuzzy, ranked) and searches the task log (plain text). No other screen has search, and there are no type-to-filter pickers.
- MWAA is reached only through the web login token and the session cookie. Never `InvokeRestApi`.
- The app never asks for or stores AWS credentials. It may run a login command from config, only when you press `A`, and an instance's `tail_command`, only when you press `t` on a running task's log. It uses the standard AWS chain, or `aws_profile` when set.
- The task-instance batch call is always bounded by `dag_ids` and `dag_run_ids`.
- Real MWAA is touched only by the probe task and `discover --print`, read-only, and only when the author asks. If AWS credentials are missing or expired, ask the author to log in. Never attempt a login.

### Architecture

- `handlers/` raises all toasts and dialogs. Helpers never do.
- `logic/` and `model/` do no I/O. `logic/` does not depend on ratatui.
- `ui/` only draws.
- `airflow/` holds the client trait and its implementations. No UI, no app state.
- Colors are named ANSI colors, plus gray 244 for secondary text, borders and dividers. They follow the terminal theme and work in macOS Terminal.app. The splash art is the one exception: it uses fixed xterm 256-color indexes (`ui/splash.rs`), so its black and its colors do not change with the theme.

### Paths and defaults

- Config: `dirs::config_dir()/airbud/config.yaml`. Cache: `dirs::cache_dir()/airbud/cache.db`. Debug log: `$TMPDIR/airbud-debug.log` (`--debug-log` overrides).
- Defaults: `timezone: UTC`, `refresh_seconds: 15`, `late_after_minutes: 10`, `vim_mode: false`.
- User-facing text is plain English in short sentences.

### Demo

- The demo Airflow runs from `demo/` as compose project `airbud-demo` on `127.0.0.1:18080`. Its state lives in `demo/.run/` (gitignored).
- Compose mounts `demo/dags` and `demo/.run/logs` from the folder that ran `demo/up.sh`. In a worktree, never run `demo/up.sh` (or `demo/record.sh` without `--reuse`): the demo would lose its seeded logs.
- `demo/record.sh` makes the README images from `demo/tapes/` against `demo/record.yaml` (instances `staging` and `production`). `demo/airbud.yaml` is for `demo/run.sh` and the e2e tests.
- Don't install system software without asking the author.

### CI and releases

- `.github/workflows/tests.yml` runs the four checks below, plus `scripts/test-release-lib.sh`, `scripts/test-release.sh` and shellcheck, on pushes to `main` and on pull requests. A tag push starts no Tests run. CI pins Rust 1.100, the local toolchain. Raise both together.
- `.github/workflows/release.yml` builds four archives (Linux x86_64 and ARM64, macOS Intel and Apple Silicon) and a draft release when a `vX.Y.Z` tag is pushed, once the Tests run for that commit has passed. A manual run builds the archives and makes no release.
- Only the author runs `scripts/release.sh`. It picks the version from the commit types, edits CHANGELOG.md, commits `chore: Release X.Y.Z`, tags and pushes.

### Seeing the app

Use the real binary, not just unit tests. Three tools:

- **`examples/screen`** for a quick text check. It runs the app in a pseudo-terminal, sends keys and prints the screen:
  `cargo build && cargo run --features e2e --example screen -- --size 100x20 --keys "i ?" --wait "Keys" -- --config demo/e2e.yaml`
  `discover` through `examples/screen` needs `--env AIRBUD_FAKE_DISCOVERY=<file>`; the example refuses to run it otherwise. Build with `cargo build --features e2e` first: a plain build refuses the fake.
- **`tests/e2e_*.rs`** for assertions that stay. They use `dev::pty::Tui` (`send`, `wait_for`, `wait_gone`, `screen`, `fg_at`, `wait_exit`) against `demo/e2e.yaml`. Tests that need the demo Airflow are `#[ignore]`. Printed text that is not a full-screen frame wraps at the right edge, and where it wraps depends on path lengths, so wait for it with `wait_for_wrapped`.
- **Demo or fixed fake.** The demo's runs change with the clock, and a reseed gives old seeded runs higher ids than the scheduler's, so the app takes them as newest. A demo test that needs a run state passes or fails by when it runs.
  - `tests/e2e_fixed.rs` runs against `tests/support/fixed_airflow.rs`, a fake Airflow whose times are set from the moment it starts. Its header lists the DAGs and what each one shows. It runs in CI and needs no demo. Any check that depends on run states goes there: a failing DAG, the newest run, a finished run, error boxes, logs, mapped instances, the Schedule views, the LLM copy's runs, or the time of day. To check a new case, add it to the fake.
  - Demo tests check only what does not change (DAG files, params, details, tags, variables, connections, layout and keys), or state they make first, as the write tests do.
  - On the demo, wait for the list's runs with `wait_for_runs` and open a DAG with `select_dag`. Never walk the list by position, and never wait for a named DAG's row: which DAGs fail moves rows below the fold.
- **`demo/shot.sh NAME [--config FILE] [VHS command…]`** for how it looks. Each VHS command is one quoted argument: `demo/shot.sh help --config demo/e2e.yaml 'Type "?"' 'Sleep 500ms'`. It writes `demo/.run/shots/NAME.png` (vhs sometimes drops the screenshot with no error, so the script retries up to 3 times); open the PNG with the Read tool. For before and after, build the old binary, copy it to `/tmp/airbud-before` and run the script with `AIRBUD_BIN=/tmp/airbud-before`. Without `AIRBUD_BIN` it runs `cargo build --release` first. It needs `vhs` and the JetBrains Mono font and prints the install commands if they are missing.

Every on-screen change gets an e2e assertion and a look at a screenshot.

### Before every commit

```bash
cargo fmt --check
cargo clippy --all-targets --features e2e -- -D warnings
cargo test --features e2e
cargo test
```

After a change under `scripts/`, also run:

```bash
bash scripts/test-release-lib.sh
bash scripts/test-release.sh
shellcheck scripts/*.sh
```

Commits are signed by the repo's git config. No `Co-Authored-By` lines. Never push.

### Commits

Every commit subject starts with a type, a colon and a space. A plain-English sentence follows, with a capital first letter: `feat: Add, edit and delete a connection with a, e and d`. `scripts/release.sh` reads these types to suggest the next version.

| Type | Use | Version bump |
|---|---|---|
| `feat` | Something a user can now do or see | minor |
| `fix` | A bug a user could hit | patch |
| `perf` | Faster, same behavior | patch |
| `docs` | README, demo docs, specs, comments | none on its own |
| `test` | Tests only | none on its own |
| `refactor` | A code change with the same behavior | none on its own |
| `ci` | Workflows, release script | none on its own |
| `chore` | Version bumps, dependencies, tooling | none on its own |

`!` after the type (`feat!:`) or a `BREAKING CHANGE:` line in the body marks a breaking change. Below 1.0, a breaking change bumps the minor version. From 1.0 on, it bumps the major version.

### Docs

Write the README, `demo/README.md`, CHANGELOG.md and the release notes with the ste80-humanizer skill. Labels, headings, table cells and key names can stay short fragments. Code, commands, identifiers, config keys and quoted app text stay exactly as they are.
